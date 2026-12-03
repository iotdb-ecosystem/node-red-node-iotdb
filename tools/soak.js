'use strict';
// Bounded, real Node-RED flow -> SQL -> TimechoDB -> subscription -> manual ACK.
// Run only with an authorized test database. Uses isolated names and cleanup.
const fs = require('node:fs');
const path = require('node:path');
const os = require('node:os');
const { spawnSync } = require('node:child_process');
const { randomBytes } = require('node:crypto');
const { performance } = require('node:perf_hooks');
const helper = require('node-red-node-test-helper');
const { SqlClient } = require('../lib/sql-client');
const { BridgeClient } = require('../lib/bridge-client');
const nodes = require('../nodes/iotdb');
helper.init(require.resolve('node-red'));

const seconds = Number(process.env.IOTDB_SOAK_SECONDS || 300);
if (!Number.isInteger(seconds) || seconds < 10 || seconds > 3600) throw new Error('Soak duration must be 10–3600 seconds');
if (!process.env.IOTDB_TEST_PASSWORD) throw new Error('IOTDB_TEST_PASSWORD is required');
const wait = ms => new Promise(resolve => setTimeout(resolve, ms));
const common = { host: process.env.IOTDB_TEST_HOST || '127.0.0.1', port: Number(process.env.IOTDB_TEST_PORT || 6667), username: process.env.IOTDB_TEST_USER || 'root', password: process.env.IOTDB_TEST_PASSWORD,
  maxQueue: 32, timeoutMs: 15000, connectTimeoutMs: 10000, timestampPrecision: 'ms' };
const suffix = `nr_test_soak_${Date.now()}_${randomBytes(3).toString('hex')}`;
const testUserDir = path.resolve(__dirname, '../.dev', suffix);
helper.settings({ userDir: testUserDir });
const contexts = ['tree', 'table'].map(model => ({ model, ns: model === 'tree' ? `root.${suffix}` : suffix, topic: `${suffix}_${model}`, db: new SqlClient({ ...common, model }), seen: new Set(), delivered: 0, written: 0, acked: 0, created: false, latency: [] }));
const failures = [], samples = [], writes = new Map();
const startedAt = new Date().toISOString();

function bridgeConfig(c) {
  return { ...common, model: c.model, topic: c.topic, groupId: `${c.topic}_g`, consumerId: `${c.topic}_c`, pollMs: 500, maxInFlight: 4, maxRows: 10000, maxBytes: 8388608, ackMode: 'manual' };
}
async function execute(c, sql) { return c.db.execute(sql, { mode: 'execute' }); }
async function condition(check, message, timeout = 30000) {
  const end = Date.now() + timeout;
  while (Date.now() < end) {
    if (failures.length) throw new Error(failures[0]);
    if (check()) return;
    await wait(100);
  }
  throw new Error(message);
}

async function main() {
  const flow = [{ id: 'soak-flow', type: 'tab', label: 'Bounded soak' }], credentials = {};
  for (const c of contexts) {
    await execute(c, `CREATE DATABASE ${c.ns}`);
    if (c.model === 'tree') await execute(c, `CREATE TIMESERIES ${c.ns}.d.counter WITH DATATYPE=INT64, ENCODING=RLE`);
    else await execute(c, `CREATE TABLE ${c.ns}.sensor(device STRING TAG, counter INT64 FIELD)`);
    const scope = c.model === 'tree' ? `'path'='${c.ns}.**'` : `'database'='${c.ns}','table'='sensor'`;
    await execute(c, `CREATE TOPIC ${c.topic} WITH (${scope},'mode'='incremental','format'='SubscriptionRecordHandler')`); c.created = true;
    const id = c.model;
    flow.push(
      { id: `${id}-server`, type: 'iotdb-server', ...common, password: undefined, username: undefined, model: id },
      { id: `${id}-write`, type: 'iotdb-operator', z: 'soak-flow', x: 100, y: 100, server: `${id}-server`, mode: 'execute', wires: [[`${id}-written`]] },
      { id: `${id}-written`, type: 'helper', z: 'soak-flow', x: 300, y: 100 },
      { id: `${id}-consumer`, type: 'iotdb-consumer', z: 'soak-flow', x: 100, y: 200, server: `${id}-server`, ...bridgeConfig(c), password: undefined, username: undefined, wires: [[`${id}-data`]] },
      { id: `${id}-data`, type: 'helper', z: 'soak-flow', x: 300, y: 200 },
    );
    credentials[`${id}-server`] = { username: common.username, password: common.password };
  }
  flow.push({ id: 'errors', type: 'helper', z: 'soak-flow', x: 400, y: 400 });
  flow.push({ id: 'soak-catch', type: 'catch', z: 'soak-flow', x: 100, y: 300, scope: contexts.flatMap(c => [`${c.model}-write`, `${c.model}-consumer`]), wires: [['errors']] });
  flow.push({ id: 'soak-complete', type: 'complete', z: 'soak-flow', x: 100, y: 350, scope: contexts.map(c => `${c.model}-consumer`), wires: [['acked']] });
  flow.push({ id: 'acked', type: 'helper', z: 'soak-flow', x: 400, y: 350 });
  await helper.load(nodes, flow, credentials);
  helper.getNode('errors').on('input', msg => failures.push(msg.error?.message || 'Flow error'));
  helper.getNode('acked').on('input', msg => { const c = contexts.find(c => c.model === msg.soakModel); if (c) c.acked++; });
  for (const c of contexts) {
    const id = c.model;
    helper.getNode(`${id}-written`).on('input', msg => { const job = writes.get(msg._msgid); if (job) { writes.delete(msg._msgid); job(); } });
    helper.getNode(`${id}-data`).on('input', msg => {
      for (const row of msg.payload) {
        if (row.values.counter !== null && row.values.counter !== undefined) { c.delivered++; c.seen.add(row.values.counter); }
      }
      helper.getNode(`${id}-consumer`).receive({ soakModel: id, iotdb: { action: 'ack', ackToken: msg.iotdb.ackToken } });
    });
    c.controller = [...helper.getNode(`${id}-server`).consumers][0];
  }
  await condition(() => contexts.every(c => c.controller?.bridge?.initialized), 'Consumers failed to initialize');
  const baseTime = Date.now(), end = Date.now() + seconds * 1000;
  let iteration = 0;
  while (Date.now() < end) {
    const tickStart = Date.now();
    await Promise.all(contexts.map(async c => {
      const rows = Array.from({ length: 200 }, (_, i) => c.written + i + 1);
      const sql = c.model === 'tree' ? `INSERT INTO ${c.ns}.d(time,counter) VALUES` + rows.map(i => `(${baseTime + i},${i})`).join(',') :
        `INSERT INTO ${c.ns}.sensor(time,device,counter) VALUES` + rows.map(i => `(${baseTime + i},'d1',${i})`).join(',');
      const id = `${c.model}-${iteration}`, start = performance.now();
      const done = new Promise((resolve, reject) => {
        const timer = setTimeout(() => { writes.delete(id); reject(new Error('Node-RED write deadline exceeded')); }, 20000);
        writes.set(id, () => { clearTimeout(timer); resolve(); });
      });
      helper.getNode(`${c.model}-write`).receive({ _msgid: id, topic: sql });
      await done;
      c.latency.push(performance.now() - start); c.written += rows.length;
    }));
    if (failures.length) throw new Error(failures[0]);
    if (iteration % 15 === 0) {
      const memory = process.memoryUsage();
      const javaPids = contexts.map(c => c.controller.bridge?.child?.pid).filter(Boolean);
      const java = process.platform === 'linux' ? spawnSync('ps', ['-o', 'pid=,rss=', '-p', javaPids.join(',')], { encoding: 'utf8' }).stdout.trim() : '';
      samples.push({ elapsedSeconds: Math.round((Date.now() - baseTime) / 1000), rssBytes: memory.rss, heapUsedBytes: memory.heapUsed, javaRssKiB: java,
        pending: contexts.map(c => c.controller.inFlight.size), written: contexts.map(c => c.written), seen: contexts.map(c => c.seen.size) });
      console.log(JSON.stringify(samples.at(-1)));
    }
    iteration++;
    await wait(Math.max(0, 1000 - (Date.now() - tickStart)));
  }
  await condition(() => contexts.every(c => c.seen.size === c.written && c.controller.inFlight.size === 0), 'Subscription did not catch up to all written records');
  const report = { startedAt, completedAt: new Date().toISOString(), seconds, node: process.version, nodeRed: require('node-red/package.json').version,
    platform: `${os.platform()} ${os.release()}`, cpuCount: os.cpus().length, totalMemoryBytes: os.totalmem(), failures, samples,
    results: contexts.map(c => { const sorted = c.latency.toSorted((a, b) => a - b); return { model: c.model, written: c.written, distinctReceived: c.seen.size, delivered: c.delivered,
      acknowledgedBatches: c.acked, writeLatencyP50Ms: sorted[Math.floor(sorted.length * 0.5)], writeLatencyP95Ms: sorted[Math.floor(sorted.length * 0.95)], writeLatencyMaxMs: sorted.at(-1) }; }) };
  fs.mkdirSync(path.join(__dirname, '../.dev'), { recursive: true });
  fs.writeFileSync(path.join(__dirname, '../.dev/soak-report.json'), JSON.stringify(report, null, 2));
  console.log(JSON.stringify({ completed: true, results: report.results, failures: report.failures.length }));
}

main().catch(error => { console.error(error.message); process.exitCode = 1; }).finally(async () => {
  try { await helper.unload(); } catch { /* may not have loaded yet */ }
  for (const c of contexts) {
    try {
      if (c.created) {
        const bridge = new BridgeClient(bridgeConfig(c));
        try { await bridge.open(); await bridge.request('unsubscribe'); } finally { await bridge.close(); }
        await execute(c, `DROP TOPIC ${c.topic}`);
      }
      await execute(c, c.model === 'tree' ? `DELETE DATABASE ${c.ns}` : `DROP DATABASE ${c.ns}`);
    } catch (error) { console.error(`Cleanup failed for ${c.ns}: ${error.message}`); process.exitCode = 1; }
    finally { await c.db.close(); }
  }
  const outputRoot = path.resolve(__dirname, '../.dev');
  if (path.dirname(testUserDir) !== outputRoot || !path.basename(testUserDir).startsWith('nr_test_soak_')) throw new Error('Unexpected test state cleanup path');
  await fs.promises.rm(testUserDir, { recursive: true, force: true });
});
