'use strict';
// Bounded SDK research on isolated names. This does not change the deployed
// plugin, server configuration, or the user's database listener/firewall.
const fs = require('node:fs');
const path = require('node:path');
const net = require('node:net');
const { spawn } = require('node:child_process');
const { once } = require('node:events');
const { randomBytes } = require('node:crypto');
const assert = require('node:assert/strict');
const { SqlClient } = require('../lib/sql-client');
const { BridgeClient } = require('../lib/bridge-client');
const wait = ms => new Promise(resolve => setTimeout(resolve, ms));
const options = (model, name) => ({ host: process.env.IOTDB_TEST_HOST || '127.0.0.1', port: Number(process.env.IOTDB_TEST_PORT || 6667), username: process.env.IOTDB_TEST_USER || 'root', password: process.env.IOTDB_TEST_PASSWORD,
  model, maxQueue: 8, timeoutMs: 15000, connectTimeoutMs: 10000, topic: `${name}_topic`, groupId: `${name}_g`, consumerId: `${name}_c`, pollMs: 500, maxInFlight: 4, maxRows: 10000, maxBytes: 8388608 });
if (!process.env.IOTDB_TEST_PASSWORD || !process.env.IOTDB_SUBSCRIPTION_CLASSPATH) throw new Error('Authorized real database and SDK are required');
async function until(check, label, timeout = 20000) {
  const deadline = Date.now() + timeout;
  while (Date.now() < deadline) { if (check()) return; await wait(100); }
  throw new Error(`Timed out: ${label}`);
}
async function batch(bridge) {
  for (let i = 0; i < 15; i++) { const found = await bridge.poll(); if (found.token) return found; }
  throw new Error('No test batch arrived');
}
async function run(model) {
  const name = `nr_test_${Date.now()}_${randomBytes(3).toString('hex')}`;
  const config = options(model, name), ns = model === 'tree' ? `root.${name}` : name;
  const db = new SqlClient(config), bridge = new BridgeClient(config);
  const execute = sql => db.execute(sql, { mode: 'execute' });
  const insert = value => execute(model === 'tree' ? `INSERT INTO ${ns}.d(time,counter) VALUES(${value},${value})` : `INSERT INTO ${ns}.sensor(time,device,counter) VALUES(${value},'d1',${value})`);
  let topicCreated = false, child, childExited, proxy, offline = false, connectionCount = 0;
  const sockets = new Set(), events = [];
  try {
    await execute(`CREATE DATABASE ${ns}`);
    await execute(model === 'tree' ? `CREATE TIMESERIES ${ns}.d.counter WITH DATATYPE=INT64, ENCODING=RLE` : `CREATE TABLE ${ns}.sensor(device STRING TAG, counter INT64 FIELD)`);
    const scope = model === 'tree' ? `'path'='${ns}.**'` : `'database'='${ns}','table'='sensor'`;
    await execute(`CREATE TOPIC ${config.topic} WITH (${scope},'mode'='incremental','format'='SubscriptionRecordHandler','retention.ms'='3600000')`); topicCreated = true;
    await bridge.open(); await insert(1);
    const first = await batch(bridge); await bridge.ack(first.token);
    const progress = await bridge.request('progress');
    // TopicProgress contains one Region and one Writer in this isolated case.
    // Its final int64 is WriterProgress.localSeq (official serialize layout).
    const encoded = Buffer.from(progress.checkpoint, 'base64');
    assert.equal(encoded.readInt32BE(0), 1);
    const regionNameLength = encoded.readInt32BE(4);
    assert.equal(encoded.readInt32BE(8 + regionNameLength), 1);
    const actualSeq = encoded.readBigInt64BE(encoded.length - 8);
    encoded.writeBigInt64BE(actualSeq + 1000000n, encoded.length - 8);
    const invalidCheckpoint = encoded.toString('base64');
    let seekAccepted = false, seekError = null;
    try { await bridge.request('seekafter', [invalidCheckpoint]); seekAccepted = true; }
    catch (error) { seekError = error.code; }
    const reported = await bridge.request('progress');
    const result = { model, topic: config.topic, missingPosition: { actualSeq: String(actualSeq), requestedSeq: String(actualSeq + 1000000n), seekAccepted, seekError,
      returnedRequestedCheckpoint: reported.checkpoint === invalidCheckpoint } };
    await bridge.close();

    proxy = net.createServer(downstream => {
      connectionCount++;
      if (offline) { downstream.destroy(); return; }
      const upstream = net.connect({ host: config.host, port: config.port });
      for (const socket of [downstream, upstream]) {
        sockets.add(socket); socket.on('close', () => sockets.delete(socket));
        socket.on('error', () => { downstream.destroy(); upstream.destroy(); });
      }
      downstream.on('close', () => upstream.destroy()); upstream.on('close', () => downstream.destroy());
      downstream.pipe(upstream); upstream.pipe(downstream);
    });
    proxy.listen(0, '127.0.0.1'); await once(proxy, 'listening');
    child = spawn('java', ['-Xms16m', '-Xmx128m', '-cp', process.env.IOTDB_SUBSCRIPTION_CLASSPATH, path.join(__dirname, 'SubscriptionRecoveryProbe.java')], {
      stdio: ['pipe', 'pipe', 'pipe'], windowsHide: true,
      env: Object.fromEntries(Object.entries(process.env).filter(([key]) => /^(PATH|JAVA_HOME|SYSTEMROOT|WINDIR|TEMP|TMP|TMPDIR|HOME|LANG|LC_ALL|TZ)$/i.test(key))),
    });
    childExited = once(child, 'exit');
    child.stderr.resume(); child.stdin.on('error', () => {});
    let buffer = '';
    child.stdout.setEncoding('utf8'); child.stdout.on('data', text => {
      buffer += text;
      let newline;
      while ((newline = buffer.indexOf('\n')) >= 0) {
        const line = buffer.slice(0, newline); buffer = buffer.slice(newline + 1);
        try { events.push({ ...JSON.parse(line), at: Date.now(), offline }); } catch { /* not protocol */ }
      }
    });
    child.stdin.write([config.host, proxy.address().port, config.username, config.password, model, config.topic, config.groupId, config.consumerId].map(value => Buffer.from(String(value)).toString('base64')).join('\t') + '\n');
    await until(() => events.some(e => e.event === 'ready'), 'SDK ready');
    await insert(2); await until(() => events.some(e => e.event === 'acked'), 'baseline ACK');
    const disconnectedAt = Date.now(); offline = true;
    for (const socket of sockets) socket.destroy();
    await insert(3);
    // Poll this live child across an outage longer than the advertised timeout.
    while (Date.now() - disconnectedAt < 22000) await wait(200);
    const failure = events.find(e => e.event === 'failure');
    const outageEmptyPolls = events.filter(e => e.event === 'empty' && e.offline).length;
    const subscriptions = (await db.execute('SHOW SUBSCRIPTIONS')).payload;
    const subscriptionSurvived = subscriptions.some(row => JSON.stringify(row).includes(config.topic));
    offline = false;
    if (!failure && child.exitCode === null) {
      await wait(2500); await insert(4);
      await until(() => events.some(e => e.event === 'data' && e.counter === '4') || events.some(e => e.event === 'failure'), 'SDK result after network restore', 25000).catch(() => {});
    }
    result.network = { outageMs: 22000, connectionCount, outageEmptyPolls, subscriptionSurvived,
      failureTypes: events.filter(e => e.event === 'failure').map(e => e.type),
      received: events.filter(e => e.event === 'data').map(e => e.counter),
      dataDuringOutage: events.filter(e => e.event === 'data' && e.offline).map(e => e.counter),
      childExited: child.exitCode !== null };
    console.log(JSON.stringify(result)); return result;
  } finally {
    if (child) { child.kill('SIGTERM'); const force = setTimeout(() => child.kill('SIGKILL'), 3000); await childExited; clearTimeout(force); }
    for (const socket of sockets) socket.destroy();
    if (proxy?.listening) await new Promise(resolve => proxy.close(resolve));
    await bridge.close();
    try {
      if (topicCreated) {
        const cleanup = new BridgeClient(config);
        try { await cleanup.open(); await cleanup.request('unsubscribe'); } finally { await cleanup.close(); }
        await execute(`DROP TOPIC ${config.topic}`);
      }
      await execute(model === 'tree' ? `DELETE DATABASE ${ns}` : `DROP DATABASE ${ns}`);
    } finally { await db.close(); }
  }
}
(async () => {
  const results = [];
  for (const model of ['tree', 'table']) results.push(await run(model));
  const directory = path.join(__dirname, '../.dev'); fs.mkdirSync(directory, { recursive: true });
  fs.writeFileSync(path.join(directory, 'recovery-lab.json'), JSON.stringify({ testedAt: new Date().toISOString(), results }, null, 2));
})().catch(error => { console.error(error.message); process.exitCode = 1; });
