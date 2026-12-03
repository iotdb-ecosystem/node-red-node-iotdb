'use strict';
const { test } = require('node:test');
const assert = require('node:assert/strict');
const { randomBytes } = require('node:crypto');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { SqlClient } = require('../../lib/sql-client');
const { Consumer } = require('../../lib/consumer');
const { BridgeClient } = require('../../lib/bridge-client');

const enabled = Boolean(process.env.IOTDB_TEST_PASSWORD && process.env.IOTDB_SUBSCRIPTION_CLASSPATH);
function event(emitter, name, predicate = () => true, timeoutMs = 30000) {
  return new Promise((resolve, reject) => {
    const listener = value => { if (predicate(value)) { clearTimeout(timer); emitter.off(name, listener); resolve(value); } };
    const timer = setTimeout(() => { emitter.off(name, listener); reject(new Error(`Timed out waiting for ${name}`)); }, timeoutMs);
    emitter.on(name, listener);
  });
}
function config(model, name) {
  return { host: process.env.IOTDB_TEST_HOST || '127.0.0.1', port: Number(process.env.IOTDB_TEST_PORT || 6667), username: process.env.IOTDB_TEST_USER || 'root', password: process.env.IOTDB_TEST_PASSWORD,
    model, maxQueue: 16, timeoutMs: 15000, connectTimeoutMs: 10000, topic: `${name}_topic`, groupId: `${name}_g`, consumerId: `${name}_c`,
    pollMs: 500, maxInFlight: 1, maxRows: 10000, maxBytes: 8388608, ackMode: 'manual' };
}
async function getBatch(bridge) {
  for (let i = 0; i < 15; i++) { const batch = await bridge.poll(); if (batch.token) return batch; }
  throw new Error('No batch arrived');
}

for (const model of ['tree', 'table']) {
  test(`${model}: crash stops safely, stale ACK is rejected, redeploy requires recovery`, { skip: !enabled, timeout: 60000 }, async () => {
    const name = `nr_test_${Date.now()}_${randomBytes(3).toString('hex')}`;
    const ns = model === 'tree' ? `root.${name}` : name;
    const stateDir = fs.mkdtempSync(path.join(os.tmpdir(), 'iotdb-recovery-test-'));
    const options = { ...config(model, name), stateDir };
    let restartAttempted = false;
    const db = new SqlClient(options), consumer = new Consumer(options);
    const restarted = new Consumer(options, config => { restartAttempted = true; return new BridgeClient(config); });
    const exec = sql => db.execute(sql, { mode: 'execute' });
    const insert = i => exec(model === 'tree' ? `INSERT INTO ${ns}.d(time,counter) VALUES(${i},${i})` : `INSERT INTO ${ns}.sensor(time,device,counter) VALUES(${i},'d1',${i})`);
    let topicCreated = false;
    try {
      await exec(`CREATE DATABASE ${ns}`);
      await exec(model === 'tree' ? `CREATE TIMESERIES ${ns}.d.counter WITH DATATYPE=INT64, ENCODING=RLE` : `CREATE TABLE ${ns}.sensor(device STRING TAG, counter INT64 FIELD)`);
      const scope = model === 'tree' ? `'path'='${ns}.**'` : `'database'='${ns}','table'='sensor'`;
      await exec(`CREATE TOPIC ${options.topic} WITH (${scope},'mode'='incremental','format'='SubscriptionRecordHandler')`); topicCreated = true;
      const ready = event(consumer, 'status', value => value.state === 'subscribed'); consumer.start(); await ready;
      const first = event(consumer, 'data'); await insert(1); const original = await first;
      assert.ok(original.payload.some(row => row.values.counter === '1'));
      const failed = event(consumer, 'failure'); consumer.bridge.child.kill('SIGKILL');
      assert.equal((await failed).code, 'RECOVERY_REQUIRED');
      assert.equal(consumer.terminal, true);
      assert.equal(consumer.bridge, null);
      await assert.rejects(consumer.ack(original.iotdb.ackToken), { code: 'UNKNOWN_ACK' });
      await consumer.close();
      // Cross the 10s server inactivity deadline. Restart must not silently
      // skip records written while down by establishing a new group tail.
      await insert(2);
      await new Promise(resolve => setTimeout(resolve, 12000));
      const refused = event(restarted, 'failure'); restarted.start();
      assert.equal((await refused).code, 'RECOVERY_REQUIRED');
      assert.equal(restartAttempted, false, 'recovery interlock must refuse before creating a connection');
      assert.equal((await db.execute(model === 'tree' ? `SELECT counter FROM ${ns}.d` : `SELECT counter FROM ${ns}.sensor`)).payload.length, 2);
    } finally {
      await consumer.close(); await restarted.close();
      try {
        if (topicCreated) {
          // Inactivity cleanup is asynchronous. Remove only our test group
          // explicitly; do not make test cleanup depend on its scheduler.
          const cleanup = new BridgeClient(options);
          try { await cleanup.open(); await cleanup.request('unsubscribe'); } finally { await cleanup.close(); }
          await exec(`DROP TOPIC ${options.topic}`);
        }
        await exec(model === 'tree' ? `DELETE DATABASE ${ns}` : `DROP DATABASE ${ns}`);
      }
      finally {
        await db.close();
        if (path.dirname(path.resolve(stateDir)) !== path.resolve(os.tmpdir()) || !path.basename(stateDir).startsWith('iotdb-recovery-test-')) throw new Error('Unexpected cleanup path');
        fs.rmSync(stateDir, { recursive: true, force: true });
      }
    }
  });

  test(`${model}: explicit saved-offset seek replays offline records within retained WAL (research)`, { skip: !enabled, timeout: 60000 }, async () => {
    const name = `nr_test_${Date.now()}_${randomBytes(3).toString('hex')}`;
    const ns = model === 'tree' ? `root.${name}` : name, options = config(model, name);
    const db = new SqlClient(options), before = new BridgeClient(options), after = new BridgeClient(options);
    const exec = sql => db.execute(sql, { mode: 'execute' });
    const insert = i => exec(model === 'tree' ? `INSERT INTO ${ns}.d(time,counter) VALUES(${i},${i})` : `INSERT INTO ${ns}.sensor(time,device,counter) VALUES(${i},'d1',${i})`);
    let topicCreated = false;
    try {
      await exec(`CREATE DATABASE ${ns}`);
      await exec(model === 'tree' ? `CREATE TIMESERIES ${ns}.d.counter WITH DATATYPE=INT64, ENCODING=RLE` : `CREATE TABLE ${ns}.sensor(device STRING TAG, counter INT64 FIELD)`);
      const scope = model === 'tree' ? `'path'='${ns}.**'` : `'database'='${ns}','table'='sensor'`;
      await exec(`CREATE TOPIC ${options.topic} WITH (${scope},'mode'='incremental','format'='SubscriptionRecordHandler')`); topicCreated = true;
      await before.open(); await insert(1);
      const first = await getBatch(before); await before.ack(first.token);
      const saved = (await before.request('progress')).checkpoint;
      assert.notEqual(saved, 'AAAAAA==');
      await before.close(); await insert(2);
      await after.open();
      await after.request('seekbegin'); // Empty/new regions are not in a saved offset.
      await after.request('seekafter', [saved]);
      const replay = await getBatch(after);
      assert.deepEqual(replay.rows.map(row => row.values.counter), ['2']);
      await after.ack(replay.token);
    } finally {
      await before.close(); await after.close();
      try { if (topicCreated) await exec(`DROP TOPIC ${options.topic}`); await exec(model === 'tree' ? `DELETE DATABASE ${ns}` : `DROP DATABASE ${ns}`); }
      finally { await db.close(); }
    }
  });
}
