'use strict';
// Native service-contract probe: fails on TimechoDB 2.0.12.1/c05111d.
// Plugin acceptance is tested separately through Consumer. The plugin may
// eventually satisfy recovery without requiring this native behavior to change.
const { test } = require('node:test');
const assert = require('node:assert/strict');
const { randomBytes } = require('node:crypto');
const { SqlClient } = require('../../lib/sql-client');
const { BridgeClient } = require('../../lib/bridge-client');
if (!process.env.IOTDB_TEST_PASSWORD || !process.env.IOTDB_SUBSCRIPTION_CLASSPATH) throw new Error('Release acceptance requires real database credentials and the matching Java SDK; it cannot be skipped');

for (const model of ['tree', 'table']) {
  test(`${model}: unacknowledged and offline records survive a normal consumer close`, { timeout: 45000 }, async () => {
    const name = `nr_test_gate_${Date.now()}_${randomBytes(3).toString('hex')}`;
    const ns = model === 'tree' ? `root.${name}` : name;
    const options = { host: process.env.IOTDB_TEST_HOST || '127.0.0.1', port: Number(process.env.IOTDB_TEST_PORT || 6667), username: process.env.IOTDB_TEST_USER || 'root', password: process.env.IOTDB_TEST_PASSWORD,
      model, maxQueue: 16, timeoutMs: 15000, connectTimeoutMs: 10000, topic: `${name}_topic`, groupId: `${name}_g`, consumerId: `${name}_c`, pollMs: 500, maxInFlight: 2, maxRows: 10000, maxBytes: 8388608 };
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
      let original;
      for (let i = 0; i < 15 && !original; i++) { const batch = await before.poll(); if (batch.token) original = batch; }
      assert.ok(original?.rows.some(row => row.values.counter === '1'), 'first unacknowledged row must be received');
      await before.close(); await insert(2);
      await after.open();
      const seen = new Set();
      for (let i = 0; i < 5; i++) {
        const batch = await after.poll();
        if (batch.token) { for (const row of batch.rows) seen.add(row.values.counter); await after.ack(batch.token); }
      }
      assert.deepEqual([...seen].sort(), ['1', '2'], 'reopened consumer should emit the unacknowledged and offline records');
    } finally {
      await before.close(); await after.close();
      try { if (topicCreated) await exec(`DROP TOPIC ${options.topic}`); await exec(model === 'tree' ? `DELETE DATABASE ${ns}` : `DROP DATABASE ${ns}`); }
      finally { await db.close(); }
    }
  });
}
