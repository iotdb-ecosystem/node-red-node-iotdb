'use strict';
const { test } = require('node:test');
const assert = require('node:assert/strict');
const { randomBytes } = require('node:crypto');
const { SqlClient } = require('../../lib/sql-client');
const { BridgeClient } = require('../../lib/bridge-client');
const enabled = Boolean(process.env.IOTDB_TEST_PASSWORD && process.env.IOTDB_SUBSCRIPTION_CLASSPATH);
const unique = () => `nr_test_${Date.now()}_${randomBytes(3).toString('hex')}`;
function config(name) {
  return { host: process.env.IOTDB_TEST_HOST || '127.0.0.1', port: Number(process.env.IOTDB_TEST_PORT || 6667), username: process.env.IOTDB_TEST_USER || 'root', password: process.env.IOTDB_TEST_PASSWORD,
    model: 'table', maxQueue: 16, timeoutMs: 15000, connectTimeoutMs: 10000, topic: `${name}_topic`, groupId: `${name}_g`, consumerId: `${name}_c`, pollMs: 1000, maxInFlight: 2, maxRows: 10000, maxBytes: 8388608 };
}

test('table subscription distinguishes same table name across databases and preserves BOOL/BLOB/DATE', { skip: !enabled, timeout: 60000 }, async () => {
  const name = unique(), options = config(name), db = new SqlClient(options), bridge = new BridgeClient(options);
  const databases = [`${name}_a`, `${name}_b`];
  const execute = sql => db.execute(sql, { mode: 'execute' });
  let opened = false, topicCreated = false;
  try {
    for (const database of databases) {
      await execute(`CREATE DATABASE ${database}`);
      await execute(`CREATE TABLE ${database}.sensor(device STRING TAG, enabled BOOLEAN FIELD, data BLOB FIELD, day DATE FIELD)`);
    }
    await execute(`CREATE TOPIC ${options.topic} WITH ('database'='${name}_[ab]','table'='sensor','mode'='incremental','format'='SubscriptionRecordHandler')`); topicCreated = true;
    await bridge.open(); opened = true;
    for (const database of databases) await execute(`INSERT INTO ${database}.sensor(time,device,enabled,data,day) VALUES(1,'d1',true,X'00FF','2026-11-08')`);
    const query = await db.execute(`SELECT enabled,data,day FROM ${databases[0]}.sensor`);
    assert.equal(query.payload[0].enabled, true);
    assert.equal(query.payload[0].data, '0x00ff');
    assert.equal(query.payload[0].day, '2026-11-08');
    const found = new Map();
    for (let i = 0; i < 20 && found.size < 2; i++) {
      const batch = await bridge.poll();
      if (!batch.token) continue;
      for (const row of batch.rows) found.set(row.source, row);
      await bridge.ack(batch.token);
    }
    assert.deepEqual([...found.keys()].sort(), databases.map(database => `${database}.sensor`).sort());
    for (const row of found.values()) {
      assert.equal(row.values.enabled, true);
      assert.equal(row.values.data, '0x00ff');
      assert.equal(row.values.day, '2026-11-08');
    }
  } finally {
    try { if (opened) await bridge.request('unsubscribe'); } finally { await bridge.close(); }
    try {
      if (topicCreated) await execute(`DROP TOPIC ${options.topic}`);
      for (const database of databases) await execute(`DROP DATABASE IF EXISTS ${database}`);
    } finally { await db.close(); }
  }
});

test('oversized batch is not committed; explicit WAL replay with sufficient capacity recovers it', { skip: !enabled, timeout: 60000 }, async () => {
  const name = unique(), options = config(name), db = new SqlClient(options);
  const small = new BridgeClient({ ...options, maxRows: 1 }), large = new BridgeClient(options);
  const execute = sql => db.execute(sql, { mode: 'execute' });
  let topicCreated = false, largeOpened = false;
  try {
    await execute(`CREATE DATABASE ${name}`);
    await execute(`CREATE TABLE ${name}.sensor(device STRING TAG, counter INT64 FIELD)`);
    await execute(`CREATE TOPIC ${options.topic} WITH ('database'='${name}','table'='sensor','mode'='incremental','format'='SubscriptionRecordHandler','recycle-uncommitted-event-interval-ms'='2000')`); topicCreated = true;
    await small.open();
    await execute(`INSERT INTO ${name}.sensor(time,device,counter) VALUES(1,'d1',1),(2,'d1',2),(3,'d1',3)`);
    let limited = false;
    for (let i = 0; i < 15 && !limited; i++) {
      try { const batch = await small.poll(); assert.equal(Boolean(batch.token), false); }
      catch (error) { assert.match(error.message, /BATCH_LIMIT/); assert.equal(error.retryable, false); limited = true; }
    }
    assert.equal(limited, true);
    assert.match((await small.request('progress')).committed, /regionProgress=\{\}/);
    await small.close();
    await large.open(); largeOpened = true;
    // This deliberately replays retained WAL. A plain restart on this build
    // establishes a new tail, so this is not an automatic recovery guarantee.
    await large.request('seekbegin');
    const seen = new Set();
    for (let i = 0; i < 20 && seen.size < 3; i++) {
      const batch = await large.poll();
      if (!batch.token) continue;
      for (const row of batch.rows) seen.add(row.values.counter);
      await large.ack(batch.token);
    }
    assert.deepEqual([...seen].sort(), ['1', '2', '3']);
  } finally {
    await small.close();
    try { if (largeOpened) await large.request('unsubscribe'); } finally { await large.close(); }
    try { if (topicCreated) await execute(`DROP TOPIC ${options.topic}`); await execute(`DROP DATABASE IF EXISTS ${name}`); }
    finally { await db.close(); }
  }
});
