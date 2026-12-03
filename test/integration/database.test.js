'use strict';
const { test } = require('node:test');
const assert = require('node:assert/strict');
const { randomBytes } = require('node:crypto');
const { SqlClient } = require('../../lib/sql-client');
const { BridgeClient } = require('../../lib/bridge-client');

const enabled = Boolean(process.env.IOTDB_TEST_PASSWORD);
const unique = () => `nr_test_${Date.now()}_${randomBytes(3).toString('hex')}`;
function config(model = 'tree') {
  return { host: process.env.IOTDB_TEST_HOST || '127.0.0.1', port: Number(process.env.IOTDB_TEST_PORT || 6667),
    username: process.env.IOTDB_TEST_USER || 'root', password: process.env.IOTDB_TEST_PASSWORD, model,
    maxQueue: 16, timeoutMs: 15000, connectTimeoutMs: 10000, timestampPrecision: 'ms' };
}
const execute = (db, sql) => db.execute(sql, { mode: 'execute' });
const query = (db, sql, options = {}) => db.execute(sql, { mode: 'query', ...options });

test('real tree SQL: exact int64, time, NULL, duplicate columns, bounds, errors and connection recovery', { skip: !enabled, timeout: 60000 }, async () => {
  const db = new SqlClient(config()); const ns = `root.${unique()}`;
  try {
    const version = await query(db, 'SHOW VERSION'); assert.ok(version.payload[0].Version);
    await execute(db, `CREATE DATABASE ${ns}`);
    await execute(db, `CREATE TIMESERIES ${ns}.d.i WITH DATATYPE=INT64, ENCODING=RLE`);
    await execute(db, `CREATE TIMESERIES ${ns}.d.v WITH DATATYPE=DOUBLE, ENCODING=GORILLA`);
    await execute(db, `INSERT INTO ${ns}.d(time,i,v) VALUES(1,9223372036854775807,25.5),(2,-9223372036854775808,null)`);
    const result = await query(db, `SELECT i,v,i FROM ${ns}.d`);
    assert.equal(result.payload.length, 2);
    assert.equal(result.payload[0].Time, '1');
    assert.equal(result.payload[0][`${ns}.d.i`], '9223372036854775807');
    assert.equal(result.payload[0][`${ns}.d.i#2`], '9223372036854775807');
    assert.equal(result.payload[1][`${ns}.d.i`], '-9223372036854775808');
    assert.equal(result.payload[1][`${ns}.d.v`], null);
    const count = await query(db, `SELECT COUNT(i) FROM ${ns}.d`); assert.equal(Object.hasOwn(count.payload[0], 'Time'), false);
    await assert.rejects(query(db, `SELECT * FROM ${ns}.d`, { maxRows: 1 }), { code: 'RESULT_LIMIT' });
    await assert.rejects(query(db, 'THIS IS NOT SQL'));
    assert.equal((await query(db, 'SHOW VERSION')).payload.length, 1);
  } finally { await execute(db, `DELETE DATABASE ${ns}`); await db.close(); }
});

test('real table SQL: database isolation, values and quoted text', { skip: !enabled, timeout: 60000 }, async () => {
  const db = new SqlClient(config('table')); const ns = unique();
  try {
    await execute(db, `CREATE DATABASE ${ns}`);
    await execute(db, `CREATE TABLE ${ns}.sensor(device STRING TAG, temperature DOUBLE FIELD, counter INT64 FIELD, note STRING FIELD)`);
    await execute(db, `INSERT INTO ${ns}.sensor(time,device,temperature,counter,note) VALUES(1,'d1',25.5,9223372036854775807,'测试'),(2,'d1',26.5,2,'two')`);
    const result = await query(db, `SELECT time,device,counter,note FROM ${ns}.sensor ORDER BY time`);
    assert.equal(result.payload.length, 2);
    assert.equal(result.payload[0].time, '1');
    assert.equal(result.payload[0].counter, '9223372036854775807');
    assert.equal(result.payload[0].note, '测试');
    const scoped = new SqlClient({ ...config('table'), database: ns });
    try { assert.equal((await query(scoped, 'SELECT * FROM sensor')).payload.length, 2); } finally { await scoped.close(); }
  } finally { await execute(db, `DROP DATABASE ${ns}`); await db.close(); }
});

async function getBatch(bridge) {
  for (let i = 0; i < 25; i++) { const batch = await bridge.poll(); if (batch.token) return batch; }
  throw new Error('No subscription batch arrived within the bounded poll attempts');
}

for (const model of ['tree', 'table']) {
  for (const mode of ['snapshot', 'incremental']) {
    test(`real ${model} subscription ${mode}: records, manual ACK and committed progress`, { skip: !enabled || !process.env.IOTDB_SUBSCRIPTION_CLASSPATH, timeout: 90000 }, async () => {
      const ns = unique(), topic = unique(), group = unique();
      const db = new SqlClient(config(model));
      const bridge = new BridgeClient({ ...config(model), topic, groupId: group, consumerId: `${group}_c`,
        pollMs: 1000, maxInFlight: 1, maxRows: 10000, maxBytes: 8388608 });
      let opened = false, createdTopic = false;
      const write = model === 'tree' ?
        `INSERT INTO root.${ns}.d(time,counter,temperature) VALUES(1,9223372036854775807,25.5)` :
        `INSERT INTO ${ns}.sensor(time,device,counter,temperature) VALUES(1,'d1',9223372036854775807,25.5)`;
      try {
        await execute(db, model === 'tree' ? `CREATE DATABASE root.${ns}` : `CREATE DATABASE ${ns}`);
        if (model === 'tree') {
          await execute(db, `CREATE TIMESERIES root.${ns}.d.counter WITH DATATYPE=INT64, ENCODING=RLE`);
          await execute(db, `CREATE TIMESERIES root.${ns}.d.temperature WITH DATATYPE=DOUBLE, ENCODING=GORILLA`);
        } else await execute(db, `CREATE TABLE ${ns}.sensor(device STRING TAG, counter INT64 FIELD, temperature DOUBLE FIELD)`);
        if (mode === 'snapshot') await execute(db, write);
        const scope = model === 'tree' ? `'path'='root.${ns}.**'` : `'database'='${ns}','table'='sensor'`;
        await execute(db, `CREATE TOPIC ${topic} WITH (${scope},'mode'='${mode}','format'='SubscriptionRecordHandler')`); createdTopic = true;
        await bridge.open(); opened = true;
        if (mode === 'incremental') await execute(db, write);
        const batch = await getBatch(bridge);
        assert.ok(batch.rows.some(row => row.values.counter === '9223372036854775807'));
        assert.ok(batch.rows.some(row => row.values.temperature === 25.5));
        assert.ok(batch.rows.every(row => row.source === (model === 'tree' ? `root.${ns}.d` : `${ns}.sensor`)));
        assert.equal((await bridge.poll()).blocked, true);
        assert.equal((await bridge.ack(batch.token)).committed, true);
        assert.equal((await bridge.ack(batch.token)).duplicate, true);
        assert.equal((await bridge.poll()).empty, true);
        console.log(JSON.stringify({ model, mode, rows: batch.rows.length, sources: [...new Set(batch.rows.map(row => row.source))], messageCount: batch.messageCount, manualAck: true }));
      } finally {
        try {
          if (opened) await bridge.request('unsubscribe');
        } finally {
          await bridge.close();
          try { if (createdTopic) await execute(db, `DROP TOPIC ${topic}`); }
          finally {
            try { await execute(db, model === 'tree' ? `DELETE DATABASE root.${ns}` : `DROP DATABASE ${ns}`); }
            finally { await db.close(); }
          }
        }
      }
    });
  }
}
