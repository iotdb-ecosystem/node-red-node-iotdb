'use strict';
const { test } = require('node:test');
const assert = require('node:assert/strict');
const { randomBytes } = require('node:crypto');
const { SqlClient } = require('../../lib/sql-client');
const { BridgeClient } = require('../../lib/bridge-client');
const enabled = Boolean(process.env.IOTDB_APACHE_TEST_PASSWORD);
const precisionTime = '1794133480573123456';
for (const model of ['tree', 'table']) {
  test(`Apache IoTDB 2.0.11 ${model}: SQL and exact nanosecond time; native subscription explicitly unavailable`, { skip: !enabled, timeout: 60000 }, async () => {
    const name = `nr_test_${Date.now()}_${randomBytes(3).toString('hex')}`;
    const ns = model === 'tree' ? `root.${name}` : name;
    const options = { host: '127.0.0.1', port: 16667, username: 'root', password: process.env.IOTDB_APACHE_TEST_PASSWORD, model,
      maxQueue: 16, timeoutMs: 15000, connectTimeoutMs: 10000 };
    const db = new SqlClient(options);
    const exec = sql => db.execute(sql, { mode: 'execute' });
    try {
      assert.equal((await db.execute('SHOW VERSION')).payload[0].Version, '2.0.11');
      await exec(`CREATE DATABASE ${ns}`);
      await exec(model === 'tree' ? `CREATE TIMESERIES ${ns}.d.value WITH DATATYPE=INT64, ENCODING=RLE` : `CREATE TABLE ${ns}.sensor(device STRING TAG, value INT64 FIELD)`);
      await exec(model === 'tree' ? `INSERT INTO ${ns}.d(time,value) VALUES(${precisionTime},9223372036854775807)` : `INSERT INTO ${ns}.sensor(time,device,value) VALUES(${precisionTime},'d1',9223372036854775807)`);
      const result = await db.execute(model === 'tree' ? `SELECT * FROM ${ns}.d` : `SELECT * FROM ${ns}.sensor`);
      assert.equal(result.payload.length, 1);
      assert.equal(result.payload[0][model === 'tree' ? 'Time' : 'time'], precisionTime);
      assert.equal(result.payload[0][model === 'tree' ? `${ns}.d.value` : 'value'], '9223372036854775807');
      await assert.rejects(db.execute('SHOW TOPICS'), /subscription.*(?:disabled|not enabled|not supported)|(?:disabled|not enabled|not supported).*subscription/i);
      if (process.env.IOTDB_SUBSCRIPTION_CLASSPATH) {
        const bridge = new BridgeClient({ ...options, topic: name, groupId: name, consumerId: name, pollMs: 1000, maxInFlight: 1, maxRows: 10000, maxBytes: 8388608 });
        try { await assert.rejects(bridge.open(), error => !error.retryable); } finally { await bridge.close(); }
      }
    } finally { try { await exec(model === 'tree' ? `DELETE DATABASE ${ns}` : `DROP DATABASE ${ns}`); } finally { await db.close(); } }
  });
}
