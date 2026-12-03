'use strict';
// Research only. Creates and removes an isolated database and Topic.
const { randomBytes } = require('node:crypto');
const { SqlClient } = require('../lib/sql-client');
const { BridgeClient } = require('../lib/bridge-client');
const name = `nr_test_probe_${Date.now()}_${randomBytes(3).toString('hex')}`;
const config = { host: '127.0.0.1', port: 6667, username: 'root', password: process.env.IOTDB_TEST_PASSWORD,
  model: 'table', maxQueue: 16, timeoutMs: 15000, connectTimeoutMs: 10000, topic: `${name}_topic`,
  groupId: `${name}_g`, consumerId: `${name}_c`, pollMs: 500, maxInFlight: 4, maxRows: 10000, maxBytes: 8388608 };
const db = new SqlClient(config);
const a = new BridgeClient(config), b = new BridgeClient(config);
const execute = sql => db.execute(sql, { mode: 'execute' });
async function run() {
  await execute(`CREATE DATABASE ${name}`);
  await execute(`CREATE TABLE ${name}.sensor(device STRING TAG, counter INT64 FIELD)`);
  // Optional seed establishes a DataRegion before the consumer's first start.
  if (!process.env.IOTDB_PROBE_EMPTY) await execute(`INSERT INTO ${name}.sensor(time,device,counter) VALUES(0,'d1',0)`);
  await execute(`CREATE TOPIC ${config.topic} WITH ('database'='${name}','table'='sensor','mode'='incremental','format'='SubscriptionRecordHandler','retention.ms'='3600000')`);
  await a.open();
  const base = await a.request('seekend'); console.log('baseline', base);
  await execute(`INSERT INTO ${name}.sensor(time,device,counter) VALUES(1,'d1',1),(2,'d1',2),(3,'d1',3)`);
  for (let i = 0; i < 15; i++) { const r = await a.poll(); if (r.token) { console.log('first', r.rows); break; } }
  const polled = await a.request('progress'); console.log('polled', polled);
  await a.close();
  await execute(`INSERT INTO ${name}.sensor(time,device,counter) VALUES(4,'d1',4)`);
  await b.open(); console.log('reopen', await b.request('progress'));
  if (process.env.IOTDB_PROBE_SEEK === 'begin') console.log('seekbegin', await b.request('seekbegin'));
  else {
    const saved = process.env.IOTDB_PROBE_SEEK === 'current' ? polled.checkpoint : base.checkpoint;
    console.log('seekat', await b.request('seekat', [saved]));
    console.log('seekafter', await b.request('seekafter', [saved]));
  }
  for (let i = 0; i < 15; i++) { const r = await b.poll(); if (r.token) { console.log('replay', r.rows); await b.ack(r.token); } }
  console.log('final', await b.request('progress'));
}
run().catch(error => { console.error(error.message); process.exitCode = 1; }).finally(async () => {
  await a.close(); await b.close();
  try { await execute(`DROP TOPIC IF EXISTS ${config.topic}`); await execute(`DROP DATABASE IF EXISTS ${name}`); }
  finally { await db.close(); }
});
