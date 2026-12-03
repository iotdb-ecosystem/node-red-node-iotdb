'use strict';
// Production acceptance exercises the plugin Consumer, not just the raw SDK.
// Expect actual data continuity regardless of the eventual recovery design.
const { test } = require('node:test');
const assert = require('node:assert/strict');
const { randomBytes } = require('node:crypto');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { Consumer } = require('../../lib/consumer');
const { SqlClient } = require('../../lib/sql-client');
const { BridgeClient } = require('../../lib/bridge-client');
if (!process.env.IOTDB_TEST_PASSWORD || !process.env.IOTDB_SUBSCRIPTION_CLASSPATH) throw new Error('Release acceptance requires the real authorized database and matching SDK; skipping cannot pass');
const wait = ms => new Promise(resolve => setTimeout(resolve, ms));
async function until(check, failures, label) {
  const deadline = Date.now() + 20000;
  while (Date.now() < deadline) {
    assert.equal(failures.length, 0, `${label}: ${failures[0]?.code || 'consumer failure'}`);
    if (check()) return;
    await wait(100);
  }
  assert.fail(label);
}
for (const model of ['tree', 'table']) {
  test(`${model}: plugin restart recovers unacknowledged and offline records`, { timeout: 60000 }, async () => {
    const name = `nr_test_gate_${Date.now()}_${randomBytes(3).toString('hex')}`;
    const ns = model === 'tree' ? `root.${name}` : name;
    const stateDir = fs.mkdtempSync(path.join(os.tmpdir(), 'iotdb-acceptance-test-'));
    const config = { host: process.env.IOTDB_TEST_HOST || '127.0.0.1', port: Number(process.env.IOTDB_TEST_PORT || 6667), username: process.env.IOTDB_TEST_USER || 'root', password: process.env.IOTDB_TEST_PASSWORD,
      model, stateDir, maxQueue: 8, timeoutMs: 15000, connectTimeoutMs: 10000, topic: `${name}_topic`, groupId: `${name}_g`, consumerId: `${name}_c`, pollMs: 500, maxInFlight: 2, maxRows: 10000, maxBytes: 8388608, ackMode: 'manual' };
    const db = new SqlClient(config), before = new Consumer(config), after = new Consumer(config);
    const original = [], replay = [], failures = [];
    before.on('data', message => original.push(message)); before.on('failure', error => failures.push(error));
    after.on('data', message => replay.push(message)); after.on('failure', error => failures.push(error));
    const execute = sql => db.execute(sql, { mode: 'execute' });
    const insert = value => execute(model === 'tree' ? `INSERT INTO ${ns}.d(time,counter) VALUES(${value},${value})` : `INSERT INTO ${ns}.sensor(time,device,counter) VALUES(${value},'d1',${value})`);
    let createdTopic = false;
    try {
      await execute(`CREATE DATABASE ${ns}`);
      await execute(model === 'tree' ? `CREATE TIMESERIES ${ns}.d.counter WITH DATATYPE=INT64, ENCODING=RLE` : `CREATE TABLE ${ns}.sensor(device STRING TAG, counter INT64 FIELD)`);
      const scope = model === 'tree' ? `'path'='${ns}.**'` : `'database'='${ns}','table'='sensor'`;
      await execute(`CREATE TOPIC ${config.topic} WITH (${scope},'mode'='incremental','format'='SubscriptionRecordHandler')`); createdTopic = true;
      before.start(); await until(() => before.bridge?.initialized, failures, 'initial connection');
      await insert(1); await until(() => original.length > 0, failures, 'initial unacknowledged row');
      assert.ok(original[0].payload.some(row => row.values.counter === '1'));
      await before.close(); await insert(2);
      after.start();
      const seen = () => new Set(replay.flatMap(message => message.payload.map(row => row.values.counter)));
      await until(() => seen().has('1') && seen().has('2'), failures, 'reopened consumer must emit the unacknowledged and offline rows');
      assert.deepEqual([...seen()].sort(), ['1', '2']);
      for (const message of replay) await after.ack(message.iotdb.ackToken);
    } finally {
      await before.close(); await after.close();
      try {
        if (createdTopic) { const cleanup = new BridgeClient(config); try { await cleanup.open(); await cleanup.request('unsubscribe'); } finally { await cleanup.close(); } await execute(`DROP TOPIC ${config.topic}`); }
        await execute(model === 'tree' ? `DELETE DATABASE ${ns}` : `DROP DATABASE ${ns}`);
      } finally {
        await db.close();
        if (path.dirname(path.resolve(stateDir)) !== path.resolve(os.tmpdir()) || !path.basename(stateDir).startsWith('iotdb-acceptance-test-')) throw new Error('Unexpected cleanup path');
        fs.rmSync(stateDir, { recursive: true, force: true });
      }
    }
  });
}
