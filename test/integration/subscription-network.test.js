'use strict';
const { test } = require('node:test');
const assert = require('node:assert/strict');
const net = require('node:net');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { once } = require('node:events');
const { randomBytes } = require('node:crypto');
const { SqlClient } = require('../../lib/sql-client');
const { Consumer } = require('../../lib/consumer');
const { BridgeClient } = require('../../lib/bridge-client');
const enabled = Boolean(process.env.IOTDB_TEST_PASSWORD && process.env.IOTDB_SUBSCRIPTION_CLASSPATH);
const wait = ms => new Promise(resolve => setTimeout(resolve, ms));
async function until(check, label, timeout = 15000) {
  const deadline = Date.now() + timeout;
  while (Date.now() < deadline) { if (check()) return; await wait(100); }
  throw new Error(`Timed out: ${label}`);
}
for (const model of ['tree', 'table']) {
  test(`${model}: network loss while waiting for ACK is reported instead of healthy empty polling`, { skip: !enabled, timeout: 60000 }, async () => {
    const name = `nr_test_${Date.now()}_${randomBytes(3).toString('hex')}`;
    const ns = model === 'tree' ? `root.${name}` : name;
    const config = { host: process.env.IOTDB_TEST_HOST || '127.0.0.1', port: Number(process.env.IOTDB_TEST_PORT || 6667), username: process.env.IOTDB_TEST_USER || 'root', password: process.env.IOTDB_TEST_PASSWORD,
      model, maxQueue: 8, timeoutMs: 15000, connectTimeoutMs: 10000, topic: `${name}_topic`, groupId: `${name}_g`, consumerId: `${name}_c`, pollMs: 500, maxInFlight: 1, maxRows: 10000, maxBytes: 8388608, ackMode: 'manual' };
    const db = new SqlClient(config), sockets = new Set(), errors = [], data = [];
    const stateDir = fs.mkdtempSync(path.join(os.tmpdir(), 'iotdb-network-test-'));
    let offline = false, consumer, createdTopic = false;
    const proxy = net.createServer(downstream => {
      if (offline) { downstream.destroy(); return; }
      const upstream = net.connect({ host: config.host, port: config.port });
      for (const socket of [downstream, upstream]) { sockets.add(socket); socket.on('close', () => sockets.delete(socket)); socket.on('error', () => { downstream.destroy(); upstream.destroy(); }); }
      downstream.on('close', () => upstream.destroy()); upstream.on('close', () => downstream.destroy());
      downstream.pipe(upstream); upstream.pipe(downstream);
    });
    const execute = sql => db.execute(sql, { mode: 'execute' });
    const insert = value => execute(model === 'tree' ? `INSERT INTO ${ns}.d(time,counter) VALUES(${value},${value})` : `INSERT INTO ${ns}.sensor(time,device,counter) VALUES(${value},'d1',${value})`);
    try {
      await execute(`CREATE DATABASE ${ns}`);
      await execute(model === 'tree' ? `CREATE TIMESERIES ${ns}.d.counter WITH DATATYPE=INT64, ENCODING=RLE` : `CREATE TABLE ${ns}.sensor(device STRING TAG, counter INT64 FIELD)`);
      const scope = model === 'tree' ? `'path'='${ns}.**'` : `'database'='${ns}','table'='sensor'`;
      await execute(`CREATE TOPIC ${config.topic} WITH (${scope},'mode'='incremental','format'='SubscriptionRecordHandler')`); createdTopic = true;
      proxy.listen(0, '127.0.0.1'); await once(proxy, 'listening');
      consumer = new Consumer({ ...config, host: '127.0.0.1', port: proxy.address().port, stateDir });
      consumer.on('failure', error => errors.push(error)); consumer.on('data', message => data.push(message)); consumer.start();
      await until(() => consumer.bridge?.initialized, 'consumer ready');
      await insert(1); await until(() => data.length === 1, 'first batch');
      assert.equal(consumer.inFlight.size, 1);
      // There is no new poll while waiting for ACK. Heartbeat/provider health
      // must still detect the cut connection, even if SDK poll() would not.
      offline = true; for (const socket of sockets) socket.destroy();
      await insert(2);
      await until(() => errors.length > 0, 'network loss must become a failure', 18000);
      assert.equal(errors[0].code, 'RECOVERY_REQUIRED');
      assert.equal(consumer.terminal, true);
      assert.equal(data.length, 1);
      await assert.rejects(consumer.ack(data[0].iotdb.ackToken), { code: 'UNKNOWN_ACK' });
    } finally {
      await consumer?.close();
      for (const socket of sockets) socket.destroy();
      if (proxy.listening) await new Promise(resolve => proxy.close(resolve));
      try {
        if (createdTopic) { const cleanup = new BridgeClient(config); try { await cleanup.open(); await cleanup.request('unsubscribe'); } finally { await cleanup.close(); } await execute(`DROP TOPIC ${config.topic}`); }
        await execute(model === 'tree' ? `DELETE DATABASE ${ns}` : `DROP DATABASE ${ns}`);
      } finally {
        await db.close();
        if (path.dirname(path.resolve(stateDir)) !== path.resolve(os.tmpdir()) || !path.basename(stateDir).startsWith('iotdb-network-test-')) throw new Error('Unexpected cleanup path');
        fs.rmSync(stateDir, { recursive: true, force: true });
      }
    }
  });
}
