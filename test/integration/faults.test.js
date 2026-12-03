'use strict';
const { test } = require('node:test');
const assert = require('node:assert/strict');
const net = require('node:net');
const { once } = require('node:events');
const { randomBytes } = require('node:crypto');
const { SqlClient } = require('../../lib/sql-client');
const { BridgeClient } = require('../../lib/bridge-client');
const enabled = Boolean(process.env.IOTDB_TEST_PASSWORD);
const options = () => ({ host: process.env.IOTDB_TEST_HOST || '127.0.0.1', port: Number(process.env.IOTDB_TEST_PORT || 6667), username: process.env.IOTDB_TEST_USER || 'root', password: process.env.IOTDB_TEST_PASSWORD,
  model: 'table', maxQueue: 4, timeoutMs: 15000, connectTimeoutMs: 10000 });

test('real rejected credentials are terminal and never returned in error text', { skip: !enabled, timeout: 30000 }, async () => {
  const password = `invalid-${randomBytes(24).toString('hex')}`;
  const config = { ...options(), password };
  const sql = new SqlClient(config);
  try {
    await assert.rejects(sql.execute('SHOW VERSION'), error => !error.message.includes(password));
    if (process.env.IOTDB_SUBSCRIPTION_CLASSPATH) {
      const bridge = new BridgeClient({ ...config, topic: 'nr_test_invalid_credentials', groupId: 'nr_test_invalid_credentials', consumerId: 'nr_test_invalid_credentials', pollMs: 500, maxInFlight: 1, maxRows: 10, maxBytes: 1048576 });
      try { await assert.rejects(bridge.open(), error => !error.retryable && !error.message.includes(password)); }
      finally { await bridge.close(); }
    }
  } finally { await sql.close(); }
});

test('lost write response never replays SQL; next request reconnects and can resolve the unknown outcome', { skip: !enabled, timeout: 45000 }, async () => {
  const name = `nr_test_wire_${Date.now()}_${randomBytes(3).toString('hex')}`;
  const direct = new SqlClient(options());
  const execute = statement => direct.execute(statement, { mode: 'execute' });
  const write = `INSERT INTO ${name}.sensor(time,device,counter) VALUES(1,'d1',7)`;
  const sockets = new Set(); let forwardedWrites = 0, droppedResponses = 0, client;
  const proxy = net.createServer(downstream => {
    const upstream = net.connect({ host: options().host, port: options().port });
    for (const socket of [downstream, upstream]) { sockets.add(socket); socket.on('close', () => sockets.delete(socket)); socket.on('error', () => { downstream.destroy(); upstream.destroy(); }); }
    downstream.on('close', () => upstream.destroy());
    upstream.on('close', () => downstream.destroy());
    let buffered = Buffer.alloc(0), dropReply = false;
    downstream.on('data', chunk => {
      buffered = Buffer.concat([buffered, chunk]);
      while (buffered.length >= 4) {
        const length = buffered.readUInt32BE(0);
        if (length > 8 * 1024 * 1024) { downstream.destroy(); upstream.destroy(); return; }
        if (buffered.length < length + 4) return;
        const frame = buffered.subarray(0, length + 4); buffered = buffered.subarray(length + 4);
        if (frame.includes(Buffer.from(write))) { forwardedWrites++; dropReply = true; }
        upstream.write(frame);
      }
    });
    upstream.on('data', chunk => {
      if (dropReply) { droppedResponses++; downstream.destroy(); upstream.destroy(); }
      else downstream.write(chunk);
    });
  });
  try {
    await execute(`CREATE DATABASE ${name}`);
    await execute(`CREATE TABLE ${name}.sensor(device STRING TAG, counter INT64 FIELD)`);
    proxy.listen(0, '127.0.0.1'); await once(proxy, 'listening');
    client = new SqlClient({ ...options(), host: '127.0.0.1', port: proxy.address().port, timeoutMs: 2500 });
    assert.equal((await client.execute('SHOW VERSION')).payload.length, 1);
    await assert.rejects(client.execute(write, { mode: 'execute' }));
    assert.equal(forwardedWrites, 1, 'an uncertain write must not be retried');
    assert.equal(droppedResponses, 1, 'fault must occur after the server responds');
    const resolved = await client.execute(`SELECT counter FROM ${name}.sensor`);
    assert.deepEqual(resolved.payload.map(row => row.counter), ['7']);
    assert.equal(forwardedWrites, 1);
  } finally {
    await client?.close();
    for (const socket of sockets) socket.destroy();
    if (proxy.listening) await new Promise(resolve => proxy.close(resolve));
    try { await execute(`DROP DATABASE IF EXISTS ${name}`); } finally { await direct.close(); }
  }
});
