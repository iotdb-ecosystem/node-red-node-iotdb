'use strict';
const { test, after } = require('node:test');
const assert = require('node:assert/strict');
const { once } = require('node:events');
const { Consumer } = require('../lib/consumer');
const { IotdbError } = require('../lib/errors');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { randomUUID } = require('node:crypto');
const stateDir = fs.mkdtempSync(path.join(os.tmpdir(), 'iotdb-state-test-'));
after(() => {
  if (path.dirname(path.resolve(stateDir)) !== path.resolve(os.tmpdir()) || !path.basename(stateDir).startsWith('iotdb-state-test-')) throw new Error('Unexpected cleanup path');
  fs.rmSync(stateDir, { recursive: true, force: true });
});

function harness(config = {}) {
  let polls = 0, commits = 0, closes = 0;
  const bridge = { open: async () => {}, poll: async () => ({ token: `raw-${++polls}`, rows: [{ timestamp: '1' }], schemas: {} }),
    ack: async () => { commits++; return { committed: true }; }, close: async () => { closes++; } };
  const consumer = new Consumer({ host: '127.0.0.1', port: 6667, topic: 'example', model: 'tree', groupId: randomUUID(), consumerId: 'consumer', stateDir, maxInFlight: 1, ackMode: 'manual', ...config }, () => bridge);
  return { consumer, bridge, counts: () => ({ polls, commits, closes }) };
}

test('manual ACK commits only after downstream feedback, duplicate ACK is idempotent', async () => {
  const { consumer, counts } = harness();
  const data = once(consumer, 'data');
  consumer.start();
  const [message] = await data;
  assert.equal(counts().commits, 0);
  await Promise.all([consumer.ack(message.iotdb.ackToken), consumer.ack(message.iotdb.ackToken)]);
  assert.equal(counts().commits, 1);
  assert.deepEqual(await consumer.ack(message.iotdb.ackToken), { duplicate: true });
  await consumer.close();
  assert.equal(counts().closes, 1);
});

test('pending limit prevents another poll; foreign tokens cannot commit', async () => {
  const { consumer, counts } = harness();
  const data = once(consumer, 'data'); consumer.start();
  await data;
  await new Promise(resolve => setTimeout(resolve, 130));
  assert.equal(counts().polls, 1);
  await assert.rejects(consumer.ack('foreign:token'), { code: 'UNKNOWN_ACK' });
  assert.equal(counts().commits, 0);
  await consumer.close();
});

test('failed ACK retains pending message and permits explicit retry', async () => {
  const { consumer, bridge } = harness();
  const data = once(consumer, 'data'); consumer.start();
  const [message] = await data;
  bridge.ack = async () => { throw new IotdbError('COMMIT_FAILED', 'temporary'); };
  await assert.rejects(consumer.ack(message.iotdb.ackToken), { code: 'COMMIT_FAILED' });
  assert.equal(consumer.inFlight.size, 1);
  bridge.ack = async () => ({ committed: true });
  await consumer.ack(message.iotdb.ackToken);
  assert.equal(consumer.inFlight.size, 0);
  await consumer.close();
});

test('closing while connection is opening closes it and emits no data', async () => {
  const { consumer, bridge, counts } = harness();
  let release;
  bridge.open = () => new Promise(resolve => { release = resolve; });
  let received = 0; consumer.on('data', () => received++);
  consumer.start();
  const closing = consumer.close(); release(); await closing;
  assert.equal(received, 0);
  assert.equal(counts().polls, 0);
});

test('unsupported server capability is terminal and not an infinite reconnect loop', async () => {
  const { consumer, bridge } = harness();
  bridge.open = async () => { throw new IotdbError('UNSUPPORTED', 'Subscription is disabled'); };
  const failure = once(consumer, 'failure'); consumer.start(); await failure;
  await new Promise(resolve => setImmediate(resolve));
  assert.equal(consumer.terminal, true);
  await consumer.close();
});

test('lost connection stops rather than silently resubscribing at a new tail', async () => {
  const { consumer, bridge, counts } = harness();
  bridge.poll = async () => { throw new IotdbError('BRIDGE_EXIT', 'lost process', true); };
  const failed = once(consumer, 'failure'); consumer.start();
  const [error] = await failed;
  assert.equal(error.code, 'RECOVERY_REQUIRED');
  assert.equal(error.retryable, false);
  assert.equal(consumer.terminal, true);
  assert.equal(consumer.timer, undefined);
  assert.equal(counts().closes, 1);
  await consumer.close();
});

test('a fresh process/redeploy cannot silently reuse an earlier topic/group; no credentials in state', async () => {
  const first = harness({ password: 'test-state-secret' });
  const received = once(first.consumer, 'data'); first.consumer.start(); await received; await first.consumer.close();
  const second = harness({ ...first.consumer.config, consumerId: 'different-consumer' });
  let opened = false; second.bridge.open = async () => { opened = true; };
  const failed = once(second.consumer, 'failure'); second.consumer.start();
  assert.equal((await failed)[0].code, 'RECOVERY_REQUIRED');
  assert.equal(opened, false);
  const saved = fs.readFileSync(first.consumer.state.file, 'utf8');
  assert.equal(saved.includes('test-state-secret'), false);
  await second.consumer.close();
});

test('state persistence failure prevents all network activity', async () => {
  const { consumer, bridge } = harness({ stateDir: 'relative-path' });
  let opened = false; bridge.open = async () => { opened = true; };
  const failed = once(consumer, 'failure'); consumer.start();
  assert.equal((await failed)[0].code, 'STATE_DIR_REQUIRED');
  assert.equal(opened, false);
  await consumer.close();
});

test('provider failure is observed while paused without sending a data poll', async () => {
  const { consumer, bridge, counts } = harness();
  bridge.health = async () => { throw new IotdbError('CONNECTION_LOST', 'no available providers', true); };
  consumer.pause();
  const failed = once(consumer, 'failure'); consumer.start();
  assert.equal((await failed)[0].code, 'RECOVERY_REQUIRED');
  assert.equal(counts().polls, 0);
  assert.equal(consumer.terminal, true);
  await consumer.close();
});
