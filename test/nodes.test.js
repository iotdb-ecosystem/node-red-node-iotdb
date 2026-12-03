'use strict';
const { test, afterEach } = require('node:test');
const assert = require('node:assert/strict');
const { once } = require('node:events');
const helper = require('node-red-node-test-helper');
const nodes = require('../nodes/iotdb');
helper.init(require.resolve('node-red'));
afterEach(async () => { await helper.unload(); });

const flow = [
  { id: 'flow', type: 'tab', label: 'tests' },
  { id: 'server', type: 'iotdb-server', host: '127.0.0.1', port: 6667, model: 'tree' },
  { id: 'query', type: 'iotdb-operator', z: 'flow', server: 'server', mode: 'query', wires: [['out']] },
  { id: 'out', type: 'helper', z: 'flow' },
  { id: 'catch', type: 'catch', z: 'flow', scope: ['query'], wires: [['errors']] },
  { id: 'errors', type: 'helper', z: 'flow' },
  { id: 'complete', type: 'complete', z: 'flow', scope: ['query'], wires: [['completed']] },
  { id: 'completed', type: 'helper', z: 'flow' },
];
const credentials = { server: { username: 'test-user', password: 'unit-test-secret' } };
for (const node of flow) if (node.z) { node.x = 100; node.y = 100; }

test('real Node-RED runtime: one output and one Complete after async SQL finishes', { timeout: 5000 }, async () => {
  await helper.load(nodes, flow, credentials);
  let finish;
  helper.getNode('server').sql.execute = () => new Promise(resolve => { finish = resolve; });
  let outputCount = 0, completeCount = 0;
  helper.getNode('out').on('input', () => outputCount++);
  helper.getNode('completed').on('input', () => completeCount++);
  const output = once(helper.getNode('out'), 'input');
  const complete = once(helper.getNode('completed'), 'input');
  helper.getNode('query').receive({ topic: 'SHOW VERSION', traceId: 'trace-123' });
  await new Promise(resolve => setImmediate(resolve));
  assert.equal(outputCount, 0); assert.equal(completeCount, 0);
  finish({ payload: [{ version: '2' }], metadata: { operation: 'query', model: 'tree' } });
  const [message] = await output; await complete;
  assert.equal(message.traceId, 'trace-123');
  assert.deepEqual(message.payload, [{ version: '2' }]);
  await new Promise(resolve => setImmediate(resolve));
  assert.equal(outputCount, 1); assert.equal(completeCount, 1);
});

test('real Node-RED runtime: failed SQL reaches Catch with context and redacted credential', { timeout: 5000 }, async () => {
  await helper.load(nodes, flow, credentials);
  helper.getNode('server').sql.execute = async () => { throw new Error('unit-test-secret failed'); };
  const caught = once(helper.getNode('errors'), 'input');
  helper.getNode('query').receive({ topic: 'INVALID', traceId: 'failure-trace' });
  const [message] = await caught;
  assert.equal(message.traceId, 'failure-trace');
  assert.equal(message.error.source.id, 'query');
  assert.equal(message.error.message.includes('unit-test-secret'), false);
  assert.equal(message.iotdb.error.code, 'DATABASE_ERROR');
});

test('closing a single operator does not close its shared server connection', { timeout: 5000 }, async () => {
  await helper.load(nodes, flow, credentials);
  const server = helper.getNode('server');
  let closes = 0;
  server.sql.close = async () => { closes++; };
  helper.getNode('query').emit('close', false, () => {});
  assert.equal(closes, 0);
  assert.equal(server.closed, false);
});
