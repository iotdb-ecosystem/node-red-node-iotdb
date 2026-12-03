'use strict';
const { test } = require('node:test');
const assert = require('node:assert/strict');
const { EventEmitter } = require('node:events');
const { SqlClient } = require('../lib/sql-client');

function setup(overrides = {}, onMessage = () => {}) {
  const workers = [];
  const db = new SqlClient({ maxQueue: 2, timeoutMs: 100, connectTimeoutMs: 100, ...overrides }, {
    workerFactory() {
      const worker = new EventEmitter(); worker.jobs = []; worker.stopped = false;
      worker.postMessage = job => { worker.jobs.push(job); onMessage(worker, job); };
      worker.terminate = async () => { worker.stopped = true; worker.emit('exit', 1); };
      workers.push(worker); setImmediate(() => worker.emit('message', { ready: true })); return worker;
    },
  });
  return { db, workers };
}

test('SQL queue rejects overload and never starts an extra write', async () => {
  const { db, workers } = setup({ maxQueue: 1 });
  const first = db.execute('INSERT INTO example VALUES(1)');
  await assert.rejects(db.execute('INSERT INTO example VALUES(2)'), { code: 'QUEUE_FULL' });
  await assert.rejects(first, { code: 'REQUEST_TIMEOUT' });
  assert.equal(workers.length, 1);
  assert.equal(workers[0].jobs.length, 1);
  assert.equal(workers[0].stopped, true);
  await db.close();
});

test('request timeout terminates its worker, next request gets a fresh connection', async () => {
  let respond = false;
  const { db, workers } = setup({ timeoutMs: 20 }, (worker, job) => {
    if (respond) setImmediate(() => worker.emit('message', { id: job.id, result: { payload: [] } }));
  });
  await assert.rejects(db.execute('SELECT * FROM example'), { code: 'REQUEST_TIMEOUT' });
  respond = true;
  assert.deepEqual(await db.execute('SHOW VERSION'), { payload: [] });
  assert.equal(workers.length, 2);
  await db.close();
});

test('closing rejects queued and in-flight messages and prevents new work', async () => {
  const { db } = setup();
  const first = db.execute('SHOW VERSION'); const second = db.execute('SHOW VERSION');
  const expected = Promise.all([assert.rejects(first, { code: 'CLOSED' }), assert.rejects(second, { code: 'CLOSED' })]);
  await new Promise(resolve => setImmediate(resolve));
  await db.close(); await expected;
  await assert.rejects(db.execute('SHOW VERSION'), { code: 'CLOSED' });
});
