'use strict';
const { Worker } = require('node:worker_threads');
const path = require('node:path');
const { IotdbError } = require('./errors');
const { statementMode } = require('./values');

class SqlClient {
  constructor(config, options = {}) {
    this.config = config;
    this.workerFactory = options.workerFactory || (config => new Worker(path.join(__dirname, 'sql-worker.js'), {
      workerData: config, stdout: true, stderr: true,
      env: { ...process.env, LOG_LEVEL: 'ERROR' },
      resourceLimits: { maxOldGenerationSizeMb: 128 },
    }));
    this.closed = false;
    this.worker = null;
    this.queue = [];
    this.active = false;
    this.sequence = 0;
    this.pending = new Map();
  }

  execute(sql, options = {}) {
    if (this.closed) return Promise.reject(new IotdbError('CLOSED', 'Database configuration is closing'));
    if (this.queue.length + Number(this.active) >= this.config.maxQueue) return Promise.reject(new IotdbError('QUEUE_FULL', 'Database request queue is full'));
    let mode;
    try { mode = statementMode(sql, options.mode || 'auto'); } catch (err) { return Promise.reject(err); }
    return new Promise((resolve, reject) => {
      this.queue.push({ sql, mode, maxRows: options.maxRows || 10000, maxBytes: options.maxBytes || 8388608,
        timeoutMs: this.config.timeoutMs, expires: Date.now() + this.config.timeoutMs, resolve, reject });
      this.drain();
    });
  }

  async start() {
    if (this.worker) return;
    if (this.closed) throw new IotdbError('CLOSED', 'Database configuration is closing');
    const worker = this.workerFactory(this.config);
    this.worker = worker;
    // SDK logging may contain SQL/server messages. Do not forward raw logs.
    worker.stdout?.resume();
    worker.stderr?.resume();
    await new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new IotdbError('CONNECT_TIMEOUT', 'Database connection timed out', true)), this.config.connectTimeoutMs);
      const finish = (err) => { clearTimeout(timer); err ? reject(err) : resolve(); };
      worker.on('message', message => {
        if (message.ready) return finish();
        if (message.startupError) return finish(new IotdbError('CONNECT_FAILED', message.startupError.message));
        const waiting = this.pending.get(message.id);
        if (!waiting) return;
        this.pending.delete(message.id);
        clearTimeout(waiting.timer);
        message.error ? waiting.reject(new IotdbError(message.error.code, message.error.message)) : waiting.resolve(message.result);
      });
      worker.on('error', error => { finish(error); this.failPending(new IotdbError('WORKER_ERROR', 'Database worker failed', true)); });
      worker.on('exit', () => { finish(new IotdbError('WORKER_EXIT', 'Database worker stopped', true)); this.failPending(new IotdbError('WORKER_EXIT', 'Database worker stopped', true)); if (this.worker === worker) this.worker = null; });
    });
  }

  request(job, timeoutMs) {
    const id = ++this.sequence;
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        this.pending.delete(id);
        reject(new IotdbError('REQUEST_TIMEOUT', 'Database request timed out; a write may have completed. It was not retried.', true));
      }, timeoutMs);
      this.pending.set(id, { resolve, reject, timer });
      this.worker.postMessage({ ...job, resolve: undefined, reject: undefined, id });
    });
  }

  async drain() {
    if (this.active || this.closed) return;
    this.active = true;
    while (this.queue.length && !this.closed) {
      const job = this.queue.shift();
      try {
        if (job.expires <= Date.now()) throw new IotdbError('QUEUE_TIMEOUT', 'Database request expired before execution');
        await this.start();
        if (this.closed) throw new IotdbError('CLOSED', 'Database configuration is closing');
        job.resolve(await this.request(job, job.timeoutMs));
      } catch (error) {
        await this.stopWorker();
        job.reject(error);
      }
    }
    this.active = false;
  }

  failPending(error) {
    for (const pending of this.pending.values()) { clearTimeout(pending.timer); pending.reject(error); }
    this.pending.clear();
  }

  async stopWorker() {
    const worker = this.worker;
    this.worker = null;
    this.failPending(new IotdbError('CLOSED', 'Database connection closed'));
    if (worker) await worker.terminate();
  }

  async close() {
    if (this.closed) return;
    this.closed = true;
    for (const job of this.queue.splice(0)) job.reject(new IotdbError('CLOSED', 'Database configuration is closing'));
    if (this.worker && !this.active) {
      try { await this.request({ action: 'close' }, 2000); } catch { /* terminate below */ }
    }
    await this.stopWorker();
  }
}

module.exports = { SqlClient };
