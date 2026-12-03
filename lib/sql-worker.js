'use strict';
// A worker owns its SDK connection. Terminating a timed-out worker also closes
// its sockets, without touching connections belonging to another config node.
const { parentPort, workerData } = require('node:worker_threads');
const { Session, TableSession } = require('@iotdb/client');
const { datasetShape, readRow, installBinaryCompatibility } = require('./sdk-compat');
const { IotdbError, safeError } = require('./errors');

const config = workerData;
const SessionType = config.model === 'table' ? TableSession : Session;
const session = new SessionType({
  host: config.host, port: config.port,
  username: config.username, password: config.password,
  // This dialect option is used by the pinned official SDK's TableSessionPool.
  sqlDialect: config.model, timezone: config.timezone || 'UTC', fetchSize: 512,
  enableSSL: config.tls === true,
  sslOptions: config.tls ? { rejectUnauthorized: true, ...(config.ca ? { ca: Buffer.from(config.ca) } : {}) } : undefined,
});
installBinaryCompatibility(session);

async function execute(job) {
  if (job.mode === 'execute') {
    await session.executeNonQueryStatement(job.sql);
    return { payload: { success: true }, metadata: { operation: 'execute', model: config.model } };
  }
  const dataset = await session.executeQueryStatement(job.sql, job.timeoutMs);
  try {
    const shape = datasetShape(dataset);
    const rows = [];
    let bytes = 2;
    while (await dataset.hasNext()) {
      if (rows.length >= job.maxRows) throw new IotdbError('RESULT_LIMIT', `Query exceeds ${job.maxRows} rows; add a time predicate and LIMIT`);
      const row = readRow(dataset, shape);
      bytes += Buffer.byteLength(JSON.stringify(row)) + 1;
      if (bytes > job.maxBytes) throw new IotdbError('RESULT_LIMIT', `Query exceeds ${job.maxBytes} bytes; narrow the query`);
      rows.push(row);
    }
    return { payload: rows, metadata: { operation: 'query', model: config.model, columns: shape.outputColumns, rowCount: rows.length } };
  } finally {
    await dataset.close();
  }
}

parentPort.on('message', async job => {
  try {
    if (job.action === 'close') {
      await session.close();
      parentPort.postMessage({ id: job.id, result: true });
      parentPort.close();
    } else {
      parentPort.postMessage({ id: job.id, result: await execute(job) });
    }
  } catch (error) {
    const safe = safeError(error, [config.password, job.sql]);
    parentPort.postMessage({ id: job.id, error: { code: safe.code, message: safe.message } });
  }
});

(async () => {
  await session.open();
  if (config.model === 'table' && config.database) {
    await session.executeNonQueryStatement(`USE "${config.database.replace(/"/g, '""')}"`);
  }
  parentPort.postMessage({ ready: true });
})().catch(error => {
  const safe = safeError(error, [config.password]);
  parentPort.postMessage({ startupError: { code: safe.code, message: safe.message } });
});
