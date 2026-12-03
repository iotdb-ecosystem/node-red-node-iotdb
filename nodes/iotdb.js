'use strict';
const fs = require('node:fs');
const path = require('node:path');
const { SqlClient } = require('../lib/sql-client');
const { Consumer } = require('../lib/consumer');
const { IotdbError, integer, safeError } = require('../lib/errors');

module.exports = function (RED) {
  function Server(config) {
    RED.nodes.createNode(this, config);
    this.consumers = new Set();
    this.closed = false;
    try {
      const credentials = this.credentials || {};
      if (!credentials.username || !credentials.password) throw new IotdbError('CREDENTIALS_REQUIRED', 'Set database username and password in the server credentials');
      if (!['tree', 'table'].includes(config.model || 'tree')) throw new IotdbError('INVALID_MODEL', 'Model must be tree or table');
      if (!['ms', 'us', 'ns'].includes(config.timestampPrecision || 'ms')) throw new IotdbError('INVALID_CONFIG', 'Timestamp precision must be ms, us or ns');
      if (!config.host || /[\s\x00]/.test(config.host)) throw new IotdbError('INVALID_HOST', 'Set a valid host name or IP address');
      this.options = {
        host: config.host, port: integer(config.port, 6667, 1, 65535, 'port'),
        username: credentials.username, password: credentials.password,
        model: config.model || 'tree', database: config.database || '',
        timestampPrecision: config.timestampPrecision || 'ms',
        timeoutMs: integer(config.timeoutMs, 15000, 1000, 300000, 'request timeout'),
        connectTimeoutMs: integer(config.connectTimeoutMs, 10000, 1000, 60000, 'connection timeout'),
        maxQueue: integer(config.maxQueue, 32, 1, 1024, 'queue size'),
        tls: config.tls === true, ca: config.tls && config.caFile ? fs.readFileSync(config.caFile) : undefined,
        javaPath: config.javaPath || '', sdkClasspath: config.sdkClasspath || '',
      };
      this.sql = new SqlClient(this.options);
    } catch (error) { this.configError = safeError(error, [this.credentials?.password]); }
    this.on('close', (removed, done) => {
      this.closed = true;
      Promise.allSettled([...this.consumers].map(consumer => consumer.close()).concat(this.sql?.close() || []))
        .then(() => done());
    });
  }
  RED.nodes.registerType('iotdb-server', Server, { credentials: { username: { type: 'text' }, password: { type: 'password' } } });

  function Operator(config) {
    RED.nodes.createNode(this, config);
    const node = this;
    const server = RED.nodes.getNode(config.server);
    let maxRows, maxBytes, invalid;
    try {
      maxRows = integer(config.maxRows, 10000, 1, 100000, 'maximum rows');
      maxBytes = integer(config.maxBytes, 8388608, 1024, 67108864, 'maximum bytes');
    } catch (err) { invalid = err; }
    let closing = false;
    node.on('input', async (msg, send, done) => {
      send = send || node.send.bind(node);
      done = done || (error => { if (error) node.error(error, msg); });
      try {
        if (closing || server?.closed) throw new IotdbError('CLOSED', 'Node is closing');
        if (!server) throw new IotdbError('SERVER_REQUIRED', 'Select an IoTDB server');
        if (server.configError || invalid) throw server.configError || invalid;
        node.status({ fill: 'blue', shape: 'dot', text: 'executing' });
        const result = await server.sql.execute(config.sql || msg.topic, { mode: config.mode || 'auto', maxRows, maxBytes });
        if (closing) throw new IotdbError('CLOSED', 'Node closed during the request');
        msg.payload = result.payload;
        msg.iotdb = { ...result.metadata, timestampPrecision: server.options.timestampPrecision };
        send(msg);
        node.status({ fill: 'green', shape: 'dot', text: 'ready' });
        done();
      } catch (error) {
        const safe = safeError(error, [server?.options?.password]);
        node.status({ fill: 'red', shape: 'ring', text: safe.code });
        msg.iotdb = { error: { code: safe.code, retryable: safe.retryable } };
        done(safe);
      }
    });
    node.on('close', () => { closing = true; node.status({}); });
  }
  RED.nodes.registerType('iotdb-operator', Operator);

  function ConsumerNode(config) {
    RED.nodes.createNode(this, config);
    const node = this;
    const server = RED.nodes.getNode(config.server);
    let consumer, invalid;
    try {
      if (!server) throw new IotdbError('SERVER_REQUIRED', 'Select an IoTDB server');
      if (server.configError) throw server.configError;
      for (const key of ['topic', 'groupId', 'consumerId']) {
        if (typeof config[key] !== 'string' || !/^[a-zA-Z0-9_][a-zA-Z0-9_-]{0,127}$/.test(config[key])) throw new IotdbError('INVALID_CONFIG', `${key} must be a stable identifier of 1–128 letters, digits, underscores or hyphens`);
      }
      if (!['manual', 'delivery'].includes(config.ackMode || 'manual')) throw new IotdbError('INVALID_CONFIG', 'ACK mode must be manual or delivery');
      consumer = new Consumer({ ...server.options, topic: config.topic, groupId: config.groupId, consumerId: config.consumerId,
        stateDir: RED.settings.userDir ? path.join(RED.settings.userDir, 'iotdb-subscriptions') : undefined,
        ackMode: config.ackMode || 'manual',
        pollMs: integer(config.pollMs, 1000, 100, 5000, 'poll timeout'),
        maxInFlight: integer(config.maxInFlight, 4, 1, 64, 'maximum unacknowledged batches'),
        maxRows: integer(config.maxRows, 10000, 1, 100000, 'maximum batch rows'),
        maxBytes: integer(config.maxBytes, 8388608, 1024, 67108864, 'maximum batch bytes'),
      });
      server.consumers.add(consumer);
      consumer.on('data', msg => node.send(msg));
      consumer.on('failure', err => {
        const error = safeError(err, [server.options.password]);
        node.error(error, { topic: config.topic, iotdb: { model: server.options.model, error: { code: error.code, retryable: error.retryable } } });
      });
      consumer.on('status', ({ state, inFlight }) => node.status({ fill: state === 'error' ? 'red' : state === 'subscribed' ? 'green' : 'yellow', shape: state === 'subscribed' ? 'dot' : 'ring', text: `${state} (${inFlight})` }));
      consumer.start();
    } catch (error) { invalid = error; node.status({ fill: 'red', shape: 'ring', text: error.code || 'configuration error' }); }
    node.on('input', async (msg, send, done) => {
      done = done || (error => { if (error) node.error(error, msg); });
      try {
        if (invalid) throw invalid;
        const action = msg.iotdb?.action || (msg.iotdb?.ackToken ? 'ack' : undefined);
        if (action === 'ack') await consumer.ack(msg.iotdb.ackToken);
        else if (action === 'pause') consumer.pause();
        else if (action === 'resume') consumer.resume();
        else throw new IotdbError('INVALID_ACTION', 'Use msg.iotdb.action = ack, pause or resume');
        done();
      } catch (error) { done(safeError(error, [server?.options?.password])); }
    });
    node.on('close', (removed, done) => {
      Promise.resolve(consumer?.close()).catch(error => node.warn(safeError(error, [server?.options?.password]).message))
        .finally(() => { server?.consumers.delete(consumer); node.status({}); done(); });
    });
  }
  RED.nodes.registerType('iotdb-consumer', ConsumerNode);
};
