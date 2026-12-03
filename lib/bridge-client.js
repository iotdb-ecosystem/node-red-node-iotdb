'use strict';
const { spawn } = require('node:child_process');
const { EventEmitter } = require('node:events');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { IotdbError, safeError } = require('./errors');

class BridgeClient extends EventEmitter {
  constructor(config) {
    super();
    this.config = config;
    this.pending = new Map();
    this.sequence = 0;
    this.child = null;
    this.stopped = false;
    this.buffer = '';
  }

  async open() {
    const config = this.config;
    const sdk = config.sdkClasspath || process.env.IOTDB_SUBSCRIPTION_CLASSPATH;
    if (!sdk) throw new IotdbError('SDK_REQUIRED', 'Configure the matching Java subscription SDK classpath (IOTDB_SUBSCRIPTION_CLASSPATH)');
    if (config.tls) throw new IotdbError('UNSUPPORTED_TLS', 'This subscription bridge does not support native RPC TLS; use a protected network or SSH tunnel');
    this.directory = fs.mkdtempSync(path.join(os.tmpdir(), 'iotdb-consumer-'));
    const jar = path.join(__dirname, '../bridge/target/iotdb-bridge.jar');
    const compiled = fs.existsSync(jar);
    const args = ['-Xms16m', '-Xmx128m', '-Dfile.encoding=UTF-8', '-cp', compiled ? `${jar}${path.delimiter}${sdk}` : sdk,
      compiled ? 'IotdbSubscriptionBridge' : path.join(__dirname, '../bridge/src/IotdbSubscriptionBridge.java')];
    const env = Object.fromEntries(Object.entries(process.env).filter(([key]) => /^(PATH|JAVA_HOME|SYSTEMROOT|WINDIR|TEMP|TMP|TMPDIR|HOME|LANG|LC_ALL|TZ)$/i.test(key)));
    const child = spawn(config.javaPath || 'java', args, { stdio: ['pipe', 'pipe', 'pipe'], windowsHide: true, env });
    this.child = child;
    this.exited = new Promise(resolve => child.once('close', resolve));
    child.stdout.setEncoding('utf8');
    child.stdout.on('data', text => this.receive(text));
    child.stderr.resume(); // SDK diagnostics can include credentials; never relay them.
    child.stdin.on('error', () => this.abort(new IotdbError('BRIDGE_PIPE', 'Java bridge input closed', true)));
    child.on('error', () => this.abort(new IotdbError('JAVA_UNAVAILABLE', 'Cannot start Java; check the configured executable and SDK classpath')));
    child.on('exit', () => {
      this.stopped = true;
      this.lastError ||= new IotdbError('BRIDGE_EXIT', this.initialized ? 'Java subscription process exited' : 'Java bridge exited during startup; verify Java 17+ and the matching SDK classpath', this.initialized === true);
      this.rejectPending(this.lastError);
    });
    const result = await this.request('init', [config.host, config.port, config.username, config.password, config.model,
      config.topic, config.groupId, config.consumerId, config.pollMs, config.maxInFlight,
      config.maxRows, config.maxBytes, config.connectTimeoutMs, this.directory], config.connectTimeoutMs + 15000);
    this.initialized = true;
    return result;
  }

  receive(text) {
    this.buffer += text;
    if (Buffer.byteLength(this.buffer) > this.config.maxBytes + 65536) return this.abort(new IotdbError('PROTOCOL_LIMIT', 'Java response exceeds the configured byte limit'));
    let index;
    while ((index = this.buffer.indexOf('\n')) >= 0) {
      const line = this.buffer.slice(0, index);
      this.buffer = this.buffer.slice(index + 1);
      let message;
      try { message = JSON.parse(line); } catch { return this.abort(new IotdbError('PROTOCOL_ERROR', 'Invalid Java bridge response')); }
      const request = this.pending.get(message.id);
      if (!request) continue;
      this.pending.delete(message.id);
      clearTimeout(request.timer);
      if (message.error) {
        const error = safeError(message.error, [this.config.password]);
        const terminal = /BATCH_LIMIT|UNSUPPORTED|UNKNOWN_ACK|INVALID_|not enabled|disabled|not exist|does not exist|authentication|password|permission|privilege|not support/i.test(error.message);
        error.retryable = !terminal && /connect|timeout|timed out|transport|socket|broken|closed|unavailable|network/i.test(error.message);
        request.reject(error);
      } else request.resolve(message.result);
    }
  }

  request(action, fields = [], timeout = this.config.timeoutMs) {
    if (this.stopped || !this.child) return Promise.reject(new IotdbError('BRIDGE_CLOSED', 'Subscription bridge is closed', true));
    if (this.pending.size >= 128) return Promise.reject(new IotdbError('QUEUE_FULL', 'Subscription command queue is full'));
    const id = ++this.sequence;
    const line = [id, action, ...fields.map(value => Buffer.from(String(value ?? ''), 'utf8').toString('base64'))].join('\t') + '\n';
    if (Buffer.byteLength(line) > 65536) return Promise.reject(new IotdbError('REQUEST_LIMIT', 'Subscription configuration is too large'));
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => this.abort(new IotdbError('BRIDGE_TIMEOUT', 'Subscription operation timed out; commit outcome may be unknown', true)), timeout);
      this.pending.set(id, { resolve, reject, timer });
      this.child.stdin.write(line);
    });
  }

  poll() { return this.request('poll', [], this.config.timeoutMs + this.config.pollMs); }
  health() { return this.request('health', [], this.config.timeoutMs + this.config.pollMs); }
  ack(token) { return this.request('ack', [token]); }

  rejectPending(error) {
    for (const pending of this.pending.values()) { clearTimeout(pending.timer); pending.reject(error); }
    this.pending.clear();
  }

  abort(error) {
    this.stopped = true;
    this.lastError = error;
    this.rejectPending(error);
    this.child?.kill();
  }

  async close() {
    if (this.closing) return this.closing;
    this.closing = (async () => {
      if (this.child && !this.stopped) {
        try { await this.request('close', [], 2500); } catch { /* termination below */ }
      }
      this.stopped = true;
      this.rejectPending(new IotdbError('BRIDGE_CLOSED', 'Subscription bridge is closing'));
      if (this.child) {
        this.child.stdin.end();
        const killTimer = setTimeout(() => this.child.kill('SIGKILL'), 1500);
        this.child.kill();
        await this.exited;
        clearTimeout(killTimer);
      }
      if (this.directory) {
        const directory = path.resolve(this.directory);
        if (path.dirname(directory) === path.resolve(os.tmpdir()) && path.basename(directory).startsWith('iotdb-consumer-')) {
          await fs.promises.rm(directory, { recursive: true, force: true, maxRetries: 2 }).catch(() => {});
        }
      }
    })();
    return this.closing;
  }
}

module.exports = { BridgeClient };
