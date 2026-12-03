'use strict';
const fs = require('node:fs');
const path = require('node:path');
const { createHash } = require('node:crypto');
const { IotdbError } = require('./errors');

// A durable, conservative restart interlock. Until recovery is certified for
// this server, a process/redeploy must not silently start the group at the tail.
// This is NOT an offset checkpoint or a promise of durable message delivery.
class SubscriptionState {
  constructor(config) {
    if (!config.stateDir || !path.isAbsolute(config.stateDir)) {
      throw new IotdbError('STATE_DIR_REQUIRED', 'Subscription requires a persistent absolute state directory');
    }
    this.identity = { host: config.host, port: config.port, model: config.model,
      topic: config.topic, groupId: config.groupId };
    const key = createHash('sha256').update(JSON.stringify(this.identity)).digest('hex');
    this.directory = config.stateDir;
    this.file = path.join(this.directory, `${key}.json`);
    this.consumerId = config.consumerId;
  }

  begin() {
    let handle;
    try {
      fs.mkdirSync(this.directory, { recursive: true, mode: 0o700 });
      handle = fs.openSync(this.file, 'wx', 0o600);
      fs.writeFileSync(handle, JSON.stringify({ version: 1, identity: this.identity,
        consumerId: this.consumerId, attemptedAt: new Date().toISOString(),
        state: 'recovery-required-on-restart' }) + '\n');
      fs.fsyncSync(handle);
      fs.closeSync(handle); handle = undefined;
      // Linux production target: persist the directory entry before network IO.
      if (process.platform !== 'win32') {
        const directory = fs.openSync(this.directory, 'r');
        try { fs.fsyncSync(directory); } finally { fs.closeSync(directory); }
      }
    } catch (error) {
      if (handle !== undefined) fs.closeSync(handle);
      if (error.code === 'EEXIST') throw new IotdbError('RECOVERY_REQUIRED',
        'This topic/group has an earlier subscription attempt. Server close or inactivity can remove its progress. Reconcile and replay the data before explicitly starting a new subscription. See the recovery runbook.');
      throw new IotdbError('STATE_WRITE_FAILED', 'Cannot persist subscription restart state; no subscription was started');
    }
  }
}

module.exports = { SubscriptionState };
