'use strict';
const { EventEmitter } = require('node:events');
const { randomUUID } = require('node:crypto');
const { BridgeClient } = require('./bridge-client');
const { IotdbError } = require('./errors');
const { SubscriptionState } = require('./subscription-state');

class Consumer extends EventEmitter {
  constructor(config, factory = config => new BridgeClient(config)) {
    super();
    this.config = config;
    this.factory = factory;
    this.closed = false;
    this.paused = false;
    this.terminal = false;
    this.inFlight = new Map();
    this.committed = new Set();
    this.acks = new Map();
    this.generation = randomUUID();
  }

  start() { if (!this.loop) this.loop = this.tick(); }
  status(state) { this.emit('status', { state, inFlight: this.inFlight.size }); }

  schedule(ms) {
    if (!this.closed && !this.terminal) this.timer = setTimeout(() => { this.loop = this.tick(); }, ms);
  }

  async tick() {
    if (this.closed || this.terminal) return;
    try {
      if (!this.bridge) {
        this.status('connecting');
        // The marker is created before any attempt that could subscribe. Even
        // a failed/ambiguous handshake requires reconciliation on restart.
        this.state ||= new SubscriptionState(this.config);
        this.state.begin();
        const bridge = this.factory(this.config);
        this.bridge = bridge;
        await bridge.open();
        if (this.closed) { await bridge.close(); return; }
      }
      if (this.bridge.stopped) throw this.bridge.lastError || new IotdbError('BRIDGE_CLOSED', 'Subscription connection closed', true);
      // SDK poll() may swallow transport errors. Check its provider state even
      // while paused or waiting for downstream ACK, when no new poll is sent.
      await this.bridge.health?.();
      if (this.paused) { this.status('paused'); this.schedule(200); return; }
      if (this.inFlight.size >= this.config.maxInFlight) { this.status('waiting for ACK'); this.schedule(100); return; }
      this.status('subscribed');
      const batch = await this.bridge.poll();
      if (this.closed) return;
      if (batch.token) {
        const token = `${this.generation}:${batch.token}`;
        this.inFlight.set(token, batch.token);
        const message = { topic: this.config.topic, payload: batch.rows,
          iotdb: { model: this.config.model, consumerGroupId: this.config.groupId, consumerId: this.config.consumerId,
            ackToken: token, schemas: batch.schemas, messageCount: batch.messageCount,
            timestampPrecision: this.config.timestampPrecision, acknowledgement: this.config.ackMode } };
        this.emit('data', message);
        if (this.config.ackMode === 'delivery') await this.ack(token);
      }
      this.schedule(batch.empty || batch.blocked ? 100 : 0);
    } catch (error) {
      if (this.closed) return;
      const bridge = this.bridge;
      this.bridge = null;
      await bridge?.close();
      this.inFlight.clear();
      this.committed.clear();
      this.generation = randomUUID();
      const failure = error.retryable ? new IotdbError('RECOVERY_REQUIRED',
        'Subscription connection was lost. Automatic resubscription is stopped because the server may have discarded group progress. Reconcile and replay before restarting.') : error;
      this.terminal = true;
      this.emit('failure', failure);
      this.status('error');
    }
  }

  async ack(token) {
    if (this.closed) throw new IotdbError('CLOSED', 'Consumer is closing');
    if (typeof token !== 'string' || token.length > 200) throw new IotdbError('INVALID_ACK', 'Provide msg.iotdb.ackToken from this consumer');
    if (this.committed.has(token)) return { duplicate: true };
    if (this.acks.has(token)) return this.acks.get(token);
    const raw = this.inFlight.get(token);
    if (!raw || !this.bridge) throw new IotdbError('UNKNOWN_ACK', 'ACK token is expired or belongs to another consumer');
    const bridge = this.bridge;
    const operation = (async () => {
      const result = await bridge.ack(raw);
      if (bridge !== this.bridge) throw new IotdbError('UNKNOWN_ACK', 'Subscription connection changed during ACK; wait for redelivery');
      this.inFlight.delete(token);
      this.committed.add(token);
      if (this.committed.size > 1024) this.committed.delete(this.committed.values().next().value);
      return result;
    })();
    this.acks.set(token, operation);
    try { return await operation; } finally { this.acks.delete(token); }
  }

  pause() { this.paused = true; this.status('paused'); }
  resume() { this.paused = false; if (!this.terminal) this.status('subscribed'); }

  async close() {
    if (this.closed) return this.closing;
    this.closed = true;
    clearTimeout(this.timer);
    this.closing = (async () => {
      await this.bridge?.close();
      await this.loop?.catch(() => {});
      this.inFlight.clear();
      this.committed.clear();
      this.status('closed');
    })();
    return this.closing;
  }
}

module.exports = { Consumer };
