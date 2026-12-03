'use strict';

class IotdbError extends Error {
  constructor(code, message, retryable = false) {
    super(message);
    this.name = 'IotdbError';
    this.code = code;
    this.retryable = retryable;
  }
}

function safeError(error, secrets = []) {
  let message = String(error?.message || error || 'Unknown database error');
  for (const secret of secrets) {
    if (typeof secret === 'string' && secret.length) message = message.split(secret).join('[redacted]');
  }
  message = message.replace(/[\r\n\t]+/g, ' ').slice(0, 600);
  return new IotdbError(error?.code || 'DATABASE_ERROR', message, error?.retryable === true);
}

function integer(value, fallback, min, max, name) {
  const n = value === undefined || value === '' ? fallback : Number(value);
  if (!Number.isInteger(n) || n < min || n > max) {
    throw new IotdbError('INVALID_CONFIG', `${name} must be an integer between ${min} and ${max}`);
  }
  return n;
}

module.exports = { IotdbError, safeError, integer };
