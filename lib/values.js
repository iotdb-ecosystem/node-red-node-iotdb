'use strict';
const { IotdbError } = require('./errors');

function valueToJson(value, type) {
  if (value === null || value === undefined) return null;
  if (typeof value === 'bigint') return value.toString();
  if (type === 'INT64' || type === 'TIMESTAMP') {
    if (typeof value === 'number' && !Number.isSafeInteger(value)) {
      throw new IotdbError('UNSAFE_INTEGER', 'The SDK returned an unsafe INT64/timestamp; refusing to emit a rounded result');
    }
    return String(value);
  }
  if (Buffer.isBuffer(value)) return `0x${value.toString('hex')}`;
  if (type === 'BLOB') throw new IotdbError('SDK_INCOMPATIBLE', 'SDK did not preserve BLOB bytes; refusing a corrupted result');
  if (typeof value === 'number' && !Number.isFinite(value)) return String(value);
  if (value instanceof Date) return type === 'DATE' ? value.toISOString().slice(0, 10) : value.toISOString();
  return value;
}

function uniqueColumns(names, types) {
  const used = new Set();
  return names.map((name, i) => {
    let key = String(name);
    let suffix = 2;
    while (used.has(key)) key = `${name}#${suffix++}`;
    used.add(key);
    return { name, key, type: types[i] || 'UNKNOWN' };
  });
}

function statementMode(sql, mode) {
  if (typeof sql !== 'string' || !sql.trim() || Buffer.byteLength(sql) > 1024 * 1024) {
    throw new IotdbError('INVALID_SQL', 'SQL must be a non-empty string of at most 1 MiB');
  }
  const leading = sql.replace(/^(?:\s|--[^\r\n]*(?:\r?\n|$)|\/\*[\s\S]*?\*\/)+/, '');
  if (/^(?:USE\b|SET(?:\s|\/\*[\s\S]*?\*\/|--[^\r\n]*(?:\r?\n|$))+SQL_DIALECT\b)/i.test(leading)) {
    throw new IotdbError('SESSION_STATE', 'Set the model/database in the server configuration; USE and SET SQL_DIALECT are not allowed on a shared session');
  }
  if (!['auto', 'query', 'execute'].includes(mode)) throw new IotdbError('INVALID_MODE', 'Mode must be auto, query or execute');
  return mode === 'auto' ? (/^(SELECT|SHOW|LIST|COUNT|EXPLAIN|DESCRIBE|DESC)\b/i.test(leading) ? 'query' : 'execute') : mode;
}

module.exports = { valueToJson, uniqueColumns, statementMode };
