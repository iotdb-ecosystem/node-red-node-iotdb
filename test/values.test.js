'use strict';
const { test } = require('node:test');
const assert = require('node:assert/strict');
const { valueToJson, uniqueColumns, statementMode } = require('../lib/values');
const { datasetShape, readRow } = require('../lib/sdk-compat');
const { safeError } = require('../lib/errors');

test('JSON conversion preserves INT64 boundaries, NULL, blobs and nonfinite values', () => {
  assert.equal(valueToJson(9223372036854775807n, 'INT64'), '9223372036854775807');
  assert.equal(valueToJson(-9223372036854775808n, 'INT64'), '-9223372036854775808');
  assert.equal(valueToJson(null, 'INT64'), null);
  assert.equal(valueToJson(Buffer.from([0, 255]), 'BLOB'), '0x00ff');
  assert.equal(valueToJson(Infinity, 'DOUBLE'), 'Infinity');
  assert.throws(() => valueToJson(Number(9223372036854775807n), 'INT64'), { code: 'UNSAFE_INTEGER' });
});

test('column naming and prototype-like aliases never overwrite another field', () => {
  assert.deepEqual(uniqueColumns(['x', 'x', 'x#2', '__proto__'], []).map(x => x.key), ['x', 'x#2', 'x#2#2', '__proto__']);
});

test('literal SQL modes handle leading comments and reject shared-session mutation', () => {
  assert.equal(statementMode('/* note */ -- another\n SHOW VERSION', 'auto'), 'query');
  assert.equal(statementMode('INSERT INTO root.t.d(time,x) VALUES(1,2)', 'auto'), 'execute');
  assert.equal(statementMode('CREATE TOPIC x', 'execute'), 'execute');
  assert.throws(() => statementMode(' /* comment */ USE other', 'auto'), { code: 'SESSION_STATE' });
  assert.throws(() => statementMode('SET SQL_DIALECT=table', 'execute'), { code: 'SESSION_STATE' });
  assert.throws(() => statementMode('SET /* change */ SQL_DIALECT=table', 'execute'), { code: 'SESSION_STATE' });
  assert.throws(() => statementMode('', 'query'), { code: 'INVALID_SQL' });
});

test('pinned SDK adapter preserves ns time and logical duplicate/reordered columns', () => {
  const dataset = {
    ignoreTimeStamp: false, columnIndex2TsBlockColumnIndexList: [1, 0, 1],
    currentRows: [[1794133480573123456n, 11, 22]], currentRowIndex: 0,
    getColumnNames: () => ['b', 'a', 'b'], getColumnTypes: () => ['INT32', 'INT32', 'INT32'],
    next() { this.currentRowIndex++; },
  };
  assert.deepEqual(readRow(dataset, datasetShape(dataset)), { Time: '1794133480573123456', b: 22, a: 11, 'b#2': 22 });
  assert.equal(dataset.currentRowIndex, 1);
});

test('aggregates and SHOW do not acquire a fabricated zero timestamp', () => {
  const dataset = { ignoreTimeStamp: true, columnIndex2TsBlockColumnIndexList: [0], currentRows: [[3n]], currentRowIndex: 0,
    getColumnNames: () => ['count(x)'], getColumnTypes: () => ['INT64'], next() { this.currentRowIndex++; } };
  assert.deepEqual(readRow(dataset, datasetShape(dataset)), { 'count(x)': '3' });
  assert.throws(() => datasetShape({ ignoreTimeStamp: undefined }), { code: 'SDK_INCOMPATIBLE' });
});

test('errors redact the active credential and remove control characters', () => {
  const err = safeError(new Error('login sensitive-value\nfailed'), ['sensitive-value']);
  assert.equal(err.message, 'login [redacted] failed');
});
