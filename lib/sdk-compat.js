'use strict';
const { IotdbError } = require('./errors');
const { uniqueColumns, valueToJson } = require('./values');

// Version-gated adapter for the pinned SDK. Its public iterator converts tree
// time to Number and exposes physical rather than logical column order. Keep
// all internal access here, fail closed on shape changes, and regression-test
// against actual server results before changing the SDK dependency.
function datasetShape(dataset) {
  if (require('@iotdb/client/package.json').version !== '2.0.11' ||
      typeof dataset.ignoreTimeStamp !== 'boolean' ||
      !Array.isArray(dataset.columnIndex2TsBlockColumnIndexList)) {
    throw new IotdbError('SDK_INCOMPATIBLE', 'Unsupported SDK result shape; upgrade the compatibility adapter before using this SDK');
  }
  const columns = uniqueColumns(dataset.getColumnNames(), dataset.getColumnTypes());
  const hasTime = !dataset.ignoreTimeStamp;
  const timeKey = columns.some(c => c.key === 'Time') ? '$time' : 'Time';
  return { columns, hasTime, timeKey, outputColumns: hasTime ? [{ name: 'Time', key: timeKey, type: 'TIMESTAMP' }, ...columns] : columns };
}

function readRow(dataset, shape) {
  const raw = dataset.currentRows?.[dataset.currentRowIndex];
  if (!Array.isArray(raw)) throw new IotdbError('SDK_INCOMPATIBLE', 'Unsupported SDK row layout');
  const mapping = dataset.columnIndex2TsBlockColumnIndexList;
  const entries = shape.columns.map((column, i) => {
    const index = mapping[i];
    if (!Number.isInteger(index) || index < -1) throw new IotdbError('SDK_INCOMPATIBLE', 'Unsupported SDK column mapping');
    const value = index === -1 ? (shape.hasTime ? raw[0] : undefined) : raw[index + Number(shape.hasTime)];
    if (value === undefined) throw new IotdbError('SDK_INCOMPATIBLE', 'SDK omitted a mapped column; refusing a partial result');
    return [column.key, valueToJson(value, column.type)];
  });
  if (shape.hasTime) entries.unshift([shape.timeKey, valueToJson(raw[0], 'TIMESTAMP')]);
  dataset.next();
  return Object.fromEntries(entries);
}

function installBinaryCompatibility(session) {
  const original = session.parseQueryResult.bind(session);
  session.parseQueryResult = (blocks, count, types, ignoreTime, mapping) => {
    const binaryIndexes = new Set();
    types.forEach((type, i) => {
      if (type === 'BLOB') binaryIndexes.add(mapping?.length ? mapping[i] : i);
    });
    if (!binaryIndexes.size) return original(blocks, count, types, ignoreTime, mapping);
    const corrected = blocks.map(block => {
      const buffer = Buffer.from(block);
      const physicalCount = buffer.readInt32BE(0);
      if (physicalCount < 0 || physicalCount > buffer.length - 4) throw new IotdbError('SDK_INCOMPATIBLE', 'Invalid TsBlock column header');
      // The server may encode logical BLOB as the common binary/TEXT wire type.
      // Preserve those bytes before the SDK's binary decoder converts TEXT to UTF-8.
      for (const i of binaryIndexes) {
        if (!Number.isInteger(i) || i < 0 || i >= physicalCount) throw new IotdbError('SDK_INCOMPATIBLE', 'Invalid BLOB column mapping');
        if (![5, 10, 11].includes(buffer[4 + i])) throw new IotdbError('SDK_INCOMPATIBLE', 'Unsupported BLOB wire type');
        buffer[4 + i] = 10;
      }
      return buffer;
    });
    return original(corrected, count, types, ignoreTime, mapping);
  };
}

module.exports = { datasetShape, readRow, installBinaryCompatibility };
