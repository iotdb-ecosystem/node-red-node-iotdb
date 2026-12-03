'use strict';
// Explicit IDs only: cleans resources from an interrupted authorized test.
const { SqlClient } = require('../lib/sql-client');
const { BridgeClient } = require('../lib/bridge-client');
const [model, name] = process.argv.slice(2);
if (!['tree', 'table'].includes(model) || !/^nr_test_(?:gate_|wire_)?[0-9]{13}_[0-9a-f]{6}$/.test(name)) throw new Error('Provide one exact test model and namespace');
const config = { host: process.env.IOTDB_TEST_HOST || '127.0.0.1', port: Number(process.env.IOTDB_TEST_PORT || 6667), username: process.env.IOTDB_TEST_USER || 'root', password: process.env.IOTDB_TEST_PASSWORD,
  model, maxQueue: 4, timeoutMs: 15000, connectTimeoutMs: 10000, topic: `${name}_topic`, groupId: `${name}_g`, consumerId: `${name}_c`, pollMs: 500, maxInFlight: 1, maxRows: 10000, maxBytes: 8388608 };
const db = new SqlClient(config), bridge = new BridgeClient(config);
async function main() {
  const topics = (await db.execute('SHOW TOPICS')).payload;
  if (topics.some(row => Object.values(row).includes(config.topic))) {
    await bridge.open(); await bridge.request('unsubscribe'); await bridge.close();
    await db.execute(`DROP TOPIC ${config.topic}`, { mode: 'execute' });
  }
  await db.execute(model === 'table' ? `DROP DATABASE IF EXISTS ${name}` : `DELETE DATABASE root.${name}`, { mode: 'execute' });
  console.log(JSON.stringify({ cleaned: name, model }));
}
main().catch(error => { console.error(error.message); process.exitCode = 1; }).finally(async () => { await bridge.close(); await db.close(); });
