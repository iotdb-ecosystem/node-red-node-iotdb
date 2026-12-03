'use strict';
const fs = require('node:fs');
const path = require('node:path');
const { spawnSync } = require('node:child_process');
const sdk = process.env.IOTDB_SUBSCRIPTION_CLASSPATH;
if (!sdk) throw new Error('Set IOTDB_SUBSCRIPTION_CLASSPATH to the matching official Java SDK and its dependencies');
const target = path.join(__dirname, 'target');
fs.mkdirSync(target, { recursive: true });
function run(command, args) {
  const result = spawnSync(command, args, { stdio: 'inherit', windowsHide: true });
  if (result.error) throw result.error;
  if (result.status !== 0) process.exit(result.status || 1);
}
run(process.env.JAVAC || 'javac', ['--release', '17', '-encoding', 'UTF-8', '-cp', sdk, '-d', target, path.join(__dirname, 'src/IotdbSubscriptionBridge.java')]);
const classes = fs.readdirSync(target).filter(name => /^IotdbSubscriptionBridge(?:\$[\w$]+)?\.class$/.test(name)).sort();
run(process.env.JAR || 'jar', ['--create', '--file', path.join(target, 'iotdb-bridge.jar'), '--date=2026-01-01T00:00:00Z', ...classes.flatMap(name => ['-C', target, name])]);
console.log('Built bridge/target/iotdb-bridge.jar (SDK libraries are not bundled)');
