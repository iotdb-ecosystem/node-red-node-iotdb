'use strict';
// Clean tarball installation + an isolated, real Node-RED runtime and SQL flow.
const fs = require('node:fs');
const path = require('node:path');
const os = require('node:os');
const net = require('node:net');
const assert = require('node:assert/strict');
const { spawn, spawnSync } = require('node:child_process');
const { createHash, randomBytes } = require('node:crypto');
const { once } = require('node:events');
const root = path.resolve(__dirname, '..'), output = path.join(root, '.dev/dist');
const npm = process.platform === 'win32' ? 'npm.cmd' : 'npm';
const delay = ms => new Promise(resolve => setTimeout(resolve, ms));
function command(executable, args, cwd = root, env = process.env) {
  const result = spawnSync(executable, args, { cwd, env, encoding: 'utf8', windowsHide: true, timeout: 120000, maxBuffer: 8 * 1024 * 1024 });
  if (result.error) throw result.error;
  if (result.status !== 0) throw new Error(`${path.basename(executable)} failed with status ${result.status}`);
  return result.stdout;
}
async function main() {
  fs.mkdirSync(output, { recursive: true });
  const [packed] = JSON.parse(command(npm, ['pack', '--json', '--pack-destination', output]));
  assert.equal(packed.name, '@timecho/node-red-node-iotdb');
  assert.ok(packed.files.some(file => file.path === 'bridge/target/iotdb-bridge.jar'));
  for (const { path: file } of packed.files) {
    assert.equal(/(^|\/)(node_modules|tools|test|artifacts|\.dev)(\/|$)|credentials|flows_cred|\.env$|timechodb.*\.jar|common-dependency\.jar/.test(file), false, `Unexpected packaged file: ${file}`);
  }
  const tarball = path.join(output, packed.filename);
  const sha256 = createHash('sha256').update(fs.readFileSync(tarball)).digest('hex');
  const install = fs.mkdtempSync(path.join(root, '.dev/clean-install-'));
  fs.writeFileSync(path.join(install, 'package.json'), JSON.stringify({ name: 'iotdb-package-verification', private: true }));
  command(npm, ['install', '--omit=dev', '--ignore-scripts', '--registry=https://registry.npmjs.org', tarball], install);
  const audit = JSON.parse(command(npm, ['audit', '--omit=dev', '--json', '--registry=https://registry.npmjs.org'], install));
  assert.equal(audit.metadata.vulnerabilities.total, 0);
  const installed = path.join(install, 'node_modules', ...packed.name.split('/'));
  const types = [];
  require(path.join(installed, 'nodes/iotdb.js'))({ nodes: { registerType: type => types.push(type) } });
  assert.deepEqual(types, ['iotdb-server', 'iotdb-operator', 'iotdb-consumer']);

  const probe = net.createServer(); probe.listen(0, '127.0.0.1'); await once(probe, 'listening');
  const port = probe.address().port; await new Promise(resolve => probe.close(resolve));
  const settings = path.join(install, 'settings.js');
  fs.writeFileSync(settings, `module.exports=${JSON.stringify({ uiHost: '127.0.0.1', uiPort: port, flowFile: 'flows.json', credentialSecret: randomBytes(32).toString('hex'), functionExternalModules: false, externalModules: { autoInstall: false, palette: { allowInstall: false, allowUpdate: false, allowUpload: false }, modules: { allowInstall: false } } })};\n`, { mode: 0o600 });
  const runtime = path.join(os.homedir(), '.local/share/node-red-iotdb-dev/runtime/node_modules/node-red/red.js');
  const child = spawn(process.execPath, [runtime, '--userDir', install, '--settings', settings], { stdio: ['ignore', 'pipe', 'pipe'], windowsHide: true });
  const exited = once(child, 'exit'); child.stdout.resume(); child.stderr.resume();
  try {
    const endpoint = `http://127.0.0.1:${port}`;
    let ready = false;
    for (let i = 0; i < 100; i++) {
      if (child.exitCode !== null) throw new Error('Clean Node-RED runtime exited before becoming ready');
      try { const response = await fetch(`${endpoint}/flows`); if (response.ok) { ready = true; break; } } catch { /* startup */ }
      await delay(100);
    }
    assert.equal(ready, true, 'Clean Node-RED runtime did not start');
    const registry = JSON.stringify(await (await fetch(`${endpoint}/nodes`, { headers: { Accept: 'application/json' } })).json());
    assert.ok(registry.includes(packed.name));
    const demo = command(process.execPath, [path.join(root, 'tools/install-demo.js')], root,
      { ...process.env, IOTDB_EDITOR_URL: endpoint, IOTDB_DEMO_USERDIR: install, IOTDB_DEMO_PACKAGE: installed });
    const report = { testedAt: new Date().toISOString(), name: packed.name, version: packed.version,
      tarball: packed.filename, sha256, sizeBytes: packed.size, fileCount: packed.files.length,
      registeredTypes: types, productionDependencyVulnerabilities: audit.metadata.vulnerabilities,
      cleanInstall: true, realNodeRedStartup: true, demo: JSON.parse(demo.trim()),
      files: packed.files.map(file => file.path) };
    fs.writeFileSync(path.join(output, 'package-verification.json'), JSON.stringify(report, null, 2) + '\n');
    fs.writeFileSync(path.join(output, `${packed.filename}.sha256`), `${sha256}  ${packed.filename}\n`);
    console.log(JSON.stringify({ ...report, files: undefined }));
  } finally {
    child.kill('SIGTERM');
    const timer = setTimeout(() => child.kill('SIGKILL'), 8000);
    await exited; clearTimeout(timer);
  }
}
main().catch(error => { console.error(error.message); process.exitCode = 1; });
