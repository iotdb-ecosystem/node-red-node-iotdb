'use strict';
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const assert = require('node:assert/strict');

async function main() {
  const base = path.join(os.homedir(), '.local/share/node-red-iotdb-dev');
  const credentials = JSON.parse(fs.readFileSync(path.join(base, 'test-credentials.json'), 'utf8'));
  const endpoint = process.env.IOTDB_EDITOR_URL || 'http://127.0.0.1:1880';
  if (new URL(endpoint).hostname !== '127.0.0.1') throw new Error('Demo installer is limited to the authorized loopback development editor');
  const userDir = process.env.IOTDB_DEMO_USERDIR || path.join(base, 'userdir');
  const packageDir = process.env.IOTDB_DEMO_PACKAGE || path.join(__dirname, '..');
  const headers = { 'Node-RED-API-Version': 'v2', 'Content-Type': 'application/json' };
  const current = await (await fetch(`${endpoint}/flows`, { headers })).json();
  if (current.flows.some(node => node.type !== 'tab' && !node.id.startsWith('iotdb-example-'))) throw new Error('Unexpected existing flow; refusing to replace another development flow');
  const flow = JSON.parse(fs.readFileSync(path.join(packageDir, 'examples/01-sql-query.json'), 'utf8'));
  const server = flow.find(node => node.type === 'iotdb-server');
  server.credentials = { username: credentials.username, password: credentials.password };
  const response = await fetch(`${endpoint}/flows`, { method: 'POST', headers, body: JSON.stringify({ rev: current.rev, flows: flow }) });
  if (!response.ok) throw new Error(`Demo deployment failed: HTTP ${response.status}`);
  const exported = await (await fetch(`${endpoint}/flows`, { headers })).json();
  assert.equal(JSON.stringify(exported).includes(credentials.password), false, 'Flow export leaked the credential');
  const stored = fs.readFileSync(path.join(userDir, 'flows_cred.json'), 'utf8');
  assert.equal(stored.includes(credentials.password), false, 'Credentials were stored in plaintext');
  assert.ok(JSON.parse(stored).$);
  const socket = new WebSocket(endpoint.replace(/^http:/, 'ws:') + '/comms');
  await new Promise((resolve, reject) => { socket.addEventListener('open', resolve, { once: true }); socket.addEventListener('error', reject, { once: true }); });
  try {
    socket.send(JSON.stringify({ subscribe: 'debug' }));
    const result = new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error('Deployed flow produced no version result')), 15000);
      socket.addEventListener('message', ({ data }) => {
        const text = String(data);
        if (text.includes('iotdb-example-result') && text.includes('2.0.12.1')) { clearTimeout(timer); resolve(); }
      });
    });
    const inject = await fetch(`${endpoint}/inject/iotdb-example-inject`, { method: 'POST' });
    assert.equal(inject.ok, true);
    await result;
    console.log(JSON.stringify({ deployedFlow: true, versionQuery: '2.0.12.1', exportedCredentialsAbsent: true, storedCredentialsEncrypted: true }));
  } finally { socket.close(); }
}
main().catch(error => { console.error(error.message); process.exitCode = 1; });
