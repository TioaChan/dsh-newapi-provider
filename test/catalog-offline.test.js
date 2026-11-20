/**
 * Offline resilience.
 *
 * A gateway that is unreachable must not empty the configured channels or their
 * model lists: the last good payload is cached on disk and rebuilt against the
 * current config, so an outage never looks like lost configuration.
 * Offline: a fake gateway on localhost, no DSH imports.
 */
import test from 'node:test';
import assert from 'node:assert/strict';
import http from 'node:http';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';

process.env.DSH_HOME = fs.mkdtempSync(path.join(os.tmpdir(), 'newapi-provider-offline-'));
const { Catalog, chatModels } = await import('../lib/catalog.js');

const noDev = { match: () => undefined, refresh: async () => {} };

/**
 * Fake gateway whose answer can be flipped while it runs, so one port can be
 * healthy and then reject (or a dead host can be simulated by closing it).
 */
function fakeGateway({ models = ['m1', 'm2', 'm3'] } = {}) {
  let status = 200;
  const server = http.createServer((req, res) => {
    if (status !== 200) {
      res.writeHead(status, { 'content-type': 'application/json' });
      return res.end(JSON.stringify({ error: { message: 'invalid token' } }));
    }
    if (req.url === '/v1/models') {
      res.writeHead(200, { 'content-type': 'application/json' });
      return res.end(JSON.stringify({ data: models.map((id) => ({ id })) }));
    }
    if (req.url === '/api/pricing') {
      res.writeHead(200, { 'content-type': 'application/json' });
      return res.end(JSON.stringify({ data: [], vendors: [] }));
    }
    res.writeHead(404);
    res.end('{}');
  });
  return {
    setStatus: (next) => { status = next; },
    listen: () => new Promise((r) => server.listen(0, '127.0.0.1', () => r(`http://127.0.0.1:${server.address().port}`))),
    close: () => new Promise((r) => { server.closeAllConnections?.(); server.close(r); }),
  };
}

function conn(base, { channelId = 'a', ...extra } = {}) {
  return {
    channelId,
    channelName: channelId.toUpperCase(),
    baseURL: base,
    keyFingerprint: 'fp',
    headers: {},
    overrides: {},
    overridesRev: 1,
    enabledModels: undefined,
    defaultContextWindow: 128_000,
    defaultMaxTokens: 32_768,
    ...extra,
  };
}

test('a cold start against a dead gateway still lists the last good models', async () => {
  const gw = fakeGateway();
  const base = await gw.listen();
  const online = await new Catalog({ modelsDev: noDev }).get(conn(base), 'sk-x');
  assert.deepEqual(online.entries.map((e) => e.id), ['m1', 'm2', 'm3']);
  assert.equal(online.offline, undefined);
  await gw.close();

  // A fresh instance is what a restarted process sees: no in-memory cache left.
  const offline = await new Catalog({ modelsDev: noDev }).get(conn(base), 'sk-x');
  assert.equal(offline.offline, true, 'the list comes from the snapshot');
  assert.deepEqual(offline.entries.map((e) => e.id), ['m1', 'm2', 'm3'], 'configured models survive the outage');
  assert.deepEqual(chatModels(offline).map((e) => e.id), ['m1', 'm2', 'm3'], 'the model picker keeps its entries');
  assert.equal(offline.fetchedAt, online.fetchedAt, 'the snapshot time is reported, not "now"');
});

test('editing the enabled list while the gateway is down still applies', async () => {
  const gw = fakeGateway();
  const base = await gw.listen();
  await new Catalog({ modelsDev: noDev }).get(conn(base), 'sk-x');
  await gw.close();

  const offline = await new Catalog({ modelsDev: noDev }).get(conn(base, { enabledModels: ['m3', 'm1'], overridesRev: 7 }), 'sk-x');
  assert.equal(offline.offline, true);
  assert.deepEqual(offline.entries.map((e) => e.id), ['m3', 'm1'], 'the saved order and the new list win over the cached one');
});

test('peek rebuilds the cached payload for a channel edited while offline', async () => {
  const gw = fakeGateway({ models: ['p1', 'p2'] });
  const base = await gw.listen();
  await new Catalog({ modelsDev: noDev }).get(conn(base, { channelId: 'peek' }), 'sk-x');
  await gw.close();

  const catalog = new Catalog({ modelsDev: noDev });
  const peeked = await catalog.get(conn(base, { channelId: 'peek' }), 'sk-x');
  assert.equal(peeked.offline, true);
  const edited = catalog.peek(conn(base, { channelId: 'peek', enabledModels: ['p2'], overridesRev: 3 }));
  assert.deepEqual(edited.entries.map((e) => e.id), ['p2']);
  assert.equal(edited.offline, true);
});

test('a rejected token is not answered from the cache', async () => {
  const gw = fakeGateway();
  const base = await gw.listen();
  await new Catalog({ modelsDev: noDev }).get(conn(base, { channelId: 'auth' }), 'sk-x');
  gw.setStatus(401);
  await assert.rejects(
    new Catalog({ modelsDev: noDev }).get(conn(base, { channelId: 'auth' }), 'sk-x'),
    (error) => error.code === 'AUTH',
    'a broken credential must surface, not hide behind the snapshot',
  );
  await gw.close();
});

test('a channel that never read its gateway has nothing to fall back to', async () => {
  const gw = fakeGateway();
  const base = await gw.listen();
  await gw.close();
  await assert.rejects(new Catalog({ modelsDev: noDev }).get(conn(base, { channelId: 'never' }), 'sk-x'), (error) => error.code === 'UNREACHABLE');
});
