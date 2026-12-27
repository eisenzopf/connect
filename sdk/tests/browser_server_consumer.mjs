// Installed browser package in an actual Chromium page. This program only
// serves the package's own files and passes phases on; every SDK call is made
// by the page (browser_server_page.mjs). Speaks the Node consumers' protocol.
import assert from 'node:assert/strict';
import {createHash, createPrivateKey, createPublicKey, X509Certificate} from 'node:crypto';
import {readdir, readFile, realpath} from 'node:fs/promises';
import http from 'node:http';
import {createRequire} from 'node:module';
import path from 'node:path';
import {createInterface} from 'node:readline';
import {fileURLToPath} from 'node:url';

const spec = JSON.parse(await readFile(process.argv[2], 'utf8')), setup = spec.browser;
const dist = path.dirname(await realpath(fileURLToPath(import.meta.resolve('@rudeless/connect/browser'))));
assert.ok(dist.startsWith(spec.project + '/node_modules/'));
const emit = value => process.stdout.write(JSON.stringify(value) + '\n');
const lines = createInterface({input: process.stdin});
const initial = {consult: 'submitted', return: 'returned', custody: 'held', release: 'released', view: 'view', 'view-other': 'view',
  handoff: 'registered', move: 'registered', 'move-recovery': 'stopped'}[spec.mode];
let checkpoint = 'open', browser, assets;

const files = new Map([
  ['/', ['text/html', '<!doctype html><meta charset=utf-8><title>Installed browser consumer</title>']],
  ['/page.mjs', ['text/javascript', await readFile(new URL('./browser-server-page.mjs', import.meta.url))]],
]);
for (const name of await readdir(dist))
  if (name.endsWith('.js')) files.set('/sdk/' + name, ['text/javascript', await readFile(path.join(dist, name))]);

function pageSpec() {
  const der = {format: 'der', type: 'pkcs8'}, {signing, server} = setup;
  const raw = Buffer.from(server.public_raw, 'base64url');
  const jwk = server.algorithm === 'EdDSA'
    ? {kty: 'OKP', crv: 'Ed25519', x: raw.toString('base64url')}
    : {kty: 'EC', crv: 'P-256', x: raw.subarray(1, 33).toString('base64url'), y: raw.subarray(33).toString('base64url')};
  return {
    transport: setup.transport, url: setup.url, tenant: 'tnt_default', credential: spec.credential,
    identity: setup.identity_id, device: setup.device,
    signing: {...signing, key: undefined,
      jwk: createPrivateKey({key: Buffer.from(signing.key, 'base64url'), ...der}).export({format: 'jwk'})},
    server: {...server, public_raw: undefined, jwk: createPublicKey({key: jwk, format: 'jwk'}).export({format: 'jwk'})},
    certificate: [...createHash('sha256').update(Buffer.from(setup.certificate, 'base64url')).digest()],
  };
}

try {
  assert.ok(['webtransport', 'wss-webrtc'].includes(setup.transport) && initial);
  assets = http.createServer((request, response) => {
    const file = request.method === 'GET' ? files.get(request.url) : undefined;
    response.writeHead(file ? 200 : 404, {'Content-Type': file?.[0] ?? 'text/plain', 'Cache-Control': 'no-store'});
    response.end(file?.[1] ?? 'not found');
  });
  await new Promise((resolve, reject) => {
    assets.once('error', reject);
    assets.listen(setup.origin_port, '127.0.0.1', resolve);
  });
  const {chromium} = createRequire(import.meta.url)(process.env.CONNECT_PLAYWRIGHT_MODULE ?? 'playwright');
  // Chromium trusts this one test certificate for WSS. WebTransport pins it
  // through the SDK's own serverCertificateHashes.
  const key = new X509Certificate(Buffer.from(setup.certificate, 'base64url')).publicKey.export({format: 'der', type: 'spki'});
  browser = await chromium.launch({
    ...(process.env.CONNECT_GATE6_CHROME ? {executablePath: process.env.CONNECT_GATE6_CHROME} : {}),
    args: ['--ignore-certificate-errors-spki-list=' + createHash('sha256').update(key).digest('base64')],
  });
  const page = await (await browser.newContext()).newPage();
  await page.goto(`http://127.0.0.1:${setup.origin_port}/`);
  const run = async (step, detail) => {
    checkpoint = step;
    const outcome = await page.evaluate(async ([step, detail]) => {
      const consumer = await import('/page.mjs');
      try {return {value: await consumer.run(step, detail)};} catch (error) {return {failure: consumer.failure(error)};}
    }, [step, detail]);
    if (outcome.failure) throw Object.assign(new Error('page step failed'), {page: outcome.failure});
    return outcome.value;
  };
  await run('open', pageSpec());
  emit({phase: initial, ...await run(spec.mode, spec.detail)});
  for await (const line of lines) {
    assert.ok(line.length <= 4096);
    const {action, ...detail} = JSON.parse(line);
    if (action === 'close') {
      const {clients_closed} = await run('close', {});
      const version = browser.version();
      await browser.close();
      assert.equal(browser.isConnected(), false);
      emit({phase: 'closed', mode: spec.mode, helpers_joined: clients_closed, transport: setup.transport, browser: version});
      break;
    }
    const value = await run(action, detail);
    if (action === 'revoked') {
      // A closed transport is not proof. A current authenticated HTTP read has
      // to refuse the credential too.
      const {CanonicalHttpClient, CanonicalError} = await import('@rudeless/connect');
      const direct = new CanonicalHttpClient({endpoint: spec.http, credential: spec.credential});
      const {operation, scope} = value;
      await assert.rejects(direct.request('operation.get', {operation_id: operation},
        {cid: scope.conversationId, sid: scope.sessionId, connid: scope.connectionId}, {timeoutMs: 4000}), error => {
        assert.ok(error instanceof CanonicalError);assert.equal(error.kind, 'authentication');return true;
      });
      await direct.close({timeoutMs: 4000});
      emit({phase: 'revoked', current_authority_refused: true, http_current_authority_refused: true});
    } else emit({phase: action === 'begin' ? 'accepted' : action, ...value});
  }
} catch (error) {
  // The message of a foreign error could quote a request; keep it out.
  emit({phase: 'failed', checkpoint, ...(error?.page ?? {kind: 'consumer-assertion', at: /browser-server-consume\.mjs:\d+:\d+/.exec(String(error?.stack))?.[0] ?? null})});
  process.exitCode = 1;
} finally {
  await browser?.close().catch(() => {process.exitCode = 1;});
  await new Promise(resolve => assets ? assets.close(resolve) : resolve());
  lines.close();
}
