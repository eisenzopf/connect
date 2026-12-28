// Open one page of an installed Chromium that runs moves.mjs, and print its
// report. The page gets the files of this repository and nothing else.
import assert from 'node:assert/strict';
import {createPrivateKey, webcrypto} from 'node:crypto';
import {readFile, realpath} from 'node:fs/promises';
import http from 'node:http';
import {createRequire} from 'node:module';
import path from 'node:path';

const input = JSON.parse(await readFile(process.argv[2], 'utf8'));
const {chromium} = createRequire(import.meta.url)(process.env.CONNECT_PLAYWRIGHT_MODULE ?? 'playwright');
for (const actor of Object.values(input.actors)) {
    // The fixture's Ed25519 keys carry their public half, which OpenSSL's
    // import does not accept. Take it off and compare it afterwards.
    const original = Buffer.from(actor.signing.private, 'base64url');
    assert.equal(original.length, 83);
    const der = Buffer.concat([Buffer.from('302e020100300506032b657004220420', 'hex'), original.subarray(16, 48)]);
    actor.signing.jwk = createPrivateKey({key: der, format: 'der', type: 'pkcs8'}).export({format: 'jwk'});
    assert.equal(actor.signing.jwk.x, original.subarray(51).toString('base64url'));
    delete actor.signing.private;
    const trust = await webcrypto.subtle.importKey('raw', Buffer.from(actor.server.publicRaw, 'base64url'),
        {name: 'Ed25519'}, true, ['verify']);
    actor.server.jwk = await webcrypto.subtle.exportKey('jwk', trust);
    delete actor.server.publicRaw;
}
const root = await realpath(input.root), origin = new URL(input.origin);
const served = ['scripts/lib/', 'scripts/video/', 'sdk/typescript/dist/',
    'crates/connect-server/tests/fixtures/gate6-webtransport-browser/moves.mjs'].map(part => path.join(root, part));
const server = http.createServer(async (request, response) => {
    const {pathname} = new URL(request.url, origin);
    if (pathname === '/') {
        response.writeHead(200, {'Content-Type': 'text/html'});
        response.end('<!doctype html><meta charset=utf-8><title>Moves</title>');
        return;
    }
    const file = path.join(root, pathname);
    try {
        assert.ok(served.some(part => file.startsWith(part)) && /\.m?js$/.test(file));
        const body = await readFile(file);
        response.writeHead(200, {'Content-Type': 'text/javascript', 'Cache-Control': 'no-store'});
        response.end(body);
    } catch {
        response.writeHead(404);
        response.end();
    }
});
await new Promise((resolve, reject) => {
    server.once('error', reject);
    server.listen(Number(origin.port), origin.hostname, resolve);
});
const browser = await chromium.launch({args: ['--autoplay-policy=no-user-gesture-required']});
try {
    const page = await browser.newPage();
    page.on('console', message => console.error('PAGE', message.text()));
    page.on('pageerror', error => console.error('PAGE', error.stack ?? error));
    await page.goto(input.origin);
    const report = await page.evaluate(async ({input, file}) => (await import(file)).run(input),
        {input, file: '/crates/connect-server/tests/fixtures/gate6-webtransport-browser/moves.mjs'});
    console.log(JSON.stringify(report));
} finally {
    await browser.close();
    server.close();
}
