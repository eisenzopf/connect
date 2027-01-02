// Exercise the runner's actual module import. Synthetic entry points stop
// before any browser, socket, credential, or media is created.
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import path from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';

const runner = fileURLToPath(new URL('../video/browser-qualify.mjs', import.meta.url));

function attempt(t, entry, source, debugPort = 9222, directory = false) {
    const local = fileURLToPath(new URL('../../.local/', import.meta.url));
    mkdirSync(local, { recursive: true });
    const root = mkdtempSync(path.join(local, 'playwright-entry-'));
    t.after(() => rmSync(root, { recursive: true, force: true }));
    const selected = path.join(root, entry);
    writeFileSync(selected, source);
    const result = spawnSync(process.execPath, [runner], {
        env: { CONNECT_PLAYWRIGHT_MODULE: directory ? root : selected },
        input: JSON.stringify({
            baseURL: 'http://127.0.0.1:8000', participants: [{ url: 'wss://127.0.0.1:8001/connect' }],
            debugPort, seconds: 1, terminal: {},
        }),
        encoding: 'utf8', timeout: 5000,
    });
    assert.ifError(result.error);
    assert.equal(result.status, 1);
    const report = JSON.parse(result.stdout);
    assert.equal(report.status, 'failed');
    assert.deepEqual(report.observations, []);
    return result.stderr;
}

const chromium = `{
    connectOverCDP(address) { throw Error('selected-cdp ' + address); },
    launch() { throw Error('unexpected-launch'); }
}`;

test('the selected Playwright ESM and CommonJS entries connect to the designated CDP port', t => {
    for (const [entry, source] of [
        ['index.mjs', 'export const chromium = ' + chromium],
        ['index.cjs', 'module.exports = Object.freeze({chromium:' + chromium + '})'],
    ]) {
        const error = attempt(t, entry, source);
        assert.match(error, /Error: selected-cdp http:\/\/127\.0\.0\.1:9222/);
    }
});

test('a launch-only entry cannot replace the selected CDP connection', t => {
    const error = attempt(t, 'index.cjs', 'module.exports = {chromium:{launch(){throw Error("wrong-browser")}}}');
    assert.match(error, /Error: Selected Playwright entry does not provide chromium\.connectOverCDP/);
    assert.doesNotMatch(error, /Error: wrong-browser/);
});

test('an explicit Playwright directory selects its ESM entry and never a different installation', t => {
    const error = attempt(t, 'index.mjs', 'export const chromium = ' + chromium, 9222, true);
    assert.match(error, /selected-cdp .*9222/);
    const missing = attempt(t, 'other.mjs', 'export const chromium = ' + chromium, 9222, true);
    assert.match(missing, /ERR_MODULE_NOT_FOUND/);
    assert.doesNotMatch(missing, /selected-cdp/);
});
