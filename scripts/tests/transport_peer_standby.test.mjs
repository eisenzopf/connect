import assert from "node:assert/strict";
import test from "node:test";
import { mkdtemp, mkdir, readFile, writeFile, rm, cp } from "node:fs/promises";
import { join, resolve, basename } from "node:path";
import { setTimeout as sleep } from "node:timers/promises";
import { fileSha256 } from "../lib/transport_file_hash.mjs";
import { replacementInput } from "../lib/transport_replacement_target.mjs";
import { preparePhysicalReplacementPeers } from "../lib/transport_peer_standby.mjs";

async function fixture(body, { behavior = "normal", actual = false, timeout = 120000 } = {}) {
    const parent = resolve(".local"); await mkdir(parent, { recursive: true, mode: 0o700 });
    const root = await mkdtemp(join(parent, "peer-standby-test-"));
    const executable = actual ? process.env.CONNECT_FIXTURE_PEER_EXECUTABLE : join(root, "synthetic-peer");
    if (!actual) await writeFile(executable, `#!${process.execPath}\nconst behavior=${JSON.stringify(behavior)};\n` + String.raw`
const fs = require("node:fs"), readline = require("node:readline");
if (process.argv[2] !== "--fixture-wait-for-input") process.exit(12);
const boot = JSON.parse(fs.readFileSync(process.argv[3], "utf8"));
if (behavior === "no-entry") { setInterval(() => {}, 1000); }
else {
 const ready = { format: "connect/physical-peer-application-entry/1", nonce: boot.nonce,
  pid: process.pid + (behavior === "foreign-pid" ? 1 : 0), input_path: boot.input_path, sdk_opened: false, codec_opened: false };
 fs.writeFileSync(boot.ready_path + ".tmp", JSON.stringify(ready), { mode: 0o600, flag: "wx" });
 fs.renameSync(boot.ready_path + ".tmp", boot.ready_path);
 const deadline = setTimeout(() => process.exit(21), boot.activation_timeout_ms);
 const lines = readline.createInterface({ input: process.stdin });
 lines.once("line", line => {
  const request = JSON.parse(line);
  if (request.nonce !== boot.nonce) process.exit(13);
  if (request.command === "activate") {
   if (request.input_path !== boot.input_path) process.exit(14);
   fs.writeFileSync(boot.input_path + ".used", JSON.stringify({ pid: process.pid, input: fs.readFileSync(boot.input_path, "utf8") }), { mode: 0o600 });
  } else if (request.command !== "cancel") process.exit(15);
  clearTimeout(deadline); lines.close();
 });
 lines.once("close", () => { clearTimeout(deadline); process.exit(0); });
}
`, { mode: 0o700 });
    let pool, receipt;
    const options = { privateRoot: parent, directory: join(root, "readiness"), movementDirectory: join(root, "movement"),
        executable, executableSha256: await fileSha256(executable), activationTimeoutMs: timeout,
        observe: value => { receipt = value; } };
    try { await body({ options, root, prepare: async overrides => (pool = await preparePhysicalReplacementPeers({ ...options, ...overrides })), receipt: () => receipt }); }
    finally {
        await pool?.close().catch(() => {});
        if (actual && process.env.CONNECT_FIXTURE_RECEIPTS) {
            const evidence = resolve(process.env.CONNECT_FIXTURE_RECEIPTS);
            await mkdir(evidence, { recursive: true, mode: 0o700 });
            await cp(root, join(evidence, basename(root)), { recursive: true });
        }
        await rm(root, { recursive: true, force: true });
    }
}
function gone(pid) { assert.throws(() => process.kill(pid, 0), { code: "ESRCH" }); }

test("four actual future processes enter before their inputs exist and activate exactly once", async () => {
    await fixture(async ({ prepare, options, receipt }) => {
        const pool = await prepare();
        assert.equal(receipt().peers.length, 4);
        assert.equal(new Set(receipt().peers.map(peer => peer.pid)).size, 4);
        for (const peer of receipt().peers) {
            assert.equal(peer.application_entered, true);
            await assert.rejects(readFile(peer.input_path), { code: "ENOENT" });
        }
        const peer = pool.claim("0-0");
        assert.throws(() => pool.claim("0-0"));
        const path = join(options.movementDirectory, "0-0", "target-input.json");
        await mkdir(join(options.movementDirectory, "0-0"), { recursive: true, mode: 0o700 });
        await writeFile(path, '{"original":"immutable"}', { mode: 0o600 });
        await assert.rejects(peer.activate({ path: path + ".foreign", operationId: "original", inputSha256: await fileSha256(path) }));
        const activated = await peer.activate({ path, operationId: "original", inputSha256: await fileSha256(path) });
        assert.equal(activated.pid, peer.worker.pid);
        await assert.rejects(peer.activate({ path, operationId: "duplicate", inputSha256: await fileSha256(path) }));
        assert.equal((await peer.completed).code, 0);
        assert.deepEqual(JSON.parse(await readFile(path + ".used", "utf8")), { pid: peer.worker.pid, input: '{"original":"immutable"}' });
        const joined = await pool.close();
        assert.equal(joined.joined, true);
        assert.equal(joined.peers.filter(row => row.activated).length, 1);
        for (const row of joined.peers) { assert.equal(row.forced, false); gone(row.pid); }
    });
});

test("an expired original cutoff cancels the same dormant process before activation", async () => {
    await fixture(async ({ prepare, options }) => {
        const pool = await prepare(), peer = pool.claim("0-0");
        const path = join(options.movementDirectory, "0-0", "target-input.json");
        await mkdir(join(options.movementDirectory, "0-0"), { recursive: true, mode: 0o700 });
        await writeFile(path, '{"original":"never-opened"}', { mode: 0o600 });
        let checks = 0;
        await assert.rejects(peer.activate({ path, operationId: "original", inputSha256: await fileSha256(path),
            beforeActivate() { if (++checks === 2) throw Error("original-cutoff"); } }), /original-cutoff/);
        const joined = await pool.close();
        assert.equal(checks, 2); assert.equal(joined.joined, true);
        assert.equal(joined.peers.every(row => !row.activated && !row.forced), true);
        await assert.rejects(readFile(path + ".used"), { code: "ENOENT" });
        for (const row of joined.peers) gone(row.pid);
    });
});

test("foreign application-entry identity refuses the cohort and joins only its original child", async () => {
    await fixture(async ({ prepare, receipt }) => {
        await assert.rejects(prepare());
        assert.equal(receipt().passed, false); assert.equal(receipt().peers.length, 1);
        gone(receipt().peers[0].pid);
    }, { behavior: "foreign-pid" });
});

test("an exact nonresponding future process is killed and reaped without another launch", async () => {
    await fixture(async ({ prepare, receipt }) => {
        await assert.rejects(prepare({ startupTimeoutMs: 80 }), /application-entry deadline/);
        assert.equal(receipt().peers.length, 1);
        assert.equal(receipt().peers[0].joined, true);
        assert.equal(receipt().peers[0].forced, true);
        gone(receipt().peers[0].pid);
    }, { behavior: "no-entry" });
});

const actual = Boolean(process.env.CONNECT_FIXTURE_PEER_EXECUTABLE);
test("sealed Rust peer cohort cancels and joins all four dormant exact processes", { skip: !actual }, async () => {
    await fixture(async ({ prepare }) => {
        const pool = await prepare(); const joined = await pool.close();
        assert.equal(joined.peers.length, 4); assert.equal(joined.joined, true);
        for (const row of joined.peers) { assert.equal(row.forced, false); assert.equal(row.exit.code, 0); gone(row.pid); }
    }, { actual: true });
});
test("sealed Rust peer reads its same private target input only after activation", { skip: !actual }, async () => {
    await fixture(async ({ prepare, options }) => {
        const pool = await prepare(), peer = pool.claim("4-1");
        const path = join(options.movementDirectory, "4-1", "target-input.json");
        await mkdir(join(options.movementDirectory, "4-1"), { recursive: true, mode: 0o700 });
        // Enter the unchanged physical replacement consumer, then deliberately
        // fail its source bound before config/SDK/network/codec preparation.
        const input = replacementInput({ operationId: "original", conversationId: "conversation",
            sessionId: "session", connectionId: "source", retainedConnectionId: "retained",
            expectedTopologyRevision: 1, originalGeneration: 1, retainedGeneration: 1, streamId: "audio",
            target: { endpointId: "endpoint", deviceId: "device", nativeConfig: join(options.directory, "never-opened.toml") },
            source: { seconds: 1, ssrc: 7, audioPackets: Array.from({ length: 50 }, () => [1]) },
            output: join(options.directory, "never-created-observation.json") });
        input.root = { operation_id: "original", record_id: "record", command_type: "connection.replace",
            expected_revision: 1, state: "preparing", revision: 0 };
        input.media.audio_packets.pop();
        await writeFile(path, JSON.stringify(input), { mode: 0o600 });
        const activation = await peer.activate({ path, operationId: "original", inputSha256: await fileSha256(path) });
        assert.equal(activation.pid, peer.worker.pid);
        assert.equal((await peer.completed).code, 1);
        const joined = await pool.close();
        assert.equal(joined.joined, true); assert.equal(joined.peers.find(row => row.slot === "4-1").activated, true);
        const log = await readFile(join(options.directory, "4-1", "target.log"), "utf8");
        assert.match(log, /replacement source exceeds the declared Opus profile/);
        await assert.rejects(readFile(input.output), { code: "ENOENT" });
        await assert.rejects(peer.activate({ path, operationId: "original", inputSha256: await fileSha256(path) }));
        for (const row of joined.peers) gone(row.pid);
    }, { actual: true });
});
test("sealed Rust peer parent EOF cancels without consuming a future input", { skip: !actual }, async () => {
    await fixture(async ({ prepare }) => {
        const pool = await prepare(), peer = pool.claim("0-1");
        peer.worker.stdin.end();
        assert.equal((await peer.completed).code, 0);
        const joined = await pool.close();
        assert.equal(joined.peers.every(row => !row.activated && !row.forced), true);
        for (const row of joined.peers) gone(row.pid);
    }, { actual: true });
});
test("sealed Rust peer bounded dormant expiry is an explicit readiness failure", { skip: !actual }, async () => {
    await fixture(async ({ prepare, receipt }) => {
        const pool = await prepare();
        await sleep(11000);
        await assert.rejects(pool.close());
        assert.equal(receipt().passed, false); assert.equal(receipt().cleanup_passed, false);
        assert.equal(receipt().joined, true);
        for (const row of receipt().peers) { assert.equal(row.activated, false); assert.equal(row.exit.code, 1); gone(row.pid); }
    }, { actual: true, timeout: 10000 });
});
