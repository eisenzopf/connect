// Admit the actual future physical processes before the original source clock.
// These children inherit the existing programme supervisor's process group.
import assert from "node:assert/strict";
import { spawn, execFileSync } from "node:child_process";
import { randomUUID } from "node:crypto";
import { mkdir, open, readFile, realpath, lstat } from "node:fs/promises";
import { dirname, join, resolve } from "node:path";
import { setTimeout as sleep } from "node:timers/promises";
import { monotonicNow } from "./transport_programme_clock.mjs";
import { fileSha256 } from "./transport_file_hash.mjs";
import { MOVES_PER_SESSION, TOTAL_MOVES } from "./transport_movement_profile.mjs";

async function save(path, value) {
    const file = await open(path, "wx", 0o600);
    try { await file.writeFile(JSON.stringify(value) + "\n"); await file.sync(); }
    finally { await file.close(); }
    const directory = await open(dirname(path), "r");
    try { await directory.sync(); } finally { await directory.close(); }
}
async function bounded(promise, milliseconds) {
    let timer;
    try { return await Promise.race([promise, new Promise((_, reject) => {
        timer = setTimeout(() => reject(Error("physical-peer-standby-deadline")), milliseconds);
    })]); } finally { clearTimeout(timer); }
}
function send(worker, value) {
    assert.ok(!worker.stdin.destroyed, "original peer activation pipe closed");
    return new Promise((done, reject) => worker.stdin.end(JSON.stringify(value) + "\n", error => error ? reject(error) : done()));
}

export async function preparePhysicalReplacementPeers({ privateRoot, directory, movementDirectory,
    executable, executableSha256, startupTimeoutMs = 5000, activationTimeoutMs = 120000,
    slots = [0, 4].flatMap(source => Array.from({ length: MOVES_PER_SESSION }, (_, ordinal) => source + "-" + ordinal)),
    observe = () => {} }) {
    assert.ok(Number.isInteger(startupTimeoutMs) && startupTimeoutMs > 0 && startupTimeoutMs <= 5000);
    assert.ok(Number.isInteger(activationTimeoutMs) && activationTimeoutMs > 0 && activationTimeoutMs <= 120000);
    assert.equal(slots.length, TOTAL_MOVES); assert.equal(new Set(slots).size, TOTAL_MOVES);
    assert.ok(slots.every(slot => /^(0|4)-[01]$/.test(slot)));
    const root = await realpath(privateRoot), parent = await realpath(dirname(resolve(directory)));
    assert.ok(parent === root || parent.startsWith(root + "/"));
    assert.equal(resolve(movementDirectory), join(parent, "movement"));
    assert.equal(await realpath(executable), resolve(executable));
    assert.equal(await fileSha256(executable), executableSha256);
    await mkdir(directory, { mode: 0o700 });
    const cohort = randomUUID(), peers = new Map();
    const receipt = { format: "connect/physical-peer-readiness-cohort/1", cohort, executable_sha256: executableSha256,
        passed: false, programme_started_inferred: false, sdk_opened: false, codec_opened: false, peers: [] };
    let closed;
    const close = () => closed ??= (async () => {
        const joined = await Promise.allSettled([...peers.values()].map(peer => peer.close()));
        receipt.joined = receipt.peers.every(peer => peer.joined);
        receipt.cleanup_passed = joined.every(result => result.status === "fulfilled");
        receipt.passed &&= receipt.joined && receipt.cleanup_passed && receipt.peers.every(peer => !peer.forced);
        await save(join(directory, "joined.json"), receipt);
        observe(structuredClone(receipt));
        const failed = joined.find(result => result.status === "rejected");
        if (failed) throw failed.reason;
        return structuredClone(receipt);
    })();
    try {
        // Four exact future PIDs, never a disposable warmup or retry launch.
        for (const slot of slots) {
            const folder = join(directory, slot); await mkdir(folder, { mode: 0o700 });
            const inputPath = join(resolve(movementDirectory), slot, "target-input.json");
            const readyPath = join(folder, "application-entry.json"), bootstrapPath = join(folder, "bootstrap.json");
            const nonce = randomUUID();
            await save(bootstrapPath, { format: "connect/physical-peer-standby/1", nonce,
                input_path: inputPath, ready_path: readyPath, activation_timeout_ms: activationTimeoutMs });
            const bootstrapSha256 = await fileSha256(bootstrapPath);
            const log = await open(join(folder, "target.log"), "wx", 0o600), started = monotonicNow();
            const worker = spawn(executable, ["--fixture-wait-for-input", bootstrapPath], { stdio: ["pipe", log.fd, log.fd] });
            // Pipe closure is recorded by activate/close; it must never crash the
            // programme with an unhandled stream error after an early child exit.
            worker.stdin.on("error", () => {});
            let exited, claimed = false, activationAttempted = false, activated = false, closing;
            const row = { slot, nonce, pid: worker.pid ?? null, input_path: inputPath, cohort,
                launcher_pid: process.pid, launched_monotonic_ms: started, executable_sha256: executableSha256,
                application_entered: false, activated: false, joined: false, forced: false };
            row.bootstrap_sha256 = bootstrapSha256;
            row.log_path = join(folder, "target.log");
            receipt.peers.push(row);
            const completed = new Promise(done => {
                let error;
                worker.once("error", failure => { error = failure.code ?? failure.name; });
                worker.once("close", (code, signal) => done({ code, signal, ...(error ? { error } : {}) }));
            }).then(exit => { exited = exit; row.exit = exit; return exit; });
            const peer = {
                claim: () => {
                    assert.equal(claimed, false, "original future peer already claimed");
                    assert.equal(exited, undefined, "original future peer exited before its move");
                    assert.equal(row.application_entered, true); claimed = true;
                    return { worker, completed, log, status: () => structuredClone(row), logPath: join(folder, "target.log"), receipt: structuredClone(row), cancelAndJoin: () => peer.close(),
                        activate: async ({ path, operationId, inputSha256, beforeActivate = () => {} }) => {
                            assert.equal(activationAttempted, false); assert.equal(resolve(path), inputPath);
                            assert.match(operationId, /^[A-Za-z0-9._~-]{1,128}$/);
                            assert.match(inputSha256, /^[0-9a-f]{64}$/);
                            assert.equal(await fileSha256(inputPath), inputSha256);
                            assert.equal(exited, undefined, "original future peer exited before activation");
                            beforeActivate();
                            activationAttempted = true;
                            Object.assign(row, { activation_requested: true, operation_id: operationId, input_sha256: inputSha256,
                                activation_requested_monotonic_ms: monotonicNow() });
                            await save(join(folder, "activation.json"), row);
                            // The original operation cutoff still owns every
                            // setup step, including this private activation IO.
                            beforeActivate();
                            await send(worker, { command: "activate", nonce, input_path: inputPath });
                            activated = true;
                            Object.assign(row, { activated: true, activated_monotonic_ms: monotonicNow() });
                            return structuredClone(row);
                        } };
                },
                close: () => closing ??= (async () => {
                    try {
                        if (!exited && !activated) await send(worker, { command: "cancel", nonce });
                        const exit = await bounded(completed, 5000);
                        row.joined = true;
                        // Active owners preserve their operation failure elsewhere;
                        // dormant peers must cooperatively exit without force.
                        if (!activated) { assert.equal(exit.code, 0); assert.equal(exit.signal, null); assert.equal(exit.error, undefined); }
                    } catch (failure) {
                        if (!exited) {
                            row.forced = true; worker.kill("SIGTERM");
                            try { await bounded(completed, 1000); }
                            catch { worker.kill("SIGKILL"); await completed; }
                        }
                        row.joined = true;
                        throw failure;
                    } finally { await log.close(); }
                })(),
            };
            peers.set(slot, peer);
            for (;;) {
                assert.equal(exited, undefined, "original future peer exited before application entry");
                assert.ok(monotonicNow() - started < startupTimeoutMs, "original future peer application-entry deadline");
                try {
                    const info = await lstat(readyPath);
                    assert.ok(info.isFile() && info.size > 0 && info.size <= 4096); assert.equal(info.mode & 0o077, 0);
                    const ready = JSON.parse(await readFile(readyPath, "utf8"));
                    assert.deepEqual(ready, { format: "connect/physical-peer-application-entry/1", nonce,
                        pid: worker.pid, input_path: inputPath, sdk_opened: false, codec_opened: false });
                    row.application_entered = true;
                    row.application_entry_observed_monotonic_ms = monotonicNow();
                    row.application_entry_sha256 = await fileSha256(readyPath);
                    break;
                } catch (error) { if (error.code !== "ENOENT") throw error; }
                await sleep(10);
            }
        }
        const pids = [process.pid, ...receipt.peers.map(peer => peer.pid)];
        const groups = new Map(execFileSync("ps", ["-o", "pid=,ppid=,pgid=", "-p", pids.join(",")],
            { encoding: "utf8", timeout: 1000 }).trim().split("\n").map(line => {
                const values = line.trim().split(/\s+/).map(Number);
                assert.equal(values.length, 3); assert.ok(values.every(Number.isSafeInteger));
                return [values[0], { parent_pid: values[1], process_group_id: values[2] }];
            }));
        assert.equal(groups.size, TOTAL_MOVES + 1);
        receipt.process_group_id = groups.get(process.pid).process_group_id;
        for (const peer of receipt.peers) {
            const ownership = groups.get(peer.pid);
            assert.equal(ownership.parent_pid, process.pid);
            assert.equal(ownership.process_group_id, receipt.process_group_id);
            peer.observed_ownership = ownership;
        }
        receipt.passed = true;
        await save(join(directory, "ready.json"), receipt);
        observe(structuredClone(receipt));
        return Object.freeze({ claim: slot => { assert.equal(closed, undefined); assert.ok(peers.has(slot)); return peers.get(slot).claim(); }, close });
    } catch (error) {
        receipt.failure = { name: error.name, message: error.message };
        try { await close(); } catch (cleanup) { error.peerCleanupFailure = cleanup; }
        throw error;
    }
}
