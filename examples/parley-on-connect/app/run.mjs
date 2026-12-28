// One-command synthetic local setup and run. Only public installed SDK/CLI calls
// create identities, enroll children or communicate. No model or provider runs.
import { spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import { constants } from "node:fs";
import { open, lstat, realpath, copyFile, chmod, access, readdir, readFile } from "node:fs/promises";
import { join, resolve, dirname, delimiter } from "node:path";
import { fileURLToPath } from "node:url";
import { createServer, createConnection } from "node:net";
import { createSocket } from "node:dgram";
import { AppIntents } from "./intents.mjs";
import { privateDirectory, writeExact, digest, loadOrCreatePlan, configureActors, verifyBootstrap, actorDefinitions } from "./setup.mjs";

const fail = code => { throw Object.assign(Error(code), { code }); };
let stage = "arguments";
const pause = (ms, signal) => new Promise((done, reject) => {
    signal?.throwIfAborted();
    const abort = () => { clearTimeout(timer); reject(signal.reason); };
    const timer = setTimeout(() => { signal?.removeEventListener("abort", abort); done(); }, ms);
    signal?.addEventListener("abort", abort, { once: true });
});
async function deadline(promise, ms, signal) {
    let timer, abort;
    const timeout = new Promise((done, reject) => {
        timer = setTimeout(() => done(null), ms);
        abort = () => reject(signal.reason);
        signal?.addEventListener("abort", abort, { once: true });
    });
    try { signal?.throwIfAborted(); return await Promise.race([promise, timeout]); }
    finally { clearTimeout(timer); signal?.removeEventListener("abort", abort); }
}
async function executablePath(name) {
    const choices = name.includes("/") ? [resolve(name)] : (process.env.PATH ?? "").split(delimiter).filter(Boolean).map(path => resolve(path, name));
    for (const path of choices) {
        try {
            await access(path, constants.X_OK); const actual = await realpath(path), info = await lstat(actual);
            if (info.isFile() && info.size > 0 && info.size <= 512 * 1024 * 1024) return actual;
        } catch (error) { if (!["ENOENT", "EACCES", "ENOTDIR"].includes(error.code)) throw error; }
    }
    fail("installed-connect-required");
}
/** Take a local port, any free one for 0, until it is released. */
async function holdPort(port = 0, udp = false) {
    const socket = udp ? createSocket("udp4") : createServer();
    await new Promise((done, reject) => { socket.once("error", reject); udp ? socket.bind(port, "127.0.0.1", done) : socket.listen(port, "127.0.0.1", done); });
    return { port: socket.address().port, release: () => new Promise(done => socket.close(done)) };
}
async function unusedPort(udp = false) { const held = await holdPort(0, udp); await held.release(); return held.port; }
async function main() {
    process.umask(0o077);
    let state = resolve(".local/parley"), selected = "connect", cpuProfile = false, assistant = false, live = null, simulatedContacts = false, nativeAudioTrace = false, serverLog = false;
    const args = process.argv.slice(2), seen = new Set();
    for (let index = 0; index < args.length; index += 2) {
        const flag = args[index], value = args[index + 1];
        if (!["--state", "--connect", "--assistant", "--contacts", "--cpu-profile", "--native-audio-trace", "--server-log", "--vapi-assistant", "--vapi-socket", "--vapi-model"].includes(flag) || !value || seen.has(flag)) fail("invalid-app-arguments");
        seen.add(flag);
        if (flag === "--state") state = resolve(value);
        else if (flag === "--connect") selected = value;
        else if (flag === "--assistant" && ["vapi", "vapi-loopback"].includes(value)) live = { ...live, mode: value };
        else if (flag === "--vapi-assistant") live = { ...live, assistantId: value };
        else if (flag === "--vapi-socket") live = { ...live, socket: value };
        else if (flag === "--vapi-model") live = { ...live, model: value };
        else if (flag === "--assistant" || flag === "--contacts") {
            if (value !== "simulated") fail("invalid-app-arguments");
            if (flag === "--assistant") assistant = true; else simulatedContacts = true;
        } else {
            if (value !== "bounded") fail("invalid-app-arguments");
            if (flag === "--cpu-profile") cpuProfile = true; else if (flag === "--server-log") serverLog = true; else nativeAudioTrace = true;
        }
    }
    // A live assistant is asked for by name and has its provider's assistant named.
    // It is never mixed with the simulated one, and the loopback stand-in takes no provider settings.
    if (live && (!live.mode || assistant || simulatedContacts || (live.mode === "vapi" ? !live.assistantId : live.assistantId || live.socket))) fail("invalid-app-arguments");
    let liveKey = null, loopback = null;
    if (live?.mode === "vapi") { stage = "live-assistant-key"; liveKey = await (await import("./live-assistant.mjs")).liveSecret(); }
    const serverLogLimit = serverLog ? 32 * 1024 * 1024 : nativeAudioTrace ? 8 * 1024 * 1024 : undefined;
    // Resolve a regular installed package before creating any Connect state.
    stage = "installed-sdk";
    const entry = fileURLToPath(import.meta.resolve("@rudeless/connect"));
    const packageRoot = dirname(dirname(entry));
    const packageInfo = JSON.parse(await readFile(join(packageRoot, "package.json"), "utf8"));
    if (!entry.split("/").includes("node_modules") || (await lstat(packageRoot)).isSymbolicLink() ||
        packageInfo.name !== "@rudeless/connect" || packageInfo.version !== "0.1.0") fail("installed-sdk-required");
    const { NodeAdministrativeClient, NodeClient } = await import("@rudeless/connect");
    const installed = await executablePath(selected), binarySha = await digest(installed);
    await privateDirectory(state);
    const entries = await readdir(state);
    if (entries.length && !entries.includes("setup.json")) fail("app-setup-incomplete");
    // Reuse the journal's transactional live-owner fencing. This is a separate,
    // empty application journal, never Connect's own authoritative database.
    const ownership = await AppIntents.open(join(state, "run-ownership"));
    const controller = new AbortController(), children = [], runId = randomUUID(); let sequence = 0, forced = false, desk = null;
    const stop = () => controller.abort(Object.assign(Error(), { code: "app-stopped" }));
    process.once("SIGINT", stop); process.once("SIGTERM", stop);
    async function child(file, argv, name, maximum = 2 * 1024 * 1024, settings = {}) {
        controller.signal.throwIfAborted();
        const path = join(state, "logs", runId + "-" + sequence++ + "-" + name + ".log");
        const log = await open(path, "wx", 0o600);
        const env = Object.fromEntries(["PATH", "HOME", "TMPDIR", "LANG", "LC_ALL", "SYSTEMROOT"].filter(key => process.env[key] !== undefined).map(key => [key, process.env[key]]));
        if (cpuProfile && name === "app") env.PARLEY_APP_CPU_PROFILE = "1";
        if (nativeAudioTrace && name === "server") env.RUST_LOG = "warn,rvoip_core::audio_path=trace";
        else if (serverLog && name === "server") env.RUST_LOG = "warn,connect_service=debug,connect_store=debug";
        Object.assign(env, settings);
        const processChild = spawn(file, argv, { env, stdio: ["ignore", "pipe", "pipe"] });
        const record = { process: processChild, failed: null, bytes: 0, writing: Promise.resolve() };
        let diagnosticBuffer = "";
        record.done = new Promise(done => {
            processChild.once("error", error => done({ error }));
            processChild.once("close", (code, signal) => done({ code, signal }));
        });
        for (const stream of [processChild.stdout, processChild.stderr]) stream.on("data", bytes => {
            record.bytes += bytes.length;
            if (record.bytes > maximum) { record.failed = "app-log-capacity"; processChild.kill("SIGTERM"); return; }
            record.writing = record.writing.then(() => log.writeFile(bytes)).catch(() => { record.failed = "app-log-write"; processChild.kill("SIGTERM"); });
            if (name === "app" && stream === processChild.stderr) {
                diagnosticBuffer += bytes.toString();
                if (diagnosticBuffer.length > 8192) diagnosticBuffer = "";
                let end;
                while ((end = diagnosticBuffer.indexOf("\n")) >= 0) {
                    const line = diagnosticBuffer.slice(0, end); diagnosticBuffer = diagnosticBuffer.slice(end + 1);
                    if (/^PARLEY_APP_FAILURE \{[^\n]+\}$/.test(line)) process.stderr.write(line + "\n");
                }
            }
        });
        record.finished = record.done.then(async result => {
            try { await record.writing; await log.sync(); }
            catch { record.failed = "app-log-write"; }
            finally { await log.close().catch(() => { record.failed = "app-log-write"; }); }
            return result;
        });
        children.push(record); return record;
    }
    async function bounded(record, timeoutMs) {
        const settled = await deadline(record.finished, timeoutMs, controller.signal);
        if (!settled || settled.code !== 0 || settled.signal || settled.error || record.failed) fail("app-command-incomplete");
    }
    async function ready(record, port) {
        const until = Date.now() + 15000;
        while (Date.now() < until) {
            controller.signal.throwIfAborted();
            if (record.process.exitCode !== null || record.process.signalCode !== null || record.failed) fail("app-server-unavailable");
            const connected = await new Promise(done => {
                const socket = createConnection({ host: "127.0.0.1", port }); let settled = false;
                const finish = value => { if (!settled) { settled = true; socket.destroy(); done(value); } };
                socket.setTimeout(250); socket.on("connect", () => finish(true)); socket.on("error", () => finish(false)); socket.on("timeout", () => finish(false));
            });
            if (connected) return;
            await pause(50, controller.signal);
        }
        fail("app-server-unavailable");
    }
    try {
        stage = "runtime-and-plan";
        await privateDirectory(join(state, "runtime")); await privateDirectory(join(state, "logs"));
        const runtime = join(state, "runtime", "connect");
        let existing = false;
        try { await lstat(runtime); existing = true; } catch (error) { if (error.code !== "ENOENT") throw error; }
        if (!existing) {
            // Copy-on-write where supported; the user's installed inode never
            // becomes mutable application state through a hard link.
            await copyFile(installed, runtime, constants.COPYFILE_EXCL | constants.COPYFILE_FICLONE);
            await chmod(runtime, 0o700);
            const copied = await open(runtime, "r"); try { await copied.sync(); } finally { await copied.close(); }
        }
        const info = await lstat(runtime);
        if (!info.isFile() || info.isSymbolicLink() || info.nlink !== 1 || info.size < 1 || info.size > 512 * 1024 * 1024 ||
            (info.mode & 0o077) || !(info.mode & 0o100) ||
            await realpath(runtime) !== runtime || await digest(runtime) !== binarySha || await digest(installed) !== binarySha) fail("app-runtime-changed");
        const ports = { native: await unusedPort(true), http: await unusedPort(), ui: await unusedPort() };
        // HTTP and UI are distinct TCP listeners, even if sequential ephemeral
        // reservations happen to return the same number.
        for (let attempt = 0; ports.ui === ports.http && attempt < 8; attempt++) ports.ui = await unusedPort();
        if (ports.ui === ports.http) fail("app-port-reservation");
        const plan = await loadOrCreatePlan(state, binarySha, ports);
        const execute = async args => bounded(await child(runtime, args, args[0], 128 * 1024), 30000);
        const installation = join(state, "installation");
        let initialized = false;
        try { await lstat(installation); initialized = true; } catch (error) { if (error.code !== "ENOENT") throw error; }
        stage = "initialize";
        if (!initialized) await execute(["init", "--directory", installation, "--bind", "127.0.0.1:" + plan.ports.native,
            "--http-bind", "127.0.0.1:" + plan.ports.http]);
        // Only the public initializer owns these files. An incomplete existing
        // installation is preserved and refused, never replaced or repaired.
        await verifyBootstrap(state, !initialized);
        stage = "server-startup";
        let server = await child(runtime, ["serve", "--config", join(installation, "server.toml")], "server", serverLogLimit);
        await ready(server, plan.ports.http);
        stage = "scoped-actor-setup";
        const createAdministrativeClient = config => new NodeAdministrativeClient({ config, executable: runtime });
        const createParticipantClient = config => new NodeClient({ config, executable: runtime });
        const { actors } = await configureActors({ directory: state, plan, execute, signal: controller.signal, createAdministrativeClient, createParticipantClient });
        if (simulatedContacts) {
            // Telephone and texts are the operator's settings, so the server
            // starts once more with them. Only this process knows their keys.
            stage = "simulated-contacts";
            const [{ ContactDesk, numbers }, { configureContacts, writeContactServer, consents }, { loadScenario }] = await Promise.all(
                [import("../fixtures/desk.mjs"), import("./contacts.mjs"), import("../scenario.mjs")]);
            const contacts = await configureContacts({ directory: state, plan, actors, numbers, execute, createAdministrativeClient, createParticipantClient, signal: controller.signal });
            server.process.kill("SIGTERM"); await bounded(server, 15000);
            const scenario = await loadScenario(), tones = Object.fromEntries(["owner", "assistant", "booker", "organizer"].map(role => [role, scenario.actors[role].marker_hz]));
            // The app does not listen yet and the server has stopped. Their ports
            // stay taken while the phones and the new listeners get theirs.
            const kept = [await holdPort(plan.ports.ui), await holdPort(plan.ports.http), await holdPort(plan.ports.native, true)];
            desk = await ContactDesk.start({ stateDirectory: join(state, "simulated-contacts"), tones, people: Object.fromEntries(actorDefinitions
                .filter(actor => actor.kind === "human").map(actor => [actor.role, { label: actor.label, markerHz: scenario.actors[actor.role].marker_hz }])) });
            const own = { sip: await unusedPort(true), callbacks: await unusedPort(), media: Math.min(await unusedPort(true), 65000) & ~1 };
            await Promise.all(kept.map(held => held.release()));
            desk.consent(consents(contacts), "http://127.0.0.1:" + own.callbacks);
            const settings = await writeContactServer({ directory: state, contacts, numbers, ports: own, verificationKey: desk.verificationKey,
                authorities: { owner: desk.sipAuthority("owner"), organizer: desk.sipAuthority("organizer") }, confirmationDigit: String(scenario.business_policy.phone_confirmation.digit) });
            stage = "server-startup";
            server = await child(runtime, ["serve", "--config", settings], "server", serverLogLimit, desk.serverEnvironment);
            await ready(server, plan.ports.http);
        }
        if (live) {
            // Which assistant answers is the operator's setting, so the server starts
            // once more with it. The provider's key goes to the server alone.
            stage = "live-assistant";
            const { configureLiveAssistant, writeLiveServer, KEY, VAPI } = await import("./live-assistant.mjs");
            let provider = { ...VAPI, ...(live.socket ? { socket: live.socket } : {}) }, references = liveKey?.references, environment = liveKey?.serverEnvironment;
            if (live.mode === "vapi-loopback") {
                const [{ LoopbackVapi }, { loadScenario }] = await Promise.all([import("../fixtures/vapi.mjs"), import("../scenario.mjs")]);
                live.assistantId = "00000000-0000-4000-8000-000000000074";
                // The stand-in's key comes the way the provider's does: in a variable of the shell, named by a reference, never written by the app.
                loopback = await LoopbackVapi.start({ assistantId: live.assistantId, markerHz: (await loadScenario()).actors.assistant.marker_hz, key: process.env.PARLEY_LOOPBACK_PROVIDER_KEY });
                provider = loopback.provider; references = join(state, "loopback-secret-references.toml"); environment = { PARLEY_LOOPBACK_PROVIDER_KEY: loopback.key, CONNECT_SECRET_REFERENCES: references, CONNECT_VAPI_API_BASE_URL: provider.api };
                await writeExact(references, Buffer.from(`version = 1\n[references.${KEY}]\nstorage = "environment"\nvariable = "PARLEY_LOOPBACK_PROVIDER_KEY"\n`));
            }
            const bound = await configureLiveAssistant({ directory: state, plan, actors, execute, assistantId: live.assistantId, createAdministrativeClient, createParticipantClient, signal: controller.signal });
            server.process.kill("SIGTERM"); await bounded(server, 15000);
            const settings = await writeLiveServer({ directory: state, endpointId: bound.endpointId, bound, references, provider, loopback: live.mode === "vapi-loopback", model: live.model ?? "gpt-4o-mini",
                prompt: "You are the travel assistant of the Parley example. Speak briefly. Use what the owner chose to share with you, and say so when you were given nothing." });
            stage = "server-startup";
            server = await child(runtime, ["serve", "--config", settings], "server", serverLogLimit, environment);
            await ready(server, plan.ports.http);
        }
        stage = "application-startup";
        const app = await child(process.execPath, [fileURLToPath(new URL("./main.mjs", import.meta.url)), "--config", join(state, "app.json"),
            ...(assistant ? ["--assistant", "simulated"] : []), ...(live ? ["--assistant", live.mode] : []), ...(simulatedContacts ? ["--phone", join(state, "phone.json")] : [])], "app");
        await ready(app, plan.ports.ui);
        controller.signal.throwIfAborted();
        if (desk) process.stdout.write("Simulated phones: " + desk.origin + "\n");
        if (loopback) process.stdout.write("Loopback provider, not a live assistant: " + loopback.origin + "\n");
        if (live?.mode === "vapi") process.stdout.write("LIVE assistant at the provider: calls to it are billed to the provider account.\n");
        process.stdout.write("Parley local synthetic app: http://127.0.0.1:" + plan.ports.ui + "\n");
        stage = "application-running";
        // A stopped component ends this owned run. Never silently respawn it.
        await Promise.race([server.finished, app.finished, new Promise(done => controller.signal.addEventListener("abort", done, { once: true }))]);
        if (!controller.signal.aborted) fail(server.failed ?? app.failed ?? "app-component-stopped");
    } finally {
        controller.abort();
        for (const record of [...children].reverse()) {
            const running = record.process.exitCode === null && record.process.signalCode === null;
            if (running) record.process.kill("SIGTERM");
            let result = await deadline(record.finished, 10000);
            if (!result) { forced = true; record.process.kill("SIGKILL"); result = await record.finished; }
            // A command that already exited unsuccessfully is the primary
            // failure, not evidence that its joined process leaked at cleanup.
            if (running && (result.code !== 0 || result.signal || result.error || record.failed)) forced = true;
        }
        await desk?.close().catch(() => { forced = true; });
        await loopback?.close().catch(() => { forced = true; });
        process.removeListener("SIGINT", stop); process.removeListener("SIGTERM", stop); ownership.close();
        if (forced) fail("app-cleanup-incomplete");
    }
}
await main().catch(error => {
    if (error.code === "app-stopped") return;
    const location = /\/app\/([a-z_]+\.mjs):(\d+):(\d+)/.exec(String(error.stack));
    const code = typeof error.code === "string" && /^app-[a-z-]{1,48}$/.test(error.code) ? error.code : "setup-action-failed";
    const kinds = ["validation", "configuration", "authentication", "authorization", "deadline", "cancelled", "protocol", "remote-error", "transport-uncertain"];
    process.stderr.write("PARLEY_SETUP_FAILURE " + JSON.stringify({ stage, code,
        kind: kinds.includes(error.kind) ? error.kind : null,
        location: location ? { file: location[1], line: Number(location[2]), column: Number(location[3]) } : null }) + "\n");
    process.stderr.write("Local setup/run did not complete during " + stage + ". Preserve its original .local state and inspect its private logs before restarting.\n");
    process.exitCode = 1;
});
