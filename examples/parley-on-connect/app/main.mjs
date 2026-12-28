// Run from an ordinary installed-package consumer. No repository SDK import.
import { readFile, lstat, realpath } from "node:fs/promises";
import { createReadStream, readFileSync } from "node:fs";
import { createHash } from "node:crypto";
import { dirname, resolve, relative, sep } from "node:path";
import { fileURLToPath } from "node:url";
import { AppIntents } from "./intents.mjs";
import { AppGateway } from "./gateway.mjs";
import { startAppServer } from "./server.mjs";
import { ActorFiles, applicationClients } from "./files.mjs";
import { appDiagnostic } from "./diagnostics.mjs";
import { startCpuProfile } from "./cpu-profile.mjs";

const fail = code => { const error = Error(code); error.code = code; throw error; };
async function digest(path) {
    const hash = createHash("sha256"); for await (const block of createReadStream(path)) hash.update(block); return hash.digest("hex");
}
function inside(root, name) {
    if (typeof name !== "string" || !name || name.length > 512 || name.includes("\\")) fail("invalid-app-configuration");
    const path = resolve(root, name), child = relative(root, path);
    if (!child || child.startsWith(".." + sep) || child === ".." || resolve(name) === name) fail("invalid-app-configuration");
    return path;
}
async function checkedAsset(root, name, expected, executable = false) {
    const path = inside(root, name), info = await lstat(path);
    if (!info.isFile() || info.isSymbolicLink() || await realpath(path) !== path ||
        info.size > (executable ? 512 * 1024 * 1024 : 65536) ||
        (executable ? !(info.mode & 0o100) : Boolean(info.mode & 0o077)) ||
        !/^[a-f0-9]{64}$/.test(expected) || await digest(path) !== expected) fail("app-asset-changed");
    return path;
}
async function privateBytes(path) {
    const info = await lstat(path);
    if (!info.isFile() || info.isSymbolicLink() || info.size > 65536 || (info.mode & 0o077) || await realpath(path) !== path) fail("invalid-app-configuration");
    return readFile(path, "utf8");
}
async function main() {
    process.umask(0o077);
    const args = process.argv.slice(2), options = {};
    for (let index = 0; index < args.length; index += 2) {
        if (!["--config", "--assistant", "--phone"].includes(args[index]) || !args[index + 1] || Object.hasOwn(options, args[index])) fail("invalid-app-configuration");
        options[args[index]] = args[index + 1];
    }
    const simulatedAssistant = options["--assistant"] === "simulated";
    const hostedAssistant = ["vapi", "vapi-loopback"].includes(options["--assistant"]);
    if (!options["--config"] || (options["--assistant"] && !simulatedAssistant && !hostedAssistant)) fail("invalid-app-configuration");
    const configPath = resolve(options["--config"]), directory = dirname(configPath), info = await lstat(configPath);
    if (!directory.split(sep).includes(".local") || !info.isFile() || info.isSymbolicLink() ||
        info.size > 65536 || (info.mode & 0o077) || (await lstat(directory)).mode & 0o077 ||
        await realpath(directory) !== directory) fail("invalid-app-configuration");
    const config = JSON.parse(await readFile(configPath, "utf8"));
    if (config.profile !== "parley-local-app/1" || config.mode !== "fixture" || config.sdkVersion !== "0.1.0" ||
        !config.actors?.owner || Object.keys(config.actors).length > 5) fail("invalid-app-configuration");
    const entry = fileURLToPath(import.meta.resolve("@rudeless/connect"));
    const packageRoot = dirname(dirname(entry));
    const packageInfo = JSON.parse(await readFile(resolve(packageRoot, "package.json"), "utf8"));
    if (!(await lstat(packageRoot)).isDirectory() || (await lstat(packageRoot)).isSymbolicLink() ||
        !entry.split(sep).includes("node_modules") || packageInfo.name !== "@rudeless/connect" ||
        packageInfo.version !== config.sdkVersion) fail("installed-sdk-required");
    const { NodeClient, HttpClient, CanonicalHttpClient, SdkRtpPacket } = await import("@rudeless/connect");
    const executable = await checkedAsset(directory, config.runtime.executable, config.runtime.sha256, true);
    const actors = {};
    for (const [role, actor] of Object.entries(config.actors)) {
        if (!actor.assets || !Object.hasOwn(actor.assets, actor.config) || Object.keys(actor.assets).length > 32) fail("invalid-app-configuration");
        for (const [name, expected] of Object.entries(actor.assets)) await checkedAsset(directory, name, expected);
        actors[role] = { identityId: actor.identityId, label: actor.label, config: inside(directory, actor.config),
            files: inside(directory, dirname(actor.config) + "/application.toml") };
    }
    if (options["--phone"]) {
        // A person's own phone, set up by the operator, with the right to move to it.
        const path = inside(directory, relative(directory, resolve(options["--phone"]))), phone = JSON.parse(await privateBytes(path));
        if (phone.profile !== "parley-local-phone/1" || !actors[phone.role] || !phone.assets || !Object.hasOwn(phone.assets, phone.config) ||
            Object.keys(phone.assets).length > 32) fail("invalid-app-configuration");
        for (const [name, expected] of Object.entries(phone.assets)) await checkedAsset(directory, name, expected);
        actors[phone.role].phone = { endpointId: phone.endpointId, config: inside(directory, phone.config) };
    }
    const journal = await AppIntents.open(resolve(directory, "application-state"));
    let profiler;
    try { profiler = process.env.PARLEY_APP_CPU_PROFILE === "1" ? await startCpuProfile(resolve(directory, "logs")) : null; }
    catch (error) { journal.close(); throw error; }
    const onError = (error, context) => {
        process.stderr.write("PARLEY_APP_FAILURE " + JSON.stringify(appDiagnostic(error, context)) + "\n");
        // End the original profile at its first relevant failure, before a
        // subsequent browser observation timeout adds unrelated idle samples.
        if (context?.phase === "media-control-supervision")
            void profiler?.stop("media-control-supervision").catch(() => {});
    };
    const createClient = actor => new NodeClient({ config: actor.config, executable });
    const createRtpPacket = (sequence, bytes) => new SdkRtpPacket(sequence, bytes);
    const createFiles = actor => new ActorFiles(applicationClients({ HttpClient, CanonicalHttpClient }, readFileSync(actor.files, "utf8")));
    let app, closing, assistant = null;
    if (simulatedAssistant) {
        // The first-conversation kit ships only app/. The simulated peers and
        // their scenario load only when this rehearsal asks for them.
        const [{ SimulatedAssistant }, { ScriptedModel }, { loadScenario }] = await Promise.all(
            [import("./assistant.mjs"), import("../fixtures/model.mjs"), import("../scenario.mjs")]);
        const scenario = await loadScenario(), model = await ScriptedModel.load();
        assistant = new SimulatedAssistant({ createClient: () => createClient(actors.assistant), createPacket: createRtpPacket,
            ownerIdentityId: actors.owner.identityId, identityId: actors.assistant.identityId,
            permittedContext: sessionId => gateway.permittedContext(sessionId),
            line: model.respond("opening").text, frequency: scenario.actors.assistant.marker_hz, onError });
    }
    // Connect hosts this assistant at the provider. The app only knows that a voice call to it can be answered.
    if (hostedAssistant) actors.assistant.label = (await import("./live-assistant.mjs")).hostedLabel(options["--assistant"]);
    if (hostedAssistant) assistant = new (await import("./live-assistant.mjs")).HostedAssistant({ mode: options["--assistant"],
        createClient: () => createClient({ config: inside(directory, "assistant-host/sdk.toml") }), ownerIdentityId: actors.owner.identityId, identityId: actors.assistant.identityId, onError });
    const gateway = new AppGateway({ journal, actors, createRtpPacket, createClient, createFiles, assistant, onError });
    async function close(failed = false) {
        if (!closing) closing = (async () => {
            try { await assistant?.close(); if (app) await app.close(); else await gateway.close(); }
            finally { try { await profiler?.stop(); } finally { journal.close(); } }
        })();
        try { await closing; process.exitCode = failed ? 1 : 0; }
        catch { process.stderr.write("Local app cleanup did not finish; preserve its original state.\n"); process.exitCode = 1; }
    }
    try {
        app = await startAppServer({ gateway, sdkDirectory: dirname(fileURLToPath(import.meta.resolve("@rudeless/connect/browser"))),
            port: config.port, roles: Object.entries(actors).map(([role, value]) => ({ role, label: value.label })), onError });
        assistant?.start();
        process.once("SIGINT", () => { void close(); }); process.once("SIGTERM", () => { void close(); });
        process.once("uncaughtException", () => { void close(true); }); process.once("unhandledRejection", () => { void close(true); });
        process.stdout.write("Parley local synthetic app: " + app.origin + "\n");
    } catch { await close(true); throw Error(); }
}
await main().catch(() => { process.stderr.write("Local app could not start. Preserve its state and check setup.\n"); process.exitCode = 1; });
