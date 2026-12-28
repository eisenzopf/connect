import assert from "node:assert/strict";
import { chmod, mkdtemp, mkdir, readFile, rm, symlink, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { hostedLabel, HostedAssistant, KEY, liveSecret, writeLiveServer } from "./live-assistant.mjs";

const refuses = (work, code) => assert.rejects(work, error => error?.code === code);
async function place(t) { const directory = await mkdtemp(join(tmpdir(), "parley-live-")); t.after(() => rm(directory, { recursive: true, force: true })); return directory; }
async function references(t, text, mode = 0o600) {
    const path = join(await place(t), "secret-references.toml"); await writeFile(path, text, { mode }); await chmod(path, mode); return path;
}
const inEnvironment = `version = 1\n\n[references.${KEY}]\nstorage = "environment"\nvariable = "${KEY}"\n`;
const inKeychain = `version = 1\n\n[references.${KEY}]\nstorage = "keychain"\nservice = "Connect/provider"\naccount = "vapi"\n`;

test("the key is a reference: named by the installation's file, never by the app", async t => {
    const path = await references(t, inEnvironment);
    assert.deepEqual(await liveSecret({ CONNECT_SECRET_REFERENCES: path, [KEY]: "value-for-this-test" }),
        { references: path, serverEnvironment: { [KEY]: "value-for-this-test" } });
    // A keychain reference is read by the server alone, so nothing is handed on.
    const keychain = await references(t, inKeychain);
    assert.deepEqual(await liveSecret({ CONNECT_SECRET_REFERENCES: keychain }), { references: keychain, serverEnvironment: {} });
});

test("without a key there is no live assistant", async t => {
    const path = await references(t, inEnvironment);
    await refuses(liveSecret({}), "app-live-assistant-key");
    await refuses(liveSecret({ [KEY]: "set-but-no-references-file" }), "app-live-assistant-key");
    await refuses(liveSecret({ CONNECT_SECRET_REFERENCES: "relative/secret-references.toml", [KEY]: "x" }), "app-live-assistant-key");
    await refuses(liveSecret({ CONNECT_SECRET_REFERENCES: path }), "app-live-assistant-key");
    await refuses(liveSecret({ CONNECT_SECRET_REFERENCES: path, [KEY]: "" }), "app-live-assistant-key");
    await refuses(liveSecret({ CONNECT_SECRET_REFERENCES: join(path, "missing"), [KEY]: "x" }), "app-live-assistant-key");
    // Another key's reference, a file that others can read, a link, and a store that is neither of the two.
    await refuses(liveSecret({ CONNECT_SECRET_REFERENCES: await references(t, inEnvironment.replace(KEY, "OTHER_KEY")), [KEY]: "x" }), "app-live-assistant-key");
    await refuses(liveSecret({ CONNECT_SECRET_REFERENCES: await references(t, inEnvironment, 0o644), [KEY]: "x" }), "app-live-assistant-key");
    const link = join(await place(t), "link.toml"); await symlink(path, link);
    await refuses(liveSecret({ CONNECT_SECRET_REFERENCES: link, [KEY]: "x" }), "app-live-assistant-key");
    await refuses(liveSecret({ CONNECT_SECRET_REFERENCES: await references(t, inEnvironment.replace("environment", "file")), [KEY]: "x" }), "app-live-assistant-key");
    await refuses(liveSecret({ CONNECT_SECRET_REFERENCES: await references(t, inEnvironment.replace(`"${KEY}"`, '"lower case"')), [KEY]: "x" }), "app-live-assistant-key");
});

test("no assistant that a provider answers for is called simulated", () => {
    assert.equal(hostedLabel("vapi"), "Assistant (live, Vapi)");
    assert.equal(hostedLabel("vapi-loopback"), "Assistant (loopback provider)");
    for (const mode of ["vapi", "vapi-loopback"]) assert.doesNotMatch(hostedLabel(mode), /simulated/i);
    for (const mode of ["simulated", "manual", undefined, ""]) assert.throws(() => hostedLabel(mode), error => error.code === "invalid-app-configuration");
    assert.throws(() => new HostedAssistant({ mode: "simulated", createClient: () => ({}), ownerIdentityId: "identity_owner", identityId: "identity_assistant" }),
        error => error.code === "invalid-app-configuration");
});

const identifier = name => name + "_0123456789abcdef";
const bound = { route: "assistant-route", chatEndpointId: identifier("endpoint"), operatorCredentialId: identifier("credential"), assistantIdentityId: identifier("identity"),
    assistantCredentialId: identifier("credential2"), conversationId: identifier("conversation"), assistantId: "00000000-0000-4000-8000-000000000074",
    audience: [identifier("participant"), identifier("participant2")] };
async function installation(t) {
    const directory = await place(t); await chmod(directory, 0o700); await mkdir(join(directory, "installation"), { mode: 0o700 });
    await writeFile(join(directory, "installation/server.toml"), 'database = "connect.db"\n', { mode: 0o600 }); return directory;
}

test("the live server settings name the provider, the reference and the bound conversation", async t => {
    const directory = await installation(t);
    const path = await writeLiveServer({ directory, endpointId: identifier("endpoint9"), bound, references: "/private/secret-references.toml", model: "gpt-4o-mini", prompt: "Answer briefly." });
    const text = await readFile(path ?? join(directory, "installation/server.live.toml"), "utf8");
    assert.ok(text.startsWith('database = "connect.db"\n'));
    for (const line of ['secret_references = "/private/secret-references.toml"', `secret_ref = "${KEY}"`, 'api_base = "https://api.vapi.ai/"', 'websocket_origin = "wss://api.vapi.ai/"',
        "loopback_fixture = false", `conversation_id = "${bound.conversationId}"`, `target = "${bound.assistantId}"`, 'connector = "vapi"'])
        assert.ok(text.includes(line + "\n"), line);
    assert.equal((await readFile(join(directory, "installation/server.toml"), "utf8")), 'database = "connect.db"\n');
});

test("a live server never gets a plain address, and a stand-in is always marked as one", async t => {
    const directory = await installation(t), common = { directory, endpointId: identifier("endpoint9"), bound, references: "/r.toml", model: "m", prompt: "p" };
    const local = { api: "http://127.0.0.1:9/", socket: "ws://127.0.0.1:9/" };
    await refuses(writeLiveServer({ ...common, provider: local }), "invalid-app-arguments");
    await refuses(writeLiveServer({ ...common, provider: { api: "https://api.vapi.ai/v2/", socket: "wss://api.vapi.ai/" } }), "invalid-app-arguments");
    await refuses(writeLiveServer({ ...common, loopback: true }), "invalid-app-arguments");
    await refuses(writeLiveServer({ ...common, prompt: " " }), "invalid-app-arguments");
    await writeLiveServer({ ...common, provider: local, loopback: true });
    assert.match(await readFile(join(directory, "installation/server.live.toml"), "utf8"), /^loopback_fixture = true$/m);
});
