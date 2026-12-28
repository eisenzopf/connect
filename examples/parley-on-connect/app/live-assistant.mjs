// A voice assistant that Connect itself hosts at a provider (Vapi), beside the
// simulated one. This is the operator's part of the setup: it names the provider's
// assistant as an Endpoint of the assistant's identity and tells the server where
// its key is kept. The key never passes through this code: Connect reads it
// through the installation's secret references. The app and its pages reach the
// assistant only as a participant of a Session, through the public client.
import { randomUUID } from "node:crypto";
import { lstat, open, readFile, rename } from "node:fs/promises";
import { isAbsolute, join } from "node:path";
import { combineSdkConfig, privateBytes, privateDirectory, writeExact } from "./setup.mjs";
import { steady } from "./steady.mjs";

const fail = code => { throw Object.assign(Error(code), { code }); };
const id = value => typeof value === "string" && /^[A-Za-z0-9._~-]{1,128}$/.test(value);
const encode = value => Buffer.from(JSON.stringify(value, null, 2) + "\n");
/** The name under which the installation's secret references keep the provider's key. */
export const KEY = "VAPI_PRIVATE_KEY";
/** What Connect asks of the credential with which it answers for a hosted assistant. */
const HOST_OPERATIONS = Object.freeze(["availability_get", "connection.offer", "context_view", "conversation.get", "health", "inbox", "operation.get", "resolve", "send", "session.accept",
    "session.observation.publish", "session.reject", "session_accept", "session_get", "stream.subscribe"]);
export const VAPI = Object.freeze({ api: "https://api.vapi.ai/", socket: "wss://api.vapi.ai/" });
const origin = (value, schemes) => { let url; try { url = new URL(value); } catch { fail("invalid-app-arguments"); }
    if (!schemes.includes(url.protocol) || url.pathname !== "/" || url.search || url.hash || url.username || url.password) fail("invalid-app-arguments"); return url.href; };

/**
 * Where the server finds the provider's key. `CONNECT_SECRET_REFERENCES` names the
 * installation's protected references file, which must hold `VAPI_PRIVATE_KEY`:
 * in the Keychain, or as the name of an environment variable. Only that variable's
 * presence is looked at here; its value goes to the server's own environment and
 * nowhere else. Without a key there is no live assistant, and no other one instead.
 */
export async function liveSecret(environment = process.env) {
    const references = environment.CONNECT_SECRET_REFERENCES;
    if (typeof references !== "string" || !isAbsolute(references)) fail("app-live-assistant-key");
    let text;
    try {
        const info = await lstat(references);
        if (!info.isFile() || info.isSymbolicLink() || info.size > 65536 || (info.mode & 0o077)) fail("app-live-assistant-key");
        text = await readFile(references, "utf8");
    } catch { fail("app-live-assistant-key"); }
    const section = new RegExp("^\\[references\\." + KEY + "\\][ \\t]*\\n((?:(?!\\[)[^\\n]*\\n?)*)", "m").exec(text)?.[1];
    if (section === undefined) fail("app-live-assistant-key");
    const field = name => new RegExp("^" + name + "[ \\t]*=[ \\t]*(?:\"([^\"\\\\\\n]*)\"|'([^'\\n]*)')[ \\t]*(?:#.*)?$", "m").exec(section)?.slice(1).find(value => value !== undefined);
    const storage = field("storage");
    if (storage === "keychain") return { references, serverEnvironment: {} };
    const variable = field("variable");
    if (storage !== "environment" || !/^[A-Z][A-Z0-9_]{0,63}$/.test(variable ?? "") || !environment[variable]) fail("app-live-assistant-key");
    return { references, serverEnvironment: { [variable]: environment[variable] } };
}

/** Connect's record that the assistant's identity is reached at this provider assistant. */
export async function configureLiveAssistant({ directory, plan, actors, assistantId, execute, createAdministrativeClient, createParticipantClient, signal }) {
    if (!/^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/.test(assistantId ?? "")) fail("invalid-app-arguments");
    const path = join(directory, "live-assistant.json"), options = { timeoutMs: 8000, ...(signal ? { signal } : {}) };
    let saved;
    try { saved = JSON.parse(await privateBytes(path)); } catch (error) {
        if (error.code !== "ENOENT") throw error;
        const original = prefix => prefix + "_" + randomUUID();
        await writeExact(path, encode({ profile: "parley-live-assistant/1", provider: "vapi", assistantId, host: original("credential"), line: original("endpoint"), lineVerify: original("verify"), chat: original("endpoint"), chatVerify: original("verify"), chatDevice: original("device"),
            conversation: original("conversation"), route: "assistant-" + randomUUID(), create: original("endpoint"), verify: original("verify"), device: original("device") }));
        saved = JSON.parse(await privateBytes(path));
    }
    // One installation, one provider assistant: another one needs a new state directory.
    if (saved.profile !== "parley-live-assistant/1" || saved.provider !== "vapi" || saved.assistantId !== assistantId ||
        ![saved.host, saved.line, saved.lineVerify, saved.chat, saved.chatVerify, saved.chatDevice, saved.conversation, saved.route, saved.create, saved.verify, saved.device].every(id)) fail("app-live-assistant-refused");
    // The credential with which the server answers for the assistant: its own, apart
    // from the one the app holds, with only what a hosted voice needs.
    const installation = join(directory, "installation"), request = join(directory, "requests", "assistant-host.json"), host = join(directory, "assistant-host");
    await writeExact(request, encode({ operation_id: saved.host, identity_id: actors.assistant.identityId, operations: HOST_OPERATIONS,
        recipients: Object.values(actors).map(actor => actor.identityId).filter(value => value !== actors.assistant.identityId).sort(), expires_at: plan.expiresAt }));
    let exists = false; try { await lstat(host); exists = true; } catch (error) { if (error.code !== "ENOENT") throw error; }
    await execute(exists ? ["issue-resume", "--config", join(installation, "operator.application.toml"), "--installation", host] :
        ["issue", "--config", join(installation, "operator.application.toml"), "--native-template", join(installation, "operator.toml"),
            "--request", request, "--output", host, "--signing-algorithm", "EdDSA"]);
    await privateDirectory(host);
    // The server wants its own peer to give up a request within five seconds.
    const peer = (await privateBytes(join(host, "client.toml"))).toString();
    if (!/^timeout_ms = \d+$/m.test(peer)) fail("app-live-assistant-refused");
    await writeExact(join(host, "host.toml"), Buffer.from(peer.replace(/^timeout_ms = \d+$/m, "timeout_ms = 5000")));
    // The same credential answers the call in the app, because Connect hosts only a call that its configured host accepted.
    await combineSdkConfig(host, "client.toml", "application.toml", "sdk.toml");
    const admin = createAdministrativeClient(join(directory, "installation", "operator.sdk.toml")); let result;
    try {
        const provision = async command => {
            const operation = await admin.provision(admin.validateProvisioning(command), { ...options, operationId: command.operation_id });
            const done = await operation.wait(options);
            if (done.snapshot.state !== "completed" || done.value?.kind !== "endpoint" || !id(done.value.endpoint_id)) fail("app-live-assistant-unobserved");
            return done.value;
        };
        const endpoint = await provision({ type: "endpoint", operation_id: saved.create, identity_id: actors.assistant.identityId,
            device: { id: saved.device, kind: "service", platform: "vapi" }, transport: "vapi-voice", address: assistantId, capabilities: ["audio"], secret_ref: KEY });
        // The line on which the server carries the assistant's sound into a Session.
        const word = name => new RegExp("^" + name + " = \"([A-Za-z0-9._~-]{1,128})\"$", "m").exec(peer)?.[1] ?? fail("app-live-assistant-refused");
        const device = { id: word("device_id"), kind: word("device_kind"), platform: word("device_platform") };
        const line = await provision({ type: "endpoint", operation_id: saved.line, identity_id: actors.assistant.identityId, device, transport: "quic",
            address: "quic://127.0.0.1:" + plan.ports.native + "/parley-media/" + device.id, capabilities: ["audio"], secret_ref: null });
        if (line.verification_state !== "verified" && (await provision({ type: "verify_endpoint", operation_id: saved.lineVerify, endpoint_id: line.endpoint_id,
            expected_revision: line.revision, evidence_ref: "parley-server-hosted-assistant-line" })).verification_state !== "verified") fail("app-live-assistant-unobserved");
        // The operator named this assistant. Whether the provider knows it shows only when a call is made.
        const verified = endpoint.verification_state === "verified" ? endpoint : await provision({ type: "verify_endpoint", operation_id: saved.verify,
            endpoint_id: endpoint.endpoint_id, expected_revision: endpoint.revision, evidence_ref: "parley-operator-named-provider-assistant" });
        if (verified.verification_state !== "verified" || verified.endpoint_id !== endpoint.endpoint_id) fail("app-live-assistant-unobserved");
        // Typed messages reach the same provider assistant. This Endpoint is also what binds it to the conversation.
        const chat = await provision({ type: "endpoint", operation_id: saved.chat, identity_id: actors.assistant.identityId,
            device: { id: saved.chatDevice, kind: "service", platform: "vapi" }, transport: "vapi-chat", address: assistantId, capabilities: ["messaging"], secret_ref: KEY });
        if (chat.verification_state !== "verified" && (await provision({ type: "verify_endpoint", operation_id: saved.chatVerify, endpoint_id: chat.endpoint_id,
            expected_revision: chat.revision, evidence_ref: "parley-operator-named-provider-assistant" })).verification_state !== "verified") fail("app-live-assistant-unobserved");
        result = { endpointId: endpoint.endpoint_id, chatEndpointId: chat.endpoint_id, route: saved.route };
    } finally { await admin.close({ timeoutMs: 5000 }); }
    // Connect hosts the assistant in the conversations that its settings name, so this one exists before the server starts with them.
    const owner = createParticipantClient(join(directory, actors.owner.config));
    try {
        const operation = await owner.conversations.create({ participants: [actors.assistant.identityId], policy: "persistent" }, { ...options, operationId: saved.conversation });
        const conversationId = (await operation.wait(options)).value?.id; if (!id(conversationId)) fail("app-live-assistant-unobserved");
        const current = await owner.conversations.byId(conversationId).refresh(options);
        const participant = role => current.participants.find(person => person.identityId === actors[role].identityId && person.active)?.id ?? fail("app-live-assistant-unobserved");
        const issued = role => privateBytes(join(directory, "actors", role, "issued.json")).then(bytes => JSON.parse(bytes));
        return { ...result, conversationId, audience: [participant("owner"), participant("assistant")], assistantIdentityId: actors.assistant.identityId, assistantId,
            operatorCredentialId: (await issued("owner")).issuer_credential_id, assistantCredentialId: JSON.parse(await privateBytes(join(directory, "assistant-host", "issued.json"))).credential_id };
    } finally { await owner.close({ timeoutMs: 5000 }); }
}

/** The server's settings with the hosted assistant. The installer's own file stays as it was written. */
export async function writeLiveServer({ directory, endpointId, bound, references, provider = VAPI, loopback = false, model, prompt }) {
    if (!id(endpointId) || typeof model !== "string" || !/^[A-Za-z0-9._:-]{1,128}$/.test(model) || typeof prompt !== "string" || !prompt.trim() || prompt.length > 4096) fail("invalid-app-arguments");
    const base = await privateBytes(join(directory, "installation/server.toml")), path = join(directory, "installation/server.live.toml"), q = JSON.stringify;
    const text = `
[public_vapi]
secret_references = ${q(references)}

[[public_vapi.targets]]
native_peer = ${q(join(directory, "assistant-host/host.toml"))}
provider_endpoint = ${q(endpointId)}
secret_ref = ${q(KEY)}
api_base = ${q(origin(provider.api, loopback ? ["http:"] : ["https:"]))}
websocket_origin = ${q(origin(provider.socket, loopback ? ["ws:"] : ["wss:"]))}
loopback_fixture = ${loopback ? "true" : "false"}
model = ${q(model)}
application_prompt = ${q(prompt)}
context_timing = "after-creation"
reachability = "allow_unknown"

[public_vapi.targets.observations]
transcript = true
speech = true
actions = []

[provider_messages]
operator_credential_id = ${q(bound.operatorCredentialId)}

[[provider_messages.accounts]]
connector = "vapi"
secret_reference = ${q(KEY)}

[[provider_messages.endpoints]]
route_id = ${q(bound.route)}
connector = "vapi"
transport = "vapi-chat"
endpoint_id = ${q(bound.chatEndpointId)}
account_credential_id = ${q(bound.operatorCredentialId)}
secret_reference = ${q(KEY)}

[[provider_messages.routes]]
id = ${q(bound.route)}
connector = "vapi"
identity_id = ${q(bound.assistantIdentityId)}
credential_id = ${q(bound.assistantCredentialId)}
conversation_id = ${q(bound.conversationId)}
target = ${q(bound.assistantId)}
incoming_to = [${bound.audience.map(q).join(", ")}]
enabled = true
`;
    const temporary = path + "." + randomUUID() + ".tmp", file = await open(temporary, "wx", 0o600);
    try { await file.writeFile(Buffer.concat([base, Buffer.from(text)])); await file.sync(); } finally { await file.close(); }
    await rename(temporary, path); return path;
}

/** How the assistant is named to people: never "simulated" when a provider answers. */
export const hostedLabel = mode => mode === "vapi" ? "Assistant (live, Vapi)" : mode === "vapi-loopback" ? "Assistant (loopback provider)" : fail("invalid-app-configuration");

/**
 * The app's part for an assistant that Connect hosts: with the assistant's own
 * credential it answers a voice call from the owner, as the simulated assistant
 * does, and refuses any other. The sound, and what is said, are Connect's and the
 * provider's: this object opens no media line and writes no message.
 */
export class HostedAssistant {
    mode; #client; #ownerId; #identityId; #onError; #stop = new AbortController(); #running = null; #calls = new Map();
    constructor({ mode, createClient, ownerIdentityId, identityId, onError = () => {} }) {
        if (!["vapi", "vapi-loopback"].includes(mode) || !id(ownerIdentityId) || !id(identityId)) fail("invalid-app-configuration");
        this.mode = mode; this.#client = createClient(); this.#ownerId = ownerIdentityId; this.#identityId = identityId; this.#onError = onError;
    }
    start() { this.#running ??= this.#run(); return this; }
    waiting() { return []; }
    /** A call that the assistant places itself is not part of the hosted mode. */
    attend() {}
    #options(timeoutMs = 5000) { return { timeoutMs, signal: this.#stop.signal }; }
    async #run() {
        const incoming = this.#client.incomingInvitations({ timeoutMs: 30000, signal: this.#stop.signal });
        try {
            while (!this.#stop.signal.aborted) {
                let next;
                try { next = await incoming.next(); }
                catch (error) { if (this.#stop.signal.aborted) return; if (error?.kind === "deadline") continue; throw error; }
                if (next.done) return;
                const invitation = next.value, sessionId = invitation.session.id;
                if (this.#calls.has(sessionId) || this.#calls.size >= 4) continue;
                this.#calls.set(sessionId, this.#answer(invitation).catch(error => { if (!this.#stop.signal.aborted) this.#onError(error, { phase: "assistant-call" }); })
                    .finally(() => this.#calls.delete(sessionId)));
            }
        } catch (error) { if (!this.#stop.signal.aborted) this.#onError(error, { phase: "assistant-incoming" }); }
        finally { await incoming.close().catch(() => {}); }
    }
    async #answer(invitation) {
        const session = invitation.session, conversation = this.#client.conversations.byId(session.conversationId);
        const [room, current] = await steady(async () => [await conversation.refresh(this.#options()), await session.refresh(this.#options())], this.#stop.signal);
        const owner = room.participants.find(person => person.identityId === this.#ownerId && person.active);
        const own = room.participants.find(person => person.identityId === this.#identityId && person.active);
        const mutation = step => ({ ...this.#options(8000), operationId: "hosted_" + step + "_" + session.id });
        const decided = owner && own && invitation.from === owner.id && invitation.medium === "voice" ?
            await session.accept({ capabilities: invitation.capabilities, expectedTopologyRevision: current.topologyRevision }, mutation("accept")) :
            await session.reject({ reasonCode: 488, reason: "This assistant takes voice calls from the owner", expectedTopologyRevision: current.topologyRevision }, mutation("decline"));
        await decided.wait(this.#options(8000));
    }
    async close() {
        this.#stop.abort(); await this.#running?.catch(() => {}); await Promise.allSettled([...this.#calls.values()]);
        await this.#client.close({ timeoutMs: 5000 }).catch(() => {});
    }
    toJSON() { return { kind: "hosted-assistant", mode: this.mode }; }
}
