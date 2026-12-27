// A telephone and text messages for people who have no browser here. This is the
// operator's part of the setup: it uses the installed CLI and the public trusted
// SDK, and nothing of it reaches the app or its pages.
import { createHash, randomUUID } from "node:crypto";
import { lstat, open, readdir, rename } from "node:fs/promises";
import { join } from "node:path";
import { combineSdkConfig, participantOperations, privateBytes, privateDirectory, writeExact } from "./setup.mjs";

const fail = code => { throw Object.assign(Error(code), { code }); };
const id = value => typeof value === "string" && /^[A-Za-z0-9._~-]{1,128}$/.test(value);
const encode = value => Buffer.from(JSON.stringify(value, null, 2) + "\n");
const SMS = "PARLEY_SMS_KEY", CARRIER = "parley-simulated-carrier";
/** Each conversation has its members and those of them who receive texts there.
 * The booker is in both, so their reply could belong to either. */
const conversations = Object.freeze({
    trip: Object.freeze({ members: ["assistant", "organizer", "booker"], texts: ["organizer", "booker"] }),
    booking: Object.freeze({ members: ["booker"], texts: ["booker"] }),
});
const endpoints = Object.freeze({
    "organizer-phone": Object.freeze({ role: "organizer", transport: "telephone" }), "owner-phone": Object.freeze({ role: "owner", transport: "telephone" }),
    "organizer-texts": Object.freeze({ role: "organizer", transport: "sms" }), "booker-texts": Object.freeze({ role: "booker", transport: "sms" }),
    "operator-texts": Object.freeze({ role: "operator", transport: "sms" }),
});
const quoted = value => { if (typeof value !== "string" || !/^[A-Za-z0-9._~+:-]{1,128}$/.test(value)) fail("app-contacts-refused"); return '"' + value + '"'; };

async function savedPlan(directory) {
    const path = join(directory, "contacts.json");
    try { return JSON.parse(await privateBytes(path)); } catch (error) { if (error.code !== "ENOENT") throw error; }
    const original = prefix => prefix + "_" + randomUUID();
    await writeExact(path, encode({ profile: "parley-local-contacts/1", account: original("credential"), mover: original("credential"),
        endpoints: Object.fromEntries(Object.keys(endpoints).map(name => [name, { create: original("endpoint"), verify: original("verify"), device: original("device") }])),
        conversations: Object.fromEntries(Object.keys(conversations).map(name => [name, original("conversation")])) }));
    return JSON.parse(await privateBytes(path));
}
/** Everything that Connect keeps: the operator's phone account, verified numbers
 * and the conversations in which people without a browser take part. */
export async function configureContacts({ directory, plan, actors, numbers, execute, createAdministrativeClient, createParticipantClient, signal }) {
    const saved = await savedPlan(directory), installation = join(directory, "installation"), options = { timeoutMs: 8000, ...(signal ? { signal } : {}) };
    if (saved.profile !== "parley-local-contacts/1") fail("app-contacts-refused");
    const issued = Object.fromEntries(await Promise.all(Object.keys(actors).map(async role =>
        [role, JSON.parse(await privateBytes(join(directory, "actors", role, "issued.json")))])));
    const operator = { identityId: issued.owner.issuer_identity_id, credentialId: issued.owner.issuer_credential_id };
    const identity = role => role === "operator" ? operator.identityId : actors[role].identityId;
    const issue = async (name, operationId, holder, operations, recipients) => {
        const request = join(directory, "requests", name + ".json"), output = join(directory, name);
        await writeExact(request, encode({ operation_id: operationId, identity_id: identity(holder), operations, recipients: recipients.map(identity).sort(), expires_at: plan.expiresAt }));
        let exists = false; try { await lstat(output); exists = true; } catch (error) { if (error.code !== "ENOENT") throw error; }
        await execute(exists ? ["issue-resume", "--config", join(installation, "operator.application.toml"), "--installation", output] :
            ["issue", "--config", join(installation, "operator.application.toml"), "--native-template", join(installation, "operator.toml"),
                "--request", request, "--output", output, "--signing-algorithm", "EdDSA"]);
        await privateDirectory(output); return output;
    };
    // The operator's own right to place calls, apart from their administration.
    const account = await issue("telephone-account", saved.account, "operator", ["sip_dial", "stream.subscribe"], Object.keys(actors));
    const dialer = JSON.parse(await privateBytes(join(account, "issued.json"))).credential_id;
    // The owner's right to have a running call go on at their own phone. It
    // names the operator, whose account pays for the call to that phone.
    const mover = await issue("owner-phone-control", saved.mover, "owner", [...participantOperations, "connection.replace", "operation.cancel", "sip_dial"].sort(),
        ["operator", ...Object.keys(actors).filter(role => role !== "owner")]);
    await combineSdkConfig(mover, "client.toml", "application.toml", "sdk.toml");
    const result = { operator, dialer, identities: Object.fromEntries(Object.entries(actors).map(([role, actor]) => [role, actor.identityId])), credentials: Object.fromEntries(Object.entries(issued).map(([role, value]) => [role, value.credential_id])), endpoints: {}, conversations: {} };
    const admin = createAdministrativeClient(join(installation, "operator.sdk.toml"));
    try {
        const provision = async command => {
            const operation = await admin.provision(admin.validateProvisioning(command), { ...options, operationId: command.operation_id });
            const done = await operation.wait(options);
            if (done.snapshot.state !== "completed" || done.value?.kind !== "endpoint" || !id(done.value.endpoint_id)) fail("app-contacts-unobserved");
            return done.value;
        };
        for (const [name, { role, transport }] of Object.entries(endpoints)) {
            const original = saved.endpoints[name], sms = transport === "sms";
            const endpoint = await provision({ type: "endpoint", operation_id: original.create, identity_id: identity(role),
                device: { id: original.device, kind: sms ? "service" : "telephone", platform: "parley-simulated" }, transport, address: numbers[role],
                capabilities: [sms ? "messaging" : "audio"], secret_ref: sms ? SMS : CARRIER });
            // Nothing outside this computer was reached; the reference says so.
            const verified = await provision({ type: "verify_endpoint", operation_id: original.verify, endpoint_id: endpoint.endpoint_id, expected_revision: 0, evidence_ref: "parley-simulated-contact" });
            if (verified.verification_state !== "verified") fail("app-contacts-unobserved");
            result.endpoints[name] = endpoint.endpoint_id;
        }
    } finally { await admin.close({ timeoutMs: 5000 }); }
    // What the app needs to offer the move. The number itself stays with Connect.
    const assets = {};
    for (const name of (await readdir(mover)).sort()) assets["owner-phone-control/" + name] = createHash("sha256").update(await privateBytes(join(mover, name))).digest("hex");
    await writeExact(join(directory, "phone.json"), encode({ profile: "parley-local-phone/1", role: "owner", endpointId: result.endpoints["owner-phone"],
        config: "owner-phone-control/sdk.toml", assets }));
    const owner = createParticipantClient(join(directory, actors.owner.config));
    try {
        for (const [name, { members, texts }] of Object.entries(conversations)) {
            const operation = await owner.conversations.create({ participants: members.map(identity), policy: "persistent" }, { ...options, operationId: saved.conversations[name] });
            const conversationId = (await operation.wait(options)).value?.id; if (!id(conversationId)) fail("app-contacts-unobserved");
            const current = await owner.conversations.byId(conversationId).refresh(options);
            const participant = role => current.participants.find(person => person.identityId === identity(role) && person.active)?.id ?? fail("app-contacts-unobserved");
            result.conversations[name] = { id: conversationId, texts: Object.fromEntries(texts.map(role => [role, [participant("owner"), participant(role)]])) };
        }
    } finally { await owner.close({ timeoutMs: 5000 }); }
    return result;
}
/** Who agreed to receive texts, for the operator's consent records. */
export function consents(contacts) {
    return Object.values(contacts.conversations).flatMap(({ id: conversationId, texts }) => Object.keys(texts).map(name => ({ name, conversationId })));
}
/** The server's settings of this run. The original file stays as the installer
 * wrote it; the simulated phones have other local ports after each start. */
export async function writeContactServer({ directory, contacts, numbers, ports, authorities, verificationKey, confirmationDigit }) {
    const base = await privateBytes(join(directory, "installation/server.toml")), path = join(directory, "installation/server.local.toml");
    const { operator, dialer, credentials, endpoints: known } = contacts, q = quoted;
    const routes = Object.entries(contacts.conversations).flatMap(([name, { id: conversationId, texts }]) =>
        Object.entries(texts).map(([role, audience]) => ({ route: name + "-" + role, role, conversationId, audience })));
    const text = `
[telephone]
bind = "127.0.0.1:${ports.sip}"
media_port_start = ${ports.media}
media_port_end = ${ports.media + 63}

[[telephone.initial]]
endpoint_id = ${q(known["organizer-phone"])}
endpoint_credential_id = ${q(credentials.organizer)}
route_credential_id = ${q(dialer)}
route_reference = ${q(CARRIER)}
sip_authority = ${q(authorities.organizer)}
timeout_seconds = 30

[[telephone.routes]]
credential_id = ${q(dialer)}

[telephone.routes.policy]
route_reference = ${q(CARRIER)}
sip_authority = ${q(authorities.owner)}
confirmation_digits = ${q(confirmationDigit)}
timeout_seconds = 30

[provider_messages]
operator_credential_id = ${q(operator.credentialId)}

[provider_messages.telnyx_callbacks]
bind = "127.0.0.1:${ports.callbacks}"
verification_key = "${/^[A-Za-z0-9+/=]{44}$/.test(verificationKey) ? verificationKey : fail("app-contacts-refused")}"

[[provider_messages.accounts]]
connector = "telnyx"
secret_reference = ${q(SMS)}
` + routes.map(({ route, role, conversationId, audience }) => `
[[provider_messages.endpoints]]
route_id = ${q(route)}
connector = "telnyx"
transport = "sms"
endpoint_id = ${q(known[role + "-texts"])}
source_endpoint_id = ${q(known["operator-texts"])}
account_credential_id = ${q(operator.credentialId)}
secret_reference = ${q(SMS)}

[[provider_messages.routes]]
id = ${q(route)}
connector = "telnyx"
identity_id = ${q(contacts.identities[role])}
credential_id = ${q(credentials[role])}
conversation_id = ${q(conversationId)}
target = ${q(numbers[role])}
source = ${q(numbers.operator)}
incoming_to = [${audience.map(q).join(", ")}]
enabled = true
`).join("");
    const temporary = path + "." + randomUUID() + ".tmp", file = await open(temporary, "wx", 0o600);
    try { await file.writeFile(Buffer.concat([base, Buffer.from(text)])); await file.sync(); } finally { await file.close(); }
    await rename(temporary, path); return path;
}
