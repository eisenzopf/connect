// The Node functions for the HTTP routes outside /v1/operations: task
// access, transport discovery, the administration routes, recording fetch,
// record download and the enrollment claim.
//
// Each function forms one helper line and hands back what the Rust SDK
// function answered. Nothing is repeated, stored or completed here; the one
// thing kept is a record reference, which has no JSON form and lives in the
// helper process under a handle.
import { spawn } from "node:child_process";
import { canonicalJson, parseCanonicalJson } from "./uctp_json.js";
import { identifier } from "./uctp_wire.js";
import { NodeSdkError, applicationKey, object } from "./sdk_helper.js";
const record = (value) => !!value && typeof value === "object" && !Array.isArray(value);
function invalid() {
    throw new NodeSdkError("validation", "not-submitted");
}
const answer = (value) => {
    if (!record(value))
        throw new Error();
    return value;
};
function change(options) {
    if (!record(options) ||
        !identifier(options.operationId) ||
        options.extensions !== undefined)
        invalid();
    return { operation_id: options.operationId };
}
function body(input) {
    if (!record(input))
        invalid();
    return input;
}
/** `Client.tasks.issueAccess`, `Client.tasks.revokeAccess`. */
export function nodeTaskAccess(helper) {
    const send = (route, input, options) => helper.request({
        type: "application_route",
        route,
        body: body(input),
        mutation: change(options),
    }, options, answer, undefined, true);
    return Object.freeze({
        /** `input`: the issue form of the task access request, `{definition}`. The answer holds a bearer. */
        issueAccess: (input, options) => send("task-access.issue", input, options),
        /** `input`: `{grant_id}`. */
        revokeAccess: (input, options) => send("task-access.revoke", input, options),
    });
}
/** `Client.discoverTransports`: one `GET /v2/discovery` with the client's own sign-in. */
export function nodeDiscoverTransports(helper) {
    return (options) => helper.request({ type: "application_route", route: "discovery" }, options, answer);
}
const handles = new WeakMap();
/** `Session.recordings.fetch`: one signed `recording.vcon-fetch`. */
export function nodeRecordingFetch(helper, conversation_id, session_id) {
    return (selector, options) => {
        if (!record(selector) ||
            Object.keys(selector).some((name) => !["uuid", "url", "contentHash"].includes(name)) ||
            Object.values(selector).some((value) => value !== undefined && typeof value !== "string") ||
            (selector.uuid === undefined && selector.url === undefined))
            invalid();
        return helper.request({
            type: "recording_fetch",
            conversation_id,
            session_id,
            selector: {
                uuid: selector.uuid ?? null,
                url: selector.url ?? null,
                content_hash: selector.contentHash ?? null,
            },
        }, options, (value) => {
            const v = answer(value);
            if (v.delivery === "inline" && record(v.record))
                return Object.freeze({
                    delivery: "inline",
                    record: v.record,
                });
            if (v.delivery !== "url" || typeof v.reference !== "string")
                throw new Error();
            const token = Object.freeze({});
            handles.set(token, { helper, handle: v.reference });
            return Object.freeze({ delivery: "url", reference: token });
        });
    };
}
/** `Client.records.download`: one read of a record by the reference a fetch answered. */
export function nodeRecordDownload(helper) {
    return (value, options) => {
        const held = handles.get(value);
        // A reference of another client means nothing to this helper.
        if (!held || held.helper !== helper)
            invalid();
        return helper.request({ type: "record_download", reference: held.handle }, options, (reply) => {
            const v = answer(reply);
            if (typeof v.media_type !== "string" ||
                typeof v.data !== "string" ||
                !/^(?:[A-Za-z0-9+/]{4})*(?:[A-Za-z0-9+/]{2}==|[A-Za-z0-9+/]{3}=)?$/.test(v.data))
                throw new Error();
            return Object.freeze({
                mediaType: v.media_type,
                data: new Uint8Array(Buffer.from(v.data, "base64")),
            });
        });
    };
}
/** The administration routes of `NodeAdministrativeClient`. */
export function nodeAdministrationRoutes(helper) {
    const id = (value) => {
        if (typeof value !== "string" || !value || value.length > 256)
            invalid();
        return value;
    };
    const changing = (route, path, input, options) => helper.request({
        type: "administration_http",
        route,
        ...(path === undefined ? {} : { id: id(path) }),
        ...(input === undefined ? {} : { body: body(input) }),
        mutation: change(options),
    }, options, answer, undefined, true);
    const reading = (route, input, options) => helper.request({ type: "administration_http", route, body: body(input) }, options, answer);
    return Object.freeze({
        credentials: Object.freeze({
            /** `input`: `{identity_id, operations, recipients, expires_at}`. The answer holds a secret. */
            issue: (input, options) => changing("credential.issue", undefined, input, options),
        }),
        enrollments: Object.freeze({
            /** `input`: the approve body without its operation id. */
            approve: (input, options) => changing("enrollment.approve", undefined, input, options),
            revoke: (enrollmentId, options) => changing("enrollment.revoke", enrollmentId, undefined, options),
        }),
        incomingContacts: Object.freeze({
            /** `input`: `{after, limit}`. */
            list: (input, options) => reading("incoming-contact.list", input, options),
            /** `input`: `{contact_id}`. */
            get: (input, options) => reading("incoming-contact.get", input, options),
            /** `input`: `{contact_id, candidate_id, expected_revision}`. */
            resolve: (input, options) => changing("incoming-contact.resolve", undefined, input, options),
            /** `input`: `{contact_id, expected_revision, reason}`. */
            reject: (input, options) => changing("incoming-contact.reject", undefined, input, options),
        }),
        delegations: Object.freeze({
            /** `input`: `{identity_id, operations, recipients, expires_at}`. The answer holds a secret. */
            issue: (input, options) => changing("delegation.issue", undefined, input, options),
        }),
        records: Object.freeze({
            /** `input`: `{conversation_id, session_id, expected_revision, sources}`. */
            redact: (recordId, input, options) => changing("record.redact", recordId, input, options),
            /** `input`: `{conversation_id, session_id, expected_revision}`. */
            delete: (recordId, input, options) => changing("record.delete", recordId, input, options),
        }),
    });
}
/** Claims an approved enrollment before any client exists: one
 * `POST /v2/enrollments/{id}/claim` through the `connect` executable, no
 * sign-in and no second try. The answer holds a credential; it is returned
 * to the caller and written nowhere. */
const KINDS = [
    "validation",
    "configuration",
    "trust",
    "authentication",
    "protocol",
    "deadline",
    "cancelled",
    "transport-uncertain",
    "backpressure",
    "unsupported",
    "conflict",
    "application",
    "receipt-unavailable",
    "resync-required",
];
const CERTAINTIES = ["not-submitted", "refused", "uncertain", "read-only"];
/** The answer names the enrollment, device and key of the claim it answers. */
const claimed = (claim, answer) => {
    const credential = answer.credential;
    return ([
        "enrollment_id",
        "endpoint_id",
        "device_id",
        "key_id",
        "transport",
    ].every((name) => typeof claim[name] === "string" && answer[name] === claim[name]) &&
        (answer.browser_origin ?? null) === (claim.browser_origin ?? null) &&
        record(credential) &&
        typeof claim.operation_id === "string" &&
        credential.operation_id === claim.operation_id &&
        typeof claim.identity_id === "string" &&
        credential.identity_id === claim.identity_id &&
        typeof credential.credential === "string" &&
        /^[0-9a-f]{64}$/.test(credential.credential));
};
export class NodeEnrollment {
    toJSON() {
        return { kind: "enrollment" };
    }
    #endpoint;
    #trust;
    #executable;
    constructor(config) {
        if (!record(config) ||
            typeof config.endpoint !== "string" ||
            // Which origins may be plain HTTP is the command's own rule.
            !/^https?:\/\//.test(config.endpoint) ||
            (config.trustCertificate !== undefined &&
                typeof config.trustCertificate !== "string") ||
            (config.executable !== undefined &&
                typeof config.executable !== "string"))
            throw new NodeSdkError("configuration", "not-submitted");
        this.#endpoint = config.endpoint;
        this.#trust = config.trustCertificate ?? null;
        this.#executable = config.executable ?? "connect";
    }
    claim(enrollmentId, input, options) {
        let line;
        try {
            if (!identifier(enrollmentId) ||
                !record(input) ||
                input.enrollment_id !== enrollmentId ||
                // What the answer is compared with must be there to compare.
                [
                    "operation_id",
                    "identity_id",
                    "device_id",
                    "endpoint_id",
                    "key_id",
                    "transport",
                ].some((name) => typeof input[name] !== "string" || !input[name]) ||
                !(input.browser_origin === undefined ||
                    input.browser_origin === null ||
                    typeof input.browser_origin === "string") ||
                !record(options) ||
                !Number.isSafeInteger(options.timeoutMs) ||
                options.timeoutMs < 1 ||
                options.timeoutMs > 60_000)
                throw new Error();
            line = canonicalJson({
                endpoint: this.#endpoint,
                trust: this.#trust,
                enrollment_id: enrollmentId,
                body: input,
                timeout_ms: options.timeoutMs,
            }, 65536);
        }
        catch {
            invalid();
        }
        return new Promise((resolve, reject) => {
            // The request may have left once the process runs.
            const failed = (kind) => reject(new NodeSdkError(kind, "uncertain"));
            const child = spawn(this.#executable, ["sdk-enrollment-claim"], {
                stdio: ["pipe", "pipe", "ignore"],
            });
            const parts = [];
            let size = 0;
            const timer = setTimeout(() => {
                child.kill("SIGKILL");
                failed("deadline");
            }, options.timeoutMs + 2000);
            child.on("error", () => {
                clearTimeout(timer);
                reject(new NodeSdkError("configuration", "not-submitted"));
            });
            child.stdout.on("data", (part) => {
                size += part.length;
                if (size > 128 * 1024)
                    child.kill("SIGKILL");
                else
                    parts.push(part);
            });
            child.on("close", (status) => {
                clearTimeout(timer);
                try {
                    if (status !== 0)
                        throw new Error();
                    const v = parseCanonicalJson(Buffer.concat(parts), 128 * 1024, 40);
                    if (!record(v) ||
                        v.profile !== "connect-sdk-enrollment-claim/1" ||
                        Object.keys(v).length !== 2)
                        throw new Error();
                    if (record(v.result)) {
                        // The command does not compare: a credential made
                        // for another enrollment, device or key is not kept.
                        if (!claimed(input, v.result))
                            throw new Error();
                        return resolve(v.result);
                    }
                    const e = v.error;
                    if (!object(e, [
                        "kind",
                        "certainty",
                        "operation",
                        "problem",
                        "observation",
                    ]))
                        throw new Error();
                    const error = e;
                    const key = error.operation === null
                        ? undefined
                        : applicationKey(error.operation);
                    const problem = error.problem;
                    // Only the known words, and only about this claim.
                    if (!KINDS.includes(error.kind) ||
                        !CERTAINTIES.includes(error.certainty) ||
                        error.observation !== null ||
                        (error.operation !== null &&
                            (!key ||
                                key.command !== "enrollment.claim" ||
                                key.operationId !== input.operation_id)) ||
                        (problem !== null &&
                            (!object(problem, [
                                "code",
                                "category",
                                "reason",
                            ]) ||
                                !Number.isSafeInteger(problem.code) ||
                                typeof problem.category !==
                                    "string" ||
                                typeof problem.reason !==
                                    "string")))
                        throw new Error();
                    reject(new NodeSdkError(error.kind, error.certainty, key, (problem ?? undefined)));
                }
                catch {
                    failed("protocol");
                }
            });
            child.stdin.on("error", () => { });
            child.stdin.end(line);
        });
    }
}
