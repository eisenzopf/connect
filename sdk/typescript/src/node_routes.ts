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
import type { Json, JsonObject } from "./uctp_json.js";
import { identifier } from "./uctp_wire.js";
import { NodeSdkError, applicationKey, object, type SdkHelper } from "./sdk_helper.js";
import type { CanonicalRequestOptions } from "./canonical_validation.js";

/** Options of a changing call: the caller's id is the operation id. */
export interface RouteMutationOptions extends CanonicalRequestOptions {
    readonly operationId: string;
    readonly extensions?: undefined;
}
const record = (value: unknown): value is Record<string, unknown> =>
    !!value && typeof value === "object" && !Array.isArray(value);
function invalid(): never {
    throw new NodeSdkError("validation", "not-submitted");
}
const answer = (value: Json): JsonObject => {
    if (!record(value)) throw new Error();
    return value as JsonObject;
};
function change(options: RouteMutationOptions): JsonObject {
    if (
        !record(options) ||
        !identifier(options.operationId) ||
        options.extensions !== undefined
    )
        invalid();
    return { operation_id: options.operationId };
}
function body(input: unknown): JsonObject {
    if (!record(input)) invalid();
    return input as JsonObject;
}

/** `Client.tasks.issueAccess`, `Client.tasks.revokeAccess`. */
export function nodeTaskAccess(helper: SdkHelper) {
    const send = (route: string, input: unknown, options: RouteMutationOptions) =>
        helper.request(
            {
                type: "application_route",
                route,
                body: body(input),
                mutation: change(options),
            },
            options,
            answer,
            undefined,
            true,
        );
    return Object.freeze({
        /** `input`: the issue form of the task access request, `{definition}`. The answer holds a bearer. */
        issueAccess: (input: { readonly definition: JsonObject }, options: RouteMutationOptions) =>
            send("task-access.issue", input, options),
        /** `input`: `{grant_id}`. */
        revokeAccess: (input: { readonly grant_id: string }, options: RouteMutationOptions) =>
            send("task-access.revoke", input, options),
    });
}
/** `Client.discoverTransports`: one `GET /v2/discovery` with the client's own sign-in. */
export function nodeDiscoverTransports(helper: SdkHelper) {
    return (options: CanonicalRequestOptions) =>
        helper.request(
            { type: "application_route", route: "discovery" },
            options,
            answer,
        );
}

declare const reference: unique symbol;
/** A record the server delivers by address. Opaque; valid on the client that fetched it. */
export interface RecordingReference {
    readonly [reference]: "recording-reference";
}
export type RecordingDelivery =
    | { readonly delivery: "inline"; readonly record: JsonObject }
    | { readonly delivery: "url"; readonly reference: RecordingReference };
const handles = new WeakMap<object, { helper: SdkHelper; handle: string }>();

/** `Session.recordings.fetch`: one signed `recording.vcon-fetch`. */
export function nodeRecordingFetch(
    helper: SdkHelper,
    conversation_id: string,
    session_id: string,
) {
    return (
        selector: {
            readonly uuid?: string;
            readonly url?: string;
            readonly contentHash?: string;
        },
        options: CanonicalRequestOptions,
    ): Promise<RecordingDelivery> => {
        if (
            !record(selector) ||
            Object.keys(selector).some(
                (name) => !["uuid", "url", "contentHash"].includes(name),
            ) ||
            Object.values(selector).some(
                (value) => value !== undefined && typeof value !== "string",
            ) ||
            (selector.uuid === undefined && selector.url === undefined)
        )
            invalid();
        return helper.request(
            {
                type: "recording_fetch",
                conversation_id,
                session_id,
                selector: {
                    uuid: selector.uuid ?? null,
                    url: selector.url ?? null,
                    content_hash: selector.contentHash ?? null,
                },
            },
            options,
            (value): RecordingDelivery => {
                const v = answer(value);
                if (v.delivery === "inline" && record(v.record))
                    return Object.freeze({
                        delivery: "inline",
                        record: v.record as JsonObject,
                    });
                if (v.delivery !== "url" || typeof v.reference !== "string")
                    throw new Error();
                const token = Object.freeze({}) as RecordingReference;
                handles.set(token, { helper, handle: v.reference });
                return Object.freeze({ delivery: "url", reference: token });
            },
        );
    };
}
/** `Client.records.download`: one read of a record by the reference a fetch answered. */
export function nodeRecordDownload(helper: SdkHelper) {
    return (
        value: RecordingReference,
        options: CanonicalRequestOptions,
    ): Promise<{ readonly mediaType: string; readonly data: Uint8Array }> => {
        const held = handles.get(value as object);
        // A reference of another client means nothing to this helper.
        if (!held || held.helper !== helper) invalid();
        return helper.request(
            { type: "record_download", reference: held.handle },
            options,
            (reply) => {
                const v = answer(reply);
                if (
                    typeof v.media_type !== "string" ||
                    typeof v.data !== "string" ||
                    !/^(?:[A-Za-z0-9+/]{4})*(?:[A-Za-z0-9+/]{2}==|[A-Za-z0-9+/]{3}=)?$/.test(
                        v.data,
                    )
                )
                    throw new Error();
                return Object.freeze({
                    mediaType: v.media_type,
                    data: new Uint8Array(Buffer.from(v.data, "base64")),
                });
            },
        );
    };
}

/** The administration routes of `NodeAdministrativeClient`. */
export function nodeAdministrationRoutes(helper: SdkHelper) {
    const id = (value: unknown): string => {
        if (typeof value !== "string" || !value || value.length > 256)
            invalid();
        return value as string;
    };
    const changing = (
        route: string,
        path: string | undefined,
        input: unknown,
        options: RouteMutationOptions,
    ) =>
        helper.request(
            {
                type: "administration_http",
                route,
                ...(path === undefined ? {} : { id: id(path) }),
                ...(input === undefined ? {} : { body: body(input) }),
                mutation: change(options),
            },
            options,
            answer,
            undefined,
            true,
        );
    const reading = (
        route: string,
        input: unknown,
        options: CanonicalRequestOptions,
    ) =>
        helper.request(
            { type: "administration_http", route, body: body(input) },
            options,
            answer,
        );
    return Object.freeze({
        credentials: Object.freeze({
            /** `input`: `{identity_id, operations, recipients, expires_at}`. The answer holds a secret. */
            issue: (input: JsonObject, options: RouteMutationOptions) =>
                changing("credential.issue", undefined, input, options),
        }),
        enrollments: Object.freeze({
            /** `input`: the approve body without its operation id. */
            approve: (input: JsonObject, options: RouteMutationOptions) =>
                changing("enrollment.approve", undefined, input, options),
            revoke: (enrollmentId: string, options: RouteMutationOptions) =>
                changing("enrollment.revoke", enrollmentId, undefined, options),
        }),
        incomingContacts: Object.freeze({
            /** `input`: `{after, limit}`. */
            list: (input: JsonObject, options: CanonicalRequestOptions) =>
                reading("incoming-contact.list", input, options),
            /** `input`: `{contact_id}`. */
            get: (input: JsonObject, options: CanonicalRequestOptions) =>
                reading("incoming-contact.get", input, options),
            /** `input`: `{contact_id, candidate_id, expected_revision}`. */
            resolve: (input: JsonObject, options: RouteMutationOptions) =>
                changing("incoming-contact.resolve", undefined, input, options),
            /** `input`: `{contact_id, expected_revision, reason}`. */
            reject: (input: JsonObject, options: RouteMutationOptions) =>
                changing("incoming-contact.reject", undefined, input, options),
        }),
        delegations: Object.freeze({
            /** `input`: `{identity_id, operations, recipients, expires_at}`. The answer holds a secret. */
            issue: (input: JsonObject, options: RouteMutationOptions) =>
                changing("delegation.issue", undefined, input, options),
        }),
        records: Object.freeze({
            /** `input`: `{conversation_id, session_id, expected_revision, sources}`. */
            redact: (recordId: string, input: JsonObject, options: RouteMutationOptions) =>
                changing("record.redact", recordId, input, options),
            /** `input`: `{conversation_id, session_id, expected_revision}`. */
            delete: (recordId: string, input: JsonObject, options: RouteMutationOptions) =>
                changing("record.delete", recordId, input, options),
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
const claimed = (claim: JsonObject, answer: JsonObject): boolean => {
    const credential = answer.credential;
    return (
        (
            [
                "enrollment_id",
                "endpoint_id",
                "device_id",
                "key_id",
                "transport",
            ] as const
        ).every(
            (name) =>
                typeof claim[name] === "string" && answer[name] === claim[name],
        ) &&
        (answer.browser_origin ?? null) === (claim.browser_origin ?? null) &&
        record(credential) &&
        typeof claim.operation_id === "string" &&
        credential.operation_id === claim.operation_id &&
        typeof claim.identity_id === "string" &&
        credential.identity_id === claim.identity_id &&
        typeof credential.credential === "string" &&
        /^[0-9a-f]{64}$/.test(credential.credential)
    );
};
export class NodeEnrollment {
    toJSON(): { kind: string } {
        return { kind: "enrollment" };
    }
    readonly #endpoint: string;
    readonly #trust: string | null;
    readonly #executable: string;
    constructor(config: {
        readonly endpoint: string;
        /** Path of a PEM root certificate; without it the platform's trust decides. */
        readonly trustCertificate?: string;
        readonly executable?: string;
    }) {
        if (
            !record(config) ||
            typeof config.endpoint !== "string" ||
            // Which origins may be plain HTTP is the command's own rule.
            !/^https?:\/\//.test(config.endpoint) ||
            (config.trustCertificate !== undefined &&
                typeof config.trustCertificate !== "string") ||
            (config.executable !== undefined &&
                typeof config.executable !== "string")
        )
            throw new NodeSdkError("configuration", "not-submitted");
        this.#endpoint = config.endpoint;
        this.#trust = config.trustCertificate ?? null;
        this.#executable = config.executable ?? "connect";
    }
    claim(
        enrollmentId: string,
        input: JsonObject,
        options: CanonicalRequestOptions,
    ): Promise<JsonObject> {
        let line: string;
        try {
            if (
                !identifier(enrollmentId) ||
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
                ].some(
                    (name) =>
                        typeof input[name] !== "string" || !input[name],
                ) ||
                !(
                    input.browser_origin === undefined ||
                    input.browser_origin === null ||
                    typeof input.browser_origin === "string"
                ) ||
                !record(options) ||
                !Number.isSafeInteger(options.timeoutMs) ||
                options.timeoutMs < 1 ||
                options.timeoutMs > 60_000
            )
                throw new Error();
            line = canonicalJson(
                {
                    endpoint: this.#endpoint,
                    trust: this.#trust,
                    enrollment_id: enrollmentId,
                    body: input,
                    timeout_ms: options.timeoutMs,
                },
                65536,
            );
        } catch {
            invalid();
        }
        return new Promise((resolve, reject) => {
            // The request may have left once the process runs.
            const failed = (kind: "protocol" | "deadline" | "configuration") =>
                reject(new NodeSdkError(kind, "uncertain"));
            const child = spawn(this.#executable, ["sdk-enrollment-claim"], {
                stdio: ["pipe", "pipe", "ignore"],
            });
            const parts: Buffer[] = [];
            let size = 0;
            const timer = setTimeout(() => {
                child.kill("SIGKILL");
                failed("deadline");
            }, options.timeoutMs + 2000);
            child.on("error", () => {
                clearTimeout(timer);
                reject(new NodeSdkError("configuration", "not-submitted"));
            });
            child.stdout.on("data", (part: Buffer) => {
                size += part.length;
                if (size > 128 * 1024) child.kill("SIGKILL");
                else parts.push(part);
            });
            child.on("close", (status) => {
                clearTimeout(timer);
                try {
                    if (status !== 0) throw new Error();
                    const v = parseCanonicalJson(
                        Buffer.concat(parts),
                        128 * 1024,
                        40,
                    );
                    if (
                        !record(v) ||
                        v.profile !== "connect-sdk-enrollment-claim/1" ||
                        Object.keys(v).length !== 2
                    )
                        throw new Error();
                    if (record(v.result)) {
                        // The command does not compare: a credential made
                        // for another enrollment, device or key is not kept.
                        if (!claimed(input, v.result as JsonObject))
                            throw new Error();
                        return resolve(v.result as JsonObject);
                    }
                    const e = v.error;
                    if (
                        !object(e as Json, [
                            "kind",
                            "certainty",
                            "operation",
                            "problem",
                            "observation",
                        ])
                    )
                        throw new Error();
                    const error = e as JsonObject;
                    const key =
                        error.operation === null
                            ? undefined
                            : applicationKey(error.operation as Json);
                    const problem = error.problem;
                    // Only the known words, and only about this claim.
                    if (
                        !KINDS.includes(error.kind as string) ||
                        !CERTAINTIES.includes(error.certainty as string) ||
                        error.observation !== null ||
                        (error.operation !== null &&
                            (!key ||
                                key.command !== "enrollment.claim" ||
                                key.operationId !== input.operation_id)) ||
                        (problem !== null &&
                            (!object(problem as Json, [
                                "code",
                                "category",
                                "reason",
                            ]) ||
                                !Number.isSafeInteger(
                                    (problem as JsonObject).code,
                                ) ||
                                typeof (problem as JsonObject).category !==
                                    "string" ||
                                typeof (problem as JsonObject).reason !==
                                    "string"))
                    )
                        throw new Error();
                    reject(
                        new NodeSdkError(
                            error.kind as never,
                            error.certainty as never,
                            key,
                            (problem ?? undefined) as never,
                        ),
                    );
                } catch {
                    failed("protocol");
                }
            });
            child.stdin.on("error", () => {});
            child.stdin.end(line);
        });
    }
}
