import type { JsonObject } from "./uctp_json.js";
import { type SdkHelper } from "./sdk_helper.js";
import type { CanonicalRequestOptions } from "./canonical_validation.js";
/** Options of a changing call: the caller's id is the operation id. */
export interface RouteMutationOptions extends CanonicalRequestOptions {
    readonly operationId: string;
    readonly extensions?: undefined;
}
/** `Client.tasks.issueAccess`, `Client.tasks.revokeAccess`. */
export declare function nodeTaskAccess(helper: SdkHelper): Readonly<{
    /** `input`: the issue form of the task access request, `{definition}`. The answer holds a bearer. */
    issueAccess: (input: {
        readonly definition: JsonObject;
    }, options: RouteMutationOptions) => Promise<JsonObject>;
    /** `input`: `{grant_id}`. */
    revokeAccess: (input: {
        readonly grant_id: string;
    }, options: RouteMutationOptions) => Promise<JsonObject>;
}>;
/** `Client.discoverTransports`: one `GET /v2/discovery` with the client's own sign-in. */
export declare function nodeDiscoverTransports(helper: SdkHelper): (options: CanonicalRequestOptions) => Promise<JsonObject>;
declare const reference: unique symbol;
/** A record the server delivers by address. Opaque; valid on the client that fetched it. */
export interface RecordingReference {
    readonly [reference]: "recording-reference";
}
export type RecordingDelivery = {
    readonly delivery: "inline";
    readonly record: JsonObject;
} | {
    readonly delivery: "url";
    readonly reference: RecordingReference;
};
/** `Session.recordings.fetch`: one signed `recording.vcon-fetch`. */
export declare function nodeRecordingFetch(helper: SdkHelper, conversation_id: string, session_id: string): (selector: {
    readonly uuid?: string;
    readonly url?: string;
    readonly contentHash?: string;
}, options: CanonicalRequestOptions) => Promise<RecordingDelivery>;
/** `Client.records.download`: one read of a record by the reference a fetch answered. */
export declare function nodeRecordDownload(helper: SdkHelper): (value: RecordingReference, options: CanonicalRequestOptions) => Promise<{
    readonly mediaType: string;
    readonly data: Uint8Array;
}>;
/** The administration routes of `NodeAdministrativeClient`. */
export declare function nodeAdministrationRoutes(helper: SdkHelper): Readonly<{
    credentials: Readonly<{
        /** `input`: `{identity_id, operations, recipients, expires_at}`. The answer holds a secret. */
        issue: (input: JsonObject, options: RouteMutationOptions) => Promise<JsonObject>;
    }>;
    enrollments: Readonly<{
        /** `input`: the approve body without its operation id. */
        approve: (input: JsonObject, options: RouteMutationOptions) => Promise<JsonObject>;
        revoke: (enrollmentId: string, options: RouteMutationOptions) => Promise<JsonObject>;
    }>;
    incomingContacts: Readonly<{
        /** `input`: `{after, limit}`. */
        list: (input: JsonObject, options: CanonicalRequestOptions) => Promise<JsonObject>;
        /** `input`: `{contact_id}`. */
        get: (input: JsonObject, options: CanonicalRequestOptions) => Promise<JsonObject>;
        /** `input`: `{contact_id, candidate_id, expected_revision}`. */
        resolve: (input: JsonObject, options: RouteMutationOptions) => Promise<JsonObject>;
        /** `input`: `{contact_id, expected_revision, reason}`. */
        reject: (input: JsonObject, options: RouteMutationOptions) => Promise<JsonObject>;
    }>;
    delegations: Readonly<{
        /** `input`: `{identity_id, operations, recipients, expires_at}`. The answer holds a secret. */
        issue: (input: JsonObject, options: RouteMutationOptions) => Promise<JsonObject>;
    }>;
    records: Readonly<{
        /** `input`: `{conversation_id, session_id, expected_revision, sources}`. */
        redact: (recordId: string, input: JsonObject, options: RouteMutationOptions) => Promise<JsonObject>;
        /** `input`: `{conversation_id, session_id, expected_revision}`. */
        delete: (recordId: string, input: JsonObject, options: RouteMutationOptions) => Promise<JsonObject>;
    }>;
}>;
export declare class NodeEnrollment {
    #private;
    toJSON(): {
        kind: string;
    };
    constructor(config: {
        readonly endpoint: string;
        /** Path of a PEM root certificate; without it the platform's trust decides. */
        readonly trustCertificate?: string;
        readonly executable?: string;
    });
    claim(enrollmentId: string, input: JsonObject, options: CanonicalRequestOptions): Promise<JsonObject>;
}
export {};
