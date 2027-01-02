import { spawn, type ChildProcessWithoutNullStreams } from "node:child_process";
import { randomUUID } from "node:crypto";
import { HelperTimingLog, type HelperTiming } from "./sdk_helper_timing.js";
import {
    CanonicalError,
    type CanonicalErrorKind,
    type OperationKey,
} from "./canonical_error.js";
import {
    canonicalJson,
    parseCanonicalJson,
    jsonObject,
    type Json,
    type JsonObject,
} from "./uctp_json.js";
import {
    duration,
    type CanonicalRequestOptions,
} from "./canonical_validation.js";

const profile = "connect-sdk-helper/4";
// Profile 4 tags identify single bounded waits. A deadline frame may arrive
// after the application has stopped waiting. Keep the child owned until then.
// A cancel names one parked wait by its reader ID. It never closes the reader
// or touches the control FIFO; an unacknowledged result stays retained.
const readerActions = new Set([
    "events_poll", "events_close", "events_cancel",
    "incoming_poll", "incoming_close", "incoming_cancel",
]);
const replyGraceMs = 5000;
export function object(
    value: unknown,
    fields: readonly string[],
): value is JsonObject {
    return (
        jsonObject(value as JsonObject) &&
        Object.keys(value as object).every((k) => fields.includes(k))
    );
}
export class NodeSdkError extends CanonicalError {
    constructor(
        kind: CanonicalErrorKind,
        certainty: CanonicalError["certainty"],
        operation?: OperationKey,
        problem?: CanonicalError["problem"],
        readonly observation?: Json,
    ) {
        super(kind, certainty, operation, problem);
        this.name = "NodeSdkError";
    }
}
interface Job {
    id: string;
    action: JsonObject;
    expires: number;
    key?: OperationKey;
    mutation: boolean;
    sent: boolean;
    wait: boolean;
    operationWait: boolean;
    abandoned?: boolean;
    timing?: HelperTiming;
    options: CanonicalRequestOptions;
    abort: () => void;
    timer: ReturnType<typeof setTimeout>;
    decode: (value: Json) => unknown;
    observeError?: (value: JsonObject) => Json;
    resolve: (value: any) => void;
    reject: (error: NodeSdkError) => void;
}
/** A line that carries one file piece of at most 1 MiB as base64. */
function chunkLine(action: JsonObject): boolean {
    const operation = action.operation;
    return action.type === "application_bytes" ||
        (action.type === "application" &&
            typeof operation === "object" &&
            operation !== null &&
            !Array.isArray(operation) &&
            ["artifact_append", "artifact_link_append"].includes(
                (operation as JsonObject).op as string,
            ));
}

/** Internal framing only. The Rust SDK owns trust, journals and typed behavior. */
export class SdkHelper {
    private readonly child: ChildProcessWithoutNullStreams;
    private readonly wireProfile: string;
    private readonly administrative: boolean;
    private readonly exited: Promise<void>;
    private joined = false;
    private interruptedDetach?: NodeSdkError;
    private terminating = false;
    private terminationTimer?: ReturnType<typeof setTimeout>;
    private closed = false;
    private readonly queue: Job[] = [];
    private active?: Job;
    private readonly readers = new Map<string, Job>();
    private chunks: Buffer[] = [];
    private bytes = 0;
    private readonly timing: HelperTimingLog;
    constructor(
        config: {
            readonly config: string;
            readonly executable?: string;
        },
        backend: "participant" | "administrative" = "participant",
    ) {
        if (backend !== "participant" && backend !== "administrative")
            throw new NodeSdkError("configuration", "not-submitted");
        this.administrative = backend === "administrative";
        this.wireProfile = this.administrative
            ? "connect-sdk-administration/2"
            : profile;
        const executable = config?.executable ?? "connect";
        if (
            !config ||
            [config.config, executable].some(
                (v) =>
                    typeof v !== "string" ||
                    !v ||
                    v.length > 4096 ||
                    v.includes("\0"),
            )
        )
            throw new NodeSdkError("configuration", "not-submitted");
        this.timing = new HelperTimingLog(config.config);
        this.child = spawn(
            executable,
            [
                this.administrative ? "sdk-admin-stdio" : "sdk-stdio",
                "--config",
                config.config,
            ],
            { stdio: ["pipe", "pipe", "pipe"] },
        );
        this.child.stderr.resume();
        this.exited = new Promise((resolve) =>
            this.child.once("close", () => {
                this.joined = true;
                clearTimeout(this.terminationTimer);
                this.fence("transport-uncertain");
                resolve();
            }),
        );
        const failed = () => {
            if (this.child.pid === undefined && this.active)
                this.active.sent = false;
            this.fence(
                this.child.pid === undefined
                    ? "configuration"
                    : "transport-uncertain",
            );
        };
        this.child.once("error", failed);
        this.child.stdin.on("error", failed);
        this.child.stdout.on("data", (chunk: Buffer) => this.receive(chunk));
        this.child.stdout.once("end", () => this.fence("transport-uncertain"));
    }
    get isClosed(): boolean {
        return this.closed;
    }
    request<T>(
        action: JsonObject,
        options: CanonicalRequestOptions,
        decode: (value: Json) => T,
        key?: OperationKey,
        mutation = false,
        observeError?: (value: JsonObject) => Json,
    ): Promise<T> {
        const started = performance.now();
        let captured: JsonObject;
        try {
            duration(options);
            const raw = action.type === "raw_request";
            // One file chunk of at most 1 MiB travels as base64 on this line.
            // The same holds for the two operations that append to a file.
            const chunk = chunkLine(action);
            const bytes = Buffer.from(
                canonicalJson(
                    action,
                    raw || chunk ? 2 * 1024 * 1024 : 1024 * 1024,
                    raw || this.administrative ? 40 : 32,
                    raw ? 1100000 : 100000,
                ),
            );
            if (
                bytes.length >
                (action.type === "raw_request"
                    ? 1024 * 1024 + 1024
                    : chunk
                      ? 1536 * 1024
                      : this.administrative
                      ? 65536 + 1024
                      : 63 * 1024)
            )
                throw new Error();
            captured = parseCanonicalJson(
                bytes,
                raw || chunk ? 2 * 1024 * 1024 : 1024 * 1024,
                raw || this.administrative ? 40 : 32,
                raw ? 1100000 : 100000,
            ) as JsonObject;
        } catch {
            throw new NodeSdkError(
                "validation",
                mutation ? "not-submitted" : "read-only",
                key,
            );
        }
        const error = (kind: CanonicalErrorKind) =>
            new NodeSdkError(
                kind,
                mutation ? "not-submitted" : "read-only",
                key,
            );
        if (options.signal?.aborted) throw error("cancelled");
        const expires = started + options.timeoutMs;
        if (performance.now() >= expires) throw error("deadline");
        if (this.closed) throw error("configuration");
        const participantRead = !this.administrative && !mutation;
        const operationWait = participantRead && captured.type === "operation" &&
            jsonObject(captured.action) &&
            (captured.action.type === "wait" || captured.action.type === "wait_until_ready");
        // Operation observations share the native RequestOptions budget.
        // Only event and invitation waits have a separate reader deadline.
        if (operationWait && options.timeoutMs > 60_000)
            throw error("validation");
        const reader = operationWait || (participantRead &&
            typeof captured.type === "string" && readerActions.has(captured.type));
        const wait = operationWait || (reader && (captured.type === "events_poll" || captured.type === "incoming_poll"));
        if (this.queue.length + this.readers.size + Number(!!this.active) >= 16 ||
            (wait && this.readers.size >= 15))
            throw error("application");
        return new Promise((resolve, reject) => {
            let job: Job;
            const abort = () => this.cancel(job, "cancelled");
            job = {
                id: "sdk_" + randomUUID().replaceAll("-", ""),
                action: captured,
                options: { ...options },
                expires,
                key,
                mutation,
                sent: false,
                wait,
                operationWait,
                timing: this.timing.capture(started),
                decode,
                observeError,
                resolve,
                reject,
                abort,
                timer: setTimeout(
                    () => this.cancel(job, "deadline"),
                    Math.max(1, expires - performance.now()) + (wait && !operationWait ? replyGraceMs : 0),
                ),
            };
            options.signal?.addEventListener("abort", abort, { once: true });
            if (!reader) this.queue.push(job);
            this.timing.record(
                "queued",
                job,
                this.child.pid,
                this.queue.length,
            );
            if (reader) this.send(job, true);
            else this.next();
        });
    }
    private error(job: Job, kind: CanonicalErrorKind): NodeSdkError {
        return new NodeSdkError(
            kind,
            job.mutation
                ? job.sent
                    ? "uncertain"
                    : "not-submitted"
                : "read-only",
            job.key,
        );
    }
    private release(job: Job): void {
        clearTimeout(job.timer);
        job.options.signal?.removeEventListener("abort", job.abort);
    }
    private cancel(job: Job, kind: "deadline" | "cancelled"): void {
        if (this.active === job || this.readers.get(job.id) === job) {
            if (job.operationWait) {
                if (job.abandoned) return;
                this.release(job);
                job.abandoned = true;
                job.reject(this.error(job, kind));
                job.timer = setTimeout(() => this.fence("deadline"),
                    Math.max(1, job.expires + replyGraceMs - performance.now()));
                return;
            }
            this.timing.record(
                "cancelled",
                job,
                this.child.pid,
                this.queue.length,
                kind,
            );
            this.fence(kind);
            return;
        }
        const i = this.queue.indexOf(job);
        if (i < 0) return;
        this.queue.splice(i, 1);
        this.timing.record(
            "cancelled",
            job,
            this.child.pid,
            this.queue.length,
            kind,
        );
        this.release(job);
        job.reject(this.error(job, kind));
    }
    private next(): void {
        if (this.closed || this.active) return;
        const job = this.queue.shift();
        if (job) this.send(job, false);
    }
    private send(job: Job, reader: boolean): void {
        const remaining = Math.floor(job.expires - performance.now());
        if (remaining < 1 || job.options.signal?.aborted) {
            this.timing.record(
                job.options.signal?.aborted
                    ? "aborted-queued"
                    : "expired-queued",
                job,
                this.child.pid,
                this.queue.length,
                job.options.signal?.aborted ? "cancelled" : "deadline",
            );
            this.release(job);
            job.reject(
                this.error(
                    job,
                    job.options.signal?.aborted ? "cancelled" : "deadline",
                ),
            );
            this.next();
            return;
        }
        if (reader) this.readers.set(job.id, job);
        else this.active = job;
        try {
            const line =
                canonicalJson(
                    {
                        profile: this.wireProfile,
                        id: job.id,
                        request: { timeout_ms: remaining, action: job.action },
                    },
                    job.action.type === "raw_request" ||
                        chunkLine(job.action)
                        ? 2 * 1024 * 1024
                        : 1024 * 1024,
                    job.action.type === "raw_request" || this.administrative
                        ? 40
                        : 32,
                    job.action.type === "raw_request" ? 1100000 : 100000,
                ) + "\n";
            if (
                Buffer.byteLength(line) >
                (job.action.type === "raw_request" || chunkLine(job.action)
                    ? 2 * 1024 * 1024
                    : this.administrative
                      ? 128 * 1024
                      : 65536)
            )
                throw new Error();
            job.sent = true;
            this.timing.record(
                "dispatched",
                job,
                this.child.pid,
                this.queue.length,
            );
            this.child.stdin.write(line, (error) => {
                if (error) this.fence("transport-uncertain");
            });
        } catch {
            this.fence("protocol");
        }
    }
    fence(kind: CanonicalErrorKind): void {
        this.closed = true;
        const jobs = [...(this.active ? [this.active] : []), ...this.queue, ...this.readers.values()];
        this.readers.clear();
        this.active = undefined;
        this.queue.length = 0;
        this.chunks = [];
        this.bytes = 0;
        for (const job of jobs) {
            this.timing.record(
                "fenced",
                job,
                this.child.pid,
                this.queue.length,
                kind,
            );
            this.release(job);
            const failure = this.error(job, kind);
            // Only local loss of the detach reply can be settled by joining
            // this helper. An explicit helper refusal has its own error.
            if (
                kind === "transport-uncertain" &&
                job.action.type === "media_detach" &&
                job.sent &&
                !job.options.signal?.aborted &&
                performance.now() < job.expires
            )
                this.interruptedDetach = failure;
            job.reject(failure);
        }
        this.terminate(false);
    }
    joinedAfterDetachLoss(failure: unknown): boolean {
        return this.joined && !!this.interruptedDetach && failure === this.interruptedDetach;
    }
    private terminate(force: boolean): void {
        if (
            !this.joined &&
            this.child.exitCode === null &&
            this.child.signalCode === null
        ) {
            if (force) {
                clearTimeout(this.terminationTimer);
                this.child.kill("SIGKILL");
            } else if (!this.terminating) {
                this.terminating = true;
                // EOF also releases Tokio's blocking stdin reader during an
                // idle shutdown; no further logical request may be admitted.
                this.child.stdin.end();
                this.child.kill("SIGTERM");
                this.terminationTimer = setTimeout(
                    () => this.terminate(true),
                    5000,
                );
                this.terminationTimer.unref();
            }
        }
    }
    private receive(chunk: Buffer): void {
        // Reader wakeups may be coalesced with a control reply, or split
        // across chunks. The byte ceiling applies independently to each line.
        let start = 0;
        while (!this.closed && start < chunk.length) {
            const newline = chunk.indexOf(10, start);
            if (newline >= 0 && newline + 1 < chunk.length &&
                this.readers.size + Number(!!this.active) < 2) {
                this.fence("protocol");
                return;
            }
            const part = chunk.subarray(start, newline < 0 ? chunk.length : newline);
            // One record of up to 16 MiB travels as base64 in the answer of
            // `record_download`, and in no other answer.
            if ((!this.active && !this.readers.size) || this.bytes + part.length > this.replyBound()) {
                this.fence("protocol");
                return;
            }
            this.chunks.push(part);
            this.bytes += part.length;
            if (newline < 0) return;
            const bytes = Buffer.concat(this.chunks, this.bytes);
            this.chunks = [];
            this.bytes = 0;
            this.reply(bytes);
            start = newline + 1;
        }
    }
    private replyBound(): number {
        return this.active?.action.type === "record_download"
            ? 24 * 1024 * 1024
            : 2 * 1024 * 1024;
    }
    private reply(bytes: Buffer): void {
        try {
            const large = this.active?.action.type === "raw_request" ||
                Array.from(this.readers.values()).some(job => job.action.type === "events_poll");
            // Only a record's bytes make a line above 2 MiB. Such a line is
            // read as plain JSON; its shape is checked below and by the caller.
            const v = bytes.length > 2 * 1024 * 1024
                ? JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(bytes)) as unknown
                : parseCanonicalJson(
                    bytes, 2 * 1024 * 1024,
                    large || this.administrative ? 40 : 32,
                    large ? 1100000 : 100000,
                );
            if (
                !object(v, ["profile", "id", "phase", "result"]) ||
                v.profile !== this.wireProfile ||
                typeof v.id !== "string" ||
                typeof v.phase !== "string" ||
                !["startup", "request"].includes(v.phase) ||
                !object(v.result, ["Ok", "Err"]) ||
                Object.keys(v.result).length !== 1
            )
                throw new Error();
            const job = this.readers.get(v.id) ?? this.active;
            if (!job?.sent || job.id !== v.id) throw new Error();
            if (job.action.type !== "record_download" && bytes.length > 2 * 1024 * 1024)
                throw new Error();
            if (large && job.action.type !== "raw_request" && job.action.type !== "events_poll") {
                // A concurrent event lease cannot enlarge another action's limits.
                parseCanonicalJson(bytes, 2 * 1024 * 1024, 32, 100000);
            }
            if (!job.wait && performance.now() >= job.expires) {
                this.fence("deadline");
                return;
            }
            let error: NodeSdkError | undefined, result: unknown;
            if ("Err" in v.result) {
                const e = v.result.Err;
                if (
                    !object(e, [
                        "kind",
                        "certainty",
                        "operation",
                        "problem",
                        "observation",
                    ]) ||
                    typeof e.kind !== "string" ||
                    ![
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
                        "cleanup-incomplete",
                    ].includes(e.kind) ||
                    typeof e.certainty !== "string" ||
                    ![
                        "not-submitted",
                        "refused",
                        "uncertain",
                        "recorded",
                        "read-only",
                    ].includes(e.certainty)
                )
                    throw new Error();
                // The trusted SDK's operation must agree with our captured intent.
                // Null is allowed for failures before Rust constructed its key.
                // A named application call has no key here: Rust builds it
                // from the caller's own request id inside the operation.
                const named = [
                    "application",
                    "application_bytes",
                    "application_route",
                    "administration_http",
                    "recording_fetch",
                    "record_download",
                ].includes(job.action.type as string);
                if (
                    e.operation !== null &&
                    (named
                        ? !ownKey(job.action, applicationKey(e.operation))
                        : canonicalJson(e.operation) !==
                          canonicalJson(wireKey(job.key)))
                )
                    throw new Error();
                const p = e.problem;
                if (
                    p !== null &&
                    (!object(p, ["code", "category", "reason"]) ||
                        !Number.isSafeInteger(p.code) ||
                        Number(p.code) < 0 ||
                        typeof p.category !== "string" ||
                        typeof p.reason !== "string")
                )
                    throw new Error();
                if (
                    v.phase === "startup" &&
                    (e.operation !== null ||
                        p !== null ||
                        e.observation !== null ||
                        !["not-submitted", "read-only"].includes(e.certainty))
                )
                    throw new Error();
                error = new NodeSdkError(
                    e.kind as CanonicalErrorKind,
                    v.phase === "startup"
                        ? job.mutation
                            ? "not-submitted"
                            : "read-only"
                        : (e.certainty as NodeSdkError["certainty"]),
                    named ? applicationKey(e.operation) : job.key,
                    p === null
                        ? undefined
                        : (p as unknown as NodeSdkError["problem"]),
                    errorObservation(job, e),
                );
            } else {
                if (v.phase !== "request") throw new Error();
                if (!job.abandoned && (!job.operationWait || performance.now() < job.expires))
                    result = job.decode(v.result.Ok);
            }
            if (!job.wait && performance.now() >= job.expires) {
                this.fence("deadline");
                return;
            }
            this.timing.record(
                "reply",
                job,
                this.child.pid,
                this.queue.length,
                error?.kind,
            );
            if (this.active === job) this.active = undefined;
            else this.readers.delete(job.id);
            this.release(job);
            if (job.abandoned) return;
            if (job.operationWait && performance.now() >= job.expires) {
                job.reject(this.error(job, "deadline"));
                return;
            }
            if (error) {
                job.reject(error);
                if (
                    [
                        "protocol",
                        "transport-uncertain",
                        "cleanup-incomplete",
                    ].includes(error.kind) &&
                    !(
                        error.kind === "protocol" &&
                        job.action.type === "events_poll" &&
                        v.phase === "request"
                    )
                ) {
                    this.fence(error.kind);
                    return;
                }
            } else job.resolve(result);
            this.next();
        } catch {
            this.fence("protocol");
        }
    }
    async close(options: CanonicalRequestOptions): Promise<void> {
        duration(options);
        if (!this.closed) {
            this.closed = true;
            if (this.active || this.queue.length || this.readers.size) this.fence("cancelled");
            else this.child.stdin.end();
        }
        if (this.joined) return;
        await new Promise<void>((resolve, reject) => {
            const cleanup = () => {
                clearTimeout(timer);
                options.signal?.removeEventListener("abort", abort);
            };
            const abort = () => {
                this.fence("cancelled");
                this.terminate(true);
                cleanup();
                reject(new NodeSdkError("cleanup-incomplete", "read-only"));
            };
            const timer = setTimeout(abort, options.timeoutMs);
            this.exited.then(() => {
                cleanup();
                resolve();
            });
            options.signal?.addEventListener("abort", abort, { once: true });
            if (options.signal?.aborted) abort();
        });
    }
}
/** A refusal of a named line may name only the request that was sent: its
 * operation id, and its conversation where both name one. A line that sent
 * no operation id (a read) is answered without a key. */
function ownKey(action: JsonObject, key: OperationKey | undefined): boolean {
    if (!key) return false;
    const part = (value: Json | undefined): JsonObject =>
        typeof value === "object" && value !== null && !Array.isArray(value)
            ? value
            : {};
    const operation = part(action.operation);
    // An operation names its id as request_id; a membership change as
    // operation_id inside its request; a task command one level deeper.
    const sent =
        action.type === "application"
            ? (operation.request_id ??
              part(operation.request).operation_id ??
              part(part(operation.request).command).request_id)
            : action.type === "application_bytes"
              ? action.request_id
              : part(action.mutation).operation_id;
    const conversation =
        action.type === "application"
            ? (operation.conversation_id ??
              part(operation.request).conversation_id)
            : action.conversation_id;
    return (
        typeof sent === "string" &&
        key.operationId === sent &&
        (key.scope.conversationId === undefined ||
            typeof conversation !== "string" ||
            key.scope.conversationId === conversation)
    );
}
export function applicationKey(value: Json): OperationKey | undefined {
    if (
        !object(value, ["operationId", "command", "scope"]) ||
        typeof value.operationId !== "string" ||
        !value.operationId ||
        typeof value.command !== "string" ||
        !object(value.scope, ["conversationId", "sessionId", "connectionId"]) ||
        Object.values(value.scope).some(
            (id) => id !== null && typeof id !== "string",
        )
    )
        return undefined;
    const scope = value.scope;
    return Object.freeze({
        operationId: value.operationId,
        command: value.command,
        scope: Object.freeze({
            ...(scope.conversationId === null
                ? {}
                : { conversationId: scope.conversationId as string }),
            ...(scope.sessionId === null
                ? {}
                : { sessionId: scope.sessionId as string }),
            ...(scope.connectionId === null
                ? {}
                : { connectionId: scope.connectionId as string }),
        }),
    });
}
function wireKey(key?: OperationKey): Json {
    return key
        ? {
              operationId: key.operationId,
              command: key.command,
              scope: {
                  conversationId: key.scope.conversationId ?? null,
                  sessionId: key.scope.sessionId ?? null,
                  connectionId: key.scope.connectionId ?? null,
              },
          }
        : null;
}

// Rust attaches a snapshot to terminal wait errors and to failures projecting
// a completed result. A refusal, local cancellation or hint is not that proof.
function errorObservation(job: Job, error: JsonObject): Json | undefined {
    const snapshot = error.observation;
    const terminal = error.certainty === "recorded" &&
        (error.kind === "application" || error.kind === "cancelled");
    if (snapshot === null) {
        if (terminal && job.observeError) throw new Error();
        return undefined;
    }
    if (
        !job.observeError || !job.key || error.operation === null ||
        !jsonObject(snapshot) || Object.keys(snapshot).length !== 7 ||
        canonicalJson(snapshot.key) !== canonicalJson(error.operation) ||
        error.problem !== null ||
        (terminal
            ? snapshot.state !== (error.kind === "application" ? "failed" : "cancelled")
            : snapshot.state !== "completed" || !jsonObject(job.action.action) ||
              job.action.action.type !== "wait" ||
              !["read-only", "uncertain"].includes(String(error.certainty)) ||
              !["protocol", "receipt-unavailable", "validation"].includes(String(error.kind)))
    )
        throw new Error();
    // Like a late success, an abandoned wait must not change a live handle.
    if (job.abandoned || (job.operationWait && performance.now() >= job.expires))
        return undefined;
    return job.observeError(snapshot);
}
