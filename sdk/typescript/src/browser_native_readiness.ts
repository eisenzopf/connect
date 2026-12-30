import {
    nativeActivation,
    nativeEgressIdentity,
    type NativeActivationBoundary,
    type NegotiatedNativeReceiver,
} from "./browser_native_activation.js";
/** Internal original native replacement proof. Decoder outputs are observations;
 * challenge, counters and acknowledgements never grant public ownership. */
import { BrowserClient } from "./browser_client.js";
import { ConnectError } from "./errors.js";
import {
    canonicalJson,
    jsonObject,
    parseCanonicalJson,
    type JsonObject,
} from "./uctp_json.js";
import { identifier, type Envelope, type Scope } from "./uctp_wire.js";
import { readReadinessStatus, ReadinessReplay } from "./browser_readiness_replay.js";
import { OperationWatch } from "./operation_watch.js";
import { paintPrivateVideo } from "./browser_video_paint.js";
import {
    replacementFrame,
    replacementReceipt,
    type BrowserReplacementRoot,
} from "./browser_replacement.js";

const copy = (v: JsonObject): JsonObject =>
    parseCanonicalJson(
        new TextEncoder().encode(canonicalJson(v)),
    ) as JsonObject;
const positive = (v: unknown): v is number =>
    Number.isSafeInteger(v) && Number(v) > 0;
function bad(message: string): never {
    throw new ConnectError("protocol", message);
}
const transient = (error: unknown): boolean =>
    error instanceof ConnectError &&
    (["timeout", "transport"].includes(error.code) ||
        (error.code === "refused" &&
            error.problem?.code === 503 &&
            ((error.problem.category === "authorization" &&
                error.problem.reason === "authority_unavailable") ||
                (error.problem.category === "storage" &&
                    error.problem.reason === "storage_unavailable"))));
export interface NativeDecodeIdentity {
    readonly connectionId: string;
    readonly streamId: string;
    readonly generation: number;
    readonly ssrc: number;
}
interface AudioOutput {
    identity: NativeDecodeIdentity;
    sequence: number;
    timestamp: number;
    arrived: number;
    samples: number;
}
interface VideoOutput {
    identity: NativeDecodeIdentity;
    epoch: string;
    arrived: number;
    key: boolean;
    width: number;
    height: number;
}
export interface CurrentNativePreparation {
    readonly audio: NativeDecodeIdentity | undefined;
    readonly video:
        Readonly<{ identity: NativeDecodeIdentity; epoch: string }> | undefined;
}
const decodedAudioBlockSamples = 960;
const requiredAudioSamples = 2880;
const maxOutputAgeMs = 200;
const decodedVideoWidth = 640;
const decodedVideoHeight = 360;
/** A new instance belongs to precisely one installed target route set. */
export class BrowserNativeReadiness {
    private readonly challenge: JsonObject;
    private readonly original: JsonObject;
    private readonly scope: Scope;
    private readonly activationReceivers: readonly NegotiatedNativeReceiver[];
    private activation?: NativeActivationBoundary;
    get activationBoundary(): NativeActivationBoundary | undefined {
        return this.activation;
    }
    private audio?: AudioOutput;
    private audioSamples = 0;
    private video?: VideoOutput;
    private videoFrames = 0;
    private videoKeys = 0;
    private paintedFrames = 0;
    private paintedArrival?: number;
    private paintFailure?: Error;
    private frozen?: JsonObject;
    private frozenAudio?: NativeDecodeIdentity;
    private frozenVideo?: Readonly<{
        identity: NativeDecodeIdentity;
        epoch: string;
    }>;
    private attempted = false;
    private refused = false;
    private stopped = false;
    private completed = false;
    private decoder?: OperationWatch;
    private movement?: OperationWatch;
    private revision = -1;
    private terminalDiagnosticLogged = false;
    readonly targetGeneration: number;
    constructor(
        readonly root: BrowserReplacementRoot,
        original: JsonObject,
        scope: Scope,
        answer: Envelope,
        callback: Envelope,
        requestId: string,
        readonly audioStreamId: string,
        readonly videoStreamId: string | undefined,
        connectionGeneration: number,
    ) {
        const setup = callback.payload.substrate_setup;
        if (!jsonObject(setup) || !Array.isArray(setup.streams))
            bad("Native cursor negotiation missing");
        const selectedStreams = setup.streams;
        this.activationReceivers = Object.freeze(
            [audioStreamId, ...(videoStreamId ? [videoStreamId] : [])].map(
                (streamId) => {
                    const rows = selectedStreams.filter(
                        (v) => jsonObject(v) && v.strm_id === streamId,
                    );
                    if (
                        rows.length !== 1 ||
                        !jsonObject(rows[0]) ||
                        !Number.isInteger(rows[0].stream_local_id)
                    )
                        bad("Native cursor binding missing");
                    return Object.freeze({
                        streamId,
                        handle: Number(rows[0].stream_local_id),
                        identity: nativeEgressIdentity(rows[0].native_egress),
                    });
                },
            ),
        );
        for (const frame of [answer, callback]) {
            if (
                frame.cid !== root.conversationId ||
                frame.sid !== root.sessionId ||
                frame.connid !== root.targetConnectionId ||
                frame.operation_id !== root.operationId
            )
                bad("Native readiness changed the original physical scope");
        }
        if (
            answer.type !== "connection.answer" ||
            answer.in_reply_to !== requestId ||
            callback.type !== "connection.offer" ||
            callback.in_reply_to !== undefined ||
            scope.operation_id !== root.operationId ||
            scope.connid !== root.targetConnectionId ||
            scope.cid !== root.conversationId ||
            scope.sid !== root.sessionId ||
            scope.expected_revision !== 0
        )
            bad(
                "Native readiness requires both original signed negotiation legs",
            );
        const marker = callback.payload.replacement_preparation;
        if (
            !jsonObject(marker) ||
            Object.keys(marker).sort().join() !==
                "operation_record_id,profile,readiness" ||
            marker.profile !== "connect-replacement-media-v1" ||
            marker.operation_record_id !== root.recordId ||
            !jsonObject(marker.readiness) ||
            canonicalJson(marker) !==
                canonicalJson(answer.payload.replacement_preparation ?? null)
        )
            bad("Native readiness challenge changed between negotiation legs");
        const challenge = marker.readiness;
        if (
            Object.keys(challenge).sort().join() !==
                "nonce,source_generation,stream_revision,target_generation" ||
            typeof challenge.nonce !== "string" ||
            !identifier(challenge.nonce) ||
            !positive(challenge.source_generation) ||
            !positive(challenge.target_generation) ||
            challenge.target_generation !== challenge.source_generation + 1 ||
            challenge.stream_revision !== 2 ||
            (connectionGeneration !== 0 &&
                connectionGeneration !== challenge.target_generation) ||
            (videoStreamId !== undefined && connectionGeneration === 0)
        )
            bad(
                "Native readiness challenge changed its original generation or revision",
            );
        for (const value of [
            answer.payload.substrate_setup,
            callback.payload.substrate_setup,
        ])
            if (
                !jsonObject(value) ||
                value.kind !== "native-prepared/1" ||
                value.revision !== 1 ||
                value.offer_id !== requestId
            )
                bad(
                    "Native negotiation and private readiness revisions were conflated",
                );
        if (
            canonicalJson(answer.payload.substrate_setup) !==
            canonicalJson(callback.payload.substrate_setup)
        )
            bad("Native answer changed the original selected resources");
        if (
            !jsonObject(original.replacement_preparation) ||
            original.replacement_preparation.profile !==
                "connect-replacement-media-v1" ||
            original.replacement_preparation.operation_record_id !==
                root.recordId ||
            !identifier(audioStreamId) ||
            (videoStreamId !== undefined &&
                (!identifier(videoStreamId) || videoStreamId === audioStreamId))
        )
            bad("Native readiness lost the immutable original media offer");
        this.targetGeneration = challenge.target_generation;
        this.challenge = copy(challenge);
        this.original = copy(original);
        this.scope = { ...scope };
    }
    /** Consumed before invoking the original readiness continuation. A later
     * definitive refusal never erases the fact that its write was attempted. */
    get readinessSubmissionAttempted(): boolean {
        return this.attempted;
    }
    get mayHaveCommitted(): boolean {
        return this.attempted && !this.refused;
    }
    get observing(): boolean {
        return !this.stopped && !this.completed && !this.frozen;
    }
    get savedReadiness(): JsonObject | undefined {
        return this.frozen ? copy(this.frozen) : undefined;
    }
    private accepts(identity: NativeDecodeIdentity, stream: string): boolean {
        return (
            identity.connectionId === this.root.targetConnectionId &&
            identity.streamId === stream &&
            positive(identity.generation) &&
            Number.isInteger(identity.ssrc) &&
            identity.ssrc >= 0 &&
            identity.ssrc <= 0xffffffff
        );
    }
    audioDecoded(value: AudioOutput): void {
        if (!this.observing) return;
        const now = performance.now();
        if (
            !this.accepts(value.identity, this.audioStreamId) ||
            value.samples !== decodedAudioBlockSamples ||
            !Number.isFinite(value.arrived) ||
            now < value.arrived ||
            now - value.arrived >= maxOutputAgeMs
        )
            return;
        const previous = this.audio;
        // Repeated original input is not another actual eligible observation.
        if (
            previous &&
            previous.identity.ssrc === value.identity.ssrc &&
            (value.sequence === previous.sequence ||
                ((value.sequence - previous.sequence) & 65535) >= 32768)
        )
            return;
        if (
            previous &&
            (canonicalJson(previous.identity as unknown as JsonObject) !==
                canonicalJson(value.identity as unknown as JsonObject) ||
                value.sequence !== ((previous.sequence + 1) & 65535) ||
                value.timestamp !==
                    (previous.timestamp + decodedAudioBlockSamples) >>> 0)
        )
            this.audioSamples = 0;
        this.audio = { ...value, identity: { ...value.identity } };
        this.audioSamples += value.samples;
        this.decoded();
    }
    videoDecoded(value: VideoOutput, frame: VideoFrame): void {
        if (!this.observing || !this.videoStreamId || this.paintFailure) return;
        const now = performance.now();
        if (
            !this.accepts(value.identity, this.videoStreamId) ||
            !value.epoch ||
            value.width !== decodedVideoWidth ||
            value.height !== decodedVideoHeight ||
            !Number.isFinite(value.arrived) ||
            now < value.arrived ||
            now - value.arrived >= maxOutputAgeMs
        )
            return;
        if (
            this.video &&
            (this.video.epoch !== value.epoch ||
                canonicalJson(this.video.identity as unknown as JsonObject) !==
                    canonicalJson(value.identity as unknown as JsonObject))
        ) {
            this.videoFrames = 0;
            this.videoKeys = 0;
            this.paintedFrames = 0;
            this.paintedArrival = undefined;
        }
        this.video = { ...value, identity: { ...value.identity } };
        this.videoFrames++;
        if (value.key) this.videoKeys++;
        if (this.videoKeys && (this.paintedArrival === undefined || now - this.paintedArrival >= maxOutputAgeMs)) {
            // The codec still owns this exact decoded frame. Never retain it,
            // or let a paint failure retire unrelated routes on the same peer.
            const observed = this.video;
            try {
                paintPrivateVideo(frame, () => {
                    if (!this.observing || this.video !== observed ||
                        frame?.displayWidth !== observed.width || frame.displayHeight !== observed.height)
                        throw new ConnectError("unsupported-media-profile", "Native video paint source changed");
                });
                this.paintedFrames++;
                this.paintedArrival = observed.arrived;
            } catch (error) {
                this.paintFailure = error instanceof Error ? error : new ConnectError("media", "Native video paint failed");
                this.decoder?.notify();
                return;
            }
        }
        this.decoded();
    }
    private decoded(): void {
        if (this.audioSamples >= requiredAudioSamples &&
            (!this.videoStreamId || this.videoKeys > 0))
            this.decoder?.notify();
    }
    /** Re-evaluate the installed route without granting decoder credit. */
    routeChanged(): void {
        this.decoder?.notify();
    }
    private sameCurrent(current: CurrentNativePreparation): boolean {
        const audio = this.frozenAudio ?? this.audio?.identity,
            video =
                this.frozenVideo ??
                (this.video
                    ? { identity: this.video.identity, epoch: this.video.epoch }
                    : undefined);
        return (
            !!audio &&
            canonicalJson((current.audio ?? null) as unknown as JsonObject) ===
                canonicalJson(audio as unknown as JsonObject) &&
            (!this.videoStreamId ||
                (!!video &&
                    canonicalJson(
                        (current.video ?? null) as unknown as JsonObject,
                    ) === canonicalJson(video as unknown as JsonObject)))
        );
    }
    private sameReplayRoute(current: CurrentNativePreparation): boolean {
        const original = this.frozenAudio,
            audio = current.audio;
        // This is only continuity for replaying the SAME already-attempted
        // wire observation. A private neutral-to-remote mix may change audio
        // SSRC before Core commits. It cannot change the authenticated installed
        // Connection, logical stream, generation or any video identity/epoch.
        // It does not supply new decoder credit or establish public activation.
        return (
            !!original &&
            !!audio &&
            audio.connectionId === original.connectionId &&
            audio.streamId === original.streamId &&
            audio.generation === original.generation &&
            (!this.videoStreamId ||
                canonicalJson(
                    (current.video ?? null) as unknown as JsonObject,
                ) ===
                    canonicalJson(
                        (this.frozenVideo ?? null) as unknown as JsonObject,
                    ))
        );
    }
    private freeze(current: CurrentNativePreparation): boolean {
        if (this.paintFailure) throw this.paintFailure;
        if (this.frozen) {
            if (!this.sameCurrent(current))
                bad("Frozen native readiness physical source changed");
            return true;
        }
        const now = performance.now();
        if (
            !this.audio ||
            this.audioSamples < requiredAudioSamples ||
            now - this.audio.arrived >= maxOutputAgeMs ||
            !this.sameCurrent(current) ||
            (this.videoStreamId &&
                (!this.video ||
                    !this.videoKeys ||
                    !positive(this.paintedFrames) || this.paintedFrames > this.videoFrames ||
                    this.paintedArrival === undefined || now - this.paintedArrival >= maxOutputAgeMs ||
                    now - this.video.arrived >= maxOutputAgeMs))
        )
            return false;
        this.frozenAudio = { ...this.audio.identity };
        this.frozenVideo = this.video
            ? { identity: { ...this.video.identity }, epoch: this.video.epoch }
            : undefined;
        this.frozen = {
            ...copy(this.original),
            replacement_preparation: {
                profile: "connect-replacement-ready-v1",
                operation_record_id: this.root.recordId,
                readiness: {
                    ...this.challenge,
                    audio: {
                        stream_id: this.audioStreamId,
                        decoded_samples: this.audioSamples,
                    },
                    video: this.videoStreamId
                        ? {
                              stream_id: this.videoStreamId,
                              decoded_frames: this.videoFrames,
                              painted_frames: this.paintedFrames,
                              decoded_keyframes: this.videoKeys,
                              decoder_startup: "fresh-peer-first-decoded-frame",
                          }
                        : null,
                },
            },
        };
        return true;
    }
    close(): void {
        this.stopped = true;
        this.decoder?.close();
        this.movement?.close();
        this.audio = this.video = undefined;
    }
    /** One terminal metadata row, before caller cleanup; never an eligibility input. */
    private logTerminal(
        until: number,
        current: CurrentNativePreparation | undefined,
        currentObservedAt: number | undefined,
        audio: AudioOutput | undefined,
        video: VideoOutput | undefined,
    ): void {
        if (this.terminalDiagnosticLogged) return;
        this.terminalDiagnosticLogged = true;
        try {
            const now = performance.now(),
                audioIdentity = this.frozenAudio ?? audio?.identity,
                videoIdentity = this.frozenVideo?.identity ?? video?.identity,
                videoEpoch = this.frozenVideo?.epoch ?? video?.epoch;
            // Fixed scalar fields only: no offer, nonce, SSRC, media or epoch bytes.
            console.debug(
                "Original native readiness terminal",
                JSON.stringify({
                    audio_samples: this.audioSamples,
                    video_frames: this.videoFrames,
                    video_keys: this.videoKeys,
                    audio_present: !!audio,
                    video_present: !!video,
                    video_required: !!this.videoStreamId,
                    audio_arrival_age_ms: audio ? now - audio.arrived : null,
                    video_arrival_age_ms: video ? now - video.arrived : null,
                    current_observed: !!current,
                    current_observation_age_ms:
                        currentObservedAt === undefined
                            ? null
                            : now - currentObservedAt,
                    current_matches: current ? this.sameCurrent(current) : null,
                    audio_identity_accepted: audioIdentity
                        ? this.accepts(audioIdentity, this.audioStreamId)
                        : null,
                    video_identity_accepted:
                        videoIdentity && this.videoStreamId
                            ? this.accepts(videoIdentity, this.videoStreamId)
                            : null,
                    current_audio_identity_matches:
                        current && audioIdentity
                            ? canonicalJson(
                                  (current.audio ??
                                      null) as unknown as JsonObject,
                              ) ===
                              canonicalJson(
                                  audioIdentity as unknown as JsonObject,
                              )
                            : null,
                    current_video_identity_matches:
                        current && videoIdentity
                            ? canonicalJson(
                                  (current.video?.identity ??
                                      null) as unknown as JsonObject,
                              ) ===
                              canonicalJson(
                                  videoIdentity as unknown as JsonObject,
                              )
                            : null,
                    current_video_epoch_matches:
                        current && videoEpoch !== undefined
                            ? current.video?.epoch === videoEpoch
                            : null,
                    target_generation: this.targetGeneration,
                    audio_generation: audioIdentity?.generation ?? null,
                    video_generation: videoIdentity?.generation ?? null,
                    current_audio_generation:
                        current?.audio?.generation ?? null,
                    current_video_generation:
                        current?.video?.identity.generation ?? null,
                    frozen: !!this.frozen,
                    attempted: this.attempted,
                    refused: this.refused,
                    completed: this.completed,
                    stopped: this.stopped,
                    deadline_remaining_ms: until - now,
                    audio_block_samples: decodedAudioBlockSamples,
                    required_audio_samples: requiredAudioSamples,
                    required_video_keys: this.videoStreamId ? 1 : 0,
                    max_output_age_ms: maxOutputAgeMs,
                    video_width: decodedVideoWidth,
                    video_height: decodedVideoHeight,
                }),
            );
        } catch {
            // Diagnostics must not replace an original result, refusal or stack.
        }
    }
    /** The original caller supplies one absolute deadline and actual route check. */
    async finish(
        client: BrowserClient,
        until: number,
        current: () => CurrentNativePreparation,
        signal?: AbortSignal,
        firstSubmission?: (at: number) => void,
    ): Promise<JsonObject> {
        let observedCurrent: CurrentNativePreparation | undefined,
            currentObservedAt: number | undefined;
        const check = () => {
            if (this.stopped || client.closed)
                throw new ConnectError(
                    "closed",
                    "Original native readiness owner closed",
                );
            if (signal?.aborted)
                throw new ConnectError(
                    "cancelled",
                    "Original native readiness wait cancelled",
                );
            if (until - performance.now() < 1)
                throw new ConnectError(
                    "timeout",
                    "Original native readiness deadline expired",
                );
            const value = current();
            observedCurrent = value;
            currentObservedAt = performance.now();
            return value;
        };
        // The decoder's own readiness is local; only the status waits for news.
        const news = async () => {
            check();
            const wake = await moved.waitForChange(
                Math.max(1, until - performance.now()),
                signal,
            );
            if (wake === "notice") replay.noticed();
            check();
        };
        const options = () => ({
            signal,
            timeoutMs: Math.max(
                1,
                Math.min(1000, Math.floor((until - performance.now()) / 2)),
            ),
        });
        const replay = new ReadinessReplay();
        let replayDisabled = false,
            definitive: unknown;
        const observe = (value: JsonObject) => {
            if (Number(value.revision) < this.revision)
                bad("Original native replacement revision regressed");
            this.revision = Number(value.revision);
            return value;
        };
        const send = async () => {
            const physical = check();
            if (this.attempted && !this.sameReplayRoute(physical)) {
                // A changed installed route or video epoch is never commitment
                // evidence and cannot refresh the original frozen observation.
                replayDisabled = true;
                return;
            }
            // The first proof keeps its full current decoder identity check.
            // Later attempts send identical saved bytes, never a refreshed proof.
            if (!this.attempted) {
                this.freeze(physical);
                firstSubmission?.(performance.now());
            }
            this.attempted = true;
            replay.sending();
            try {
                observe(
                    replacementFrame(
                        this.root,
                        await client.requestReplacementContinuation(
                            "connection.offer",
                            copy(this.frozen!),
                            { ...this.scope },
                            options(),
                        ),
                        this.root.targetConnectionId,
                    ),
                );
                replay.settled();
            } catch (error) {
                if (signal?.aborted || client.closed) throw error;
                if (!transient(error)) {
                    if (
                        error instanceof ConnectError &&
                        error.code === "refused"
                    ) {
                        definitive = error;
                        replay.settled();
                        return;
                    }
                    throw error;
                }
                replay.uncertain();
            }
        };
        if (this.movement)
            throw new ConnectError("conflict", "Original readiness already in progress");
        const moved = client.watchOperation(this.root.operationId);
        this.movement = moved;
        try {
            // Arm before checking current routes. A decoded output arriving
            // during a check stays latched, independently of operation news.
            // Only one deadline is active, always the original offer cutoff.
            const decoder = new OperationWatch(() => {});
            this.decoder = decoder;
            let detach: (() => void) | undefined;
            try {
                detach = client.onClose(() => decoder.close());
                for (;;) {
                    decoder.take();
                    if (this.freeze(check())) break;
                    const cause = await decoder.waitForChange(
                        until - performance.now(),
                        signal,
                    );
                    if (cause === "closed")
                        throw new ConnectError("closed", "Original native readiness owner closed");
                    if (cause === "deadline")
                        throw new ConnectError("timeout", "Original native readiness deadline expired");
                }
            } finally {
                this.decoder = undefined;
                decoder.close();
                detach?.();
            }
            const read = async () =>
                observe(
                    replacementFrame(
                        this.root,
                        await client.requestReplacementContinuation(
                            "operation.get",
                            { operation_id: this.root.operationId },
                            {
                                cid: this.root.conversationId,
                                sid: this.root.sessionId,
                                connid: this.root.sourceConnectionId,
                            },
                            options(),
                        ),
                        this.root.sourceConnectionId,
                    ),
                );
            const recoverable = (error: unknown) =>
                !signal?.aborted && !client.closed && transient(error);
            await send();
            for (;;) {
                check();
                let status: JsonObject;
                try {
                    status = await readReadinessStatus(read, recoverable);
                } catch (error) {
                    if (!recoverable(error)) throw error;
                    await news();
                    continue;
                }
                if (status.state === "completed") {
                    let receipt;
                    try {
                        receipt = replacementReceipt(this.root, status);
                    } catch (error) {
                        if (
                            error instanceof ConnectError &&
                            error.code === "refused"
                        )
                            this.refused = true;
                        throw error;
                    }
                    if (
                        receipt.generation !== this.targetGeneration ||
                        receipt.streamRevision <=
                            Number(this.challenge.stream_revision)
                    )
                        bad(
                            "Native completion changed the prepared generation",
                        );
                    const activation = nativeActivation(
                        this.root,
                        status,
                        this.activationReceivers,
                    );
                    if (activation.target_generation !== this.targetGeneration)
                        bad("Native activation generation changed");
                    this.activation = activation;
                    this.completed = true;
                    this.logTerminal(
                        until,
                        observedCurrent,
                        currentObservedAt,
                        this.audio,
                        this.video,
                    );
                    this.audio = this.video = undefined;
                    if (definitive) throw definitive;
                    return status;
                }
                if (["failed", "cancelled"].includes(String(status.state))) {
                    this.refused = true;
                    throw (
                        definitive ??
                        new ConnectError(
                            "refused",
                            "Original native replacement did not complete",
                        )
                    );
                }
                if (
                    ![
                        "accepted",
                        "preparing",
                        "ready",
                        "committing",
                        "unknown",
                        "interrupted",
                    ].includes(String(status.state))
                )
                    bad("Invalid original native replacement state");
                // Pending alone proves no absence. The server's exact captured
                // observation replay contract permits only these identical bytes.
                if (
                    replay.due &&
                    !replayDisabled &&
                    status.state === "preparing" &&
                    status.native_replacement_prepared === true
                )
                    await send();
                else await news();
            }
        } catch (error) {
            throw definitive ?? error;
        } finally {
            this.movement = undefined;
            moved.close();
            this.logTerminal(
                until,
                observedCurrent,
                currentObservedAt,
                this.audio,
                this.video,
            );
        }
    }
}
