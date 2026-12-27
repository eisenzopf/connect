import {
    boundedCanvasVideoCapture,
    type CanvasVideoCapture,
} from "./browser_video_capture.js";
import { BrowserDeadline } from "./browser_deadline.js";
import { browserIceConfiguration } from "./browser_ice.js";
import { configureReceiverBuffer } from "./browser_receiver.js";
import { BrowserClient, type RequestOptions } from "./browser_client.js";
import {
    browserOfferSelection,
    type BrowserSessionSelection,
} from "./browser_binding.js";
import {
    CanonicalWebRtcSignaling,
    type SavedWebRtcOffer,
} from "./browser_webrtc_signaling.js";
import {
    microphoneStream,
    captureDevices,
    validateBrowserAnswer,
    type BrowserCaptureDevices,
} from "./browser_capture.js";
import { timeoutValue } from "./protocol.js";
import { ConnectError } from "./errors.js";
import { identifier, type Scope } from "./uctp_wire.js";
import type { JsonObject } from "./uctp_json.js";
import {
    voiceDiagnostics,
    type VoiceDiagnostics,
} from "./browser_voice_stats.js";
import {
    constrainVideoCapture,
    startVideoTransform,
    stopVideoWorker,
    configureVideoSender,
    addBoundedVideoSender,
} from "./browser_video_setup.js";
import {
    videoDiagnostics,
    type VideoDiagnostics,
} from "./browser_video_stats.js";
export type { VideoDiagnostics } from "./browser_video_stats.js";

/** Explicit canonical Connection intent, snapshotted before capture permission. */
export interface BrowserVoiceOptions
    extends BrowserSessionSelection, BrowserCaptureDevices {
    /** A live one-audio or one-audio/one-video stream. Ownership transfers after validation.
     * Clone tracks first to retain a source. Omit to acquire microphone/camera capture. */
    inputStream?: MediaStream;
    /** Explicit canvas source for video. The original sender is bounded to30fps
     * before signaling; inputStream supplies audio only. Images stay on this canvas. */
    videoCanvas?: HTMLCanvasElement;
    /** Opt into bounded VP8 camera capture; audio uses mono Opus/48000. */
    video?: boolean;
    /** Explicit STUN/TURN services. Copied before capture; credentials stay local.
     * Omit to use native host candidates without an implicit public service. */
    iceServers?: readonly RTCIceServer[];
    /** Relay-only refuses before capture without explicit TURN services and
     * requires the native peer to retain the requested policy before signaling. */
    iceTransportPolicy?: RTCIceTransportPolicy;
}

/** An unsuccessful open retains its original offer for authoritative status recovery.
 * This snapshot can contain private SDP; keep it in application-owned private state. */
export class BrowserVoiceOpenError extends ConnectError {
    constructor(
        error: unknown,
        readonly savedOffer?: SavedWebRtcOffer,
    ) {
        super(
            error instanceof ConnectError ? error.code : "webrtc-failed",
            error instanceof ConnectError
                ? error.message
                : "WebRTC participation failed",
        );
    }
}
export interface SavedWebRtcEnd {
    scope: Scope;
    payload: JsonObject;
    submissionAttempted: boolean;
}

/** Owns capture, the RTC peer and video worker; borrows the shared signed client.
 * open() establishes signaling only. Observe actual media/playback independently. */
export class BrowserVoiceSession {
    readonly remoteStream = new MediaStream();
    private closed = false;
    private failure?: Error;
    private readonly captureEvents = new AbortController();
    private closing?: Promise<void>;
    private resolveEnded!: () => void;
    /** Settles after local media resources retire. It is not a durable end receipt. */
    readonly ended = new Promise<void>((resolve) => {
        this.resolveEnded = resolve;
    });
    private peer?: RTCPeerConnection;
    private localStream?: MediaStream;
    private ownedTracks: MediaStreamTrack[] = [];
    private videoWorker?: Worker;
    private canvasCapture?: CanvasVideoCapture;
    private signaling?: CanonicalWebRtcSignaling;
    private stopLifetime?: () => void;
    private stopEvents?: () => void;
    private endIntent?: SavedWebRtcEnd;
    private ending?: Promise<void>;

    private constructor(
        private readonly client: BrowserClient,
        private readonly selection: ReturnType<typeof browserOfferSelection>,
    ) {
        this.stopLifetime = client.onClose((error) => this.fail(error));
        if (this.closed) {
            this.stopLifetime();
            return;
        }
        try {
            this.stopEvents = client.onEvent((frame) => {
                if (
                    (frame.type === "conversation.closed" &&
                        frame.cid === selection.conversationId) ||
                    (frame.type === "session.ended" &&
                        frame.cid === selection.conversationId &&
                        frame.sid === selection.sessionId) ||
                    (frame.type === "connection.end" &&
                        frame.cid === selection.conversationId &&
                        frame.sid === selection.sessionId &&
                        frame.connid === selection.connectionId)
                )
                    void this.close();
            });
            if (this.closed) this.stopEvents();
        } catch (error) {
            this.stopLifetime?.();
            throw error;
        }
    }
    private check(): void {
        if (this.closed)
            throw (
                this.failure ??
                new ConnectError("closed", "Browser media owner closed")
            );
    }
    private fail(error: Error): void {
        if (this.closed) return;
        this.failure = error;
        void this.close();
    }
    private async bound<T>(
        work: Promise<T>,
        budget: BrowserDeadline,
    ): Promise<T> {
        const result = await budget.run(() =>
            Promise.race([
                work,
                this.ended.then(() => {
                    this.check();
                    throw new ConnectError(
                        "closed",
                        "Browser media owner closed",
                    );
                }),
            ]),
        );
        this.check();
        return result;
    }
    static async open(
        client: BrowserClient,
        options: BrowserVoiceOptions,
        request: RequestOptions = {},
    ): Promise<BrowserVoiceSession> {
        const signal = request.signal;
        const timeoutMs = request.timeoutMs ?? 15000;
        if (!Number.isFinite(timeoutMs) || timeoutMs < 1 || timeoutMs > 60000)
            throw new ConnectError(
                "invalid-request",
                "WebRTC deadline must be 1–60000 ms",
            );
        if (client.controlTransport !== "websocket")
            throw new ConnectError(
                "unsupported-transport",
                "Browser WebRTC requires an existing signed WebSocket client",
            );
        if (client.closed)
            throw new ConnectError("closed", "Canonical control client closed");
        const selection = browserOfferSelection(options);
        const iceConfiguration = browserIceConfiguration(
            options.iceServers,
            options.iceTransportPolicy,
        );
        if (
            iceConfiguration?.iceTransportPolicy === "relay" &&
            (typeof RTCPeerConnection !== "function" ||
                typeof RTCPeerConnection.prototype?.getConfiguration !==
                    "function")
        )
            throw new ConnectError(
                "unsupported-media-profile",
                "Browser cannot verify relay-only ICE policy",
            );
        const video = selection.videoStreamId !== undefined;
        const inputStream = options.inputStream;
        const videoCanvas = options.videoCanvas;
        if (
            videoCanvas !== undefined &&
            (!video ||
                typeof HTMLCanvasElement !== "function" ||
                !(videoCanvas instanceof HTMLCanvasElement) ||
                videoCanvas.width < 1 ||
                videoCanvas.width > 640 ||
                videoCanvas.height < 1 ||
                videoCanvas.height > 360 ||
                options.videoDeviceId !== undefined)
        )
            throw new ConnectError(
                "invalid-request",
                "Select a bounded video canvas without a camera device selector",
            );
        const capturedVideo = video && videoCanvas === undefined;
        const devices = captureDevices(
            options,
            capturedVideo,
            inputStream !== undefined,
        );
        const tracks = inputStream?.getTracks();
        if (
            tracks &&
            (tracks.filter((t) => t.kind === "audio").length !== 1 ||
                tracks.filter((t) => t.kind === "video").length !==
                    (capturedVideo ? 1 : 0) ||
                tracks.length !== (capturedVideo ? 2 : 1) ||
                tracks.some((t) => t.readyState !== "live"))
        )
            throw new ConnectError(
                "invalid-request",
                "Input tracks do not match the selected audio/video profile",
            );
        if (signal?.aborted)
            throw new ConnectError(
                "cancelled",
                "Browser media open cancelled before capture",
            );
        const budget = new BrowserDeadline(timeoutMs);
        let session: BrowserVoiceSession;
        try {
            session = new BrowserVoiceSession(client, selection);
        } catch (error) {
            throw new BrowserVoiceOpenError(error);
        }
        const abort = () =>
            session.fail(
                new ConnectError(
                    "cancelled",
                    "Browser media open cancelled; retain original operation ID",
                ),
            );
        signal?.addEventListener("abort", abort, { once: true });
        try {
            if (signal?.aborted) abort();
            session.check();
            try {
                session.localStream =
                    inputStream ??
                    (await microphoneStream(
                        budget.remaining(),
                        capturedVideo,
                        devices,
                        session.captureEvents.signal,
                    ));
            } catch (error) {
                session.check();
                if (error instanceof ConnectError) throw error;
                throw new ConnectError(
                    "media-denied",
                    "Microphone or camera access was denied",
                );
            }
            session.ownedTracks = [
                ...(tracks ?? session.localStream.getTracks()),
            ];
            if (
                session.ownedTracks.length !== (capturedVideo ? 2 : 1) ||
                session.ownedTracks.filter((t) => t.kind === "audio").length !==
                    1 ||
                session.ownedTracks.filter((t) => t.kind === "video").length !==
                    (capturedVideo ? 1 : 0)
            )
                throw new ConnectError(
                    "unsupported-media-profile",
                    "Acquired tracks do not match the original audio/video profile",
                );
            // Capture can finish in the same microtask as control retirement.
            if (session.closed) {
                for (const track of session.ownedTracks) track.stop();
                session.ownedTracks = [];
                session.check();
            }
            for (const track of session.ownedTracks) {
                track.addEventListener(
                    "ended",
                    () =>
                        session.fail(
                            new ConnectError("closed", "Owned capture ended"),
                        ),
                    { once: true, signal: session.captureEvents.signal },
                );
                if (track.readyState !== "live")
                    session.fail(
                        new ConnectError("closed", "Owned capture ended"),
                    );
            }
            session.check();
            if (video) {
                session.canvasCapture = videoCanvas
                    ? boundedCanvasVideoCapture(
                          session.localStream,
                          videoCanvas,
                          (error) => session.fail(error),
                      )
                    : undefined;
                if (session.canvasCapture) {
                    session.localStream = session.canvasCapture.stream;
                    for (const track of session.localStream.getVideoTracks())
                        track.addEventListener(
                            "ended",
                            () =>
                                session.fail(
                                    new ConnectError(
                                        "closed",
                                        "Owned canvas capture ended",
                                    ),
                                ),
                            {
                                once: true,
                                signal: session.captureEvents.signal,
                            },
                        );
                } else
                    await session.bound(
                        constrainVideoCapture(
                            session.localStream,
                            budget.remaining(),
                        ),
                        budget,
                    );
            }
            // Attach the encoded transform in the same task as sender creation. Awaiting
            // capture constraints first prevents Chromium's sender bypass task.
            session.peer = new RTCPeerConnection(iceConfiguration);
            if (
                iceConfiguration?.iceTransportPolicy === "relay" &&
                session.peer.getConfiguration().iceTransportPolicy !== "relay"
            )
                throw new ConnectError(
                    "unsupported-media-profile",
                    "Browser did not retain relay-only ICE policy",
                );
            for (const track of session.localStream.getTracks()) {
                if (track.kind === "video")
                    addBoundedVideoSender(
                        session.peer,
                        track,
                        session.localStream,
                    );
                else session.peer.addTrack(track, session.localStream);
            }
            configureReceiverBuffer(session.peer);
            if (video) session.videoWorker = startVideoTransform(session.peer);
            session.peer.ontrack = (event) => {
                if (session.closed) return;
                const track = event.track,
                    received = session.remoteStream.getTracks();
                if (
                    !["audio", ...(video ? ["video"] : [])].includes(
                        track.kind,
                    ) ||
                    received.some((t) => t.kind === track.kind && t !== track)
                ) {
                    session.fail(
                        new ConnectError(
                            "protocol",
                            "Remote tracks exceed the original media profile",
                        ),
                    );
                    return;
                }
                if (!received.includes(track))
                    session.remoteStream.addTrack(track);
            };
            session.signaling = new CanonicalWebRtcSignaling(
                client,
                session.peer,
                {
                    ...selection,
                    capabilities: {
                        audio_codecs: [
                            {
                                name: "opus",
                                params: { sample_rate: 48000, channels: 1 },
                            },
                        ],
                        video_codecs: video
                            ? [
                                  {
                                      name: "vp8",
                                      params: {
                                          sample_rate: 90000,
                                          channels: 0,
                                      },
                                  },
                              ]
                            : [],
                        max_streams_per_connection: video ? 2 : 1,
                        identity_assurance_offered: "identified",
                    },
                    streams: [
                        {
                            id: selection.audioStreamId,
                            kind: "audio",
                            direction: "sendrecv",
                            codec_preferences: ["opus"],
                        },
                        ...(video
                            ? [
                                  {
                                      id: selection.videoStreamId!,
                                      kind: "video" as const,
                                      direction: "sendrecv" as const,
                                      codec_preferences: ["vp8"],
                                  },
                              ]
                            : []),
                    ],
                },
            );
            void session.signaling.finished.then(
                () => session.close(),
                (error) => session.fail(error),
            );
            if (session.videoWorker) {
                session.videoWorker.onerror = () =>
                    session.fail(
                        new ConnectError(
                            "unsupported-media-profile",
                            "Video encoder support failed",
                        ),
                    );
                session.videoWorker.onmessage = () =>
                    session.fail(
                        new ConnectError(
                            "unsupported-media-profile",
                            "Video encoder support failed",
                        ),
                    );
            }
            await session.bound(
                session.signaling.offer({
                    timeoutMs: Math.max(1, budget.remaining()),
                    signal,
                }),
                budget,
            );
            validateBrowserAnswer(
                session.peer.remoteDescription?.sdp ?? "",
                video,
            );
            if (video)
                await session.bound(configureVideoSender(session.peer), budget);
            session.check();
            return session;
        } catch (error) {
            await session.close();
            throw new BrowserVoiceOpenError(
                session.failure ?? error,
                session.signaling?.savedOffer,
            );
        } finally {
            signal?.removeEventListener("abort", abort);
        }
    }
    /** A private snapshot of original SDP/operation intent, including uncertain submission. */
    get savedOffer(): SavedWebRtcOffer | undefined {
        return this.signaling?.savedOffer;
    }
    /** Same original peer and logical request through uncertain ICE recovery. */
    restartIce(
        operationId: string,
        expectedStreamRevision: number,
        expectedIceGeneration: number,
        options: RequestOptions = {},
    ) {
        if (!this.signaling)
            throw new ConnectError("closed", "WebRTC owner is unavailable");
        return this.signaling.restartIce(
            operationId,
            expectedStreamRevision,
            expectedIceGeneration,
            options,
        );
    }
    get savedIceRestart() {
        return this.signaling?.savedIceRestart;
    }
    get savedEnd(): SavedWebRtcEnd | undefined {
        return this.endIntent
            ? {
                  ...this.endIntent,
                  scope: { ...this.endIntent.scope },
                  payload: { ...this.endIntent.payload },
              }
            : undefined;
    }
    /** Local capture for a muted preview; this session still owns its tracks. */
    get localPreview(): MediaStream {
        return this.localStream!;
    }

    /** Independently mute a captured kind without ending the durable Session. */
    setMuted(kind: "audio" | "video", muted: boolean): void {
        for (const track of new Set(
            [...this.ownedTracks, ...this.localStream!.getTracks()].filter(
                (t) => t.kind === kind,
            ),
        ))
            track.enabled = !muted;
    }

    /** Video decode counters, dimensions and timestamps; no SDP or addresses. */
    async videoDiagnostics(): Promise<Array<VideoDiagnostics>> {
        return videoDiagnostics(this.peer!, this.videoWorker);
    }

    /** Attach remote audio and report browser playback-policy/output failure. */
    async attach(element: HTMLMediaElement, timeoutMs = 15000): Promise<void> {
        timeoutMs = timeoutValue(timeoutMs);
        element.srcObject = this.remoteStream;
        element.autoplay = true;
        let timer: ReturnType<typeof setTimeout> | undefined;
        try {
            await Promise.race([
                element.play(),
                new Promise<never>((_, reject) => {
                    timer = setTimeout(
                        () =>
                            reject(
                                new ConnectError(
                                    "media-output-failed",
                                    "Remote audio playback timed out",
                                ),
                            ),
                        timeoutMs,
                    );
                }),
            ]);
        } catch {
            element.pause();
            element.srcObject = null;
            throw new ConnectError(
                "media-output-failed",
                "Remote audio playback could not start",
            );
        } finally {
            clearTimeout(timer);
        }
    }

    /** Inspect the negotiated path and audio counters without exposing SDP. */
    diagnostics(): Promise<VoiceDiagnostics> {
        return voiceDiagnostics(this.peer!);
    }

    /** Submit one explicit durable end, then observe its original journal status.
     * Repeating the same call shares its result; another operation/revision refuses.
     * Local capture retires even when the durable outcome remains uncertain. */
    end(
        operationId: string,
        expectedRevision: number,
        request: RequestOptions = {},
    ): Promise<void> {
        if (this.endIntent) {
            if (
                this.endIntent.scope.operation_id !== operationId ||
                this.endIntent.scope.expected_revision !== expectedRevision
            )
                return Promise.reject(
                    new ConnectError(
                        "conflict",
                        "Original end already attempted; inspect its original operation status",
                    ),
                );
            return this.ending!;
        }
        const signal = request.signal;
        const timeoutMs = request.timeoutMs ?? 15000;
        if (
            !identifier(operationId) ||
            operationId === this.selection.operationId ||
            !Number.isSafeInteger(expectedRevision) ||
            expectedRevision < 0 ||
            !Number.isFinite(timeoutMs) ||
            timeoutMs < 1 ||
            timeoutMs > 60000
        )
            return Promise.reject(
                new ConnectError(
                    "invalid-request",
                    "Use a distinct stable end operation, current revision and bounded deadline",
                ),
            );
        if (signal?.aborted)
            return Promise.reject(
                new ConnectError(
                    "cancelled",
                    "End cancelled before submission",
                ),
            );
        this.endIntent = {
            scope: {
                cid: this.selection.conversationId,
                sid: this.selection.sessionId,
                connid: this.selection.connectionId,
                operation_id: operationId,
                expected_revision: expectedRevision,
            },
            payload: { reason_code: 200, reason: "normal-clearing" },
            submissionAttempted: false,
        };
        const expiry = this.client.authenticationExpiresAt;
        const until = performance.now() + Math.min(
            timeoutMs,
            expiry === undefined ? Infinity : expiry - Date.now(),
        );
        const timeout = () => new ConnectError(
            "timeout",
            "Original Connection end remains uncertain; inspect its operation status",
        );
        const remaining = () => {
            if (signal?.aborted)
                throw new ConnectError("cancelled", "Connection end cancelled");
            const left = until - performance.now();
            if (left <= 0 || (expiry !== undefined && Date.now() >= expiry))
                throw timeout();
            return left;
        };
        const options = () => {
            const timeoutMs = remaining();
            if (timeoutMs < 1) throw timeout();
            return { timeoutMs, signal };
        };
        this.ending = Promise.resolve().then(async () => {
            try {
                const submit = options();
                this.endIntent!.submissionAttempted = true;
                await this.client.request(
                    "connection.end",
                    { ...this.endIntent!.payload },
                    { ...this.endIntent!.scope },
                    submit,
                );
                // A notice received while the signed read is in flight must
                // survive until that read returns. Only the read can settle End.
                const moved = this.client.watchOperation(operationId);
                try {
                    for (;;) {
                        moved.take();
                        const state = await this.client.operationStatus(
                            this.selection.conversationId,
                            operationId,
                            options(),
                        );
                        const left = remaining();
                        if (state.state === "completed") return;
                        if (["failed", "cancelled"].includes(String(state.state)))
                            throw new ConnectError(
                                "refused",
                                "Original Connection end did not complete",
                            );
                        const wake = await moved.waitForChange(left, signal);
                        if (wake === "deadline") throw timeout();
                        if (wake === "closed")
                            throw this.failure ?? new ConnectError("closed", "Connection end peer retired");
                        if (wake === "cancelled")
                            throw new ConnectError("cancelled", "Connection end cancelled");
                    }
                } finally {
                    moved.close();
                }
            } finally {
                await this.close();
            }
        });
        return this.ending;
    }
    /** Local retirement only; never sends a durable end or closes the shared client. */
    close(): Promise<void> {
        if (this.closing) return this.closing;
        this.closed = true;
        this.captureEvents.abort();
        this.closing = Promise.resolve().then(() => this.release());
        return this.closing;
    }
    private release(): void {
        this.stopEvents?.();
        this.stopLifetime?.();
        if (this.peer) this.peer.ontrack = null;
        try {
            if (this.signaling) this.signaling.close();
            else this.peer?.close();
        } finally {
            try {
                stopVideoWorker(this.videoWorker);
            } finally {
                try {
                    this.canvasCapture?.close();
                } finally {
                    try {
                        for (const track of this.ownedTracks) track.stop();
                    } finally {
                        this.ownedTracks = [];
                        this.resolveEnded();
                    }
                }
            }
        }
    }
}
