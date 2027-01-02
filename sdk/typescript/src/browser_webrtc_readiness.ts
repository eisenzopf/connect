import { OperationWatch } from "./operation_watch.js";
import { ownsVideoTrack, paintPrivateElement } from "./browser_video_paint.js";
import { BrowserDeadline } from "./browser_deadline.js";
import { ConnectError } from "./errors.js";
import type { WebRtcDecodedReadiness } from "./browser_webrtc_replacement.js";
import type { WebRtcReceiveRoles, WebRtcReceiveRoleBinding } from "./browser_webrtc_receive_roles.js";

/** Internal, one-shot transfer between this peer's readiness and renderer. */
export interface WebRtcPreparedAudio {
    readonly context: AudioContext;
    readonly source: MediaStreamAudioSourceNode;
    readonly mutedGain: GainNode;
    readonly playout: HTMLAudioElement;
}
export interface WebRtcPreparedVideo {
    readonly element: HTMLVideoElement;
    readonly presentedFloor: number;
}
export interface WebRtcPreparedDecoder {
    canTakeVideo(track: MediaStreamTrack): boolean;
    takeVideo(track: MediaStreamTrack): WebRtcPreparedVideo | undefined;
    takeAudio(track: MediaStreamTrack): WebRtcPreparedAudio | undefined;
    release(): Promise<void>;
}

/** Readiness comes from this new RTC receiver's decoded PCM and video output.
 * ICE, DTLS, RTP counters, and an SDP answer cannot satisfy it on their own.
 * The private outputs remain muted; an application owns audible rendering. */
export async function observeWebRtcDecodedReadiness(
    peer: RTCPeerConnection,
    audio: { id: string; track: MediaStreamTrack },
    video: { id: string; track: MediaStreamTrack } | undefined,
    budget: BrowserDeadline,
    signal: AbortSignal,
    trackTask: <T>(work: Promise<T>, cleanup?: boolean) => Promise<T>,
    retainMutedDecoderSinks?: (decoder: WebRtcPreparedDecoder) => void,
    roleOwner?: WebRtcReceiveRoles,
): Promise<WebRtcDecodedReadiness> {
    // Fixed categories only. Never attach peer, credential or media details.
    const unsupported = (reason:
        | "capability" | "initial-binding" | "changed-binding" | "sample-rate"
        | "pcm-callback" | "video-callback" | "element-state" | "paint-callback"
        | "presentation" | "stats-binding" | "public-input" | "audio-mid"
    ) => new ConnectError("unsupported-media-profile", `WebRTC private readiness ${reason}`);
    if (
        typeof AudioContext !== "function" ||
        typeof AudioWorkletNode !== "function" ||
        audio.track.kind !== "audio" ||
        (video && video.track.kind !== "video")
    )
        throw unsupported("capability");
    let originalRoles: readonly [Readonly<WebRtcReceiveRoleBinding>,Readonly<WebRtcReceiveRoleBinding>] | undefined;
    if (roleOwner) {
        const a=roleOwner.binding("audio"),v=roleOwner.binding("preview");
        if (!a || !v || !video || a.streamId!==audio.id || a.track!==audio.track || v.streamId!==video.id || v.track!==video.track)
            throw unsupported("initial-binding");
        originalRoles=[a,v];
    }
    const checkRoles=()=>{
        if (!roleOwner || !originalRoles) return;
        const actual=peer.getTransceivers();
        for (const [index,role] of (["audio","preview"] as const).entries()) {
            const current=roleOwner.binding(role),original=originalRoles[index];
            if (!current || current.mid!==original.mid || current.receiver!==original.receiver || current.transceiver!==original.transceiver ||
                current.track!==original.track || actual.filter(tx=>tx===current.transceiver).length!==1 ||
                current.transceiver.receiver!==current.receiver || current.receiver.track!==current.track)
                throw unsupported("changed-binding");
        }
    };
    checkRoles();
    let context: AudioContext | undefined,
        source: MediaStreamAudioSourceNode | undefined,
        worklet: AudioWorkletNode | undefined,
        gain: GainNode | undefined,
        playout: HTMLAudioElement | undefined,
        picture: HTMLVideoElement | undefined,
        stream: MediaStream | undefined,
        frameCallback: number | undefined,
        stopped = false,
        decoderSinksStopped = false,
        decoderSinksRetained = false,
        audioAdopted = false,
        videoAdopted = false,
        sampleCount = 0,
        frameCount = 0,
        paintedFrames = 0,
        presented = 0,
        failed: Error | undefined;
    // A local wake is retained across an in-flight stats read. It never
    // supplies sample credit or changes the negotiated receiver identities.
    const output = new OperationWatch(() => {});
    const changed = () => output.notify();
    const run = <T,>(work: () => Promise<T>) =>
        budget.run(() => trackTask(work()), signal);
    const check = () => {
        if (failed) throw failed;
        if (
            signal.aborted ||
            stopped ||
            audio.track.readyState !== "live" ||
            (video && video.track.readyState !== "live") ||
            (video && picture && (!stream || !ownsVideoTrack(picture, stream, video.track))) ||
            ["closed", "failed"].includes(peer.connectionState)
        )
            throw new ConnectError(
                "closed",
                "Replacement decoder owner retired",
            );
    };
    // This lease transfers only this exact peer's muted decoded graph once.
    // The renderer owns adopted outputs; release owns only outputs left here.
    const releaseDecoderSinks = async () => {
        if (decoderSinksStopped) return;
        decoderSinksStopped = true;
        signal.removeEventListener("abort", cancelDecoderSinks);
        const originalPicture = picture;
        const elements = [picture, playout];
        picture = undefined;
        stream = undefined;
        playout = undefined;
        let failure: { error: unknown } | undefined;
        if (originalPicture && frameCallback !== undefined) {
            try {
                originalPicture.cancelVideoFrameCallback(frameCallback);
            } catch (error) {
                failure ??= { error };
            }
        }
        frameCallback = undefined;
        for (const element of elements) {
            if (!element) continue;
            try {
                element.pause();
            } catch (error) {
                failure ??= { error };
            }
            try {
                element.srcObject = null;
            } catch (error) {
                failure ??= { error };
            }
        }
        source?.disconnect();
        gain?.disconnect();
        source = undefined;
        gain = undefined;
        const originalContext = context;
        context = undefined;
        if (originalContext) {
            try {
                await trackTask(originalContext.close(), true);
            } catch (error) {
                failure ??= { error };
            }
        }
        if (failure) throw failure.error;
    };
    const cancelDecoderSinks = () => {
        void trackTask(releaseDecoderSinks(), true).catch(() => {});
    };
    const cleanObservation = async () => {
        if (stopped) return;
        stopped = true;
        // A retained picture keeps its original presentation high-water current
        // until public ownership takes it. Only decoded-readiness counting stops.
        if (!decoderSinksRetained) {
            if (picture && frameCallback !== undefined)
                picture.cancelVideoFrameCallback(frameCallback);
            frameCallback = undefined;
        }
        if (worklet) {
            worklet.port.onmessage = null;
            worklet.port.postMessage({ type: "stop" });
            worklet.port.close();
            worklet.disconnect();
        }
        if (worklet) source?.disconnect(worklet);
        worklet = undefined;
    };
    const canTakeVideo = (track: MediaStreamTrack): boolean =>
        !videoAdopted && !decoderSinksStopped && !signal.aborted && !failed &&
        !!video && track === video.track && track.readyState === "live" &&
        !["closed", "failed"].includes(peer.connectionState) &&
        !!picture && !!stream && ownsVideoTrack(picture, stream, track) &&
        paintedFrames > 0 && Number.isSafeInteger(presented) && presented > 0;
    const decoder: WebRtcPreparedDecoder = Object.freeze({
        canTakeVideo,
        takeVideo(track: MediaStreamTrack): WebRtcPreparedVideo | undefined {
            if (!canTakeVideo(track)) return undefined;
            // Same element and its CURRENT presentation floor transfer once.
            // A queued private callback observes videoAdopted before rearming.
            const element = picture!;
            // If native callback cancellation throws, this lease still owns
            // the element and its release path must detach it before failing.
            if (frameCallback !== undefined) element.cancelVideoFrameCallback(frameCallback);
            frameCallback = undefined;
            videoAdopted = true;
            picture = undefined;
            stream = undefined;
            if (audioAdopted) signal.removeEventListener("abort", cancelDecoderSinks);
            return Object.freeze({element, presentedFloor: presented});
        },
        takeAudio(track: MediaStreamTrack): WebRtcPreparedAudio | undefined {
            if (
                audioAdopted ||
                decoderSinksStopped ||
                signal.aborted ||
                track !== audio.track ||
                track.readyState !== "live" ||
                ["closed", "failed"].includes(peer.connectionState) ||
                !context ||
                !source ||
                !gain ||
                !playout
            )
                return undefined;
            // No await can interleave cancellation between transfer and the
            // renderer's local assignment. The old signal no longer owns it.
            if (!video || videoAdopted) signal.removeEventListener("abort", cancelDecoderSinks);
            const output = Object.freeze({
                context,
                source,
                mutedGain: gain,
                playout,
            });
            audioAdopted = true;
            context = undefined;
            source = undefined;
            gain = undefined;
            playout = undefined;
            return output;
        },
        release: releaseDecoderSinks,
    });
    try {
        check();
        audio.track.addEventListener?.("ended", changed);
        video?.track.addEventListener?.("ended", changed);
        peer.addEventListener?.("connectionstatechange", changed);
        context = new AudioContext({
            sampleRate: 48000,
            latencyHint: "interactive",
        });
        if (context.sampleRate !== 48000) throw unsupported("sample-rate");
        await run(() =>
            context!.audioWorklet.addModule(
                new URL("./browser_audio_worklet.js", import.meta.url),
            ),
        );
        check();
        worklet = new AudioWorkletNode(context, "connect-pcm-48k", {
            channelCount: 1,
            channelCountMode: "explicit",
            numberOfInputs: 1,
            numberOfOutputs: 1,
            outputChannelCount: [1],
        });
        worklet.port.onmessage = (event: MessageEvent) => {
            if (stopped) return;
            const data = event.data;
            try {
                if (
                    data?.epoch !== 0 ||
                    !(data.samples instanceof Float32Array) ||
                    data.samples.length !== 960 ||
                    !Number.isSafeInteger(data.timestampUs) ||
                    data.samples.some(
                        (sample: number) => !Number.isFinite(sample),
                    )
                )
                    throw new ConnectError(
                        "media",
                        "Invalid decoded replacement PCM observation",
                    );
                sampleCount += data.samples.length;
            } catch (error) {
                failed = error instanceof Error ? error : unsupported("pcm-callback");
            } finally {
                if (failed || !video || frameCount) changed();
                if (!stopped)
                    worklet?.port.postMessage({
                        type: "credit",
                        epoch: data?.epoch,
                    });
            }
        };
        source = context.createMediaStreamSource(
            new MediaStream([audio.track]),
        );
        gain = context.createGain();
        gain.gain.value = 0;
        source.connect(worklet);
        // Keep this exact source graph advancing while observation is removed
        // and before the renderer transfers it to its own public output gain.
        source.connect(gain);
        worklet.connect(gain);
        gain.connect(context.destination);
        playout = document.createElement("audio");
        playout.muted = true;
        playout.srcObject = new MediaStream([audio.track]);
        await run(() => context!.resume());
        await run(() => playout!.play());
        if (video) {
            picture = document.createElement("video");
            if (typeof picture.requestVideoFrameCallback !== "function")
                throw unsupported("video-callback");
            picture.muted = true;
            picture.playsInline = true;
            const originalStream = new MediaStream([video.track]);
            stream = originalStream;
            picture.srcObject = originalStream;
            const originalPicture = picture;
            const originalTrack = video.track;
            const assertCurrent = () => {
                if (signal.aborted) throw new ConnectError("cancelled", "Private video paint cancelled");
                check();
                checkRoles();
                budget.remaining();
                if (video.track !== originalTrack || originalPicture.error != null)
                    throw unsupported("element-state");
            };
            const decoded: VideoFrameRequestCallback = (_now, metadata) => {
                if (decoderSinksStopped || videoAdopted || picture !== originalPicture) return;
                if (
                    Number.isSafeInteger(metadata.width) && metadata.width > 0 &&
                    Number.isSafeInteger(metadata.height) && metadata.height > 0 &&
                    Number.isFinite(metadata.mediaTime) &&
                    Number.isSafeInteger(metadata.presentedFrames) &&
                    metadata.presentedFrames > presented
                ) {
                    if (!stopped) {
                        if (!paintedFrames) {
                            try {
                                assertCurrent();
                                const {readyState, videoWidth, videoHeight} = originalPicture;
                                if (!Number.isSafeInteger(readyState) || readyState < 0 || readyState > 4 ||
                                    !Number.isSafeInteger(videoWidth) || videoWidth < 0 ||
                                    !Number.isSafeInteger(videoHeight) || videoHeight < 0)
                                    throw unsupported("element-state");
                                // A decoded callback can precede usable pixels on this
                                // very element. Require a newer presentation, without
                                // crediting this one or restarting the original wait.
                                if (readyState < 2 || videoWidth === 0 || videoHeight === 0) {
                                    presented = metadata.presentedFrames;
                                    frameCallback = originalPicture.requestVideoFrameCallback(decoded);
                                    return;
                                }
                                paintPrivateElement(originalPicture, originalStream, originalTrack, assertCurrent);
                                paintedFrames++;
                            } catch (error) {
                                failed = error instanceof Error ? error : unsupported("paint-callback");
                                changed();
                                return;
                            }
                        }
                        frameCount++;
                        if (sampleCount) changed();
                    }
                    presented = metadata.presentedFrames;
                } else if (stopped) {
                    // An unknown private presentation cannot supply a current
                    // floor later. Never substitute readiness's older counter.
                    failed = unsupported("presentation");
                    return;
                }
                frameCallback = originalPicture.requestVideoFrameCallback(decoded);
            };
            frameCallback = originalPicture.requestVideoFrameCallback(decoded);
            await run(() => picture!.play());
        }
        for (;;) {
            check();
            checkRoles();
            const wake = await output.waitForChange(budget.remaining(), signal);
            if (wake === "cancelled")
                throw new ConnectError("cancelled", "Browser wait cancelled");
            if (wake === "deadline")
                throw new ConnectError("timeout", "WebRTC participation timed out");
            check();
            checkRoles();
            if (!sampleCount || (video && !frameCount)) continue;
            // Coalesce callbacks already reflected in these counters. Any
            // output during the asynchronous read stays latched for retry.
            output.take();
            const report = await run(() => peer.getStats());
            check();
            checkRoles();
            const actualRoles=originalRoles?peer.getTransceivers():undefined;
            let decodedAudio = 0,
                decodedVideo = 0,
                decodedKeyframes: number | null = null;
            report.forEach((value) => {
                if (value.type !== "inbound-rtp" || value.isRemote === true)
                    return;
                const kind = value.kind ?? value.mediaType;
                if (originalRoles && actualRoles) {
                    const matches=actualRoles.filter(tx=>tx.mid===value.mid);
                    if (typeof value.mid!=="string" || matches.length!==1 || matches[0].receiver.track.kind!==kind ||
                        (value.trackIdentifier!==undefined && value.trackIdentifier!==matches[0].receiver.track.id))
                        throw unsupported("stats-binding");
                    if (kind==="video" && value.mid!==originalRoles[1].mid) {
                        // This B is explicitly never-fed before private A/audio
                        // readiness. Another receiver's counters never prove A.
                        if ((Number.isFinite(value.framesDecoded)&&value.framesDecoded>0) ||
                            (Number.isFinite(value.packetsReceived)&&value.packetsReceived>0)) throw unsupported("public-input");
                        return;
                    }
                    if (kind==="audio" && value.mid!==originalRoles[0].mid) throw unsupported("audio-mid");
                }
                if (
                    kind === "audio" &&
                    (!value.trackIdentifier ||
                        value.trackIdentifier === audio.track.id) &&
                    Number.isSafeInteger(value.totalSamplesReceived) &&
                    Number.isSafeInteger(value.concealedSamples)
                )
                    decodedAudio += Math.max(
                        0,
                        value.totalSamplesReceived - value.concealedSamples,
                    );
                if (
                    video &&
                    kind === "video" &&
                    (!value.trackIdentifier ||
                        value.trackIdentifier === video.track.id)
                ) {
                    if (Number.isSafeInteger(value.framesDecoded))
                        decodedVideo += value.framesDecoded;
                    if (Number.isSafeInteger(value.keyFramesDecoded))
                        decodedKeyframes =
                            (decodedKeyframes ?? 0) + value.keyFramesDecoded;
                }
            });
            if (
                sampleCount >= 960 &&
                decodedAudio >= 960 &&
                (!video ||
                    (frameCount > 0 && paintedFrames > 0 &&
                        (decodedKeyframes === null ||
                            (decodedKeyframes > 0 &&
                                decodedKeyframes <=
                                    (decodedVideo > 0
                                        ? decodedVideo
                                        : frameCount)))))
            ) {
                if (retainMutedDecoderSinks) {
                    check();
                    signal.addEventListener("abort", cancelDecoderSinks, {
                        once: true,
                    });
                    retainMutedDecoderSinks(decoder);
                    check();
                    decoderSinksRetained = true;
                }
                return Object.freeze({
                    audio: Object.freeze({
                        stream_id: audio.id,
                        decoded_samples: Math.min(sampleCount, decodedAudio),
                    }),
                    video: video
                        ? Object.freeze({
                              stream_id: video.id,
                              decoded_frames:
                                  decodedVideo > 0 ? decodedVideo : frameCount,
                              painted_frames: paintedFrames,
                              decoded_keyframes: decodedKeyframes,
                              decoder_startup:
                                  "fresh-peer-first-decoded-frame" as const,
                          })
                        : null,
                });
            }
        }
    } finally {
        output.close();
        audio.track.removeEventListener?.("ended", changed);
        video?.track.removeEventListener?.("ended", changed);
        peer.removeEventListener?.("connectionstatechange", changed);
        // Observation detaches immediately. The native owner retains the muted
        // decoded graph through public startup and joins late cleanup without
        // extending the caller's original deadline.
        void trackTask(cleanObservation(), true).catch(() => {});
        if (!decoderSinksRetained) cancelDecoderSinks();
    }
}
