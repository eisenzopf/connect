import { ownsVideoTrack, paintPrivateElement } from "./browser_video_paint.js";
import { OperationWatch } from "./operation_watch.js";
import { postCutRtpEligible } from "./browser_webrtc_public_video_bridge.js";
import { ConnectError } from "./errors.js";
const preCutAttempts = new WeakMap();
/** Attach the SAME hidden B before private A/audio Ready. No decode/public
 * evidence is fabricated by attachment and the element is never appended. */
export function prearmWebRtcPublicVideoBridge(owner, peer, roles, budget, signal, trackTask) {
    try {
        owner.check();
        if (!owner.bridgeEnabled() || !owner.exactLocalPeer(peer))
            throw changed();
        const previous = preCutAttempts.get(owner);
        if (previous) {
            if (previous.peer.deref() !== peer || previous.roles.deref() !== roles || previous.signal.deref() !== signal || previous.budget !== budget)
                throw changed();
            return previous.promise;
        }
        const phase = owner.negotiated();
        let resolve, reject;
        const promise = new Promise((yes, no) => { resolve = yes; reject = no; });
        preCutAttempts.set(owner, { peer: new WeakRef(peer), roles: new WeakRef(roles), signal: new WeakRef(signal), budget, promise });
        void new OriginalVideoObservation(owner, peer, roles, phase, budget, signal, trackTask, true).prearm().then(resolve, reject);
        return promise;
    }
    catch (error) {
        return Promise.reject(error);
    }
}
const attempts = new WeakMap();
const unsupported = () => new ConnectError("unsupported-media-profile", "Original reserved B decoded observation is unavailable");
const changed = () => new ConnectError("protocol", "Original reserved B receiver binding changed");
const nonnegative = (value) => Number.isSafeInteger(value) && Number(value) >= 0;
/** One original B observation, reached only after the owning workflow observes
 * the original signed cut-bound-post-f phase and its exact native role. */
export function observeWebRtcPublicVideoReadiness(owner, peer, roles, budget, signal, trackTask) {
    try {
        owner.check();
        if (owner.bridgeEnabled())
            throw unsupported(); // never attach a second post-F decoder for prearmed B
        const previous = attempts.get(owner);
        if (previous) {
            if (previous.peer.deref() !== peer || previous.roles.deref() !== roles || previous.signal.deref() !== signal || previous.budget !== budget || !owner.accepts(previous.phase))
                throw changed();
            return previous.promise;
        }
        const phase = owner.cutBound();
        if (!owner.exactLocalPeer(peer))
            throw changed();
        const observation = new OriginalVideoObservation(owner, peer, roles, phase, budget, signal, trackTask);
        let resolve, reject;
        const promise = new Promise((yes, no) => { resolve = yes; reject = no; });
        // Reserve this SAME attempt before any native getter/play callback can
        // reenter. Even failure/release retains a tombstone, never a new lease.
        attempts.set(owner, { peer: new WeakRef(peer), roles: new WeakRef(roles), signal: new WeakRef(signal), budget, phase, promise });
        void promise.catch(() => { });
        void observation.start().then(resolve, reject);
        return promise;
    }
    catch (error) {
        return Promise.reject(error);
    }
}
class OriginalVideoObservation {
    owner;
    peer;
    roles;
    phase;
    budget;
    signal;
    trackTask;
    preCut;
    picture;
    stream;
    callback;
    original;
    marker;
    // Numeric metadata only: retain the first callback and bounded recent B
    // callbacks. No pixels, decoder reset or public presentation is retained.
    preCutRtp = [];
    bridgeFrame;
    output = new OperationWatch(() => { });
    peerChanged = () => {
        if (this.peer && ["closed", "failed"].includes(this.peer.connectionState))
            this.stopFromOwner();
    };
    bridgePromise;
    postCutPromise;
    witness;
    failure;
    stopped = false;
    adopted = false;
    presented = 0;
    rtpOutput;
    frameCount = 0;
    paintedFrames = 0;
    detachOwner;
    constructor(owner, peer, roles, phase, budget, signal, trackTask, preCut = false) {
        this.owner = owner;
        this.peer = peer;
        this.roles = roles;
        this.phase = phase;
        this.budget = budget;
        this.signal = signal;
        this.trackTask = trackTask;
        this.preCut = preCut;
    }
    get readiness() {
        if (!this.marker)
            throw new ConnectError("conflict", "Original B has not decoded a current frame");
        return this.marker;
    }
    lastDecodedRtpOutput() {
        this.assertCurrent();
        return this.rtpOutput;
    }
    assertCurrent() {
        if (!this.marker || this.adopted || !this.picture)
            throw changed();
        this.check();
        if (this.witness && !postCutRtpEligible(this.witness, this.rtpOutput))
            throw changed();
    }
    check() {
        if (this.failure)
            throw this.failure;
        if (this.signal?.aborted)
            throw new ConnectError("cancelled", "Original reserved B observation cancelled");
        if (this.stopped || !this.owner || !this.peer || !this.roles || !(this.preCut ? this.owner.acceptsPreCutBinding(this.phase) : this.owner.accepts(this.phase)) || !this.owner.exactLocalPeer(this.peer) || ["closed", "failed"].includes(this.peer.connectionState))
            throw new ConnectError("closed", "Original reserved B owner retired");
        this.owner.check();
        // The original deadline also owns the retained, unadopted picture.
        // Resolving readiness never creates a new activation/transfer budget.
        try {
            this.budget.remaining();
        }
        catch (error) {
            this.failure = error instanceof Error ? error : unsupported();
            this.stopFromOwner();
            throw error;
        }
        const current = this.roles.binding("public");
        if (!current || current.streamId !== this.phase.binding.stream_id || current.mid !== this.phase.binding.mid || current.track.kind !== "video" || current.track.readyState !== "live" || (this.original && (current.transceiver !== this.original.transceiver || current.receiver !== this.original.receiver || current.track !== this.original.track)))
            throw changed();
        this.original ??= current;
        if (typeof current.receiver.getStats !== "function")
            throw unsupported();
        if (this.picture) {
            if (!this.stream || !ownsVideoTrack(this.picture, this.stream, current.track) ||
                current.receiver.track !== current.track)
                throw changed();
        }
    }
    run(work) {
        this.check();
        const track = this.trackTask;
        return this.budget.run(() => track(work()), this.signal);
    }
    stopFromOwner = () => {
        this.failure ??= new ConnectError("closed", "Original reserved B phase retired");
        const track = this.trackTask;
        const work = this.release();
        if (track)
            void track(work, true).catch(() => { });
        else
            void work.catch(() => { });
    };
    cancel = () => {
        this.failure ??= new ConnectError("cancelled", "Original reserved B observation cancelled");
        const track = this.trackTask;
        const work = this.release();
        if (track)
            void track(work, true).catch(() => { });
        else
            void work.catch(() => { });
    };
    frame = (_now, metadata) => {
        if (this.stopped || this.adopted || !this.picture)
            return;
        try {
            this.check();
            if (Number.isSafeInteger(metadata.width) && metadata.width > 0 &&
                Number.isSafeInteger(metadata.height) && metadata.height > 0 &&
                Number.isFinite(metadata.mediaTime) && Number.isSafeInteger(metadata.presentedFrames) &&
                metadata.presentedFrames > this.presented) {
                this.presented = metadata.presentedFrames;
                // VideoFrameCallbackMetadata.rtpTimestamp is optional across
                // engines. The release profile MUST fail closed when absent;
                // mediaTime/presentedFrames are not RTP timestamp substitutes.
                const rtpTimestamp = metadata.rtpTimestamp;
                this.rtpOutput = Number.isSafeInteger(rtpTimestamp) && Number(rtpTimestamp) >= 0 && Number(rtpTimestamp) <= 0xffffffff
                    ? Object.freeze({ rtpTimestamp: rtpTimestamp, presentedFrames: this.presented }) : undefined;
                if (this.preCut && this.rtpOutput) {
                    if (!this.preCutRtp.some(value => value.rtpTimestamp === this.rtpOutput.rtpTimestamp)) {
                        if (this.preCutRtp.length === 64)
                            this.preCutRtp.splice(1, 1);
                        this.preCutRtp.push(this.rtpOutput);
                    }
                }
                if (!this.marker) {
                    // A retained pre-cut callback cannot prove readiness. Only
                    // a new draw on the warm element inside an eligible rVFC can.
                    if (!this.preCut && !this.paintedFrames &&
                        (!this.witness || postCutRtpEligible(this.witness, this.rtpOutput))) {
                        paintPrivateElement(this.picture, this.stream, this.original.track, () => this.check());
                        this.paintedFrames++;
                    }
                    this.frameCount++;
                    this.output.notify();
                }
                this.bridgeFrame?.abort();
            }
            else if (this.presented > 0)
                throw new ConnectError("media", "Original B presentation counter became unavailable");
            this.callback = this.picture.requestVideoFrameCallback(this.frame);
        }
        catch (error) {
            this.failure = error instanceof Error ? error : unsupported();
            this.stopFromOwner();
        }
    };
    decoded(report) {
        // A newly negotiated receiver can publish an inbound stats row before
        // it has decoded anything or attached the selected codec report.
        if (!this.frameCount)
            return undefined;
        const expected = this.phase.binding, original = this.original;
        const rows = [];
        let pendingCodec = false;
        if (typeof report.forEach !== "function" || typeof report.get !== "function")
            throw unsupported();
        report.forEach((value) => {
            if (value.type !== "inbound-rtp" || value.isRemote === true || (value.kind ?? value.mediaType) !== "video")
                return;
            if ((value.trackIdentifier !== undefined && value.trackIdentifier !== original.track.id) || (value.mid !== undefined && value.mid !== original.mid) || !nonnegative(value.ssrc) || value.ssrc > 0xffffffff)
                throw changed();
            if (value.codecId === undefined || value.codecId === "") {
                pendingCodec = true;
                return;
            }
            if (typeof value.codecId !== "string")
                throw changed();
            const codec = report.get(value.codecId);
            if (!codec) {
                pendingCodec = true;
                return;
            }
            if (codec.type !== "codec" || typeof codec.mimeType !== "string")
                throw changed();
            if (codec.id !== undefined && codec.id !== value.codecId)
                throw changed();
            if (value.ssrc !== expected.primary_ssrc) {
                if (codec.mimeType.toLowerCase() !== "video/rtx")
                    throw changed();
                return;
            }
            if (rows.length || codec.mimeType.toLowerCase() !== "video/vp8" || codec.clockRate !== expected.clock_rate_hz || codec.payloadType !== expected.payload_type)
                throw changed();
            rows.push(value);
        });
        if (!rows.length || pendingCodec)
            return undefined;
        const row = rows[0];
        if (row.framesDecoded !== undefined && !nonnegative(row.framesDecoded))
            throw changed();
        if (row.keyFramesDecoded !== undefined && !nonnegative(row.keyFramesDecoded))
            throw changed();
        const frames = typeof row.framesDecoded === "number" && row.framesDecoded > 0 ? row.framesDecoded : this.frameCount;
        const keys = row.keyFramesDecoded === undefined ? null : row.keyFramesDecoded;
        if (keys !== null && (keys < 1 || keys > frames))
            return undefined;
        return { frames, keys };
    }
    async attach(waitForPlay = true) {
        if (this.picture)
            return;
        this.check();
        if (typeof document === "undefined" || typeof MediaStream !== "function")
            throw unsupported();
        this.detachOwner = this.owner.onRetire(this.stopFromOwner);
        this.original.track.addEventListener?.("ended", this.stopFromOwner);
        this.peer.addEventListener?.("connectionstatechange", this.peerChanged);
        this.signal.addEventListener("abort", this.cancel, { once: true });
        this.picture = document.createElement("video");
        if (typeof this.picture.requestVideoFrameCallback !== "function" || typeof this.picture.cancelVideoFrameCallback !== "function")
            throw unsupported();
        this.picture.muted = true;
        this.picture.playsInline = true;
        this.stream = new MediaStream([this.original.track]);
        this.picture.srcObject = this.stream;
        this.callback = this.picture.requestVideoFrameCallback(this.frame);
        const playing = this.run(() => this.picture.play());
        if (waitForPlay)
            await playing;
        else
            void playing.catch(error => {
                if (this.stopped || this.adopted)
                    return;
                this.failure = error instanceof Error ? error : unsupported();
                this.stopFromOwner();
            });
    }
    async prearm() {
        try {
            await this.attach(false);
            return this;
        }
        catch (error) {
            const task = this.trackTask, cleanup = this.release();
            if (task)
                void task(cleanup, true).catch(() => { });
            else
                void cleanup.catch(() => { });
            throw error;
        }
    }
    assertPreCutCurrent() { if (!this.preCut || !this.picture)
        throw changed(); this.check(); }
    bridgeReady(feeding, readKeyframes, moved) {
        if (this.bridgePromise)
            return this.bridgePromise;
        let resolve, reject;
        const promise = new Promise((yes, no) => { resolve = yes; reject = no; });
        this.bridgePromise = promise;
        void (async () => {
            if (!this.preCut || !this.owner?.acceptsBridgeFeeding(feeding))
                throw changed();
            // The physical watch was armed before the first read. A new local
            // frame can satisfy retained evidence but never triggers a status read.
            let retained;
            let refresh = true;
            const expires = feeding.bridge_readiness.expires_at * 1000;
            for (;;) {
                this.check();
                if (Date.now() >= expires)
                    throw new ConnectError("timeout", "Original B bridge challenge expired");
                if (refresh) {
                    retained = await this.run(readKeyframes);
                    this.check();
                    refresh = false;
                }
                const decoded = this.preCutRtp.find(value => retained?.includes(value.rtpTimestamp));
                if (decoded) {
                    const before = this.presented;
                    const report = await this.run(() => this.original.receiver.getStats());
                    this.check();
                    const output = this.decoded(report);
                    if (output) {
                        if (Date.now() >= expires)
                            throw new ConnectError("timeout", "Original B bridge challenge expired");
                        const marker = Object.freeze({
                            profile: "connect-replacement-public-video-bridge-ready-v1",
                            operation_record_id: feeding.operation_record_id,
                            bridge_readiness: Object.freeze({ reservation_id: feeding.reservation_id, nonce: feeding.bridge_readiness.nonce, binding: feeding.binding, decoded_rtp_timestamp: decoded.rtpTimestamp, decoded_frames: output.frames, decoder_startup: "fresh-b-receiver-precut-keyframe" }),
                        });
                        this.owner.expectBridgeMarker(marker);
                        return marker;
                    }
                    if (before !== this.presented)
                        continue;
                }
                const frame = new AbortController();
                this.bridgeFrame = frame;
                try {
                    const wake = await moved.waitForChange(Math.min(this.budget.remaining(), expires - Date.now()), frame.signal);
                    this.check();
                    if (wake === "closed")
                        throw new ConnectError("closed", "Original B operation peer retired");
                    if (wake === "deadline")
                        throw new ConnectError("timeout", "Original B keyframe remains uncertain");
                    refresh = wake === "notice";
                }
                finally {
                    this.bridgeFrame = undefined;
                }
            }
        })().then(resolve, error => { this.failure = error instanceof Error ? error : unsupported(); this.stopFromOwner(); reject(error); });
        return promise;
    }
    postCut(witness) {
        if (this.postCutPromise) {
            if (this.witness !== witness)
                throw changed();
            return this.postCutPromise;
        }
        if (!this.preCut || !this.bridgePromise || !this.owner)
            throw changed();
        this.phase = this.owner.cutBound();
        this.witness = witness;
        this.preCut = false;
        this.preCutRtp.length = 0;
        this.postCutPromise = this.start();
        return this.postCutPromise;
    }
    async start() {
        try {
            await this.attach();
            for (;;) {
                this.check();
                // Take the current frame before inspecting the receiver. A
                // frame during the read is retained for another exact check.
                this.output.take();
                const painted = this.paintedFrames;
                const report = await this.run(() => this.original.receiver.getStats());
                this.check();
                const output = painted ? this.decoded(report) : undefined;
                if (output && painted <= output.frames &&
                    (!this.witness || postCutRtpEligible(this.witness, this.rtpOutput))) {
                    this.marker = Object.freeze({ profile: "connect-replacement-public-video-ready-v1",
                        operation_record_id: this.phase.operation_record_id,
                        public_video_readiness: Object.freeze({ reservation_id: this.phase.reservation_id,
                            source_cut_id: this.phase.source_cut_id, nonce: this.phase.public_readiness.nonce,
                            binding: this.phase.binding, decoded_frames: output.frames, painted_frames: painted,
                            decoded_keyframes: output.keys,
                            decoder_startup: "fresh-receiver-first-decoded-frame" }),
                    });
                    return this;
                }
                const wake = await this.output.waitForChange(this.budget.remaining(), this.signal);
                this.check();
                if (wake === "deadline")
                    throw new ConnectError("timeout", "Original B receiver readiness expired");
            }
        }
        catch (error) {
            const track = this.trackTask;
            const cleanup = this.release();
            if (track)
                void track(cleanup, true).catch(() => { });
            else
                void cleanup.catch(() => { });
            throw error;
        }
    }
    take(activated, track) {
        if (!this.marker || this.adopted || !this.owner?.activated(activated))
            return undefined;
        return this.transfer(track);
    }
    takePublished(phase, track, original, publication) {
        if (!this.marker || this.adopted || !this.owner?.accepts(phase))
            return undefined;
        original.reservedPublication(publication, phase);
        return this.transfer(track);
    }
    transfer(track) {
        this.assertCurrent();
        if (this.original.track !== track || !this.picture || this.presented < 1)
            return undefined;
        const element = this.picture;
        if (this.callback !== undefined)
            element.cancelVideoFrameCallback(this.callback);
        this.callback = undefined;
        this.adopted = true;
        this.picture = undefined;
        const output = Object.freeze({ element, presentedFloor: this.presented });
        void this.release().catch(() => { });
        return output;
    }
    release() {
        if (this.stopped)
            return Promise.resolve();
        this.stopped = true;
        this.bridgeFrame?.abort();
        this.output.close();
        this.original?.track.removeEventListener?.("ended", this.stopFromOwner);
        this.peer?.removeEventListener?.("connectionstatechange", this.peerChanged);
        this.detachOwner?.();
        this.detachOwner = undefined;
        this.signal?.removeEventListener("abort", this.cancel);
        const element = this.picture;
        this.picture = undefined;
        this.stream = undefined;
        let failure;
        if (element && this.callback !== undefined)
            try {
                element.cancelVideoFrameCallback(this.callback);
            }
            catch (error) {
                failure ??= error;
            }
        this.callback = undefined;
        if (element) {
            try {
                element.pause();
            }
            catch (error) {
                failure ??= error;
            }
            try {
                element.srcObject = null;
            }
            catch (error) {
                failure ??= error;
            }
        }
        this.peer = undefined;
        this.roles = undefined;
        this.original = undefined;
        this.rtpOutput = undefined;
        this.preCutRtp.length = 0;
        this.owner = undefined;
        this.signal = undefined;
        this.trackTask = undefined;
        return failure === undefined ? Promise.resolve() : Promise.reject(failure);
    }
}
