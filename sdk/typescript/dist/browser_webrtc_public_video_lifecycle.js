import { ReceiverVideoReleaseOwner } from "./browser_receiver_video_release.js";
import { bridgeCanonical, parseWebRtcReceiverPostCut, parseWebRtcPreCutKeyframes, receiverScope, requireWebRtcBridgeRelease } from "./browser_webrtc_public_video_bridge.js";
import { ConnectError } from "./errors.js";
import { until } from "./operation_watch.js";
import { jsonObject } from "./uctp_json.js";
import { recoverableReadinessFailure } from "./browser_webrtc_replacement.js";
import { WebRtcPublicVideoPhaseOwner } from "./browser_webrtc_public_video_phase.js";
import { observeWebRtcPublicVideoReadiness, prearmWebRtcPublicVideoBridge } from "./browser_webrtc_public_video_readiness.js";
const invalid = () => new ConnectError("protocol", "Original reserved public video workflow changed");
const cancelled = () => new ConnectError("cancelled", "Original reserved public video wait cancelled");
class CompletedPublicVideo {
    releaseOwner;
    onPresented;
    picture;
    track;
    loan;
    floor;
    constructor(picture, track, releaseOwner, onPresented) {
        this.releaseOwner = releaseOwner;
        this.onPresented = onPresented;
        this.picture = picture;
        this.track = track;
        this.floor = picture.presentedFloor;
    }
    borrow(track) {
        if (!this.picture || !this.track || this.track !== track || track.readyState !== "live" || this.loan)
            throw invalid();
        const picture = this.picture, token = {};
        const released = this.releaseOwner?.borrow();
        this.loan = token;
        return Object.freeze({ element: picture.element, presentedFloor: this.floor,
            eligible: (metadata) => this.loan === token && (!released || released.eligibleRtp({ rtpTimestamp: metadata.rtpTimestamp, presentedFrames: metadata.presentedFrames })),
            presented: (value, rtpTimestamp) => {
                if (this.loan !== token || !Number.isSafeInteger(value) || value <= this.floor)
                    throw invalid();
                released?.presentedRtp({ rtpTimestamp: rtpTimestamp, presentedFrames: value });
                this.floor = value;
                const presented = this.onPresented;
                this.onPresented = undefined;
                presented?.();
            },
            release: () => { if (this.loan === token) {
                released?.release();
                this.loan = undefined;
            } }, });
    }
    release() {
        const picture = this.picture;
        this.picture = undefined;
        this.track = undefined;
        this.loan = undefined;
        this.releaseOwner?.close();
        this.releaseOwner = undefined;
        if (!picture)
            return Promise.resolve();
        let failure;
        try {
            picture.element.pause();
        }
        catch (error) {
            failure = error;
        }
        try {
            picture.element.srcObject = null;
        }
        catch (error) {
            failure ??= error;
        }
        return failure === undefined ? Promise.resolve() : Promise.reject(failure);
    }
}
/** One original reserved B workflow. Verified operation.get observations are
 * supplied by the same signaling owner; plain caller phase/options never enter
 * this state machine. It creates no server authority, source cut or media grant. */
export class BrowserWebRtcPublicVideoLifecycle {
    original;
    peer;
    roles;
    budget;
    trackTask;
    retire;
    phaseOwner;
    cancel = new AbortController();
    signal;
    moved;
    running;
    observation;
    prearmed;
    provisional;
    completed;
    audioHandoff;
    audioHandoffClosed = false;
    stopped = false;
    publicationUnavailable = false;
    publicationPhase;
    publishedRelease;
    stopPublications;
    stopReceipts;
    resolvePublication;
    rejectPublication;
    publication = new Promise((yes, no) => {
        this.resolvePublication = yes;
        this.rejectPublication = no;
    });
    constructor(original, peer, roles, scope, budget, signal, trackTask, retire) {
        this.original = original;
        this.peer = peer;
        this.roles = roles;
        this.budget = budget;
        this.trackTask = trackTask;
        this.retire = retire;
        const context = original.reservedContext();
        this.phaseOwner = new WebRtcPublicVideoPhaseOwner(context.root, scope, context.reservation, context.challenge.target_generation, context.challenge.nonce, context.bridgeOptIn);
        this.signal = AbortSignal.any([signal, this.cancel.signal]);
        this.moved = original.watch();
        void this.publication.catch(() => { });
        const stopPublications = original.onReservedPublication(value => {
            if (this.completed)
                this.assertActivated();
            else
                this.check();
            if (!this.publicationPhase)
                throw invalid();
            const raw = original.reservedPublication(value, this.publicationPhase);
            this.adopt(raw, this.publicationPhase, value);
        }, error => {
            this.rejectPublication(error);
            this.retire(error instanceof Error ? error : invalid());
            void this.trackTask(this.close(), true).catch(() => { });
        });
        // onEvent may synchronously deliver a bounded retained notification.
        // A refusal during registration still owns and removes this listener.
        if (this.stopped)
            stopPublications();
        else
            this.stopPublications = stopPublications;
    }
    check() {
        if (this.stopped || this.signal.aborted)
            throw cancelled();
        this.budget.remaining();
        this.phaseOwner.check();
        if (!this.peer || !this.roles || !this.phaseOwner.exactLocalPeer(this.peer) ||
            ["closed", "failed"].includes(this.peer.connectionState))
            throw invalid();
    }
    options() { this.check(); return { timeoutMs: Math.min(1000, Math.max(1, Math.floor(this.budget.remaining() / 2))), signal: this.signal }; }
    run(work) {
        this.check();
        return this.budget.run(() => this.trackTask(work()), this.signal);
    }
    async delay(most = Infinity) {
        await this.run(() => this.moved.next(Math.max(1, Math.min(most, this.budget.remaining()))));
    }
    async read() {
        const value = await this.run(() => this.original.reservedStatus(this.options()));
        this.check();
        if (["failed", "cancelled"].includes(String(value.state)))
            throw new ConnectError("refused", "Original reserved replacement did not complete");
        if (!["accepted", "preparing", "ready", "committing", "unknown", "interrupted", "completed"].includes(String(value.state)))
            throw invalid();
        return value;
    }
    reserveAudioHandoff() {
        this.check();
        if (!this.phaseOwner.bridgeEnabled() || this.audioHandoffClosed || this.audioHandoff)
            throw invalid();
        let authorize, acknowledge;
        let refuse, stop;
        const ready = new Promise((yes, no) => {
            authorize = yes;
            refuse = no;
        });
        const selected = new Promise((yes, no) => {
            acknowledge = yes;
            stop = no;
        });
        void ready.catch(() => { });
        void selected.catch(() => { });
        const fail = (error) => { refuse(error); stop(error); };
        this.audioHandoff = { ready, selected, authorize, acknowledge, fail };
        return Object.freeze({ ready, acknowledge, fail });
    }
    phase(value, required) {
        const raw = value.webrtc_public_video_phase;
        if (raw === undefined) {
            if (required || value.state === "completed" || value.receiver_video_pre_cut_keyframes !== undefined)
                throw invalid();
            return undefined;
        }
        if (!jsonObject(raw))
            throw invalid();
        const receipt = value.state === "completed" ? this.original.reservedCompleted(value) : undefined;
        const context = this.original.reservedContext();
        const phase = this.phaseOwner.observe(raw, { recordId: context.root.recordId, operationId: context.root.operationId,
            targetConnectionId: context.root.targetConnectionId, targetGeneration: context.challenge.target_generation, rootCompleted: receipt !== undefined });
        if (this.phaseOwner.bridgeEnabled())
            this.phaseOwner.observeBridge(value.webrtc_public_video_bridge);
        if (value.receiver_video_pre_cut_keyframes !== undefined) {
            if (!this.phaseOwner.bridgeEnabled() || value.state !== "preparing" || phase.phase !== "negotiated-never-fed" ||
                !this.phaseOwner.observeBridge(value.webrtc_public_video_bridge).feeding)
                throw invalid();
            parseWebRtcPreCutKeyframes(value.receiver_video_pre_cut_keyframes);
        }
        if (phase.phase === "discarded")
            throw new ConnectError("refused", "Original reserved public video was discarded");
        return phase;
    }
    complete(observePrivate, privateCurrent) {
        if (this.running)
            return this.running;
        let resolve, reject;
        const promise = new Promise((yes, no) => { resolve = yes; reject = no; });
        this.running = promise;
        void this.perform(observePrivate, privateCurrent).then(resolve, reject);
        return promise;
    }
    /** Refuse an unavailable lease before allocating or retiring a renderer. */
    assertPublicationAvailable() {
        if (this.publicationUnavailable || this.stopped)
            throw new ConnectError("unsupported-media-profile", "Reserved B has no original published decoded lease");
    }
    /** Resolves at the physical cut. It never settles the logical operation. */
    published() {
        if (this.signal.aborted)
            return Promise.reject(cancelled());
        this.assertPublicationAvailable();
        return this.publication;
    }
    adopt(raw, phase, publication) {
        if (this.provisional)
            requireWebRtcBridgeRelease(raw, this.provisional, this.original.reservedContext().root, phase);
        if (this.completed) {
            if (bridgeCanonical(raw) !== bridgeCanonical(this.publishedRelease))
                throw invalid();
            return;
        }
        this.check();
        if (!this.observation || !this.phaseOwner.accepts(phase))
            throw invalid();
        const peer = new WeakRef(this.peer), roles = new WeakRef(this.roles), binding = this.roles.binding("public");
        if (!binding)
            throw invalid();
        const track = new WeakRef(binding.track), receiver = new WeakRef(binding.receiver), owner = this.phaseOwner, mid = phase.binding.mid;
        const releaseOwner = new ReceiverVideoReleaseOwner(receiverScope(this.original.reservedContext().root, phase), { carrier: "webrtc-rtp", physical_writer_incarnation: phase.binding.physical_writer_incarnation, primary_ssrc: phase.binding.primary_ssrc }, () => {
            const p = peer.deref(), r = roles.deref()?.binding("public");
            return !!p && owner.exactLocalPeer(p) && !!r && r.track === track.deref() && r.receiver === receiver.deref() && r.mid === mid && r.track.readyState === "live" && !['closed', 'failed'].includes(p.connectionState);
        });
        const release = releaseOwner.observe(raw, { operationRecordId: phase.operation_record_id, operationId: phase.operation_id, targetConnectionId: phase.target_connection_id, releaseAuthorized: true });
        const picture = publication
            ? this.observation.takePublished(phase, binding.track, this.original, publication)
            : this.observation.take(phase, binding.track);
        if (!picture) {
            releaseOwner.close();
            throw invalid();
        }
        this.completed = new CompletedPublicVideo(picture, binding.track, releaseOwner, () => this.original.reportPresented());
        this.publishedRelease = release;
        this.observation = undefined;
        const { root, challenge } = this.original.reservedContext();
        this.resolvePublication(Object.freeze({ operationId: root.operationId, sourceConnectionId: root.sourceConnectionId,
            targetConnectionId: root.targetConnectionId, targetGeneration: challenge.target_generation, receiverVideoRelease: release }));
    }
    async perform(observePrivate, privateCurrent) {
        let terminal;
        try {
            let current, phase;
            for (;;) {
                try {
                    current = await this.read();
                }
                catch (error) {
                    if (!recoverableReadinessFailure(error))
                        throw error;
                    await this.delay();
                    continue;
                }
                phase = this.phase(current, false);
                if (phase) {
                    if (phase.phase !== "negotiated-never-fed")
                        throw invalid();
                    break;
                }
                await this.delay();
            }
            if (this.phaseOwner.bridgeEnabled())
                this.prearmed = await prearmWebRtcPublicVideoBridge(this.phaseOwner, this.peer, this.roles, this.budget, this.signal, this.trackTask);
            this.prearmed?.assertPreCutCurrent();
            const evidence = await this.run(observePrivate);
            this.check();
            this.prearmed?.assertPreCutCurrent();
            if (!privateCurrent())
                throw invalid();
            let attempts = 0, replay = false, next = 0;
            const sendPrivate = async (original) => {
                this.check();
                if (!privateCurrent())
                    throw invalid();
                attempts++;
                try {
                    await this.run(() => this.original.reservedPrivateReady(evidence, this.options(), original));
                    replay = false;
                }
                catch (error) {
                    if (!recoverableReadinessFailure(error))
                        throw error;
                    replay = true;
                    next = performance.now() + Math.min(1000, 50 * 2 ** (attempts - 1));
                }
            };
            await sendPrivate();
            let bridgeMarker, bridgeAttempts = 0, bridgeReplay = false, bridgeNext = 0;
            const sendBridge = async (original) => {
                this.check();
                bridgeAttempts++;
                try {
                    await this.run(() => this.original.reservedBridgeReady(bridgeMarker, this.options(), original));
                    bridgeReplay = false;
                }
                catch (error) {
                    if (!recoverableReadinessFailure(error))
                        throw error;
                    bridgeReplay = true;
                    bridgeNext = performance.now() + Math.min(1000, 50 * 2 ** (bridgeAttempts - 1));
                }
            };
            for (;;) {
                try {
                    current = await this.read();
                }
                catch (error) {
                    if (!recoverableReadinessFailure(error))
                        throw error;
                    await this.delay();
                    continue;
                }
                phase = this.phase(current, true);
                if (this.prearmed) {
                    const bridge = this.phaseOwner.observeBridge(current.webrtc_public_video_bridge);
                    if (bridge.feeding && !bridgeMarker) {
                        const feeding = bridge.feeding;
                        bridgeMarker = await this.prearmed.bridgeReady(feeding, async () => {
                            let status;
                            try {
                                status = await this.read();
                            }
                            catch (error) {
                                if (recoverableReadinessFailure(error))
                                    return undefined;
                                throw error;
                            }
                            const pending = this.phase(status, true);
                            const same = this.phaseOwner.observeBridge(status.webrtc_public_video_bridge);
                            if (pending.phase !== "negotiated-never-fed" || !same.feeding || bridgeCanonical(same.feeding) !== bridgeCanonical(feeding))
                                throw invalid();
                            return parseWebRtcPreCutKeyframes(status.receiver_video_pre_cut_keyframes);
                        }, this.moved);
                        await sendBridge();
                        // The bridge acknowledgement may itself have changed the
                        // phase. Re-read the original before waiting on later news.
                        continue;
                    }
                    if (bridgeReplay && bridgeAttempts < 8 && performance.now() >= bridgeNext && current.state === "preparing" && phase.phase === "negotiated-never-fed")
                        await sendBridge(current);
                    if (phase.phase === "cut-bound-post-f") {
                        if (!bridgeMarker || !bridge.decoded_ready || bridgeCanonical(bridgeMarker) !== bridgeCanonical(bridge.decoded_ready))
                            throw invalid();
                        const raw = this.original.reservedReceiverWitness(current, false);
                        if (raw !== undefined) {
                            this.provisional = parseWebRtcReceiverPostCut(raw, this.original.reservedContext().root, phase);
                            break;
                        }
                        await this.delay();
                        continue;
                    }
                }
                else if (phase.phase === "cut-bound-post-f")
                    break;
                if (phase.phase !== "negotiated-never-fed")
                    throw invalid();
                if (replay && attempts < 8 && performance.now() >= next && current.state === "preparing" && current.native_replacement_prepared === true)
                    await sendPrivate(current);
                else
                    await this.delay(Math.min(replay ? until(next) : Infinity, bridgeReplay ? until(bridgeNext) : Infinity));
            }
            this.observation = this.prearmed ? await this.prearmed.postCut(this.provisional) : await observeWebRtcPublicVideoReadiness(this.phaseOwner, this.peer, this.roles, this.budget, this.signal, this.trackTask);
            this.prearmed = undefined;
            this.check();
            const marker = this.observation.readiness;
            this.publicationPhase = phase;
            if (this.original.requiresPublicationReceipt) {
                const binding = this.roles.binding("public");
                if (!binding)
                    throw invalid();
                const current = () => {
                    if (this.stopped || this.signal.aborted || this.peer?.connectionState === "closed" || this.peer?.connectionState === "failed" ||
                        binding.track.readyState !== "live" || binding.receiver.track !== binding.track)
                        return false;
                    try {
                        return this.roles?.binding("public")?.track === binding.track;
                    }
                    catch {
                        return false;
                    }
                };
                const expires = performance.now() + this.budget.remaining();
                this.stopReceipts = await this.original.prepareReceipt(marker, binding.track, expires, current);
            }
            this.audioHandoffClosed = true;
            if (this.audioHandoff) {
                // The verified status binds the exact receiving peer to the
                // post-withdrawal B writer. Both peers still receive audio.
                // Wait for the successor's actual audio selection before Ready
                // permits the service to replace the original audio owner.
                if (!this.provisional || !privateCurrent())
                    throw invalid();
                this.observation.assertCurrent();
                const { root, challenge } = this.original.reservedContext();
                const handoff = this.audioHandoff;
                handoff.authorize(Object.freeze({
                    operationId: root.operationId,
                    sourceConnectionId: root.sourceConnectionId,
                    targetConnectionId: root.targetConnectionId,
                    targetGeneration: challenge.target_generation,
                }));
                await this.run(() => handoff.selected);
                this.check();
                this.observation.assertCurrent();
                this.audioHandoff = undefined;
            }
            attempts = 0;
            replay = false;
            next = 0;
            let decodedReady = false;
            const sendPublic = async (original) => {
                this.check();
                if (this.completed)
                    return;
                this.observation.assertCurrent();
                attempts++;
                try {
                    await this.run(() => this.original.reservedPublicReady(marker, this.options(), original));
                    replay = false;
                }
                catch (error) {
                    if (!recoverableReadinessFailure(error))
                        throw error;
                    replay = true;
                    next = performance.now() + Math.min(1000, 50 * 2 ** (attempts - 1));
                }
            };
            await sendPublic();
            for (;;) {
                try {
                    current = await this.read();
                }
                catch (error) {
                    if (!recoverableReadinessFailure(error))
                        throw error;
                    await this.delay();
                    continue;
                }
                phase = this.phase(current, true);
                if (this.provisional && phase.phase !== "activated") {
                    const raw = this.original.reservedReceiverWitness(current, false);
                    // Decoded-ready confirms the original cut via the signed
                    // phase. The initial coordinate may be omitted thereafter.
                    if (raw !== undefined && bridgeCanonical(parseWebRtcReceiverPostCut(raw, this.original.reservedContext().root, phase)) !== bridgeCanonical(this.provisional))
                        throw invalid();
                }
                if (phase.phase === "activated") {
                    if (current.state !== "completed")
                        throw invalid();
                    const receipt = this.original.reservedCompleted(current);
                    const raw = this.original.reservedReceiverWitness(current, true);
                    if (raw === undefined)
                        throw invalid();
                    this.adopt(raw, phase);
                    this.stopPublications?.();
                    this.stopPublications = undefined;
                    return receipt;
                }
                if (current.state === "completed")
                    throw invalid();
                if (phase.phase === "decoded-ready") {
                    decodedReady = true;
                    replay = false;
                }
                else if (phase.phase !== "cut-bound-post-f")
                    throw invalid();
                if (!decodedReady && replay && attempts < 8 && performance.now() >= next && current.state === "preparing" && current.native_replacement_prepared === true)
                    await sendPublic(current);
                else
                    await this.delay(replay ? until(next) : Infinity);
            }
        }
        catch (error) {
            terminal = error;
            this.rejectPublication(error);
            this.audioHandoff?.fail(error);
            this.audioHandoff = undefined;
            // An uncertain terminal read cannot withdraw an installed decoder.
            // Explicit refusal, protocol corruption and physical cancellation do.
            if (this.completed && !recoverableReadinessFailure(error)) {
                this.retire(error instanceof Error ? error : invalid());
                await this.close();
            }
            throw error;
        }
        finally {
            this.moved.close();
            if (!this.completed) {
                this.publicationUnavailable = true;
                this.stopPublications?.();
                this.stopPublications = undefined;
                const observation = this.observation ?? this.prearmed;
                this.observation = undefined;
                this.prearmed = undefined;
                this.phaseOwner.close();
                if (observation)
                    try {
                        await this.trackTask(observation.release(), true);
                    }
                    catch (error) {
                        if (terminal === undefined)
                            throw error;
                    }
                this.peer = undefined;
                this.roles = undefined;
            }
        }
    }
    /** No operation budget check after transfer: the exact physical publication
     * (or original Completed+Activated) was verified within the original cap. */
    assertActivated() {
        if (this.stopped || !this.completed)
            throw new ConnectError("unsupported-media-profile", "Reserved B has no original activated decoded lease");
        this.original.reservedContext();
    }
    borrow(track) {
        this.assertActivated();
        return this.completed.borrow(track);
    }
    close() {
        if (this.stopped)
            return Promise.resolve();
        this.stopped = true;
        this.cancel.abort();
        this.moved.close();
        this.phaseOwner.close();
        this.stopReceipts?.();
        this.stopReceipts = undefined;
        this.stopPublications?.();
        this.stopPublications = undefined;
        this.rejectPublication(cancelled());
        this.audioHandoff?.fail(cancelled());
        this.audioHandoff = undefined;
        const pending = this.observation ?? this.prearmed, completed = this.completed;
        this.observation = undefined;
        this.prearmed = undefined;
        this.completed = undefined;
        this.peer = undefined;
        this.roles = undefined;
        return Promise.all([pending?.release(), completed?.release()]).then(() => { });
    }
}
