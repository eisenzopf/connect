import { ReceiverVideoReleaseOwner, type ReceiverVideoReleaseLoan, type ReceiverVideoRelease } from "./browser_receiver_video_release.js";
import { bridgeCanonical, parseWebRtcReceiverPostCut, parseWebRtcPreCutKeyframes, receiverScope, requireWebRtcBridgeRelease, type WebRtcReceiverPostCut, type WebRtcBridgeReadyMarker } from "./browser_webrtc_public_video_bridge.js";
import { BrowserDeadline } from "./browser_deadline.js";
import type { BrowserReplacementReceipt } from "./browser_replacement.js";
import { ConnectError } from "./errors.js";
import { readReadinessStatus, ReadinessReplay } from "./browser_readiness_replay.js";
import type { OperationWatch } from "./operation_watch.js";
import { jsonObject, type JsonObject } from "./uctp_json.js";
import { BrowserWebRtcReplacement, recoverableReadinessFailure, type WebRtcDecodedReadiness } from "./browser_webrtc_replacement.js";
import { WebRtcPublicVideoPhaseOwner, type WebRtcPublicVideoPhase } from "./browser_webrtc_public_video_phase.js";
import { observeWebRtcPublicVideoReadiness, prearmWebRtcPublicVideoBridge, type WebRtcPreCutPublicVideo, type WebRtcPreparedPublicVideo } from "./browser_webrtc_public_video_readiness.js";
import { WebRtcReceiveRoles } from "./browser_webrtc_receive_roles.js";
import type { WebRtcReceiveReservationScope } from "./browser_webrtc_receive_reservation.js";
import type { WebRtcPreparedVideo } from "./browser_webrtc_readiness.js";

type TrackTask = <T>(work: Promise<T>, cleanup?: boolean) => Promise<T>;
const invalid = () => new ConnectError("protocol", "Original reserved public video workflow changed");
const cancelled = () => new ConnectError("cancelled", "Original reserved public video wait cancelled");

export interface WebRtcAudioHandoffSelection {
    readonly operationId: string;
    readonly sourceConnectionId: string;
    readonly targetConnectionId: string;
    readonly targetGeneration: number;
}

export interface WebRtcVideoHandoffSelection extends WebRtcAudioHandoffSelection {
    readonly receiverVideoRelease: Readonly<ReceiverVideoRelease>;
}

interface AudioHandoff {
    readonly ready: Promise<WebRtcAudioHandoffSelection>;
    readonly selected: Promise<void>;
    authorize(selection: WebRtcAudioHandoffSelection): void;
    acknowledge(): void;
    fail(error: unknown): void;
}

/** The same original warmed element is loaned to one renderer at a time. A
 * renderer close may pause it, but cannot detach/reset its decoder or replace
 * the original B track. Connection retirement owns its final release. */
export interface WebRtcPublicVideoLoan extends WebRtcPreparedVideo {
    eligible(metadata:VideoFrameCallbackMetadata):boolean;
    presented(value: number,rtpTimestamp?:number): void;
    release(): void;
}
class CompletedPublicVideo {
    private picture?: WebRtcPreparedVideo;
    private track?: MediaStreamTrack;
    private loan?: object;
    private floor: number;
    constructor(picture: WebRtcPreparedVideo, track: MediaStreamTrack,private releaseOwner?:ReceiverVideoReleaseOwner,private onPresented?:()=>void) {
        this.picture=picture;this.track=track;this.floor=picture.presentedFloor;
    }
    borrow(track: MediaStreamTrack): WebRtcPublicVideoLoan {
        if (!this.picture || !this.track || this.track!==track || track.readyState!=="live" || this.loan) throw invalid();
        const picture=this.picture,token={};const released=this.releaseOwner?.borrow();this.loan=token;
        return Object.freeze({element:picture.element,presentedFloor:this.floor,
            eligible:(metadata:VideoFrameCallbackMetadata)=>this.loan===token&&(!released||released.eligibleRtp({rtpTimestamp:(metadata as VideoFrameCallbackMetadata&{rtpTimestamp?:number}).rtpTimestamp!,presentedFrames:metadata.presentedFrames})),
            presented:(value:number,rtpTimestamp?:number)=>{
                if (this.loan!==token || !Number.isSafeInteger(value) || value<=this.floor) throw invalid();
                released?.presentedRtp({rtpTimestamp:rtpTimestamp!,presentedFrames:value});this.floor=value;
                const presented=this.onPresented;this.onPresented=undefined;presented?.();
            },
            release:()=>{if(this.loan===token){released?.release();this.loan=undefined;}},
        });
    }
    release(): Promise<void> {
        const picture=this.picture;this.picture=undefined;this.track=undefined;this.loan=undefined;this.releaseOwner?.close();this.releaseOwner=undefined;
        if (!picture) return Promise.resolve();
        let failure:unknown;
        try{picture.element.pause();}catch(error){failure=error;}
        try{picture.element.srcObject=null;}catch(error){failure??=error;}
        return failure===undefined?Promise.resolve():Promise.reject(failure);
    }
}

/** One original reserved B workflow. Verified operation.get observations are
 * supplied by the same signaling owner; plain caller phase/options never enter
 * this state machine. It creates no server authority, source cut or media grant. */
export class BrowserWebRtcPublicVideoLifecycle {
    private readonly phaseOwner: WebRtcPublicVideoPhaseOwner;
    private readonly cancel = new AbortController();
    private readonly signal: AbortSignal;
    private readonly moved: OperationWatch;
    private running?: Promise<BrowserReplacementReceipt>;
    private observation?: WebRtcPreparedPublicVideo;
    private prearmed?:WebRtcPreCutPublicVideo;
    private provisional?:Readonly<WebRtcReceiverPostCut>;
    private completed?: CompletedPublicVideo;
    private audioHandoff?: AudioHandoff;
    private audioHandoffClosed = false;
    private stopped=false;
    private publicationUnavailable = false;
    private publicationPhase?: Readonly<WebRtcPublicVideoPhase>;
    private publishedRelease?: Readonly<ReceiverVideoRelease>;
    private stopPublications?: () => void;
    private stopReceipts?: () => void;
    private resolvePublication!: (value: WebRtcVideoHandoffSelection) => void;
    private rejectPublication!: (error: unknown) => void;
    private readonly publication = new Promise<WebRtcVideoHandoffSelection>((yes, no) => {
        this.resolvePublication = yes; this.rejectPublication = no;
    });
    constructor(private readonly original: BrowserWebRtcReplacement,
        private peer: RTCPeerConnection | undefined,
        private roles: WebRtcReceiveRoles | undefined,
        scope: WebRtcReceiveReservationScope,
        private readonly budget: BrowserDeadline,
        signal: AbortSignal,
        private readonly trackTask: TrackTask,
        private readonly retire: (error: Error) => void) {
        const context=original.reservedContext();
        this.phaseOwner=new WebRtcPublicVideoPhaseOwner(context.root,scope,context.reservation,
            context.challenge.target_generation,context.challenge.nonce,context.bridgeOptIn);
        this.signal=AbortSignal.any([signal,this.cancel.signal]);
        this.moved=original.watch();
        void this.publication.catch(() => {});
        const stopPublications = original.onReservedPublication(value => {
            if (this.completed) this.assertActivated(); else this.check();
            if (!this.publicationPhase) throw invalid();
            const raw = original.reservedPublication(value, this.publicationPhase);
            this.adopt(raw, this.publicationPhase, value);
        }, error => {
            this.rejectPublication(error);
            this.retire(error instanceof Error ? error : invalid());
            void this.trackTask(this.close(), true).catch(() => {});
        });
        // onEvent may synchronously deliver a bounded retained notification.
        // A refusal during registration still owns and removes this listener.
        if (this.stopped) stopPublications(); else this.stopPublications = stopPublications;
    }
    private check(): void {
        if (this.stopped || this.signal.aborted) throw cancelled();
        this.budget.remaining();this.phaseOwner.check();
        if (!this.peer || !this.roles || !this.phaseOwner.exactLocalPeer(this.peer) ||
            ["closed","failed"].includes(this.peer.connectionState)) throw invalid();
    }
    private options() {this.check();return {timeoutMs:Math.min(1000,Math.max(1,Math.floor(this.budget.remaining()/2))),signal:this.signal};}
    private run<T>(work:()=>Promise<T>):Promise<T> {
        this.check();return this.budget.run(()=>this.trackTask(work()),this.signal);
    }
    private async news(...replays:ReadinessReplay[]):Promise<void> {
        const wake=await this.run(()=>this.moved.next(Math.max(1,this.budget.remaining())));
        if(wake==="notice")for(const replay of replays)replay.noticed();
    }
    private read():Promise<JsonObject> {
        return readReadinessStatus(()=>this.readOnce(),recoverableReadinessFailure);
    }
    private async readOnce():Promise<JsonObject> {
        const value=await this.run(()=>this.original.reservedStatus(this.options()));this.check();
        if (["failed","cancelled"].includes(String(value.state))) throw new ConnectError("refused","Original reserved replacement did not complete");
        if (!["accepted","preparing","ready","committing","unknown","interrupted","completed"].includes(String(value.state))) throw invalid();
        return value;
    }
    reserveAudioHandoff(): Pick<AudioHandoff, "ready" | "acknowledge" | "fail"> {
        this.check();
        if (!this.phaseOwner.bridgeEnabled() || this.audioHandoffClosed || this.audioHandoff)
            throw invalid();
        let authorize!: AudioHandoff["authorize"], acknowledge!: AudioHandoff["acknowledge"];
        let refuse!: AudioHandoff["fail"], stop!: AudioHandoff["fail"];
        const ready = new Promise<WebRtcAudioHandoffSelection>((yes, no) => {
            authorize = yes;
            refuse = no;
        });
        const selected = new Promise<void>((yes, no) => {
            acknowledge = yes;
            stop = no;
        });
        void ready.catch(() => {});
        void selected.catch(() => {});
        const fail = (error: unknown) => { refuse(error); stop(error); };
        this.audioHandoff = { ready, selected, authorize, acknowledge, fail };
        return Object.freeze({ ready, acknowledge, fail });
    }
    private phase(value:JsonObject,required:boolean):Readonly<WebRtcPublicVideoPhase> | undefined {
        const raw=value.webrtc_public_video_phase;
        if (raw===undefined) {if(required||value.state==="completed"||value.receiver_video_pre_cut_keyframes!==undefined)throw invalid();return undefined;}
        if (!jsonObject(raw)) throw invalid();
        const receipt=value.state==="completed"?this.original.reservedCompleted(value):undefined;
        const context=this.original.reservedContext();
        const phase=this.phaseOwner.observe(raw,{recordId:context.root.recordId,operationId:context.root.operationId,
            targetConnectionId:context.root.targetConnectionId,targetGeneration:context.challenge.target_generation,rootCompleted:receipt!==undefined});
        if(this.phaseOwner.bridgeEnabled())this.phaseOwner.observeBridge(value.webrtc_public_video_bridge);
        if(value.receiver_video_pre_cut_keyframes!==undefined) {
            if(!this.phaseOwner.bridgeEnabled()||value.state!=="preparing"||phase.phase!=="negotiated-never-fed"||
                !this.phaseOwner.observeBridge(value.webrtc_public_video_bridge).feeding)throw invalid();
            parseWebRtcPreCutKeyframes(value.receiver_video_pre_cut_keyframes);
        }
        if (phase.phase==="discarded") throw new ConnectError("refused","Original reserved public video was discarded");
        return phase;
    }
    complete(observePrivate:()=>Promise<WebRtcDecodedReadiness>,privateCurrent:()=>boolean):Promise<BrowserReplacementReceipt> {
        if(this.running)return this.running;
        let resolve!:(value:BrowserReplacementReceipt)=>void,reject!:(error:unknown)=>void;
        const promise=new Promise<BrowserReplacementReceipt>((yes,no)=>{resolve=yes;reject=no;});this.running=promise;
        void this.perform(observePrivate,privateCurrent).then(resolve,reject);return promise;
    }
    /** Refuse an unavailable lease before allocating or retiring a renderer. */
    assertPublicationAvailable(): void {
        if (this.publicationUnavailable || this.stopped)
            throw new ConnectError("unsupported-media-profile", "Reserved B has no original published decoded lease");
    }
    /** Resolves at the physical cut. It never settles the logical operation. */
    published(): Promise<WebRtcVideoHandoffSelection> {
        if (this.signal.aborted) return Promise.reject(cancelled());
        this.assertPublicationAvailable();
        return this.publication;
    }
    private adopt(raw: unknown, phase: Readonly<WebRtcPublicVideoPhase>, publication?: JsonObject): void {
        if (this.provisional)
            requireWebRtcBridgeRelease(raw, this.provisional, this.original.reservedContext().root, phase);
        if (this.completed) {
            if (bridgeCanonical(raw) !== bridgeCanonical(this.publishedRelease)) throw invalid();
            return;
        }
        this.check();
        if (!this.observation || !this.phaseOwner.accepts(phase)) throw invalid();
        const peer=new WeakRef(this.peer!),roles=new WeakRef(this.roles!),binding=this.roles!.binding("public");if(!binding)throw invalid();
        const track=new WeakRef(binding.track),receiver=new WeakRef(binding.receiver),owner=this.phaseOwner,mid=phase.binding.mid;
        const releaseOwner=new ReceiverVideoReleaseOwner(receiverScope(this.original.reservedContext().root,phase),{carrier:"webrtc-rtp",physical_writer_incarnation:phase.binding.physical_writer_incarnation,primary_ssrc:phase.binding.primary_ssrc},()=>{
            const p=peer.deref(),r=roles.deref()?.binding("public");return !!p&&owner.exactLocalPeer(p)&&!!r&&r.track===track.deref()&&r.receiver===receiver.deref()&&r.mid===mid&&r.track.readyState==="live"&&!['closed','failed'].includes(p.connectionState);
        });
        const release = releaseOwner.observe(raw,{operationRecordId:phase.operation_record_id,operationId:phase.operation_id,targetConnectionId:phase.target_connection_id,releaseAuthorized:true});
        const picture = publication
            ? this.observation.takePublished(phase, binding.track, this.original, publication)
            : this.observation.take(phase, binding.track);
        if (!picture) { releaseOwner.close(); throw invalid(); }
        this.completed=new CompletedPublicVideo(picture,binding.track,releaseOwner,()=>this.original.reportPresented());
        this.publishedRelease=release;this.observation=undefined;
        const { root, challenge } = this.original.reservedContext();
        this.resolvePublication(Object.freeze({operationId:root.operationId,sourceConnectionId:root.sourceConnectionId,
            targetConnectionId:root.targetConnectionId,targetGeneration:challenge.target_generation,receiverVideoRelease:release}));
    }
    private async perform(observePrivate:()=>Promise<WebRtcDecodedReadiness>,privateCurrent:()=>boolean):Promise<BrowserReplacementReceipt> {
        let terminal:unknown;
        try{
            let current:JsonObject,phase:Readonly<WebRtcPublicVideoPhase>|undefined;
            for(;;){
                try{current=await this.read();}catch(error){if(!recoverableReadinessFailure(error))throw error;await this.news();continue;}
                phase=this.phase(current,false);
                if(phase){if(phase.phase!=="negotiated-never-fed")throw invalid();break;}
                await this.news();
            }
            if(this.phaseOwner.bridgeEnabled())this.prearmed=await prearmWebRtcPublicVideoBridge(this.phaseOwner,this.peer!,this.roles!,this.budget,this.signal,this.trackTask);
            this.prearmed?.assertPreCutCurrent();
            const evidence=await this.run(observePrivate);this.check();this.prearmed?.assertPreCutCurrent();
            if(!privateCurrent())throw invalid();
            const privateReplay=new ReadinessReplay();
            const sendPrivate=async(original?:JsonObject)=>{
                this.check();if(!privateCurrent())throw invalid();privateReplay.sending();
                try{await this.run(()=>this.original.reservedPrivateReady(evidence,this.options(),original));privateReplay.settled();}
                catch(error){if(!recoverableReadinessFailure(error))throw error;privateReplay.uncertain();}
            };
            await sendPrivate();
            const bridgeReplay=new ReadinessReplay();let bridgeMarker:Readonly<WebRtcBridgeReadyMarker>|undefined;
            const sendBridge=async(original?:JsonObject)=>{
                this.check();bridgeReplay.sending();
                try{await this.run(()=>this.original.reservedBridgeReady(bridgeMarker!,this.options(),original));bridgeReplay.settled();}
                catch(error){if(!recoverableReadinessFailure(error))throw error;bridgeReplay.uncertain();}
            };
            for(;;){
                try{current=await this.read();}catch(error){if(!recoverableReadinessFailure(error))throw error;await this.news(privateReplay,bridgeReplay);continue;}
                phase=this.phase(current,true)!;
                if(this.prearmed) {
                    const bridge=this.phaseOwner.observeBridge(current.webrtc_public_video_bridge);
                    if(bridge.feeding&&!bridgeMarker){
                        const feeding=bridge.feeding;
                        bridgeMarker=await this.prearmed.bridgeReady(feeding,async()=>{
                            let status:JsonObject;
                            try{status=await this.read();}catch(error){if(recoverableReadinessFailure(error))return undefined;throw error;}
                            const pending=this.phase(status,true)!;
                            const same=this.phaseOwner.observeBridge(status.webrtc_public_video_bridge);
                            if(pending.phase!=="negotiated-never-fed"||!same.feeding||bridgeCanonical(same.feeding)!==bridgeCanonical(feeding))throw invalid();
                            return parseWebRtcPreCutKeyframes(status.receiver_video_pre_cut_keyframes);
                        },this.moved);
                        await sendBridge();
                        // The bridge acknowledgement may itself have changed the
                        // phase. Re-read the original before waiting on later news.
                        continue;
                    }
                    if(bridgeReplay.due&&current.state==="preparing"&&phase.phase==="negotiated-never-fed"){await sendBridge(current);continue;}
                    if(phase.phase==="cut-bound-post-f") {
                        if(!bridgeMarker||!bridge.decoded_ready||bridgeCanonical(bridgeMarker)!==bridgeCanonical(bridge.decoded_ready))throw invalid();
                        const raw=this.original.reservedReceiverWitness(current,false);
                        if(raw!==undefined){this.provisional=parseWebRtcReceiverPostCut(raw,this.original.reservedContext().root,phase);break;}
                        await this.news(privateReplay,bridgeReplay);continue;
                    }
                } else if(phase.phase==="cut-bound-post-f")break;
                if(phase.phase!=="negotiated-never-fed")throw invalid();
                if(privateReplay.due&&current.state==="preparing"&&current.native_replacement_prepared===true)
                    await sendPrivate(current);
                else await this.news(privateReplay,bridgeReplay);
            }
            this.observation=this.prearmed?await this.prearmed.postCut(this.provisional!):await observeWebRtcPublicVideoReadiness(this.phaseOwner,this.peer!,this.roles!,this.budget,this.signal,this.trackTask);
            this.prearmed=undefined;
            this.check();const marker=this.observation.readiness;
            this.publicationPhase = phase;
            if (this.original.requiresPublicationReceipt) {
                const binding = this.roles!.binding("public");
                if (!binding) throw invalid();
                const current = () => {
                    if (this.stopped || this.signal.aborted || this.peer?.connectionState === "closed" || this.peer?.connectionState === "failed" ||
                        binding.track.readyState !== "live" || binding.receiver.track !== binding.track) return false;
                    try { return this.roles?.binding("public")?.track === binding.track; }
                    catch { return false; }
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
                if (!this.provisional || !privateCurrent()) throw invalid();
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
            const publicReplay=new ReadinessReplay();let decodedReady=false;
            const sendPublic=async(original?:JsonObject)=>{
                this.check();if(this.completed) return;this.observation!.assertCurrent();publicReplay.sending();
                try{await this.run(()=>this.original.reservedPublicReady(marker,this.options(),original));publicReplay.settled();}
                catch(error){if(!recoverableReadinessFailure(error))throw error;publicReplay.uncertain();}
            };
            await sendPublic();
            for(;;){
                try{current=await this.read();}catch(error){if(!recoverableReadinessFailure(error))throw error;await this.news(publicReplay);continue;}
                phase=this.phase(current,true)!;
                if(this.provisional&&phase.phase!=="activated") {
                    const raw=this.original.reservedReceiverWitness(current,false);
                    // Decoded-ready confirms the original cut via the signed
                    // phase. The initial coordinate may be omitted thereafter.
                    if(raw!==undefined&&bridgeCanonical(parseWebRtcReceiverPostCut(raw,this.original.reservedContext().root,phase))!==bridgeCanonical(this.provisional))throw invalid();
                }
                if(phase.phase==="activated"){
                    if(current.state!=="completed")throw invalid();
                    const receipt=this.original.reservedCompleted(current);
                    const raw=this.original.reservedReceiverWitness(current,true);
                    if(raw===undefined)throw invalid();
                    this.adopt(raw, phase);
                    this.stopPublications?.();this.stopPublications=undefined;
                    return receipt;
                }
                if(current.state==="completed")throw invalid();
                if(phase.phase==="decoded-ready"){decodedReady=true;publicReplay.settled();}
                else if(phase.phase!=="cut-bound-post-f")throw invalid();
                if(!decodedReady&&publicReplay.due&&current.state==="preparing"&&current.native_replacement_prepared===true)
                    await sendPublic(current);
                else await this.news(publicReplay);
            }
        }catch(error){
            terminal=error;this.rejectPublication(error);this.audioHandoff?.fail(error);this.audioHandoff=undefined;
            // An uncertain terminal read cannot withdraw an installed decoder.
            // Explicit refusal, protocol corruption and physical cancellation do.
            if (this.completed && !recoverableReadinessFailure(error)) {
                this.retire(error instanceof Error ? error : invalid());
                await this.close();
            }
            throw error;
        }finally{
            this.moved.close();
            if(!this.completed){
                this.publicationUnavailable = true;
                this.stopPublications?.();this.stopPublications=undefined;
                const observation=this.observation??this.prearmed;this.observation=undefined;this.prearmed=undefined;this.phaseOwner.close();
                if(observation)try{await this.trackTask(observation.release(),true);}catch(error){if(terminal===undefined)throw error;}
                this.peer=undefined;this.roles=undefined;
            }
        }
    }
    /** No operation budget check after transfer: the exact physical publication
     * (or original Completed+Activated) was verified within the original cap. */
    assertActivated():void {
        if(this.stopped||!this.completed)throw new ConnectError("unsupported-media-profile","Reserved B has no original activated decoded lease");
        this.original.reservedContext();
    }
    borrow(track:MediaStreamTrack):WebRtcPublicVideoLoan {
        this.assertActivated();return this.completed!.borrow(track);
    }
    close():Promise<void> {
        if(this.stopped)return Promise.resolve();this.stopped=true;this.cancel.abort();this.moved.close();this.phaseOwner.close();
        this.stopReceipts?.();this.stopReceipts=undefined;
        this.stopPublications?.();this.stopPublications=undefined;this.rejectPublication(cancelled());
        this.audioHandoff?.fail(cancelled());this.audioHandoff=undefined;
        const pending=this.observation??this.prearmed,completed=this.completed;this.observation=undefined;this.prearmed=undefined;this.completed=undefined;
        this.peer=undefined;this.roles=undefined;
        return Promise.all([pending?.release(),completed?.release()]).then(()=>{});
    }
}
