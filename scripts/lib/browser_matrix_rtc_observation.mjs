const RTC_DECODED_VIDEO_PROFILE='native-decoded-frames/1';
import {rtcAudioBoundaryDiagnostics} from './browser_matrix_rtc_audio_diagnostics.mjs';
// A passive tap on the real RTC render graph. The processor only copies input
// PCM; it never generates a tone, repairs a gap or infers content from counters.
export const rtcDecodedAudioWorklet = `
class MatrixRtcDecodedPcm extends AudioWorkletProcessor {
    constructor() {
        super();this.frame=new Float32Array(960);this.used=0;this.start=0;this.next=null;this.count=0;this.stopped=false;
        this.port.onmessage=event=>{if(event.data?.type==='stop'){this.stopped=true;this.port.postMessage({type:'stopped'});}};
    }
    process(inputs) {
        if(this.stopped)return false;
        const channels=inputs[0];
        if(!channels?.length){this.used=0;this.next=null;return true;}
        if(sampleRate!==48000||channels.length!==1){this.port.postMessage({type:'error',reason:'Decoded RTC PCM format'});return false;}
        const samples=channels[0];
        if(this.next!==null&&this.next!==currentFrame)this.used=0;
        this.next=currentFrame+samples.length;
        for(let i=0;i<samples.length;i++){
            if(!Number.isFinite(samples[i])){this.port.postMessage({type:'error',reason:'Nonfinite decoded RTC PCM'});return false;}
            if(this.used===0)this.start=currentFrame+i;
            this.frame[this.used++]=samples[i];
            if(this.used===960){
                if(++this.count>16000){this.port.postMessage({type:'error',reason:'Decoded RTC PCM bound'});return false;}
                this.port.postMessage({type:'pcm',samples:this.frame,timestamp:Math.round(this.start*1000000/48000)},[this.frame.buffer]);
                this.frame=new Float32Array(960);this.used=0;
            }
        }
        return true;
    }
}
registerProcessor('matrix-rtc-decoded-pcm',MatrixRtcDecodedPcm);
`;

/** Capture the SDK render owner's actual decoded PCM and painted video. An
 * internal preparation/readiness sink is excluded: it is not inside render().
 * The caller still owns render handles and closes/joins their AudioContexts. */
export function browserMatrixRtcObservation(Rtc, {audio, video, invalid, measurementOrigin=()=>null,
    videoObserver='render-callback/1',decodedVideo,decodedVideoOwnerFactory=null,videoTimingDiagnostics=false}) {
    if(!['render-callback/1',RTC_DECODED_VIDEO_PROFILE].includes(videoObserver))throw Error('Declared RTC video observer required');
    if(videoObserver===RTC_DECODED_VIDEO_PROFILE&&(typeof decodedVideo!=='function'||typeof decodedVideoOwnerFactory!=='function'))throw Error('Original decoded-pixel callback and owner required');
    // Shared callback-only fixtures have no new static module dependency. The
    // matrix's explicit Chrome entry injects the closed owned-reader factory.
    const decoded=videoObserver===RTC_DECODED_VIDEO_PROFILE?decodedVideoOwnerFactory({observe:decodedVideo,invalid}):null;
    // Root may opt into bounded private PCM evidence before this original
    // observer starts. The SDK/browser media profile and graph stay unchanged.
    const audioBoundaries=rtcAudioBoundaryDiagnostics({retainSuspectPcm:globalThis.connectRtcAudioFacts===true,
        contextCloseProbeAvailable:typeof AudioContext==='function'&&typeof AudioContext.prototype?.close==='function'});
    const render=Rtc.prototype.render,capture=Rtc.prototype.capture;
    const connectRenderAudio=Rtc.prototype.connectRenderAudio;
    const pendingAudio=new WeakMap();
    const sourcePrototype=MediaStreamAudioSourceNode.prototype;
    const sourceConnect=sourcePrototype.connect;
    const sourceConnectDescriptor=Object.getOwnPropertyDescriptor(sourcePrototype,'connect');
    const sourceDisconnect=sourcePrototype.disconnect;
    const sourceDisconnectDescriptor=Object.getOwnPropertyDescriptor(sourcePrototype,'disconnect');
    const contextPrototype=typeof AudioContext==='function'?AudioContext.prototype:null,contextClose=contextPrototype?.close;
    const contextCloseDescriptor=contextPrototype?Object.getOwnPropertyDescriptor(contextPrototype,'close'):undefined;
    const draw=CanvasRenderingContext2D.prototype.drawImage,frame=HTMLVideoElement.prototype.requestVideoFrameCallback;
    const canvases=new Map(),metadata=new WeakMap(),pending=new Set(),taps=new Set(),modules=new WeakMap(),observed=new WeakSet();
    const presentations = new WeakMap(),capturePeers=new Map(),captureConflicts=new Set();
    // At most ten scalar-only owners and 24 noteworthy observations per owner.
    // No callback recording changes owner selection, pixels or frame credit.
    const videoTiming=new Map();
    const timingLimit=24;
    const recordVideoTiming=(connection,identity,last,current)=>{
        let entry=videoTiming.get(identity.element_id);
        if(!entry){
            entry={element_id:identity.element_id,connection_id:connection,frames:0,skipped_presentations:0,max_draw_ms:0,max_measure_ms:0,events:[],omitted:0};
            videoTiming.set(identity.element_id,entry);
        }
        const previous=entry.last;
        entry.last=current;
        entry.frames++;
        entry.max_draw_ms=Math.max(entry.max_draw_ms,current.draw_ms);
        entry.max_measure_ms=Math.max(entry.max_measure_ms,current.measure_ms);
        const skipped=last===0?0:Math.max(0,current.presented_frames-last-1);
        entry.skipped_presentations+=skipped;
        if(skipped===0&&current.draw_ms<4&&current.measure_ms<4)return;
        if(entry.events.length===timingLimit){entry.omitted++;return;}
        entry.events.push({skipped_presentations:skipped,previous:previous??null,current});
    };
    let nextPresentationElement = 0;
    let nextAudioClock = 0;
    let rendering=null,closed=false,lifetimeFailures=0;
    let directTrack=null;
    function inspectDirectTrack(rtc,input){
        if(globalThis.connectRtcMonitorControl!=='direct'||input.volume!==1||directTrack)return;
        const summary={supported:false,joined:false,frames:0,first_at_ms:null,last_at_ms:null,
            gap_intervals:[],zero_runs:[],sample_rates:[],sample_counts:[],failure:null};
        directTrack={summary};
        const track=rtc.remote?.get(rtc.input.audio),Processor=globalThis.MediaStreamTrackProcessor;
        if(typeof Processor!=='function'||track?.kind!=='audio')return;
        let reader;
        try{reader=new Processor({track,maxBufferSize:8}).readable.getReader();}
        catch(error){summary.failure=String(error?.name??error);return;}
        summary.supported=true;
        let previousEnd=null,previousArrival=null,zeros=0,startZeros=null;
        const work=(async()=>{
            try{
                for(;;){
                    const {done,value}=await reader.read();
                    if(done)break;
                    try{
                        const at=performance.now(),rate=value.sampleRate,number=value.numberOfFrames;
                        if(rate!==48000||number>1920||number===0||value.numberOfChannels<1
                            ||++summary.frames>8000)throw new Error('unsupported-local-audio-data');
                        const origin=measurementOrigin(rtc.input.connectionId);
                        if(!Number.isFinite(origin)||at<origin||at>=origin+62000){
                            previousEnd=null;previousArrival=null;zeros=0;startZeros=null;
                            continue;
                        }
                        if(!summary.sample_rates.includes(rate))summary.sample_rates.push(rate);
                        if(!summary.sample_counts.includes(number)&&summary.sample_counts.length<8)summary.sample_counts.push(number);
                        const data=new Float32Array(number);
                        value.copyTo(data,{planeIndex:0,format:'f32-planar'});
                        summary.first_at_ms??=at;summary.last_at_ms=at;
                        const skippedUs=previousEnd===null?0:value.timestamp-previousEnd;
                        if((skippedUs>5000||at-previousArrival>50)&&previousArrival!==null&&summary.gap_intervals.length<64){
                            summary.gap_intervals.push({callback_ms:at,delta_us:Math.round(skippedUs),
                                callback_gap_ms:at-previousArrival});
                        }
                        if(skippedUs>1000){zeros=0;startZeros=null;}
                        previousArrival=at;previousEnd=value.timestamp+number*1000000/rate;
                        for(let i=0;i<data.length;i++){
                            if(data[i]===0){
                                if(!zeros)startZeros={callback_ms:at,first_sample_us:value.timestamp+i*1000000/rate};
                                zeros++;
                                if(zeros===480&&summary.zero_runs.length<64)summary.zero_runs.push(startZeros);
                            }else{zeros=0;startZeros=null;}
                        }
                    }finally{value.close();}
                }
            }catch(error){summary.failure=String(error?.message??error);}
            finally{reader.releaseLock();summary.joined=true;}
        })();
        directTrack.stop=async()=>{
            if(!summary.joined){try{await reader.cancel();}catch{}}
            await work;
        };
    }
    const worklet=URL.createObjectURL(new Blob([rtcDecodedAudioWorklet],{type:'text/javascript'}));
    const lifetime=(owned,kind,fields={})=>{
        if(closed||!taps.has(owned))return;
        try{audioBoundaries.lifecycle({owner:owned.clock.owner,clock:owned.clock,kind,
            at:performance.now(),context:owned.context,fields});}catch{lifetimeFailures++;}
    };
    const settlement=(epoch,kind)=>{
        for(const owned of taps)if(owned.clock.epoch_id===epoch)lifetime(owned,kind);
    };
    // These passive continuations never close, await, or own the original work.
    const observeSettlement=(original,epoch,resolved,rejected)=>{
        void Promise.resolve(original).then(()=>settlement(epoch,resolved),()=>settlement(epoch,rejected));
    };
    const observeRender=(result,epochs)=>{
        void Promise.resolve(result).then(owner=>{
            if(closed)return;
            for(const owned of taps)if(epochs.includes(owned.clock.epoch_id)){
                if(owner?.finished&&typeof owner.finished.then==='function'){
                    lifetime(owned,'render-finished-observed');
                    observeSettlement(owner.finished,owned.clock.epoch_id,'render-finished-resolved','render-finished-rejected');
                }
            }
        },()=>{});
    };
    function tap(context,source,connectionId) {
        if (nextAudioClock >= 10) {
            invalid(connectionId, 'Bounded original RTC decoded PCM clocks');
            return;
        }
        const clock = Object.freeze({profile:'connect/rtc-decoded-pcm-clock/1',
            owner:connectionId, epoch_id:++nextAudioClock});
        const owned={context,source,node:null,gain:null,clock,onState:null};taps.add(owned);
        if(typeof context.addEventListener==='function'&&typeof context.removeEventListener==='function'){
            const onState=()=>lifetime(owned,'context-statechange');
            try{context.addEventListener('statechange',onState);owned.onState=onState;}catch{lifetimeFailures++;}
        }
        lifetime(owned,'tap-tracked',{state_listener_installed:owned.onState!==null});
        let loaded=modules.get(context);
        if(!loaded){loaded=context.audioWorklet.addModule(worklet);modules.set(context,loaded);}
        const ready=loaded.then(()=>{
            if(closed||context.state==='closed')return;
            const node=owned.node=new AudioWorkletNode(context,'matrix-rtc-decoded-pcm',{
                numberOfInputs:1,numberOfOutputs:1,outputChannelCount:[1],channelCount:1,
                channelCountMode:'explicit',channelInterpretation:'speakers'});
            const gain=owned.gain=context.createGain();gain.gain.value=0;
            node.port.onmessage=event=>{
                if(closed)return;
                const value=event.data;
                if(value?.type==='pcm'){
                    if(!(value.samples instanceof Float32Array)||value.samples.length!==960||!Number.isFinite(value.timestamp)){
                        invalid(connectionId,'Invalid decoded RTC PCM observation');return;
                    }
                    const at=performance.now();
                    const sourceIdentified=audio(connectionId,value.timestamp,at,value.samples,owned.clock);
                    // The original parent measurement and public-owner selection
                    // decide whether diagnostics may inspect this existing frame.
                    let origin=null;try{origin=measurementOrigin(connectionId);}catch{}
                    audioBoundaries.observe({owner:connectionId,clock:owned.clock,
                        timestamp:value.timestamp,at,origin,samples:value.samples,context:owned.context,sourceIdentified});
                }else if(value?.type==='error')invalid(connectionId,value.reason);
            };
            node.onprocessorerror=()=>{if(!closed)invalid(connectionId,'Decoded RTC PCM processor failed');};
            source.connect(node);node.connect(gain);gain.connect(context.destination);
        }).catch(error=>{if(!closed&&context.state!=='closed')invalid(connectionId,String(error.message));});
        pending.add(ready);void ready.finally(()=>pending.delete(ready));
        return clock.epoch_id;
    }
    const observeAudioOwner=(source,connectionId)=>{
        if(closed||observed.has(source))return;
        observed.add(source);
        return tap(source.context,source,connectionId);
    };
    // Early replacement waits for its exact decoder before graph attachment.
    // Follow this renderer invocation rather than a global async render scope.
    const observedRenderAudio=function(source,gain){
        const result=connectRenderAudio.call(this,source,gain);
        const invocation=pendingAudio.get(this);
        if(invocation){
            const epoch=observeAudioOwner(source,invocation.connectionId);
            if(epoch!==undefined)invocation.epochs.push(epoch);
        }
        return result;
    };
    const observedConnect=function(...args){
        const result=sourceConnect.apply(this,args);
        if(rendering)observeAudioOwner(this,rendering);
        return result;
    };
    const observedDisconnect=function(...args){
        const owned=[...taps].filter(tap=>tap.source===this);
        for(const tap of owned)lifetime(tap,'source-disconnect-request',{target:args.length===0?'all-outputs':
            typeof args[0]==='number'?'output-index':args[0]===tap.node?'tap-target':'other-target',
            output_index:typeof args[0]==='number'?args[0]:null});
        try{return sourceDisconnect.apply(this,args);}
        catch(error){for(const tap of owned)lifetime(tap,'source-disconnect-threw');throw error;}
    };
    const observedContextClose=function(...args){
        const owned=[...taps].filter(tap=>tap.context===this);
        for(const tap of owned)lifetime(tap,'context-close-request');
        let original;try{original=contextClose.apply(this,args);}
        catch(error){for(const tap of owned)lifetime(tap,'context-close-threw');throw error;}
        for(const tap of owned){
            if(original&&typeof original.then==='function')observeSettlement(original,tap.clock.epoch_id,'context-close-resolved','context-close-rejected');
            else lifetime(tap,'context-close-promise-unavailable');
        }
        return original;
    };
    const tracksRenderAudio=typeof connectRenderAudio==='function';
    if(tracksRenderAudio)Rtc.prototype.connectRenderAudio=observedRenderAudio;
    else sourcePrototype.connect=observedConnect;
    if(typeof sourceDisconnect==='function')sourcePrototype.disconnect=observedDisconnect;
    if(contextPrototype&&typeof contextClose==='function')contextPrototype.close=observedContextClose;
    const observedRender=function(input,...args){
        const previous=rendering;
        const connectionId=this.input.connectionId;
        const invocation=tracksRenderAudio&&!pendingAudio.has(this)?{connectionId,epochs:[]}:null;
        if(invocation)pendingAudio.set(this,invocation);
        if(!tracksRenderAudio)rendering=connectionId;
        const releaseAudio=()=>{
            if(invocation&&pendingAudio.get(this)===invocation)pendingAudio.delete(this);
        };
        let entry;
        try{
            // Label the exact existing native peer; never infer owners from creation order.
            globalThis.connectPeerTag?.(this.peer,connectionId);
            const streams=Object.keys(input?.video??{});
            if(streams.length===1)globalThis.connectPeerStreamTag?.(this.peer,this.input.connectionId,streams[0],'receive',this.remote?.get(streams[0]));
            if(decoded&&[...canvases.values()].includes(this.input.connectionId)){
                if(Object.values(input?.video??{}).length!==1
                    ||!Object.values(input.video).every(canvas=>canvases.get(canvas)===this.input.connectionId))
                    throw Error('Exact original matrix RTC render surface required');
                entry=decoded.begin(this,input);
            }
            const firstEpoch=nextAudioClock;
            inspectDirectTrack(this,input);
            const result=render.call(this,input,...args);
            const epochs=invocation?.epochs??[...taps].filter(tap=>tap.clock.epoch_id>firstEpoch).map(tap=>tap.clock.epoch_id);
            observeRender(result,epochs);
            if(invocation)void Promise.resolve(result).then(releaseAudio,releaseAudio);
            if(entry)decoded.bind(entry,result);
            return result;
        }catch(error){releaseAudio();if(entry)void decoded.abandon(entry);throw error;}
        finally{rendering=previous;}
    };
    Rtc.prototype.render=observedRender;
    const observedCapture=function(...args){
        // Private preparation still owns real capture and decoder readiness.
        // Its diagnostic identity does not require starting public playback.
        globalThis.connectPeerTag?.(this.peer,this.input.connectionId);
        const stream=this.input.video??this.input.screen;
        const original=capture.apply(this,args);
        // Pin only at THIS original capture's successful attachment boundary.
        // This passive reaction preserves the exact original return/promise and
        // cannot turn a diagnostic refusal into a capture failure.
        const pin=()=>{try{if(!closed&&stream&&typeof globalThis.connectPeerStreamTag==='function'){
            if(typeof WeakRef==='function'){
                const previous=capturePeers.get(this.input.connectionId);
                if(previous&&previous.deref()!==this){captureConflicts.add(this.input.connectionId);return;}
                if(!previous){if(capturePeers.size>=10)return;capturePeers.set(this.input.connectionId,new WeakRef(this));}
            }
            globalThis.connectPeerStreamTag(this.peer,this.input.connectionId,stream,'send',this.senders?.get(stream));
        }}catch{}};
        try{if(typeof globalThis.connectPeerStreamTag==='function'){
            if(original&&typeof original.then==='function')void original.then(pin,()=>{});
            else pin();
        }}catch{}
        return original;
    };
    if(capture)Rtc.prototype.capture=observedCapture;
    const observedFrame=function(callback){
        return frame.call(this,(now,detail)=>{
            metadata.set(this,videoTimingDiagnostics?{now,detail,enteredAt:performance.now()}:{now,detail});
            try{return callback(now,detail);}finally{metadata.delete(this);}
        });
    };
    HTMLVideoElement.prototype.requestVideoFrameCallback=observedFrame;
    const observedDraw=function(source,...args){
        const connectionId=canvases.get(this.canvas),current=metadata.get(source);
        const drawStarted=videoTimingDiagnostics&&!closed&&connectionId&&current?performance.now():null;
        const result=draw.call(this,source,...args);
        const drawingMs=drawStarted===null?null:performance.now()-drawStarted;
        if(!closed&&connectionId&&current){
            let identity = presentations.get(source);
            if (!identity) {
                if (nextPresentationElement >= 10) {
                    invalid(connectionId, 'Bounded original RTC presentation elements');
                    return result;
                }
                identity = {element_id:++nextPresentationElement, owner:connectionId, last:0};
                presentations.set(source, identity);
            }
            const presentation = {profile:'connect/rtc-video-presentation/1',
                element_id:identity.element_id, callbackTime:current.now};
            let descriptor;
            try{
                const tracks=source.srcObject?.getVideoTracks?.();
                if(Array.isArray(tracks)&&tracks.length===1)
                    descriptor=globalThis.connectPeerStreamDescriptor?.(connectionId,'receive',{track:tracks[0]});
            }catch{}
            if(descriptor)Object.assign(presentation,descriptor);
            for (const key of ['mediaTime', 'presentedFrames', 'rtpTimestamp', 'presentationTime',
                'expectedDisplayTime', 'captureTime', 'receiveTime', 'processingDuration', 'width', 'height']) {
                if (key in current.detail) presentation[key] = current.detail[key];
            }
            let refusal;
            if (!Number.isFinite(current.detail.mediaTime)) {
                refusal = 'Decoded RTC video media time unavailable';
            } else if (identity.owner !== connectionId) {
                refusal = 'Decoded RTC video presentation element owner changed';
            } else if (!Number.isSafeInteger(presentation.presentedFrames) || presentation.presentedFrames <= 0) {
                refusal = 'Decoded RTC video presentation counter unavailable';
            } else if (presentation.presentedFrames <= identity.last) {
                refusal = 'Decoded RTC video presentation counter repeated or moved backward';
            }
            if (refusal) {
                invalid(connectionId, refusal, presentation);
                return result;
            }
            const previous=identity.last;
            identity.last = presentation.presentedFrames;
            // Borrow the actual just-rendered bitmap. Rereading a live video
            // element can pair body/marker pixels from a newer presentation.
            const measuredAt=performance.now();
            video(connectionId, Math.round(current.detail.mediaTime * 1000000), measuredAt, this.canvas,
                source.videoWidth, source.videoHeight, presentation);
            if(drawingMs!==null){
                const measuredMs=performance.now()-measuredAt;
                const origin=measurementOrigin(connectionId);
                if(Number.isFinite(origin)&&measuredAt>=origin&&measuredAt<origin+62000)
                    recordVideoTiming(connectionId,identity,previous,{
                        programme_seconds:(measuredAt-origin)/1000,
                        presented_frames:presentation.presentedFrames,callback_entered_at_ms:current.enteredAt,
                        presentation_at_ms:Number.isFinite(presentation.presentationTime)?presentation.presentationTime:null,
                        expected_display_at_ms:Number.isFinite(presentation.expectedDisplayTime)?presentation.expectedDisplayTime:null,
                        draw_ms:drawingMs,measure_ms:measuredMs,
                    });
            }
        }
        return result;
    };
    CanvasRenderingContext2D.prototype.drawImage=observedDraw;
    return {
        // Called only at the parent's validated public cut, before snapshot
        // or render. This registers metadata for the SDK's actual remote map;
        // it does not start playback or manufacture a receive-track identity.
        registerPublicReceive(connectionId,stream){
            try{if(closed||captureConflicts.has(connectionId)||typeof globalThis.connectPeerStreamTag!=='function')return false;
                const owner=capturePeers.get(connectionId)?.deref();
                if(!owner||owner.input.connectionId!==connectionId
                    ||(owner.input.receiveVideo??owner.input.video??owner.input.screen)!==stream)return false;
                const track=owner.remote?.get(stream);if(!track)return false;
                return globalThis.connectPeerStreamTag(owner.peer,connectionId,stream,'receive',track)===true;
            }catch{return false;}
        },
        report(){return {...audioBoundaries.report(),direct_decoded_track:directTrack?.summary??null};},
        videoTimingReport(){return {profile:'connect/rtc-video-callback-timing/1',limit_per_element:timingLimit,
            owners:[...videoTiming.values()].map(({last,...entry})=>entry)};},
        decodedVideoReport(){return decoded?.report()??null;},
        stopDecodedVideo(){return decoded?.close();},
        attach(connectionId,canvas){
            if(closed||canvases.has(canvas)||canvases.size>=10)throw Error('Bounded original RTC render owners');
            canvases.set(canvas,connectionId);
        },
        async close(){
            if(closed)return;closed=true;capturePeers.clear();captureConflicts.clear();audioBoundaries.close();
            if(Rtc.prototype.render===observedRender)Rtc.prototype.render=render;
            if(Rtc.prototype.connectRenderAudio===observedRenderAudio)Rtc.prototype.connectRenderAudio=connectRenderAudio;
            if(sourcePrototype.connect===observedConnect){
                if(sourceConnectDescriptor)Object.defineProperty(sourcePrototype,'connect',sourceConnectDescriptor);
                else delete sourcePrototype.connect;
            }
            if(sourcePrototype.disconnect===observedDisconnect){
                if(sourceDisconnectDescriptor)Object.defineProperty(sourcePrototype,'disconnect',sourceDisconnectDescriptor);
                else delete sourcePrototype.disconnect;
            }
            if(contextPrototype?.close===observedContextClose){
                if(contextCloseDescriptor)Object.defineProperty(contextPrototype,'close',contextCloseDescriptor);
                else delete contextPrototype.close;
            }
            if(capture&&Rtc.prototype.capture===observedCapture)Rtc.prototype.capture=capture;
            if(CanvasRenderingContext2D.prototype.drawImage===observedDraw)CanvasRenderingContext2D.prototype.drawImage=draw;
            if(HTMLVideoElement.prototype.requestVideoFrameCallback===observedFrame)HTMLVideoElement.prototype.requestVideoFrameCallback=frame;
            let stateListenersUnconfirmed=0;
            for(const tap of taps)if(tap.onState){
                try{tap.context.removeEventListener('statechange',tap.onState);}catch{stateListenersUnconfirmed++;}
                tap.onState=null;
            }
            await Promise.all([...pending]);
            for(const tap of taps){
                if(tap.node){
                    tap.node.port.postMessage({type:'stop'});tap.node.port.onmessage=null;tap.node.port.close();
                    tap.node.onprocessorerror=null;
                    try{tap.source.disconnect(tap.node);}catch{}
                    tap.node.disconnect();
                }
                tap.gain?.disconnect();
            }
            const decodedVideo=await decoded?.close();
            await directTrack?.stop?.();
            URL.revokeObjectURL(worklet);canvases.clear();taps.clear();videoTiming.clear();
            return {decoded_video:decodedVideo??null,audio_lifetime:{retained_taps:taps.size,
                state_listeners_unconfirmed:stateListenersUnconfirmed,observation_failures:lifetimeFailures,
                render_finished_promises_joined:false,
                hook_values_restored:Object.freeze({rtc_render:Rtc.prototype.render===render,
                    rtc_render_audio:tracksRenderAudio?Rtc.prototype.connectRenderAudio===connectRenderAudio:null,
                    rtc_capture:capture?Rtc.prototype.capture===capture:null,
                    source_connect:sourcePrototype.connect===sourceConnect,
                    source_disconnect:typeof sourceDisconnect==='function'?sourcePrototype.disconnect===sourceDisconnect:null,
                    context_close:typeof contextClose==='function'?contextPrototype?.close===contextClose:null,
                    canvas_draw:CanvasRenderingContext2D.prototype.drawImage===draw,
                    video_frame_callback:HTMLVideoElement.prototype.requestVideoFrameCallback===frame})}};
        },
    };
}
