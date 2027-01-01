import {markerFrames,markerProgram} from '../video/marker_calibration.mjs';
import {markerCells} from '../video/source_identity.mjs';
const durationMs=62000;
export const matrixNativeVideoLeadIn = 8;
const videoDrawGapThresholdMs = 80;
const videoDrawGapLimit = 16;
// A14x pulse amplitude step can make an otherwise clean20ms tone block
// spectrally ambiguous. Keep every block identifiable while preserving the
// fixed100ms pulse schedule and unchanged decoded RMS/identity thresholds.
// The level changes within 5 ms, centred on the marker's time. A hard step
// spreads the tone over the other authored tones, and sound compression adds
// to that until a healthy block can miss the identity rule. The native source
// (transport_av.py) never steps either.
export const matrixAudioProfile=Object.freeze({lowPeak:.05,highPeak:.2,rampSeconds:.005});
export function matrixAudioLevels(frame) {
    const {lowPeak,highPeak,rampSeconds}=matrixAudioProfile,at=frame/30;
    return [[at,lowPeak,highPeak],[at+.1,highPeak,lowPeak]].map(([edge,from,to])=>({
        from,to,startSeconds:edge-rampSeconds/2,endSeconds:edge+rampSeconds/2}));
}
/** The level of one marker's tone, in seconds after the marker's time. */
export function matrixAudioPeak(seconds) {
    const {lowPeak,highPeak}=matrixAudioProfile,[rise,fall]=matrixAudioLevels(0);
    const part=({startSeconds,endSeconds})=>Math.min(1,Math.max(0,(seconds-startSeconds)/(endSeconds-startSeconds)));
    return lowPeak+(highPeak-lowPeak)*(part(rise)-part(fall));
}
const pulses=Object.freeze(markerFrames().filter(frame=>frame<1860));
// Source coordinates only: late callbacks draw the current frame once, never
// catch-up frames or fabricated observer samples.
export function matrixSourceFrame(elapsedMs) {
    if(!Number.isFinite(elapsedMs))throw Error('Finite original source clock required');
    if(elapsedMs<0||elapsedMs>=durationMs)return null;
    const frame=Math.floor(elapsedMs*30/1000);
    let low=0,high=pulses.length;
    while(low<high){const mid=Math.floor((low+high)/2);if(pulses[mid]<=frame)low=mid+1;else high=mid;}
    const ordinal=low-1;
    return {frame,pulse:ordinal>=0&&frame<pulses[ordinal]+3,ordinal:ordinal>=0?ordinal:null};
}

// Keep the independently sampled 8x8 identity/pulse centres untouched. The
// bottom macroblock starts below their final y=337.5 centre; its eight visible
// rows remain inside the observer's actual 128x72 change sample.
export function paintMatrixVideoFrame(paint, {frame, pulse, footerFrame=frame}, role) {
    paint.fillStyle = `hsl(${frame % 360} 90% 40%)`;
    paint.fillRect(0, 0, 640, 360);
    paint.fillStyle = 'white';
    paint.fillRect((frame * 7) % 580, 70, 60, 150);
    markerCells(role).forEach((value, index) => {
        paint.fillStyle = `rgb(${value},${value},${value})`;
        paint.fillRect(index % 2 * 80, Math.floor(index / 2) * 45, 80, 45);
    });
    if (pulse) {
        paint.fillStyle = 'white';
        paint.fillRect(0, 0, 640, 360);
    }
    // Actual source-frame bits change even while the cadence pulse is white.
    // They grant no identity or frame credit without real decoded pixels.
    for (let bit = 0; bit < 11; bit++) {
        paint.fillStyle = footerFrame & (1 << bit) ? 'white' : 'black';
        paint.fillRect(bit * 32, 352, 32, 8);
    }
}

function nativeVideoOperation(signal, operation) {
    return new Promise((resolve, reject) => {
        const cutoff = AbortSignal.any([signal, AbortSignal.timeout(5000)]);
        const interrupted = () => reject(cutoff.reason);
        if (cutoff.aborted) {
            interrupted();
            return;
        }
        cutoff.addEventListener('abort', interrupted, {once:true});
        Promise.resolve().then(() => {cutoff.throwIfAborted();return operation(cutoff);}).then(resolve, reject)
            .finally(() => cutoff.removeEventListener('abort', interrupted));
    });
}

function openNativeVideo(role, lifetime) {
    const video = document.createElement('video');
    video.muted = true;
    video.playsInline = true;
    video.width = 2;
    video.height = 2;
    video.src = `/_matrix/source-video/${role}.webm`;
    document.body.append(video);
    let preroll, finalFrames, closed = false;
    const frameCount = () => finalFrames ?? video.getVideoPlaybackQuality().totalVideoFrames;
    const ready = nativeVideoOperation(lifetime, async signal => {
        await video.play();
        signal.throwIfAborted();
        if (closed) throw new Error('Original native video source closed during playback startup');
        preroll = setInterval(() => {
            if (video.currentTime >= matrixNativeVideoLeadIn - 3) video.currentTime = 0;
        }, 100);
    });
    return {
        element:video, ready, frameCount,
        live: () => !closed && video.readyState >= 2 && !video.ended,
        async prepareProgramme() {
            clearInterval(preroll);
            video.pause();
            // Leave two seconds of native playback before ordinal zero so
            // all sources can supply a presentation anchor and schedule audio.
            const start = matrixNativeVideoLeadIn - 2;
            if (!video.seeking && Math.abs(video.currentTime - start) < .001) return;
            await nativeVideoOperation(lifetime, signal => new Promise(resolve => {
                video.addEventListener('seeked', resolve, {once:true, signal});
                video.currentTime = start;
            }));
        },
        startProgramme() {
            return nativeVideoOperation(lifetime, async signal => {
                await video.play();
                signal.throwIfAborted();
                return new Promise((resolve, reject) => {
                    const abort = () => video.cancelVideoFrameCallback(callback);
                    const callback = video.requestVideoFrameCallback((_, metadata) => {
                        signal.removeEventListener('abort', abort);
                        const {mediaTime, presentationTime} = metadata;
                        if (!Number.isFinite(presentationTime) || !Number.isFinite(mediaTime)
                            || mediaTime >= matrixNativeVideoLeadIn) {
                            reject(new Error('Original native video programme anchor unavailable'));
                            return;
                        }
                        resolve(presentationTime + (matrixNativeVideoLeadIn - mediaTime) * 1000);
                    });
                    signal.addEventListener('abort', abort, {once:true});
                });
            });
        },
        close() {
            if (closed) return;
            closed = true;
            clearInterval(preroll);
            finalFrames = frameCount();
            video.pause();
            video.removeAttribute('src');
            video.load();
            video.remove();
        },
    };
}

/** Caller-owned sources survive per-Connection capture retirement.
 * The SDK creates and retires each derived track. The original six sources and
 * fixed clock stay here; generated input never qualifies decoded quality. */
export async function browserMatrixSources({nativeFirefoxVideo=false}={}) {
    let audio=new AudioContext({sampleRate:48000});
    try{await audio.resume();if(audio.state!=='running')throw Error('Owned real-time audio output did not start');}
    catch(error){await audio.close();throw error;}
    const sources=[];
    const bindings=new Map(),starts=new Set();
    const sourceLifetime = new AbortController();
    const videoCaptureMode = nativeFirefoxVideo ? 'caller-owned-native-video-element' : 'caller-owned-canvas';
    const videoDrawGaps = [];
    let omittedVideoDrawGaps = 0;
    let retiredSnapshot,referenceRetirement;
    let stopped=false,closing,programme,programmeTimer,terminalTimer,terminal=false,cleanupFailures=0;
    let programmePreparing = false;
    const retireConnection=connectionId=>{
        const binding=bindings.get(connectionId);if(!binding)return;
        bindings.delete(connectionId);binding.retired=true;
        try{binding.capture?.close();}catch{cleanupFailures++;}
    };
    const stopSources=()=>{
        if(terminal)return;terminal=true;clearTimeout(terminalTimer);clearInterval(programmeTimer);programmeTimer=undefined;
        sourceLifetime.abort();
        for(const connectionId of [...bindings.keys()])retireConnection(connectionId);
        for(const source of sources){
            clearInterval(source.timer);source.timer=undefined;
            source.retired=true;
            source.native?.close();
            source.oscillator.stop();source.oscillator.disconnect();source.gain.disconnect();
        }
    };
    function startProgramme(audioOriginSeconds, originMs, nativeVideoOrigins) {
        programme=Object.freeze({audioOriginSeconds,originMs,deadlineMs:originMs+durationMs,durationMs,
            markerProgram,sourcePulseMs:100,audioCaptureMode:'caller-owned-audio-node',videoCaptureMode,
            ...(nativeVideoOrigins ? {nativeVideoOriginMs:Object.freeze([...nativeVideoOrigins])} : {}),
            audioPeakLow:matrixAudioProfile.lowPeak,audioPeakHigh:matrixAudioProfile.highPeak,
            audioRampMs:matrixAudioProfile.rampSeconds*1000});
        for(const source of sources){
            clearInterval(source.timer);source.timer=undefined;
            source.gain.gain.setValueAtTime(matrixAudioProfile.lowPeak,audioOriginSeconds);
            for(const frame of pulses)for(const level of matrixAudioLevels(frame)){
                source.gain.gain.setValueAtTime(level.from,audioOriginSeconds+level.startSeconds);
                source.gain.gain.linearRampToValueAtTime(level.to,audioOriginSeconds+level.endSeconds);
            }
        }
        // All six sources share one original AudioContext coordinate.
        // Use one poll and paint only when that coordinate advances.
        let lastFrame=null, lastProgrammeDrawMs=null;
        if (!nativeFirefoxVideo) programmeTimer=setInterval(()=>{
            if(stopped||terminal)return;
            const now=performance.now();
            if(now>=programme.deadlineMs){stopSources();return;}
            const elapsed=(audio.currentTime-programme.audioOriginSeconds)*1000;
            const coordinate=matrixSourceFrame(elapsed);
            if(coordinate===null||coordinate.frame===lastFrame)return;
            if (lastProgrammeDrawMs !== null && now-lastProgrammeDrawMs >= videoDrawGapThresholdMs) {
                if (videoDrawGaps.length < videoDrawGapLimit) {
                    videoDrawGaps.push({
                        previous_frame: lastFrame,
                        current_frame: coordinate.frame,
                        previous_draw_ms: lastProgrammeDrawMs-programme.originMs,
                        current_draw_ms: now-programme.originMs,
                        skipped_frames: Math.max(0, coordinate.frame-lastFrame-1),
                    });
                } else {
                    omittedVideoDrawGaps++;
                }
            }
            lastFrame=coordinate.frame;
            lastProgrammeDrawMs=now;
            for(const source of sources)source.draw(now,coordinate);
        },5);
        const stopAtOriginalDeadline=()=>{
            if(stopped||terminal)return;
            const remaining=programme.deadlineMs-performance.now();
            if(remaining>0){terminalTimer=setTimeout(stopAtOriginalDeadline,remaining);return;}
            stopSources();
        };
        terminalTimer=setTimeout(stopAtOriginalDeadline,Math.max(0,programme.deadlineMs-performance.now()));
        return programme;
    }
    const owner={sources,captureInputMode:`caller-owned-audio-node+${videoCaptureMode}`,
        start(input) {
            const work=(async({route,connection,options})=>{
            if(stopped||terminal)throw Error('Original media source owner retired');
            if(!Number.isInteger(route.index)||route.index<0||route.index>=6||typeof connection.id!=='string'||bindings.has(connection.id))
                throw Error('Six original routes and distinct physical captures required');
            const role=Number(route.role.split('-').at(-1))-1;
            markerCells(role);
            let record=sources.find(source=>source.index===route.index);
            if(record&&record.sourceId!==role)throw Error('Replacement must retain original source identity');
            if(record&&record.attachments.length>=3)throw Error('Original source permits one switch and one return');
            if(!record){
                if(programme)throw Error('All original sources must exist before the programme');
                const native = nativeFirefoxVideo ? openNativeVideo(role, sourceLifetime.signal) : null;
                const canvas = native ? null : document.createElement('canvas');
                if (canvas) {canvas.width=640;canvas.height=360;}
                const paint=canvas?.getContext('2d'),oscillator=audio.createOscillator(),gain=audio.createGain();
                if(!native&&!paint)throw Error('Original canvas source context unavailable');
                oscillator.frequency.value=440+220*role;gain.gain.value=matrixAudioProfile.lowPeak;
                oscillator.connect(gain);oscillator.start();
                record={index:route.index,sourceId:role,draws:0,oscillator,gain,canvas,native,
                    capture:undefined,timer:undefined,retired:false,oscillatorEnded:false,
                    canvasCaptureMode:'sdk-owned-native-canvas-per-connection',
                    attachments:[],programmeDraws:0,lastProgrammeFrame:null,skippedProgrammeFrames:0,
                    maximumDrawGapMs:0,lastDrawMs:null,pulseOrdinals:[],lastPulseOrdinal:null};
                oscillator.onended=()=>{record.oscillatorEnded=true;};
                record.ownerLive=()=>!stopped&&!terminal&&!record.retired&&!record.oscillatorEnded
                    &&audio.state==='running'&&(native ? native.live() :
                        (record.timer!==undefined||programmeTimer!==undefined)
                        &&record.canvas.width===640&&record.canvas.height===360);
                sources.push(record);
                const draw=(now,programmeFrame)=>{
                    if(stopped||terminal)return;
                    const coordinate=programmeFrame??{frame:record.draws,pulse:false,ordinal:null};
                    const inProgramme=programmeFrame!==null;
                    if(!coordinate)return;
                    if(inProgramme){
                        if(coordinate.frame===record.lastProgrammeFrame)return;
                        record.skippedProgrammeFrames+=record.lastProgrammeFrame===null?coordinate.frame:
                            Math.max(0,coordinate.frame-record.lastProgrammeFrame-1);
                        record.lastProgrammeFrame=coordinate.frame;record.programmeDraws++;
                    }
                    const {frame,pulse,ordinal}=coordinate;
                    record.maximumDrawGapMs=Math.max(record.maximumDrawGapMs,record.lastDrawMs===null?0:now-record.lastDrawMs);
                    record.lastDrawMs=now;
                    // Reserved existing11-bit value identifies PREprogramme pixels.
                    // Public programme0..1859 stimulus is byte-for-byte unchanged.
                    paintMatrixVideoFrame(paint, {...coordinate,
                        footerFrame:inProgramme?frame:2047}, role);
                    if(pulse&&record.lastPulseOrdinal!==ordinal){record.lastPulseOrdinal=ordinal;record.pulseOrdinals.push(ordinal);}
                    record.draws++;
                };
                record.draw=draw;
                if (!native) {
                    const drawBeforeProgramme=()=>draw(performance.now(),null);
                    drawBeforeProgramme();record.timer=setInterval(drawBeforeProgramme,1000/30);
                }
            }
            const publicContext=typeof connection.conversationId==='string'&&typeof connection.sessionId==='string'?
                Object.freeze({conversation_id:connection.conversationId,session_id:connection.sessionId}):null;
            const binding={connectionId:connection.id,capture:undefined,retired:false,publicContext};
            bindings.set(connection.id,binding);record.attachments.push(binding);
            try{
                if (record.native) {
                    await record.native.ready;
                    if (stopped || terminal || binding.retired) throw Error('Source retired during native video startup');
                }
                binding.capture=await connection.capture({audio:true,audioNode:record.gain,video:'camera',
                    ...(record.native ? {videoElement:record.native.element} : {videoCanvas:record.canvas})},options);
                if(stopped||terminal||bindings.get(connection.id)!==binding){
                    binding.capture.close();
                    throw Error('Source retired during capture admission');
                }
                record.capture=binding.capture;
            }catch(error){retireConnection(connection.id);throw error;}
            })(input);
            starts.add(work);void work.then(()=>starts.delete(work),()=>starts.delete(work));return work;
        },
        retireConnection,
        startupCadence() {
            if(stopped||terminal||programme||audio.state!=='running'||sources.length!==6)return null;
            if(sources.some(source=>!source.ownerLive()||!source.attachments.some(binding=>!binding.retired&&binding.capture&&!binding.capture.closed)))return null;
            return {audioMs:audio.currentTime*1000,draws:sources.map(source=>source.native?.frameCount()??source.draws)};
        },
        beginProgramme() {
            if(stopped||terminal||programme||programmePreparing||audio.state!=='running'||sources.length!==6||sources.some(source=>
                !source.ownerLive()||!source.attachments.some(binding=>!binding.retired&&binding.capture&&!binding.capture.closed)))
                throw Error('One running original programme requires six actual original captures');
            if (nativeFirefoxVideo) {
                programmePreparing = true;
                return (async () => {
                    await Promise.all(sources.map(source=>source.native.prepareProgramme()));
                    const anchors = await Promise.all(sources.map(source=>source.native.startProgramme()));
                    const origin = anchors.reduce((sum, at)=>sum+at,0) / anchors.length;
                    const until = origin-performance.now();
                    if (until <= 0 || stopped || terminal) throw new Error('Original native source missed the shared audio start');
                    return startProgramme(audio.currentTime + until / 1000, origin, anchors);
                })();
            }
            // Capture these coordinates once; never rebase after movement or
            // stalled audio. The monotonic terminal remains fixed either way.
            return startProgramme(audio.currentTime+.1, performance.now()+100);
        },
        close() {
            return closing??=(async()=>{
                stopped=true;stopSources();
                await audio.close();
                if(cleanupFailures)throw Error('Source capture cleanup failed');
                for(const source of sources){
                    if (source.canvas) {source.canvas.width=0;source.canvas.height=0;}
                }
            })();
        },
        retireReferences(){return referenceRetirement??=(async()=>{
            await owner.close();await Promise.allSettled([...starts]);
            if(starts.size||bindings.size||sources.some(source=>source.attachments.some(binding=>
                !binding.retired||(binding.capture&&binding.capture.closed!==true))))
                throw Error('Original source capture ownership still pending');
            const snapshot=owner.observation();
            const freeze=value=>{if(value&&typeof value==='object'){for(const child of Object.values(value))freeze(child);Object.freeze(value);}return value;};
            retiredSnapshot=freeze(snapshot);
            sources.length=0;audio=undefined;
            return Object.freeze({joined:true,released:true,source_snapshot:retiredSnapshot});
        })();},
        observation:()=>retiredSnapshot??({capture_input_mode:owner.captureInputMode,video_track_ownership:'sdk-per-connection',audio_context_ownership:'original-source-owner',real_time_audio_state:audio.state,programme:programme??null,source_terminal:terminal,cleanup_failures:cleanupFailures,
            source_audio_elapsed_ms:programme?(audio.currentTime-programme.audioOriginSeconds)*1000:null,
            video_source_timing:{
                scope:'Shared original programme draw timing before capture',
                threshold_ms:videoDrawGapThresholdMs, limit:videoDrawGapLimit,
                gaps:videoDrawGaps.map(gap=>({...gap})), omitted:omittedVideoDrawGaps,
            },
            sources:sources.map(source=>({index:source.index,source_id:source.sourceId,draws:source.native?.frameCount()??source.draws,
                canvas_capture_mode:source.native ? null : source.canvasCaptureMode,
                capture_started:Boolean(source.capture),programme_draws:source.programmeDraws,
                skipped_programme_frames:source.skippedProgrammeFrames,maximum_draw_gap_ms:source.maximumDrawGapMs,
                pulse_ordinals:[...source.pulseOrdinals],last_programme_frame:source.lastProgrammeFrame,
                original_source_owner_live:source.ownerLive(),original_source_timer_active:source.timer!==undefined||programmeTimer!==undefined,
                original_source_retired:source.retired,original_oscillator_ended:source.oscillatorEnded,
                original_canvas_backing_released:source.canvas?.width===0&&source.canvas?.height===0,
                attachments:source.attachments.map(binding=>({connection_id:binding.connectionId,retired:binding.retired,
                    ...(binding.publicContext?{public_context:{...binding.publicContext}}:{}),
                    capture_started:Boolean(binding.capture)}))})),
            scope:'Generated source and capture ownership only. No decoded receive, movement or profile-quality pass.'}),
    };
    return owner;
}
