import {test} from 'node:test';
import assert from 'node:assert/strict';
import {DecodedRoute,pcmIdentity,browserMatrixObservation} from '../lib/browser_matrix_observation.mjs';
import {markerFrames} from '../video/marker_calibration.mjs';
import {transitionCoverage,cleanBinDurations} from '../lib/media_transition_coverage.mjs';

async function rtcRenderFixture(run){
    const keys=['document','AudioContext','MediaStreamAudioSourceNode','AudioWorkletNode','CanvasRenderingContext2D','HTMLVideoElement','connectPeerTag'];
    const saved=Object.fromEntries(keys.map(key=>[key,globalThis[key]]));
    const nodes=[],renders=[],closedOwners=[],tags=[];
    let release;
    const rendering=new Promise(resolve=>{release=resolve;});
    class MediaStreamAudioSourceNode {
        constructor(context){this.context=context;}
        connect(){}
        disconnect(){}
    }
    class AudioContext {
        state='running';destination={};audioWorklet={addModule:async()=>{}};
        createMediaStreamSource(){return new MediaStreamAudioSourceNode(this);}
        createGain(){return {gain:{value:1},connect(){},disconnect(){}};}
    }
    class AudioWorkletNode {
        port={postMessage(){},close(){}};
        constructor(){nodes.push(this);}
        connect(){}disconnect(){}
    }
    class CanvasRenderingContext2D {
        constructor(canvas){this.canvas=canvas;}
        drawImage(){}
    }
    class HTMLVideoElement {
        videoWidth=640;videoHeight=360;
        requestVideoFrameCallback(callback){this.callback=callback;return 1;}
    }
    class Rtc {
        constructor(id,{wait=false,failure}={}){
            this.input={connectionId:id};this.peer={id};this.wait=wait;this.failure=failure;
        }
        capture(){return 'original-capture';}
        async render(input,options){
            renders.push({id:this.input.connectionId,input,options});
            if(this.failure)throw this.failure;
            const context=new AudioContext();context.createMediaStreamSource({}).connect(context.destination);
            if(this.wait)await rendering;
            const id=this.input.connectionId;
            let ended=false,finish,retire;
            const finished=new Promise(resolve=>{finish=resolve;});
            const retirement=new Promise(resolve=>{retire=resolve;});
            return {finished,retirement,close(){
                if(ended)return;ended=true;closedOwners.push(id);finish();
                retire(Object.freeze({connectionId:id,scope:'renderer-local',audioGraph:'closed',outputsDetached:true}));
            }};
        }
    }
    class Renderer {audio(){}video(){}}
    const canvases=[];
    Object.assign(globalThis,{AudioContext,MediaStreamAudioSourceNode,AudioWorkletNode,CanvasRenderingContext2D,HTMLVideoElement,
        connectPeerTag:(peer,id)=>{tags.push({peer,id});return true;},
        document:{createElement(){const canvas={getContext:()=>({drawImage(){},getImageData:()=>({data:new Uint8ClampedArray(128*72*4).fill(100)})})};canvases.push(canvas);return canvas;}}});
    const {browserMatrixPlan}=await import('../lib/browser_matrix_admission.mjs');
    const plan=browserMatrixPlan();
    const observer=browserMatrixObservation(Renderer,plan,undefined,Rtc);
    const connection=(id,options)=>{
        const rtc=new Rtc(id,options);
        return {id,rtc,streams:{byId:id=>({id})},render:(input,request)=>rtc.render(input,request)};
    };
    const flush=async()=>{for(let i=0;i<8;i++)await Promise.resolve();};
    const audio=(node,timestamp)=>node.port.onmessage({data:{type:'pcm',samples:tone(1100),timestamp}});
    try{await run({observer,plan,connection,nodes,renders,closedOwners,tags,canvases,release,flush,audio,Renderer});}
    finally{
        release();await observer.close();
        for(const key of keys)if(saved[key]===undefined)delete globalThis[key];else globalThis[key]=saved[key];
    }
}

test('initial RTC render promises start before later offers and the programme barrier joins each same owner',()=>rtcRenderFixture(async f=>{
    const state={connections:f.plan.routes.map(route=>f.connection(route.connection,
        route.index===0?{wait:true}:undefined))};
    const options={timeoutMs:8000};
    f.observer.startInitialConnection(0,state.connections[0],options);
    await f.flush();
    assert.deepEqual(f.renders.map(row=>row.id),[state.connections[0].id]);
    assert.equal(f.renders[0].options,options,'Keep the original initial render budget');
    f.audio(f.nodes[0],0);
    assert.equal(f.observer.report().routes[0].audio.decoded_seconds,0,
        'Actual startup before programme origin grants no measured frames');
    for(const route of f.plan.routes.slice(1))
        f.observer.startInitialConnection(route.index,state.connections[route.index],options);
    await f.flush();
    assert.equal(f.renders.length,6,'A pending first play must not prevent later original receivers from starting');
    let joined=false;
    const barrier=f.observer.initial(state,options).then(()=>{joined=true;});
    await f.flush();
    assert.equal(joined,false,'The original all-six barrier still awaits pending play');
    f.release();await barrier;
    assert.deepEqual(f.renders.map(row=>row.id),state.connections.map(value=>value.id));
    assert.equal(f.nodes.length,6,'No second decoder graph at the final barrier');
    const closed=await f.observer.close();
    assert.equal(closed.joined,true);
    assert.equal(new Set(f.closedOwners).size,6,'Close every exact original renderer once');
}));

test('initial RTC render refusal retains earlier owners for cleanup and cannot be retried by the final barrier',()=>rtcRenderFixture(async f=>{
    const failure=Object.assign(Error('Original initial render refused'),{kind:'media'});
    const state={connections:f.plan.routes.map(route=>f.connection(route.connection,
        route.index===0?{wait:true}:route.index===1?{failure}:undefined))};
    f.observer.startInitialConnection(0,state.connections[0],{timeoutMs:8000});
    f.observer.startInitialConnection(1,state.connections[1],{timeoutMs:8000});
    await f.flush();
    assert.throws(()=>f.observer.startInitialConnection(2,state.connections[2],{timeoutMs:8000}),
        error=>error===failure,'An observed original refusal prevents later decoder startup');
    const barrier=f.observer.initial(state,{timeoutMs:8000});
    void barrier.catch(()=>{});
    assert.deepEqual(f.renders.map(row=>row.id),state.connections.slice(0,2).map(value=>value.id));
    let joined=false;
    const closing=f.observer.close().then(value=>{joined=true;return value;});
    await f.flush();
    assert.equal(joined,false,'Failure cleanup must join an earlier pending original render');
    f.release();
    await assert.rejects(barrier,error=>error===failure);
    const closed=await closing;
    assert.deepEqual(f.closedOwners,[state.connections[0].id],
        'Later refusal cannot skip an earlier actual render owner');
    assert.equal(closed.joined,false,'No retirement proof may be inferred for refused startup');
    assert.ok(closed.retained_surfaces>0);
}));

test('RTC public rendering waits for validated activation and observes its first output before startup resolves',()=>rtcRenderFixture(async f=>{
    const old=f.connection('old'),target=f.connection('target');
    await f.observer.attach(0,old,{audio:'old-audio',video:'old-video',active:true},{timeoutMs:500});
    f.observer.start({originMs:performance.now()-2000});await f.flush();
    f.audio(f.nodes[0],0);
    assert.equal(f.observer.report().quality_profile, 'connect/decoded-audio-quality/3');
    assert.equal(f.observer.report().metric_scope, 'measurable-decoded-quality-source-quanta-diagnostic');
    assert.equal(f.observer.report().original_source_sample_coverage_proved, false);
    await f.observer.attach(0,target,{audio:'target-audio',video:'target-video'},{timeoutMs:400});
    assert.deepEqual(f.renders.map(row=>row.id),['old'],'Private candidate must not create public playback');
    assert.equal(target.rtc.capture(),'original-capture');
    assert.ok(f.tags.some(row=>row.id==='target'&&row.peer===target.rtc.peer),'Capture diagnostics retain exact private peer identity');
    target.rtc.wait=true;
    const options={timeoutMs:123},activation=f.observer.activate(0,'target',options);
    await f.flush();
    assert.equal(f.renders.at(-1).options,options,'Use the original remaining movement budget');
    f.audio(f.nodes[1],20000);
    f.audio(f.nodes[0],40000);
    assert.equal(f.observer.report().routes[0].audio.decoded_seconds,.04,
        'First actual public target output counts while startup resolves; retired old output is excluded');
    assert.throws(()=>f.observer.activate(0,'target',options),'One renderer activation per original binding');
    f.release();await activation;
}));

test('early RTC renderer records the signed physical video cut before terminal activation and never records it twice',()=>rtcRenderFixture(async f=>{
    const old=f.connection('old'),target=f.connection('target',{wait:true});
    await f.observer.attach(0,old,{audio:'old-audio',video:'old-video',active:true},{timeoutMs:500});
    f.observer.start({originMs:performance.now()-2000});
    await f.observer.attach(0,target,{audio:'target-audio',video:'target-video'},{timeoutMs:400});
    const publication={operationId:'original-move',previous:'old'};
    f.observer.prepareHandoff(0,'target',{timeoutMs:300},publication);await f.flush();
    const input=f.renders.at(-1).input;
    const selection={operationId:'original-move',sourceConnectionId:'old',targetConnectionId:'target',targetGeneration:2};
    input.onReplacementAudio(selection);
    const cuts=()=>f.observer.report().routes[0].video.transition_coverage.original_public_cuts;
    assert.equal(cuts().length,0,'Selected audio and hidden decoded B do not publish video');
    const select=()=>input.onReplacementVideo({...selection,receiverVideoRelease:{profile:'connect-receiver-video-release-v1'}});
    assert.throws(select,/First successful public paint/);
    const source=new HTMLVideoElement();
    const context=new CanvasRenderingContext2D(input.video[0].canvas);
    source.requestVideoFrameCallback(()=>{
        context.drawImage(source,0,0,640,360);
        assert.equal(cuts().length,0,'Draw alone grants no authority');
        select();
    });
    source.callback(performance.now(),{mediaTime:1,presentedFrames:1,width:640,height:360});
    const originalCuts=cuts();assert.equal(originalCuts.length,1);assert.equal(originalCuts[0].id,'target');
    assert.throws(()=>input.onReplacementVideo({...selection,receiverVideoRelease:{profile:'connect-receiver-video-release-v1'}}));
    f.release();await f.observer.activate(0,'target',{timeoutMs:200},publication);
    assert.deepEqual(cuts(),originalCuts,'Later same-root completion cannot move the actual public cut');
}));

test('an unactivated RTC candidate releases surfaces without claiming a renderer or starting playback',()=>rtcRenderFixture(async f=>{
    await f.observer.attach(0,f.connection('private-only'),{audio:'audio',video:'video'},{timeoutMs:500});
    const result=await f.observer.close();
    assert.deepEqual(f.renders,[]);assert.deepEqual(f.closedOwners,[]);
    assert.equal(result.owners,0);assert.equal(result.retained_surfaces,0);assert.equal(result.joined,true);
    assert.ok(f.canvases.every(canvas=>canvas.width===0&&canvas.height===0));
    assert.throws(()=>f.observer.activate(0,'private-only',{}));
}));

test('RTC observer close joins an in-flight original render activation before releasing its borrower',()=>rtcRenderFixture(async f=>{
    await f.observer.attach(0,f.connection('target',{wait:true}),{audio:'audio',video:'video'},{timeoutMs:500});
    const activation=f.observer.activate(0,'target',{timeoutMs:100});
    await f.flush();
    const closing=f.observer.close();let joined=false;closing.then(()=>{joined=true;});
    await f.flush();assert.equal(joined,false);assert.deepEqual(f.closedOwners,[]);
    f.release();await activation;
    const result=await closing;
    assert.equal(result.joined,true);assert.deepEqual(f.closedOwners,['target']);
    assert.equal(result.retained_surfaces,0);
}));

test('failed public RTC render activation remains a failure with unconfirmed borrower cleanup',()=>rtcRenderFixture(async f=>{
    const failure=Object.assign(Error('Original render failure'),{kind:'media'});
    await f.observer.attach(0,f.connection('target',{failure}),{audio:'audio',video:'video'},{timeoutMs:500});
    await assert.rejects(f.observer.activate(0,'target',{timeoutMs:100}),error=>error===failure);
    assert.ok(f.observer.report().routes[0].invalid.includes('Original public RTC render activation failed'));
    const result=await f.observer.close();
    assert.equal(result.joined,false,'A rejected render supplies no original retirement receipt');
    assert.equal(result.retained_surfaces,2);
    assert.equal(result.measurement_working_state.retired,false);
    assert.equal(result.measurement_working_state.retained.invalid_entries,1);
}));
const tone=(hz,amplitude=.05,offset=0)=>Float32Array.from({length:960},(_,i)=>amplitude*Math.sin(2*Math.PI*hz*(i+offset)/48000));
test('bounded boundary evidence retains a late unidentified block ahead of quiet known audio',()=>{
    const route=new DecodedRoute(0,1);route.start(0);
    for(let i=0;i<33;i++)route.audioFrame('original',i*20000,1000+i*20,tone(660,.02));
    const foreign=tone(440);
    route.audioFrame('original',660000,1660,foreign);
    const report=route.report(),diagnostic=report.audio_boundary_diagnostics;
    assert.equal(diagnostic.events.length,32);
    assert.equal(diagnostic.omitted,2);
    assert.equal(diagnostic.events.at(-1).original_timestamp_us,660000);
    assert.equal(diagnostic.events.at(-1).identity.source_identified,false);
    assert.equal(report.audio.bad_identity_frames,1);
});
test('decoded identity refuses silence and another participant rather than trusting expected frequency',()=>{
    assert.equal(pcmIdentity(tone(660),1).identified,true);
    assert.equal(pcmIdentity(tone(440),1).identified,false);
    assert.equal(pcmIdentity(new Float32Array(960),1).identified,false);
});
function observed({gap=false,duplicate=false,videoDuplicate=false,interruptionMs=0,cutMs=null,videoGap=false,wrongSource=false,rtcPresentation=false,rtcSourceFrameWitness=false,audioArrivalStepMs=0,audioDelayMs=0,quantumAttribution=null,audioSamples=null,omitAudioIndices=[]}={}){
    const route=new DecodedRoute(0,1,{rtcSourceFrameWitness});route.start(1000);const pulses=markerFrames().map(frame=>frame/30);
    if(rtcSourceFrameWitness)route.publicOwnerIntervals=[
        {owner:'original',receive_stream_id:'video',start_ms:0,end_ms:15000},
        {owner:'target',receive_stream_id:'video',start_ms:15000,end_ms:null},
    ];
    if(cutMs!==null){const cut={id:'original-validated-target',atMs:cutMs};route.audioCuts.push(cut);route.videoCuts.push(cut);}
    const gapSeconds=(gap?500:interruptionMs)/1000;
    const high=at=>pulses.some(start=>at>=start&&at<start+.1);
    for(let i=0;i<3100;i++){
        const at=i*.02;if(at>=15&&at<15+gapSeconds)continue;
        if(omitAudioIndices.includes(i))continue;
        const originalPcm=tone(wrongSource&&i===1000?440:660,high(at)?.7:.05,i*960),time=1000+at*1000+10;
        const pcm=audioSamples?audioSamples(i,at,originalPcm):originalPcm;
        const arrival = audioArrivalStepMs ? 1000 + Math.floor((time - 1000) / audioArrivalStepMs) * audioArrivalStepMs : time;
        let native = null;
        if (quantumAttribution) {
            const shifted = i - (quantumAttribution === 'overlap' && i >= 750 ? 1 : 0);
            const reportSecond = Math.floor(shifted / 50);
            const originUs = BigInt(Math.round((performance.timeOrigin + 1000) * 1000));
            const originNtp = ((originUs / 1000000n + 2208988800n) << 32n)
                + ((originUs % 1000000n) << 32n) / 1000000n;
            native = {profile:'connect/native-decoded-sequence/1', ssrc:7, rtpTimestamp:shifted*960,
                identity:{profile:'native-sequence-cursor/1', physical_incarnation:(i<750?'1':'2').padStart(32,'0'),
                    connection_generation:i<750?1:2, stream_generation:1}};
            if (quantumAttribution !== 'unbound') {
                const phase = quantumAttribution === 'ambiguous' && reportSecond % 2 ? (1n << 32n)/50n : 0n;
                native.sourceClock = {ntp:(originNtp + (BigInt(reportSecond) << 32n) + phase).toString(),
                    rtpTimestamp:reportSecond*48000};
            }
        }
        route.audioFrame(i<750?'original':'target',i*20000,arrival+audioDelayMs,pcm,null,native);
        if(duplicate&&i===1000)route.audioFrame('target',i*20000,time+.1,pcm,null,native);
    }
    for(let i=0;i<1860;i++){
        const at=i/30,pulse=high(at),gray=Array(64).fill(pulse?255:100);
        if(videoGap&&at>=15&&at<15+gapSeconds)continue;
        if(!pulse){gray[0]=200;gray[1]=40;gray[8]=40;gray[9]=200;}
        const presentation = rtcPresentation ? {profile:'connect/rtc-video-presentation/1',
            element_id:i<450?1:2, presentedFrames:i<450?i+1:i-449, mediaTime:0, rtpTimestamp:i*3000} : null;
        if(rtcSourceFrameWitness)Object.assign(presentation,{connection_id:i<450?'original':'target',stream_id:'video',track_id:'track'});
        route.videoFrame(i<450?'original':'target',rtcPresentation?0:Math.round(at*1e6),
            1000+at*1000+15,gray,new Uint8Array([i%256]),640,360,null,presentation);
        if(rtcSourceFrameWitness)route.video.at(-1).sourceFrameIdentity={ordinal:i};
        if(videoDuplicate&&i===1000)route.videoFrame('target',Math.round(at*1e6),
            1000+at*1000+15.1,gray,new Uint8Array([i%256]),640,360);
    }
    return route.report();
}
test('complete RTC video evidence survives audio and A/V quality failures',()=>{
    for(const failure of [{wrongSource:true},{audioDelayMs:500}]){
        const report=observed({rtcPresentation:true,rtcSourceFrameWitness:true,...failure});
        assert.equal(report.video.original_source_frame_witness.collection_passed,true);
        if(failure.wrongSource)assert.equal(report.audio.passed,false);
        else assert.notEqual(report.sync.status,'passed');
        assert.equal(report.collection_passed,true);
        assert.equal(report.passed,false);
    }
});
test('independent content timeline uses the fixed 60-second window across original and replacement owners',()=>{
    const report=observed();assert.equal(report.passed,true);assert.equal(report.audio.identified_seconds,60);
    assert.equal(report.video.minimum_fps,30);assert.ok(report.sync.paired>=42);
});
test('missing received audio and repeated decoded timestamp cannot be hidden by extra video or frame totals',()=>{
    const gap=observed({gap:true});assert.equal(gap.passed,false);assert.ok(gap.audio.maximum_gap_ms>=490);
    assert.ok(gap.audio.identified_seconds<59.9);
    const duplicate=observed({duplicate:true});assert.equal(duplicate.passed,false);assert.equal(duplicate.audio.duplicate_frames,1);
});

test('contract-bounded measured handoff gaps preserve raw loss and clean quality separately',()=>{
    for(const interruptionMs of [100,400]){
        const report=observed({interruptionMs,cutMs:15050,videoGap:true});
        assert.equal(report.passed,true,JSON.stringify({audio:report.audio.passed,video:report.video.passed,sync:report.sync.status,envelope:report.sync.audio_envelope.status}));
        assert.ok(report.audio.identified_seconds<60);
        if(interruptionMs===400){
            assert.equal(report.audio.transition_coverage.transitions.length,1);
            assert.ok(report.audio.maximum_gap_ms>200);
            assert.ok(report.video.minimum_fps<24);
            assert.equal(report.sync.audio_envelope.onset_state_crossed_transition,false);
        }
    }
});

test('handoff accounting refuses over-one-second gaps and equal gaps away from original cuts',()=>{
    for(const options of [{interruptionMs:1100,cutMs:15050},{interruptionMs:400},
        {interruptionMs:400,cutMs:16000}]){
        const report=observed({...options,videoGap:true});
        assert.equal(report.passed,false);
        assert.equal(report.audio.transition_coverage.transitions.length,0);
    }
});

test('handoff coverage grants no exception for wrong source or duplicate original outputs',()=>{
    for(const failure of [{wrongSource:true},{duplicate:true}]){
        const report=observed({interruptionMs:400,cutMs:15050,videoGap:true,...failure});
        assert.equal(report.passed,false);
        assert.equal(report.audio.transition_coverage.transitions.length,1);
    }
});

test('transition accounting requires bounded ordered actual cuts and excludes ambiguous or edge gaps',()=>{
    const options={startMs:0,endMs:2000,frameMs:20,minimumGapMs:200};
    for(const cuts of [[{id:'a',atMs:800},{id:'a',atMs:900}],
        [{id:'a',atMs:900},{id:'b',atMs:800}],[{id:'a',atMs:NaN}]])
        assert.throws(()=>transitionCoverage([20,40,440],cuts,options));
    const ambiguous=transitionCoverage([20,40,440],[{id:'a',atMs:100},{id:'b',atMs:200}],options);
    assert.equal(ambiguous.transitions.length,0);
    const edge=transitionCoverage([400,420],[{id:'a',atMs:200}],options);
    assert.equal(edge.transitions.length,0);
    const known=transitionCoverage([20,40,440],[{id:'a',atMs:200}],options);
    assert.equal(known.transition_missing_ms,380);
    assert.deepEqual(cleanBinDurations(known,0,2),[620,1000]);
});

test('original public native outputs before completed-root stay observable while true private outputs never count',async()=>{
    const {browserMatrixPlan}=await import('../lib/browser_matrix_admission.mjs');
    const {nativeIdentity,nativeBoundary,bindNativeStreams}=await import('../../sdk/tests/native_activation_fixture.mjs');
    const plan=browserMatrixPlan(),old=globalThis.document;
    class Renderer {audio(){return true;}video(){return true;}}
    globalThis.document={createElement:()=>({getContext:()=>({})})};
    const connection=id=>({id,streams:{byId:id=>({id})},render:async()=>({close(){},finished:Promise.resolve(),
        retirement:Promise.resolve(Object.freeze({connectionId:id,scope:'renderer-local',audioGraph:'not-created',outputsDetached:true}))})});
    const state={connections:plan.routes.map(route=>connection(route.connection))};
    const observer=browserMatrixObservation(Renderer,plan),renderer=new Renderer(),started=performance.now()-2000;
    const frame={sampleRate:48000,numberOfChannels:1,numberOfFrames:960,timestamp:0,copyTo:output=>output.set(tone(1100))};
    const originalNtp=(BigInt(Math.round((performance.timeOrigin+started)*1000))*(1n<<32n))/1000000n+(2208988800n<<32n);
    const native=(seq,rtp,identity)=>({profile:'connect/native-decoded-sequence/1',identity,datagramSequences:[seq],ssrc:7,rtpTimestamp:rtp,sourceClock:{ntp:originalNtp.toString(),rtpTimestamp:0}});
    try{
        await observer.initial(state,{timeoutMs:500});observer.start({originMs:started});
        const binding={connectionId:plan.routes[0].connection,streamId:plan.routes[0].audio};
        renderer.audio(binding,frame,native(0,96000,nativeIdentity(1)));
        await observer.attach(0,connection('target'),{audio:'target-audio',video:'target-video'},{timeoutMs:500});
        renderer.audio({connectionId:'target',streamId:'target-audio'},{...frame,timestamp:0},native(3,0,nativeIdentity(2,2)));
        // Genuine public original datagram arrives while the durable root reply is delayed.
        renderer.audio({connectionId:'target',streamId:'target-audio'},{...frame,timestamp:20000},native(4,96960,nativeIdentity(2,2)));
        const streams=bindNativeStreams([{strm_id:'target-audio',kind:'audio',direction:'sendrecv',stream_local_id:2},{strm_id:'target-video',kind:'video',direction:'sendonly',stream_local_id:3}],2);
        renderer.nativeActivationBoundary=nativeBoundary({recordId:'record',operationId:'move',sourceConnectionId:binding.connectionId,targetConnectionId:'target'},streams,2,3,{'target-audio':4,'target-video':4});
        observer.activate(0,'target');
        const report=observer.report();assert.equal(report.format,'connect/browser-matrix-decoded-media/2');
        assert.equal(report.routes[0].audio.decoded_seconds,.04);assert.equal(report.routes[0].audio.original_source_quantum_overlaps,0);
        // Retained physical histories never earn extra coverage for the same original source quantum.
        renderer.audio(binding,{...frame,timestamp:20000},native(1,96960,nativeIdentity(1)));
        assert.equal(observer.report().routes[0].audio.original_source_quantum_overlaps,1);
    }finally{await observer.close();globalThis.document=old;}
});

test('completed WebTransport measurement runs once and retirement still joins original diagnostics',async()=>{
    const {browserMatrixPlan}=await import('../lib/browser_matrix_admission.mjs');
    class Renderer {audio(){}video(){}}
    const original=DecodedRoute.prototype.report;
    let evaluations=0,joined=false;
    DecodedRoute.prototype.report=function(...args){evaluations++;return original.apply(this,args);};
    const stats={start(){},report:()=>({joined}),async close(){joined=true;return {joined:true};}};
    const observer=browserMatrixObservation(Renderer,browserMatrixPlan(),undefined,undefined,{webTransportStatistics:stats});
    let closed;
    try{
        assert.throws(()=>observer.finishWebTransportMeasurement(),/Completed original WebTransport/);
        observer.start({originMs:performance.now()-62000});
        const terminal=observer.finishWebTransportMeasurement();
        assert.equal(evaluations,6);
        assert.equal(terminal.webtransport_statistics.joined,false);
        assert.equal(observer.report(),terminal);
        const marks=[];
        closed=await observer.close(phase=>marks.push(phase));
        assert.equal(evaluations,6,'retirement must not classify the original decoded window twice');
        assert.equal(closed.joined,true);
        assert.ok(Object.values(closed.measurement_working_state.retained).every(value=>value===0));
        assert.deepEqual(marks,['render-starts-joined','render-retirements-joined','render-diagnostics-joined',
            'render-surfaces-cleared','render-finished-joined']);
        assert.deepEqual(observer.report().routes,terminal.routes);
        assert.equal(observer.report().webtransport_statistics.joined,true);
        assert.equal(terminal.webtransport_statistics.joined,false);
    }finally{await observer.close();DecodedRoute.prototype.report=original;}
});

test('fixture render canvases retain backing stores until their original borrower joins',async()=>{
    const {browserMatrixPlan}=await import('../lib/browser_matrix_admission.mjs');
    const old=globalThis.document,canvases=[];let finish,closed=0;
    class Renderer {audio(){}video(){}}
    globalThis.document={createElement:()=>{
        const canvas={getContext:()=>({})};canvases.push(canvas);return canvas;
    }};
    const originalFinished=new Promise(resolve=>{finish=resolve;});
    const connection={id:'owned-output',streams:{byId:id=>({id})},async render(input){
        input.video[0].canvas.width=640;input.video[0].canvas.height=360;
        return {close(){closed++;},finished:originalFinished,retirement:originalFinished.then(()=>
            Object.freeze({connectionId:'owned-output',scope:'renderer-local',audioGraph:'closed',outputsDetached:true}))};
    }};
    const observer=browserMatrixObservation(Renderer,browserMatrixPlan());
    try{
        await observer.attach(0,connection,{audio:'audio',video:'video'},{});
        const closing=observer.close();await Promise.resolve();assert.equal(closed,1);
        assert.deepEqual(canvases.map(canvas=>[canvas.width,canvas.height]),[[128,72],[640,360]]);
        finish();assert.equal((await closing).joined,true);
        assert.ok(canvases.every(canvas=>canvas.width===0&&canvas.height===0));
    }finally{finish();await observer.close();globalThis.document=old;}
});


test('renderer deadline retains original custody and cannot become a late pass',async()=>{
    const {browserMatrixPlan}=await import('../lib/browser_matrix_admission.mjs');
    const previous=globalThis.document;
    const canvases=[],phases=[];
    let finish,closeCalls=0;
    class Renderer {audio(){}video(){}}
    globalThis.document={createElement:()=>{
        const canvas={getContext:()=>({})};canvases.push(canvas);return canvas;
    }};
    const finished=new Promise(resolve=>{finish=resolve;});
    const connection={id:'stuck-graph',streams:{byId:id=>({id})},async render(){
        return {close(){closeCalls++;},finished,retirement:finished.then(()=>Object.freeze({
            connectionId:'stuck-graph',scope:'renderer-local',audioGraph:'closed',outputsDetached:true
        }))};
    }};
    const observer=browserMatrixObservation(Renderer,browserMatrixPlan());
    try{
        await observer.attach(0,connection,{audio:'audio',video:'video'},{});
        const closing=observer.close(phase=>phases.push(phase),performance.now()+50);
        await assert.rejects(closing,{name:'OriginalRendererRetirementDeadline',retirementPhase:'render-retirements'});
        assert.deepEqual(phases,['render-starts-joined']);
        assert.equal(closeCalls,1);
        assert.ok(canvases[0].width>0);
        finish();
        assert.equal(observer.close(),closing);
        await assert.rejects(observer.close(),{name:'OriginalRendererRetirementDeadline'});
        assert.equal(closeCalls,1);
    }finally{finish();globalThis.document=previous;}
});

test('real original graph close refusal retains that borrower while other proven owners release backing',async()=>{
    const {browserMatrixPlan}=await import('../lib/browser_matrix_admission.mjs');
    const previous=globalThis.document,canvases=[],closed=[];
    class Renderer {audio(){}video(){}}
    globalThis.document={createElement:()=>{
        const canvas={getContext:()=>({})};canvases.push(canvas);return canvas;
    }};
    const originalFailure=Object.assign(Error('Private detail must not be exported'),
        {name:'OriginalRendererFailure',code:'closed',kind:'transport-uncertain',certainty:'read-only'});
    const connection=(id,fail)=>({id,streams:{byId:id=>({id})},async render(input){
        input.video[0].canvas.width=640;input.video[0].canvas.height=360;
        let finish,reject,retire,refuseRetirement;const finished=new Promise((resolve,refuse)=>{finish=resolve;reject=refuse;});
        const retirement=new Promise((resolve,refuse)=>{retire=resolve;refuseRetirement=refuse;});
        return {close(){closed.push(id);if(fail){reject(originalFailure);
            refuseRetirement(Object.assign(Error('Private graph close detail'),{name:'OriginalGraphCloseFailure',code:'graph-close-refused'}));}
            else{finish();retire(Object.freeze({connectionId:id,scope:'renderer-local',audioGraph:'closed',outputsDetached:true}));}},finished,retirement};
    }});
    const observer=browserMatrixObservation(Renderer,browserMatrixPlan());
    try{
        await observer.attach(0,connection('failed-original',true),{audio:'audio',video:'video'},{});
        await observer.attach(4,connection('joined-original',false),{audio:'audio',video:'video'},{});
        const closing=observer.close(),result=await closing;
        assert.equal(observer.close(),closing,'One original close owns the same join');
        assert.deepEqual(closed,['failed-original','joined-original'],'A rejection cannot skip another original renderer');
        assert.equal(result.joined,false);assert.equal(result.playback_passed,false);assert.equal(result.owners,2);
        assert.deepEqual(result.owner_outcomes,[
            {owner_index:0,route_index:0,connection_id:'failed-original',status:'rejected',stage:'original-render-finished',
                name:'OriginalRendererFailure',code:'closed',kind:'transport-uncertain',certainty:'read-only'},
            {owner_index:1,route_index:4,connection_id:'joined-original',status:'fulfilled',stage:'original-render-finished'}]);
        assert.equal(JSON.stringify(result).includes(originalFailure.message),false);
        assert.equal(result.retirement_outcomes[0].name,'OriginalGraphCloseFailure');
        assert.equal(result.retirement_outcomes[0].code,'graph-close-refused');
        assert.equal(result.retirement_outcomes[0].stage,'original-render-retirement');
        assert.equal(result.retirement_outcomes[1].status,'fulfilled');
        assert.equal(result.retained_surfaces,2);
        assert.deepEqual(canvases.map(canvas=>[canvas.width,canvas.height]),[[128,72],[640,360],[0,0],[0,0]],
            'A failed original graph close cannot release its backing; other proven borrowers still release');
    }finally{await observer.close();globalThis.document=previous;}
});


test('semantic playback failure remains failed while the exact delayed original retirement proves local cleanup',async()=>{
    const {browserMatrixPlan}=await import('../lib/browser_matrix_admission.mjs');
    const previous=globalThis.document,canvases=[];let retire,rejectFinished;
    class Renderer {audio(){}video(){}}
    globalThis.document={createElement:()=>{const canvas={getContext:()=>({})};canvases.push(canvas);return canvas;}};
    const failure=Object.assign(Error('Original playback refusal'),{name:'PlaybackFailure',kind:'transport-uncertain',certainty:'read-only'});
    const originalRetirement=new Promise(resolve=>{retire=resolve;});
    const handle={finished:new Promise((_,reject)=>{rejectFinished=reject;}),retirement:originalRetirement,
        close(){rejectFinished(failure);}};
    const receipt=Object.freeze({connectionId:'original',scope:'renderer-local',audioGraph:'closed',outputsDetached:true});
    const connection={id:'original',streams:{byId:id=>({id})},async render(input){
        input.video[0].canvas.width=640;input.video[0].canvas.height=360;return handle;
    }};
    const observer=browserMatrixObservation(Renderer,browserMatrixPlan());
    try{
        await observer.attach(0,connection,{audio:'audio',video:'video'},{});
        // An identical-looking replacement promise cannot substitute for the
        // exact original promise the observer retained from its render handle.
        handle.retirement=Promise.resolve(receipt);
        const closing=observer.close();let settled=false;closing.then(()=>{settled=true;});
        for(let i=0;i<8;i++)await Promise.resolve();
        assert.equal(settled,false,'Pending original cleanup cannot become a fake join');
        assert.deepEqual(canvases.map(canvas=>[canvas.width,canvas.height]),[[128,72],[640,360]]);
        retire(receipt);const result=await closing;
        assert.equal(result.joined,true,'Actual graph/output cleanup is independent of semantic playback failure');
        assert.equal(result.playback_passed,false,'The original finished rejection cannot become a playback or cell pass');
        assert.equal(result.owner_outcomes[0].name,'PlaybackFailure');
        assert.equal(result.owner_outcomes[0].kind,'transport-uncertain');
        assert.equal(result.owner_outcomes[0].certainty,'read-only');
        assert.equal(result.owner_outcomes[0].status,'rejected');
        assert.equal(result.retirement_outcomes[0].status,'fulfilled');
        assert.equal(result.retained_surfaces,0);
        assert.ok(canvases.every(canvas=>canvas.width===0&&canvas.height===0));
    }finally{retire(receipt);await observer.close();globalThis.document=previous;}
});

test('foreign, mutable and missing retirement receipts cannot prove the original borrower cleanup',async()=>{
    const {browserMatrixPlan}=await import('../lib/browser_matrix_admission.mjs');
    for(const variant of ['foreign','mutable','missing']){
        const previous=globalThis.document,canvases=[];
        class Renderer {audio(){}video(){}}
        globalThis.document={createElement:()=>{const canvas={getContext:()=>({})};canvases.push(canvas);return canvas;}};
        const receipt={connectionId:variant==='foreign'?'another-owner':'original',scope:'renderer-local',audioGraph:'closed',outputsDetached:true};
        const connection={id:'original',streams:{byId:id=>({id})},async render(input){
            input.video[0].canvas.width=640;input.video[0].canvas.height=360;
            return {close(){},finished:Promise.resolve(),
                ...(variant==='missing'?{}:{retirement:Promise.resolve(variant==='mutable'?receipt:Object.freeze(receipt))})};
        }};
        const observer=browserMatrixObservation(Renderer,browserMatrixPlan());
        try{
            await observer.attach(0,connection,{audio:'audio',video:'video'},{});
            const result=await observer.close();
            assert.equal(result.playback_passed,true,'A fulfilled playback promise is not local cleanup evidence');
            assert.equal(result.joined,false,variant);assert.equal(result.retirement_outcomes[0].status,'rejected',variant);
            assert.equal(result.retained_surfaces,2,variant);
            assert.deepEqual(canvases.map(canvas=>[canvas.width,canvas.height]),[[128,72],[640,360]],variant);
        }finally{await observer.close();globalThis.document=previous;}
    }
});

test('joined observer retirement releases measurement working buffers without changing captured failure evidence',async()=>{
    for(const extraCallbacks of [false,true])await rtcRenderFixture(async f=>{
        await f.observer.attach(0,f.connection('old'),{audio:'audio',video:'video',active:true},{timeoutMs:500});
        f.observer.start({originMs:performance.now()-2000});await f.flush();
        f.audio(f.nodes[0],0);
        f.nodes[0].port.onmessage({data:{type:'pcm',samples:new Float32Array(960),timestamp:20000}});
        const renderer=new f.Renderer();
        renderer.video({connectionId:'old',streamId:'video'},
            {timestamp:30000,displayWidth:640,displayHeight:360});
        renderer.audio({connectionId:'old',streamId:'audio'},
            {sampleRate:44100,numberOfChannels:1,numberOfFrames:960,timestamp:40000});
        const report=f.observer.report(),captured=structuredClone(report);
        assert.equal(report.passed,false);assert.ok(report.routes[0].invalid.length);
        assert.equal(report.routes[0].audio_boundary_diagnostics.events.length,1);
        if(extraCallbacks){
            f.audio(f.nodes[0],60000);
            renderer.video({connectionId:'old',streamId:'video'},
                {timestamp:70000,displayWidth:640,displayHeight:360});
            renderer.audio({connectionId:'old',streamId:'audio'},
                {sampleRate:44100,numberOfChannels:1,numberOfFrames:960,timestamp:80000});
        }
        // Deliberately do not call report() again before close. A cached live
        // snapshot must not hide callbacks after that original intermediate proof.
        const closed=await f.observer.close(),working=closed.measurement_working_state;
        assert.equal(closed.joined,true);assert.ok(working,'Original joined observer must report actual working-state retirement');
        assert.equal(closed.audio_lifetime_observer.retained_taps,0,'Export actual original tap retirement, not infer it from renderer.joined');
        assert.equal(closed.audio_lifetime_observer.state_listeners_unconfirmed,0);
        assert.equal(closed.audio_lifetime_observer.observation_failures,0);
        assert.equal(closed.audio_lifetime_observer.render_finished_promises_joined,false,'Diagnostic does not invent another finished join');
        assert.deepEqual(closed.audio_lifetime_observer.hook_values_restored,{rtc_render:true,rtc_render_audio:null,rtc_capture:true,
            source_connect:true,source_disconnect:true,context_close:null,canvas_draw:true,video_frame_callback:true});
        assert.equal(working.retired,true);
        assert.equal(working.before.audio_rows,extraCallbacks?3:2);assert.equal(working.before.video_rows,extraCallbacks?2:1);
        assert.equal(working.before.duplicate_keys,extraCallbacks?5:3);assert.ok(working.before.last_pixel_bytes>0);
        assert.ok(Object.values(working.retained).every(value=>value===0));
        assert.deepEqual(report,captured,'Later callbacks and retirement preserve the intermediate failure evidence');
        const final=f.observer.report();
        assert.equal(final.routes[0].audio.decoded_seconds,extraCallbacks?.06:.04);
        assert.equal(final.routes[0].video.decoded_frames,extraCallbacks?2:1);
        assert.equal(final.routes[0].invalid.length,extraCallbacks?2:1);
        const finalLifetime=final.rtc_audio_boundary_diagnostics.lifetime;
        const capturedLifetime=captured.rtc_audio_boundary_diagnostics.lifetime;
        const {events:finalEvents,...finalLifetimeFields}=finalLifetime;
        const {events:capturedEvents,...capturedLifetimeFields}=capturedLifetime;
        assert.deepEqual(finalLifetimeFields,capturedLifetimeFields,'Lifecycle profile/bounds/capabilities remain exact');
        assert.deepEqual(finalEvents.slice(0,capturedEvents.length),capturedEvents,'Original lifecycle snapshot is not rewritten');
        const added=finalEvents.slice(capturedEvents.length);
        assert.equal(added.length,1,'Only the observed original finished settlement is added during this close');
        assert.deepEqual(added.map(({kind,owner,clock_epoch_id,context_state,context_time_seconds})=>
            ({kind,owner,clock_epoch_id,context_state,context_time_seconds})),
            [{kind:'render-finished-resolved',owner:'old',clock_epoch_id:1,context_state:'running',context_time_seconds:null}]);
        assert.ok(Number.isFinite(added[0].callback_performance_ms));
        assert.ok(added[0].callback_performance_ms>=capturedEvents.at(-1).callback_performance_ms);
        const withoutNewLifetime=value=>{
            const copy=structuredClone(value);
            delete copy.rtc_audio_boundary_diagnostics.lifetime;
            return copy;
        };
        if(!extraCallbacks)assert.deepEqual(withoutNewLifetime(final),withoutNewLifetime(captured),
            'Every original quality and raw failure field remains bit-identical; only new lifecycle evidence may append');
        assert.deepEqual(report,captured,'The previously returned full report including lifecycle remains immutable after close');
        assert.deepEqual(f.closedOwners,['old']);
    });
});


test('RTC route credits actual presented frames despite constant media time and keeps strict identity bounds', () => {
    const report = observed({rtcPresentation:true});
    assert.equal(report.passed, true);
    assert.equal(report.video.minimum_fps, 30);
    assert.equal(report.video.duplicate_frames, 0);
    assert.equal(report.video.original_source_timestamp_overlaps, 0, 'RTC presentation metadata is not native source-clock provenance');
    assert.equal(report.video.presentation_identity_diagnostics.samples.length, 16);
    assert.equal(report.video.presentation_identity_diagnostics.samples[0].mediaTime, 0);
    const route = new DecodedRoute(0, 1);
    route.start(0);
    const gray = Array(64).fill(100);
    const frame = (owner, element_id, presentedFrames) => route.videoFrame(owner, 0, 2000,
        gray, new Uint8Array([presentedFrames || 0]), 640, 360, null,
        {profile:'connect/rtc-video-presentation/1', element_id, presentedFrames, mediaTime:0});
    frame('original', 1, 2);
    for (const value of [2, 1, 0, -1, 1.5, NaN, Infinity, Number.MAX_SAFE_INTEGER + 1, undefined]) {
        assert.throws(() => frame('original', 1, value), /presentation/);
    }
    assert.throws(() => frame('another-owner', 1, 3), /presentation/);
    frame('original', 2, 1);
    frame('original', 2, 4);
    assert.equal(route.video.length, 3, 'New element identity is distinct, counter gaps never manufacture rows');
    assert.equal(route.video.every(row => row.native === null), true);
    assert.equal(route.report().video.presentation_identity_diagnostics.refusals.length, 10);
    const invalid = route.report();
    route.retireWorkingState();
    assert.equal(route.workingState().presentation_owners, 0);
    assert.equal(invalid.video.presentation_identity_diagnostics.refusals.length, 10, 'Retirement leaves captured raw diagnostics unchanged');
});


test('decoded PCM chronology accepts tied callback deliveries while retaining their original onset arrival rows', () => {
    const report = observed({audioArrivalStepMs:100});
    const envelope = report.sync.audio_envelope;
    assert.equal(envelope.status, 'observer-valid');
    assert.equal(envelope.profile, 'connect/decoded-pcm-chronology-envelope/1');
    assert.equal(envelope.original_unsegmented_callback_observer.status, 'observer-invalid');
    assert.ok(envelope.equal_resolution_arrivals > 0);
    assert.equal(envelope.maximum_sample_gap_seconds, .02);
    assert.equal(report.audio.maximum_pcm_sample_gap_ms, 20);
    assert.ok(envelope.accepted_onset_rows.length > 42);
    assert.deepEqual(envelope.accepted_edge_seconds,
        envelope.accepted_onset_rows.filter(row => row.callback_seconds >= 1).map(row => row.callback_seconds));
    assert.equal(report.audio.passed, true, 'Original callback coverage/count gates remain satisfied');
});

test('decoded PCM chronology preserves real frame gaps and rejects malformed overlapping or backward timestamps', () => {
    const route = new DecodedRoute(0, 1);
    route.start(0);
    for (let i = 0; i < 25; i++) {
        route.audioFrame('original', i * 20000, 1000 + i * 20, tone(660, i >= 15 ? .7 : .05));
    }
    route.audioFrame('original', 1000000, 1500, tone(660, .7));
    const report = route.report();
    assert.equal(report.sync.audio_envelope.status, 'observer-invalid');
    assert.ok(report.sync.audio_envelope.invalid.some(row => row.reason.includes('unobserved interval')));
    assert.equal(report.audio.maximum_pcm_sample_gap_ms, 520);
    assert.equal(report.audio.passed, false);
    route.audioFrame('original', 1000000, 1520, tone(660));
    assert.equal(route.report().audio.duplicate_frames, 1, 'Actual repeated PCM remains recorded and failed');
    for (const timestamp of [999999, 1000001, NaN, Infinity, 1.5, Number.MAX_SAFE_INTEGER + 1, undefined]) {
        assert.throws(() => route.audioFrame('original', timestamp, 1520, tone(660)), /PCM/);
    }
});

test('decoded onset validity never replaces delayed callback A/V skew with a source clock offset', () => {
    const report = observed({audioDelayMs:180});
    const envelope = report.sync.audio_envelope;
    assert.equal(envelope.status, 'observer-valid');
    assert.ok(envelope.accepted_onset_rows.length > 42);
    assert.equal(report.sync.status, 'failed');
    assert.ok(report.sync.median_abs_skew_ms > 150);
    assert.deepEqual(report.sync.audio_edge_seconds,
        envelope.accepted_onset_rows.filter(row => row.callback_seconds >= 1 && row.callback_seconds < 61).map(row => row.callback_seconds));
    assert.equal(report.passed, false);
});

test('decoded PCM epochs require actual declared identity and never rearm through stale epochs or a reset timestamp', async () => {
    const route = new DecodedRoute(0, 1);
    route.start(0);
    const clock = epoch_id => ({profile:'connect/rtc-decoded-pcm-clock/1', owner:'original', epoch_id});
    for (let i = 0; i < 20; i++) {
        route.audioFrame('original', i * 20000, 1000 + i * 20, tone(660, i >= 15 ? .7 : .05), null, null, clock(1));
    }
    assert.throws(() => route.audioFrame('original', 0, 1400, tone(660), null, null, clock(1)), /PCM/);
    route.audioFrame('original', 0, 1400, tone(660, .7), null, null, clock(2));
    assert.throws(() => route.audioFrame('original', 400000, 1420, tone(660), null, null, clock(1)), /stale.*PCM/);
    for (let i = 1; i < 25; i++) {
        route.audioFrame('original', i * 20000, 1400 + i * 20, tone(660, i >= 18 ? .7 : .05), null, null, clock(2));
    }
    const envelope = route.report().sync.audio_envelope;
    assert.equal(envelope.segments.length, 2);
    assert.equal(envelope.onset_state_crossed_owner_epoch, false);
    assert.equal(envelope.accepted_onset_rows.length, 2, 'New epoch high cannot borrow the prior low rearm');
    assert.equal(envelope.accepted_onset_rows[1].timestamp_us, 360000);
    assert.equal(envelope.accepted_onset_rows[1].callback_seconds, 1.76);
    assert.equal(envelope.accepted_onset_rows[1].clock.epoch_id, 2);
    const nativeRoute = new DecodedRoute(0, 1);
    nativeRoute.start(0);
    const native = stream_generation => ({ssrc:7, rtpTimestamp:0, identity:{profile:'native-sequence-cursor/1',
        physical_incarnation:'00000000000000000000000000000001', connection_generation:1, stream_generation}});
    nativeRoute.audioFrame('native', 0, 1000, tone(660), null, native(1));
    nativeRoute.audioFrame('native', 0, 1020, tone(660), null, native(2));
    assert.throws(() => nativeRoute.audioFrame('native', 20000, 1040, tone(660), null, native(1)), /stale.*PCM/);
    assert.deepEqual(nativeRoute.report().sync.audio_envelope.segments.map(row => row.clock.stream_generation), [1, 2]);
    const interleaved = new DecodedRoute(0, 1);
    interleaved.start(0);
    for (let i = 0; i < 31; i++) {
        for (const [owner, offset] of [['old', 0], ['new', 1]]) {
            interleaved.audioFrame(owner, i * 20000, 1000 + i * 20 + offset,
                tone(660, i >= 15 && i < 20 ? .7 : .05));
        }
    }
    const interleavedEnvelope = interleaved.report().sync.audio_envelope;
    assert.equal(interleavedEnvelope.segments.length, 2, 'Interleaved retained owners do not invent decoder epochs');
    assert.equal(interleavedEnvelope.status, 'observer-valid');
    assert.equal(interleavedEnvelope.accepted_onset_rows.length, 2);
    const {RtcpReceiveClock} = await import('../../sdk/typescript/dist/browser_rtcp.js');
    const receiveClock = new RtcpReceiveClock(() => 1000000);
    receiveClock.register(1, 48000);
    assert.equal(receiveClock.report(1, {ssrc:7, ntp:100n << 32n, rtpTimestamp:0,
        cname:'actual-clock', packets:1, octets:160}), true);
    const firstTime = receiveClock.timestamp(1, 7, 0);
    const secondTime = receiveClock.timestamp(1, 7, 960);
    assert.equal(secondTime.timestampUs - firstTime.timestampUs, 19999, 'Actual double-floor conversion is not a PCM overlap');
    const precise = new DecodedRoute(0, 1);
    precise.start(0);
    const rtp = value => ({...native(1), rtpTimestamp:value});
    precise.audioFrame('native', firstTime.timestampUs, 1000, tone(660), null, rtp(0));
    precise.audioFrame('native', secondTime.timestampUs, 1020, tone(660), null, rtp(960));
    // A later report may change the mapped timestamp while RTP position stays exact.
    precise.audioFrame('native', firstTime.timestampUs, 1040, tone(660), null, rtp(1920));
    let preciseReport = precise.report();
    assert.equal(preciseReport.audio.maximum_pcm_sample_gap_ms, 20);
    assert.equal(preciseReport.audio.duplicate_frames, 0, 'Mapped NTP duplicates never replace actual RTP identity');
    assert.equal(precise.audio[1].timestamp - precise.audio[0].timestamp, 19999);
    assert.equal(precise.audio[2].timestamp, precise.audio[0].timestamp, 'Original AudioData timestamps remain untouched');
    precise.audioFrame('native', 2000000, 1060, tone(660), null, rtp(1920));
    assert.equal(precise.report().audio.duplicate_frames, 1, 'Actual duplicate RTP remains recorded and failed');
    for (const value of [1919, 1921, 2879, -1, 1.5, NaN, 2 ** 32]) {
        assert.throws(() => precise.audioFrame('native', 2020000, 1080, tone(660), null, rtp(value)), /PCM/);
    }
    const wrapped = new DecodedRoute(0, 1);
    wrapped.start(0);
    wrapped.audioFrame('native', 1000000, 1000, tone(660), null, rtp(0xfffffc40));
    wrapped.audioFrame('native', 1019999, 1020, tone(660), null, rtp(0));
    assert.equal(wrapped.report().audio.maximum_pcm_sample_gap_ms, 20, 'One unsigned32 wrap is actual960-tick progress');
    wrapped.audioFrame('native', 1500000, 1040, tone(660), null, rtp(19200));
    assert.equal(wrapped.report().audio.maximum_pcm_sample_gap_ms, 400, 'Real RTP gaps are never rounded away');
    assert.equal(wrapped.report().audio.passed, false);
});


test('source quantum attribution is explicitly diagnostic while complete decoded media retains its quality checks', () => {
    for (const mode of ['unbound', 'overlap', 'ambiguous']) {
        const report = observed({quantumAttribution:mode});
        assert.equal(report.passed, true, mode);
        assert.equal(report.audio.passed, true, mode);
        assert.equal(report.audio.quality_profile, 'connect/decoded-audio-quality/3');
        assert.equal(report.audio.source_quantum_scope, 'diagnostic-only-source-clock-attribution');
        assert.equal(report.audio.metric_scope, 'measurable-decoded-quality-source-quanta-diagnostic');
        assert.equal(report.audio.original_source_sample_coverage_proved, false);
        if (mode === 'overlap') {
            assert.equal(report.audio.original_source_quantum_overlaps, 1);
        } else {
            assert.ok(report.audio.source_quantum_identity_unbound_or_ambiguous > 0);
            const diagnostic = report.audio.source_quantum_diagnostics;
            assert.equal(diagnostic.events.length, 16);
            assert.ok(diagnostic.omitted > 0);
            assert.equal(diagnostic.events[0].reason, mode);
            assert.equal(typeof diagnostic.events[0].origin_ntp, 'string');
            assert.equal(diagnostic.events[0].identity.profile, 'native-sequence-cursor/1');
        }
    }
});

test('diagnostic source quanta never hide actual duplicate decoded frames wrong PCM or missing media', () => {
    for (const failure of [{duplicate:true}, {wrongSource:true}, {gap:true}]) {
        const report = observed({quantumAttribution:'unbound', ...failure});
        assert.equal(report.audio.passed, false);
        assert.equal(report.passed, false);
        assert.ok(report.audio.source_quantum_identity_unbound_or_ambiguous > 0);
        if (failure.duplicate) assert.equal(report.audio.duplicate_frames, 1);
        if (failure.wrongSource) assert.equal(report.audio.bad_identity_frames, 1);
        if (failure.gap) assert.ok(report.audio.maximum_gap_ms > 220);
    }
});


function provenanceNative(rtp,sequence,{ssrc=7,generation=1}={}) {
    return {profile:'connect/native-decoded-sequence/1',ssrc,rtpTimestamp:rtp,rtpSequence:sequence,
        datagramSequences:[sequence+100],identity:{profile:'native-sequence-cursor/1',
            physical_incarnation:'00000000000000000000000000000001',connection_generation:1,
            stream_generation:generation},sourceClock:{ntp:'1234',rtpTimestamp:0}};
}
function provenanceRoute(){const route=new DecodedRoute(0,1);route.start(0);return route;}
function provenanceFrame(route,at,rtp,sequence,options={}){
    const native=provenanceNative(rtp,sequence,options);
    route.audioFrame(options.owner??'original',sequence*20000,at,tone(660),null,native);
    return native;
}

test('audio provenance distinguishes a same-epoch PCM hole from callback batching or callback delay',()=>{
    const gap=provenanceRoute();
    provenanceFrame(gap,1000,0,1);provenanceFrame(gap,1001,960,2);provenanceFrame(gap,1001,3840,5);
    const report=gap.report(),witness=report.audio_provenance_diagnostics.gaps;
    assert.equal(witness.length,1);assert.equal(witness[0].pcm_step_ms,60);
    assert.equal(witness[0].previous.callback_seconds,witness[0].current.callback_seconds);
    assert.equal(witness[0].previous.native_rtp_timestamp,960);
    assert.equal(witness[0].current.native_rtp_timestamp,3840);
    assert.equal(witness[0].previous.native_rtp_sequence,2);
    assert.deepEqual(witness[0].current.native_datagram_sequences,[105]);
    assert.equal(report.audio.maximum_pcm_sample_gap_ms,60);
    const delayed=provenanceRoute();
    provenanceFrame(delayed,1000,0,1);provenanceFrame(delayed,1200,960,2);
    assert.deepEqual(delayed.report().audio_provenance_diagnostics.gaps,[],
        'A delayed callback with contiguous original PCM is not a source-position hole');
});

test('audio provenance never measures a gap across actual SSRC, owner or declared stream epochs',()=>{
    const route=provenanceRoute();
    provenanceFrame(route,1000,0,1);provenanceFrame(route,1020,960,2);
    provenanceFrame(route,1200,900000,3,{ssrc:8});
    provenanceFrame(route,1400,1900000,4,{ssrc:8,generation:2});
    provenanceFrame(route,1600,2900000,5,{ssrc:8,generation:2,owner:'target'});
    assert.deepEqual(route.report().audio_provenance_diagnostics.gaps,[]);
    provenanceFrame(route,1620,2902880,6,{ssrc:8,generation:2,owner:'target'});
    const pair=route.report().audio_provenance_diagnostics.gaps[0];
    assert.equal(pair.previous.owner,'target');assert.equal(pair.current.owner,'target');
    assert.deepEqual(pair.previous.clock,pair.current.clock);assert.equal(pair.pcm_step_ms,60);
});

test('audio provenance retains exact included window edges and leaves native quality scores unchanged',()=>{
    const full=provenanceRoute(),without=provenanceRoute();
    for(const [i,at]of [980,1000,60980,61000,61020].entries()){
        const native=provenanceNative(i*960,i+1);
        full.audioFrame('original',i*20000,at,tone(660),null,native);
        const bare={...native};delete bare.rtpSequence;delete bare.datagramSequences;
        without.audioFrame('original',i*20000,at,tone(660),null,bare);
    }
    const report=full.report(),edges=report.audio_provenance_diagnostics.window_edges;
    assert.equal(edges.last_before_start.callback_seconds,.98);
    assert.equal(edges.first_at_or_after_start.callback_seconds,1);
    assert.equal(edges.last_before_end.callback_seconds,60.98);
    assert.equal(edges.first_at_or_after_end.callback_seconds,61);
    const strip=({audio_provenance_diagnostics,...quality})=>quality;
    assert.deepEqual(strip(report),strip(without.report()));
    assert.equal(report.audio.decoded_seconds,.04,'Only original callbacks inside[1,61) earn existing credit');
    const filtered=full.report(row=>row.seconds!==1);
    assert.equal(filtered.audio_provenance_diagnostics.window_edges.first_at_or_after_start.callback_seconds,60.98,
        'Diagnostic window witnesses use the same existing public-membership filter');
    assert.equal(filtered.audio.decoded_seconds,.02);
});

test('audio provenance has fixed caps and detached immutable reports survive retirement',()=>{
    const route=provenanceRoute();let original;
    for(let i=0;i<40;i++)original=provenanceFrame(route,1000+i*60,i*2880,i+1);
    const report=route.report(),evidence=report.audio_provenance_diagnostics;
    assert.equal(evidence.gaps.length,32);assert.equal(evidence.omitted,7);
    assert.ok(evidence.gaps.every((pair,i)=>pair.current.row_index===i+1));
    assert.ok(Object.isFrozen(evidence)&&Object.isFrozen(evidence.gaps)&&Object.isFrozen(evidence.window_edges));
    assert.ok(Object.isFrozen(evidence.gaps[0].previous.clock));
    assert.throws(()=>evidence.gaps[0].current.native_datagram_sequences.push(99),TypeError);
    const saved=JSON.stringify(evidence);
    original.datagramSequences.push(999);original.sourceClock.ntp='5678';
    assert.equal(JSON.stringify(evidence),saved,'Valid caller metadata changes cannot mutate the detached report');
    provenanceFrame(route,3500,40*2880,41);route.report();
    assert.equal(JSON.stringify(evidence),saved,'Later observer activity never mutates returned evidence');
    route.retireWorkingState();
    assert.ok(Object.values(route.workingState()).every(value=>value===0));
    assert.equal(route.audioProvenance,null);
    assert.equal(JSON.stringify(evidence),saved,'Retirement releases working roots without erasing original reports');
});


test('bounded duplicate-video evidence preserves original identities and failure through retirement without inventing packet causality',()=>{
    const baseline=observed(),repeated=observed({videoDuplicate:true});
    assert.equal(baseline.passed,true);
    assert.equal(repeated.video.passed,false);assert.equal(repeated.video.duplicate_frames,1);
    assert.deepEqual(repeated.audio,baseline.audio);assert.deepEqual(repeated.sync,baseline.sync);
    assert.deepEqual(repeated.video.changing_frames_per_second,baseline.video.changing_frames_per_second,
        'No duplicate output acquires additional changing-frame credit');
    const pair=repeated.video.duplicate_diagnostics.events[0];
    assert.equal(pair.first.owner,'target');assert.equal(pair.current.owner,'target');
    assert.equal(pair.first.row_index,1000);assert.equal(pair.current.row_index,1001);
    assert.equal(pair.first.original_timestamp_us,Math.round(1000/30*1e6));
    assert.equal(pair.first.original_timestamp_us,pair.current.original_timestamp_us);
    assert.ok(pair.current.callback_seconds>pair.first.callback_seconds);
    assert.equal(pair.first.native,null);assert.equal(pair.current.native,null);
    assert.equal(pair.first.presentation,null);assert.equal(pair.current.presentation,null);

    const route=new DecodedRoute(0,1);route.start(0);
    const gray=Array(64).fill(100),pixels=new Uint8Array([1]);
    const firstNative={profile:'connect/native-decoded-sequence/1',ssrc:7,rtpTimestamp:90,rtpSequence:1,datagramSequences:[101]},
        currentNative={profile:'connect/native-decoded-sequence/1',ssrc:7,rtpTimestamp:91,rtpSequence:2,datagramSequences:[102]};
    const add=(owner,stamp,at,native=null)=>route.videoFrame(owner,stamp,at,gray,pixels,640,360,native);
    add('original',99,2000,firstNative);
    add('different-owner',99,2010);
    add('original',200,2020);
    assert.equal(route.videoDuplicateEvents.length,0,'Neither another owner nor repeated pixels with distinct timestamps collides');
    add('original',99,2030,currentNative);
    for(let i=0;i<19;i++)add('original',99,2040+i,currentNative);
    const report=route.report(),diagnostic=report.video.duplicate_diagnostics,saved=JSON.stringify(diagnostic);
    assert.equal(report.video.duplicate_frames,20);assert.equal(report.video.passed,false);
    assert.equal(diagnostic.events.length,16);assert.equal(diagnostic.omitted,4);
    assert.equal(diagnostic.source_frame_bits,null,'No unverified overlay format becomes source identity');
    const witness=diagnostic.events[0];
    assert.equal(witness.first.row_index,0);assert.equal(witness.current.row_index,3);
    assert.equal(witness.first.native.rtp_timestamp,90);assert.equal(witness.current.native.rtp_timestamp,91,
        'Original equal decoded timestamps do not manufacture equal RTP timestamps');
    assert.deepEqual(witness.first.native.datagram_sequences,[101]);assert.deepEqual(witness.current.native.datagram_sequences,[102]);
    assert.equal(route.report(row=>row.owner!=='original').video.duplicate_diagnostics.events.length,0,
        'The same original inclusion filter excludes both diagnostic owners');
    assert.equal(route.report(row=>row.seconds>2.01).video.duplicate_diagnostics.events.length,0,
        'A filtered-out first observation cannot become diagnostic evidence');
    firstNative.datagramSequences.push(999);currentNative.rtpTimestamp=999;
    assert.equal(JSON.stringify(diagnostic),saved,'Captured original headers are detached from caller metadata');
    assert.ok(Object.isFrozen(diagnostic)&&Object.isFrozen(diagnostic.events)&&Object.isFrozen(witness.first.native));
    assert.throws(()=>witness.current.native.datagram_sequences.push(999),TypeError);
    route.retireWorkingState();assert.ok(Object.values(route.workingState()).every(value=>value===0));
    assert.equal(JSON.stringify(diagnostic),saved,'Retirement releases working roots without erasing original duplicate evidence');
});


test('source recognition distinguishes all six logical route tones from unchanged usable energy',()=>{
    const frequencies=[440,660,880,1100],sources=[0,1,2,3,0,1];
    for(const source of sources)for(const amplitude of [.00005,.0005,.001,.002,.05])for(const phase of [0,.17,.41,.83]){
        const samples=Float32Array.from({length:960},(_,i)=>amplitude*Math.sin(2*Math.PI*(frequencies[source]*i/48000+phase)));
        const identity=pcmIdentity(samples,source);
        assert.equal(identity.source_identified,true,JSON.stringify({source,amplitude,phase}));
        assert.equal(identity.identified,identity.rms**2>1e-6,'Quiet recognition must not earn usable volume credit');
        if(amplitude<=.001)assert.equal(identity.identified,false);
    }
});
test('source recognition still refuses literal zero, quiet foreign tones and unrecognized quiet mixtures',()=>{
    const frequencies=[440,660,880,1100];
    for(const source of [0,1,2,3,0,1]){
        assert.equal(pcmIdentity(new Float32Array(960),source).source_identified,false);
        for(const foreign of [0,1,2,3].filter(value=>value!==source)){
            const samples=tone(frequencies[foreign],.0005,37);
            assert.equal(pcmIdentity(samples,source).source_identified,false,'A quiet other participant is still wrong');
            assert.equal(pcmIdentity(samples,foreign).source_identified,true);
            assert.equal(pcmIdentity(samples,foreign).identified,false);
        }
        const mixture=Float32Array.from({length:960},(_,i)=>frequencies.reduce((sum,hz)=>sum+.00005*Math.sin(2*Math.PI*hz*i/48000),0));
        const tinyNoise=Float32Array.from({length:960},(_,i)=>(((i*73)%127)-63)*1e-9);
        for(const samples of [mixture,tinyNoise]){
            const identity=pcmIdentity(samples,source);
            assert.equal(identity.source_identified,false,'No expected-source guess for unrecognized quiet PCM');
            assert.equal(identity.identified,false);
        }
    }
    assert.throws(()=>pcmIdentity(new Float32Array(959),0));
    const invalid=new Float32Array(960);invalid[479]=NaN;assert.throws(()=>pcmIdentity(invalid,0));
});
test('recognized quiet PCM retains exact original availability and AV timing while true zero fails identity',()=>{
    const selected=new Set();
    const quiet=observed({audioSamples:(index,at,original)=>{
        if(index>=500&&selected.size<4&&Math.max(...original.map(Math.abs))<.1)selected.add(index);
        return selected.has(index)?tone(660,.0005,index*960):original;
    }});
    assert.equal(selected.size,4);
    const zero=observed({audioSamples:(index,at,original)=>selected.has(index)?new Float32Array(960):original});
    const missing=observed({omitAudioIndices:[...selected]});
    for(const key of ['identified_seconds','maximum_gap_ms','maximum_pcm_sample_gap_ms','transition_coverage'])
        assert.deepEqual(quiet.audio[key],zero.audio[key],key);
    for(const key of ['identified_seconds','maximum_gap_ms','transition_coverage'])
        assert.deepEqual(quiet.audio[key],missing.audio[key],key);
    assert.deepEqual(quiet.sync.audio_envelope.accepted_onset_rows,zero.sync.audio_envelope.accepted_onset_rows);
    for(const key of ['median_abs_skew_ms','p95_abs_skew_ms','paired'])assert.equal(quiet.sync[key],zero.sync[key]);
    assert.equal(quiet.audio.identified_seconds,59.92);
    assert.equal(quiet.audio.decoded_seconds,60);
    assert.equal(quiet.audio.bad_identity_frames,0);
    assert.equal(quiet.audio.unusable_or_unidentified_frames,4);
    assert.equal(quiet.audio.recognized_below_energy_floor_frames,4);
    assert.equal(quiet.audio.passed,true);
    assert.equal(zero.audio.bad_identity_frames,4);
    assert.equal(zero.audio.passed,false);
});
test('recognized quiet PCM cannot spend more than the original usable coverage budget',()=>{
    const report=observed({audioSamples:(index,at,original)=>index>=500&&index<506?tone(660,.0005,index*960):original});
    assert.equal(report.audio.bad_identity_frames,0);
    assert.equal(report.audio.recognized_below_energy_floor_frames,6);
    assert.equal(report.audio.identified_seconds,59.88);
    assert.equal(report.audio.passed,false,'Six quiet20ms frames exceed unchanged100ms usable loss budget');
});
test('one quiet foreign source remains a hard failure despite otherwise sufficient coverage',()=>{
    const report=observed({audioSamples:(index,at,original)=>index===1000?tone(440,.0005,index*960):original});
    assert.equal(report.audio.identified_seconds,2999*960/48000);
    assert.equal(report.audio.bad_identity_frames,1);
    assert.equal(report.audio.recognized_below_energy_floor_frames,0);
    assert.equal(report.audio.passed,false);
});
test('recognized quiet duplicates remain hard failures and cannot create usable frame credit',()=>{
    const report=observed({duplicate:true,audioSamples:(index,at,original)=>index===1000?tone(660,.0005,index*960):original});
    assert.equal(report.audio.bad_identity_frames,0);
    assert.equal(report.audio.recognized_below_energy_floor_frames,2);
    assert.equal(report.audio.duplicate_frames,1);
    assert.equal(report.audio.identified_seconds,2999*960/48000);
    assert.equal(report.audio.passed,false);
});


test('energetic source ambiguity retains the same accepted public PCM without adding rows or retaining inactive owners',async()=>{
 const flag=Object.getOwnPropertyDescriptor(globalThis,'connectRtcAudioFacts');
 Object.defineProperty(globalThis,'connectRtcAudioFacts',{value:true,configurable:true});
 try{await rtcRenderFixture(async f=>{
  await f.observer.attach(0,f.connection('public-original'),{audio:'a',video:'v',active:true},{timeoutMs:500});
  f.observer.start({originMs:performance.now()-2000});await f.flush();assert.equal(f.nodes.length,1);
  const quiet=tone(1100,.0005),after=tone(1100,.05);
  const bad=Float32Array.from({length:960},(_,i)=>.05*Math.sin(2*Math.PI*1100*i/48000)+.05*Math.sin(2*Math.PI*880*i/48000));
  const send=(node,timestamp,samples)=>node.port.onmessage({data:{type:'pcm',timestamp,samples}});
  send(f.nodes[0],0,quiet);assert.equal(f.observer.report().rtc_audio_boundary_diagnostics.suspect_pcm.events.length,0,
   'Recognized quiet source gets no usable credit and is not an unidentified-source trigger');
  send(f.nodes[0],20000,bad);send(f.nodes[0],40000,after);
  const report=f.observer.report(),audio=report.routes[0].audio,witness=report.rtc_audio_boundary_diagnostics;
  assert.equal(audio.bad_identity_frames,1);assert.equal(audio.recognized_below_energy_floor_frames,1);
  assert.equal(audio.unusable_or_unidentified_frames,2);assert.equal(audio.decoded_seconds,.06);
  assert.equal(witness.events.length,0,'No128-sample zero run is invented for energetic nonzero ambiguity');
  assert.equal(witness.suspect_pcm.events.length,1);assert.equal(witness.suspect_pcm.complete,true);
  const event=witness.suspect_pcm.events[0];assert.equal(event.trigger,'accepted-public-source-unidentified');assert.equal(event.source_identified,false);
  assert.equal(event.owner,'public-original');assert.equal(event.current.original_worklet_timestamp_us,20000);
  assert.deepEqual(event.before.samples,Array.from(quiet));assert.deepEqual(event.current.samples,Array.from(bad));assert.deepEqual(event.after.samples,Array.from(after));
  const quality=JSON.stringify(report.routes),saved=JSON.stringify(event);bad.fill(9);quiet.fill(8);
  assert.equal(JSON.stringify(f.observer.report().routes),quality,'Retained PCM is not reclassified or added as a public row');
  assert.equal(JSON.stringify(event),saved,'The same borrowed originals are copied before caller mutation');
  await f.observer.attach(0,f.connection('prepared-only'),{audio:'pa',video:'pv'},{timeoutMs:500});
  assert.equal(f.nodes.length,1,'Private preparation creates no public diagnostic graph');
  await f.observer.activate(0,'prepared-only',{timeoutMs:500});await f.flush();assert.equal(f.nodes.length,2);
  const beforeRetired=JSON.stringify(f.observer.report().routes),events=f.observer.report().rtc_audio_boundary_diagnostics.suspect_pcm.events.length;
  send(f.nodes[0],60000,tone(440,.1));
  assert.equal(JSON.stringify(f.observer.report().routes),beforeRetired,'Inactive old owner adds no public row');
  assert.equal(f.observer.report().rtc_audio_boundary_diagnostics.suspect_pcm.events.length,events,'Inactive PCM is never copied as a new source witness');
  const closed=await f.observer.close();assert.equal(closed.joined,true);assert.equal(closed.audio_lifetime_observer.retained_taps,0);
  assert.equal(f.nodes[0].port.onmessage,null);assert.equal(f.nodes[1].port.onmessage,null);
 });}finally{if(flag)Object.defineProperty(globalThis,'connectRtcAudioFacts',flag);else delete globalThis.connectRtcAudioFacts;}
});


test('strict partial original tone is identified with sample debit while legacy rejection remains diagnostic',()=>{
    const report=observed({audioSamples:(index,at,original)=>{
        if(index!==550)return original;
        const samples=new Float32Array(960);for(let i=832;i<960;i++)samples[i]=.15*Math.sin(2*Math.PI*660*(i-832)/48000+.3);return samples;
    }});
    assert.equal(report.audio.bad_identity_frames,0);
    assert.equal(report.audio.legacy_method_diagnostics.bad_identity_frames,1);
    assert.equal(report.audio.original_sample_coverage.unavailable_zero_samples,832);
    assert.equal(report.audio.identified_seconds,(3000*960-832)/48000);
    assert.equal(report.audio.passed,true);
});
test('six genuine partial supports spend more than the SAME100ms allowance despite correct source identity',()=>{
    const report=observed({audioSamples:(index,at,original)=>{
        if(index<550||index>=556)return original;
        const samples=new Float32Array(960);for(let i=832;i<960;i++)samples[i]=.15*Math.sin(2*Math.PI*660*(i-832)/48000+.3);return samples;
    }});
    assert.equal(report.audio.bad_identity_frames,0);assert.equal(report.audio.original_sample_coverage.unavailable_zero_samples,6*832);
    assert.ok(report.audio.identified_seconds<59.9);assert.equal(report.audio.passed,false);
});
test('missing original rows and partial zeros share ONE duration allowance; no debit is forgiven by fit',()=>{
    const report=observed({omitAudioIndices:[550,551,552,553,554],audioSamples:(index,at,original)=>{
        if(index!==555)return original;const samples=original.slice();samples.fill(0,0,160);return samples;
    }});
    assert.ok(report.audio.identified_seconds<59.9);assert.equal(report.audio.passed,false);
});
test('literalzero row stays hard-unidentified even under remaining handoff or whole-window budget',()=>{
    for(const interrupted of[false,true]){
        const report=observed({...(interrupted?{interruptionMs:500,cutMs:15200}:{}),audioSamples:(index,at,original)=>index===550?new Float32Array(960):original});
        assert.equal(report.audio.bad_identity_frames,1);assert.equal(report.audio.passed,false);
        assert.equal(report.audio.legacy_method_diagnostics.bad_identity_frames,1);
    }
});

test('only the new owner’s exact paint can close a gap at the cut itself',()=>{
    const at=1000.001,times=[900,at,1200,1300],cut={id:'target',atMs:at};
    const options={startMs:880,endMs:1320,frameMs:1000/30,minimumGapMs:50};
    const paintOwners=['old','target','target','next'];
    const measured=transitionCoverage(times,[cut],{...options,paintOwners});
    assert.deepEqual(measured.transitions.map(g=>[g.last_sample_ms,g.resumed_sample_ms]),[[900,at]]);
    assert.equal(measured.maximum_clean_gap_ms,1200-at);
    const ordinary=transitionCoverage(times,[cut],options);
    assert.equal(ordinary.transitions[0].last_sample_ms,at);
    const other=transitionCoverage(times,[cut],{...options,paintOwners:['old','old','target','next']});
    assert.deepEqual(other,ordinary);
    const ambiguous=transitionCoverage(times,[{id:'other',atMs:960},cut],{...options,paintOwners});
    assert.deepEqual(ambiguous.transitions,[]);
    assert.throws(()=>transitionCoverage(times,[cut],{...options,paintOwners:[]}));
});
