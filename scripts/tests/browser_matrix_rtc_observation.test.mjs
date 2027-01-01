import {rtcAudioBoundaryDiagnostics} from '../lib/browser_matrix_rtc_audio_diagnostics.mjs';
import {DecodedRoute,pcmIdentity} from '../lib/browser_matrix_observation.mjs';
import {test} from 'node:test';
import assert from 'node:assert/strict';
import vm from 'node:vm';
import {rtcDecodedAudioWorklet,browserMatrixRtcObservation} from '../lib/browser_matrix_rtc_observation.mjs';

function processor(rate=48000){
    const messages=[];
    const context={sampleRate:rate,currentFrame:0,AudioWorkletProcessor:class{
        constructor(){this.port={postMessage:value=>messages.push(value)};}
    },registerProcessor(_name,type){context.Processor=type;}};
    vm.runInNewContext(rtcDecodedAudioWorklet,context);
    return {context,messages,owner:new context.Processor()};
}
test('RTC observer copies received PCM exactly and emits only complete original 20ms windows',()=>{
    const {context,messages,owner}=processor();
    const pcm=Float32Array.from({length:2048},(_,i)=>Math.sin(i*.031)*.17+Math.cos(i*.083)*.04);
    for(let i=0;i<pcm.length;i+=128){context.currentFrame=i;assert.equal(owner.process([[pcm.subarray(i,i+128)]]),true);}
    assert.equal(messages.length,2);
    assert.deepEqual(Array.from(messages[0].samples),Array.from(pcm.slice(0,960)));
    assert.deepEqual(Array.from(messages[1].samples),Array.from(pcm.slice(960,1920)));
    assert.equal(messages[0].timestamp,0);assert.equal(messages[1].timestamp,20000);
});
test('RTC observer never fills missing audio or combines samples across a discontinuity',()=>{
    const {context,messages,owner}=processor();
    owner.process([[new Float32Array(128).fill(1)]]);
    context.currentFrame=128;owner.process([[]]);
    context.currentFrame=256;owner.process([[new Float32Array(128).fill(2)]]);
    context.currentFrame=4096;owner.process([[new Float32Array(960).fill(3)]]);
    assert.equal(messages.length,1);assert.ok(Array.from(messages[0].samples).every(value=>value===3));
    assert.equal(messages[0].timestamp,Math.round(4096*1000000/48000));
});
test('RTC observer rejects unavailable format and stops its original processor',()=>{
    const wrong=processor(44100);assert.equal(wrong.owner.process([[new Float32Array(128)]]),false);
    assert.equal(wrong.messages[0].type,'error');
    const original=processor();original.owner.port.onmessage({data:{type:'stop'}});
    assert.equal(original.owner.process([[new Float32Array(960).fill(1)]]),false);
    assert.deepEqual(original.messages.map(value=>value.type),['stopped']);
});
test('only the actual RTC renderer is tapped and frame metadata stays bound to its original canvas',async()=>{
    const keys=['AudioContext','MediaStreamAudioSourceNode','AudioWorkletNode','CanvasRenderingContext2D','HTMLVideoElement','connectPeerStreamDescriptor'];
    const saved=Object.fromEntries(keys.map(key=>[key,globalThis[key]]));
    const nodes=[],contexts=[],audio=[],video=[],errors=[];
    const publicTrack={kind:'video',id:'public-b'},privateTrack={kind:'video',id:'private-a'},lookups=[];
    globalThis.connectPeerStreamDescriptor=(connection,direction,selector)=>{
        lookups.push({connection,direction,selector});
        return selector?.track===publicTrack?{connection_id:'original',stream_id:'public-b',track_id:publicTrack.id}:null;
    };
    class MediaStreamAudioSourceNode {
        constructor(context){this.context=context;}
        connect(){}
        disconnect(){}
    }
    class AudioContext {
        state='running';destination={};audioWorklet={addModule:async()=>{}};
        constructor(){contexts.push(this);}
        createMediaStreamSource(){return new MediaStreamAudioSourceNode(this);}
        createGain(){return {gain:{value:1},connect(){},disconnect(){}};}
    }
    class AudioWorkletNode {
        port={postMessage(){},close(){this.closed=true;}};
        constructor(){nodes.push(this);}
        connect(){}disconnect(){this.disconnected=true;}
    }
    class CanvasRenderingContext2D {constructor(canvas){this.canvas=canvas;}drawImage(){}}
    class HTMLVideoElement {
        videoWidth=640;videoHeight=360;
        requestVideoFrameCallback(callback){this.callback=callback;return 1;}
    }
    class Rtc {
        input={connectionId:'original'};
        render(){const context=new AudioContext();context.createMediaStreamSource({}).connect(context.destination);return Promise.resolve({});}
    }
    Object.assign(globalThis,{AudioContext,MediaStreamAudioSourceNode,AudioWorkletNode,CanvasRenderingContext2D,HTMLVideoElement});
    const originalRender=Rtc.prototype.render,originalDraw=CanvasRenderingContext2D.prototype.drawImage;
    const observer=browserMatrixRtcObservation(Rtc,{audio:(...args)=>audio.push(args),video:(...args)=>video.push(args),
        invalid:(...args)=>errors.push(args)});
    try{
        // A preparation readiness sink is not the public renderer and must not
        // be counted as another received audio route.
        new AudioContext().createMediaStreamSource({});
        await new Rtc().render();await Promise.resolve();
        assert.equal(nodes.length,1);
        nodes[0].port.onmessage({data:{type:'pcm',samples:new Float32Array(960).fill(.125),timestamp:42}});
        assert.equal(audio.length,1);assert.equal(audio[0][0],'original');assert.equal(audio[0][1],42);
        const canvas={},other={},context=new CanvasRenderingContext2D(canvas),otherContext=new CanvasRenderingContext2D(other);
        observer.attach('original',canvas);
        const element=new HTMLVideoElement();element.srcObject={getVideoTracks:()=>[publicTrack]};
        element.requestVideoFrameCallback(()=>{context.drawImage(element,0,0);otherContext.drawImage(element,0,0);});
        element.callback(100,{mediaTime:1.25,presentedFrames:1});
        assert.equal(video.length,1);assert.equal(video[0][0],'original');assert.equal(video[0][1],1250000);
        assert.equal(video[0][4],640);assert.equal(video[0][5],360);
        assert.equal(video[0][3],canvas,'Readback must borrow the actual completed public render, not the mutable video element');
        assert.equal(video[0][6].track_id,'public-b');assert.equal(lookups[0].selector.track,publicTrack);
        element.srcObject={getVideoTracks:()=>[privateTrack]};
        element.callback(101,{mediaTime:1.26,presentedFrames:2});
        assert.equal(video.length,2,'Actual foreign receiver draw remains recorded');assert.equal('track_id'in video[1][6],false,'A draw cannot borrow B identity from connection alone');
        element.srcObject={getVideoTracks:()=>[publicTrack,privateTrack]};
        element.callback(102,{mediaTime:1.27,presentedFrames:3});
        assert.equal(video.length,3);assert.equal('track_id'in video[2][6],false,'Multiple native tracks remain unknown');
        context.drawImage(element,0,0);assert.equal(video.length,3,'painting outside actual video callback is not decoded-frame evidence');
        assert.deepEqual(errors,[]);
    }finally{
        await observer.close();
        assert.equal(Rtc.prototype.render,originalRender);assert.equal(CanvasRenderingContext2D.prototype.drawImage,originalDraw);
        assert.ok(nodes.every(node=>node.disconnected&&node.port.closed));
        for(const key of keys)if(saved[key]===undefined)delete globalThis[key];else globalThis[key]=saved[key];
    }
});

async function warmSourceObservation(run, { own = false, measurementOrigin = null, asyncAttachment = false } = {}) {
  const names = [
    "AudioContext",
    "MediaStreamAudioSourceNode",
    "AudioWorkletNode",
    "CanvasRenderingContext2D",
    "HTMLVideoElement",
  ];
  const saved = names.map((name) => [
    name,
    Object.getOwnPropertyDescriptor(globalThis, name),
  ]);
  const nodes = [],
    audio = [],
    errors = [];
  class AudioNode {
    connect(node) {
      this.connections.push(node);
      return node;
    }
    disconnect(node) {
      this.connections = this.connections.filter((value) => value !== node);
    }
  }
  class MediaStreamAudioSourceNode extends AudioNode {
    constructor(context) {
      super();
      this.context = context;
      this.connections = [];
    }
  }
  if (own)
    Object.defineProperty(MediaStreamAudioSourceNode.prototype, "connect", {
      value: AudioNode.prototype.connect,
      writable: true,
      configurable: true,
      enumerable: false,
    });
  class AudioContext {
    state = "running";
    destination = {};
    audioWorklet = { async addModule() {} };
    createGain() {
      return { gain: { value: 0 }, connect() {}, disconnect() {} };
    }
  }
  class AudioWorkletNode {
    port = { postMessage() {}, close() {} };
    constructor() {
      nodes.push(this);
    }
    connect() {}
    disconnect() {}
  }
  class CanvasRenderingContext2D {
    drawImage() {}
  }
  class HTMLVideoElement {
    requestVideoFrameCallback() {}
  }
  const context = new AudioContext(),
    source = new MediaStreamAudioSourceNode(context),
    muted = context.createGain();
  source.connect(muted);
  class Rtc {
    input = { connectionId: "same-target" };
    render() {
      const gain = context.createGain();
      source.connect(gain);
      source.connect(gain);
      return Promise.resolve({});
    }
  }
  let ready;
  if (asyncAttachment) {
    const handoff = new Promise(resolve => { ready = resolve; });
    Rtc.prototype.connectRenderAudio = function(node, gain, destination) {
      assert.equal(destination, context.destination, "Forward the original Web Audio destination");
      node.connect(gain);
      gain.connect(destination);
    };
    Rtc.prototype.render = async function() {
      await handoff;
      this.connectRenderAudio(source, context.createGain(), context.destination);
      return {};
    };
  }
  const originalRenderAudio = Rtc.prototype.connectRenderAudio;
  Object.assign(globalThis, {
    AudioContext,
    MediaStreamAudioSourceNode,
    AudioWorkletNode,
    CanvasRenderingContext2D,
    HTMLVideoElement,
  });
  const descriptor = Object.getOwnPropertyDescriptor(
    MediaStreamAudioSourceNode.prototype,
    "connect",
  );
  const original = MediaStreamAudioSourceNode.prototype.connect;
  const observer = browserMatrixRtcObservation(Rtc, {
    measurementOrigin: () => measurementOrigin,
    audio: (...value) => audio.push(value),
    video() {},
    invalid: (...value) => errors.push(value),
  });
  try {
    await run({
      Rtc,
      context,
      source,
      muted,
      nodes,
      audio,
      errors,
      observer,
      descriptor,
      original,
      originalRenderAudio,
      ready,
      MediaStreamAudioSourceNode,
    });
  } finally {
    await observer.close();
    assert.deepEqual(
      Object.getOwnPropertyDescriptor(
        MediaStreamAudioSourceNode.prototype,
        "connect",
      ),
      descriptor,
    );
    assert.equal(MediaStreamAudioSourceNode.prototype.connect, original);
    for (const [name, value] of saved)
      if (value) Object.defineProperty(globalThis, name, value);
      else delete globalThis[name];
  }
}

test("RTC observer captures the actual already-warm source public connection once and excludes private graph connections", () =>
  warmSourceObservation(async (f) => {
    f.source.connect(f.muted);
    await Promise.resolve();
    assert.equal(f.nodes.length, 0);
    await new f.Rtc().render();
    await Promise.resolve();
    assert.equal(f.nodes.length, 1);
    assert.equal(f.source.context, f.context);
    assert.ok(f.source.connections.includes(f.nodes[0]));
    f.nodes[0].port.onmessage({
      data: {
        type: "pcm",
        samples: new Float32Array(960).fill(0.125),
        timestamp: 99,
      },
    });
    assert.equal(f.audio.length, 1);
    assert.equal(f.audio[0][0], "same-target");
    assert.equal(f.audio[0][1], 99);
    assert.deepEqual(f.errors, []);
  }));

test("RTC observer follows the exact renderer through asynchronous audio handoff", () =>
  warmSourceObservation(async (f) => {
    const receiver = new f.Rtc();
    const startup = receiver.render();
    // The same private source and an unrelated source both connect before
    // the authorized renderer resumes. Neither qualifies for public evidence.
    f.source.connect(f.muted);
    const unrelated = new f.MediaStreamAudioSourceNode(f.context);
    unrelated.connect(f.muted);
    await Promise.resolve();
    assert.equal(f.nodes.length, 0);
    f.ready();
    await startup;
    assert.equal(f.nodes.length, 1);
    assert.ok(f.source.connections.includes(f.nodes[0]));
    assert.ok(!unrelated.connections.includes(f.nodes[0]));
    f.nodes[0].port.onmessage({data:{type:"pcm",samples:new Float32Array(960),timestamp:20000}});
    assert.equal(f.audio.length, 1);
    assert.equal(f.audio[0][0], "same-target");
    await f.observer.close();
    assert.equal(f.Rtc.prototype.connectRenderAudio, f.originalRenderAudio);
    assert.deepEqual(f.errors, []);
  }, {asyncAttachment:true}));

test("RTC observer restores original inherited and own source connect descriptors after public adoption", async () => {
  for (const own of [false, true])
    await warmSourceObservation(
      async (f) => {
        assert.equal(
          Object.hasOwn(f.MediaStreamAudioSourceNode.prototype, "connect"),
          true,
        );
        await new f.Rtc().render();
        await Promise.resolve();
        assert.equal(f.nodes.length, 1);
        await f.observer.close();
        assert.equal(
          Object.hasOwn(f.MediaStreamAudioSourceNode.prototype, "connect"),
          own,
        );
        assert.deepEqual(
          Object.getOwnPropertyDescriptor(
            f.MediaStreamAudioSourceNode.prototype,
            "connect",
          ),
          f.descriptor,
        );
      },
      { own },
    );
});


test('RTC presentation identity uses each real element counter and refuses repeats without inventing skipped frames', async () => {
    const keys = ['MediaStreamAudioSourceNode', 'CanvasRenderingContext2D', 'HTMLVideoElement'];
    const saved = keys.map(key => [key, Object.getOwnPropertyDescriptor(globalThis, key)]);
    class MediaStreamAudioSourceNode { connect() {} }
    class CanvasRenderingContext2D {
        constructor(canvas) { this.canvas = canvas; }
        drawImage() {}
    }
    class HTMLVideoElement {
        videoWidth = 640;
        videoHeight = 360;
        requestVideoFrameCallback(callback) { this.callback = callback; return 1; }
    }
    class Rtc { render() {} }
    Object.assign(globalThis, {MediaStreamAudioSourceNode, CanvasRenderingContext2D, HTMLVideoElement});
    const received = [], refused = [];
    const observer = browserMatrixRtcObservation(Rtc, {
        audio() {},
        video(...args) { received.push(args); },
        invalid(...args) { refused.push(args); },
    });
    try {
        const firstCanvas = {}, secondCanvas = {};
        observer.attach('original', firstCanvas);
        observer.attach('replacement', secondCanvas);
        const first = new HTMLVideoElement(), second = new HTMLVideoElement();
        const paint = (element, canvas, presentedFrames, extra = {}) => {
            const context = new CanvasRenderingContext2D(canvas);
            element.requestVideoFrameCallback(() => context.drawImage(element, 0, 0));
            element.callback(100, {mediaTime:0, presentedFrames, rtpTimestamp:42,
                presentationTime:90, expectedDisplayTime:100, ...extra});
        };
        paint(first, firstCanvas, 1);
        paint(first, firstCanvas, 3);
        paint(second, secondCanvas, 1);
        assert.equal(typeof globalThis.AudioContext,'undefined','Video-only observation does not acquire an audio dependency');
        assert.equal(observer.report().lifetime.context_close_probe_available,false,'Missing close probe is explicitly unavailable, not a fabricated close state');
        assert.deepEqual(observer.report().lifetime.events,[],'No audio graph means no invented lifetime events');
        assert.equal(received.length, 3, 'A skipped presented counter adds no synthetic callback');
        assert.deepEqual(received.map(row => row[1]), [0, 0, 0], 'Original media time stays unchanged');
        assert.deepEqual(received.map(row => row[6].presentedFrames), [1, 3, 1]);
        assert.equal(received[0][6].element_id, received[1][6].element_id);
        assert.notEqual(received[0][6].element_id, received[2][6].element_id);
        assert.equal(received[0][6].rtpTimestamp, 42);
        assert.equal(received[0][6].callbackTime, 100);
        for (const value of [3, 2, 0, -1, 1.5, NaN, Infinity, Number.MAX_SAFE_INTEGER + 1, undefined]) {
            paint(first, firstCanvas, value);
        }
        paint(first, secondCanvas, 4);
        assert.equal(received.length, 3, 'Repeated, backward, malformed and foreign-owner metadata gets no frame credit');
        assert.equal(refused.length, 10);
        assert.equal(refused[0][2].mediaTime, 0, 'Refusal diagnostics retain actual raw metadata');
    } finally {
        await observer.close();
        for (const [key, descriptor] of saved) {
            if (descriptor) Object.defineProperty(globalThis, key, descriptor);
            else delete globalThis[key];
        }
    }
});


const boundaryClock=Object.freeze({profile:'connect/rtc-decoded-pcm-clock/1',owner:'original',epoch_id:1});
function boundaryPcm(){
    const samples=Float32Array.from({length:960},(_,i)=>.1*Math.sin((i+1)*.08));
    samples.fill(0,192,672);return samples;
}
function boundaryInput(samples,context,extra={}){
    return {owner:'original',clock:boundaryClock,timestamp:20000,at:1200,origin:1000,samples,context,...extra};
}

test('RTC boundary evidence preserves copied480-zero input and never invents a zero event for a tone',()=>{
    const diagnostics=rtcAudioBoundaryDiagnostics(),samples=boundaryPcm(),original=samples.slice();
    const context={sampleRate:48000,currentTime:1.1,baseLatency:.01,outputLatency:.02,
        getOutputTimestamp(){return {contextTime:1.09,performanceTime:1190};}};
    diagnostics.observe(boundaryInput(samples,context));
    assert.deepEqual(samples,original);
    const report=diagnostics.report(),row=report.events[0];
    assert.equal(row.exact_zero_run_samples,480);assert.equal(row.exact_zero_run_start_sample,192);
    assert.equal(row.exact_zero_run_end_sample_exclusive,672);
    assert.equal(row.exact_zero_start_worklet_us,24000);assert.equal(row.exact_zero_end_worklet_us,34000);
    assert.equal(row.callback_seconds,.2);assert.equal(row.original_worklet_timestamp_us,20000);
    assert.equal(row.context.output_timestamp.performance_time_ms,1190);
    assert.ok(Object.isFrozen(row)&&Object.isFrozen(row.clock)&&Object.isFrozen(row.context.output_timestamp));
    diagnostics.observe(boundaryInput(Float32Array.from({length:960},(_,i)=>.1*Math.sin(i*.08)),context));
    assert.equal(diagnostics.report().events.length,1);
    samples.fill(1);context.currentTime=99;
    assert.equal(report.events[0].context.current_time_seconds,1.1);
    assert.equal(Object.values(row).some(value=>ArrayBuffer.isView(value)),false);
});

test('RTC boundary metadata never reads optional context APIs before measurement or beyond its bound',()=>{
    const diagnostics=rtcAudioBoundaryDiagnostics();let calls=0;
    const context={get currentTime(){calls++;throw Error('unavailable');},get baseLatency(){throw Error('unavailable');},
        outputLatency:NaN,getOutputTimestamp(){calls++;throw Error('unavailable');}};
    const input=boundaryInput(boundaryPcm(),context);
    for(const origin of [null,undefined,NaN,2000,-100000])diagnostics.observe({...input,origin});
    assert.equal(calls,0);assert.equal(diagnostics.report().events.length,0);
    for(let i=0;i<40;i++)diagnostics.observe({...input,timestamp:i*20000,at:1200+i*20});
    const report=diagnostics.report();assert.equal(report.events.length,32);assert.equal(report.omitted,8);
    assert.equal(calls,64,'Two unavailable getters read only for each retained anomaly');
    assert.ok(report.events.every(row=>row.context.current_time_seconds===null&&row.context.base_latency_seconds===null
        &&row.context.output_latency_seconds===null&&row.context.output_timestamp===null));
    assert.throws(()=>report.events.push({}),TypeError);
    diagnostics.close();diagnostics.observe(input);assert.deepEqual(diagnostics.report(),report);assert.equal(calls,64);
});

test('RTC worklet input zero evidence does not change the existing decoded quality result',()=>{
    const route=new DecodedRoute(0,1);route.start(0);
    const {context,messages,owner}=processor();
    const input=new Float32Array(1024).fill(.125);input.fill(0,192,672);
    for(let i=0;i<input.length;i+=128){context.currentFrame=i;owner.process([[input.subarray(i,i+128)]]);}
    assert.equal(messages.length,1);assert.deepEqual(Array.from(messages[0].samples),Array.from(input.subarray(0,960)));
    route.audioFrame('original',messages[0].timestamp,1000,messages[0].samples,null,null,boundaryClock);
    const before=route.report(),diagnostics=rtcAudioBoundaryDiagnostics();
    diagnostics.observe(boundaryInput(messages[0].samples,{}, {timestamp:messages[0].timestamp,at:1000,origin:0}));
    assert.equal(diagnostics.report().events[0].exact_zero_run_samples,480);
    assert.deepEqual(route.report(),before,'Evidence collection cannot add identity, frame credit, or a quality exception');
});

test('RTC boundary report uses original renderer and survives close without retaining live graph callbacks',()=>
    warmSourceObservation(async f=>{
        f.context.sampleRate=48000;f.context.currentTime=3;f.context.baseLatency=.01;
        await new f.Rtc().render();await Promise.resolve();
        assert.equal(f.nodes.length,1,'No second diagnostic tap or render graph');
        const samples=boundaryPcm();
        f.nodes[0].port.onmessage({data:{type:'pcm',timestamp:120000,samples}});
        assert.equal(f.audio.length,1);assert.equal(f.audio[0][3],samples,'The original PCM callback remains unchanged');
        const report=f.observer.report();assert.equal(report.events.length,1);
        assert.equal(report.events[0].owner,'same-target');assert.equal(report.events[0].clock.owner,'same-target');
        assert.equal(report.events[0].context.current_time_seconds,3);
        await f.observer.close();
        assert.equal(f.nodes[0].port.onmessage,null);assert.equal(f.nodes[0].onprocessorerror,null);
        assert.ok(!f.source.connections.includes(f.nodes[0]));
        f.context.currentTime=9;assert.deepEqual(f.observer.report(),report);
        assert.deepEqual(f.errors,[]);
    },{measurementOrigin:performance.now()-1000}));


test('optional suspect PCM owns only real before/current/after blocks and preserves unchanged input and quality',()=>{
    const diagnostics=rtcAudioBoundaryDiagnostics({retainSuspectPcm:true}),context={};
    const tone=Float32Array.from({length:960},(_,i)=>.1*Math.sin(i*.08)),bad=boundaryPcm();
    diagnostics.observe(boundaryInput(tone,context,{timestamp:0,at:1100}));
    diagnostics.observe(boundaryInput(bad,context,{timestamp:20000,at:1120}));
    const unfinished=diagnostics.report();assert.equal(unfinished.suspect_pcm.complete,false);
    diagnostics.observe(boundaryInput(tone,context,{timestamp:40000,at:1140}));
    const done=diagnostics.report(),pcm=done.suspect_pcm;
    assert.equal(pcm.complete,true);assert.equal(pcm.events.length,1);
    assert.deepEqual(pcm.events[0].before.samples,Array.from(tone));
    assert.deepEqual(pcm.events[0].current.samples,Array.from(bad));
    assert.deepEqual(pcm.events[0].after.samples,Array.from(tone));
    assert.equal(unfinished.suspect_pcm.events[0].after,null,'A published report never gains a later synthetic neighbor');
    const saved=JSON.stringify(pcm);tone.fill(8);bad.fill(9);
    assert.equal(JSON.stringify(pcm),saved,'Borrowed arrays cannot mutate original evidence');
    assert.throws(()=>pcm.events[0].current.samples.push(1),TypeError);
    diagnostics.close();assert.equal(JSON.stringify(diagnostics.report().suspect_pcm),saved);
    assert.equal(rtcAudioBoundaryDiagnostics().report().suspect_pcm.enabled,false);
});

test('optional PCM evidence refuses unknown owners, bounds output and never fabricates a discontinuous neighbor',()=>{
    const diagnostics=rtcAudioBoundaryDiagnostics({retainSuspectPcm:true}),input=boundaryInput(boundaryPcm(),{});
    diagnostics.observe(input);
    diagnostics.observe({...input,timestamp:60000,at:1260});
    assert.equal(diagnostics.report().suspect_pcm.events[0].after_status,'discontinuous');
    for(let i=0;i<20;i++)diagnostics.observe({...input,timestamp:80000+i*20000,at:1280+i*20});
    const captured=diagnostics.report().suspect_pcm;
    assert.equal(captured.events.length,8);assert.ok(captured.omitted>0);assert.equal(captured.complete,false);
    diagnostics.observe({...input,owner:'foreign',clock:{...input.clock,owner:'foreign'}});
    assert.ok(diagnostics.report().suspect_pcm.owner_unknown>0,'A reused clock cannot rebind the physical owner');
    diagnostics.close();const stopped=JSON.stringify(diagnostics.report());diagnostics.observe(input);
    assert.equal(JSON.stringify(diagnostics.report()),stopped);
});


async function audioLifetimeFixture(run){
 const names=['AudioContext','MediaStreamAudioSourceNode','AudioWorkletNode','CanvasRenderingContext2D','HTMLVideoElement','connectRtcAudioFacts'];
 const saved=names.map(name=>[name,Object.getOwnPropertyDescriptor(globalThis,name)]),nodes=[],audio=[];
 const deferred=()=>{let resolve,reject;const promise=new Promise((yes,no)=>{resolve=yes;reject=no;});void promise.catch(()=>{});return{promise,resolve,reject};};
 class Source{constructor(context){this.context=context;this.connections=[];}connect(target){this.connections.push(target);return target;}disconnect(...args){this.lastDisconnect=args;if(this.disconnectError)throw this.disconnectError;this.connections=args.length?this.connections.filter(node=>node!==args[0]):[];return 'original-disconnect';}}
 class Context{state='running';currentTime=2;sampleRate=48000;destination={};listeners=new Set();audioWorklet={async addModule(){}};closes=0;closing=deferred();
  createGain(){return{gain:{value:0},connect(){},disconnect(){}};}addEventListener(type,fn){assert.equal(type,'statechange');this.listeners.add(fn);}removeEventListener(type,fn){assert.equal(type,'statechange');this.listeners.delete(fn);}changed(state){this.state=state;for(const fn of this.listeners)fn();}
  close(){this.closes++;if(this.closeError)throw this.closeError;return this.closing.promise;}}
 class Worklet{port={postMessage(){},close(){this.closed=true;}};constructor(){nodes.push(this);}connect(){}disconnect(){this.disconnected=true;}}
 class Canvas{drawImage(){}}class Picture{requestVideoFrameCallback(){}}
 const context=new Context(),source=new Source(context),finished=deferred(),owner={finished:finished.promise};
 class Rtc{input={connectionId:'original-lifetime'};render(){source.connect(context.destination);return Promise.resolve(owner);}}
 Object.assign(globalThis,{AudioContext:Context,MediaStreamAudioSourceNode:Source,AudioWorkletNode:Worklet,CanvasRenderingContext2D:Canvas,HTMLVideoElement:Picture,connectRtcAudioFacts:true});
 const originals={disconnect:Source.prototype.disconnect,close:Context.prototype.close,render:Rtc.prototype.render};
 const observer=browserMatrixRtcObservation(Rtc,{audio:(...args)=>audio.push(args),video(){},invalid(){assert.fail('unexpected observer refusal');},measurementOrigin:()=>performance.now()-1000});
 try{await run({context,source,finished,owner,observer,nodes,audio,Source,Context,Rtc,originals});}
 finally{await observer.close();finished.resolve();context.closing.resolve();await Promise.resolve();for(const[name,descriptor]of saved)if(descriptor)Object.defineProperty(globalThis,name,descriptor);else delete globalThis[name];}
}

test('audio lifetime witness preserves queued prestop PCM after graph close and observes original finished without awaiting it',()=>audioLifetimeFixture(async f=>{
 await new f.Rtc().render();await Promise.resolve();assert.equal(f.nodes.length,1);
 const samples=new Float32Array(960).fill(.125),queued={data:{type:'pcm',samples,timestamp:1000000}};
 assert.equal(f.source.disconnect(),'original-disconnect');
 assert.equal(f.context.close(),f.context.closing.promise,'Same original close Promise and invocation');
 f.context.changed('closed');f.context.closing.resolve();await Promise.resolve();
 f.nodes[0].port.onmessage(queued);f.nodes[0].port.onmessage({data:{type:'pcm',samples:new Float32Array(960),timestamp:1020000}});
 f.nodes[0].port.onmessage({data:{type:'pcm',samples:new Float32Array(960).fill(.125),timestamp:1040000}});
 assert.equal(f.audio.length,3);assert.equal(f.audio[0][3],samples,'No late delivery filter or payload replacement');
 const report=f.observer.report(),zero=report.events[0];assert.equal(zero.exact_zero_run_samples,960);assert.equal(zero.context.state,'closed');
 const retained=report.suspect_pcm.events[0];assert.equal(retained.before.original_worklet_timestamp_us,1000000);
 assert.equal(retained.before.original_worklet_end_timestamp_us,1020000);assert.equal(retained.before.context_state_at_delivery,'closed');
 assert.deepEqual(retained.before.samples,Array.from(samples));assert.equal(retained.current.context_state_at_delivery,'closed');
 const kinds=report.lifetime.events.map(row=>row.kind);assert.ok(kinds.includes('context-close-request'));assert.ok(kinds.includes('context-close-resolved'));
 assert.ok(!kinds.includes('render-finished-resolved'));f.finished.resolve();await Promise.resolve();
 assert.ok(f.observer.report().lifetime.events.some(row=>row.kind==='render-finished-resolved'));
 const result=await f.observer.close();assert.equal(result.audio_lifetime.retained_taps,0);assert.equal(result.audio_lifetime.state_listeners_unconfirmed,0);
 assert.equal(result.audio_lifetime.render_finished_promises_joined,false);assert.equal(f.context.listeners.size,0);
 assert.ok(Object.values(result.audio_lifetime.hook_values_restored).every(value=>value===true||value===null));
 assert.equal(f.context.closes,1,'Diagnostic never closes the original graph');
 assert.equal(f.Source.prototype.disconnect,f.originals.disconnect);assert.equal(f.Context.prototype.close,f.originals.close);
 const after=JSON.stringify(f.observer.report());f.context.changed('running');assert.equal(JSON.stringify(f.observer.report()),after);
}));

test('audio lifetime witness scopes disconnect targets and contexts while preserving original throws and outcomes',()=>audioLifetimeFixture(async f=>{
 await new f.Rtc().render();await Promise.resolve();const before=f.observer.report().lifetime.events.length;
 const unrelated=new f.Source(f.context);unrelated.disconnect();const otherContext=new f.Context();const otherClose=otherContext.close();otherContext.closing.resolve();await otherClose;
 assert.equal(f.observer.report().lifetime.events.length,before,'Same-context unrelated source and untracked context do not invent tap events');
 f.source.disconnect({});f.source.disconnect(f.nodes[0]);f.source.disconnect(0);f.source.disconnect();
 const requests=f.observer.report().lifetime.events.filter(row=>row.kind==='source-disconnect-request');
 assert.deepEqual(requests.map(row=>row.target),['other-target','tap-target','output-index','all-outputs']);
 const original=Error('same original failure');f.source.disconnectError=original;assert.throws(()=>f.source.disconnect(),error=>error===original);delete f.source.disconnectError;
 f.context.closeError=original;assert.throws(()=>f.context.close(),error=>error===original);delete f.context.closeError;
 const kinds=f.observer.report().lifetime.events.map(row=>row.kind);assert.ok(kinds.includes('source-disconnect-threw'));assert.ok(kinds.includes('context-close-threw'));
 assert.equal(f.audio.length,0);assert.equal(f.nodes.length,1);
}));

test('audio lifetime witness caps state metadata and restores only its own prototype hooks without requiring original finished',()=>audioLifetimeFixture(async f=>{
 await new f.Rtc().render();await Promise.resolve();for(let i=0;i<150;i++)f.context.changed(i%2?'running':'suspended');
 const report=f.observer.report();assert.equal(report.lifetime.events.length,128);assert.ok(report.lifetime.omitted>0);
 assert.equal(f.audio.length,0);assert.equal(report.events.length,0);assert.equal(f.context.closes,0);
 const later=function(){return 'later wrapper';};f.Source.prototype.disconnect=later;
 const closed=await f.observer.close();assert.equal(closed.audio_lifetime.retained_taps,0);assert.equal(f.Source.prototype.disconnect,later);
 assert.equal(closed.audio_lifetime.hook_values_restored.source_disconnect,false,'A later independent hook is preserved and never claimed restored');
 assert.equal(closed.audio_lifetime.hook_values_restored.context_close,true);
 assert.equal(f.context.listeners.size,0);assert.equal(f.context.closes,0);assert.equal(f.Context.prototype.close,f.originals.close);
 assert.ok(f.nodes.every(node=>node.port.closed&&node.disconnected));f.Source.prototype.disconnect=f.originals.disconnect;
}));


test('actual capture success pins attached sender once without replacing original promise or capture outcome',async()=>{
 const names=['MediaStreamAudioSourceNode','CanvasRenderingContext2D','HTMLVideoElement','connectPeerStreamTag'];
 const saved=names.map(name=>[name,Object.getOwnPropertyDescriptor(globalThis,name)]);
 class MediaStreamAudioSourceNode{connect(){}}
 class CanvasRenderingContext2D{drawImage(){}}
 class HTMLVideoElement{requestVideoFrameCallback(){}}
 let settle,reject,next,mode='async',pins=[];const tx={sender:{track:null}},track={id:'original-track'};
 class Rtc{constructor(){this.input={connectionId:'original',video:'video',receiveVideo:'receive'};this.remote=new Map();this.peer={};this.senders=new Map([['video',tx]]);}
  render(){}capture(){if(mode==='throw')throw next;if(mode==='sync'){tx.sender.track=track;return next;}
   const original=new Promise((done,fail)=>{settle=()=>{tx.sender.track=track;done(next);};reject=fail;});this.original=original;return original;}}
 Object.assign(globalThis,{MediaStreamAudioSourceNode,CanvasRenderingContext2D,HTMLVideoElement,
  connectPeerStreamTag:(...args)=>{pins.push(args);if(args[3]==='send')assert.equal(args[4].sender.track,track);else assert.equal(args[4],track);return true;}});
 const observer=browserMatrixRtcObservation(Rtc,{audio(){},video(){},invalid(){}}),rtc=new Rtc();
 try{
  next={originalOwner:true};const original=rtc.capture();assert.equal(original,rtc.original);assert.equal(pins.length,0);
  settle();assert.equal(await original,next);assert.equal(pins.length,1);assert.equal(pins[0][4],tx);
  assert.equal(observer.registerPublicReceive('original','receive'),false,'Capture can succeed before ontrack');
  rtc.remote.set('receive',track);
  assert.equal(observer.registerPublicReceive('original','wrong'),false);
  assert.equal(observer.registerPublicReceive('original','receive'),true);assert.equal(pins.pop()[3],'receive');
  tx.sender.track=null;const failure=Error('original-rejection');const refused=rtc.capture();reject(failure);
  await assert.rejects(refused,error=>error===failure);assert.equal(pins.length,1);
  mode='throw';next=Error('original-throw');assert.throws(()=>rtc.capture(),error=>error===next);assert.equal(pins.length,1);
  mode='sync';next={syncOwner:true};assert.equal(rtc.capture(),next);assert.equal(pins.length,2);
  globalThis.connectPeerStreamTag=()=>{throw Error('diagnostic-only');};assert.equal(rtc.capture(),next);
  mode='async';const safe=rtc.capture();settle();assert.equal(await safe,next);
  mode='sync';for(const value of [Object.defineProperty({},'then',{get(){throw Error('then getter');}}),
   {then(){throw Error('then attachment');}}]){next=value;assert.equal(rtc.capture(),value);}
  globalThis.connectPeerStreamTag=()=>true;mode='sync';next={};const impostor=new Rtc();impostor.capture();
  assert.equal(observer.registerPublicReceive('original','receive'),false,'Different native owner cannot overwrite original connection');
 }finally{await observer.close();assert.equal(observer.registerPublicReceive('original','receive'),false);for(const [name,value]of saved)if(value)Object.defineProperty(globalThis,name,value);else delete globalThis[name];}
});


test('unidentified public PCM retention keeps the original caps flags discontinuity and disabled semantics',()=>{
 const samples=new Float32Array(960).fill(.125),input=boundaryInput(samples,{}, {sourceIdentified:false});
 const disabled=rtcAudioBoundaryDiagnostics();disabled.observe(input);assert.equal(disabled.report().suspect_pcm.events.length,0);
 const bounded=rtcAudioBoundaryDiagnostics({retainSuspectPcm:true});
 for(const sourceIdentified of[undefined,null,0,'false',true])bounded.observe({...input,sourceIdentified});
 for(const origin of[null,undefined,NaN,2000,-100000])bounded.observe({...input,origin});
 assert.equal(bounded.report().suspect_pcm.events.length,0,'Only exact false on original public clock may trigger');
 for(let i=0;i<12;i++)bounded.observe({...input,timestamp:i*20000,at:1200+i*20});
 const report=bounded.report();assert.equal(report.events.length,0);assert.equal(report.suspect_pcm.events.length,8);
 assert.equal(report.suspect_pcm.omitted,4);assert.equal(report.suspect_pcm.complete,false);
 assert.ok(report.suspect_pcm.events.every(row=>row.source_identified===false&&row.trigger==='accepted-public-source-unidentified'));
 for(let i=2;i<=11;i++)bounded.observe({...input,owner:'public-'+i,clock:{...boundaryClock,owner:'public-'+i,epoch_id:i},timestamp:0});
 assert.ok(bounded.report().suspect_pcm.owner_unknown>0,'Original ten-clock bound remains shared by both trigger types');
 bounded.close();const stopped=JSON.stringify(bounded.report());bounded.observe(input);assert.equal(JSON.stringify(bounded.report()),stopped);
 const gaps=rtcAudioBoundaryDiagnostics({retainSuspectPcm:true});
 gaps.observe({...input,sourceIdentified:true,timestamp:0});gaps.observe({...input,timestamp:60000});gaps.observe({...input,sourceIdentified:true,timestamp:100000});
 const event=gaps.report().suspect_pcm.events[0];assert.equal(event.before,null);assert.equal(event.after,null);assert.equal(event.after_status,'discontinuous');assert.equal(gaps.report().suspect_pcm.complete,false);
 const snapshot=JSON.stringify(gaps.report());samples.fill(7);assert.equal(JSON.stringify(gaps.report()),snapshot);gaps.close();
});


test('blocks with long zeros never use up the places of unrecognized sound',()=>{
 const zeros=new Float32Array(960),sound=new Float32Array(960).fill(.125),diagnostics=rtcAudioBoundaryDiagnostics({retainSuspectPcm:true});
 for(let i=0;i<20;i++)diagnostics.observe(boundaryInput(zeros,{}, {timestamp:i*20000,at:1200+i*20,sourceIdentified:false}));
 for(let i=20;i<30;i++)diagnostics.observe(boundaryInput(sound,{}, {timestamp:i*20000,at:1200+i*20,sourceIdentified:false}));
 const pcm=diagnostics.report().suspect_pcm,kept=pcm.events.filter(row=>row.current.samples[0]!==0);
 assert.equal(kept.length,8);assert.deepEqual(kept[0].current.samples,Array.from(sound));assert.equal(kept[1].after_status,'captured');
 assert.equal(pcm.events.length,16);assert.equal(pcm.omitted,14);assert.equal(pcm.omitted_unidentified_sound,2);assert.equal(pcm.complete,false);
 diagnostics.close();
});


test('owned fixture diagnostic origin and exact source boolean retain ambiguous original PCM without verdict credit',()=>{
 const samples=new Float32Array(960);for(let i=832;i<960;i++)samples[i]=.15*Math.sin(2*Math.PI*660*(i-832)/48000);
 const original=samples.slice(),identity=pcmIdentity(samples,1);assert.equal(identity.identified,false);assert.equal(identity.source_identified,false);
 const diagnostics=rtcAudioBoundaryDiagnostics({retainSuspectPcm:true});
 diagnostics.observe(boundaryInput(samples,{}, {origin:null,sourceIdentified:false}));
 diagnostics.observe(boundaryInput(samples,{}, {sourceIdentified:undefined}));
 assert.equal(diagnostics.report().suspect_pcm.events.length,1,'Exact zero witness remains independent of source boolean');
 const unknown=Float32Array.from({length:960},(_,i)=>.15*Math.sin(2*Math.PI*770*(i+1)/48000));
 const decision=pcmIdentity(unknown,1);assert.equal(decision.source_identified,false);
 for(let i=0;i<12;i++)diagnostics.observe(boundaryInput(unknown,{}, {timestamp:(i+2)*20000,at:1240+i*20,sourceIdentified:decision.source_identified}));
 const report=diagnostics.report();assert.equal(report.suspect_pcm.event_limit,8);assert.equal(report.suspect_pcm.owner_limit,10);
 assert.equal(report.suspect_pcm.events.length,9,'One block with zeros and eight with unrecognized sound');assert.ok(report.suspect_pcm.omitted>0);assert.equal(report.suspect_pcm.complete,false);
 const retained=report.suspect_pcm.events.find(row=>row.trigger==='accepted-public-source-unidentified');
 assert.deepEqual(retained.current.samples,Array.from(unknown));assert.equal(retained.current.callback_performance_ms,1240);
 assert.deepEqual(samples,original);assert.deepEqual(pcmIdentity(samples,1),identity,'No diagnostic changes classifier or failed verdict');
 diagnostics.close();assert.deepEqual(diagnostics.report(),report);
});
