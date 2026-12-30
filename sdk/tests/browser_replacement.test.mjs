import {stagedVideo} from './fixtures/browser_staged_video.mjs';
import {OperationWatch} from '../typescript/dist/operation_watch.js';
import {nativeIdentity,bindNativeStreams,nativeBoundary} from './native_activation_fixture.mjs';
import assert from 'node:assert/strict';
import {test} from 'node:test';
import {BrowserMediaPeer} from '../typescript/dist/browser_media.js';
import {BrowserMediaRenderer} from '../typescript/dist/browser_media_renderer.js';
import {ConnectError} from '../typescript/dist/errors.js';
import {envelope} from '../typescript/dist/uctp_wire.js';

// Signed control and codec-callback ownership model only; no browser media pass.
const root=()=>({recordId:'record',operationId:'original-move',conversationId:'room',sessionId:'session',sourceConnectionId:'old',retainedConnectionId:'remote',targetConnectionId:'replacement_record',endpointId:'endpoint',deviceId:'device'});
const input=()=>({conversationId:'room',sessionId:'session',connectionId:'replacement_record',operationId:'original-move',audio:'audio',video:'camera',receiveVideo:'incoming-camera',nativeVideoFeedback:true});
async function fixture(run,{mode,generation=2,callbacks={},outerSequenceOffset=0,holdReady=false,floors={}}={}) {
 const names=['AudioEncoder','AudioDecoder','AudioData','EncodedAudioChunk','VideoEncoder','VideoDecoder','VideoFrame','EncodedVideoChunk','document'];
 const originals=names.map(name=>[name,Object.getOwnPropertyDescriptor(globalThis,name)]);
 const decoderOwners=[],encoderOwners=[],audioOwners=[],queuedVideo=[];let holdVideo=false,queuedResolve;
 class Frame {constructor(value){Object.assign(this,value);this.sampleRate=48000;this.numberOfChannels=1;this.numberOfFrames=960;this.displayWidth=640;this.displayHeight=360;}clone(){return new Frame(this);}close(){this.closed=true;}}
 class Encoder {static async isConfigSupported(){return {supported:true};}state='unconfigured';encodeQueueSize=0;decodeQueueSize=0;constructor(callbacks){this.callbacks=callbacks;}configure(){this.state='configured';}close(){this.state='closed';}reset(){}
  encode(frame){queueMicrotask(()=>this.callbacks.output({timestamp:frame.timestamp,type:'key',byteLength:1,copyTo:bytes=>bytes.set([9])}));}}
 class Decoder extends Encoder {decode(chunk){queueMicrotask(()=>{if(this.state!=='closed')this.callbacks.output(new Frame({timestamp:chunk.timestamp}));});}}
 class VideoEncode extends Encoder {constructor(c){super(c);encoderOwners.push(this);}}
 class AudioDecode extends Decoder {constructor(c){super(c);audioOwners.push(this);}}
 class VideoDecode extends Decoder {constructor(c){super(c);decoderOwners.push(this);}decode(chunk){if(!holdVideo)return super.decode(chunk);queuedVideo.push(()=>this.callbacks.output(new Frame({timestamp:chunk.timestamp})));queuedResolve?.();queuedResolve=undefined;}}
 const stage=stagedVideo({onDraw:source=>assert.ok(source instanceof Frame)});
 const values=[Encoder,AudioDecode,Frame,Frame,VideoEncode,VideoDecode,Frame,Frame,{...globalThis.document,createElement:stage.createElement}];
 names.forEach((name,i)=>Object.defineProperty(globalThis,name,{configurable:true,value:values[i]}));
 const sent=[],events=new Set(),lifetimes=new Set();let complete=false,reads=0,parameters,reader;
 let releaseReady,markReady;const readyGate=new Promise(resolve=>releaseReady=resolve),readyRequested=new Promise(resolve=>markReady=resolve);
 const status=()=>({record_id:'record',operation_id:'original-move',command_type:'connection.replace',expected_revision:7,state:complete?(mode==='cancelled'?'cancelled':'completed'):'preparing',revision:complete?8:3,native_replacement_prepared:mode!=='not-prepared',
  ...(complete&&mode!=='cancelled'?{result:{activation_state:mode==='stopped'?'stopped':'ready',connection_id:'replacement_record',replaces:'old',endpoint_id:'endpoint',device_id:'device',generation:mode==='receipt-generation'?generation+1:generation,retained_connection_ids:['remote'],admitted_connection_ids:['replacement_record'],retired_connection_ids:['old'],readiness:{stream_revision:6,streams:['audio','camera','incoming-camera']},physical_readiness:{stream_revision:6,streams:['audio','camera','incoming-camera']},native_activation:nativeBoundary(root(),parameters.substrate_setup.streams,generation,6,floors)}}:{})});
 const client={closed:false,watchOperation(){return new OperationWatch(()=>{});},controlTransport:'webtransport',deviceId:'device',
  datagrams:{maxDatagramSize:1200,readable:new ReadableStream({start(c){reader=c;}}),writable:new WritableStream()},
  onEvent:fn=>{events.add(fn);return()=>events.delete(fn);},onClose:fn=>{lifetimes.add(fn);return()=>lifetimes.delete(fn);},
  close(){if(this.closed)return;this.closed=true;for(const fn of [...lifetimes])fn(Error('closed'));},
  requestReplacementContinuation(...args){return this.request(...args);},
  async request(type,payload,scope){if(this.closed)throw new ConnectError('closed','Original fixture control closed');sent.push({type,payload:structuredClone(payload),scope:{...scope}});
   if(type==='session.get')return [envelope('ack',{},scope)];
   if(type==='session.end'){assert.equal(scope.operation_id,'original-session-cleanup');return [envelope('ack',{},scope)];}
   if(type==='operation.get'){reads++;const value=status();if(mode==='changed-root'&&reads>1)value.record_id='foreign';if(mode==='private'&&value.result)value.result.native_activation.audience={scope:'private-consultation',original_operation:'private-parent'};return [envelope('operation.updated',value,scope),envelope('ack',{},scope)];}
   assert.equal(type,'connection.offer');const phase=payload.replacement_preparation.profile;
   if(phase==='connect-replacement-preparation-v1') {if(mode==='lost-allocation')throw new ConnectError('timeout','allocation response lost');}
   else {assert.equal(phase,'connect-replacement-ready-v1');assert.equal(payload.replacement_preparation.readiness.audio.decoded_samples,2880);assert.equal(payload.replacement_preparation.readiness.video.decoded_keyframes,1);
    assert.equal(payload.replacement_preparation.readiness.video.painted_frames,1);
    assert.equal(stage.draws.length,1);assert.equal(stage.readbacks.length,1);assert.equal(stage.surfaces[0].width,0);
    markReady();if(holdReady)await readyGate;if(mode!=='uncertain')complete=true;}
   const value=status();delete value.result;return [envelope('operation.updated',value,scope),envelope('ack',{},scope)];
  },
  begin(type,payload,scope){sent.push({type,payload:structuredClone(payload),scope:{...scope}});const id='media-request';
   if(scope.connid==='live-retained'){
    const setup={by_participant:'participant',substrate:'webtransport',substrate_setup:{kind:'native-prepared/1',revision:1,offer_id:id,
     streams:[{strm_id:'retained-audio',kind:'audio',direction:'sendrecv',stream_local_id:17,native_egress:nativeIdentity(17),codec:{name:'opus',params:{sample_rate:48000,channels:1,payload_type:111}}}]}};
    queueMicrotask(()=>{for(const fn of events)fn(envelope('connection.offer',setup,scope));});
    return {id,response:Promise.resolve([envelope('connection.answer',setup,{...scope,in_reply_to:id})])};
   }
   const streams=payload.streams_offered.map((stream,index)=>({strm_id:stream.id,kind:stream.kind,direction:mode==='wrong-direction'&&stream.id==='incoming-camera'?'recvonly':stream.direction==='sendonly'?'recvonly':stream.direction==='recvonly'?'sendonly':'sendrecv',stream_local_id:index+1,codec:{name:stream.kind==='audio'?'opus':'vp8',params:{sample_rate:stream.kind==='audio'?48000:90000,channels:stream.kind==='audio'?1:0,payload_type:stream.kind==='audio'?111:96}}}));
   parameters={by_participant:'participant',substrate:'webtransport',capabilities:{video_feedback:'rtcp-pli-epoch/1'},substrate_setup:{kind:'native-prepared/1',revision:1,offer_id:id,streams},replacement_preparation:{profile:'connect-replacement-media-v1',operation_record_id:'record',readiness:{nonce:'nonce',source_generation:generation-1,target_generation:generation,stream_revision:2}}};
   for(const stream of streams.filter(s=>s.kind==='video'))stream.video_feedback={profile:'rtcp-pli-epoch/1',original_operation:'original-move',original_offer:id,stream_generation:1,connection_generation:mode==='mixed-generation'&&stream.strm_id==='incoming-camera'?generation+1:generation};
   bindNativeStreams(streams,generation);
   const answer=structuredClone(parameters);if(mode==='changed-challenge')answer.replacement_preparation.readiness.nonce='other';
   queueMicrotask(()=>{for(const fn of events)fn(envelope('connection.offer',parameters,scope));});
   return {id,response:Promise.resolve([envelope('connection.answer',answer,{...scope,in_reply_to:id})])};
  },
  async send(type,payload,scope){sent.push({type,payload:structuredClone(payload),scope:{...scope}});},
  async operationStatus(){return {operation_id:'server-reconcile',state:'completed'};},
 };
 const peer=new BrowserMediaPeer(client,callbacks);
 const video=(sequence,outer,timestamp=sequence*3000,key=true,{start=true,marker=true,handle=3}={})=>{const wire=new Uint8Array(40),v=new DataView(wire.buffer);wire[0]=1;wire[1]=1;v.setUint16(2,handle);v.setUint32(4,outer);wire.set(Buffer.from('a'.repeat(32),'hex'),8);wire[24]=0x80;wire[25]=96|(marker?128:0);v.setUint16(26,sequence);v.setUint32(28,timestamp);v.setUint32(32,8);wire.set([start?0x10:0,key?0:1,1,2],36);reader.enqueue(wire);};
 const decoded=()=>{
  const epoch='a'.repeat(32);for(const fn of events)fn(envelope('stream.epoch',{profile:'rtcp-pli-epoch/1',strm_id:'incoming-camera',stream_local_id:3,original_operation:'original-move',original_offer:'media-request',incarnation:'b'.repeat(32),stream_generation:1,connection_generation:generation,revision:1,direction:'receiver',epoch,ssrc:8,first_sequence:1,first_timestamp:3000},{cid:'room',sid:'session',connid:'replacement_record'}));
  const packet=(audio,seq)=>{const offset=audio?8:24,payload=audio?[1]:[0x10,0,1,2],wire=new Uint8Array(offset+12+payload.length),v=new DataView(wire.buffer);wire[0]=1;wire[1]=audio?0:1;v.setUint16(2,audio?1:3);v.setUint32(4,seq+outerSequenceOffset);if(!audio)wire.set(Buffer.from(epoch,'hex'),8);wire[offset]=0x80;wire[offset+1]=(audio?111:96)|128;v.setUint16(offset+2,seq);v.setUint32(offset+4,audio?seq*960:3000);v.setUint32(offset+8,audio?7:8);wire.set(payload,offset+12);return wire;};
  for(let i=1;i<=3;i++)reader.enqueue(packet(true,i));reader.enqueue(packet(false,1));
 };
 try {await run({peer,client,sent,decoded,video,readyRequested,releaseReady,decoderOwners,encoderOwners,audioOwners,holdVideo(){holdVideo=true;},queuedVideo(){return queuedVideo.length?Promise.resolve():new Promise(resolve=>queuedResolve=resolve);},releaseVideo(){holdVideo=false;for(const output of queuedVideo.splice(0))output();},failPhysical(){reader.error(new ConnectError('transport','Original datagram transport failed'));},reconcile(){const payload=structuredClone(parameters);payload.substrate_setup.revision=7;payload.substrate_setup.offer_id='server-request';delete payload.replacement_preparation;for(const fn of events)fn(envelope('connection.offer',payload,{cid:'room',sid:'session',connid:'replacement_record',operation_id:'server-reconcile'}));}});}
 finally {await peer.shutdown();for(const[name,d]of originals)if(d)Object.defineProperty(globalThis,name,d);else delete globalThis[name];}
}
test('native replacement exposes prepared IO, then actual decoder output drives one original ready continuation',()=>fixture(async({peer,sent,decoded,reconcile})=>{
 const original=root(),offer=input(),begun=peer.beginReplacementConnection(offer,original,{timeoutMs:500});original.recordId='changed';offer.audio='changed';let finished=false;void begun.completed.then(()=>{finished=true;});
 const prepared=await begun.prepared;assert.equal(finished,false);assert.equal(prepared.revision,1);assert.deepEqual(prepared.streams.map(s=>[s.streamId,s.direction]),[['audio','sendrecv'],['camera','sendonly'],['incoming-camera','recvonly']]);
 prepared.encodeAudio('audio',new Float32Array(960),100000);await new Promise(r=>setTimeout(r,5));assert.equal(sent.filter(f=>f.payload?.replacement_preparation?.profile==='connect-replacement-ready-v1').length,0,'capture/packet write cannot prove decoded readiness');
 decoded();assert.deepEqual(await begun.completed,{recordId:'record',generation:2,streamRevision:6});assert.equal(prepared.revision,6);
 const offers=sent.filter(f=>f.type==='connection.offer');assert.deepEqual(offers.map(f=>f.payload.replacement_preparation.profile),['connect-replacement-preparation-v1','connect-replacement-media-v1','connect-replacement-ready-v1']);
 assert.deepEqual(offers[0].scope,offers[1].scope);assert.deepEqual(offers[1].scope,offers[2].scope);
 for(const offer of offers){const actual=structuredClone(offer.payload);delete actual.replacement_preparation;const expected=structuredClone(offers[0].payload);delete expected.replacement_preparation;assert.deepEqual(actual,expected);}
 assert.equal(sent.filter(f=>f.type==='connection.answer').length,1);assert.ok(sent.filter(f=>f.type==='operation.get').every(f=>f.scope.connid==='old'));
 reconcile();const until=performance.now()+200;while(prepared.revision!==7){assert.ok(performance.now()<until);await new Promise(r=>setTimeout(r,1));}
 assert.equal(sent.filter(f=>f.type==='connection.answer'&&f.scope.operation_id==='server-reconcile').length,1);
}));
for(const [mode,code,count]of [['not-prepared','conflict',0],['lost-allocation','timeout',1],['wrong-direction','protocol',2],['changed-challenge','protocol',2],['mixed-generation','protocol',2]])
 test(`native replacement ${mode} refuses without another original allocation or leaked target`,()=>fixture(async({peer,client,sent})=>{const begun=peer.beginReplacementConnection(input(),root(),{timeoutMs:200});await assert.rejects(begun.prepared,{code});await assert.rejects(begun.completed,{code});if(code==='protocol')assert.equal(client.closed,true);assert.equal(sent.filter(f=>f.type==='connection.offer').length,count);assert.equal(peer.diagnostics.activeBindings,0);},{mode}));
for(const generation of [2,3])test(`native actual decoded challenge and final receipt bind generation ${generation}`,()=>fixture(async({peer,decoded})=>{const begun=peer.beginReplacementConnection(input(),root(),{timeoutMs:500});await begun.prepared;decoded();assert.equal((await begun.completed).generation,generation);},{generation}));
for(const mode of ['changed-root','receipt-generation','stopped','cancelled'])test(`native final ${mode} never reports a successful partial route`,()=>fixture(async({peer,decoded})=>{const begun=peer.beginReplacementConnection(input(),root(),{timeoutMs:100});await begun.prepared;decoded();await assert.rejects(begun.completed,{code:['stopped','cancelled'].includes(mode)?'refused':'protocol'});assert.equal(peer.diagnostics.activeBindings,0);},{mode}));
test('native uncertainty after actual ready preserves original target for recovery without any new mutation',()=>fixture(async({peer,client,sent,decoded})=>{const begun=peer.beginReplacementConnection(input(),root(),{timeoutMs:80}),connection=await begun.prepared;let closed=0;connection.onClose(()=>closed++);decoded();await assert.rejects(begun.completed,{code:'timeout'});assert.equal(peer.replacementMayHaveCommitted(connection.id),true);assert.equal(peer.diagnostics.activeBindings,3);assert.equal(client.closed,false);assert.equal(closed,0);assert.equal(sent.filter(f=>f.type==='connection.offer').length,3);assert.equal(sent.filter(f=>['connection.replace','connection.end'].includes(f.type)).length,0);},{mode:'uncertain'}));
for(const failure of ['deadline','cancellation'])test(`native unsubmitted decoded readiness ${failure} retires only its target and preserves original control`,()=>fixture(async({peer,client,sent})=>{
 const retained=await peer.offerConnection({conversationId:'room',sessionId:'session',connectionId:'live-retained',operationId:'retained-offer',audio:'retained-audio'},{timeoutMs:500});
 let retainedClosed=0;retained.onClose(()=>retainedClosed++);
 const original=root(),reference=structuredClone(original),abort=new AbortController();
 const begun=peer.beginReplacementConnection(input(),original,{timeoutMs:100,signal:abort.signal}),target=await begun.prepared;
 let targetClosed=0;target.onClose(()=>targetClosed++);assert.equal(peer.diagnostics.activeBindings,4);
 if(failure==='cancellation')abort.abort();
 await assert.rejects(begun.completed,{code:failure==='deadline'?'timeout':'cancelled'});
 assert.deepEqual(original,reference);assert.equal(target.id,reference.targetConnectionId);assert.equal(targetClosed,1);
 assert.throws(()=>target.streams,{code:'closed'});assert.equal(peer.diagnostics.activeBindings,1);
 assert.equal(retainedClosed,0);assert.equal(retained.revision,1);assert.equal(retained.streams[0].streamId,'retained-audio');
 assert.equal(client.closed,false);
 const scope={cid:reference.conversationId,sid:reference.sessionId,connid:reference.sourceConnectionId};
 const status=await client.request('operation.get',{operation_id:reference.operationId},scope);
 assert.equal(status[0].payload.record_id,reference.recordId);assert.equal(status[0].payload.operation_id,reference.operationId);
 await client.request('session.get',{}, {cid:scope.cid,sid:scope.sid});
 await client.request('session.end',{reason_code:200,reason:'unit-cleanup'}, {cid:scope.cid,sid:scope.sid,operation_id:'original-session-cleanup'});
 const offers=sent.filter(f=>f.type==='connection.offer'&&f.scope.connid===reference.targetConnectionId);
 assert.deepEqual(offers.map(f=>f.payload.replacement_preparation.profile),['connect-replacement-preparation-v1','connect-replacement-media-v1']);
 assert.ok(offers.every(f=>f.scope.operation_id===reference.operationId));
 assert.equal(sent.filter(f=>f.type==='connection.replace'||f.payload?.replacement_preparation?.profile==='connect-replacement-ready-v1').length,0);
 assert.equal(sent.filter(f=>f.type==='session.end').length,1);assert.equal(client.closed,false);
}));
test('native genuine physical datagram failure during decoded readiness still retires the shared peer',()=>fixture(async({peer,client,sent,failPhysical})=>{
 const begun=peer.beginReplacementConnection(input(),root(),{timeoutMs:200});await begun.prepared;failPhysical();
 await assert.rejects(begun.completed,{code:'closed'});assert.equal(client.closed,true);assert.equal(peer.diagnostics.activeBindings,0);
 assert.equal(sent.filter(f=>f.payload?.replacement_preparation?.profile==='connect-replacement-ready-v1').length,0);
}));
test('native mapped video cannot substitute untagged history for authenticated decoder readiness',()=>fixture(async({peer})=>{assert.throws(()=>peer.beginReplacementConnection({...input(),nativeVideoFeedback:false},root()),{code:'invalid-request'});}));

test('native queued reconciliation cannot retire an unresolved original ready owner',()=>fixture(async({peer,client,decoded,reconcile})=>{
 const begun=peer.beginReplacementConnection(input(),root(),{timeoutMs:80}),connection=await begun.prepared;
 decoded();reconcile();await assert.rejects(begun.completed,{code:'timeout'});
 await new Promise(resolve=>setTimeout(resolve,5));
 assert.equal(peer.replacementMayHaveCommitted(connection.id),true);assert.equal(peer.diagnostics.activeBindings,3);assert.equal(client.closed,false);
},{mode:'uncertain'}));


test('native decoded audio provenance keeps original RTP sequence distinct from outer datagram sequence',async()=>{
 const audio=[],video=[];
 await fixture(async({peer,decoded})=>{
  const begun=peer.beginReplacementConnection(input(),root(),{timeoutMs:500});
  await begun.prepared;decoded();await begun.completed;
  assert.deepEqual(audio.map(row=>row.rtpSequence),[1,2,3]);
  assert.deepEqual(audio.map(row=>row.datagramSequences),[[91],[92],[93]]);
  assert.deepEqual(audio.map(row=>row.rtpTimestamp),[960,1920,2880]);
  assert.ok(audio.every(row=>Object.isFrozen(row)&&Object.isFrozen(row.datagramSequences)));
  assert.ok(video.length>0);assert.ok(video.every(row=>row.rtpSequence===undefined),
   'An assembled video frame must not invent one audio packet sequence');
 },{outerSequenceOffset:90,callbacks:{audio(_binding,_frame,observation){audio.push(observation);},
  video(_binding,_frame,observation){video.push(observation);}}});
});

// OLD counter: all APIs below already exist in shipping. The fake native decoder
// retains an already queued callback; no helper can manufacture a new cut/owner.
test('native public completion never renders an original private decoder callback',async()=>{
 const originalDocument=Object.getOwnPropertyDescriptor(globalThis,'document');
 Object.defineProperty(globalThis,'document',{configurable:true,value:{visibilityState:'visible',addEventListener(){},removeEventListener(){}}});
 let renderer;const drawn=[],accepted=[];let privateCallback=0,positive=0,retired=false;
 try{
  await fixture(async f=>{
   const begun=f.peer.beginReplacementConnection(input(),root(),{timeoutMs:1000}),connection=await begun.prepared;
   f.decoded();await f.readyRequested;
   f.holdVideo();f.video(2,2,6000,true);await f.queuedVideo();
   f.releaseReady();await begun.completed;
   assert.equal(connection.nativeActivationBoundary.audience.scope,'public');
   assert.equal(connection.nativeActivationBoundary.audience.streams.find(s=>s.stream_id==='incoming-camera').public_sequence_floor,4);
   renderer=await BrowserMediaRenderer.open(connection,{audio:false,video:{'incoming-camera':{getContext:()=>({drawImage(frame){drawn.push(frame.originalRtp);}})}}});
   f.releaseVideo();await new Promise(resolve=>setTimeout(resolve,170));
   f.video(3,4,9000,true);await new Promise(resolve=>setTimeout(resolve,170));
   positive=drawn.filter(value=>value===9000).length;
   renderer.close();await renderer.finished;await renderer.retirement;renderer=undefined;
   await f.peer.shutdown();retired=f.decoderOwners.every(owner=>owner.state==='closed')&&f.encoderOwners.every(owner=>owner.state==='closed');
  },{holdReady:true,floors:{audio:4,'incoming-camera':4},callbacks:{video(binding,frame,observation){if(!renderer)return;frame.originalRtp=observation?.rtpTimestamp;if(observation?.rtpTimestamp===6000)privateCallback++;accepted.push(renderer.video(binding,frame,observation));}}});
 }finally{if(renderer){renderer.close();await renderer.finished;}if(originalDocument)Object.defineProperty(globalThis,'document',originalDocument);else delete globalThis.document;}
 assert.equal(retired,true,'all original decoder/encoder and renderer owners retired before the oracle');
 assert.equal(positive,1,'current post-cut keyframe actually reaches the existing canvas');
 assert.equal(drawn.filter(value=>value===6000).length,0,'a private pre-cut decode callback must not become public playback');
});

test('original native public completion replaces only receive video while signed private completion retains its decoders',async()=>{
 for(const mode of [undefined,'private'])await fixture(async f=>{
  const begun=f.peer.beginReplacementConnection(input(),root(),{timeoutMs:1000}),connection=await begun.prepared;
  const originalVideo=f.decoderOwners.slice(),originalAudio=f.audioOwners.slice(),originalEncoders=f.encoderOwners.slice();
  f.decoded();await begun.completed;
  assert.equal(connection.nativeActivationBoundary.audience.scope,mode==='private'?'private-consultation':'public');
  assert.deepEqual(f.audioOwners,originalAudio);assert.ok(originalAudio.every(owner=>owner.state==='configured'));
  assert.deepEqual(f.encoderOwners,originalEncoders);assert.ok(originalEncoders.every(owner=>owner.state==='configured'));
  if(mode==='private'){assert.deepEqual(f.decoderOwners,originalVideo);assert.ok(originalVideo.every(owner=>owner.state==='configured'));}
  else{assert.equal(f.decoderOwners.length,originalVideo.length+1);assert.equal(originalVideo.filter(owner=>owner.state==='closed').length,1,'only the original receive VIDEO decoder retires');}
  const count=f.decoderOwners.length,cut=connection.nativeActivationBoundary;
  assert.strictEqual(connection.nativeActivationBoundary,cut);assert.equal(f.decoderOwners.length,count,'reading the original immutable cut never creates another decoder lease');
 },{mode});
});

test('native public input refuses private and mixed fragments before decoding and waits for a current keyframe',async()=>{
 const output=[];let currentResolve;const current=new Promise(resolve=>currentResolve=resolve);
 await fixture(async f=>{
  const begun=f.peer.beginReplacementConnection(input(),root(),{timeoutMs:1000});await begun.prepared;f.decoded();await begun.completed;output.length=0;
  const rejected=f.peer.diagnostics.rejected;
  f.video(2,3,6000,true,{marker:false}); // private START cannot join a public continuation
  f.video(3,4,6000,true,{start:false});
  f.video(4,5,9000,false);             // no private reference history can decode this delta
  f.video(5,6,12000,true,{handle:2});  // original camera publisher is not a receive owner
  f.video(6,7,15000,true);            // current complete public keyframe
  await current;
  assert.deepEqual(output,[15000]);assert.ok(f.peer.diagnostics.rejected>=rejected+2);
  assert.equal(f.sent.filter(row=>row.payload?.replacement_preparation?.profile==='connect-replacement-ready-v1').length,1);
 },{floors:{audio:4,'incoming-camera':4},callbacks:{video(_binding,_frame,native){output.push(native.rtpTimestamp);if(native.rtpTimestamp===15000)currentResolve();}}});
});
