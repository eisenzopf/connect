import {stagedVideo} from './fixtures/browser_staged_video.mjs';
import {OperationWatch} from '../typescript/dist/operation_watch.js';
import {nativeIdentity,bindNativeStreams,nativeBoundary} from './native_activation_fixture.mjs';
import {test} from 'node:test';
import assert from 'node:assert/strict';
import {BrowserNativeReadiness} from '../typescript/dist/browser_native_readiness.js';
import {ConnectError} from '../typescript/dist/errors.js';
import {envelope} from '../typescript/dist/uctp_wire.js';
// Control/codec observation model only, never an actual decoder or cell pass.
const root={recordId:'record',operationId:'move',conversationId:'room',sessionId:'session',sourceConnectionId:'source',retainedConnectionId:'retained',targetConnectionId:'target',endpointId:'endpoint',deviceId:'device'};
const scope={cid:'room',sid:'session',connid:'target',operation_id:'move',expected_revision:0};
const challenge={nonce:'nonce',source_generation:1,target_generation:2,stream_revision:2};
function fixture({video=true,beforeReady,status='completed',pendingState='preparing',pendingPrepared=true,statusFailure,changed,expire=false}={}) {
 const streams=['audio',...(video?['send','receive']:[])],marker={profile:'connect-replacement-media-v1',operation_record_id:'record',readiness:challenge};
 const parameters={substrate_setup:{kind:'native-prepared/1',revision:1,offer_id:'offer',streams:bindNativeStreams([{strm_id:'audio',kind:'audio',direction:'sendrecv',stream_local_id:1},...(video?[{strm_id:'receive',kind:'video',direction:'sendonly',stream_local_id:2}]:[])],2)},replacement_preparation:structuredClone(marker)};
 const answer=envelope('connection.answer',parameters,{...scope,in_reply_to:'offer'}),callback=envelope('connection.offer',structuredClone(parameters),scope);
 changed?.({answer,callback});
 const original={substrate:'webtransport',capabilities:{},streams_offered:[{id:'audio',kind:'audio',direction:'sendrecv'},...(video?[{id:'send',kind:'video',direction:'sendonly'},{id:'receive',kind:'video',direction:'recvonly'}]:[])],replacement_preparation:{profile:'connect-replacement-media-v1',operation_record_id:'record'}};
 const owner=new BrowserNativeReadiness(root,original,scope,answer,callback,'offer','audio',video?'receive':undefined,video?2:0);
 const audio={connectionId:'target',streamId:'audio',generation:1,ssrc:7},vi={connectionId:'target',streamId:'receive',generation:1,ssrc:8};
 let current={audio,video:video?{identity:vi,epoch:'signed-epoch'}:undefined},calls=[],attempts=0,committed=false,revision=0;
 const readiness={stream_revision:3,streams},result={activation_state:'ready',connection_id:'target',replaces:'source',endpoint_id:'endpoint',device_id:'device',generation:2,retained_connection_ids:['retained'],admitted_connection_ids:['target'],retired_connection_ids:['source'],readiness,physical_readiness:readiness,native_activation:nativeBoundary(root,parameters.substrate_setup.streams,2,3)};
 const client={closed:false,
  onClose(fn){this.retire=()=>{this.closed=true;fn();};return ()=>{delete this.retire;};},
  watchOperation(){return this.watch=new OperationWatch(()=>{delete this.watch;});},
  async requestReplacementContinuation(type,payload,sentScope){calls.push({type,payload:structuredClone(payload),scope:{...sentScope}});
  if(type==='connection.offer'){attempts++;const error=beforeReady?.(attempts,{owner,setCommitted(){committed=true;}});if(error)throw error;committed=true;}
  if(type==='operation.get'){const failure=statusFailure?.();if(failure)throw failure;}
  const state=committed?status:pendingState;return [envelope('operation.updated',{record_id:'record',operation_id:'move',command_type:'connection.replace',revision:++revision,state,native_replacement_prepared:committed||pendingPrepared,...(type==='operation.get'&&state==='completed'?{result}: {})},sentScope)];
 }};
 const stage=stagedVideo();
 return {owner,original,calls,client,video,vi,audio,stage,setCurrent:v=>{current=v;},get attempts(){return attempts;},
  observe({key=true,at=performance.now(),wrongAudio=false,wrongVideo=false,canvas=stage,frame={displayWidth:640,displayHeight:360}}={}){
   for(let i=0;i<3;i++)owner.audioDecoded({identity:wrongAudio?{...audio,streamId:'foreign'}:audio,sequence:i,timestamp:i*960,arrived:at,samples:960});
   if(video)canvas.withDocument(()=>owner.videoDecoded({identity:wrongVideo?{...vi,generation:2}:vi,epoch:'signed-epoch',arrived:at,key,width:640,height:360},frame));
  }, finish:(timeout=200,signal,first)=>owner.finish(client,performance.now()+(expire?-1:timeout),()=>current,signal,first)};
}
const readyCalls=f=>f.calls.filter(v=>v.type==='connection.offer');
const temporary=()=>new ConnectError('refused','temporary',{code:503,category:'storage',reason:'storage_unavailable'});
test('native proof requires actual eligible outputs and preserves immutable original offer/root',async()=>{
 const f=fixture();f.observe();const result=await f.finish();assert.equal(result.state,'completed');assert.equal(f.attempts,1);
 assert.equal(f.stage.draws.length,1);assert.equal(f.stage.readbacks.length,1);assert.equal(f.stage.surfaces[0].width,0);
 const ready=readyCalls(f)[0];assert.deepEqual(ready.scope,scope);assert.deepEqual(ready.payload.replacement_preparation.readiness,{...challenge,audio:{stream_id:'audio',decoded_samples:2880},video:{stream_id:'receive',decoded_frames:1,painted_frames:1,decoded_keyframes:1,decoder_startup:'fresh-peer-first-decoded-frame'}});
 const original=structuredClone(ready.payload);original.replacement_preparation={profile:'connect-replacement-media-v1',operation_record_id:'record'};assert.deepEqual(original,f.original);
 assert.equal(f.calls.at(-1).type,'operation.get');assert.equal(f.calls.at(-1).scope.connid,'source');
});
for(const [label,change] of [
 ['nonce',({callback})=>callback.payload.replacement_preparation.readiness.nonce='other'],
 ['reply binding',({answer})=>answer.in_reply_to='other'],
 ['connection scope',({callback})=>callback.connid='foreign'],
 ['negotiation revision',({callback})=>callback.payload.substrate_setup.revision=2],
 ['target generation',({answer,callback})=>{answer.payload.replacement_preparation.readiness.target_generation=3;callback.payload.replacement_preparation.readiness.target_generation=3;}],
])
 test(`native proof refuses changed signed challenge, scope, negotiation or generation (${label})`,()=>assert.throws(()=>fixture({changed:change}),{code:'protocol'}));
for(const [label,observation] of [['missing output',null],['non-key video',{key:false}],['foreign audio',{wrongAudio:true}],['foreign video',{wrongVideo:true}],['expired arrival',{at:performance.now()-201}]])
 test(`native arrival/incorrect/expired/missing-key observations cannot produce a ready offer (${label})`,async()=>{
  const f=fixture();if(observation)f.observe(observation);await assert.rejects(f.finish(25),{code:'timeout'});assert.equal(f.attempts,0);assert.equal(f.owner.mayHaveCommitted,false);assert.equal(f.owner.readinessSubmissionAttempted,false);
 });
test('same frozen native proof retries after signed temporary refusal and original pending read',async()=>{
 const f=fixture({beforeReady:attempt=>attempt===1?temporary():undefined});f.observe();await f.finish(250);
 assert.equal(f.attempts,2);assert.deepEqual(readyCalls(f)[0],readyCalls(f)[1]);
 const index=f.calls.indexOf(readyCalls(f)[1]);assert.equal(f.calls[index-1].type,'operation.get');
});
test('native repeated temporary refusal replays once, then only after a notice',async()=>{
 const f=fixture({beforeReady:attempt=>attempt<4?temporary():undefined});f.observe();const work=f.finish(2000);
 const quiet=async()=>{for(let turn=0;turn<5;turn++)await new Promise(setImmediate);};
 await quiet();assert.equal(f.attempts,2);const count=f.calls.length;
 await new Promise(resolve=>setTimeout(resolve,500));assert.equal(f.calls.length,count,'no timer may send or read again');
 f.client.watch.notify();await quiet();assert.equal(f.attempts,3);
 f.client.watch.notify();assert.equal((await work).state,'completed');assert.equal(f.attempts,4);
 for(const ready of readyCalls(f)){assert.deepEqual(ready,readyCalls(f)[0]);if(ready!==readyCalls(f)[0])assert.equal(f.calls[f.calls.indexOf(ready)-1].type,'operation.get');}
});
for(const [name,fail] of [['refused',temporary],['lost',()=>new ConnectError('timeout','lost')]])test(`native one ${name} readiness and one ${name} status read still recover without a notice`,async()=>{
 let reads=0;const f=fixture({beforeReady:attempt=>attempt===1?fail():undefined,statusFailure:()=>++reads===1?fail():undefined});f.observe();
 assert.equal((await f.finish(900)).state,'completed');assert.equal(f.attempts,2);assert.deepEqual(readyCalls(f)[0],readyCalls(f)[1]);
});
test('native two lost status reads wait for a notice, which earns two more',async()=>{
 let reads=0;const f=fixture({beforeReady:attempt=>attempt===1?temporary():undefined,statusFailure:()=>++reads<4?new ConnectError('timeout','lost'):undefined});f.observe();const work=f.finish(2000);
 await new Promise(resolve=>setTimeout(resolve,300));assert.equal(reads,2,'no timer may read again');assert.equal(f.attempts,1);
 f.client.watch.notify();assert.equal((await work).state,'completed');assert.equal(f.attempts,2);
});
for(const [pendingState,pendingPrepared] of [['unknown',true],['interrupted',true],['committing',true],['preparing',false]])test(`native readiness does not replay without current prepared status: ${pendingState}/${pendingPrepared}`,async()=>{
 const f=fixture({pendingState,pendingPrepared,beforeReady:temporary});f.observe();const work=assert.rejects(f.finish(200),{code:'timeout'});
 await new Promise(setImmediate);f.client.watch.notify();await work;assert.equal(f.attempts,1);assert.ok(f.calls.filter(v=>v.type==='operation.get').length>=2);assert.equal(f.owner.mayHaveCommitted,true);
});
test('lost post-capture ready reply recovers completed original root without duplicate activation',async()=>{
 const f=fixture({beforeReady(_attempt,state){state.setCommitted();return new ConnectError('timeout','lost original reply');}});f.observe();await f.finish();assert.equal(f.attempts,1);assert.equal(f.owner.mayHaveCommitted,true);assert.equal(f.owner.readinessSubmissionAttempted,true);
});
test('frozen source or epoch change disables replay and keeps status-only uncertainty',async()=>{
 let f;f=fixture({beforeReady(){f.setCurrent({audio:f.audio,video:{identity:f.vi,epoch:'other-epoch'}});return temporary();}});f.observe();await assert.rejects(f.finish(100),{code:'timeout'});assert.equal(f.attempts,1);
});
test('definitive refusal is not hidden by late-reply recovery',async()=>{
 const problem={code:403,category:'authorization',reason:'forbidden'},f=fixture({beforeReady:()=>new ConnectError('refused','definitive',problem)});f.observe();await assert.rejects(f.finish(),e=>e.problem===problem);assert.equal(f.attempts,1);
});
test('cancellation after original ready retains uncertain owner and stops new requests',async()=>{
 const abort=new AbortController(),f=fixture({beforeReady(){abort.abort();return new ConnectError('timeout','uncertain');}});f.observe();await assert.rejects(f.finish(200,abort.signal));const count=f.calls.length;await new Promise(r=>setTimeout(r,30));assert.equal(f.calls.length,count);assert.equal(f.owner.mayHaveCommitted,true);assert.equal(f.owner.readinessSubmissionAttempted,true);
});
test('audio-only native challenge binds generation and requires three actual outputs without video',async()=>{
 const f=fixture({video:false});f.observe();await f.finish();assert.equal(readyCalls(f)[0].payload.replacement_preparation.readiness.video,null);
});
test('original expired deadline refuses before any signed readiness submission',async()=>{
 const f=fixture({expire:true});f.observe();await assert.rejects(f.finish(),{code:'timeout'});assert.equal(f.calls.length,0);
});
test('authoritative cancelled root allows original target retirement',async()=>{
 const f=fixture({status:'cancelled'});f.observe();await assert.rejects(f.finish(),{code:'refused'});assert.equal(f.owner.readinessSubmissionAttempted,true);assert.equal(f.owner.mayHaveCommitted,false);
});

test('preparation silence to real public audio SSRC change resolves only by exact original completion',async()=>{
 let f;f=fixture({beforeReady(_attempt,state){state.setCommitted();f.setCurrent({audio:{...f.audio,ssrc:99},video:{identity:f.vi,epoch:'signed-epoch'}});return new ConnectError('timeout','captured ready reply lost');}});
 f.observe();const result=await f.finish();assert.equal(result.state,'completed');assert.equal(f.attempts,1);assert.equal(f.calls.at(-1).type,'operation.get');
 assert.equal(f.owner.savedReadiness.replacement_preparation.readiness.audio.decoded_samples,2880);
});
test('first definitive post-capture refusal remains refused while its genuinely completed original owner is retained',async()=>{
 const problem={code:403,category:'authorization',reason:'forbidden'};
 const f=fixture({beforeReady(_attempt,state){state.setCommitted();return new ConnectError('refused','current authority refused after capture',problem);}});
 f.observe();await assert.rejects(f.finish(),e=>e.problem===problem);assert.equal(f.attempts,1);assert.equal(f.owner.mayHaveCommitted,true);assert.equal(f.owner.readinessSubmissionAttempted,true);assert.equal(f.calls.at(-1).type,'operation.get');
});
test('first definitive refusal with unresolved original root cannot close potentially captured target or replay',async()=>{
 const problem={code:403,category:'authorization',reason:'forbidden'},f=fixture({beforeReady:()=>new ConnectError('refused','uncertain capture boundary',problem)});
 f.observe();await assert.rejects(f.finish(35),e=>e.problem===problem);assert.equal(f.attempts,1);assert.equal(f.owner.mayHaveCommitted,true);assert.equal(f.owner.readinessSubmissionAttempted,true);f.owner.close();
 await assert.rejects(f.finish(),{code:'closed'});
});

test('source change before first ready requires fresh current decoder observations',async()=>{
 const f=fixture();f.observe();f.setCurrent({audio:{...f.audio,ssrc:99},video:{identity:f.vi,epoch:'signed-epoch'}});
 await assert.rejects(f.finish(25),{code:'timeout'});assert.equal(f.attempts,0);assert.equal(f.owner.mayHaveCommitted,false);assert.equal(f.owner.readinessSubmissionAttempted,false);
});
test('duplicate original PCM output cannot create three-frame readiness',async()=>{
 const f=fixture({video:false}),arrived=performance.now();
 for(let i=0;i<3;i++)f.owner.audioDecoded({identity:f.audio,sequence:1,timestamp:960,arrived,samples:960});
 await assert.rejects(f.finish(25),{code:'timeout'});assert.equal(f.attempts,0);
});


test('attempted native ready retries identical proof across private audio SSRC change before commit',async()=>{
 let f,accepted=0;
 f=fixture({beforeReady(attempt){
  if(attempt===1){
   f.setCurrent({audio:{...f.audio,ssrc:99},video:{identity:f.vi,epoch:'signed-epoch'}});
   return temporary();
  }
  accepted++;
 }});
 f.observe();
 const result=await f.finish(300);
 assert.equal(result.state,'completed');
 assert.equal(f.attempts,2);
 assert.equal(accepted,1,'one original accepted Ready after its transient refusal');
 assert.deepEqual(readyCalls(f)[0],readyCalls(f)[1]);
 assert.equal(readyCalls(f)[0].payload.replacement_preparation.readiness.audio.decoded_samples,2880);
 assert.equal(readyCalls(f)[0].payload.replacement_preparation.readiness.video.decoded_keyframes,1);
 assert.equal(f.calls.at(-1).type,'operation.get');
 assert.equal(f.owner.readinessSubmissionAttempted,true);
});

test('attempted native ready cannot replay across a changed installed route generation or video identity',async()=>{
 for(const change of [
  f=>({audio:{...f.audio,connectionId:'foreign'},video:{identity:f.vi,epoch:'signed-epoch'}}),
  f=>({audio:{...f.audio,streamId:'foreign'},video:{identity:f.vi,epoch:'signed-epoch'}}),
  f=>({audio:{...f.audio,generation:2},video:{identity:f.vi,epoch:'signed-epoch'}}),
  f=>({audio:undefined,video:{identity:f.vi,epoch:'signed-epoch'}}),
  f=>({audio:f.audio,video:{identity:{...f.vi,connectionId:'foreign'},epoch:'signed-epoch'}}),
  f=>({audio:f.audio,video:{identity:{...f.vi,streamId:'foreign'},epoch:'signed-epoch'}}),
  f=>({audio:f.audio,video:{identity:{...f.vi,generation:2},epoch:'signed-epoch'}}),
  f=>({audio:f.audio,video:{identity:{...f.vi,ssrc:99},epoch:'signed-epoch'}}),
  f=>({audio:f.audio,video:{identity:f.vi,epoch:'other-epoch'}}),
 ]){
  let f;f=fixture({beforeReady(){f.setCurrent(change(f));return temporary();}});
  f.observe();
  await assert.rejects(f.finish(300),{code:'timeout'});
  assert.equal(f.attempts,1);
  assert.equal(f.owner.mayHaveCommitted,true);
  assert.equal(f.owner.readinessSubmissionAttempted,true);
 }
});

test('native decoder wait makes no idle reads and cannot consume a signed status hint',async()=>{
 const f=fixture();
 let reads=0;
 const pending=f.owner.finish(f.client,performance.now()+1000,()=>{
  reads++;
  return {audio:f.audio,video:{identity:f.vi,epoch:'signed-epoch'}};
 });
 f.client.watch.notify();
 f.observe({wrongAudio:true,wrongVideo:true});
 await new Promise(resolve=>setTimeout(resolve,40));
 assert.equal(reads,1);
 assert.equal(f.client.watch.take(),true);
 assert.equal(f.calls.length,0);
 f.observe();
 assert.equal((await pending).state,'completed');
 assert.equal(f.attempts,1);
 assert.equal(f.client.retire,undefined);
 assert.equal(f.client.watch,undefined);
});
test('native decoder retains a route change during the initial current check',async()=>{
 const f=fixture({video:false});
 f.observe();
 let changed=false;
 const result=await f.owner.finish(f.client,performance.now()+500,()=>{
  if(!changed){
   changed=true;
   f.owner.routeChanged();
   return {audio:undefined};
  }
  return {audio:f.audio};
 });
 assert.equal(result.state,'completed');
 assert.equal(f.attempts,1);
});
test('native decoder close and abort drain the local wait before any submission',async()=>{
 for(const cause of ['owner','client','abort']){
  const f=fixture(),controller=new AbortController();
  const pending=f.finish(1000,controller.signal);
  if(cause==='owner')f.owner.close();
  if(cause==='client')f.client.retire();
  if(cause==='abort')controller.abort();
  await assert.rejects(pending,{code:cause==='abort'?'cancelled':'closed'});
  assert.equal(f.client.watch,undefined);
  assert.equal(f.client.retire,undefined);
  assert.equal(f.owner.mayHaveCommitted,false);
  assert.equal(f.calls.length,0);
 }
});
test('native decoder status wait stops immediately on retirement without replaying readiness',async()=>{
 const f=fixture({status:'preparing'});
 f.observe();
 const pending=f.finish(1000);
 await new Promise(setImmediate);
 assert.deepEqual(f.calls.map(v=>v.type),['connection.offer','operation.get']);
 f.owner.close();
 await assert.rejects(pending,{code:'closed'});
 assert.equal(f.attempts,1);
 assert.equal(f.owner.mayHaveCommitted,true);
});

for(const [failure,code] of [
 ['context','unsupported-media-profile'],['missing','unsupported-media-profile'],['dimension','unsupported-media-profile'],
 ['draw','media'],['tainted','media'],['empty','media'],
])test(`WebTransport decoder cannot submit private readiness after failed paint: ${failure}`,async()=>{
 const f=fixture(),canvas=stagedVideo({failure});
 const pending=f.finish();
 const frame=failure==='missing'?null:{displayWidth:failure==='dimension'?320:640,displayHeight:360};
 assert.doesNotThrow(()=>f.observe({canvas,frame}));
 await assert.rejects(pending,{code});
 assert.equal(f.attempts,0);assert.equal(f.owner.readinessSubmissionAttempted,false);
 assert.equal(canvas.surfaces.length,1);assert.equal(canvas.surfaces[0].width,0);
});
test('WebTransport requires a new draw on an epoch change and never uses old painted pixels',async()=>{
 const f=fixture();f.observe();
 const value={identity:f.vi,epoch:'new-epoch',arrived:performance.now(),width:640,height:360};
 const frame={displayWidth:640,displayHeight:360};
 f.setCurrent({audio:f.audio,video:{identity:f.vi,epoch:value.epoch}});
 f.stage.withDocument(()=>f.owner.videoDecoded({...value,key:false},frame));
 assert.equal(f.stage.draws.length,1);
 const pending=f.finish();
 assert.equal(f.attempts,0);
 f.stage.withDocument(()=>f.owner.videoDecoded({...value,key:true},frame));
 await pending;
 assert.equal(f.stage.draws.length,2);assert.equal(f.stage.draws[1],frame);
 assert.equal(f.stage.readbacks.length,2);
 const proof=readyCalls(f)[0].payload.replacement_preparation.readiness.video;
 assert.equal(proof.painted_frames,1);assert.equal(proof.decoded_frames,2);
});

test('first readiness submission refreshes the camera exactly once before any send even on replay',async()=>{
 const events=[];
 const f=fixture({beforeReady:attempt=>{events.push('send');return attempt===1?temporary():undefined;}});
 f.observe();await f.finish(500,undefined,at=>{assert.ok(Number.isFinite(at));events.push('refresh');});
 assert.deepEqual(events,['refresh','send','send']);
 const dry=fixture();await assert.rejects(dry.finish(30,undefined,()=>events.push('unpainted')),{code:'timeout'});
 assert.equal(events.length,3);
});
