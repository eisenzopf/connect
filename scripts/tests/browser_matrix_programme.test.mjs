import {test} from 'node:test';
import assert from 'node:assert/strict';
import {browserMatrixProgramme,firefoxProgrammeCadence,heardBy} from '../lib/browser_matrix_programme.mjs';
import {browserMatrixObservation} from '../lib/browser_matrix_observation.mjs';
import {nativeIdentity,bindNativeStreams,nativeBoundary} from '../../sdk/tests/native_activation_fixture.mjs';
const deferred=()=>{let resolve;const promise=new Promise(value=>resolve=value);return {promise,resolve};};
const flush=async()=>{for(let i=0;i<80;i++)await Promise.resolve();};
async function fixture({invalidReceipt=false,oldRefusal=false,keepaliveFailure=false,snapshotRefusal=false,earlyTerminalWake=false,cleanupTracking=false,delayedActivation=false,receiptRefusal=null,precutOwnerFailure=null,activationRefusal=false,statisticsAtTerminal=false,moveOnlySource=null}={}){
 const originalClock=globalThis.performance,originalTimer=globalThis.setTimeout,originalDocument=globalThis.document;
 let now=0;const timers=[],timeOrigin=1_800_000_000_000;globalThis.performance={now:()=>now,timeOrigin};globalThis.setTimeout=(resolve,ms)=>{timers.push({at:now+ms,resolve});};
 globalThis.document={createElement:()=>({getContext:()=>({})})};
 const commit=deferred(),oldRead=deferred(),prepared=deferred(),activationReady=deferred(),activationOptions=[],verificationReads=new Set(),journals=[],byOperation=new Map(),renderers=new Map(),actors={},cleanupCalls=[],sourceReads=new Set(),named=[];
 const reachabilityError=Object.assign(Error('Original reachability failure'),{kind:'transport-uncertain',certainty:'read-only'});
 const snapshotError=Object.assign(Error('Original snapshot refusal'),{kind:'authentication',certainty:'read-only'});
 const recordedRefusal = Object.assign(Error('Original current owner refused'), {
  kind:'authentication', certainty:'refused', problem:{code:403,reason:'forbidden'}
 });
 const rejectOriginalOwner = (owner) => new Promise((_, reject) => {
  const kind=precutOwnerFailure;
  const certainty=owner==='target'?'uncertain':kind==='application'?'recorded':'read-only';
  setTimeout(() => reject(Object.assign(Error('Original owner failure'), {name:'BrowserSdkError',kind,certainty,
   ...(certainty==='recorded'?{observation:{state:'failed',revision:4,problem:{code:'refused',message:'private'}}}:{})})),8000);
 });
 const plan={programmeMs:62000,sessions:[{id:'session-a'},{id:'session-b'}],routes:Array.from({length:6},(_,index)=>({index,session:index<4?0:1,
  role:`member-${index%4+1}`,audio:`audio-${index}`,video:`video-${index}`,connection:`initial-${index}`})),moves:[]};
 // Members0 and4 need distinct original control owners even though media IDs repeat.
 plan.routes[4].role='other-1';plan.routes[5].role='other-2';
 for(const [ordinal,at]of [[0,15000],[1,40000]])for(const index of [0,4])plan.moves.push({source:index,ordinal,scheduledStartMs:at,
  targetRole:ordinal===0?'target':plan.routes[index].role,operation:`move-${index}-${ordinal}`,audio:`move-audio-${index}-${ordinal}`,video:`move-video-${index}-${ordinal}`,receiveVideo:`move-receive-${index}-${ordinal}`});
 const sources={sources:plan.routes.map(route=>({index:route.index,ownerLive:()=>true,attachments:[]})),
  beginProgramme:()=>({originMs:0,deadlineMs:62000}),async start({route,connection}){this.sources[route.index].attachments.push({connectionId:connection.id,capture:{closed:false}});},
  retireConnection(){},observation:()=>({})};
 // The fake renderer has an explicit original physical identity and cut. It
 // models custody only; it performs no real decoding or codec qualification.
 const makeConnection=(id,index)=>({id,streams:{byId:id=>({id})},async render(){
  const renderer=new Renderer();renderers.set(id,renderer);
  if(id.startsWith('target-')){
   const entry=byOperation.get(id.slice('target-'.length)),handle=32*(entry.intent.ordinal+1)+index*4+1;
   const streams=bindNativeStreams([{strm_id:entry.intent.audio,kind:'audio',direction:'sendrecv',stream_local_id:handle},
    {strm_id:entry.intent.receiveVideo,kind:'video',direction:'sendonly',stream_local_id:handle+1}],entry.intent.ordinal+2);
   const boundary=nativeBoundary({recordId:'record-'+entry.intent.operation,operationId:entry.intent.operation,
    sourceConnectionId:entry.source,targetConnectionId:id},streams,entry.intent.ordinal+2,3,
    {[entry.intent.audio]:1,[entry.intent.receiveVideo]:1});
   Object.defineProperty(renderer,'nativeActivationBoundary',{get:()=>entry.completed?boundary:null});
   audio(id,0,0);entry.preparedIO.resolve();
  }
  return {close(){renderers.delete(id);},finished:Promise.resolve(),
   retirement:Promise.resolve(Object.freeze({connectionId:id,scope:'renderer-local',audioGraph:'not-created',outputsDetached:true}))};},
  async replaceDevice(command,options){named.push([options.operationId,command.retain]);const intent=plan.moves.find(value=>value.operation===options.operationId),target=actors[intent.targetRole],replacement=makeConnection('target-'+intent.operation,index);
   const receipt={connection:{id:replacement.id},activationState:'ready',binding:{deviceId:target.deviceId,endpointId:invalidReceipt&&index===0?'wrong':target.endpointId},retired:[id],retained:[{id:command.retain}]};
   const entry={connection:replacement,source:id,index,intent,completed:false,preparedIO:deferred()};
   const failsBeforeCut=precutOwnerFailure&&intent.operation==='move-0-0';
   const completion=(async()=>{
    await entry.preparedIO.promise;
    if(failsBeforeCut)return rejectOriginalOwner('target');
    if(intent.ordinal===0)await commit.promise;
    const binding=sources.sources[index].attachments.find(value=>value.connectionId===id);
    binding.capture.closed=true;
    entry.completed=true;
    return {value:receipt};
   })();
   entry.completion=completion;byOperation.set(intent.operation,entry);
   return {reference:{operation:intent.operation},referenceJson:()=>({operation:intent.operation}),wait:async()=>{
    if(failsBeforeCut)return rejectOriginalOwner('source');
    const value = await completion;
    if (receiptRefusal === 'source' && intent.operation === 'move-0-0') throw recordedRefusal;
    return value;
   }};},
  async refresh(){
   if(cleanupTracking&&!sourceReads.has(id)){sourceReads.add(id);return {id,conversationId:'conversation',sessionId:plan.sessions[plan.routes[index].session].id,
    generation:id.startsWith('initial-')?1:2,participantId:'participant-'+index,state:'ready'};}
   if(id.startsWith('initial-')&&[0,4].includes(index)){verificationReads.add(id);await oldRead.promise;return {state:oldRefusal&&index===0?'active':'retired'};}return {state:'retired'};}});
 for(const role of [...plan.routes.map(route=>route.role),'target']){
  const session={refresh:async()=>{if(snapshotRefusal&&role==='member-1'&&now<40000)throw snapshotError;return {topologyRevision:1};},connections:{prepareReplacement:async({operation})=>{
   prepared.resolve();
   const entry = byOperation.get(operation.operation);
   return receiptRefusal === 'target' && operation.operation === 'move-0-0'
    ? {...entry, completion:entry.completion.then(() => { throw recordedRefusal; })} : entry;
  }}};
  actors[role]={deviceId:role+'-device',endpointId:role+'-endpoint',client:{conversations:{byId:()=>({sessions:{byId:()=>session}})}}};
 }
 const state={conversation:{id:'conversation'},connections:plan.routes.map(route=>makeConnection(route.connection,route.index))};
 for(const route of plan.routes)sources.sources[route.index].attachments.push({connectionId:route.connection,capture:{closed:false}});
 class Renderer{audio(){return true;}video(){return true;}}
 const observer=browserMatrixObservation(Renderer,plan),report={};
 const terminalStatistics=deferred();let statisticsStops=0;
 if(statisticsAtTerminal)observer.stopStatistics=()=>{
  statisticsStops++;assert.equal(now,62000,'Statistics must stop on the original programme terminal before any peer retirement');
  return terminalStatistics.promise;
 };
 if (activationRefusal) {
  const activate = observer.activate;
  observer.activate = (index, id, options) => {
   if (id === 'target-move-0-0') throw recordedRefusal;
   return activate(index, id, options);
  };
 }
 if(delayedActivation){
  const activate=observer.activate;
  observer.activate=(index,id,options)=>{
   activationOptions.push(options);
   const result=activate(index,id,options);
   return activationReady.promise.then(()=>result);
  };
 }
 const cleanupMoves=cleanupTracking?{track(value){assert.equal(byOperation.has(value.intent.operation),false,'Capture before original submission returns');
    assert.equal(value.sourceSnapshot.state,'ready');cleanupCalls.push(['intent',value.intent.operation]);return value;},
  accepted(value,operation){assert.deepEqual(operation.referenceJson(),{operation:value.intent.operation});cleanupCalls.push(['accepted',value.intent.operation]);},
  prepared(value,connection){assert.equal(connection.id,'target-'+value.intent.operation);cleanupCalls.push(['prepared',value.intent.operation]);}}:undefined;
 const work=browserMatrixProgramme({state,actors,plan,sources,journal:async value=>journals.push(value),
  keepalive:{check(){if(keepaliveFailure&&now>=20000)throw reachabilityError;}},report,observer,selectedTransport:'webtransport',cleanupMoves,
  callsStarted:async()=>({calls:[]}),moveOnlySource});
 const advance=async at=>{now=at;for(const timer of timers.splice(0).filter(timer=>timer.at<=at))timer.resolve();await flush();};
 const audio=(connectionId,timestamp,sequence=1)=>{
  const entry=byOperation.get(connectionId.slice('target-'.length)),index=entry.index;
  const handle=32*(entry.intent.ordinal+1)+index*4+1,rtpTimestamp=Math.round(now*48);
  const ntp=(BigInt(timeOrigin)*1000n*(1n<<32n))/1000000n+(2208988800n<<32n);
  const native={profile:'connect/native-decoded-sequence/1',identity:nativeIdentity(handle,entry.intent.ordinal+2),
   datagramSequences:[sequence],ssrc:7,rtpTimestamp,
   ...(sequence>0?{sourceClock:{ntp:ntp.toString(),rtpTimestamp:0}}:{})};
  return renderers.get(connectionId).audio({connectionId,streamId:entry.intent.audio},
   {sampleRate:48000,numberOfChannels:1,numberOfFrames:960,timestamp,
    copyTo:out=>out.set(Float32Array.from({length:960},(_,i)=>.7*Math.sin(2*Math.PI*(index===0?1100:660)*i/48000)))},native);
 };
 try{
  await flush();await advance(15000);await prepared.promise;await flush();
  if(!snapshotRefusal)audio('target-move-0-0',0,0);
  assert.equal(observer.report().routes[0].audio.decoded_seconds,0,'Prepared private output stays excluded');
  commit.resolve();await flush();now=15020;
  if(delayedActivation){
   assert.equal(verificationReads.size,0,'Old-owner verification cannot run before public rendering activation joins');
   assert.ok(activationOptions.length>0&&activationOptions.every(options=>options?.timeoutMs>0&&options.timeoutMs<=8000),
    'Activation inherits the original remaining cutoff');
   activationReady.resolve();await flush();
  }
  if(!snapshotRefusal){
   audio('target-move-0-0',20000);
   const observed=observer.report().routes[0];
   const targetActivationRefused=invalidReceipt||receiptRefusal||precutOwnerFailure||activationRefusal;
   assert.equal(observed.audio.decoded_seconds,targetActivationRefused ? 0 : .02,'Only a validated postcommit target is observed while old refresh is blocked');
   if(!targetActivationRefused){assert.equal(observed.sync.audio_envelope.raw_threshold_transitions[0].at,15.02,'Keep actual receive callback time');
    audio('target-move-0-0',20000);assert.equal(observer.report().routes[0].audio.duplicate_frames,1,'Original duplicate detection remains strict');}
  }else assert.equal(byOperation.has('move-0-0'),false,'A refused fresh snapshot must not submit a replacement');
  oldRead.resolve();await flush();
  if(precutOwnerFailure){
   assert.equal(report.failures.length,0,'The original owners are still pending before their deadline');
   await advance(23000);
   assert.equal(sources.sources[0].attachments[0].capture.closed,false,'A pre-cut failure leaves the original capture open');
  }
  await advance(40000);
  if(earlyTerminalWake){
   for(const at of [61999,61999.5]){
    const index=timers.findIndex(timer=>timer.at===62000);assert.notEqual(index,-1,'The same original terminal deadline remains armed');
    now=at;timers.splice(index,1)[0].resolve();await flush();
    assert.equal(report.finished_ms,undefined,'An early original timer wake cannot invent a completed window');
    assert.equal(journals.some(value=>value.kind==='programme-terminal'),false,'No terminal journal before the actual original deadline');
   }
  }
  await advance(62000);
  if(statisticsAtTerminal){
   assert.equal(statisticsStops,1);assert.equal(report.finished_ms,62000);
   assert.equal(journals.some(value=>value.kind==='programme-terminal'),false,'Retirement cannot start behind an outstanding original statistics read');
   terminalStatistics.resolve({joined:true});await flush();
  }
  await work;
  if(invalidReceipt||oldRefusal||snapshotRefusal||receiptRefusal||precutOwnerFailure||activationRefusal)assert.ok(report.failures.some(value=>value.operation_id==='move-0-0'),'Verification failure remains a failed original move');
  else assert.equal(report.moves.length,moveOnlySource===null?4:2);
  if(cleanupTracking){
   assert.equal(cleanupCalls.length,12);
   for(const intent of plan.moves)assert.deepEqual(cleanupCalls.filter(row=>row[1]===intent.operation).map(row=>row[0]),['intent','accepted','prepared']);
  }
  if(keepaliveFailure){
   assert.equal(report.passed,false,'Original reachability failure cannot pass the programme');
   assert.equal(report.keepalive_failure.kind,reachabilityError.kind);
   assert.equal(report.keepalive_failure.certainty,'read-only');
   assert.equal(report.finished_ms,62000,'An unrelated owner failure cannot shorten the original clock');
   assert.ok(report.decoded_media,'Collect the independent observer even on a failed programme');
   assert.equal(journals.at(-1).kind,'programme-terminal');
  }
  if(snapshotRefusal){
   assert.deepEqual(report.blocked_moves.map(value=>value.operation_id),['move-0-1']);
   assert.equal(byOperation.has('move-0-1'),false,'No return mutation follows a failed outbound root');
   assert.ok(byOperation.has('move-4-1'),'The independent original route still executes its return');
   assert.equal(report.failed_move_attempts,1);
   assert.equal(report.failures[0].kind,snapshotError.kind,'Preserve a refusal before mutation submission');
  }
  return {report, journals, named};
 }finally{terminalStatistics.resolve({joined:true});activationReady.resolve();commit.resolve();oldRead.resolve();await flush();await advance(40000);await advance(62000);await work.catch(()=>{});await observer.close();globalThis.performance=originalClock;globalThis.setTimeout=originalTimer;globalThis.document=originalDocument;}
}
test('movement joins asynchronous public renderer activation within the original cutoff before old-owner verification',()=>fixture({delayedActivation:true}));
test('validated target output is observed before a slow old-owner verification read',()=>fixture({cleanupTracking:true}));
test('invalid ready receipt never activates prepared output',()=>fixture({invalidReceipt:true}));
test('old-owner verification refusal still fails after actual postcommit output is observed',()=>fixture({oldRefusal:true}));
test('reachability failure keeps both independent move slots and the original measurement terminal',()=>fixture({keepaliveFailure:true}));
test('refused outbound snapshot blocks only its own return despite a reachability failure',()=>fixture({keepaliveFailure:true,snapshotRefusal:true}));

test('early browser terminal timer wakes cannot shorten the original programme or hide its reachability failure',()=>fixture({earlyTerminalWake:true,keepaliveFailure:true}));


test('both original receipt outcomes survive a definitive403 without reclassifying a completed target', async () => {
 for (const owner of ['source', 'target']) {
  const {report, journals} = await fixture({receiptRefusal:owner});
  const failure = report.failures.find(row => row.operation_id === 'move-0-0');
  assert.equal(failure.phase, 'original-owner-receipts');
  assert.deepEqual(failure.problem, {code:403,reason:'forbidden'});
  assert.equal(failure.certainty, 'refused');
  const rejected = owner === 'source' ? 0 : 1;
  assert.equal(failure.owner_receipts[rejected].status, 'rejected');
  assert.equal(failure.owner_receipts[rejected].failure.problem.code, 403);
  assert.equal(failure.owner_receipts[1 - rejected].status, 'fulfilled');
  assert.equal(failure.owner_receipts[1 - rejected].connection_id, 'target-move-0-0');
  assert.equal(report.moves.some(row => row.operation_id === 'move-0-0'), false);
  assert.deepEqual(journals.find(row => row.kind === 'move-failure').owner_receipts, failure.owner_receipts);
 }
});

for(const [kind,sourceCertainty] of [['deadline','read-only'],['application','recorded']]){
 test(`pre-cut ${kind} failures on both owners block only the failed route return`,async()=>{
  const {report,journals}=await fixture({precutOwnerFailure:kind});
  assert.equal(report.failures.length,1);
  const [failure]=report.failures;
  assert.equal(failure.phase,'original-owner-receipts');
  assert.deepEqual(failure.owner_receipts.map(({owner,status,failure})=>[owner,status,failure.kind,failure.certainty]),[
   ['source-operation','rejected',kind,sourceCertainty],
   ['target-preparation','rejected',kind,'uncertain'],
  ]);
  assert.deepEqual(report.blocked_moves.map(row=>row.operation_id),['move-0-1']);
  assert.deepEqual(report.moves.map(row=>row.operation_id),['move-4-0','move-4-1']);
  assert.deepEqual(journals.find(row=>row.kind==='move-failure').owner_receipts,failure.owner_receipts);
  // The code of a recorded end is kept, and none of its text.
  const recorded=kind==='application'?{state:'failed',revision:4,problem_code:'refused'}:undefined;
  assert.deepEqual(failure.original_recorded_observation,recorded);
  assert.deepEqual(failure.owner_receipts[0].failure.original_recorded_observation,recorded);
  assert.deepEqual(journals.find(row=>row.kind==='move-failure').original_recorded_observation,recorded);
  assert.ok(!JSON.stringify(report.failures).includes('private'));
 });
}

test('post-receipt observer403 retains both fulfilled owners and the exact failing phase', async () => {
 const {report} = await fixture({activationRefusal:true});
 const failure = report.failures.find(row => row.operation_id === 'move-0-0');
 assert.equal(failure.phase, 'public-observer-activation');
 assert.deepEqual(failure.owner_receipts.map(row => row.status), ['fulfilled', 'fulfilled']);
 assert.deepEqual(failure.problem, {code:403,reason:'forbidden'});
 assert.equal(report.moves.some(row => row.operation_id === 'move-0-0'), false);
});

test('one call moved alone is written down and never passes the programme', async () => {
 const {report} = await fixture({moveOnlySource:0});
 assert.deepEqual(report.moves.map(row => row.operation_id), ['move-0-0','move-0-1']);
 assert.equal(report.move_only_source, 0);
 assert.equal(report.passed, false);
 assert.equal('move_only_source' in (await fixture()).report, false);
});

test('a move names the person whom the mover hears and sees', async () => {
 const {named} = await fixture();
 // Everyone hears and sees the person before them in their call, so the first
 // of four watches the fourth. The new device takes over that person's picture.
 assert.deepEqual(named.sort(), [
  ['move-0-0', 'initial-3'], ['move-0-1', 'initial-3'],
  ['move-4-0', 'initial-5'], ['move-4-1', 'initial-5'],
 ]);
 const plan = {routes:[0,1,2,3,4,5].map(index => ({index, session:index < 4 ? 0 : 1}))};
 assert.deepEqual(plan.routes.map(route => heardBy(plan, route).index), [3,0,1,2,5,4]);
});

test('fixed programme joins the original diagnostic snapshot before handing ownership to retirement',()=>fixture({statisticsAtTerminal:true,keepaliveFailure:true}));

function cadenceFixture(frames) {
 let at=0, index=0;
 return {
  sources:{startupCadence:()=>({audioMs:frames[index].clock??at,draws:Array(6).fill(frames[index].draws??index*15)})},
  observer:{startupCadence:()=>Array.from({length:6},(_,route)=>({
   audio:route===5&&frames[index].lastAudio!==undefined?frames[index].lastAudio:index*25,
   video:route===5&&frames[index].lastVideo!==undefined?frames[index].lastVideo:index*15}))},
  timing:{now:()=>at,pause:async ms=>{index++;at+=frames[index].wait??ms;}},
 };
}
test('Firefox cadence requires two consecutive source and six-receiver windows before origin',async()=>{
 const {sources,observer,timing}=cadenceFixture([{}, {clock:300,lastAudio:12}, {}, {}, {lastVideo:38}, {}, {}, {}]);
 const report=await firefoxProgrammeCadence(sources,observer,8000,timing);
 assert.deepEqual(report,{passed:true,elapsed_ms:3000,windows:6,consecutive_stable_windows:2});
});
test('Firefox cadence refuses shared clock slowdown and delayed samples within the original startup budget',async()=>{
 const {sources,observer,timing}=cadenceFixture([{}, {wait:720}, {clock:1000}, {clock:1400}, {clock:1800}]);
 const report=await firefoxProgrammeCadence(sources,observer,2500,timing);
 assert.deepEqual(report,{passed:false,elapsed_ms:2220,windows:4,consecutive_stable_windows:0});
});
test('Firefox render startup refusal cannot start the original programme or journal a move',async()=>{
 const report={};
 await assert.rejects(browserMatrixProgramme({plan:{programmeMs:62000,moves:Array(4)},
  observer:{async initial(){throw Object.assign(Error('fixture'),{kind:'original-render'});}},
  sources:{beginProgramme(){assert.fail('source programme started');}},
  journal(){assert.fail('journal written');},report,requireFirefoxCadence:true}),{name:'FirefoxCadenceStartupError'});
 assert.deepEqual(report,{decoder_startup_failure:{name:'Error',kind:'original-render'}});
});
test('no device is asked to move in a call that has not started',async()=>{
 const observation={calls:[{role:'member-1',session_id:'session-a',state:'accepted',told_after_ms:null}]};
 const refusal=Object.assign(Error('a call has not started'),{name:'CallNotStartedError',observation}),report={},began=[];
 await assert.rejects(browserMatrixProgramme({plan:{programmeMs:62000,moves:Array(4),routes:[]},state:{connections:[]},actors:{},
  sources:{async beginProgramme(){return {originMs:performance.now(),deadlineMs:performance.now()+62000};}},journal:async value=>began.push(value.kind),
  report,callsStarted:async()=>{throw refusal;}}),refusal);
 assert.deepEqual(report.calls_started,observation);assert.deepEqual(began,['programme-origin']);assert.deepEqual(report.moves,[]);
});
