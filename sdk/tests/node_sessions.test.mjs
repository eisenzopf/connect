import test from 'node:test';
import assert from 'node:assert/strict';
import {mkdtemp,mkdir,readFile,writeFile,rm} from 'node:fs/promises';
import {fileURLToPath} from 'node:url';
import {join} from 'node:path';
import {NodeClient,NodeSdkError,sdkRevision} from '../typescript/dist/index.js';
const root=fileURLToPath(new URL('../../',import.meta.url)),executable=fileURLToPath(new URL('./fixtures/sdk_helper.mjs',import.meta.url));
const opts={timeoutMs:1500},mutation={...opts,operationId:'original'},revision=sdkRevision(2);
const caps={audio:['g.711-mu']};
const invite=()=>({sessionId:'session',to:[],medium:'voice',intent:'synthetic',capabilities:caps});
const reference=(command='session.invite',scope={conversation_id:'room',session_id:'session'})=>({schema:'connect-operation-reference/1',operation_id:'original',command,scope});
const calls=async dir=>(await readFile(join(dir,'requests.jsonl'),'utf8').catch(()=>'')).trim().split('\n').filter(Boolean).map(JSON.parse);
const error=(kind,certainty)=>e=>{assert.ok(e instanceof NodeSdkError);assert.equal(e.kind,kind);assert.equal(e.certainty,certainty);return true;};
async function fixture(config,run){
 const base=join(root,'.local/gate-6/node-session-unit');await mkdir(base,{recursive:true,mode:0o700});const dir=await mkdtemp(join(base,'unit-')),path=join(dir,'config.json');await writeFile(path,JSON.stringify(config),{mode:0o600});
 const client=new NodeClient({config:path,executable});try{await run(client,dir);}finally{await client.close(opts);const pid=Number(await readFile(join(dir,'pid'),'utf8').catch(()=>'0'));if(pid)assert.throws(()=>process.kill(pid,0),e=>e.code==='ESRCH');await rm(dir,{recursive:true,force:true});}
}
test('restored invitation, close and read require an identified original even for unknown',async()=>{
 for(const [command,kind] of [['session.invite','session_invite'],['conversation.close','conversation_close'],['message.read','message_read']]){
  const saved=command==='session.invite'?reference():reference(command,{conversation_id:'room'});
  await fixture({state:'unknown',mode:'anonymous-status'},async(client,dir)=>{
   const op=client.operations.restore(saved,client.operationKinds[kind]);
   await assert.rejects(op.status(opts),error('protocol','read-only'));
   assert.deepEqual((await calls(dir)).map(c=>c.request.action.action.type),['status']);
  });
  await fixture({state:'unknown'},async client=>{
   const op=client.operations.restore(saved,client.operationKinds[kind]);
   const status=await op.status(opts);
   assert.equal(status.state,'unknown');
   assert.equal(status.recordId,'record-original');
  });
 }
});
test('typed Session controls preserve scoped original operations, topology assertions and decision result types',async()=>{
 await fixture({},async(client,dir)=>{
  const room=client.conversations.byId('room'),source=invite(),submitted=room.sessions.invite(source,mutation);source.intent='changed';
  const operation=await submitted,saved=operation.referenceJson(),session=(await operation.wait(opts)).value;
  assert.equal(session.id,'session');assert.equal(session.conversationId,'room');assert.throws(()=>session.id='foreign');
  assert.equal((await session.refresh(opts)).topologyRevision,2);assert.equal((await client.operations.restore(saved,client.operationKinds.session_invite).wait(opts)).value.id,'session');
  await (await session.inviteParticipants({to:{first:'participant',rest:[]},medium:'voice',intent:'synthetic',capabilities:caps,expectedTopologyRevision:revision},{...opts,operationId:'existing-invite'})).wait(opts);
  await (await session.accept({capabilities:caps,expectedTopologyRevision:revision},{...opts,operationId:'accept'})).wait(opts);
  for(const [i,input]of [{action:'participant-leave',participantId:'participant'},{action:'role-change',participantId:'participant',role:'observer'},{action:'medium-upgrade',media:{first:'audio',rest:['video']}},{action:'codec-renegotiate',codecPreferences:{first:'g.711-mu',rest:['vp8']}}].entries())
   await (await session.update(input,revision,{...opts,operationId:'update-'+i})).wait(opts);
  const decisionInput={reasonCode:486,reason:'unavailable',expectedTopologyRevision:revision};
  const rejected=(await (await session.reject(decisionInput,{...opts,operationId:'reject'})).wait(opts)).value;
  assert.deepEqual([rejected.state,rejected.reasonCode,rejected.reason],['rejected',486,'unavailable']);
  assert.equal((await (await session.cancelInvitation({...decisionInput,reasonCode:487},{...opts,operationId:'cancel'})).wait(opts)).value.state,'cancelled');
  assert.equal((await (await session.end({...decisionInput,reasonCode:1000},{...opts,operationId:'end'})).wait(opts)).value.id,'session');
  const requests=await calls(dir),controls=requests.filter(r=>r.request.action.type==='session'&&r.request.action.action.type!=='refresh');
  assert.equal(controls[0].request.action.action.intent,'synthetic');assert.equal(controls[0].request.action.action.expected_revision,undefined);
  assert.ok(controls.slice(1).every(r=>r.request.action.action.expected_revision===2));assert.ok(controls.every(r=>r.request.action.conversation_id==='room'&&r.request.action.session_id==='session'));
 });
});
test('invalid Session target/revision/update and restoration shapes never write helper input',async()=>{
 await fixture({},async(client,dir)=>{
  const room=client.conversations.byId('room'),session=room.sessions.byId('session');
  for(const input of [null,{...invite(),sessionId:'bad!'},{...invite(),to:['bad!']},{...invite(),medium:'phone'}])assert.throws(()=>room.sessions.invite(input,mutation),error('validation','not-submitted'));
  assert.throws(()=>session.inviteParticipants({to:{first:'',rest:[]},medium:'voice',intent:'join',capabilities:caps,expectedTopologyRevision:revision},mutation),error('validation','not-submitted'));
  for(const input of [{action:'unknown'},{action:'role-change',participantId:'bad!',role:'observer'},{action:'medium-upgrade',media:{first:'camera',rest:[]}},{action:'medium-upgrade',media:{first:Object.create(null),rest:[]}},{action:'codec-renegotiate',codecPreferences:{first:'',rest:[]}}])assert.throws(()=>session.update(input,revision,mutation),error('validation','not-submitted'));
  assert.throws(()=>session.end({reasonCode:65536,reason:'bad',expectedTopologyRevision:revision},mutation),error('validation','not-submitted'));
  assert.throws(()=>session.end({reasonCode:1000,reason:'bad',expectedTopologyRevision:1.5},mutation),error('validation','not-submitted'));
  for(const scope of [{},{conversation_id:'room'},{conversation_id:'room',session_id:'session',connection_id:'connection'}])assert.throws(()=>client.operations.restore(reference('session.invite',scope),client.operationKinds.session_invite),error('validation','not-submitted'));
  assert.equal((await calls(dir)).length,0);
 });
});
test('Session results, current snapshots and decision metadata cannot cross their original scope',async()=>{
 for(const action of ['refresh','wait'])await fixture({mode:'wrong-session'},async client=>{
  const session=client.conversations.byId('room').sessions.byId('session');
  const p=action==='refresh'?session.refresh(opts):client.operations.restore(reference(),client.operationKinds.session_invite).wait(opts);
  await assert.rejects(p,error('protocol','read-only'));
 });
 for(const mode of ['wrong-session-decision','bad-reason-code','missing-reason','control-reason','long-reason'])await fixture({mode},async client=>{
  const op=client.operations.restore(reference('session.reject'),client.operationKinds.session_reject);
  await assert.rejects(op.wait(opts),error('protocol','read-only'));
 });
});

const consultInput=()=>({via:'controller',retain:'retained',with:{first:'private-participant',rest:[]},hold:'silence',expectedTopologyRevision:revision});
const consultReference=()=>({...reference('session.consult',{conversation_id:'room',session_id:'session',connection_id:'controller'}),continuation:{kind:'consultation',retained_connection_id:'retained',record_id:'record-original'}});
test('consultation retains original host record, full scope and captured intent through typed return recovery',async()=>{
 await fixture({},async(client,dir)=>{
  const input=consultInput(),pending=client.conversations.byId('room').sessions.byId('session').consult(input,mutation);input.retain='changed';input.with.first='changed';
  const operation=await pending,saved=operation.referenceJson();assert.deepEqual(JSON.parse(JSON.stringify(saved)),consultReference());
  const completed=await operation.wait(opts);assert.equal(completed.value.session.id,'session');assert.equal(completed.value.retained[0].id,'retained');assert.equal(completed.value.admitted[0].id,'private');assert.equal(completed.value.topologyRevision,3);assert.throws(()=>completed.value.retained.push('foreign'));
  const restored=client.operations.restore(saved,client.operationKinds.session_consult);await restored.status(opts);
  const returning=await restored.returnToRetained({expectedTopologyRevision:3},{...opts,operationId:'return-original'}),result=await returning.wait(opts);assert.equal(result.value.id,'session');assert.equal(returning.reference.scope.connectionId,'controller');assert.equal(returning.referenceJson().continuation.consultation_record_id,'record-original');
  const recovered=client.operations.recover(returning.reference);assert.equal((await recovered.wait(opts)).value.id,'session');
  const requests=await calls(dir);assert.equal(requests[0].request.action.action.retain,'retained');assert.equal(requests[0].request.action.action.with_participants[0],'private-participant');
  const returnRequest=requests.find(r=>r.request.action.type==='consultation_return').request.action;assert.equal(returnRequest.reference.continuation.record_id,'record-original');assert.equal(returnRequest.mutation.operation_id,'return-original');
 });
});
test('consultation restoration and invalid return inputs are local and cannot change scope or continuation kind',async()=>{
 await fixture({},async(client,dir)=>{
  const session=client.conversations.byId('room').sessions.byId('session');
  for(const input of [null,{...consultInput(),via:'bad!'},{...consultInput(),retain:'controller'},{...consultInput(),hold:'invented'},{...consultInput(),with:{first:'bad!',rest:[]}},{...consultInput(),expectedTopologyRevision:-1}])assert.throws(()=>session.consult(input,mutation),error('validation','not-submitted'));
  for(const saved of [{...consultReference(),continuation:null},{...consultReference(),continuation:{kind:'consultation',retained_connection_id:'controller'}},{...consultReference(),continuation:{kind:'consultation-return',retained_connection_id:'retained',consultation_record_id:'record'}},{...consultReference(),continuation:{...consultReference().continuation,extra:true}},{...consultReference(),scope:{conversation_id:'room',session_id:'session'}}])assert.throws(()=>client.operations.restore(saved,client.operationKinds.session_consult),error('validation','not-submitted'));
  const original=client.operations.restore(consultReference(),client.operationKinds.session_consult);
  assert.throws(()=>original.returnToRetained({expectedTopologyRevision:3},mutation),error('validation','not-submitted'));
  const ordinary=client.operations.restore(reference(),client.operationKinds.session_invite);assert.throws(()=>ordinary.returnToRetained({expectedTopologyRevision:3},{...mutation,operationId:'different'}),error('validation','not-submitted'));
  assert.equal((await calls(dir)).length,0);
 });
});
test('consultation rejects changed host records, foreign retained results, duplicate topology and altered return metadata',async()=>{
 for(const mode of ['consult-foreign-context','consult-foreign-retained','consult-duplicate','consult-foreign-record','record-change'])await fixture({mode},async(client)=>{
  const session=client.conversations.byId('room').sessions.byId('session');
  if(mode==='consult-foreign-context'){await assert.rejects(session.consult(consultInput(),mutation),error('protocol','uncertain'));return;}
  const operation=await session.consult(consultInput(),mutation);
  if(mode==='consult-foreign-record')await assert.rejects(operation.returnToRetained({expectedTopologyRevision:3},{...opts,operationId:'return'}),error('protocol','uncertain'));
  else if(mode==='record-change')await assert.rejects(operation.status(opts),error('protocol','read-only'));
  else await assert.rejects(operation.wait(opts),error('protocol','read-only'));
 });
});

test('managed Session capabilities distinguish null from invalid data',async()=>{
 for(const mode of ['null-offer','bad-offer'])await fixture({mode},async client=>{
  const current=client.conversations.byId('room').sessions.byId('session').refresh(opts);
  if(mode==='null-offer')assert.equal((await current).capabilitiesOffer,null);
  else await assert.rejects(current,error('protocol','read-only'));
 });
});

const codec=JSON.parse(await readFile(new URL('./codec_reconciliation.json',import.meta.url),'utf8'));
test('Node follows the server-issued codec operation separately from policy and recovers across helpers',async()=>{
 let saved;
 await fixture({codec},async(client,dir)=>{
  const session=client.conversations.byId('room').sessions.byId('session');
  assert.equal(session.codecReconciliation(),undefined);
  const policy=await session.update({action:'codec-renegotiate',codecPreferences:{first:'opus',rest:[]}},revision,{...opts,operationId:'policy'});
  const work=(await policy.wait(opts)).value.codecReconciliation();
  saved=JSON.parse(JSON.stringify(work.referenceJson()));
  assert.deepEqual(saved,codec.saved);
  assert.equal((await work.status(opts)).recordId,'record-aggregate');
  assert.equal((await calls(dir)).filter(q=>q.request.action.type==='session').length,1);
 });
 await fixture({codec},async(client,dir)=>{
  const work=client.operations.restore(saved,client.operationKinds.session_codec_reconcile);
  const outcome=(await work.wait(opts)).value;
  assert.deepEqual(outcome.counts,codec.result.counts);
  assert.equal(outcome.policyOperationId,'policy');
  assert.equal(outcome.policyRevision,3);
  const decision=await work.cancel({...opts,operationId:'decision'});
  assert.equal((await decision.wait(opts)).value.target,'aggregate');
  assert.throws(()=>work.reconcile({outcome:'completed',evidenceId:'e'},mutation),{kind:'unsupported',certainty:'not-submitted'});
  const requests=(await calls(dir)).map(q=>q.request.action);
  assert.deepEqual(requests.map(q=>q.action.type),['wait','cancel','wait']);
  assert.deepEqual(requests[1].reference,saved);
 });
});
test('Node rejects crossed codec references and changed aggregate evidence',async()=>{
 const {saved,result}=codec;
 await fixture({},async(client,dir)=>{
  const kind=client.operationKinds.session_codec_reconcile;
  for(const continuation of [null,{},...Object.keys(saved.continuation).map(k=>({...saved.continuation,[k]:null})),
   {...saved.continuation,policy_operation_id:'aggregate'},{...saved.continuation,extra:true}])
   assert.throws(()=>client.operations.restore({...saved,continuation},kind),{kind:'validation'});
  assert.throws(()=>client.operations.restore(saved,client.operationKinds.session_update),{kind:'validation'});
  assert.deepEqual(await calls(dir),[]);
 });
 for(const patch of [{recordId:'another'},{result:{...result,policy_operation_id:'changed'}},
  {result:{...result,policy_revision:4}},{result:{...result,connection_id:'private'}},
  {result:{...result,counts:{...result.counts,updated:2}}}])
  await fixture({codec:{...codec,...patch}},async client=>{
   const work=client.operations.restore(saved,client.operationKinds.session_codec_reconcile);
   await assert.rejects(work.wait(opts),{kind:'protocol'});
  });
});

test('Node rejects aggregate handles from a different policy, scope or command',async()=>{
 const {saved}=codec;
 for(const reference of [null,{...saved,scope:{...saved.scope,session_id:'other'}},
   {...saved,continuation:{...saved.continuation,policy_operation_id:'other'}},{...saved,command:'session.update'}])
  await fixture({codec:{saved:reference}},async client=>{
   const session=client.conversations.byId('room').sessions.byId('session');
   const policy=await session.update({action:'codec-renegotiate',codecPreferences:{first:'opus',rest:[]}},revision,{...opts,operationId:'policy'});
   await assert.rejects(policy.wait(opts),{kind:'protocol'});
  });
});

test('every Session snapshot field has a type counterexample in the managed decoder',async()=>{
 const {sessionSnapshot}=await import('../typescript/dist/node_sessions.js');
 const original={id:'session',conversationId:'room',state:'active',media:['audio'],intent:null,
  capabilitiesOffer:null,codecPreferences:[],isMain:true,revision:2,topologyRevision:3,createdAt:1,updatedAt:2,endedReason:null};
 const parse=v=>sessionSnapshot(v,'room','session');
 assert.deepEqual(parse(structuredClone(original)),original);
 for(const key of Object.keys(original)){
  const missing={...original};delete missing[key];
  assert.throws(()=>parse(missing),key);
  assert.throws(()=>parse({...original,[key]:key==='isMain'?1:false}),key);
 }
 assert.throws(()=>parse({...original,participants:[]}));
});
