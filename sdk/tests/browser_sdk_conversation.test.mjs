import assert from 'node:assert/strict';
import {test} from 'node:test';
import {readFileSync} from 'node:fs';
import {BrowserSdkClient,browserOperationKinds,browserCursor,sdkId} from '../typescript/dist/browser.js';
import {fixture} from './fixtures/browser_control_peer.mjs';
const opts={timeoutMs:300},id=sdkId,one=first=>({first,rest:[]});
const accepted=(op,mid,cid='room')=>({kind:'accepted',data:{request_id:op,message_id:mid,conversation_id:cid,receipt:{operation_id:op,conversation_id:cid,state:'completed',completion_boundary:'local-mutation',status_reference:{action:'get',operation_id:op}}}});
const fact=(n=1,extra={})=>({event_id:'fact-'+n,cursor:'cursor-'+n,conversation_id:'room',session_id:null,connection_id:null,operation_id:'send-'+n,participant_id:'source',kind:'message',revision:n,source:{kind:'message',correlation_id:'message-'+n},observed_at:100+n,audience:[{participant_id:'source',membership_epoch:1},{participant_id:'recipient',membership_epoch:1}],data:{kind:'message',data:{id:'message-'+n,conversation_id:'room',body:'synthetic-'+n}},...extra});
async function scenario(run,{path='wss-webrtc',fault,algorithm='EdDSA'}={}){
 let mode=fault,gate;const records=new Map(),journal=[];
 return fixture(async f=>{
  const client=await BrowserSdkClient.connect({tenantId:'tnt_default',identityId:f.options.identityId,deviceId:f.options.device.id,endpoints:{webtransport:'https://fixture.invalid/connect','wss-webrtc':'wss://fixture.invalid/connect'},preferredTransport:path,resolveEnrollment:async()=>f.options,timeoutMs:500});const room=client.conversations.byId(id('room'));
  try{return await run({client,room,f,records,journal,setMode:v=>mode=v,setGate:v=>gate=v});}finally{await client.close({timeoutMs:500});}
 },{algorithm,wtMode:path==='webtransport'?'ok':undefined,handler:async({peer,frame})=>{
  const reply=async(type,payload,scope=frame)=>{await peer.emit(type,payload,frame.id,scope);await peer.emit('ack',{},frame.id,frame);return true;};
  if(frame.type==='message.history'){
   if(mode==='revoked')return peer.emit('error',{code:403,category:'auth',reason:'forbidden'},frame.id,frame).then(()=>true);
   const value={msg_id:'message',from:'sender',to:mode==='broadcast-history'?'all':['recipient'],body:'text',body_encoding:'utf8',content_type:'text/plain',extra:'opaque'};
   await peer.emit('message.send',value,frame.id,mode==='history-scope'?{...frame,cid:'other'}:frame);
   await peer.emit('ack',{next_cursor:mode==='history-loop'?frame.payload.cursor:'next'},frame.id,frame);
   return true;
  }
  if(frame.type==='message.read'||frame.type==='conversation.close'){
   const read=frame.type==='message.read',op=frame.operation_id;
   const receipt={operation_id:op,conversation_id:'room',state:'completed',completion_boundary:'local-mutation',status_reference:{action:'get',operation_id:op}};
   const details={message_id:'message',participant_id:'recipient',membership_epoch:2,recorded:null};
   const conversation={tenant_id:'tnt_default',id:'room',closed:true,closed_at:1767225600,reason_code:486,reason:'done',receipt};
   const result=read?{kind:'receipt_acknowledged',data:{conversation_id:'room',...details}}:{kind:'conversation',data:conversation};
   const record={operation_id:op,record_id:'record-'+op,command_type:read?'message_receipt':'close',state:'completed',revision:1,result};
   records.set(op,structuredClone(record));
   if(mode==='ack-epoch')details.membership_epoch=3;
   if(mode==='missing-recorded')delete details.recorded;
   if(mode==='foreign-close')conversation.id='foreign';
   if(mode==='still-open')conversation.closed=false;
   if(mode==='out-of-range')conversation.reason_code=65536;
   const retained=records.get(op).result.data;
   if(mode==='changed-message')retained.message_id='other';
   if(mode==='changed-participant')retained.participant_id='other';
   if(mode==='changed-epoch')retained.membership_epoch=3;
   if(mode==='changed-state')retained.recorded='read';
   if(mode==='changed-reason')retained.reason='other';
   if(mode==='changed-code')retained.reason_code=487;
   if(mode==='changed-time')retained.closed_at+=1;
   if(read)await peer.emit('operation.updated',record,frame.id,frame);
   else await peer.emit('conversation.closed',{reason_code:conversation.reason_code,reason:conversation.reason,closed_at:mode==='fractional-close'?'2026-01-01T00:00:00.00001Z':'2026-01-01T00:00:00Z'},frame.id,frame);
   await peer.emit('ack',{details:read?details:{conversation,reply_complete:true}},frame.id,frame);
   return true;
  }
  if(frame.type==='message.send'){
   const value=accepted(frame.operation_id,frame.payload.msg_id);records.set(frame.operation_id,{operation_id:frame.operation_id,record_id:'record-'+frame.operation_id,command_type:'send',state:'completed',revision:1,result:structuredClone(value)});
   if(mode==='ack-cid')value.data.conversation_id='foreign';if(mode==='ack-mid')value.data.message_id='foreign';if(mode==='boundary')value.data.receipt.completion_boundary='provider-delivered';if(mode==='status-reference')value.data.receipt.status_reference.operation_id='foreign';
   return reply('ack',{details:value},mode==='ack-scope'?{...frame,sid:'foreign'}:frame);
  }
  if(frame.type==='operation.get')return reply('operation.updated',{...records.get(frame.payload.operation_id),...(mode==='record-command'?{command_type:'message.send'}:{})});
  if(frame.type==='conversation.get')return reply('conversation.snapshot',{revision:0,cursor:'cursor-0',items:[{kind:'conversation',data:{conversation_id:'room',revision:0,closed:false,policy:'persistent'}}],has_more:false});
  if(frame.type==='conversation.subscribe'){
   if(mode==='revoked')return peer.emit('error',{code:403,category:'auth',reason:'forbidden'},frame.id,frame).then(()=>true);
   const position=Number(frame.payload.after.split('-').at(-1));const selected=journal.find(v=>Number(v.cursor.split('-').at(-1))>position);const captured=selected?structuredClone(selected):undefined;if(gate)await gate(frame);
   if(mode==='resync'){await peer.emit('conversation.snapshot',{revision:1,cursor:'resync-cursor',items:[],has_more:false},frame.id,frame);await peer.emit('ack',{details:{cursor:'resync-cursor',has_more:false,resync_required:true,live:false}},frame.id,frame);return true;}
   if(captured){if(mode==='event-cid')captured.conversation_id='foreign';if(mode==='event-source')captured.source.correlation_id='';if(mode==='event-audience')captured.audience.push(captured.audience[0]);if(mode==='event-nested')captured.data.data.conversation_id='foreign';await peer.emit('conversation.event',{event_id:captured.event_id,cursor:captured.cursor,kind:captured.kind,revision:captured.revision,data:captured},frame.id,{...frame,...(captured.session_id?{sid:captured.session_id}:{}),...(captured.connection_id?{connid:captured.connection_id}:{}),...(captured.operation_id?{operation_id:captured.operation_id}:{})});}
   await peer.emit('ack',{details:{cursor:captured?'summary-'+captured.cursor:frame.payload.after,has_more:false,resync_required:false,live:false}},frame.id,frame);return true;
  }
  return false;
 }});
}
for(const path of ['webtransport','wss-webrtc'])for(const algorithm of ['EdDSA','ES256'])test(`typed private message ${path}/${algorithm} captures original IDs and restores acceptance without resubmission`,()=>scenario(async({client,room,f})=>{
 const input={messageId:id('message'),to:one(id('recipient')),text:'hello 👋'},pending=room.send(input,{...opts,operationId:id('original')});input.text='changed';input.to.first=id('other');const operation=await pending;assert.equal(f.sent.filter(v=>v.type==='operation.get').length,0);assert.deepEqual(operation.reference.scope,{conversationId:'room'});assert.equal(operation.reference.command,'message.send');const saved=operation.referenceJson(),value=(await client.operations.restore(saved,browserOperationKinds.message_send).wait(opts)).value;assert.equal(value.messageId,'message');assert.equal(value.boundary,'local-mutation');assert.equal(value.operation.operationId,'original');assert(Object.isFrozen(value));assert.equal(f.sent.filter(v=>v.type==='message.send').length,1);assert.deepEqual(JSON.parse(JSON.stringify(f.sent.find(v=>v.type==='message.send').payload)),{msg_id:'message',to:['recipient'],body:'hello 👋',body_encoding:'utf8',content_type:'text/plain',label:'connect-messages',attachments:[],in_reply_to_msg:null});
},{path,algorithm}));
for(const fault of ['ack-cid','ack-mid','boundary','status-reference','ack-scope'])test('typed message refuses '+fault+' local mutation acknowledgement and retains its original uncertain key',()=>scenario(async({room,f})=>{
 await assert.rejects(()=>room.send({messageId:id('message'),to:one(id('recipient')),text:'synthetic'},{...opts,operationId:id('original')}),{kind:'protocol',certainty:'uncertain',operation:{operationId:'original',command:'message.send',scope:{conversationId:'room'}}});assert.equal(f.sent.filter(v=>v.type==='message.send').length,1);
},{fault}));
test('typed message record uses the exact current Store command rather than permitting a rebound ledger type',()=>scenario(async({room,setMode})=>{
 const op=await room.send({messageId:id('message'),to:one(id('recipient')),text:'synthetic'},{...opts,operationId:id('original')});setMode('record-command');await assert.rejects(()=>op.wait(opts),{kind:'protocol'});
}));
test('private message validates frozen shape, duplicate recipients, UTF8 and full text bound before IO',()=>scenario(async({room,f})=>{
 const n=f.sent.length;for(const input of [{messageId:'m',to:[] ,text:'x'},{messageId:'m',to:{first:'r',rest:['r']},text:'x'},{messageId:'m',to:one('r'),text:'x',from:'spoof'},{messageId:'m',to:one('r'),text:'x'.repeat(512*1024+1)},{messageId:'m',to:one('r'),text:'\ud800'}])assert.throws(()=>room.send(input,{...opts,operationId:id('original')}),{kind:'validation'});assert.equal(f.sent.length,n);
 const op=await room.send({messageId:id('large'),to:one(id('recipient')),text:'x'.repeat(512*1024)},{...opts,operationId:id('large-original')});assert.equal((await op.wait(opts)).value.messageId,'large');
}));
for(const path of ['webtransport','wss-webrtc'])test(`typed journal ${path} starts at an authorized baseline and resumes after the caller's delivered cursor`,()=>scenario(async({room,journal,f})=>{
 const reader=room.events({},opts),initial=await reader.ready();assert.equal(initial,'cursor-0');journal.push(fact(1),fact(2));const first=(await reader.next()).value;assert.equal(first.eventId,'fact-1');assert.equal(first.conversationId,'room');assert.equal(first.operationId,'send-1');assert.equal(first.source.correlationId,'message-1');assert(Object.isFrozen(first.data.data));await reader.close();const resumed=room.events({after:first.cursor},opts);assert.equal((await resumed.next()).value.eventId,'fact-2');assert(f.sent.filter(v=>v.type==='conversation.subscribe').every(v=>v.payload.live===false&&v.payload.limit===1));await resumed.close();
},{path}));
for(const fault of ['event-cid','event-source','event-audience','event-nested'])test('typed journal refuses '+fault+' signed fact scope/shape',()=>scenario(async({room,journal,setMode})=>{
 const reader=room.events({},opts);await reader.ready();journal.push(fact(1));setMode(fault);await assert.rejects(()=>reader.next(),{kind:'protocol'});await reader.close();
}));
test('journal resync stays explicit and never adopts a replacement snapshot cursor',()=>scenario(async({room,setMode})=>{
 const reader=room.events({after:browserCursor('original-cursor')},opts);setMode('resync');await assert.rejects(()=>reader.next(),{kind:'resync-required'});await reader.close();
}));
for(const path of ['webtransport','wss-webrtc'])test(`journal local timeout ${path} retains its position and rechecks current authority after an abandoned read`,()=>scenario(async({room,journal,setGate,setMode,f})=>{
 const reader=room.events({}, {timeoutMs:25});await reader.ready();journal.push(fact(1));let release;const held=new Promise(r=>release=r);setGate(()=>held);await assert.rejects(()=>reader.next(),{kind:'deadline'});setGate(undefined);setMode('revoked');release();await assert.rejects(()=>reader.next(),{kind:'authentication'});setMode(undefined);assert.equal((await reader.next()).value.eventId,'fact-1');assert(f.sent.filter(v=>v.type==='conversation.subscribe').every(v=>v.payload.after==='cursor-0'));await reader.close();
},{path}));
test('event readers bound retained requests, reject overlapping waits and close without consuming a fact',()=>scenario(async({room,journal,setGate,f})=>{
 const readers=Array.from({length:8},()=>room.events({},opts));assert.throws(()=>room.events({},opts),{kind:'conflict'});for(const r of readers)await r.close();const reader=room.events({},opts);await reader.ready();journal.push(fact(1));let release,seen=false;const held=new Promise(r=>release=r);setGate(()=>{seen=true;return held;});const pending=reader.next();while(!seen)await new Promise(r=>setTimeout(r,1));await assert.rejects(()=>reader.next(),{kind:'conflict'});await reader.close();assert.deepEqual(await pending,{done:true,value:undefined});setGate(undefined);release();const fresh=room.events({after:browserCursor('cursor-0')},opts);assert.equal((await fresh.next()).value.eventId,'fact-1');await fresh.close();assert.equal(f.sent.filter(v=>v.type==='message.send').length,0);
}));
test('event readers from a retired physical cannot follow a replacement implicitly',()=>scenario(async({client,room})=>{
 const reader=room.events({},opts);await reader.ready();await client.reconnect({preferredTransport:'wss-webrtc',timeoutMs:500});await assert.rejects(()=>reader.next(),{kind:'cancelled'});await reader.close();
}));

test('journal retains a full512KiB accepted message within the canonical1MiB frame bound',()=>scenario(async({room,journal})=>{
 const reader=room.events({},opts);await reader.ready();const body='x'.repeat(512*1024);journal.push(fact(1,{data:{kind:'message',data:{id:'message-1',conversation_id:'room',body}}}));assert.equal((await reader.next()).value.data.data.body,body);await reader.close();
}));

for(const path of ['webtransport','wss-webrtc'])for(const algorithm of ['EdDSA','ES256'])test(`history, explicit read and closure are independent signed operations ${path}/${algorithm}`,()=>scenario(async({client,room,f,setMode})=>{
 const page=await room.history({sinceMsgId:'previous',limit:1,includeAttachments:false},opts);
 assert.equal(page.nextCursor,'next');assert.equal(page.messages[0].sender,'sender');assert.equal(page.messages[0].recipients.first,'recipient');assert.equal(page.messages[0].payload.extra,'opaque');assert(Object.isFrozen(page.messages[0].payload));
 assert.equal(f.sent.filter(v=>v.type==='message.read'||v.type==='conversation.subscribe').length,0);
 const query=f.sent.find(v=>v.type==='message.history');assert.equal(query.operation_id,undefined);assert.equal(query.payload.since_msg_id,'previous');
 const read=await room.reportRead('message','2026-01-01T00:00:00Z',{...opts,operationId:'read'});
 const value=(await client.operations.restore(read.referenceJson(),browserOperationKinds.message_read).wait(opts)).value;
 assert.equal(value.recorded,null);assert.equal(value.membershipEpoch,2);assert.equal(value.participantId,'recipient');
 const close=await room.close({expectedRevision:3,reason:'done',reasonCode:486},{...opts,operationId:'close'});
 assert.equal((await client.operations.restore(close.referenceJson(),browserOperationKinds.conversation_close).wait(opts)).value.id,'room');
 const frame=f.sent.find(v=>v.type==='conversation.close');assert.equal(frame.expected_revision,3);assert.equal(frame.payload.reason_code,486);
 assert.equal(f.sent.filter(v=>v.type==='message.read').length,1);assert.equal(f.sent.filter(v=>v.type==='conversation.close').length,1);
 setMode('revoked');await assert.rejects(room.history({cursor:page.nextCursor},opts),{kind:'authentication',certainty:'refused'});
},{path,algorithm}));
for(const fault of ['broadcast-history','history-scope','history-loop'])test('history rejects '+fault,()=>scenario(async({room})=>{
 await assert.rejects(room.history({cursor:'before'},opts),{kind:'protocol',certainty:'read-only'});
},{fault}));
for(const fault of ['ack-epoch','missing-recorded','foreign-close','still-open'])test('mutation rejects '+fault,()=>scenario(async({room})=>{
 const options={...opts,operationId:'original'};
 const promise=fault==='ack-epoch'||fault==='missing-recorded'?room.reportRead('message','2026-01-01T00:00:00Z',options):room.close({},options);
 await assert.rejects(promise,{kind:'protocol',certainty:'uncertain'});
},{fault}));
test('invalid close/read/history cannot transmit',()=>scenario(async({room,f})=>{
 const before=f.sent.length,options={...opts,operationId:'original'};
 assert.throws(()=>room.close({reasonCode:65536},options),{kind:'validation'});
 assert.throws(()=>room.reportRead('message','invalid',options),{kind:'validation'});
 await assert.rejects(room.history({limit:128},opts),{kind:'validation'});
 assert.equal(f.sent.length,before);
}));

function departure(changes={}){
 const event=JSON.parse(readFileSync(new URL('./events_matrix.json',import.meta.url))).valid.find(v=>v.name==='session_participant_left original readiness appearance').outcome.data.events[0];
 event.cursor='cursor-1';event.conversation_id=event.data.data.session.conversation_id='room';
 Object.assign(event.data.data,{reason:'disconnected',membership_epoch:9,...changes});
 return event;
}
test('signed live and resumed journal preserve the original disconnected appearance',()=>scenario(async({room,journal})=>{
 journal.push(departure());
 for(const input of [{},{after:browserCursor('cursor-0')}]){
  const reader=room.events(input,opts);await reader.ready();
  const value=(await reader.next()).value;
  assert.equal(value.data.data.reason,'disconnected');assert.equal(value.data.data.membership_epoch,9);
  await reader.close();
 }
}));
for(const changes of [{reason:'other'},{reason:['disconnected']},{membership_epoch:0},{participant_id:'other'},{left_at:5}])
 test('signed departure rejects '+JSON.stringify(changes),()=>scenario(async({room,journal})=>{
  journal.push(departure(changes));const reader=room.events({},opts);
  await assert.rejects(reader.next(),{kind:'protocol'});await reader.close();
 }));

for(const [fault,input] of [['out-of-range',{}],['fractional-close',{}],['requested-code',{reasonCode:0}],['requested-reason',{reason:''}]])
 test('close refuses mismatched '+fault+' even when signed fact and acknowledgement agree',()=>scenario(async({room})=>{
  await assert.rejects(room.close(input,{...opts,operationId:'original'}),{kind:'protocol',certainty:'uncertain'});
 },{fault}));
for(const fault of ['changed-message','changed-participant','changed-epoch','changed-state','changed-reason','changed-code','changed-time'])
 test('live operation.get refuses '+fault+' after acknowledgement',()=>scenario(async({client,room,f})=>{
  const options={...opts,operationId:'original'};
  const op=await (['changed-reason','changed-code','changed-time'].includes(fault)
   ? room.close({},options)
   : room.reportRead('message','2026-01-01T00:00:00Z',options));
  assert.deepEqual(Object.keys(op.referenceJson()).sort(),['command','operation_id','schema','scope']);
  const live=client.operations.recover(op.reference);
  await assert.rejects(fault==='changed-epoch'?live.status(opts):live.wait(opts),{kind:'protocol',certainty:'recorded'});
  assert.equal(f.sent.filter(v=>v.type==='message.read'||v.type==='conversation.close').length,1);
 },{fault}));
