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
 const sources=[],waiting=[];
 const subscribed=()=>sources.length?Promise.resolve(sources.shift()):new Promise(resolve=>waiting.push(resolve));
 return fixture(async f=>{
  const client=await BrowserSdkClient.connect({tenantId:'tnt_default',identityId:f.options.identityId,deviceId:f.options.device.id,endpoints:{webtransport:'https://fixture.invalid/connect','wss-webrtc':'wss://fixture.invalid/connect'},preferredTransport:path,resolveEnrollment:async()=>f.options,timeoutMs:500});const room=client.conversations.byId(id('room'));
  try{return await run({client,room,f,records,journal,subscribed,setMode:v=>mode=v,setGate:v=>gate=v});}finally{await client.close({timeoutMs:500});}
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
  const busy=async(scope=frame)=>{
   await peer.emit('error',{code:503,category:'authorization',reason:'authority_unavailable'},frame.id,scope);
   return true;
  };
  if(frame.type==='conversation.get' && mode==='snapshot-busy'){mode=undefined;return busy();}
  if(frame.type==='conversation.get' && mode==='snapshot-busy-then-silent'){mode='silent-snapshot';return busy();}
  if(frame.type==='conversation.get' && mode==='silent-snapshot')return true;
  if(frame.type==='conversation.get' && mode==='snapshot-foreign')return busy({...frame,cid:'other'});
  if(frame.type==='conversation.get' && mode==='snapshot-partial'){
   await peer.emit('conversation.snapshot',{revision:0,cursor:'cursor-0',items:[],has_more:false},frame.id,frame);
   return busy();
  }
  if(frame.type==='conversation.get')return reply('conversation.snapshot',{revision:0,cursor:'cursor-0',items:[{kind:'conversation',data:{conversation_id:'room',revision:0,closed:false,policy:'persistent'}}],has_more:false});
  if(frame.type==='conversation.subscribe'){
   if(!frame.payload.live && mode==='finite-busy'){mode=undefined;return busy();}
   if(frame.payload.live && mode==='live-busy'){mode=undefined;return busy();}
   if(frame.payload.live && mode==='busy-then-silent'){mode='silent-renewal';return busy();}
   if(frame.payload.live && mode==='always-busy')return busy();
   if(mode==='revoked')return peer.emit('error',{code:403,category:'auth',reason:'forbidden'},frame.id,frame).then(()=>true);
   const position=Number(frame.payload.after.split('-').at(-1));const selected=journal.find(v=>Number(v.cursor.split('-').at(-1))>position);const captured=selected?structuredClone(selected):undefined;if(gate)await gate(frame);
   if(frame.payload.live===true){
    assert.equal(frame.payload.limit,1);
    assert.equal(frame.payload.lease_seconds,10);
    if(mode==='registration-gap') {
     await peer.emit('error',{code:409,category:'state',reason:'resync_required'},frame.id,frame);
     return true;
    }
    const expires_at=Math.floor(Date.now()/1000)+(mode==='short-lease'?2:10);
    const emit=async(event,details={},scope=frame,requestId=frame.id)=>{
     if(event)await peer.emit('conversation.event',{event_id:event.event_id,cursor:event.cursor,kind:event.kind,revision:event.revision,data:event},requestId,{...scope,operation_id:event.operation_id});
     await peer.emit('ack',{details:{cursor:event?.cursor??frame.payload.after,has_more:false,resync_required:false,lease:'lease-bound',live:true,expires_at,...details}},requestId,scope);
    };
    if(mode!=='silent-renewal')await emit(captured);
    const source={peer,frame,emit};
    if(waiting.length)waiting.shift()(source);else sources.push(source);
    return true;
   }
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
 setMode('revoked');await assert.rejects(room.history({cursor:page.nextCursor},opts),{kind:'authentication',certainty:'read-only'});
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

const subscriptions=f=>f.sent.filter(v=>v.type==='conversation.subscribe');
for(const path of ['webtransport','wss-webrtc'])test(`signed ${path} event reader waits without empty-page polling and reauthorizes pushed hints`,()=>scenario(async({room,f,journal,subscribed})=>{
 const reader=room.events({},{timeoutMs:1000});
 assert.equal(await reader.ready(),'cursor-0');
 const waiting=reader.next();
 const source=await subscribed();
 await new Promise(resolve=>setTimeout(resolve,115));
 assert.deepEqual(subscriptions(f).map(v=>v.payload.live),[false,true]);
 assert.equal(source.frame.payload.after,'cursor-0');
 journal.push(fact());
 // The pushed envelope alone cannot supply a body or change the cursor.
 await source.emit(fact(9));
 const event=(await waiting).value;
 assert.equal(event.eventId,'fact-1');
 assert.equal(event.cursor,'cursor-1');
 assert.equal(event.data.data.body,'synthetic-1');
 assert.deepEqual(subscriptions(f).map(v=>v.payload.after),['cursor-0','cursor-0','cursor-0']);
 const next=reader.next();
 const second=await subscribed();
 assert.equal(second.frame.payload.after,'cursor-1');
 await source.emit(fact(3));
 await reader.close();
 assert.deepEqual(await next,{done:true,value:undefined});
 assert.equal(subscriptions(f).filter(v=>v.payload.live).length,2);
},{path}));

test('a fact between the empty finite read and registration is recovered from the live initial page',()=>scenario(async({room,journal,setGate,f})=>{
 const reader=room.events({},opts);
 await reader.ready();
 let first=true;
 setGate(frame=>{if(first&&!frame.payload.live){first=false;journal.push(fact());}});
 assert.equal((await reader.next()).value.eventId,'fact-1');
 assert.deepEqual(subscriptions(f).map(v=>v.payload.live),[false,true,false]);
 await reader.close();
}));

test('one physical subscription serves concurrent readers of the same conversation',()=>scenario(async({room,journal,subscribed,f,setGate})=>{
 const a=room.events({},opts),b=room.events({},opts);
 await Promise.all([a.ready(),b.ready()]);
 const first=a.next(),source=await subscribed();
 const reading=new Promise(resolve=>setGate(()=>resolve()));
 const second=b.next();
 await reading;
 await new Promise(setImmediate);
 journal.push(fact());await source.emit(fact());
 const delivered=await Promise.all([first,second]);
 assert.deepEqual(delivered.map(v=>v.value.eventId),['fact-1','fact-1']);
 assert.equal(subscriptions(f).filter(v=>v.payload.live).length,1);
 await Promise.all([a.close(),b.close()]);
}));

test('authority loss after a push cannot disclose a queued fact or advance the delivered cursor',()=>scenario(async({room,f,journal,setMode,subscribed})=>{
 const reader=room.events({},opts);await reader.ready();
 const waiting=reader.next(),source=await subscribed();
 journal.push(fact());setMode('revoked');
 await source.emit(fact());
 await assert.rejects(waiting,{kind:'authentication'});
 setMode(undefined);
 assert.equal((await reader.next()).value.eventId,'fact-1');
 assert(subscriptions(f).every(v=>v.payload.after==='cursor-0'));
 await reader.close();
}));

for(const [mode,kind] of [['foreign','protocol'],['resync','resync-required'],['expired','resync-required'],['lease','protocol'],['missing-event','resync-required'],['empty-push','resync-required']])
 test(`signed live subscription rejects ${mode} without adopting its cursor`,()=>scenario(async({room,f,journal,subscribed})=>{
 const reader=room.events({},opts);await reader.ready();
 const waiting=reader.next(),source=await subscribed();
 const details=mode==='resync'?{live:false,resync_required:true,cursor:'new-position'}:mode==='expired'?{expires_at:1}:mode==='lease'?{lease:''}:mode==='missing-event'?{has_more:true}:{};
 await source.emit(undefined,details,mode==='foreign'?{cid:'other'}:source.frame);
 await assert.rejects(waiting,{kind});
 journal.push(fact());
 assert.equal((await reader.next()).value.cursor,'cursor-1');
 assert(subscriptions(f).every(v=>v.payload.after==='cursor-0'));
 await reader.close();
}));

test('a timed-out live reader detaches and ignores retired lease events',()=>scenario(async({room,journal,subscribed,f})=>{
 const reader=room.events({},{timeoutMs:160});await reader.ready();
 const waiting=reader.next(),source=await subscribed();
 await assert.rejects(waiting,{kind:'deadline'});
 assert.equal(subscriptions(f).length,2);
 const next=reader.next(),fresh=await subscribed();
 await source.emit(fact(8));
 journal.push(fact());await fresh.emit(fact());
 assert.equal((await next).value.cursor,'cursor-1');
 assert.deepEqual(subscriptions(f).map(v=>v.payload.live),[false,true,false,true,false]);
 await reader.close();
}));

test('loss during a live wait requires explicit reenrollment on the next physical peer',()=>scenario(async({client,room,journal,subscribed})=>{
 const reader=room.events({},opts),after=await reader.ready();
 const pending=assert.rejects(reader.next(),{kind:'cancelled'});
 await subscribed();
 await client.reconnect({timeoutMs:500});
 await pending;
 journal.push(fact());const resumed=room.events({after},opts);
 assert.equal((await resumed.next()).value.eventId,'fact-1');
 await reader.close();await resumed.close();
}));


test('renewal at the signed lease deadline recovers a lost notice without any idle finite scan',()=>scenario(async({room,journal,subscribed,f,setMode})=>{
 const reader=room.events({},{timeoutMs:3500});
 await reader.ready();
 setMode('short-lease');
 const waiting=reader.next(),initial=await subscribed();
 setMode(undefined);
 journal.push(fact());
 const recovered=await waiting;
 assert.equal(recovered.value.cursor,'cursor-1');
 const fresh=await subscribed();
 assert.notEqual(fresh.frame.id,initial.frame.id);
 assert.equal(fresh.frame.payload.after,initial.frame.payload.after);
 assert.deepEqual(subscriptions(f).map(v=>v.payload.live),[false,true,true,false]);
 await reader.close();
}));

test('one signed busy renewal keeps the original watermark and ignores its old lease',()=>scenario(async({room,journal,subscribed,f,setMode})=>{
 const reader=room.events({},{timeoutMs:3500});
 await reader.ready();
 setMode('short-lease');
 const waiting=reader.next(),initial=await subscribed();
 setMode('live-busy');
 journal.push(fact());
 assert.equal((await waiting).value.cursor,'cursor-1');
 const live=subscriptions(f).filter(v=>v.payload.live);
 assert.equal(live.length,3);
 assert.equal(new Set(live.map(v=>v.id)).size,3);
 assert(live.every(v=>v.payload.after===initial.frame.payload.after));
 assert.deepEqual(subscriptions(f).map(v=>v.payload.live),[false,true,true,true,false]);
 await reader.close();
}));

for(const path of ['webtransport','wss-webrtc'])test(`a silent busy renewal on ${path} expires only that reader and drains its late reply without media`,()=>scenario(async({client,room,journal,subscribed,f,setMode})=>{
 const reader=room.events({},{timeoutMs:3500}),epoch=client.transport.physicalEpoch;
 await reader.ready();
 setMode('short-lease');
 const ended=assert.rejects(reader.next(),{kind:'resync-required',certainty:'read-only'});
 const initial=await subscribed();
 setMode('busy-then-silent');
 await ended;
 const live=subscriptions(f).filter(v=>v.payload.live);
 assert.equal(live.length,3);
 assert.equal(new Set(live.map(v=>v.id)).size,3);
 assert(live.every(v=>v.payload.after===initial.frame.payload.after));
 const late=await subscribed();
 assert.equal(late.frame.id,live[2].id);
 setMode(undefined);
 const page=await room.history({sinceMsgId:'previous',limit:1,includeAttachments:false},opts);
 assert.equal(page.messages[0].sender,'sender');
 assert.equal(client.transport.physicalEpoch,epoch);
 const next=reader.next(),fresh=await subscribed();
 assert.equal(fresh.frame.payload.after,'cursor-0');
 await late.emit(fact(9));
 journal.push(fact());await fresh.emit(fact());
 assert.equal((await next).value.cursor,'cursor-1');
 assert.equal(client.transport.physicalEpoch,epoch);
 await reader.close();
},{path}));

test('a second busy registration returns its refusal and keeps the reader position',()=>scenario(async({room,journal,f,setMode})=>{
 const reader=room.events({},opts);
 await reader.ready();
 setMode('always-busy');
 await assert.rejects(reader.next(),{kind:'application',certainty:'read-only',problem:{code:503,category:'authorization',reason:'authority_unavailable'}});
 assert.deepEqual(subscriptions(f).map(v=>v.payload.live),[false,true,true]);
 setMode('finite-busy');
 journal.push(fact());
 assert.equal((await reader.next()).value.cursor,'cursor-1');
 const reads=subscriptions(f);
 assert.deepEqual(reads.map(v=>v.payload.live),[false,true,true,false,false]);
 assert(reads.every(v=>v.payload.after==='cursor-0'));
 await reader.close();
}));

test('signed busy snapshot repeats once with a fresh request, never on a foreign or partial reply',()=>scenario(async({room,f,setMode})=>{
 setMode('snapshot-busy');
 await room.refresh(opts);
 const snapshots=()=>f.sent.filter(v=>v.type==='conversation.get');
 assert.equal(snapshots().length,2);
 assert.notEqual(snapshots()[0].id,snapshots()[1].id);
 assert.deepEqual(snapshots()[0].payload,snapshots()[1].payload);
 for(const mode of ['snapshot-foreign','snapshot-partial']){
  setMode(mode);
  const before=snapshots().length;
  await assert.rejects(room.refresh(opts),{kind:'application',certainty:'read-only'});
  assert.equal(snapshots().length,before+1);
 }
}));

test('a silent snapshot retry fails at its deadline without retiring shared control',()=>scenario(async({client,room,f,setMode})=>{
 const epoch=client.transport.physicalEpoch;
 setMode('snapshot-busy-then-silent');
 await assert.rejects(room.refresh(opts),{kind:'deadline',certainty:'read-only'});
 const reads=f.sent.filter(v=>v.type==='conversation.get');
 assert.equal(reads.length,2);
 assert.notEqual(reads[0].id,reads[1].id);
 assert.deepEqual(reads[0].payload,reads[1].payload);
 setMode(undefined);
 await room.refresh(opts);
 assert.equal(client.transport.physicalEpoch,epoch);
}));

test('a signed registration refusal requiring resync preserves the delivered cursor',()=>scenario(async({room,f,journal,setMode})=>{
 const reader=room.events({},opts);await reader.ready();
 setMode('registration-gap');
 await assert.rejects(reader.next(),{kind:'resync-required'});
 setMode(undefined);
 journal.push(fact());
 assert.equal((await reader.next()).value.cursor,'cursor-1');
 assert(subscriptions(f).every(v=>v.payload.after==='cursor-0'));
 await reader.close();
}));

test('cancelling a parked reader leaves the shared subscription available to its sibling',()=>scenario(async({room,journal,f,subscribed,setGate})=>{
 const controller=new AbortController();
 const a=room.events({},{...opts,signal:controller.signal}),b=room.events({},opts);
 await Promise.all([a.ready(),b.ready()]);
 const first=assert.rejects(a.next(),{kind:'cancelled'}),source=await subscribed();
 const reading=new Promise(resolve=>setGate(()=>resolve()));
 const second=b.next();
 await reading;
 await new Promise(setImmediate);
 controller.abort();
 await first;
 journal.push(fact());await source.emit(fact());
 assert.equal((await second).value.cursor,'cursor-1');
 assert.equal(subscriptions(f).filter(v=>v.payload.live).length,1);
 await Promise.all([a.close(),b.close()]);
}));

test('aborting a live reader releases its bounded slot without another next or close',()=>scenario(async({room,subscribed,f})=>{
 const controller=new AbortController();
 const reader=room.events({},{...opts,signal:controller.signal});
 await reader.ready();
 const pending=assert.rejects(reader.next(),{kind:'cancelled'});
 const source=await subscribed();
 controller.abort();
 await pending;
 const reserved=Array.from({length:8},()=>room.events({},opts));
 assert.throws(()=>room.events({},opts),{kind:'conflict'});
 await source.emit(fact());
 await Promise.all(reserved.map(r=>r.close()));
 assert.equal(subscriptions(f).length,2);
}));
