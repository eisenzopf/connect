import {createHash} from 'node:crypto';
import {loadMedia,exchangeMedia} from './packet-codec.mjs';
// Copy into an installed external Node project. Uses exported SDK API only.
import assert from 'node:assert/strict';
import {readFile,writeFile,realpath} from 'node:fs/promises';
import {createInterface} from 'node:readline';
import {fileURLToPath} from 'node:url';
import {NodeClient,NodeSdkError,SdkRtpPacket,SdkTextData,SdkJsonData,SdkBinaryData,sdkCursor,CanonicalError,CanonicalHttpClient,HttpClient,ConnectError} from '@rudeless/connect';
const spec=JSON.parse(await readFile(process.argv[2],'utf8'));
assert.ok((await realpath(fileURLToPath(import.meta.resolve('@rudeless/connect')))).startsWith(spec.project+'/node_modules/'));
const opts={timeoutMs:4000},mutation={...opts,operationId:'typed-node-original-send'};
const lines=createInterface({input:process.stdin})[Symbol.asyncIterator]();
async function resume(expected) {
 let timer;try {const next=await Promise.race([lines.next(),new Promise((_,reject)=>{timer=setTimeout(()=>reject(new Error('phase deadline')),10000);})]);assert.equal(next.value,expected);}finally{clearTimeout(timer);}
}
const emit=v=>process.stdout.write(JSON.stringify(v)+'\n');
const stopped=async()=>{
 const pids=(await readFile(spec.pid_file,'utf8')).trim().split('\n').filter(Boolean).map(Number);
 for(const pid of pids)assert.throws(()=>process.kill(pid,0),e=>e.code==='ESRCH');return pids.length;
};
const record=frames=>{const p=frames.find(f=>f.type==='operation.updated')?.payload;assert.ok(p);return p;};
let client=new NodeClient({config:spec.config,executable:spec.executable});
let peerClient, rawRevokedClient, authorityEvents;
let checkpoint="create",observedKind=null,observedCertainty=null,observedHttpStatus=null;
const captureFailure=error=>{
 observedKind=error instanceof CanonicalError?error.kind:error instanceof ConnectError?['unauthorized','forbidden'].includes(error.code)?'http-'+error.code:'application-error':null;
 observedCertainty=error instanceof CanonicalError?error.certainty:null;
 observedHttpStatus=error instanceof ConnectError&&Number.isSafeInteger(error.httpStatus)&&error.httpStatus>=100&&error.httpStatus<=599?error.httpStatus:null;
};
const progress=stage=>{checkpoint=stage;observedKind=null;observedCertainty=null;observedHttpStatus=null;emit({phase:'progress',checkpoint:stage});};
async function audioVideoJourney(owner,other,session){
 const completed=async promise=>(await (await promise).wait(opts)).value;
 const peerSession=other.conversations.byId(session.conversationId).sessions.byId(session.id);
 const offer=(where,side)=>completed(where.connections.offer({connectionId:'node-av-'+side,streams:{first:{id:'node-av-'+side+'-audio',kind:'audio',direction:'sendrecv',codecs:{first:'g.711-mu',rest:[]}},rest:[{id:'node-av-'+side+'-video',kind:'video',direction:'sendrecv',codecs:{first:'vp8',rest:[]}}]}},{...opts,operationId:'node-av-'+side+'-offer'}));
 const source=await offer(session,'source'),target=await offer(peerSession,'target');
 for(const [connection,remote]of [[source,'target'],[target,'source']])await completed(connection.streams.subscribe({selectors:{first:{stream:'node-av-'+remote+'-audio'},rest:[{stream:'node-av-'+remote+'-video'}]},expectedStreamRevision:connection.receiptStreamRevision},{...opts,operationId:'node-av-'+connection.id+'-select'}));
 // Selection is server readiness. Open both original local media owners and
 // verify their current receive bindings before either finite source starts.
 await Promise.all([[source,'source','target'],[target,'target','source']].map(async([connection,side,remote])=>{
  const selected=await connection.media.refresh(opts);
  assert.equal(selected.binding.connectionId,connection.id);
  for(const [id,medium]of [['node-av-'+side+'-audio','audio'],['node-av-'+remote+'-video','video']])
   assert.ok(selected.streams.some(stream=>stream.id===id&&stream.medium===medium));
 }));
 const capture=async(connection,side,remote,ssrc)=>{
  const input=await loadMedia(spec.av_fixture_dir+'/node-'+side+'.mulaw',spec.av_fixture_dir+'/node-'+side+'.ivf');
  return exchangeMedia(connection.streams.byId('node-av-'+side+'-audio').media,connection.streams.byId('node-av-'+side+'-video').media,connection.streams.byId('node-av-'+side+'-audio').media,connection.streams.byId('node-av-'+remote+'-video').media,input,spec.pid_file+'.av-'+side,ssrc);
 };
 const results=await Promise.allSettled([capture(source,'source','target',0x4e410001),capture(target,'target','source',0x4e420001)]);
 for(const result of results){if(result.status==='rejected')throw result.reason;assert.equal(result.value.audioBytes,4800);assert.equal(result.value.videoFrames,6);}
 for(const connection of [source,target])await completed(connection.end({reasonCode:1000,reason:'complete'},{...opts,operationId:connection.id+'-end'}));
}
// Both people hear each other, so the Session turns active. That observation
// advances only its state revision, which can never stand in for the topology
// revision. Both devices stay connected.
async function activate(session,peerSession){
 const completed=async promise=>(await (await promise).wait(opts)).value;
 const offer=(where,side)=>completed(where.connections.offer({connectionId:'node-live-'+side,streams:{first:{id:'node-live-'+side+'-audio',kind:'audio',direction:'sendrecv',codecs:{first:'g.711-mu',rest:[]}},rest:[]}},{...opts,operationId:'node-live-'+side+'-offer'}));
 const source=await offer(session,'source'),target=await offer(peerSession,'target');
 for(const [connection,remote]of [[source,'target'],[target,'source']])await completed(connection.streams.subscribe({selectors:{first:{stream:'node-live-'+remote+'-audio'},rest:[]},expectedStreamRevision:connection.receiptStreamRevision},{...opts,operationId:connection.id+'-select'}));
 const speak=async(connection,side,ssrc)=>{
  const stream=connection.streams.byId('node-live-'+side+'-audio').media;
  for(let n=1;n<=50;n++){
   const header=Buffer.alloc(12);header[0]=0x80;header.writeUInt16BE(n,2);header.writeUInt32BE(n*160,4);header.writeUInt32BE(ssrc,8);
   await stream.sendRtp(new SdkRtpPacket(n,Buffer.concat([header,Buffer.alloc(160,0x80)])),opts);await new Promise(done=>setTimeout(done,20));
  }
 };
 await Promise.all([speak(source,'source',0x4e430001),speak(target,'target',0x4e440001)]);
 const active=await session.refresh(opts);assert.equal(active.state,'active');assert.notEqual(active.revision,active.topologyRevision);
 await assert.rejects(session.end({reasonCode:1000,reason:'wrong revision family',expectedTopologyRevision:active.revision},{...opts,operationId:'typed-session-wrong-revision-family'}),e=>{assert.ok(e instanceof NodeSdkError);assert.equal(e.certainty,'refused');return true;});
}
async function mediaJourney(owner,other,room,native,solo,peer,own){
 const completed=async promise=>(await (await promise).wait(opts)).value;
 progress('media-packets');
 const selected=await native.media.refresh(opts),audio=native.streams.byId('typed-native-audio').media;
 assert.equal(selected.binding.connectionId,native.id);assert.equal(selected.streams[0].id,'typed-native-audio');
 const header=Buffer.alloc(12);header[0]=0x80;header.writeUInt16BE(1,2);header.writeUInt32BE(160,4);header.writeUInt32BE(0x4e4d5031,8);
 const pcmu=Buffer.from(Array.from({length:160},(_,i)=>i%16<8?0x80:0));
 assert.equal((await audio.sendRtp(new SdkRtpPacket(1,Buffer.concat([header,pcmu])),opts)).boundary,'local-media-queue');
 const now=Date.now()/1000+2208988800,ntp=(BigInt(Math.floor(now))<<32n)+BigInt(Math.floor((now-Math.floor(now))*2**32));
 const clock={ssrc:0x4e4d5031,ntp,rtp:160,packets:1,octets:160,cname:'synthetic-node-media'};
 if(selected.sourceClock)assert.equal((await audio.sendClock(2,clock,opts)).boundary,'local-media-queue');
 else await assert.rejects(audio.sendClock(2,clock,opts),e=>e instanceof NodeSdkError&&e.kind==='unsupported'&&e.certainty==='not-submitted');
 progress('media-av');
 await audioVideoJourney(owner,other,solo);
 progress('media-data-setup');
 const capabilities={audio:['g.711-mu'],video:['vp8'],screen:['vp8'],data:['reliable-ordered']};
 const dataSession=await completed(room.sessions.invite({sessionId:'node-data-session',to:[peer.id],medium:'mixed',intent:'synthetic reliable data',capabilities},{...opts,operationId:'node-data-invite'}));
 const otherSession=other.conversations.byId(room.id).sessions.byId(dataSession.id),current=await otherSession.refresh(opts);
 await completed(otherSession.accept({capabilities,expectedTopologyRevision:current.topologyRevision},{...opts,operationId:'node-data-accept'}));
 const recovery=new NodeClient({config:spec.config,executable:spec.executable});
 try{
  for(const format of ['text','json','binary']){
   progress('media-data-'+format);
   const payload=format==='text'?new SdkTextData('🦀'+'x'.repeat(65532)):format==='json'?new SdkJsonData({data:'x'.repeat(65525)}):new SdkBinaryData(Buffer.from(Array.from({length:65536},(_,i)=>i%256)));
   const bytes=Buffer.from(format==='binary'?payload.value:format==='text'?payload.value:JSON.stringify(payload.value));assert.equal(bytes.length,65536);
   const sourceId='node-data-'+format+'-source-stream',targetId='node-data-'+format+'-target-stream';
   const offer=(where,side)=>completed(where.connections.offer({connectionId:'node-data-'+format+'-'+side,streams:{first:{id:side==='source'?sourceId:targetId,kind:'data',direction:'sendrecv',codecs:{first:format,rest:[]}},rest:[]}},{...opts,operationId:'node-data-'+format+'-'+side+'-offer'}));
   const source=await offer(dataSession,'source'),target=await offer(otherSession,'target');
   for(const [connection,remoteId]of [[source,targetId],[target,sourceId]])await completed(connection.streams.subscribe({selectors:{first:{stream:remoteId},rest:[]},expectedStreamRevision:connection.receiptStreamRevision},{...opts,operationId:'node-data-'+connection.id+'-select'}));
   const sender=source.streams.byId(sourceId).media,receiver=target.streams.byId(sourceId).media;
   const intent={messageId:'node-data-'+format+'-message',to:{first:peer.id,rest:[]},payload},mutation={...opts,operationId:'node-data-'+format+'-send'};
   await writeFile(spec.pid_file+'.data-'+format+'.bin',bytes,{mode:0o600});
   await writeFile(spec.pid_file+'.data-'+format+'.json',JSON.stringify({messageId:intent.messageId,operationId:mutation.operationId,recipient:peer.id,connectionId:source.id,format}),{mode:0o600});
   const operation=await sender.sendData(intent,mutation),original=await operation.wait(opts),received=await receiver.receiveData(opts);
   assert.equal(original.value.boundary,'core-queue-admission');assert.equal(received.messageId,intent.messageId);assert.equal(received.operationId,mutation.operationId);assert.equal(received.fromParticipant,own.id);assert.deepEqual(received.payload.value,payload.value);
   const saved=operation.referenceJson();await writeFile(spec.pid_file+'.data-'+format+'.reference.json',JSON.stringify(saved),{mode:0o600});
   const restored=await recovery.operations.restore(saved,recovery.operationKinds.data_send).wait(opts);assert.equal(restored.snapshot.recordId,original.snapshot.recordId);assert.deepEqual(restored.value,original.value);
   await assert.rejects(recovery.media.connection({conversationId:room.id,sessionId:dataSession.id,connectionId:source.id}).refresh(opts),e=>e instanceof NodeSdkError&&e.kind==='unsupported'&&e.certainty==='read-only');
   assert.deepEqual(await completed(sender.sendData(intent,mutation)),original.value);
   await assert.rejects(receiver.receiveData({timeoutMs:80}),e=>e instanceof NodeSdkError&&e.kind==='deadline'&&e.certainty==='read-only');
   await assert.rejects(sender.sendData({...intent,messageId:'node-data-'+format+'-changed'},mutation),e=>e instanceof NodeSdkError&&e.kind==='authentication'&&e.certainty==='refused'&&e.operation.operationId===mutation.operationId);
   const returnIntent={messageId:'node-data-'+format+'-return-message',to:{first:own.id,rest:[]},payload},reverse={...opts,operationId:'node-data-'+format+'-return'};
   await writeFile(spec.pid_file+'.data-'+format+'.return.json',JSON.stringify({messageId:returnIntent.messageId,operationId:reverse.operationId,recipient:own.id,connectionId:target.id,format}),{mode:0o600});
   await completed(target.streams.byId(targetId).media.sendData(returnIntent,reverse));
   const returned=await source.streams.byId(targetId).media.receiveData(opts);assert.equal(returned.operationId,reverse.operationId);assert.equal(returned.fromParticipant,peer.id);assert.deepEqual(returned.payload.value,payload.value);
   for(const connection of [source,target])await completed(connection.end({reasonCode:1000,reason:'complete'},{...opts,operationId:'node-data-'+connection.id+'-end'}));
  }
  assert.equal((await owner.media.dataStats(opts)).queuedBytes,0);assert.equal((await other.media.dataStats(opts)).queuedBytes,0);
 }finally{await recovery.close(opts);}
 const end=await dataSession.refresh(opts);await completed(dataSession.end({reasonCode:1000,reason:'complete',expectedTopologyRevision:end.topologyRevision},{...opts,operationId:'node-data-session-end'}));
 emit({phase:'media-complete',native_av_utility_capture:true,native_media_negotiation:true,native_rtp_local_queue:true,native_clock_local_queue:selected.sourceClock,native_clock_unnegotiated_refused:!selected.sourceClock,
  native_data_typed_round_trip:true,native_data_full_64k:true,native_data_original_recovery:true,native_data_one_effect_replay:true,native_data_changed_intent_refused:true,native_data_foreign_custody_refused:true});
}
const http=new CanonicalHttpClient({endpoint:spec.http,credential:spec.credential});
const application=new HttpClient(spec.http,spec.credential,opts.timeoutMs);
try {
 const created=await client.conversations.create({participants:[spec.peer_identity],policy:'persistent'},{...opts,operationId:'typed-node-room'});
 const createSaved=created.referenceJson(),room=(await created.wait(opts)).value;
 assert.equal(created.reference.command,'conversation.create');assert.equal((await client.operations.restore(createSaved,client.operationKinds.conversation_create).wait(opts)).value.id,room.id);
 const refreshed=await room.refresh(opts);assert.equal(refreshed.id,room.id);
 const peer=refreshed.participants.find(p=>p.identityId===spec.peer_identity);assert.ok(peer);
 const first=room.participants.byId(peer.id);
 await (await first.remove({expectedConversationRevision:refreshed.revision},{...opts,operationId:'typed-node-member-reset'})).wait(opts);
 await assert.rejects(first.refresh(opts),e=>{assert.ok(e instanceof NodeSdkError);assert.equal(e.kind,'receipt-unavailable');assert.equal(e.certainty,'read-only');return true;});
 const reset=await room.refresh(opts),addInput={identityId:spec.peer_identity,kind:peer.kind,role:'participant',expectedRevision:reset.revision};
 const added=await room.participants.add(addInput,{...opts,operationId:'typed-node-member-add'}),addedSaved=added.referenceJson(),member=(await added.wait(opts)).value;
 assert.equal(member.id,peer.id);const epoch=(await member.refresh(opts)).membershipEpoch;
 const beforeRole=await room.refresh(opts);
 await (await member.update({role:'observer',expectedConversationRevision:beforeRole.revision},{...opts,operationId:'typed-node-member-role'})).wait(opts);
 assert.equal((await member.refresh(opts)).role,'observer');
 // Explicit replay returns the original logical operation, without another admission.
 assert.equal((await (await room.participants.add(addInput,{...opts,operationId:'typed-node-member-add'})).wait(opts)).value.id,peer.id);
 await assert.rejects(member.update({role:'participant',expectedConversationRevision:reset.revision},{...opts,operationId:'typed-node-member-stale'}),e=>{assert.ok(e instanceof NodeSdkError);assert.equal(e.certainty,'refused');return true;});
 const beforeRemove=await room.refresh(opts);await (await member.remove({expectedConversationRevision:beforeRemove.revision},{...opts,operationId:'typed-node-member-remove'})).wait(opts);
 await assert.rejects(member.refresh(opts),e=>{assert.equal(e.kind,'receipt-unavailable');return true;});
 const beforeReturn=await room.refresh(opts),returned=(await (await room.participants.add({...addInput,expectedRevision:beforeReturn.revision},{...opts,operationId:'typed-node-member-return'})).wait(opts)).value;
 assert.equal(returned.id,peer.id);const currentMemberEpoch=(await returned.refresh(opts)).membershipEpoch;assert.ok(currentMemberEpoch>epoch);
 await assert.rejects(client.operations.restore(addedSaved,client.operationKinds.conversation_participant_add).status(opts),e=>{assert.ok(e instanceof NodeSdkError);assert.equal(e.kind,'authentication');assert.equal(e.certainty,'read-only');return true;});
 progress('capabilities');
 const runtime=await client.capabilities.refresh(opts);assert.equal(runtime.runtimeRole,'node');assert.equal(runtime.selectedTransport,'quic');assert.deepEqual([...runtime.features].sort(),['application-functions','durable-events','incoming-invitations','message-receipts','native-programmatic-media','original-id-operations','raw-canonical']);
 await client.capabilities.require('original-id-operations',opts);
 await client.capabilities.require('native-programmatic-media',opts);
 progress('session');
 const capabilities={audio:['g.711-mu','g.711-a'],video:['vp8'],screen:['vp8'],data:['reliable-ordered']};
 const own=refreshed.participants.find(p=>p.id!==peer.id);assert.ok(own);
 const solo=(await (await room.sessions.invite({sessionId:'typed-node-solo',to:[],medium:'voice',intent:'typed-control',capabilities},{...opts,operationId:'typed-session-solo'})).wait(opts)).value;
 let current=await solo.refresh(opts);assert.equal(current.state,'accepted');assert.equal(current.conversationId,room.id);
 await (await solo.update({action:'role-change',participantId:own.id,role:'observer'},current.topologyRevision,{...opts,operationId:'typed-session-role'})).wait(opts);
 current=await solo.refresh(opts);
 await (await solo.update({action:'role-change',participantId:own.id,role:'participant'},current.topologyRevision,{...opts,operationId:'typed-session-role-return'})).wait(opts);
 current=await solo.refresh(opts);
 await (await solo.update({action:'medium-upgrade',media:{first:'audio',rest:['video']}},current.topologyRevision,{...opts,operationId:'typed-session-upgrade'})).wait(opts);
 const beforeUpgrade=current.topologyRevision;
 current=await solo.refresh(opts);assert.ok(current.media.includes('video'));assert.ok(current.topologyRevision>beforeUpgrade);
 await assert.rejects(solo.end({reasonCode:1000,reason:'stale topology',expectedTopologyRevision:beforeUpgrade},{...opts,operationId:'typed-session-stale-topology'}),e=>{assert.ok(e instanceof NodeSdkError);assert.equal(e.certainty,'refused');return true;});
 await (await solo.update({action:'codec-renegotiate',codecPreferences:{first:'g.711-mu',rest:['vp8']}},current.topologyRevision,{...opts,operationId:'typed-session-codecs'})).wait(opts);
 current=await solo.refresh(opts);assert.deepEqual(current.codecPreferences,['g.711-mu','vp8']);
 peerClient=new NodeClient({config:spec.peer_config,executable:spec.executable});
 await peerClient.capabilities.require('incoming-invitations',opts);
 const incoming=peerClient.incomingInvitations(opts),hintWait=incoming.next();void hintWait.catch(()=>{});
 await (await solo.inviteParticipants({to:{first:peer.id,rest:[]},medium:'voice+video',intent:'typed-control',capabilities,expectedTopologyRevision:current.topologyRevision},{...opts,operationId:'typed-session-extend'})).wait(opts);
 const received=await hintWait;assert.equal(received.done,false);const hint=received.value;assert.ok(hint);assert.notEqual(hint.operationId,'typed-session-extend');assert.equal(hint.source.correlationId,hint.operationId);assert.equal(hint.from,own.id);assert.equal(hint.to,peer.id);assert.equal(hint.medium,'voice+video');assert.deepEqual(JSON.parse(JSON.stringify(hint.capabilities)),capabilities);
 const peerRoom=peerClient.conversations.byId(room.id),peerSolo=hint.session;assert.equal(peerSolo.id,solo.id);assert.equal(peerSolo.conversationId,room.id);
 await incoming.close();await peerClient.capabilities.require('incoming-invitations',opts);
 current=await peerSolo.refresh(opts);
 await (await peerSolo.accept({capabilities,expectedTopologyRevision:current.topologyRevision},{...opts,operationId:'typed-session-extend-accept'})).wait(opts);
 emit({phase:'controls-ready',conversation_id:room.id,session_participants_accepted:true,incoming_original_hint:true,incoming_session_decision:true,incoming_close_control_live:true,incoming_source_sha256:createHash('sha256').update(hint.operationId).digest('hex')});
 await resume('native');
 progress('native-offer');
 const nativeInput=(connectionId,streamId)=>({connectionId,streams:{first:{id:streamId,kind:'audio',direction:'sendrecv',codecs:{first:'g.711-mu',rest:['g.711-a']}},rest:[]}});
 const nativeOffer=await solo.connections.offer(nativeInput('typed-node-native','typed-native-audio'),{...opts,operationId:'typed-native-offer'}),native=(await nativeOffer.wait(opts)).value;
 const nativeSaved=nativeOffer.referenceJson();assert.equal(native.id,'typed-node-native');assert.ok(native.receiptStreamRevision>0);
 assert.equal((await native.refresh(opts)).streamRevision,native.receiptStreamRevision);
 const audio=native.streams.byId('typed-native-audio');assert.equal((await audio.refresh(opts)).ownership,'observation');
 assert.equal((await (await solo.connections.offer(nativeInput('typed-node-native','typed-native-audio'),{...opts,operationId:'typed-native-offer'})).wait(opts)).value.id,native.id);
 progress('peer-offer');
 const remote=(await (await peerSolo.connections.offer(nativeInput('typed-peer-native','typed-peer-audio'),{...opts,operationId:'typed-peer-offer'})).wait(opts)).value;
 await mediaJourney(client,peerClient,room,native,solo,peer,own);
 let streamRevision=native.receiptStreamRevision;
 const updateNative=async(input,id)=>{const op=await native.update(input,streamRevision,{...opts,operationId:id}),result=(await op.wait(opts)).value;assert.equal(result.connection.id,native.id);assert.ok(result.connectionGeneration>0);streamRevision=result.streamRevision;return result;};
 progress('native-quality');
 assert.equal((await updateNative({action:'quality',intervalMs:250},'typed-native-quality')).outcome.kind,'quality');
 progress('native-gates');
 const muted=await updateNative({action:'mute',streams:{first:audio.id,rest:[]}},'typed-native-mute');assert.equal(muted.outcome.kind,'gates');assert.ok(muted.outcome.streams.every(s=>s.sourceMuted));
 await updateNative({action:'unmute',streams:{first:audio.id,rest:[]}},'typed-native-unmute');
 const held=await updateNative({action:'hold',direction:'inactive',streams:{first:audio.id,rest:[]}},'typed-native-hold');assert.equal(held.outcome.kind,'gates');assert.ok(held.outcome.streams.every(s=>s.state==='paused'));
 assert.equal((await audio.refresh(opts)).state,'paused');
 await updateNative({action:'resume',streams:{first:audio.id,rest:[]}},'typed-native-resume');
 progress('native-codecs');
 const codecs=await updateNative({action:'codec-renegotiate',streams:{first:audio.id,rest:[]},codecPreferences:{first:'g.711-a',rest:[]}},'typed-native-codecs');assert.equal(codecs.outcome.kind,'codecs');
 progress('native-selection');
 const selectedOp=await native.streams.subscribe({selectors:{first:{participant:peer.id,kinds:{first:'audio',rest:[]}},rest:[]},expectedStreamRevision:streamRevision},{...opts,operationId:'typed-native-subscribe'}),selected=(await selectedOp.wait(opts)).value;streamRevision=selected.streamRevision;assert.equal(selected.connection.id,native.id);assert.ok(selected.bindings===null||Array.isArray(selected.bindings));
 const beforeUnsubscribe=await native.streams.unsubscribe({streams:{first:'typed-peer-audio',rest:[]},expectedStreamRevision:streamRevision},{...opts,operationId:'typed-native-unsubscribe'}),unsubscribed=(await beforeUnsubscribe.wait(opts)).value;streamRevision=unsubscribed.streamRevision;
 const nativeRecord=await nativeOffer.status(opts),nativeHttp=record(await http.request('operation.get',{operation_id:'typed-native-offer'},{cid:room.id,sid:solo.id,connid:native.id},opts));assert.equal(nativeRecord.recordId,nativeHttp.record_id);
 progress('native-movement-refusals');
 const movementSnapshot=await solo.refresh(opts);
 for(const [command,operationId,submit] of [
  ['session.handoff','typed-handoff-without-grant',()=>solo.handoff({via:native.id,retain:remote.id,from:own.id,to:peer.id,outgoing:'observe',role:{scope:'session'},expectedTopologyRevision:movementSnapshot.topologyRevision},{...opts,operationId:'typed-handoff-without-grant'})],
  ['connection.replace','typed-move-without-grant',()=>native.replaceDevice({retain:remote.id,target:{endpoint:'typed-ungranted-endpoint'},expectedTopologyRevision:movementSnapshot.topologyRevision},{...opts,operationId:'typed-move-without-grant'})],
 ])await assert.rejects(submit(),e=>{assert.ok(e instanceof NodeSdkError);assert.equal(e.certainty,'refused');assert.equal(e.problem?.code,403);assert.equal(e.operation.command,command);assert.equal(e.operation.operationId,operationId);assert.equal(e.operation.scope.connectionId,native.id);return true;});
 progress('native-end');
 const nativeEnd=await native.end({reasonCode:1000,reason:'control complete',expectedStreamRevision:streamRevision},{...opts,operationId:'typed-native-end'}),nativeEndSaved=nativeEnd.referenceJson();const nativeEndCompleted=await nativeEnd.wait(opts);assert.equal(nativeEndCompleted.value.id,native.id);const nativeEndRecord=nativeEndCompleted.snapshot.recordId;assert.equal(typeof nativeEndRecord,'string');
 await (await remote.end({reasonCode:1000,reason:'peer complete'},{...opts,operationId:'typed-peer-end'})).wait(opts);
 emit({phase:'native-complete',native_controls_completed:true});
 await resume('finish');
 progress('session-active');
 await activate(solo,peerSolo);
 progress('session-finish');
 current=await solo.refresh(opts);
 await (await solo.update({action:'participant-leave',participantId:peer.id},current.topologyRevision,{...opts,operationId:'typed-session-peer-leave'})).wait(opts);
 current=await solo.refresh(opts);
 const ending=await solo.end({reasonCode:1000,reason:'complete',expectedTopologyRevision:current.topologyRevision},{...opts,operationId:'typed-session-end'}),endedSaved=ending.referenceJson();
 const ended=(await ending.wait(opts)).value;assert.equal((await ended.refresh(opts)).state,'ended');
 const inviteSession=async(id,opid)=>(await (await room.sessions.invite({sessionId:id,to:[peer.id],medium:'voice',intent:id,capabilities},{...opts,operationId:opid})).wait(opts)).value;
 const rejected=await inviteSession('typed-session-reject','typed-reject-invite'),peerRejected=peerRoom.sessions.byId(rejected.id);current=await peerRejected.refresh(opts);
 const rejection=(await (await peerRejected.reject({reasonCode:486,reason:'unavailable',expectedTopologyRevision:current.topologyRevision},{...opts,operationId:'typed-reject'})).wait(opts)).value;assert.equal(rejection.state,'rejected');assert.equal(rejection.session.id,rejected.id);
 const cancelled=await inviteSession('typed-session-cancel','typed-cancel-invite');current=await cancelled.refresh(opts);
 const cancellation=(await (await cancelled.cancelInvitation({reasonCode:487,reason:'cancelled',expectedTopologyRevision:current.topologyRevision},{...opts,operationId:'typed-cancel'})).wait(opts)).value;assert.equal(cancellation.state,'cancelled');assert.equal(cancellation.session.id,cancelled.id);
 await peerClient.close(opts);
 const intent={messageId:'typed-node-original-message',to:{first:peer.id,rest:[]},text:'synthetic typed Node journey'};
 progress('events-bootstrap');
 const journal=room.events({},opts);await journal.ready();
 const messageFact=async(stream,operationId,messageId)=>{
  const until=performance.now()+opts.timeoutMs;
  for(let count=0;count<256&&performance.now()<until;count++){
   const next=await stream.next();assert.equal(next.done,false);const fact=next.value;assert.equal(fact.conversationId,room.id);
   if(fact.operationId===operationId&&fact.data?.kind==='message'&&fact.data.data.id===messageId){assert.equal(fact.data.data.conversation_id,room.id);return fact;}
  }
  assert.fail('original message journal fact missing');
 };
 const sent=await room.send(intent,mutation),saved=sent.referenceJson();
 assert.throws(()=>sent.reference.scope.conversationId='foreign');assert.throws(()=>client.operations.restore(saved,client.operationKinds.conversation_create));
 const ready=await sent.waitUntilReady(opts),completion=await sent.wait(opts);
 assert.equal(ready.state,'completed');assert.equal(completion.value.messageId,intent.messageId);assert.equal(completion.value.boundary,'local-mutation');
 const original=completion.snapshot,viaHttp=record(await http.request('operation.get',{operation_id:mutation.operationId},{cid:room.id},opts));
 assert.equal(original.recordId,viaHttp.record_id);assert.equal(viaHttp.state,'completed');
 progress('events-original');
 const originalFact=await messageFact(journal,mutation.operationId,intent.messageId);
 // Canonical operation.updated is the supported compact public projection.
 // The independent host verifies the full Store causal link and exact SQL row.
 assert.equal(viaHttp.operation_id,mutation.operationId);assert.equal(viaHttp.command_type,'send');
 assert.equal(originalFact.sessionId,undefined);assert.equal(originalFact.connectionId,undefined);assert.ok(originalFact.audience.some(v=>v.participantId===own.id&&v.membershipEpoch>0));
 await writeFile(spec.pid_file+'.event-cursor',originalFact.cursor,{mode:0o600});await journal.close();
 const originalFactDigest=createHash('sha256').update(originalFact.eventId).digest('hex');

 await room.send(intent,mutation);
 const history=await http.request('message.history',{limit:100},{cid:room.id},opts);
 assert.equal(history.filter(f=>f.type==='message.send'&&f.payload.msg_id===intent.messageId).length,1);
 const cancel=await sent.cancel({...opts,operationId:'typed-node-cancel'}),cancelSaved=cancel.referenceJson();
 const decision=await cancel.wait(opts);assert.equal(decision.value.target,mutation.operationId);assert.equal(decision.value.decision.operationId,'typed-node-cancel');
 await assert.rejects(sent.reconcile({outcome:'completed',evidenceId:'typed-node-invented-evidence'},{...opts,operationId:'typed-node-unattributed-reconcile'}),e=>{
  assert.ok(e instanceof NodeSdkError);assert.equal(e.certainty,'refused');assert.equal(e.problem.code,403);
  assert.equal(e.operation.operationId,'typed-node-unattributed-reconcile');assert.equal(e.operation.command,'operation.reconcile');return true;
 });
 assert.equal((await sent.status(opts)).state,'completed');
 assert.equal((await sent.status(opts)).recordId,original.recordId);
 await writeFile(spec.config,'invalid TOML after fixed SDK helper loaded\n',{mode:0o600});
 assert.equal((await sent.status(opts)).recordId,original.recordId);
 await client.close(opts);assert.equal(await stopped(),3);
 emit({phase:'initial',record_id:original.recordId,state:original.state,cid:room.id,message_id:intent.messageId,typed_result:true,node_capability_support_only:true,movement_current_authority_refused:true,native_connection_controls:true,native_selection:true,native_http_record:true,observation_only_stream:true,native_end_journaled:true,same_id_one_message:true,native_http_same_record:true,reconciliation_evidence_refused:true,decision_target:decision.value.target,decision_id:decision.value.decision.operationId,participant_stable_id:true,membership_epoch_advanced:true,removed_receipt_unavailable:true,old_membership_operation_refused:true,stale_revision_refused:true,session_control_journey:true,session_topology_revision_refused:true,session_end_journaled:true,session_reject_cancel:true,first_helper_joined:true,events_original_record:true,events_cursor_persisted:true,event_id_sha256:originalFactDigest});
 await resume('restart');
 client=new NodeClient({config:spec.config,executable:spec.executable});
 const recovered=client.operations.restore(saved,client.operationKinds.message_send),status=await recovered.status(opts);
 assert.equal(status.recordId,original.recordId);assert.equal((await recovered.wait(opts)).value.messageId,intent.messageId);
 assert.equal((await client.operations.recover(recovered.reference).status(opts)).recordId,original.recordId);
 const restoredDecision=await client.operations.restore(cancelSaved,client.operationKinds.operation_cancel).wait(opts);assert.equal(restoredDecision.value.target,mutation.operationId);
 progress('native-end-http-recovery');
 const recoveredNativeHttp=record(await http.request('operation.get',{operation_id:'typed-native-end'},{cid:room.id,sid:solo.id,connid:native.id},opts));assert.equal(recoveredNativeHttp.state,'completed');assert.equal(recoveredNativeHttp.record_id,nativeEndRecord);
 progress('native-end-status');
 const restoredNativeOperation=client.operations.restore(nativeEndSaved,client.operationKinds.connection_end),restoredNativeStatus=await restoredNativeOperation.status(opts);assert.equal(restoredNativeStatus.state,'completed');assert.equal(restoredNativeStatus.recordId,nativeEndRecord);
 progress('native-end-wait');
 const restoredNativeEnd=(await restoredNativeOperation.wait(opts)).value;assert.equal(restoredNativeEnd.id,native.id);
 progress('session-end-wait');
 const restoredEnd=(await client.operations.restore(endedSaved,client.operationKinds.session_end).wait(opts)).value;
 progress('session-end-refresh');
 assert.equal((await restoredEnd.refresh(opts)).state,'ended');
 progress('events-resume');
 const resumed=client.conversations.byId(room.id).events({after:sdkCursor(await readFile(spec.pid_file+'.event-cursor','utf8'))},opts);await resumed.ready();
 const resumeMutation={...opts,operationId:'typed-node-events-resume-send'},resumeIntent={...intent,messageId:'typed-node-events-resume-message',text:'synthetic event resume'};
 const resumedSend=await client.conversations.byId(room.id).send(resumeIntent,resumeMutation),resumedCompletion=await resumedSend.wait(opts),resumedFact=await messageFact(resumed,resumeMutation.operationId,resumeIntent.messageId);
 assert.equal(resumedFact.data.data.id,resumeIntent.messageId);assert.notEqual(resumedFact.eventId,originalFact.eventId);assert.notEqual(resumedFact.cursor,originalFact.cursor);
 const resumedHttp=record(await http.request('operation.get',{operation_id:resumeMutation.operationId},{cid:room.id},opts));assert.equal(resumedHttp.record_id,resumedCompletion.snapshot.recordId);assert.equal(resumedHttp.operation_id,resumeMutation.operationId);assert.equal(resumedHttp.command_type,'send');assert.equal(resumedHttp.state,'completed');
 await resumed.close();authorityEvents=client.conversations.byId(room.id).events({after:resumedFact.cursor},opts);await authorityEvents.ready();
 const after=await http.request('message.history',{limit:100},{cid:room.id},opts);assert.equal(after.filter(f=>f.type==='message.send'&&f.payload.msg_id===intent.messageId).length,1);
 emit({phase:'recovered',record_id:status.recordId,state:status.state,resubmitted:false,typed_wait:true,typed_decision_recovered:true,typed_session_end_recovered:true,typed_connection_end_recovered:true,events_resume_original_record:true,events_resume_http_record:true,events_resume_new_fact:true,events_resume_record_id:resumedCompletion.snapshot.recordId,events_resume_event_id_sha256:createHash('sha256').update(resumedFact.eventId).digest('hex')});
 await resume('receipts');
 progress('message-receipts');
 const facts=await client.conversations.byId(room.id).receipts(intent.messageId,opts);
 assert.equal(facts.length,1);assert.equal(facts[0].participantId,peer.id);assert.equal(facts[0].membershipEpoch,currentMemberEpoch);
 assert.equal(facts[0].state,'delivered');assert.equal(facts[0].channel,'native');assert.equal(facts[0].provenance,'client_reported');
 assert.throws(()=>facts.push({}));assert.throws(()=>facts[0].state='read');
 progress('raw-envelope');
 const rawValue={v:2,id:'saved-raw-attempt',ts:'2026-01-01T00:00:00Z',type:'operation.get',cid:room.id,payload:{operation_id:mutation.operationId,vendor:{original:'preserved'}}};
 // The local parser must not reload the owner's configuration or credentials.
 const fixedConfig=await readFile(spec.config,'utf8');await writeFile(spec.config,'invalid during local validation\n',{mode:0o600});
 let checked;
 try {checked=client.raw.validate(rawValue);assert.throws(()=>client.raw.validate({...rawValue,payload:{operation_id:7}}),e=>e instanceof NodeSdkError&&e.kind==='validation');}
 finally {await writeFile(spec.config,fixedConfig,{mode:0o600});}
 rawValue.payload.vendor.original='changed';assert.equal(checked.value.payload.vendor.original,'preserved');
 const rawReplies=await client.raw.request(checked,opts), rawRecord=record(rawReplies.map(v=>v.value));assert.equal(rawRecord.record_id,original.recordId);
 assert.ok(rawReplies.every(v=>v.value.signature&&v.value.in_reply_to!==checked.value.id));assert.throws(()=>rawReplies.push(checked));
 assert.throws(()=>client.raw.request(rawReplies.at(-1),opts),e=>e instanceof NodeSdkError&&e.kind==='unsupported');
 const rawSend=client.raw.validate({v:2,id:'saved-send-attempt',ts:'2026-01-01T00:00:00Z',type:'message.send',cid:room.id,operation_id:mutation.operationId,
  payload:{msg_id:intent.messageId,to:[peer.id],content_type:'text/plain',body:intent.text,body_encoding:'utf8',label:'connect-messages',attachments:[],in_reply_to_msg:null}});
 const replay=await client.raw.request(rawSend,opts);assert.equal(replay.at(-1).value.type,'ack');
 const afterRaw=await http.request('message.history',{limit:100},{cid:room.id},opts);assert.equal(afterRaw.filter(f=>f.type==='message.send'&&f.payload.msg_id===intent.messageId).length,1);
 const rawAgain=await client.raw.request(checked,opts);assert.notEqual(rawAgain.at(-1).value.in_reply_to,rawReplies.at(-1).value.in_reply_to);
 rawRevokedClient=new NodeClient({config:spec.config,executable:spec.executable});
 assert.equal(record((await rawRevokedClient.raw.request(checked,opts)).map(v=>v.value)).record_id,original.recordId);
 const directFacts=await application.messageReceipts(room.id,intent.messageId);
 assert.ok(directFacts.receipts.some(f=>f.participant_id===peer.id&&f.membership_epoch===currentMemberEpoch&&f.channel==='native'&&f.state==='delivered'&&f.provenance==='client_reported'));
 emit({phase:'receipts-observed',current_delivery_fact:true,http_same_delivery_fact:true,raw_signed_original_record:true,raw_same_id_one_message:true,raw_local_configuration_independent:true});
 await resume('read-receipt');
 progress('receipt-read');
 const readFacts=await client.conversations.byId(room.id).receipts(intent.messageId,opts);
 const readHttp=await application.messageReceipts(room.id,intent.messageId);
 assert.ok(readFacts.some(f=>f.participantId===peer.id&&f.membershipEpoch===currentMemberEpoch&&f.channel==='native'&&f.state==='read'&&f.provenance==='client_reported'));
 assert.ok(readHttp.receipts.some(f=>f.participant_id===peer.id&&f.membership_epoch===currentMemberEpoch&&f.channel==='native'&&f.state==='read'&&f.provenance==='client_reported'));
 emit({phase:'read-observed',current_read_fact:true,http_same_read_fact:true});
 await resume('revoked');
 progress('current-revocation');
 await assert.rejects(rawRevokedClient.raw.request(checked,opts),e=>{captureFailure(e);assert.ok(e instanceof NodeSdkError);assert.ok(['read-only','refused'].includes(e.certainty));assert.ok(['authentication','cancelled','transport-uncertain'].includes(e.kind)||e.kind==='application'&&e.certainty==='refused');return true;});
 await rawRevokedClient.close(opts);
 let receiptHttpStatus,receiptFailure;
 await assert.rejects(application.messageReceipts(room.id,intent.messageId),e=>{
  captureFailure(e);assert.ok(e instanceof ConnectError);assert.ok(['unauthorized','forbidden'].includes(e.code));assert.ok([401,403].includes(e.httpStatus));receiptHttpStatus=e.httpStatus;return true;
 });
 progress('events-current-authority');
 let eventsAuthorityOutcome;
 try{const next=await authorityEvents.next();assert.deepEqual(next,{done:true,value:undefined});eventsAuthorityOutcome='original-source-ended';}
 catch(e){captureFailure(e);assert.ok(e instanceof NodeSdkError);assert.ok(['authentication','cancelled','transport-uncertain'].includes(e.kind));assert.ok(['read-only','refused'].includes(e.certainty));eventsAuthorityOutcome='request-failed';}
 await authorityEvents.close();
 await assert.rejects(client.conversations.byId(room.id).receipts(intent.messageId,opts),e=>{
  captureFailure(e);assert.ok(e instanceof NodeSdkError);assert.ok(['authentication','cancelled','transport-uncertain'].includes(e.kind));assert.ok(['read-only','refused'].includes(e.certainty));receiptFailure={kind:e.kind,certainty:e.certainty};return true;
 });
 let nativeFailure,httpFailure;
 await assert.rejects(client.conversations.byId(room.id).send(intent,mutation),e=>{
  captureFailure(e);assert.ok(e instanceof NodeSdkError);
  assert.ok(e.kind==='authentication'&&e.certainty==='refused'||e.kind==='transport-uncertain'&&e.certainty==='uncertain'||e.kind==='cancelled'&&['not-submitted','uncertain'].includes(e.certainty)||e.kind==='configuration'&&e.certainty==='not-submitted'&&receiptFailure.kind==='transport-uncertain');
  assert.equal(e.operation.operationId,mutation.operationId);nativeFailure={kind:e.kind,certainty:e.certainty};return true;
 });
 await assert.rejects(http.request('operation.get',{operation_id:mutation.operationId},{cid:room.id},opts),e=>{captureFailure(e);assert.equal(e.kind,'authentication');assert.ok([401,403].includes(e.problem?.code));httpFailure={kind:e.kind,certainty:e.certainty};return true;});
 await client.close(opts);await http.close(opts);assert.equal(await stopped(),5);
 const validators=(await readFile(spec.pid_file+'.validators','utf8')).trim().split('\n').filter(Boolean).map(Number);assert.equal(validators.length,3);assert.equal(new Set(validators).size,3);
 for(const pid of validators)assert.throws(()=>process.kill(pid,0),e=>e.code==='ESRCH');
 emit({phase:'completed',algorithm:spec.algorithm,native_failure:nativeFailure,http_failure:httpFailure,helpers_joined:5,local_validators_joined:3,query_recovery_without_replay:true,typed_receipts_current_authority:true,http_receipts_current_authority:true,http_receipts_status:receiptHttpStatus,receipt_failure:receiptFailure,raw_current_authority:true,events_current_authority_no_data:true,events_authority_outcome:eventsAuthorityOutcome,events_close_control_live:true});
} catch(error) {
 // Only fixed labels/enums and source coordinates enter CI evidence. Raw
 // diagnostics remain on the private stderr owned by the Rust harness.
 const at=/server-consume\.mjs:(\d+):(\d+)/.exec(String(error?.stack));
 const knownStates=new Set(['accepted','preparing','ready','committing','completed','cancelled','failed','interrupted','unknown']);
 emit({phase:'failed',checkpoint,kind:error instanceof CanonicalError?error.kind:error?.code==='ERR_ASSERTION'?'assertion':'unexpected',observedKind,observedCertainty,observedHttpStatus,certainty:error instanceof CanonicalError?error.certainty:null,command:error instanceof CanonicalError?error.operation?.command??null:null,observedState:knownStates.has(error?.actual)?error.actual:null,line:at?Number(at[1]):null,column:at?Number(at[2]):null});
 throw error;
} finally {await authorityEvents?.close();await rawRevokedClient?.close(opts);await peerClient?.close(opts);await client.close(opts);await http.close(opts);process.stdin.destroy();}
