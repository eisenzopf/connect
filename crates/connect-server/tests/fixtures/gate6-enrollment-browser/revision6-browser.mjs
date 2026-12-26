// Revision 6 shared methods (conversation.close, message.history,
// message.read) and solo admission through the production browser SDK on
// real WebTransport, with allowed and then revoked enrollments.
import {BrowserClient,BrowserEnrollmentKey,BrowserEnrollmentStore,BrowserSdkClient,browserOperationKinds,sdkId} from '/sdk/browser.js';
const trace=[],begin=BrowserClient.prototype.begin;
BrowserClient.prototype.begin=function(...args){trace.push({request:args[0],operation:args[2]?.operation_id});return begin.apply(this,args);};
const assert=(value,label)=>{if(!value)throw Error(label);};
const decode=s=>Uint8Array.from(atob(s.replaceAll('-','+').replaceAll('_','/')),v=>v.charCodeAt(0));
async function post(path,value){const response=await fetch(path,{method:'POST',headers:{'Content-Type':'application/json'},credentials:'omit',body:JSON.stringify(value)});assert(response.ok,'owned fixture backend '+path);return response.json();}
const failure=error=>typeof error?.kind==='string'&&typeof error?.certainty==='string'?{kind:error.kind,certainty:error.certainty,observation:error.observation!==undefined&&error.observation!==null,answered:error.problem!==undefined&&error.problem!==null}:{error:String(error?.message??error)};
// The solo Session has no invitees. This idle inbox wakes on the signed
// end of local authority or its deadline, without sending another request.
function watchEnd(client,options){
 const inbox=client.incomingInvitations(options);
 let settled=false;
 const event=inbox.next().then(()=>({accepted:true}),failure).then(value=>{settled=true;return value;});
 return {
  pending(){if(settled)throw Error('inbox ended before revocation');},
  async wait(){
   try{
    const value=await event;
    if(value.kind!=='authentication'||value.certainty!=='refused'||value.answered!==false||value.observation!==false)
     throw Error('expected a local authority retirement, got '+JSON.stringify(value));
   }finally{await inbox.close();}
  },
 };
}
const OPERATIONS=['close','conversation.get','create','history','message_receipt','operation.get','send','session.invite','session_get'];
globalThis.runBrowserFixture=async cfg=>{try{
 const key=await crypto.subtle.importKey('raw',decode(cfg.server_public_raw),{name:'Ed25519'},true,['verify']),server={key,keyId:cfg.server_keyid,algorithm:'EdDSA',notBefore:cfg.server_not_before,expiresAt:cfg.server_expires_at},pins=[{algorithm:'sha-256',value:decode(cfg.certificate_sha256)}],identities=[cfg.identity_id,cfg.recipient_id],vault=new BrowserEnrollmentStore('connect-revision6-browser'),now=Math.floor(Date.now()/1000),options={timeoutMs:5000},mutation=id=>({...options,operationId:sdkId(id)});
 const actors=[];
 for(let actor=0;actor<2;actor++){
  const device='revision6-device-'+cfg.suffix+'-'+actor,name=cfg.suffix+'-'+actor+'-webtransport',enrollmentKey=await BrowserEnrollmentKey.generate('EdDSA');
  await vault.prepare(name,cfg.api_origin,{operation_id:'approve-'+name,completion_operation_id:'claim-'+name,identity_id:identities[actor],device:{id:device,kind:'browser',platform:'owned-Chrome'},key_id:'key-'+name,algorithm:enrollmentKey.algorithm,public_key:enrollmentKey.publicKey,transport:'webtransport',endpoint_address:location.origin+'/device/'+name,capabilities:['control','data'],browser_origin:location.origin,operations:OPERATIONS,recipients:identities,credential_expires_at:now+300,challenge_expires_at:now+120},enrollmentKey);
  const offer=(await post('/revision6-approve',await vault.request(name))).result.Ok;await (await vault.acceptOffer(name,offer)).claim();
  actors.push({device,enrollment:offer.enrollment_id,byPath:{webtransport:{name,contact:{url:cfg.wt_url,server,serverCertificateHashes:pins}}}});
 }
 const clients=[];
 for(let actor=0;actor<2;actor++)clients.push(await BrowserSdkClient.connect({tenantId:'tnt_default',identityId:identities[actor],deviceId:actors[actor].device,endpoints:{webtransport:cfg.wt_url},preferredTransport:'webtransport',timeoutMs:5000,resolveEnrollment:vault.resolveProfiles(actors[actor].byPath)}));
 const [owner,peer]=clients,tag='browser',result={};
 try{
  assert(clients.every(c=>c.transport.selectedTransport==='webtransport'),'WebTransport selected');
  const room=(await (await owner.conversations.create({policy:'persistent',participants:[sdkId(identities[1])]},mutation(tag+'-room'))).wait(options)).value;
  const target=await room.participants.byIdentity(sdkId(identities[1]),options),messageId=sdkId(tag+'-message');
  await (await room.send({messageId,to:{first:target.id,rest:[]},text:'revision 6 browser'},mutation(tag+'-send'))).wait(options);
  // Solo admission: one present issuer, the same record on replay, no reopen.
  const soloInput={sessionId:sdkId(tag+'-solo'),to:[],medium:'voice',intent:'conference',capabilities:{audio:['g.711-mu']}};
  const first=await (await room.sessions.invite(soloInput,mutation(tag+'-solo'))).wait(options);
  const session=await first.value.refresh(options),conversation=await room.refresh(options);
  const issuer=conversation.participants.find(p=>p.identityId===identities[0]&&p.active);
  const replay=await (await room.sessions.invite(soloInput,mutation(tag+'-solo'))).wait(options);
  let reopen;try{await (await room.sessions.invite(soloInput,mutation(tag+'-solo-again'))).wait(options);reopen={accepted:true};}catch(error){reopen=failure(error);}
  result.solo={record_id:first.snapshot.recordId,state:session.state,topology_revision:Number(session.topologyRevision),session_revision:Number(session.revision),issuer_participant:issuer?.id,issuer_epoch:issuer?.membershipEpoch,replay_record_id:replay.snapshot.recordId,reopen,cid:room.id,target:target.id};
  // Allowed scope.
  const view=peer.conversations.byId(room.id),readAt=new Date().toISOString();
  const page=await view.history({limit:1},options);
  const read=await view.reportRead(messageId,readAt,mutation(tag+'-read')),readReference=read.referenceJson(),readDone=await read.wait(options);
  const watches=clients.map(client=>watchEnd(client,options));
  const close=await room.close({reason:'revocation',reasonCode:200},mutation(tag+'-close')),closeReference=close.referenceJson(),closeDone=await close.wait(options);
  result.allowed={history:page.messages.map(m=>m.messageId),read_record:readDone.snapshot.recordId,read_message:readDone.value.messageId,read_participant:readDone.value.participantId,read_epoch:readDone.value.membershipEpoch,read_revision:Number(readDone.snapshot.revision),close_revision:Number(closeDone.snapshot.revision),close_record:closeDone.snapshot.recordId,closed_id:closeDone.value.id};
  result.conversation_revision=Number((await room.refresh(options)).revision);
  // Revoke both enrollments, then replay every original.
  for(const watch of watches)watch.pending();
  for(const actor of actors)await post('/revoke',{enrollment_id:actor.enrollment,operation_id:'revoke-'+actor.device});
  const outcome=async work=>{try{const value=await work();if(value&&typeof value.wait==='function')await value.wait(options);return {accepted:true};}catch(error){return failure(error);}};
  await Promise.all(watches.map(watch=>watch.wait()));
  [result.peer_end,result.owner_end]=await Promise.all([view,room].map(async conversation=>[await outcome(()=>conversation.history({limit:1},options))]));
  result.revoked={
   history:result.peer_end[0],
   read_replay:await outcome(()=>view.reportRead(messageId,readAt,mutation(tag+'-read'))),
   close_replay:await outcome(()=>room.close({reason:'revocation',reasonCode:200},mutation(tag+'-close'))),
   read_restore:await outcome(()=>peer.operations.restore(readReference,browserOperationKinds.message_read).status(options)),
   close_restore:await outcome(()=>owner.operations.restore(closeReference,browserOperationKinds.conversation_close).status(options)),
  };
  // A replay normally arrives on a new connection.
  result.fresh={};
  for(let actor=0;actor<2;actor++){
   try{const again=await BrowserSdkClient.connect({tenantId:'tnt_default',identityId:identities[actor],deviceId:actors[actor].device,endpoints:{webtransport:cfg.wt_url},preferredTransport:'webtransport',timeoutMs:5000,resolveEnrollment:vault.resolveProfiles(actors[actor].byPath)});
    try{const conversation=again.conversations.byId(room.id);
     result.fresh[actor?'history':'close_replay']=await outcome(()=>actor?conversation.history({limit:1},options):conversation.close({reason:'revocation',reasonCode:200},mutation(tag+'-close')));
     if(actor)result.fresh.read_replay=await outcome(()=>conversation.reportRead(messageId,readAt,mutation(tag+'-read')));
    }finally{try{await again.close({timeoutMs:5000});}catch{}}
   }catch(error){result.fresh['connect_'+(actor?'peer':'owner')]=failure(error);}
  }
 }finally{for(const client of clients){try{await client.close({timeoutMs:5000});}catch{}}}
 const mutations=trace.filter(v=>['conversation.close','message.read'].includes(v.request));
 return {passed:true,...result,submitted:mutations.map(v=>v.request+':'+v.operation)};
}catch(error){throw Error(String(error.stack??error)+'\n'+JSON.stringify(trace));}};
