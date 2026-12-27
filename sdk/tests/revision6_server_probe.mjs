// Revision 6 shared methods and solo admission through the public Node SDK
// against the real canonical server. Credentials stay in the helper configs
// named by the spec file; this script never reads or prints them.
import {readFile} from 'node:fs/promises';
import {createInterface} from 'node:readline';
import {pathToFileURL} from 'node:url';
const {NodeClient,CanonicalError}=await import(process.env.CONNECT_TYPESCRIPT_SDK?pathToFileURL(process.env.CONNECT_TYPESCRIPT_SDK).href:'../typescript/dist/index.js');
const spec=JSON.parse(await readFile(process.argv[2],'utf8'));
const opts={timeoutMs:5000},mutation=id=>({...opts,operationId:id}),tag=spec.tag;
const lines=createInterface({input:process.stdin})[Symbol.asyncIterator]();
const emit=v=>process.stdout.write(JSON.stringify(v)+'\n');
async function phase(expected){const next=await lines.next();if(next.value!==expected)throw Error('expected phase '+expected);}
function failure(error){
 if(error instanceof CanonicalError)return {kind:error.kind,certainty:error.certainty,observation:error.observation!==undefined&&error.observation!==null,answered:error.problem!==undefined&&error.problem!==null};
 return {error:String(error?.message??error)};
}
async function outcome(work){
 try{const value=await work();if(value&&typeof value.wait==='function')await value.wait(opts);return {accepted:true};}
 catch(error){return failure(error);}
}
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
const caps={audio:['g.711-mu']};
const owner=new NodeClient({config:spec.owner_config,executable:spec.executable});
const peer=new NodeClient({config:spec.peer_config,executable:spec.executable});
try{
 await phase('solo');
 {
  const room=owner.conversations.byId(spec.cid);
  const input={sessionId:spec.solo_session,to:[],medium:'voice',intent:'conference',capabilities:caps};
  const first=await (await room.sessions.invite(input,mutation(tag+'-solo'))).wait(opts);
  const session=await first.value.refresh(opts);
  const conversation=await room.refresh(opts);
  const issuer=conversation.participants.find(p=>p.identityId===spec.owner_identity&&p.active);
  const replay=await (await room.sessions.invite(input,mutation(tag+'-solo'))).wait(opts);
  const reopen=await outcome(()=>room.sessions.invite(input,mutation(tag+'-solo-again')));
  emit({phase:'solo',record_id:first.snapshot.recordId,state:session.state,topology_revision:Number(session.topologyRevision),session_revision:Number(session.revision),issuer_participant:issuer?.id,issuer_epoch:issuer?.membershipEpoch,replay_record_id:replay.snapshot.recordId,reopen});
 }
 await phase('allowed');
 const view=peer.conversations.byId(spec.cid),closing=owner.conversations.byId(spec.cid);
 const page=await view.history({limit:1},opts);
 const read=await view.reportRead(spec.message_id,spec.read_at,mutation(tag+'-read'));
 const readReference=read.referenceJson(),readDone=await read.wait(opts);
 const watches=[peer,owner].map(client=>watchEnd(client,opts));
 const close=await closing.close({reason:'revocation',reasonCode:200},mutation(tag+'-close'));
 const closeReference=close.referenceJson(),closeDone=await close.wait(opts);
 for(const watch of watches)watch.pending();
 emit({phase:'allowed',history:page.messages.map(m=>m.messageId),read_record:readDone.snapshot.recordId,read_message:readDone.value.messageId,read_participant:readDone.value.participantId,read_epoch:readDone.value.membershipEpoch,close_record:closeDone.snapshot.recordId,closed_id:closeDone.value.id});
 await phase('revoked');
 await Promise.all(watches.map(watch=>watch.wait()));
 const [peer_end,owner_end]=await Promise.all([view,closing].map(async room=>[await outcome(()=>room.history({limit:1},opts))]));
 const refusals={
  history:peer_end[0],
  read_replay:await outcome(()=>view.reportRead(spec.message_id,spec.read_at,mutation(tag+'-read'))),
  close_replay:await outcome(()=>closing.close({reason:'revocation',reasonCode:200},mutation(tag+'-close'))),
  read_restore:await outcome(()=>peer.operations.restore(readReference,peer.operationKinds.message_read).status(opts)),
  close_restore:await outcome(()=>owner.operations.restore(closeReference,owner.operationKinds.conversation_close).status(opts)),
 };
 // A replay normally arrives on a new connection: open fresh clients with the
 // revoked credentials and replay every original there too.
 const fresh={},owner2=new NodeClient({config:spec.owner_config,executable:spec.executable}),peer2=new NodeClient({config:spec.peer_config,executable:spec.executable});
 try{
  const view2=peer2.conversations.byId(spec.cid),closing2=owner2.conversations.byId(spec.cid);
  fresh.history=await outcome(()=>view2.history({limit:1},opts));
  fresh.read_replay=await outcome(()=>view2.reportRead(spec.message_id,spec.read_at,mutation(tag+'-read')));
  fresh.close_replay=await outcome(()=>closing2.close({reason:'revocation',reasonCode:200},mutation(tag+'-close')));
  fresh.read_restore=await outcome(()=>peer2.operations.restore(readReference,peer2.operationKinds.message_read).status(opts));
  fresh.close_restore=await outcome(()=>owner2.operations.restore(closeReference,owner2.operationKinds.conversation_close).status(opts));
 }finally{for(const client of [peer2,owner2]){try{await client.close(opts);}catch{}}}
 emit({phase:'revoked',peer_end,owner_end,refusals,fresh});
}catch(error){emit({phase:'failed',error:String(error?.stack??error),detail:failure(error)});process.exitCode=1;}
finally{
 for(const client of [peer,owner]){try{await client.close(opts);}catch{}}
 process.stdin.destroy();
}
