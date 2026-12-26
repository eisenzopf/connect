// Invite, be answered, prepare audio through the public Node SDK against the
// real canonical server. Credentials stay in the helper configs named by the
// spec file; this script never reads or prints them.
import {readFile} from 'node:fs/promises';
import {pathToFileURL} from 'node:url';
const {NodeClient}=await import(process.env.CONNECT_TYPESCRIPT_SDK?pathToFileURL(process.env.CONNECT_TYPESCRIPT_SDK).href:'../typescript/dist/index.js');
const spec=JSON.parse(await readFile(process.argv[2],'utf8'));
const opts={timeoutMs:20000},mutation=id=>({...opts,operationId:'node-'+id}),capabilities={audio:['g.711-mu']};
const owner=new NodeClient({config:spec.owner_config,executable:spec.executable});
const peer=new NodeClient({config:spec.peer_config,executable:spec.executable});
const session=(client,index)=>client.conversations.byId(spec.cid).sessions.byId('node-session-'+index);
let answered=0;
async function round(index){
 const input={sessionId:'node-session-'+index,to:[spec.peer_participant],medium:'voice',intent:'conference',capabilities};
 await (await owner.conversations.byId(spec.cid).sessions.invite(input,mutation('invite-'+index))).wait(opts);
 const invited=session(peer,index),current=await invited.refresh(opts);
 await (await invited.accept({capabilities,expectedTopologyRevision:current.topologyRevision},mutation('accept-'+index))).wait(opts);
 answered++;
 if(index===0)return;
 // One person may have 32 open Sessions. The first one stays.
 const ending=session(owner,index),open=await ending.refresh(opts);
 await (await ending.end({reasonCode:200,reason:'complete',expectedTopologyRevision:open.topologyRevision},mutation('end-'+index))).wait(opts);
}
try{
 for(let index=0;index<spec.invitations;index++)await round(index);
 const streams={first:{id:'node-audio',kind:'audio',direction:'sendrecv',codecs:{first:'g.711-mu',rest:[]}},rest:[]};
 const offer=await session(owner,0).connections.offer({connectionId:'node-connection',streams},mutation('audio'));
 const connection=(await offer.wait(opts)).value;
 console.log(JSON.stringify({answered,connection:connection.id,stream_revision:Number(connection.receiptStreamRevision),state:(await session(owner,0).refresh(opts)).state}));
}catch(error){
 console.log(JSON.stringify({answered,failed:String(error?.message??error),kind:error?.kind,certainty:error?.certainty}));process.exitCode=1;
}finally{for(const client of [peer,owner]){try{await client.close(opts);}catch{}}}
