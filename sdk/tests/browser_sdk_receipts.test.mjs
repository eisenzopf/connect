import assert from 'node:assert/strict';
import {test} from 'node:test';
import {BrowserSdkClient,sdkId} from '../typescript/dist/browser.js';
import {fixture} from './fixtures/browser_control_peer.mjs';
const opts={timeoutMs:300},ui='https://app.fixture.invalid',id=sdkId;
const row=(n=1,extra={})=>({conversation_id:'room',message_id:'message',participant_id:'recipient-'+n,membership_epoch:1,channel:'native',delivery_id:'delivery-'+n,state:'delivered',provenance:'client_reported',observed_at:100,...extra});
const page=(receipts=[],next=null,status=200)=>new Response(JSON.stringify({profile:'connect-control/1',result:{Ok:{kind:'message_receipts',data:{receipts,next}}}}),{status});
const refusal=status=>new Response(JSON.stringify({profile:'connect-control/1',result:{Err:{code:'unauthorized',message:'private-canary'}}}),{status});
async function scenario(run,{path='wss-webrtc',algorithm='EdDSA',unsupported=false}={}){
 const saved=new Map(['fetch','location'].map(k=>[k,Object.getOwnPropertyDescriptor(globalThis,k)]));let http=async()=>page(),resolveGate,profileOverride;const calls=[],resolutions=[];
 Object.defineProperty(globalThis,'location',{configurable:true,value:{origin:ui}});
 globalThis.fetch=async(url,init)=>{calls.push({url,init,body:JSON.parse(init.body)});return http(url,init);};
 try{return await fixture(async f=>{
  const profile={url:'https://service.fixture.invalid',transport:'http-json',identityId:f.options.identityId,deviceId:f.options.device.id,browserOrigin:ui,credential:'ab'.repeat(32),expiresAt:Math.floor(Date.now()/1000)+300};
  const client=await BrowserSdkClient.connect({tenantId:'tnt_default',identityId:f.options.identityId,deviceId:f.options.device.id,endpoints:{webtransport:'https://fixture.invalid/connect','wss-webrtc':'wss://fixture.invalid/connect'},preferredTransport:path,resolveEnrollment:async()=>f.options,...(unsupported?{}:{resolveApplicationRead:async context=>{resolutions.push(context);if(resolveGate)await resolveGate();return profileOverride??profile;}}),timeoutMs:500});const room=client.conversations.byId(id('room'));
  try{return await run({client,room,f,calls,resolutions,profile,setHttp:v=>http=v,setResolverGate:v=>resolveGate=v,setProfile:v=>profileOverride=v});}finally{await client.close({timeoutMs:500});}
 },{algorithm,wtMode:path==='webtransport'?'ok':undefined,handler:async({peer,frame})=>{
  if(frame.type!=='conversation.get')return false;await peer.emit('conversation.snapshot',{revision:0,cursor:'cursor',items:[{kind:'conversation',data:{conversation_id:'room',revision:0,closed:false,policy:'persistent'}}],has_more:false},frame.id,frame);await peer.emit('ack',{},frame.id,frame);return true;
 }});}finally{for(const[k,d]of saved)d?Object.defineProperty(globalThis,k,d):delete globalThis[k];}
}
for(const path of ['webtransport','wss-webrtc'])for(const algorithm of ['EdDSA','ES256'])test(`browser receipt service ${path}/${algorithm} stays explicitly enrolled and preserves paged evidence`,()=>scenario(async({client,room,calls,resolutions,setHttp,profile})=>{
 setHttp((_url,init)=>{const after=JSON.parse(init.body).after;return after===null?page([row(1)],'cursor-1'):after==='cursor-1'?page([row(2,{channel:'provider',state:'unknown',provenance:'provider_observation'})],'cursor-2'):page();});
 const facts=await room.receipts(id('message'),opts);assert.equal(facts.length,2);assert.deepEqual(facts[0],{participantId:'recipient-1',membershipEpoch:1,channel:'native',deliveryId:'delivery-1',state:'delivered',provenance:'client_reported',observedAt:100});assert.equal(facts[1].provenance,'provider_observation');assert(Object.isFrozen(facts)&&Object.isFrozen(facts[0]));assert.equal(resolutions.length,1);assert.equal(resolutions[0].deviceId,profile.deviceId);assert(resolutions[0].timeoutMs<=opts.timeoutMs&&resolutions[0].signal.aborted);
 assert.deepEqual(calls.map(v=>v.body.after),[null,'cursor-1','cursor-2']);for(const {url,init,body}of calls){assert.equal(url,profile.url+'/v1/operations');assert.deepEqual(body,{op:'message_receipts',conversation_id:'room',message_id:'message',after:body.after,limit:100});assert.equal(init.headers.Authorization,'Bearer '+profile.credential);assert.equal(init.credentials,'omit');assert.equal(init.redirect,'error');assert.equal(init.cache,'no-store');assert.equal(init.referrerPolicy,'no-referrer');}
 assert.equal(client.transport.state,'connected');setHttp(()=>page());assert.deepEqual(await room.receipts(id('message'),opts),[]);assert.equal(resolutions.length,2);
},{path,algorithm}));
test('browser receipt keeps the state that a provider answered',()=>scenario(async({room,setHttp})=>{
 setHttp(()=>page([row(1,{channel:'provider',state:'accepted',provenance:'provider_state'})]));assert.equal((await room.receipts(id('message'),opts))[0].provenance,'provider_state');
}));
for(const [name,change]of [['conversation',v=>v.conversation_id='foreign'],['message',v=>v.message_id='foreign'],['epoch',v=>v.membership_epoch=0],['channel',v=>v.channel='a b'],['delivery',v=>v.delivery_id=''],['state',v=>v.state='human-read'],['provenance',v=>v.provenance='human'],['time',v=>v.observed_at=Number.MAX_SAFE_INTEGER+1],['extra',v=>v.authority='fake']])test('receipt fact refuses '+name+' and never releases a partial result',()=>scenario(async({room,setHttp,calls})=>{
 setHttp((_url,init)=>{if(JSON.parse(init.body).after===null)return page([row(1)],'cursor-1');const value=row(2);change(value);return page([value]);});await assert.rejects(()=>room.receipts(id('message'),opts),{kind:'protocol',certainty:'read-only'});assert.equal(calls.length,2);
}));
for(const status of [200,500,401,403])test('receipt HTTP status '+status+' remains independent of an unauthorized response body',()=>scenario(async({room,setHttp,client})=>{
 setHttp(()=>refusal(status));await assert.rejects(()=>room.receipts(id('message'),opts),error=>error.kind===(status===401||status===403?'authentication':'protocol')&&!JSON.stringify(error).includes('private-canary'));assert.equal(client.transport.state,'connected');
}));
for(const mode of ['duplicate','cycle','header','stream','wrong-kind','wrong-profile','duplicate-json'])test('receipt pagination refuses '+mode+' within its owned bounds',()=>scenario(async({room,setHttp,calls})=>{
 setHttp((_url,init)=>{const after=JSON.parse(init.body).after;if(mode==='header')return new Response('x',{headers:{'Content-Length':'2097153'}});if(mode==='stream')return new Response('x'.repeat(2097153));if(mode==='wrong-kind')return new Response('{"profile":"connect-control/1","result":{"Ok":{"kind":"accepted","data":{}}}}');if(mode==='wrong-profile')return new Response('{"profile":"other","result":{"Ok":{"kind":"message_receipts","data":{"receipts":[],"next":null}}}}');if(mode==='duplicate-json')return new Response('{"profile":"connect-control/1","profile":"connect-control/1","result":{}}');if(mode==='duplicate')return after===null?page([row(1)],'cursor-1'):page([row(1)]);return page([],'cursor-1');});await assert.rejects(()=>room.receipts(id('message'),opts),{kind:'protocol'});assert(calls.length<=2);
}));
for(const mode of ['transport','body','resolver'])for(const cancel of [false,true])test(`receipt ${mode} ${cancel?'abort':'deadline'} disposes only its HTTP read`,()=>scenario(async({room,client,setHttp,setResolverGate,calls})=>{
 let release,seen,bodyCancelled=false;const started=new Promise(r=>seen=r),held=new Promise(r=>release=r);if(mode==='resolver')setResolverGate(()=>{seen();return held;});else setHttp(()=>{seen();return mode==='transport'?held.then(()=>page([row(1)],'late-cursor')):new Response(new ReadableStream({start(c){c.enqueue(new TextEncoder().encode('{'));},cancel(){bodyCancelled=true;}}));});const epoch=client.transport.physicalEpoch,stop=new AbortController(),pending=room.receipts(id('message'),{timeoutMs:cancel?300:25,signal:stop.signal});await started;if(cancel)stop.abort();await assert.rejects(()=>pending,{kind:cancel?'cancelled':'deadline'});if(mode==='body'){await Promise.resolve();assert(bodyCancelled,'abandonment actively cancels the owned body reader');}assert.equal(client.transport.state,'connected');assert.equal(client.transport.physicalEpoch,epoch);for(const call of calls)assert(call.init.signal.aborted);setResolverGate(undefined);setHttp(()=>page());release();assert.deepEqual(await room.receipts(id('message'),opts),[]);await room.refresh(opts);assert(calls.length<=2,'late abandoned work never requests another page');
}));
for(const replacement of ['close','reconnect'])test('receipt read cannot cross physical '+replacement,()=>scenario(async({room,client,setHttp})=>{
 let seen,release;const started=new Promise(r=>seen=r),held=new Promise(r=>release=r);setHttp(()=>{seen();return held.then(()=>page([row(1)]));});const pending=room.receipts(id('message'),opts);void pending.catch(()=>{});await started;let closing,joined=false;if(replacement==='close')closing=client.close({timeoutMs:500}).then(()=>joined=true);else await client.reconnect({preferredTransport:'wss-webrtc',timeoutMs:500});await assert.rejects(()=>pending,{kind:'cancelled'});if(closing){await new Promise(setImmediate);assert.equal(joined,false,'close joins the owned fetch after cancelling its caller');}release();await closing;
}));
test('receipt read owner bounds concurrent resolvers and cancellation frees its slots',()=>scenario(async({room,setResolverGate,setHttp})=>{
 let release;const held=new Promise(r=>release=r);setResolverGate(()=>held);const stop=new AbortController(),pending=Array.from({length:8},()=>room.receipts(id('message'),{timeoutMs:300,signal:stop.signal}));await assert.rejects(()=>room.receipts(id('message'),opts),{kind:'conflict'});stop.abort();assert((await Promise.allSettled(pending)).every(v=>v.status==='rejected'&&v.reason.kind==='cancelled'));setResolverGate(undefined);setHttp(()=>page());release();assert.deepEqual(await room.receipts(id('message'),opts),[]);
}));
for(const [name,change]of [['transport',v=>v.transport='webtransport'],['identity',v=>v.identityId='other'],['Device',v=>v.deviceId='other'],['Origin',v=>v.browserOrigin='https://other.fixture.invalid'],['url',v=>v.url='https://user:secret@service.fixture.invalid'],['expiry',v=>v.expiresAt=1]])test('receipt profile refuses '+name+' before HTTP IO',()=>scenario(async({room,profile,setProfile,calls})=>{
 const value={...profile};change(value);setProfile(value);await assert.rejects(()=>room.receipts(id('message'),opts),{kind:name==='expiry'?'authentication':'validation'});assert.equal(calls.length,0);
}));
test('missing application read configuration is unsupported with no inferred endpoint',()=>scenario(async({room,calls})=>{
 await assert.rejects(()=>room.receipts(id('message'),opts),{kind:'unsupported'});assert.equal(calls.length,0);
},{unsupported:true}));

for(const deadline of [false,true])test(`client close joins owned HTTP body cancellation${deadline?' across an expired wait':''}`,()=>scenario(async({room,client,setHttp})=>{
 let started,release,body;const reading=new Promise(r=>started=r),held=new Promise(r=>release=r);
 setHttp(()=>{body=new ReadableStream({pull(){started();},cancel(){return held;}});return new Response(body);});
 const pending=room.receipts(id('message'),opts);void pending.catch(()=>{});await reading;
 let joined=false;const closing=client.close({timeoutMs:deadline?20:500}).then(()=>joined=true);void closing.catch(()=>{});
 await assert.rejects(pending,{kind:'cancelled'});await new Promise(setImmediate);assert.equal(joined,false);
 if(deadline)await assert.rejects(closing,{kind:'deadline'});
 release();if(!deadline)await closing;await client.close({timeoutMs:500});assert.equal(body.locked,false);
}));
