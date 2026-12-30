import test from 'node:test';
import assert from 'node:assert/strict';
import {mkdir,mkdtemp,readFile,writeFile,rm} from 'node:fs/promises';
import {join} from 'node:path';
import {fileURLToPath} from 'node:url';
import {inspect} from 'node:util';
import {NodeClient,NodeSdkError,SdkRtpPacket,SdkTextData,SdkJsonData,SdkBinaryData} from '../typescript/dist/index.js';
import {MediaFrameReader,encodeFrame} from '../typescript/dist/node_media_channel.js';
const helper=fileURLToPath(new URL('./fixtures/sdk_media_helper.py',import.meta.url));
const privateBase=fileURLToPath(new URL('../../.local/gate-6/node-media-unit/',import.meta.url));
const options={timeoutMs:1000};
const scope={conversationId:'room',sessionId:'session',connectionId:'connection'};
const error=(kind,certainty,id)=>e=>{assert(e instanceof NodeSdkError);assert.equal(e.kind,kind);assert.equal(e.certainty,certainty);if(id)assert.equal(e.operation.operationId,id);return true;};
const sleep=ms=>new Promise(r=>setTimeout(r,ms));
async function fixture(mode,body,closeError){
 await mkdir(privateBase,{recursive:true,mode:0o700});
 const dir=await mkdtemp(join(privateBase,'unit-')),path=join(dir,'config.json'),release=join(dir,'release');
 await writeFile(path,JSON.stringify({mode,pids:join(dir,'pids'),capture:join(dir,'capture'),release}));
 const client=new NodeClient({config:path,executable:helper});
 const calls=async()=>{try{return (await readFile(join(dir,'capture'),'utf8')).trim().split('\n').filter(Boolean).map(JSON.parse);}catch{return [];}};
 const seen=async(action,count=1)=>{const expires=performance.now()+1000;while((await calls()).filter(r=>r.channel==='media' && r.request.command.action===action).length<count){assert(performance.now()<expires,'original request not observed');await sleep(5);}};
 const seenControl=async action=>{const expires=performance.now()+1000;while(!(await calls()).some(r=>r.channel==='control'&&r.action.type===action)){assert(performance.now()<expires,'original control request not observed');await sleep(5);}};
 const completed=async action=>{const expires=performance.now()+1000;while(!(await calls()).some(r=>r.channel==='media-completion' && r.action===action)){assert(performance.now()<expires,'original response not written');await sleep(5);}};
 try{
  // Framing/deadline cases use a ready synthetic Python process. Its cold
  // interpreter/import time is not a production native-runtime measurement.
  assert.equal((await client.capabilities.refresh({timeoutMs:5000})).selectedTransport,'quic');
  await body(client,{dir,calls,seen,seenControl,completed,release:()=>writeFile(release,'ready')});
 }
 finally{
  await writeFile(release,'ready');
  const closing=client.close({timeoutMs:2000});
  if(closeError)await assert.rejects(closing,closeError);else await closing;
  const pids=(await readFile(join(dir,'pids'),'utf8')).trim().split('\n');
  for(const pid of pids)assert.throws(()=>process.kill(Number(pid),0),{code:'ESRCH'});
  await rm(dir,{recursive:true,force:true});
 }
}
const stream=client=>client.media.connection(scope).streamById('audio');
function rtp(){const h=Buffer.alloc(12);h[0]=0x80;h[1]=0x80;h.writeUInt16BE(65535,2);h.writeUInt32BE(0xffffffff,4);h.writeUInt32BE(9,8);return Buffer.concat([h,Buffer.from('original-packet')]);}
const send=(client,payload=new SdkBinaryData(Buffer.from('original')),id='original',opts=options)=>client.media.connection(scope).streamById('application').sendData({messageId:'message',to:{first:'recipient',rest:[]},payload},{...opts,operationId:id});

test('C6M2 fragmented original boundaries and exact high-bit magic refusal before body allocation',()=>{
 const expected=encodeFrame(0x82,2,{type:'synthetic'},Buffer.alloc(65536,0xa5)),frames=[],failures=[];
 const reader=new MediaFrameReader(f=>frames.push(f),k=>failures.push(k));
 for(let i=0;i<expected.length;i+=7)reader.push(expected.subarray(i,i+7));
 assert.equal(frames.length,1);assert.equal(frames[0].payload.length,65536);assert.equal(frames[0].payload[65535],0xa5);assert.equal(failures.length,0);
 for(const field of [0,4,5,9,13]){
  const header=Buffer.from(expected.subarray(0,17));if(field===0)header[0]|=0x80;else if(field===4)header[4]=0x7f;else header.fill(field===5?0:255,field,field+4);
  let failed;const bad=new MediaFrameReader(()=>assert.fail('Invalid header accepted'),k=>failed=k);bad.push(header);assert.equal(failed,'protocol');
 }
 let failure;const truncated=new MediaFrameReader(()=>assert.fail(),k=>failure=k);truncated.push(expected.subarray(0,20));truncated.end();assert.equal(failure,'protocol');
});
test('captured RTP and typed data are immutable copies with bounded safe inspection',()=>{
 const bytes=rtp(),packet=new SdkRtpPacket(0xffffffff,bytes);bytes.fill(0);const exported=packet.bytes;exported.fill(1);
 assert.equal(packet.header.sequenceNumber,65535);assert.equal(packet.header.timestamp,0xffffffff);assert.equal(Buffer.from(packet.payload).toString(),'original-packet');
 const binary=new SdkBinaryData(Buffer.from('private'));binary.value.fill(0);assert.equal(Buffer.from(binary.value).toString(),'private');assert(!inspect(binary).includes('private'));
 const value={nested:{value:'private'}},json=new SdkJsonData(value);value.nested.value='changed';assert.equal(json.value.nested.value,'private');assert.throws(()=>json.value.nested.value='changed');assert(!inspect(json).includes('private'));
 for(const make of [()=>new SdkTextData('x'.repeat(65537)),()=>new SdkTextData('\ud800'),()=>new SdkBinaryData(Buffer.alloc(65537)),()=>new SdkJsonData({big:'x'.repeat(65536)}),()=>new SdkJsonData(Infinity),()=>new SdkRtpPacket(1,Buffer.alloc(12))])assert.throws(make,error('validation','not-submitted'));
});
test('Node packet negotiation exact binary RTP clock and full u64 stats keep control separate',async()=>{
 await fixture('normal',async(client,{calls})=>{
  const c=client.conversations.byId('room').sessions.byId('session').connections.byId('connection');
  const selected=await c.media.refresh(options);assert.equal(selected.streams[0].streamLocalId,7);assert.throws(()=>selected.streams[0].codec.params.sample_rate=16000);
  const packet=new SdkRtpPacket(7,rtp()),s=c.streams.byId('audio').media;
  assert.equal((await s.sendRtp(packet,options)).boundary,'local-media-queue');assert.deepEqual((await s.receivePacket(options)).bytes,packet.bytes);
  await s.sendClock(8,{ssrc:9,ntp:2n**64n-1n,rtp:2,packets:3,octets:4,cname:'synthetic'},options);
  assert.equal((await client.media.stats(options)).receivedDatagrams,2n**64n-1n);
  assert((await client.capabilities.refresh(options)).features.has('native-programmatic-media'));
  assert((await calls()).filter(r=>r.channel==='control').every(r=>!Object.hasOwn(r.action,'payload')));
 });
});
test('Node full64KiB text JSON binary and empty typed values preserve original data recovery',async()=>{
 await fixture('normal',async(client,{calls})=>{
  const data=client.media.connection(scope).streamById('application');
  for(const payload of [new SdkTextData('🦀'+'x'.repeat(65532)),new SdkJsonData({data:'x'.repeat(65525)}),new SdkBinaryData(Buffer.alloc(65536,0xa5)),new SdkTextData(''),new SdkBinaryData(Buffer.alloc(0)),new SdkJsonData(null)]){
   const operation=await send(client,payload),saved=operation.referenceJson();
   assert.throws(()=>client.operations.restore(saved,client.operationKinds.message_send),error('validation','not-submitted'));
   const restored=client.operations.restore(saved,client.operationKinds.data_send),done=await restored.wait(options);
   assert.equal(done.value.boundary,'core-queue-admission');assert.equal(done.value.messageId,'message');assert.equal(done.snapshot.recordId,'original-record');
   const received=await data.receiveData(options);assert.equal(received.messageId,'message');assert.equal(received.operationId,'original');assert.equal(received.fromParticipant,'sender');assert.equal(received.payload.kind,payload.kind);
   if(payload.kind==='binary')assert.deepEqual(received.payload.value,payload.value);else assert.deepEqual(received.payload.value,payload.value);
  }
  const captures=(await calls()).filter(r=>r.channel==='media' && r.request.command.action==='send_data');assert.deepEqual(captures.slice(0,3).map(r=>Buffer.from(r.payload,'base64').length),[65536,65536,65536]);
  assert.equal((await client.media.dataStats(options)).acceptedMessages,2n**64n-1n);
 });
});
test('Node cancelled data send preserves uncertain original key without mutation replay or helper restart',async()=>{
 await fixture('data-send-held',async(client,{seen,release,calls,dir})=>{
  const abort=new AbortController(),pending=send(client,undefined,'original',{...options,signal:abort.signal});await seen('send_data');abort.abort();
  await assert.rejects(pending,error('cancelled','uncertain','original'));await client.capabilities.refresh(options);await release();await sleep(20);
  assert.equal((await calls()).filter(r=>r.channel==='media' && r.request.command.action==='send_data').length,1);
  assert.equal((await readFile(join(dir,'pids'),'utf8')).trim().split('\n').length,1);
 });
});
test('Node cancelled data receive retains one original result across cloned handles and control stays live',async()=>{
 await fixture('data-receive-held',async(client,{seen,completed,release,calls})=>{
  const a=new AbortController(),s=client.media.connection(scope).streamById('application'),pending=s.receiveData({...options,signal:a.signal});await seen('receive_data');
  await assert.rejects(client.media.connection(scope).streamById('application').receiveData(options),error('conflict','read-only'));
  a.abort();await assert.rejects(pending,error('cancelled','read-only'));await client.capabilities.refresh(options);await release();
  await completed('receive_data');await client.media.stats(options);await sleep(250);
  assert.equal((await s.receiveData(options)).messageId,'original-message');assert.equal((await calls()).filter(r=>r.channel==='media' && r.request.command.action==='receive_data').length,1);
 });
});
test('Node cancelled live RTP and clock results expire before another handle resumes the original reader',async()=>{
 for(const mode of ['receive-held','clock-held'])await fixture(mode,async(client,{seen,completed,release,calls,dir})=>{
  const abort=new AbortController(),original=stream(client).receivePacket({...options,signal:abort.signal});await seen('receive');abort.abort();
  await assert.rejects(original,error('cancelled','read-only'));await release();await completed('receive');
  // This later response on the same socket proves the original packet was
  // parsed before the controlled pause; no timing guess about helper startup.
  await client.media.stats(options);await sleep(250);
  const result=await stream(client).receivePacket(options);
  assert.equal(result.kind,'gap');assert.equal(result.droppedPackets,1n);
  assert.equal((await calls()).filter(r=>r.channel==='media' && r.request.command.action==='receive').length,1);
  assert.equal((await stream(client).receivePacket(options)).kind,mode==='clock-held'?'clock':'rtp');
  await client.capabilities.refresh(options);
  assert.equal((await readFile(join(dir,'pids'),'utf8')).trim().split('\n').length,1);
 });
});
test('Node retained exact loss observation survives the live packet age ceiling',async()=>{
 await fixture('gap-held',async(client,{seen,completed,release,calls})=>{
  const abort=new AbortController(),original=stream(client).receivePacket({...options,signal:abort.signal});await seen('receive');abort.abort();
  await assert.rejects(original,error('cancelled','read-only'));await release();await completed('receive');
  await client.media.stats(options);await sleep(250);
  const result=await stream(client).receivePacket(options);assert.equal(result.kind,'gap');assert.equal(result.droppedPackets,2n**64n-1n);
  assert.equal((await calls()).filter(r=>r.channel==='media' && r.request.command.action==='receive').length,1);
 });
});
test('Node media version refusal and pre-cancel retain original intent before attachment',async()=>{
 await fixture('old-helper',async(client,{calls})=>{
  const abort=AbortSignal.abort();await assert.rejects(send(client,undefined,'never',{...options,signal:abort}),error('cancelled','not-submitted','never'));
  await assert.rejects(send(client),error('unsupported','not-submitted','original'));
  assert(!(await client.capabilities.refresh(options)).features.has('native-programmatic-media'));assert(!(await calls()).some(r=>r.channel==='control' && r.action.type==='media_attach'));
 });
});
test('Node recorded errors retain original snapshot while foreign references errors and observations fence media only',async()=>{
 for(const mode of ['data-refused','data-recorded','data-foreign-reference','data-foreign-error','data-foreign-observation'])await fixture(mode,async(client)=>{
  await assert.rejects(send(client),e=>{
   if(mode==='data-refused')error('authentication','refused','original')(e);else if(mode==='data-recorded'){error('application','recorded','original')(e);assert.equal(e.observation.recordId,'original-record');assert.throws(()=>e.observation.state='completed');}
   else error('protocol','uncertain','original')(e);return true;
  });await client.capabilities.refresh(options);
 });
});
test('Node invalid received bytes and foreign bindings fence reads without consuming control',async()=>{
 for(const mode of ['data-bad-utf8','data-bad-json','data-foreign-binding'])await fixture(mode,async(client)=>{
  await assert.rejects(client.media.connection(scope).streamById('application').receiveData(options),error('protocol','read-only'));await client.capabilities.refresh(options);
 });
});
test('Node channel window refuses seventeenth mutation and close settles original uncertain keys',async()=>{
 await fixture('data-send-held',async(client,{seen})=>{
  await client.media.dataStats(options);const pending=Array.from({length:16},(_,i)=>send(client,undefined,'op-'+i));for(const p of pending)void p.catch(()=>{});
  await seen('send_data',16);await assert.rejects(send(client,undefined,'excess'),error('application','not-submitted','excess'));
  await client.capabilities.refresh(options);await client.close({timeoutMs:2000});
  const results=await Promise.allSettled(pending);results.forEach((r,i)=>{assert.equal(r.status,'rejected');error('cancelled','uncertain','op-'+i)(r.reason);});
 });
});
test('Node helper death wakes a sent original data mutation and owned close joins its process',async()=>{
 await fixture('die-media',async client=>{await assert.rejects(send(client),error('transport-uncertain','uncertain','original'));});
});
for(const mode of ['exit-on-detach','refuse-detach'])test(`Node media EOF before control preserves original intent and distinguishes detach loss from refusal: ${mode}`,async()=>{
 const refusal=mode==='refuse-detach'?error('transport-uncertain','read-only'):undefined;
 await fixture(mode,async(client,{calls,dir})=>{
  await assert.rejects(send(client),error('transport-uncertain','uncertain','original'));
  const closing=client.close({timeoutMs:2000});
  if(refusal)await assert.rejects(closing,refusal);else await closing;
  const captured=await calls();
  const sends=captured.filter(r=>r.channel==='media'&&r.request.command.action==='send_data');
  assert.deepEqual(sends.map(r=>r.request.command.mutation.operation_id),['original']);
  assert.equal(captured.filter(r=>r.channel==='control'&&r.action.type==='media_detach').length,1);
  assert.equal((await readFile(join(dir,'pids'),'utf8')).trim().split('\n').length,1);
 },refusal);
});
test('Node never treats a queued media detach as a lost reply',async()=>{
 const refused=error('transport-uncertain','read-only');
 await fixture('exit-before-detach',async(client,{calls})=>{
  await assert.rejects(send(client),error('transport-uncertain','uncertain','original'));
  // Both calls enter the same FIFO before the control EOF can be delivered.
  const control=assert.rejects(client.capabilities.refresh(options),refused);
  const closing=assert.rejects(client.close({timeoutMs:2000}),refused);
  await Promise.all([control,closing]);
  const captured=await calls();
  assert.equal(captured.filter(r=>r.channel==='control'&&r.action.type==='media_detach').length,0);
  assert.equal(captured.filter(r=>r.channel==='media'&&r.request.command.action==='send_data').length,1);
 },refused);
});
test('Node joined detach loss cannot override the deadline or abort of a close waiter',async()=>{
 await fixture('exit-on-detach',async(client,{calls})=>{
  await assert.rejects(send(client),error('transport-uncertain','uncertain','original'));
  await client.close({timeoutMs:2000});
  // Rejoin the original completion. Advance only the caller's clock before
  // timer delivery, with no process scheduling or real timeout dependency.
  const previous=Object.getOwnPropertyDescriptor(globalThis,'performance');
  let now=0;
  Object.defineProperty(globalThis,'performance',{configurable:true,value:{now:()=>now}});
  try{
   const closing=client.close({timeoutMs:100});
   now=100;
   await assert.rejects(closing,error('cleanup-incomplete','read-only'));
  }finally{Object.defineProperty(globalThis,'performance',previous);}
  const abort=new AbortController();
  const closing=client.close({timeoutMs:2000,signal:abort.signal});
  // The media wait already settled, but this close has not yet completed.
  queueMicrotask(()=>abort.abort());
  await assert.rejects(closing,error('cleanup-incomplete','read-only'));
  assert.equal((await calls()).filter(r=>r.channel==='control'&&r.action.type==='media_detach').length,1);
 });
});
test('Node fragmented packet response preserves original bytes and closes its listener with the socket owner',async()=>{
 await fixture('fragmented',async client=>{const packet=await stream(client).receivePacket(options);assert.equal(Buffer.from(packet.payload).toString(),'synthetic-packet');});
});

test('Node sent data deadline keeps the captured deadline and no original replay',async()=>{
 await fixture('data-send-deadline',async(client,{release,calls})=>{
  await client.media.dataStats(options);const changing={timeoutMs:40};const pending=send(client,undefined,'deadline',changing);changing.timeoutMs=60000;
  await assert.rejects(pending,error('deadline','uncertain','deadline'));await client.capabilities.refresh(options);await release();await sleep(20);
  assert.equal((await calls()).filter(r=>r.channel==='media' && r.request.command.action==='send_data').length,1);
 });
});
test('Node cancelled data receive slots bound original retained payloads independently of the request window',async()=>{
 await fixture('data-receive-held',async(client,{seen,release,calls})=>{
  await send(client,new SdkBinaryData(Buffer.alloc(65536,0xa5)));
  const streams=Array.from({length:17},(_,i)=>client.media.connection(scope).streamById('data-'+i)),abort=new AbortController();
  const waiting=streams.slice(0,16).map(s=>s.receiveData({...options,signal:abort.signal}));for(const p of waiting)void p.catch(()=>{});
  await seen('receive_data',16);abort.abort();for(const result of await Promise.allSettled(waiting)){assert.equal(result.status,'rejected');error('cancelled','read-only')(result.reason);}
  await release();const expires=performance.now()+1000;
  for(;;){try{await client.media.stats(options);break;}catch(e){error('application','read-only')(e);assert(performance.now()<expires);await sleep(5);}}
  await assert.rejects(streams[16].receiveData(options),error('application','read-only'));
  const values=await Promise.all(streams.slice(0,16).map(s=>s.receiveData(options)));assert(values.every(v=>v.payload.value.length===65536));
  assert.equal((await calls()).filter(r=>r.channel==='media' && r.request.command.action==='receive_data').length,16);
  assert.equal((await streams[16].receiveData(options)).payload.value.length,65536);
 });
});
test('Node malformed RTP header and foreign submitted binding fence media with correct uncertainty',async()=>{
 await fixture('bad-header',async client=>{await assert.rejects(stream(client).receivePacket(options),error('protocol','read-only'));await client.capabilities.refresh(options);});
 await fixture('foreign-reply',async client=>{await assert.rejects(stream(client).sendRtp(new SdkRtpPacket(1,rtp()),options),error('protocol','uncertain'));await client.capabilities.refresh(options);});
});
test('Node close owns an attachment still opening after the caller deadline',async()=>{
 await fixture('attach-held',async(client,{seenControl,release,calls})=>{
  const refused=assert.rejects(send(client,undefined,'opening',{timeoutMs:1}),e=>{assert(e instanceof NodeSdkError);assert.equal(e.kind,'deadline');assert.equal(e.operation.operationId,'opening');assert.equal(e.certainty,'not-submitted');return true;});
  await seenControl('media_attach');await refused;
  let joined=false;const closing=client.close({timeoutMs:2000}).then(()=>{joined=true;});
  await sleep(10);assert.equal(joined,false,'close must join the original held attachment');
  await release();await closing;
  assert.equal((await calls()).filter(r=>r.channel==='media'&&r.request.command.action==='send_data').length,0);
  assert.equal((await calls()).filter(r=>r.channel==='control'&&r.action.type==='media_attach').length,1);
 });
});

// Negative regression: a packet captured before the caller deadline replies later.
test('Node original receive deadline retains the already captured original reply',async()=>{
 await fixture('receive-reply-held',async(client,{seen,completed,release,calls})=>{
  await client.media.stats(options);
  const waiting=stream(client).receivePacket({timeoutMs:40});
  const rejected=assert.rejects(waiting,error('deadline','read-only'));
  await seen('receive');await rejected;await release();await completed('receive');
  await client.media.stats(options);
  const packet=await stream(client).receivePacket(options);assert.equal(packet.kind,'rtp');
  const inputs=(await calls()).filter(r=>r.channel==='media'&&r.request.command.action==='receive');
  assert.equal(inputs.length,1,'late original packet was discarded and a second receive submitted');
 });
});

test('Node original deadline keeps received clocks and preserves exact helper read budget',async()=>{
 await fixture('clock-reply-held',async(client,{seen,completed,release,calls})=>{
  await client.media.stats(options);
  const waiting=stream(client).receivePacket({timeoutMs:40}),refused=assert.rejects(waiting,error('deadline','read-only'));
  await seen('receive');await refused;await release();await completed('receive');await client.media.stats(options);
  const result=await stream(client).receivePacket(options);assert.equal(result.kind,'clock');assert.equal(result.report.ntp,2n**64n-1n);
  const inputs=(await calls()).filter(r=>r.channel==='media'&&r.request.command.action==='receive');
  assert.equal(inputs.length,1);assert(inputs[0].request.timeout_ms>0&&inputs[0].request.timeout_ms<=40);
 });
});
test('Node original receive deadline retains reliable data beyond live packet expiry',async()=>{
 await fixture('data-receive-held',async(client,{seen,completed,release,calls})=>{
  await client.media.stats(options);const data=client.media.connection(scope).streamById('application');
  const waiting=data.receiveData({timeoutMs:40}),refused=assert.rejects(waiting,error('deadline','read-only'));
  await seen('receive_data');await refused;await release();await completed('receive_data');await client.media.stats(options);await sleep(250);
  assert.equal((await data.receiveData(options)).messageId,'original-message');
  const inputs=(await calls()).filter(r=>r.channel==='media'&&r.request.command.action==='receive_data');
  assert.equal(inputs.length,1);assert(inputs[0].request.timeout_ms>0&&inputs[0].request.timeout_ms<=40);
 });
});
