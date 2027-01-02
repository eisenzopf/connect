/** Owned mixed Native→RTC target. Native source SDK owns the original Root. */
import assert from 'node:assert/strict';
import fs from 'node:fs/promises';
import http from 'node:http';
import path from 'node:path';
import {tmpdir} from 'node:os';
import {webcrypto} from 'node:crypto';
import {pathToFileURL} from 'node:url';
import {closeOwnedBrowser} from '../lib/browser_owned_chromium.mjs';
import {connectFirefoxBidi} from './browser_bidi_adapter.mjs';
import {openLoopbackStun} from './loopback_stun.mjs';
let text='';for await(const part of process.stdin){text+=part;assert.ok(text.length<65536);}
const spec=JSON.parse(text);assert.equal(spec.format,'connect/native-rtc-public-b-target/1');
const root=await fs.realpath(spec.root),directory=await fs.realpath(spec.directory),sdk=await fs.realpath(path.join(root,'sdk/typescript/dist'));
const fixtureTemp=await fs.realpath(tmpdir());
assert.ok(directory.startsWith(root+path.sep)||directory.startsWith(fixtureTemp+path.sep)||directory.startsWith('/private/')||directory.startsWith('/tmp/'));
const actor=spec.actor;assert.equal(new URL(actor.url).protocol,'wss:');
const algorithm=actor.server.algorithm==='EdDSA'?{name:'Ed25519'}:{name:'ECDSA',namedCurve:'P-256'};
actor.server.jwk=await webcrypto.subtle.exportKey('jwk',await webcrypto.subtle.importKey('raw',Buffer.from(actor.server.publicRaw,'base64url'),algorithm,true,['verify']));delete actor.server.publicRaw;
const emit=async(name,value)=>{const file=path.join(directory,name+'.pending');await fs.writeFile(file,JSON.stringify(value),{flag:'wx',mode:0o600});await fs.rename(file,path.join(directory,name+'.json'));process.stdout.write("!");};
const read=async(name,until)=>{
 // Arm the directory watch before checking for an atomic rename. Every
 // checkpoint keeps the caller's original deadline, even on unrelated events.
 const stop=new AbortController();
 const deadline=setTimeout(()=>stop.abort(),Math.max(0,until-performance.now()));
 const events=fs.watch(directory,{signal:stop.signal});
 try {
  for(;;) {
   const changed=events.next();
   void changed.catch(()=>{});
   try {return JSON.parse(await fs.readFile(path.join(directory,name+'.json'),'utf8'));}
   catch(error){if(error.code!=='ENOENT')throw error;}
   assert.ok(!(await changed).done,'original owned IPC closed');
  }
 } finally {clearTimeout(deadline);stop.abort();await events.return();}
};
const assets=http.createServer(async(req,res)=>{try{assert.equal(req.method,'GET');const url=new URL(req.url,'http://127.0.0.1');let file;
 if(url.pathname==='/'){res.writeHead(200,{'Content-Type':'text/html'});res.end('<!doctype html><meta charset="utf-8"><title>Original mixed B target</title>');return;}
 if(url.pathname==='/observer.mjs')file=path.join(root,'scripts/lib/browser_matrix_rtc_observation.mjs');
 else if(url.pathname==='/browser_matrix_rtc_track_boundary.mjs')file=path.join(root,'scripts/lib/browser_matrix_rtc_track_boundary.mjs');
 else if(url.pathname==='/browser_matrix_rtc_audio_diagnostics.mjs')file=path.join(root,'scripts/lib/browser_matrix_rtc_audio_diagnostics.mjs');
 else if(url.pathname==='/receipt-loss.mjs')file=path.join(root,'scripts/lib/browser_handoff_receipt_loss.mjs');
 else if(url.pathname==='/decoder-track.mjs')file=path.join(root,'scripts/lib/browser_handoff_track_hold.mjs');
 else if(url.pathname==='/decoder-track-worker.mjs')file=path.join(root,'scripts/lib/browser_handoff_track_hold_worker.mjs');
 else if(url.pathname==='/pcm-identity.mjs')file=path.join(root,'scripts/lib/browser_matrix_pcm.mjs');
 else{assert.ok(url.pathname.startsWith('/sdk/'));file=await fs.realpath(path.resolve(sdk,'.'+url.pathname.slice(4)));assert.ok(file.startsWith(sdk+path.sep)&&file.endsWith('.js'));}
 res.writeHead(200,{'Content-Type':'text/javascript'});res.end(await fs.readFile(file));}catch{res.writeHead(404);res.end('unavailable');}});
await new Promise((resolve,reject)=>{assets.once('error',reject);assets.listen(spec.assetPort,'127.0.0.1',resolve);});
const engine=spec.browser??'chrome';
assert.ok(engine==='chrome'||engine==='firefox');
let browser,context,result,failed,stun;
try{
 if(engine==='firefox') {
  // Use the same owned discovery policy as the qualified clean Firefox fixture.
  // The response reflects this socket, and Firefox keeps normal mDNS privacy.
  stun=await openLoopbackStun();
  spec.rtcConfiguration={iceServers:[{urls:stun.url}]};
  browser=await connectFirefoxBidi(process.env.CONNECT_PUPPETEER_MODULE,spec.debugPort);
 } else {
  const {chromium}=await import(process.env.CONNECT_PLAYWRIGHT_MODULE?pathToFileURL(process.env.CONNECT_PLAYWRIGHT_MODULE).href:'playwright');
  browser=await chromium.connectOverCDP(`http://127.0.0.1:${spec.debugPort}`);
 }
 context=await browser.newContext();const page=await context.newPage();
 await page.exposeFunction('mixedReady',()=>emit('browser-ready',{operation_id:spec.operationId}));
 await page.exposeFunction('mixedFirstReleaseDropped',async value=>{
  assert.equal(spec.dropFirstRelease,true);
  assert.equal(value.operation_id,spec.operationId);
  await emit('first-release-dropped',value);
 });
 await page.exposeFunction('mixedReceiverAckDropped',async(value,remainingMs)=>{
  assert.equal(spec.dropReceiverAck,true);assert.equal(value.operation_id,spec.operationId);
  assert.ok(remainingMs>0&&remainingMs<=8000);
  await emit('first-receiver-ack-dropped',value);
  const observed=await read('first-receiver-ack-dropped.ack',performance.now()+remainingMs);
  assert.equal(observed.operation_id,spec.operationId);
 });
 await page.exposeFunction('mixedAckLossMedia',value=>{
  assert.equal(spec.dropReceiverAck,true);assert.equal(value.operation_id,spec.operationId);
  return emit('media-with-receiver-ack-lost',value);
 });
 await page.exposeFunction('mixedRevokedOutputQuiet',value=>{
  assert.equal(spec.revokePendingAck,true);assert.equal(value.operation_id,spec.operationId);
  return emit('revoked-output-quiet',value);
 });
 await page.exposeFunction('mixedWithheldReleases',async(value,remainingMs)=>{
  assert.equal(spec.withholdReleases,true);assert.equal(value.operation_id,spec.operationId);
  assert.ok(remainingMs>0&&remainingMs<=8000);
  await emit('withheld-releases',value);
  const released=await read('release-withholding-ended',performance.now()+remainingMs);
  assert.equal(released.operation_id,spec.operationId);
 });
 await page.exposeFunction('mixedWithholdingEnded',()=>emit('release-withholding-ended.ack',{operation_id:spec.operationId}));
 await page.exposeFunction('mixedAllocated',target=>emit('allocated',{target}));
 await page.exposeFunction('mixedRoot',async()=>{const value=await read('original-root',performance.now()+30000);assert.equal(value.operation_id,spec.operationId);const remainingMs=Math.floor(value.expires_at_ms-Date.now());assert.ok(remainingMs>0&&remainingMs<=8000);return {...value,remainingMs};});
 await page.exposeFunction('mixedCheckpoint',async(name,value,remainingMs)=>{
  const firstCompletion=['public-rendered-before-terminal','exact-revocation'];
  if(spec.failTerminalWrite)firstCompletion.push('terminal-write-media');
  assert.ok((spec.interruptOverlap&&name==='drain-held')||['before-public-ready','public-rendered','sdp-held','ready-reply-held'].includes(name)||(spec.holdFirstCompletion&&firstCompletion.includes(name))||(spec.holdDecoderTrack&&name==='private-decoder-held')||(spec.loseTargetAfterPublication&&name==='target-lost'));
  assert.equal(value.operation_id,spec.operationId);assert.ok(remainingMs>0&&remainingMs<=8000);
  await emit(name,value);const ack=await read(name+'.ack',performance.now()+remainingMs);assert.equal(ack.operation_id,spec.operationId);return ack;
 });
 await page.exposeFunction('mixedFirstCompletionHeld',async remainingMs=>{
  assert.equal(engine,'firefox');assert.equal(spec.holdFirstCompletion,true);assert.ok(remainingMs>0&&remainingMs<=8000);
  const status=await read('first-completion-held',performance.now()+remainingMs);assert.equal(status.operation_id,spec.operationId);return status;
 });
 await page.exposeFunction('mixedReturnCheckpoint',async(name,value,remainingMs)=>{
  assert.equal(engine,'firefox');assert.ok(spec.returnEndpoint);
  assert.ok(['return-started','return-overlap','return-finished'].includes(name));
  assert.equal(value.operation_id,spec.operationId+'-return');
  assert.ok(Number.isFinite(remainingMs)&&remainingMs>0&&remainingMs<=8000);
  await emit(name,value);
  const ack=await read(name+'.ack',performance.now()+remainingMs);
  assert.equal(ack.operation_id,value.operation_id);
 });
 await page.exposeFunction('retainPublicPcmDiagnostics',async(stage,value)=>{
  assert.ok(['failure','closed'].includes(stage));const text=JSON.stringify(value);assert.ok(text.length<=2*1024*1024,'bounded original public PCM diagnostics');
  await fs.writeFile(path.join(directory,'rtc-audio-'+stage+'.json'),text,{flag:'wx',mode:0o600});
 });
 await page.goto(`http://127.0.0.1:${spec.assetPort}/`);
 result=await page.evaluate(async spec=>{
  const {BrowserSdkClient}=await import('/sdk/browser_sdk.js');const {BrowserClient}=await import('/sdk/browser_client.js');
  const {BrowserRtcConnection}=await import('/sdk/browser_sdk_webrtc.js');const {browserMatrixRtcObservation}=await import('/observer.mjs');const {strictPcmIdentity:pcmIdentity,PcmSampleLedger}=await import('/pcm-identity.mjs');const pcmLedger=new PcmSampleLedger();
  globalThis.connectRtcAudioFacts=true;
  const pcmOrigins=new Map(),pcmFailures=[];
  const check=(v,m)=>{if(!v)throw Error(m);};const NativePeer=RTCPeerConnection,nativeFrame=HTMLVideoElement.prototype.requestVideoFrameCallback,nativeDraw=CanvasRenderingContext2D.prototype.drawImage;
  const begin=BrowserRtcConnection.beginReplacement,continuation=BrowserClient.prototype.requestReplacementContinuation;
  let arming=null,peer,peerId,latest,warmed,publicCanvas,publicDraws=0,callbacks=0,client,capture,renderer,observer,audio,oscillator,timer,primary,measurement;
  let frozenPublicMarker,publicMarkerGate;
  const decoded=new Map(),failures=[];let active=false,audioSamples=0,videoFrames=0,lastVideo=0,lastAudio=0,changingVideo=0,previousTexture,minAudioExplainedEnergy=Infinity;
  let moveUntil=0,delayedReady=null;
  const isolation={}, negotiations=[];
  const audioPlayback={private_passthrough:0,public_held:0};
  let publicRelease,firstDisplayedRtp,lastDisplayedRtp,lastDestinationMeasurement,firstPublicVideoAt,firstAudibleAt;
  const nativeSocket=globalThis.WebSocket;
  let firstLostRelease,firstDeliveredRelease,lossRecorded,receiptLoss,queuedReceipts,earlyPublications=0;
  let observePresentation,overlapNotice,serverStopping=false;
  const firstPresentation=new Promise(resolve=>{observePresentation=resolve;});
  const overlapWire={offered:undefined,selected:undefined,published:[],presented:[]};
  let withholdReleases=Boolean(spec.withholdReleases),withheldProof;
  const releaseWire={sockets:0,matching_endpoint:0,messages:0,ready:0,release:0,operation:0,connection:0,target:0,first_verified:false,notices:[]};
  const {canonicalJson}=await import('/sdk/uctp_json.js');
  let markEarlyRender,assertPrivatePreview,physicalClosure,revocationVerified=false,targetLost=false;const lossSockets=[];
  const earlyRenderArmed=spec.holdFirstCompletion?new Promise(resolve=>{markEarlyRender=resolve;}):null;
  function selectPublicRelease(release,phase,source,target){
   check(release?.operation_id===spec.operationId&&release.operation_record_id===phase.operation_record_id&&release.target_connection_id===target&&release.source_cut_id===phase.source_cut_id,'signed final release belongs to current move');
   check(release.source_connection_id===source&&release.target_generation===2,'signed exact source and target generation');
   check(release.floor.carrier==='webrtc-rtp'&&release.floor.primary_ssrc===phase.binding.primary_ssrc&&release.floor.physical_writer_incarnation===phase.binding.physical_writer_incarnation,'signed final original writer identity');
   check(BigInt(release.original_frame.ordinal)>BigInt(release.original_frame.last_old_ordinal),'final whole-frame ordinal exceeds OLD physical exposure');
   publicRelease=release;
  }
  function rtcEvidence(stage){
   if(negotiations.length>=48||!peer)return;
   negotiations.push({stage,at:Math.round(performance.now()),signaling:peer.signalingState,
    ice:peer.iceConnectionState,gathering:peer.iceGatheringState,connection:peer.connectionState});
  }
  const remaining=()=>{const ms=Math.floor(moveUntil-performance.now());check(ms>0,'original target isolation deadline');return ms;};
  const decoderHold=spec.holdDecoderTrack?(await import('/decoder-track.mjs')).candidateDecoderHold({
   track:spec.holdDecoderTrack,operationId:spec.operationId,remaining,target:()=>peerId,
   checkpoint:value=>globalThis.mixedCheckpoint('private-decoder-held',value,remaining())
  }):null;
  const pause=()=>new Promise(resolve=>setTimeout(resolve,5));
  async function inboundCounters(){
   check(warmed&&warmed.transceiver.receiver.track===warmed.track,'same warmed B decoder at acknowledgement');
   const inbound=async receiver=>{
    const rows=[...(await receiver.getStats()).values()].filter(row=>row.type==='inbound-rtp'&&!row.isRemote);
    check(rows.length===1,'one actual inbound RTP receiver');return rows[0];
   };
   const audio=peer.getReceivers().filter(r=>r.track?.kind==='audio');
   check(audio.length===1,'one actual RTC audio receiver');
   const [v,a]=await Promise.all([inbound(warmed.transceiver.receiver),inbound(audio[0])]);
   const field=Number.isFinite(a.totalSamplesReceived)?'totalSamplesReceived':'jitterBufferEmittedCount';
   check([a[field],a.packetsReceived,a.totalAudioEnergy,v.framesDecoded].every(Number.isFinite),'actual Firefox audio samples, packets, energy and decoded VP8 counts');
   return {audio:a[field],packets:a.packetsReceived,energy:a.totalAudioEnergy,video:v.framesDecoded,field,audioId:a.id,videoId:v.id};
  }
  globalThis.RTCPeerConnection=class extends NativePeer{
   constructor(...args){super(...args);check(arming&&!peer,'one exact original native B target peer');peer=this;peerId=arming;
    for(const event of ['signalingstatechange','iceconnectionstatechange','icegatheringstatechange','connectionstatechange'])
     this.addEventListener(event,()=>rtcEvidence(event));
   }
  };
  if(decoderHold)globalThis.RTCPeerConnection.prototype.addTransceiver=function(kind,init){
   const tx=NativePeer.prototype.addTransceiver.call(this,kind,init);
   decoderHold.connect(this,kind,tx,init.direction);return tx;
  };
  let allocated=false;
  globalThis.RTCPeerConnection.prototype.setRemoteDescription=async function(...args){
    if(!allocated&&this===peer&&args[0]?.type==='answer'){
     allocated=true;await globalThis.mixedAllocated(peerId);
    }
    if(spec.holdHandoffBoundaries&&!isolation.sdp){
     check(this===peer&&args[0]?.type==='answer','original candidate SDP answer');
     await globalThis.mixedCheckpoint('sdp-held',{operation_id:spec.operationId,target:peerId},remaining());
     isolation.sdp={target:peerId,type:args[0].type};
    }
    try{
     const applied=await NativePeer.prototype.setRemoteDescription.apply(this,args);
     rtcEvidence('remote-description-applied');return applied;
    }catch(error){rtcEvidence('remote-description-'+String(error?.name??'error').slice(0,40));throw error;}
  };
  BrowserRtcConnection.beginReplacement=function(...args){
   check(!arming,'same synchronous original constructor');arming=args[1].connectionId;
   try{
    const begun=begin.apply(this,args);
    if(spec.holdFirstCompletion)begun.owner.onClose(error=>{
     physicalClosure={connectionId:args[1].connectionId,at:performance.timeOrigin+performance.now(),error};
    });
    return begun;
   }finally{arming=null;}
  };
  HTMLVideoElement.prototype.requestVideoFrameCallback=function(callback){const element=this;return nativeFrame.call(element,function(now,metadata){try{const tracks=element.srcObject instanceof MediaStream?element.srcObject.getVideoTracks():[];if(tracks.length===1){const track=tracks[0],found=peer?.getTransceivers().filter(t=>t.receiver.track===track)??[];check(found.length===1,'actual original receiver per decoded element');let old=decoded.get(track);if(!old){old={element,track,transceiver:found[0],count:0};decoded.set(track,old);}check(old.element===element&&old.transceiver===found[0],'same original decoder element');old.count++;old.displayedRtp=metadata.rtpTimestamp;callbacks++;}}catch(e){failures.push(String(e.message));}return callback.call(element,now,metadata);});};
  let firstPendingPaint;
  function recordPublicPaint(timestamp,at){
   check(Number.isInteger(timestamp)&&timestamp>=0&&timestamp<=0xffffffff,'actual public renderer presented RTP coordinate');
   check(((timestamp-publicRelease.floor.first_public_rtp_timestamp)>>>0)<0x80000000,'public decoder output obeys signed final RTP floor');
   if(lastDisplayedRtp!==undefined)check(((timestamp-lastDisplayedRtp)>>>0)>0&&((timestamp-lastDisplayedRtp)>>>0)<0x80000000,'actual public RTP coordinates advance');
   firstDisplayedRtp??=timestamp;lastDisplayedRtp=timestamp;firstPublicVideoAt??=at;
  }
  CanvasRenderingContext2D.prototype.drawImage=function(source,...args){
   const result=nativeDraw.call(this,source,...args);
   if(this.canvas===publicCanvas)try{
    check(warmed&&source===warmed.element&&warmed.transceiver.receiver.track===warmed.track,'SAME warmed B native element is publicly adopted');
    const at=performance.now(),timestamp=warmed.displayedRtp;
    publicDraws++;
    if(publicRelease)recordPublicPaint(timestamp,at);
    else if(spec.holdFirstCompletion){
     check(publicDraws===1&&!firstPendingPaint,'single paint at release');
     firstPendingPaint={timestamp,at};
     queueMicrotask(()=>{if(firstPendingPaint)failures.push('paint without signed selection');});
    }
   }catch(e){failures.push(String(e.message));}
   return result;
  };
  // Keep the same public phase assertions. A refused or unphased Get
  // must also be visible to the whitelisted failure diagnostic.
  let latestReply;
  const observe=frames=>{for(const frame of frames)if(frame.type==='operation.updated'){
   if(frame.payload?.operation_id===spec.operationId)latestReply=frame.payload;
   if(frame.payload?.webrtc_public_video_phase)latest=structuredClone(frame.payload);
  }};
  function holdReadyReply(replied,marker,scope){
   if(!spec.holdHandoffBoundaries)return replied;
   return replied.then(async frames=>{
    check(frames.some(f=>f.type==='ack'||f.type==='operation.updated'),'authenticated Ready response before SDK continuation');
    delayedReady??=(async()=>{
     const before=await inboundCounters();
     const coordination=globalThis.mixedCheckpoint('ready-reply-held',{operation_id:spec.operationId,record_id:marker.operation_record_id,target:scope.connid},remaining());
     const advancing=(async()=>{let after;
      do{remaining();await pause();after=await inboundCounters();
       check(after.videoId===before.videoId&&after.audioId===before.audioId&&after.field===before.field,'target receiver coordinates retained while Ready reply withheld');
      }while(after.audio<before.audio+960||after.video<before.video+2||after.packets<=before.packets||after.energy<=before.energy);
      return {decoded_frames:after.video-before.video,audio_samples:after.audio-before.audio,audio_field:after.field,received_audio_packets:after.packets-before.packets,audio_energy:after.energy-before.energy};})();
     const [,proof]=await Promise.all([coordination,advancing]);isolation.ready=proof;
    })();
    await delayedReady;
    return frames;
   });
  }
  BrowserClient.prototype.requestReplacementContinuation=function(type,payload,scope,options){const original=()=>{const promise=continuation.call(this,type,payload,scope,options);void promise.then(observe,()=>{});return promise;};
   if(type!=='connection.offer'||payload.replacement_preparation?.profile!=='connect-replacement-public-video-ready-v1')return original();
   const marker=payload.replacement_preparation,bytes=JSON.stringify(marker),cutoff=performance.now()+options.timeoutMs;
   const forward=()=>{const remaining=Math.floor(cutoff-performance.now());check(remaining>0&&!options.signal?.aborted,'SAME Ready send budget');check(warmed&&warmed.transceiver.receiver.track===warmed.track&&warmed.track.readyState==='live'&&decoded.get(warmed.track)===warmed,'same B survives checkpoint/replay');const promise=continuation.call(this,type,payload,scope,{...options,timeoutMs:remaining});void promise.then(observe,()=>{});return promise;};
   if(frozenPublicMarker){check(bytes===frozenPublicMarker,'SAME frozen public marker on recovery, no new checkpoint/observation');return holdReadyReply(publicMarkerGate.then(forward),marker,scope);}
   const phase=latest?.webrtc_public_video_phase;
   check(latest?.state==='preparing'&&phase?.phase==='cut-bound-post-f'&&phase.operation_id===spec.operationId,'actual verified original CutBound phase');
   check(peer&&peerId===scope.connid&&peer.getTransceivers().length===3,'actual original audio+A+B peer');
   const found=peer.getTransceivers().filter(t=>t.mid===phase.binding.mid);check(found.length===1,'actual B MID binding');const t=found[0],value=decoded.get(t.receiver.track);
   check(t.direction==='recvonly'&&t.currentDirection==='recvonly'&&t.sender.track===null&&value?.count>0,'actual B decoded before Ready');
   check(peer.getTransceivers().filter(other=>other!==t).every(other=>other.direction==='sendrecv'&&other.currentDirection==='sendrecv'&&other.sender.track?.readyState==='live'),'original camera/A and audio duplex remain live');
   check(Number.isSafeInteger(marker.public_video_readiness.painted_frames)&&marker.public_video_readiness.painted_frames>0&&marker.public_video_readiness.painted_frames<=marker.public_video_readiness.decoded_frames,'signed private paint on B');
   check(JSON.stringify(marker.public_video_readiness.binding)===JSON.stringify(phase.binding),'exact native B readiness tuple');warmed=value;frozenPublicMarker=bytes;
   const beforePublicReady=async()=>{
    const decoderProof=decoderHold?await decoderHold.proof():undefined;
    const privatePreview=spec.holdFirstCompletion?assertPrivatePreview():undefined;
    await globalThis.mixedCheckpoint('before-public-ready',{operation_id:spec.operationId,record_id:marker.operation_record_id,target:scope.connid,marker,phase,native:{mid:t.mid,track_id:value.track.id,callbacks:value.count},private_preview:privatePreview,decoder_hold:decoderProof},spec.holdFirstCompletion?remaining():options.timeoutMs);
    if(spec.holdFirstCompletion)assertPrivatePreview();
   };
   publicMarkerGate=earlyRenderArmed?earlyRenderArmed.then(beforePublicReady):beforePublicReady();
   return holdReadyReply(publicMarkerGate.then(forward),marker,scope);
  };
  // Whitelisted public values only; this observes the existing failure and
  // existing wire snapshot, with no operation.get or other recovery request.
  function nativeFailureDiagnostic(reason,snapshot){
   const read=(object,key)=>{try{return object?.[key];}catch{return undefined;}};
   const token=value=>typeof value==='string'&&/^[a-zA-Z0-9_.:-]{1,256}$/.test(value)?value:null;
   const kind=value=>typeof value==='string'&&/^[a-z][a-z0-9_-]{0,95}$/.test(value)?value:null;
   const problem=value=>{const code=read(value,'code');return {code:Number.isInteger(code)&&code>=100&&code<=599?code:kind(code),
    source:kind(read(value,'source')),category:kind(read(value,'category')),reason:kind(read(value,'reason'))};};
   const reference=read(reason,'operation'),scope=read(reference,'scope'),phase=read(snapshot,'webrtc_public_video_phase'),revision=read(snapshot,'revision');
   return {profile:'connect/native-original-operation-failure/1',
    primary:{kind:kind(read(reason,'kind')),certainty:kind(read(reason,'certainty')),problem:problem(read(reason,'problem')),
     reference:{operation_id:token(read(reference,'operation_id')),command:token(read(reference,'command')),
      scope:{conversation_id:token(read(scope,'conversation_id')),session_id:token(read(scope,'session_id')),connection_id:token(read(scope,'connection_id'))}}},
    latest_operation:{operation_id:token(read(snapshot,'operation_id')),record_id:token(read(snapshot,'record_id')),
     state:kind(read(snapshot,'state')),revision:Number.isSafeInteger(revision)?revision:null,
     problem:problem(read(snapshot,'problem')),phase:kind(read(phase,'phase'))}};
  }
  const retainPcm=async stage=>{try{const at=performance.now();await globalThis.retainPublicPcmDiagnostics(stage,{format:'connect/owned-public-pcm-diagnostics/1',pcm_measurement:pcmLedger.report(),fixture:'browser-native-public-b-target',operation_id:spec.operationId,at,negotiations,...(decoderHold?{decoder_hold:decoderHold.observed()}:{}),...(spec.dropFirstRelease?{release_wire:releaseWire}:{}),...(receiptLoss?{receiver_ack_wire:receiptLoss.observed()}:{}),render_origins:[...pcmOrigins].map(([connection_id,value])=>({connection_id,...value})),audio_failures:pcmFailures,observation_failures:failures,audio_playback:audioPlayback,public_destination:lastDestinationMeasurement,operation_failure:nativeFailureDiagnostic(primary,latestReply??latest),receivers:[{connection_id:peerId,audio_samples:audioSamples,video:videoFrames,changing:changingVideo,lastAudio,lastVideo}],phase:latest?{operation_id:latest.operation_id,record_id:latest.record_id,state:latest.state,phase:latest.webrtc_public_video_phase?.phase}:null,audio_diagnostics:observer?.report()??null});}catch{}};
  try{
   const a=spec.actor,algorithm=a.signing.algorithm==='EdDSA'?{name:'Ed25519'}:{name:'ECDSA',namedCurve:'P-256'};
   const key=await crypto.subtle.importKey('jwk',a.signing.jwk,algorithm,false,['sign']),trust=await crypto.subtle.importKey('jwk',a.server.jwk,a.server.algorithm==='EdDSA'?{name:'Ed25519'}:{name:'ECDSA',namedCurve:'P-256'},false,['verify']);
   const enrollment={credential:a.credential,identityId:a.identityId,device:a.device,signing:{key,keyId:a.signing.keyId,algorithm:a.signing.algorithm},server:{key:trust,keyId:a.server.keyId,algorithm:a.server.algorithm,notBefore:a.server.notBefore,expiresAt:a.server.expiresAt}};
   if(decoderHold){
    const {verifyEnvelope}=await import('/sdk/uctp_signing.js');
    globalThis.WebSocket=await decoderHold.signingSocket({Socket:nativeSocket,url:new URL(a.url).href,
     verify:verifyEnvelope,actor:a,enrollment});
   }
   if(spec.dropFirstRelease){
    const {verifyEnvelope}=await import('/sdk/uctp_signing.js');
    globalThis.WebSocket=class extends nativeSocket{
     constructor(...args){
      super(...args);
      releaseWire.sockets++;
      if(this.url!==new URL(a.url).href)return;
      releaseWire.matching_endpoint++;
      this.addEventListener('message',event=>{
       if(typeof event.data!=='string')return;
       releaseWire.messages++;
       const frame=JSON.parse(event.data);
       const release=frame.payload?.receiver_video_release;
       if(frame.type==='connection.ready'){
        releaseWire.ready++;
        if(release){
         releaseWire.release++;
         if(frame.operation_id===spec.operationId)releaseWire.operation++;
         if(peerId&&frame.connid===peerId)releaseWire.connection++;
         if(peerId&&release.target_connection_id===peerId)releaseWire.target++;
         if(releaseWire.notices.length<6)releaseWire.notices.push({id:frame.id,operation:frame.operation_id,
          connid:frame.connid,release_target:release.target_connection_id,peer_id:peerId??null,profile:release.profile});
        }
       }
       if(frame.type!=='connection.ready'||frame.operation_id!==spec.operationId||
          frame.connid!==peerId||release?.target_connection_id!==peerId||
          release?.profile!=='connect-receiver-video-release-v1')return;
       if(firstLostRelease){
        if(withholdReleases){
         event.stopImmediatePropagation();
         if(!withheldProof){
          withheldProof=Promise.all([lossRecorded,verifyEnvelope(frame,enrollment.server)]).then(async()=>{
           check(firstLostRelease.id!==frame.id&&canonicalJson(release)===canonicalJson(firstLostRelease.payload.receiver_video_release),'two independently signed deliveries for one original cut');
           const privateOnly=assertPrivatePreview();
           await globalThis.mixedWithheldReleases({operation_id:spec.operationId,target:peerId,
            first_id:firstLostRelease.id,retry_id:frame.id,private_decoded_frames:warmed.count,...privateOnly},remaining());
           withholdReleases=false;
           await globalThis.mixedWithholdingEnded();
          });
          void withheldProof.catch(error=>failures.push(String(error.message)));
         }
         return;
        }
        firstDeliveredRelease??=frame;
        return;
       }
       // Prevent exactly the first real server event from entering the SDK.
       // All subsequent events use the socket's normal listener and signature checks.
       event.stopImmediatePropagation();
       firstLostRelease=frame;
       const observed={operation_id:frame.operation_id,record_id:release.operation_record_id,
        target:peerId,envelope_id:frame.id,public_draws:publicDraws,signed_receiver_video_release:release};
       lossRecorded=verifyEnvelope(frame,enrollment.server).then(()=>{
        releaseWire.first_verified=true;
        return globalThis.mixedFirstReleaseDropped(observed);
       });
       void lossRecorded.catch(error=>failures.push(String(error.message)));
      });
     }
    };
   }
   if(spec.dropReceiverAck){
    const {verifyEnvelope}=await import('/sdk/uctp_signing.js');
    const {dropFirstHandoffReceipt}=await import('/receipt-loss.mjs');
    receiptLoss=await dropFirstHandoffReceipt({Socket:nativeSocket,url:new URL(a.url).href,operationId:spec.operationId,
     enrollment,actor:a,verify:verifyEnvelope,canonical:canonicalJson,onDropped:value=>globalThis.mixedReceiverAckDropped(value,remaining())});
    globalThis.WebSocket=receiptLoss.Socket;
   }
   if(spec.revokePendingAck){
    const {verifyEnvelope}=await import('/sdk/uctp_signing.js');
    const {delayOriginalReceiptWrites}=await import('/receipt-loss.mjs');
    queuedReceipts=await delayOriginalReceiptWrites({Socket:nativeSocket,url:new URL(a.url).href,operationId:spec.operationId,
     enrollment,actor:a,verify:verifyEnvelope,canonical:canonicalJson});
    globalThis.WebSocket=queuedReceipts.Socket;
   }
   if(spec.receiverOverlap){
    // CO-R043: observe the target's real signed takeover on its physical WSS.
    // withholdPresented drops it so only the server's fixed deadline can end the drain.
    const target=new URL(a.url).href;
    globalThis.WebSocket=class extends nativeSocket{
     constructor(...args){
      super(...args);
      if(this.url===target)this.addEventListener('message',event=>{
       if(typeof event.data!=='string')return;
       const frame=JSON.parse(event.data);
       if(frame.type==='auth.session')overlapWire.selected=frame.payload?.capabilities?.handoff_profiles;
       if(frame.type==='handoff.published'&&frame.operation_id===spec.operationId){
        overlapNotice??=frame;
        overlapWire.published.push({id:frame.id,at:performance.timeOrigin+performance.now(),publication_id:frame.payload?.publication_id});
       }
      });
     }
     send(data){
      if(this.url===target&&typeof data==='string'){
       const frame=JSON.parse(data);
       if(frame.type==='auth.hello')overlapWire.offered=frame.payload?.capabilities?.handoff_profiles;
       if(frame.type==='handoff.presented'&&frame.operation_id===spec.operationId){
        overlapWire.presented.push({id:frame.id,at:performance.timeOrigin+performance.now(),payload:frame.payload,withheld:!!spec.withholdPresented});
        observePresentation(frame);
        if(spec.withholdPresented)return;
       }
      }
      return super.send(data);
     }
    };
   }
   if(spec.loseTargetAfterPublication){
    // CO-R047: keep the target's actual control sockets so the page can drop
    // them without connection.end, as a device that disappears would.
    const Base=globalThis.WebSocket;
    globalThis.WebSocket=class extends Base{constructor(...args){super(...args);lossSockets.push(this);}};
   }
   client=await BrowserSdkClient.connect({...(spec.dropReceiverAck||spec.revokePendingAck?{publicationReceipts:true}:{}),...(spec.receiverOverlap?{publicationReceipts:true,receiverOverlap:true}:{}),tenantId:'tnt_default',identityId:a.identityId,deviceId:a.device.id,endpoints:{'wss-webrtc':a.url},preferredTransport:'wss-webrtc',allowFallback:false,timeoutMs:8000,attemptTimeoutMs:3000,media:spec.rtcConfiguration,resolveEnrollment:async()=>enrollment});
   const toneIndex=[440,660,880,1100].indexOf(spec.expectedAudioHz);check(toneIndex>=0&&spec.expectedAudioHz===660&&spec.expectedVideoLuma===115,'declared actual Native programme source3 media identity');
   // Mixed-local competitors include the ACTUAL original Native source0
   // programme at330Hz, not only the shared four-tone matrix bank. This is
   // direct measured PCM projection; no generated signal enters the observer.
   const measuredPower=(samples,hz)=>{const coefficient=2*Math.cos(2*Math.PI*hz/48000);let a=0,b=0;for(const sample of samples){const value=sample+coefficient*a-b;b=a;a=value;}return (a*a+b*b-coefficient*a*b)/samples.length**2;};
   const expectedGray=(spec.expectedVideoLuma-16)*255/219;measurement=document.createElement('canvas');measurement.width=32;measurement.height=8;
   const originalEpoch=client.transport.physicalEpoch;check(Number.isSafeInteger(originalEpoch)&&originalEpoch>0,'actual original WSS control epoch');
   await globalThis.mixedReady();
   const input=await globalThis.mixedRoot();
   // The host computes remainingMs after allocation. Convert its absolute local
   // deadline on receipt, accounting for transit while bounding wall-clock adjustments.
   const receivedAt=performance.now();
   const remainingAtReceipt=Math.min(input.remainingMs,Math.floor(input.expires_at_ms-Date.now()));
   const cutoff=receivedAt+remainingAtReceipt;
   moveUntil=cutoff;
   const opts=()=>{const timeoutMs=Math.floor(cutoff-performance.now());check(timeoutMs>0,'original Native source command cutoff');return {timeoutMs};};
   // Restore the original Rust SDK's authoritative serialized reference using
   // the public typed API. This is observation/target preparation, no new Root.
   const operation=client.operations.restore(input.reference,client.operationKinds.connection_replace);
   const session=client.conversations.byId(input.conversation_id).sessions.byId(input.session_id);
   const prepared=await session.connections.prepareReplacement({operation:operation.reference,audio:'mixed-target-audio',video:{send:'mixed-target-video',receive:'mixed-target-incoming'}},opts());
   audio=new AudioContext({sampleRate:48000});await audio.resume();oscillator=audio.createOscillator();const gain=audio.createGain();oscillator.frequency.value=330;gain.gain.value=.15;oscillator.connect(gain);oscillator.start();
   const canvas=document.createElement('canvas');canvas.width=640;canvas.height=360;let ordinal=0;const draw=()=>{const c=canvas.getContext('2d');c.fillStyle='rgb(28,28,28)';c.fillRect(0,0,640,360);c.fillStyle='white';c.fillRect(40+(ordinal++*13)%540,100,20,100);};draw();timer=setInterval(draw,1000/30);
   capture=await prepared.connection.capture({audio:true,audioNode:gain,video:'camera',videoCanvas:canvas},opts());
   let operationSettled=false,preparationSettled=false;
   const originalReceipts=Promise.allSettled([
    operation.wait(opts()).finally(()=>{operationSettled=true;}),
    prepared.completion.finally(()=>{preparationSettled=true;}),
   ]);
   const checkTerminal=async()=>{
    const receipts=await originalReceipts;for(const receipt of receipts)if(receipt.status==='rejected')throw receipt.reason;
    const value=receipts[1].value.value;check(value.connection.id===prepared.connection.id&&value.binding.generation===2&&value.retired[0]===input.source,'same original native→RTC replacement completes');
    check(latest?.state==='completed'&&latest.webrtc_public_video_phase?.phase==='activated'&&warmed,'actual Completed+Activated');
    if(spec.holdFirstCompletion){
     check(canonicalJson(latest.receiver_video_release)===canonicalJson(publicRelease),'same early signed receiver release in first durable result');
    }else if(spec.holdHandoffBoundaries||spec.returnEndpoint){
     selectPublicRelease(latest.receiver_video_release,latest.webrtc_public_video_phase,input.source,prepared.connection.id);
    }
   };
   // CO-R043: the takeover is the successor's first public presentation. An app
   // renders at the signed publication, not after the operation settles, so the
   // receiver-overlap cases render first and check the terminal result after.
   if(!spec.holdFirstCompletion&&!spec.receiverOverlap)await (decoderHold?Promise.race([checkTerminal(),decoderHold.failed]):checkTerminal());
   publicCanvas=document.createElement('canvas');publicCanvas.width=640;publicCanvas.height=360;
   observer=browserMatrixRtcObservation(BrowserRtcConnection,{invalid(...args){if(failures.length<16)failures.push(String(args.at(-1)).slice(0,160));},measurementOrigin(id){return active&&id===peerId?pcmOrigins.get(id)?.started:null;},audio(id,ts,at,samples,clock){if(active&&id===prepared.connection.id){
    check(samples.length===960,'actual20ms PCM');const identity=pcmIdentity(samples,toneIndex,{competitors:[330]});
    const expectedPower=identity.powers[toneIndex],legacyNative330Power=measuredPower(samples,330),legacyBrowser440Power=measuredPower(samples,440),
     native330Power=identity.finite_support.used?identity.extra_powers.find(value=>value.hz===330).power:legacyNative330Power,
     browser440Power=identity.finite_support.used?identity.powers[0]:legacyBrowser440Power;
    // A sinusoid's mean-square contribution is twice its complex-bin power.
    // Require expected660 to explain at least half of TOTAL measured energy,
    // in addition to the unchanged RMS/shared-bank identity and8x dominance.
    const explainedEnergy=identity.expected_explained_energy_fraction;
    const nativeQualified=identity.identified&&expectedPower>8*Math.max(native330Power,browser440Power,1e-12)&&explainedEnergy>=.5;
    pcmLedger.push({owner:id,clock,timestamp:ts,at,identity,usable:nativeQualified&&identity.rms>.03});audioSamples=pcmLedger.availableSamples(id);
    if(!(identity.rms>.03))return identity.source_identified;
    if(!identity.identified||!(expectedPower>8*Math.max(native330Power,browser440Power,1e-12))||!(explainedEnergy>=.5)){if(pcmFailures.length<8)pcmFailures.push({id,timestamp:ts,at,clock,expected_hz:spec.expectedAudioHz,identity,native330Power,browser440Power,legacyNative330Power,legacyBrowser440Power,explainedEnergy});if(failures.length<16)failures.push('audible public PCM failed actual330/440 competitors or total-energy source3/660Hz identity');return false;}
    minAudioExplainedEnergy=Math.min(minAudioExplainedEnergy,explainedEnergy);lastAudio=at;return identity.source_identified;
   }},video(id,ts,at,frame,w,h){if(active&&id===prepared.connection.id){
    check(w===640&&h===360,'actual VP8 size');const ctx=measurement.getContext('2d');
    // SAME already painted public bitmap. Native mixed fixture's selected
    // original I420 inputs use neutral chroma; no pixel identity is inferred
    // from RTP/counters or filled from expected metadata.
    ctx.drawImage(frame,0,0,32,32,0,0,8,8);ctx.drawImage(frame,32,0,608,64,8,0,24,8);
    const pixels=ctx.getImageData(0,0,32,8).data,means=[0,0,0];
    for(let y=2;y<6;y++)for(let x=2;x<6;x++){const n=(y*32+x)*4;check(pixels[n+3]===255,'actual opaque source marker');for(let c=0;c<3;c++)means[c]+=pixels[n+c]/16;}
    if(means.some(value=>Math.abs(value-expectedGray)>=12)){if(failures.length<16)failures.push('public pixels did not identify actual Native source3 marker');return;}
    const texture=[];for(let y=0;y<8;y++)for(let x=8;x<32;x++){const n=(y*32+x)*4;texture.push(pixels[n],pixels[n+1],pixels[n+2]);}
    if(previousTexture&&texture.some((value,index)=>value!==previousTexture[index]))changingVideo++;previousTexture=texture;
    videoFrames++;lastVideo=at;
   }}});
   observer.attach(prepared.connection.id,publicCanvas);active=true;
   const timeline={started:performance.now(),returned:null};pcmOrigins.set(prepared.connection.id,timeline);
   const originalPlay=HTMLMediaElement.prototype.play;
   const connectAudio=BrowserRtcConnection.prototype.connectRenderAudio;
   let outputTap,holdingRender=false;
   const proveAudibleDestination=spec.holdHandoffBoundaries||spec.holdFirstCompletion;
   function destinationAudio(){
    if(!outputTap)return;
    const {gain,analyser,samples}=outputTap;
    analyser.getFloatTimeDomainData(samples);
    const identity=pcmIdentity(samples.subarray(samples.length-960),toneIndex,{competitors:[330]});
    lastDestinationMeasurement={gain:gain.gain.value,rms:identity.rms,identified:identity.identified,explained_energy:identity.expected_explained_energy_fraction};
    if(gain.gain.value>0&&identity.identified&&identity.rms>.03&&identity.expected_explained_energy_fraction>=.5&&
       identity.powers[toneIndex]>8*Math.max(identity.powers[0],identity.extra_powers[0].power,1e-12)){
     firstAudibleAt??=performance.now();
     return {samples:960,source_hz:spec.expectedAudioHz,gain:gain.gain.value,rms:identity.rms,explained_energy:identity.expected_explained_energy_fraction};
    }
   }
   assertPrivatePreview=()=>{
    check(warmed?.count>0&&warmed.track.readyState==='live','actual original private B decoder before public Ready');
    check(!outputTap&&audioPlayback.public_held===0,'private readiness never waits on the public audio play hold');
    destinationAudio();
    const audiblePreview=outputTap&&outputTap.gain.gain.value>0&&lastDestinationMeasurement.rms>.03;
    check(!publicRelease&&publicDraws===0&&audioSamples===0&&!audiblePreview,'warmed private preview must never reach public video or the audible destination');
    return {public_draws:publicDraws,public_audio_samples:audioSamples};
   };
   function disposeOutputTap(){
    if(!outputTap)return;
    try{outputTap.gain.disconnect(outputTap.analyser);}catch(error){if(error.name!=='InvalidAccessError')throw error;}
    outputTap.analyser.disconnect();outputTap=undefined;
   }
   if(proveAudibleDestination)BrowserRtcConnection.prototype.connectRenderAudio=function(source,gain,destination){
    const connected=connectAudio.call(this,source,gain,destination);
    if(this.input.connectionId===prepared.connection.id){
     check(!outputTap&&destination===gain.context.destination&&source.context===gain.context,'same public audio destination');
     const tracks=source.mediaStream.getAudioTracks();
     check(tracks.length===1&&peer.getReceivers().some(receiver=>receiver.track===tracks[0]),'exact original RTC audio receiver in the public graph');
     const analyser=gain.context.createAnalyser();analyser.fftSize=2048;
     gain.connect(analyser);outputTap={track:tracks[0],gain,analyser,samples:new Float32Array(analyser.fftSize)};
    }
    return connected;
   };
   if(proveAudibleDestination)HTMLMediaElement.prototype.play=function(...args){
    const playing=originalPlay.apply(this,args);
    if(this.tagName!=='AUDIO'||holdingRender)return playing;
    const tracks=this.srcObject instanceof MediaStream?this.srcObject.getAudioTracks():[];
    // The SDK's muted readiness sink also plays this track. Its play promise
    // must settle before private Ready can produce the signed public cut.
    // Delay only the playout attached to the actual public destination.
    if(!outputTap){
     if(tracks.length===1&&peer.getReceivers().some(receiver=>receiver.track===tracks[0]))
      audioPlayback.private_passthrough++;
     return playing;
    }
    if(tracks.length!==1||tracks[0]!==outputTap.track)return playing;
    holdingRender=true;
    audioPlayback.public_held++;
    return playing.then(async()=>{
     const start={frames:videoFrames,audio:pcmLedger.availableSamples(prepared.connection.id)};
     // Playback already started. Hold its actual promise notification to the
     // SDK while the same public renderer produces identified A/V.
     let audible;
     do{
      remaining();await pause();
      audible=destinationAudio();
     }while(!audible||videoFrames<start.frames+2||pcmLedger.availableSamples(prepared.connection.id)<start.audio+960);
     isolation.renderer={decoded_frames:videoFrames-start.frames,audio_samples:pcmLedger.availableSamples(prepared.connection.id)-start.audio,public_destination:audible};
    });
   };
   const output={audio:true,video:[{stream:prepared.connection.streams.byId('mixed-target-incoming'),canvas:publicCanvas}]};
   if(spec.holdFirstCompletion)output.onReplacementVideo=selection=>{
    check(!publicRelease&&publicDraws===1&&warmed&&firstPendingPaint,'select only after the first successful public paint');
    check(!withholdReleases,'public video stayed private for the whole controlled notice exclusion');
    check(selection.operationId===spec.operationId&&selection.sourceConnectionId===input.source&&selection.targetConnectionId===prepared.connection.id&&selection.targetGeneration===2,'signed early renderer identity');
    if(spec.dropFirstRelease&&!spec.withholdReleases){
     check(firstLostRelease&&firstDeliveredRelease,'a second real release reached the SDK after the first was lost');
     check(firstLostRelease.id!==firstDeliveredRelease.id,'retransmission uses a fresh signed envelope id');
     for(const frame of [firstLostRelease,firstDeliveredRelease])
      check(canonicalJson(frame.payload.receiver_video_release)===canonicalJson(selection.receiverVideoRelease),'same original release selected from recovered delivery');
     earlyPublications++;
    }
    if(spec.dropReceiverAck||spec.revokePendingAck)earlyPublications++;
    selectPublicRelease(selection.receiverVideoRelease,latest?.webrtc_public_video_phase,input.source,prepared.connection.id);
    recordPublicPaint(firstPendingPaint.timestamp,firstPendingPaint.at);
    firstPendingPaint=undefined;
   };
   try{
    const rendering=prepared.connection.render(output,opts());
    markEarlyRender?.();
    renderer=await rendering;
    if(spec.receiverOverlap){
     await checkTerminal();
     if(spec.interruptOverlap){
      const {verifyEnvelope}=await import('/sdk/uctp_signing.js');
      const publicJwk={...a.signing.jwk,key_ops:['verify']};delete publicJwk.d;
      const verifyKey=await crypto.subtle.importKey('jwk',publicJwk,enrollment.signing.key.algorithm,false,['verify']);
      const frame=await firstPresentation;
      await verifyEnvelope(overlapNotice,enrollment.server);
      await verifyEnvelope(frame,{...enrollment.server,...enrollment.signing,key:verifyKey});
      const {remaining_ms,...notice}=overlapNotice.payload;
      const {presented_track_ids,...presented}=frame.payload;
      check(spec.withholdPresented&&remaining_ms>0&&canonicalJson(notice)===canonicalJson(presented),'exact signed original presentation withheld');
      check(overlapWire.presented.length===1&&presented_track_ids.length===1,'one takeover naming the frozen track');
      check(frame.connid===prepared.connection.id&&frame.connid===overlapNotice.connid,'same original recipient');
      check(overlapWire.selected?.includes('connect/receiver-overlap/2'),'negotiated bounded receive drain');
      const interrupt=await globalThis.mixedCheckpoint('drain-held',{operation_id:spec.operationId,
       target:frame.connid,source:input.source,record_id:latest.webrtc_public_video_phase.operation_record_id,
       publication_id:notice.publication_id,presented:frame.payload},remaining());
      check(interrupt.interruption===spec.interruptOverlap,'observed the original interruption');
      serverStopping=interrupt.interruption==='Shutdown';
      return {passed:true,interruption:interrupt.interruption,receiver_overlap:overlapWire};
     }
    }else if(spec.withholdReleases){
     await withheldProof;
     check(!withholdReleases,'controlled SQL exclusion ended before any allowed delivery');
     await checkTerminal();
    }else if(spec.holdFirstCompletion){
     check(audioPlayback.public_held===1&&isolation.renderer,'actual public audio play hold completed exactly once');
     const held=await globalThis.mixedFirstCompletionHeld(opts().timeoutMs);
     check(held.target===prepared.connection.id&&held.record_id===publicRelease?.operation_record_id,'same real Store exclusion receipt');
     const before={frames:videoFrames,samples:audioSamples};
     let audible;
     do{remaining();await pause();audible=destinationAudio();}
     while(!audible||videoFrames<before.frames+5||audioSamples<before.samples+4800);
     check(!operationSettled&&!preparationSettled,'neither first original signed completion settled while Store projection was withheld');
     check(failures.length===0,'no private/foreign media reached the actual public renderer: '+failures.join(';'));
     if(spec.dropFirstRelease)await lossRecorded;
     if(receiptLoss){
      await globalThis.mixedAckLossMedia({operation_id:spec.operationId,record_id:held.record_id,target:prepared.connection.id,
       frames:videoFrames-before.frames,audio_samples:audioSamples-before.samples,source_hz:audible.source_hz,
       selected_video_marker:spec.expectedVideoLuma,publications:earlyPublications});
      await receiptLoss.retry;

     }
     if(queuedReceipts)await queuedReceipts.queued;
     const heldAck=queuedReceipts?await queuedReceipts.first():undefined;
     const ackRecovery=receiptLoss?{...await receiptLoss.proof(),
      negotiated:await receiptLoss.verifyOriginalReceiver({phase:latest.webrtc_public_video_phase,track:warmed.track,release:publicRelease})}:undefined;
     if(ackRecovery) {
      // The same WSS carries the signed receipt before this status request.
      await operation.status(opts());
      check(client.transport.physicalEpoch===originalEpoch,'same signed acknowledgment peer');
     }
     const projection=await globalThis.mixedCheckpoint('public-rendered-before-terminal',{
      operation_id:spec.operationId,record_id:held.record_id,target:prepared.connection.id,source:input.source,
      operation_wait_pending:!operationSettled,preparation_completion_pending:!preparationSettled,private_preview_was_public:false,
      video_frames:videoFrames-before.frames,audio_samples:audioSamples-before.samples,public_destination:audible,
      first_video_ms:performance.timeOrigin+firstPublicVideoAt,first_audio_ms:performance.timeOrigin+firstAudibleAt,
      signed_receiver_video_release:publicRelease,
      ...(heldAck?{held_ack:{...heldAck,publications:earlyPublications}}:{}),
      ...(ackRecovery?{receiver_ack_recovery:{...ackRecovery,publications:earlyPublications}}:{}),
      ...(spec.dropFirstRelease?{release_recovery:{dropped_id:firstLostRelease.id,delivered_id:firstDeliveredRelease.id,publications:earlyPublications}}:{}),
     },opts().timeoutMs);
     if(spec.failTerminalWrite){
      check(projection.failed_record===held.record_id,'server observed the terminal SQLite error on this original');
      const beforeFailure={changes:changingVideo,audio:audioSamples};
      let output;
      do{remaining();await pause();output=destinationAudio();}
      while(!output||changingVideo<beforeFailure.changes+2||audioSamples<beforeFailure.audio+2880);
      check(!operationSettled&&!preparationSettled,'signed original is pending throughout the terminal write failure');
      check(failures.length===0,'source continuity during the failed terminal write: '+failures.join(';'));
      await globalThis.mixedCheckpoint('terminal-write-media',{operation_id:spec.operationId,record_id:held.record_id,
       target:prepared.connection.id,source:input.source,changing_video_frames:changingVideo-beforeFailure.changes,
       decoded_audio_samples:audioSamples-beforeFailure.audio,source_hz:output.source_hz,video_identity_luma:spec.expectedVideoLuma},remaining());
     }
     await checkTerminal();
    }
   }finally{if(proveAudibleDestination){
    HTMLMediaElement.prototype.play=originalPlay;
    BrowserRtcConnection.prototype.connectRenderAudio=connectAudio;
    disposeOutputTap();
   }}
   if(spec.holdHandoffBoundaries)check(isolation.sdp&&isolation.ready&&isolation.renderer,'all three independent original handoff holds executed');
   timeline.returned=performance.now();
   const adoptedAt=performance.now();while(!(publicDraws>=5&&videoFrames>=5&&changingVideo>=3&&audioSamples>=4800&&lastVideo>=adoptedAt&&lastAudio>=adoptedAt)){check(performance.now()<cutoff,'actual public B and audio advance under SAME Root budget');await new Promise(r=>setTimeout(r,5));}
   check(failures.length===0,'original native ownership errors: '+failures.join(';'));
   check(client.transport.physicalEpoch===originalEpoch,'SAME original target control socket remains current');
   await client.conversations.byId(input.conversation_id).refresh(opts());
   const report={signed_receiver_video_release:latest.receiver_video_release,...(publicRelease?{receiver_release:{source_cut_id:publicRelease.source_cut_id,original_frame:publicRelease.original_frame,floor:publicRelease.floor,first_displayed_rtp:firstDisplayedRtp,last_displayed_rtp:lastDisplayedRtp}}:{}),...(spec.holdHandoffBoundaries?{isolation}:{}),operation_id:spec.operationId,target:prepared.connection.id,source:input.source,activated:latest.webrtc_public_video_phase,same_warmed_element:true,native_mid:warmed.transceiver.mid,decoded_callbacks:callbacks,public_draws:publicDraws,video_frames:videoFrames,changing_video_frames:changingVideo,audio_samples:audioSamples,audio_identity_hz:spec.expectedAudioHz,audio_source_identity_profile:'connect/decoded-tone-recognition/2',audio_sample_measurement:pcmLedger.report(),audio_min_explained_energy_fraction:minAudioExplainedEnergy,video_identity_luma:spec.expectedVideoLuma};
   if(spec.receiverOverlap)report.receiver_overlap={...overlapWire};
   const renderedAck=await globalThis.mixedCheckpoint('public-rendered',report,opts().timeoutMs);
   if(spec.loseTargetAfterPublication){
    // Permanent loss after publication: no connection.end, no reconnect.
    const before={draws:publicDraws,frames:videoFrames,samples:audioSamples};
    const at=performance.timeOrigin+performance.now();
    targetLost=true;
    peer.close();
    for(const socket of lossSockets){try{socket.close(4000,'target lost');}catch(e){failures.push(String(e.message));}}
    await globalThis.mixedCheckpoint('target-lost',{operation_id:spec.operationId,record_id:publicRelease?.operation_record_id??null,
     target:prepared.connection.id,at,rtc_state:peer.connectionState,sockets:lossSockets.length,
     socket_states:lossSockets.map(socket=>socket.readyState),output_at_loss:before},8000);
   }
   if(spec.holdFirstCompletion){
    let resumed;
    if(queuedReceipts){
     check(Number.isFinite(renderedAck.revocation_committed_ms),'ordinary target revocation committed before releasing queued writes');
     resumed=await queuedReceipts.resume();
    }
    while(!(physicalClosure&&capture.closed&&renderer.diagnostics.closed&&peer.connectionState==='closed')){remaining();await pause();}
    check(Number.isFinite(renderedAck.revocation_started_ms)&&physicalClosure.connectionId===prepared.connection.id&&physicalClosure.at>=renderedAck.revocation_started_ms,'same actual Firefox physical closure follows the exact credential revocation');
    const before={draws:publicDraws,frames:videoFrames,samples:audioSamples},rowsAtClose=pcmLedger.rows.length;
    await globalThis.mixedCheckpoint('exact-revocation',{
     operation_id:spec.operationId,record_id:publicRelease.operation_record_id,target:prepared.connection.id,
     rtc_state:peer.connectionState,capture_closed:capture.closed,renderer_closed:renderer.diagnostics.closed,
     ...(resumed?{receipt:resumed,output_at_close:before}:{}),
    },opts().timeoutMs);
    // The sound tap posts each 20 ms row from the audio thread, so a row whose
    // samples began before this browser's own disconnect request can still be
    // delivered after the count at closure. Such a row is judged by when its
    // samples began, never by when it arrived: it must be the identified public
    // tone, begin before the disconnect request on the audio clock, and begin
    // within the 60 ms playout depth after the revocation started. Any other
    // row after closure fails.
    const lateRows=pcmLedger.rows.slice(rowsAtClose).filter(row=>row.owner===prepared.connection.id);
    const disconnect=(observer.report()?.lifetime?.events??[]).filter(event=>event.owner===prepared.connection.id&&event.kind==='source-disconnect-request'&&event.target==='all-outputs').at(-1);
    const begunBeforeClosure={playout_depth_ms:60,disconnect_context_s:disconnect?.context_time_seconds??null,
     rows:lateRows.map(row=>({context_begin_s:row.timestamp/1000000,delivered_ms:performance.timeOrigin+row.at,identified:row.usable===true&&row.duplicate===false}))};
    check(Number.isFinite(begunBeforeClosure.disconnect_context_s)&&begunBeforeClosure.rows.length<=3&&begunBeforeClosure.rows.every(row=>row.identified&&
     row.context_begin_s<begunBeforeClosure.disconnect_context_s&&row.delivered_ms-20<=renderedAck.revocation_started_ms+begunBeforeClosure.playout_depth_ms),
     'every row after closure began before the disconnect request and within the playout depth of the revocation');
    const afterClose={draws:publicDraws,frames:videoFrames,samples:audioSamples-960*begunBeforeClosure.rows.length};
    check(afterClose.draws===before.draws&&afterClose.frames===before.frames&&afterClose.samples===before.samples,'revoked physical owner emits no public output while disjoint Session advances');
    if(queuedReceipts)await globalThis.mixedRevokedOutputQuiet({operation_id:spec.operationId,record_id:publicRelease.operation_record_id,
     target:prepared.connection.id,before,after:afterClose,rows_begun_before_closure:begunBeforeClosure});
    revocationVerified=true;
   }
   if(spec.returnEndpoint) {
    // The current Firefox connection signs its own return command. The Rust
    // target learns only the original operation reference and verifies it.
    const operationId=spec.operationId+'-return',end=performance.now()+8000;
    const remaining=()=>{const timeoutMs=Math.floor(end-performance.now());check(timeoutMs>0,'original Firefox return deadline');return {timeoutMs};};
    const topology=(await session.refresh(remaining())).topologyRevision;
    const move=await prepared.connection.replaceDevice({retain:input.retained,target:{endpoint:spec.returnEndpoint},expectedTopologyRevision:topology,
     video:{publications:[{previous:'mixed-target-video',replacement:'representative-return-video-0'}],
      receivers:[{previous:'mixed-target-incoming',replacement:'representative-return-incoming-0'}]}},{...remaining(),operationId});
    const accepted=await move.status(remaining());
    check(accepted.recordId&&move.reference.operationId===operationId,'one signed Firefox return root');
    const original={operation_id:operationId,reference:move.referenceJson(),record:accepted.recordId,source:prepared.connection.id,retained:input.retained,
     endpoint:spec.returnEndpoint,conversation:input.conversation_id,session:input.session_id,topology,expires_at_ms:Date.now()+remaining().timeoutMs};
    await globalThis.mixedReturnCheckpoint('return-started',original,remaining().timeoutMs);
    // Rust has just proved private decode. Count only subsequent Firefox output.
    const previous={frames:videoFrames,samples:pcmLedger.availableSamples(prepared.connection.id)};
    while(videoFrames<previous.frames+3||pcmLedger.availableSamples(prepared.connection.id)<previous.samples+2880) {
     remaining();await new Promise(r=>setTimeout(r,5));
    }
    check(warmed.track.readyState==='live'&&warmed.transceiver.receiver.track===warmed.track&&peer.connectionState==='connected','old Firefox remains on original warmed receiver during Rust private decode');
    await globalThis.mixedReturnCheckpoint('return-overlap',{...original,frames:videoFrames-previous.frames,
     samples:pcmLedger.availableSamples(prepared.connection.id)-previous.samples},remaining().timeoutMs);
    const complete=await move.wait(remaining()),moved=complete.value;
    check(complete.snapshot.recordId===original.record&&moved.binding.generation===3&&moved.retired.length===1&&moved.retired[0]===original.source&&moved.retained.length===1&&moved.retained[0].id===original.retained,'return retained exact peer and retired exact Firefox owner');
    check((await prepared.connection.refresh(remaining())).state==='retired','old Firefox was retired only after the Rust target was ready');
    while(!(capture.closed===true&&peer.connectionState==='closed')){remaining();await new Promise(r=>setTimeout(r,5));}
    check(client.transport.physicalEpoch===originalEpoch,'exact Firefox RTC was retired while original signed WSS remains current');
    await globalThis.mixedReturnCheckpoint('return-finished',{...original,old_capture_closed:capture.closed,old_rtc_state:peer.connectionState,
     target:moved.connection.id,generation:moved.binding.generation,
     retired:moved.retired[0],retained:moved.retained[0].id},remaining().timeoutMs);
   }
   return {passed:true,...report};
  }catch(error){primary=error;await retainPcm('failure');throw error;}
  finally{
   if(spec.dropFirstRelease||spec.dropReceiverAck||spec.revokePendingAck||spec.receiverOverlap)globalThis.WebSocket=nativeSocket;
   if(timer)clearInterval(timer);
   try{capture?.close();}catch(e){failures.push(String(e.message));}
   try{renderer?.close();}catch(e){failures.push(String(e.message));}
   if(renderer){
    try{await renderer.retirement;}catch(error){failures.push(String(error.message));}
    try{await renderer.finished;}catch(error){
     const causal=physicalClosure?.error;
     const cause=causal?.kind??causal?.code;
     // The exact observed physical owner can surface its credential/transport
     // closure on finished. Unrelated media or cleanup errors still fail.
     const credentialClosure=(cause==='refused'&&[401,403].includes(causal?.problem?.code))||['authentication','unauthorized','forbidden'].includes(cause);
     const expected=((targetLost||serverStopping)&&['transport','transport-uncertain','closed','cancelled'].includes(error.kind))||revocationVerified&&((credentialClosure&&error.kind==='authentication')||
      (cause==='cancelled'&&error.kind==='cancelled')||
      (['transport','transport-uncertain','closed'].includes(cause)&&error.kind==='transport-uncertain'));
     if(!expected)failures.push(String(error.message));
    }
   }
   if(observer){try{await observer.close();}catch(e){failures.push(String(e.message));}}
   await retainPcm('closed');
   if(oscillator){try{oscillator.stop();oscillator.disconnect();}catch(e){failures.push(String(e.message));}}
   if(audio){try{await audio.close();}catch(e){failures.push(String(e.message));}}
   if(client){try{await client.close({timeoutMs:8000});}catch(e){if(!targetLost&&!(serverStopping&&['transport','transport-uncertain','closed','cancelled'].includes(e.kind)))failures.push(String(e.message));}}
   if(decoderHold){decoderHold.close();globalThis.WebSocket=nativeSocket;}
   BrowserClient.prototype.requestReplacementContinuation=continuation;BrowserRtcConnection.beginReplacement=begin;globalThis.RTCPeerConnection=NativePeer;HTMLVideoElement.prototype.requestVideoFrameCallback=nativeFrame;CanvasRenderingContext2D.prototype.drawImage=nativeDraw;
   decoded.clear();warmed=undefined;latest=undefined;frozenPublicMarker=undefined;publicMarkerGate=undefined;previousTexture=undefined;if(measurement){measurement.width=0;measurement.height=0;}if(publicCanvas){publicCanvas.width=0;publicCanvas.height=0;}if(!primary)check(peer?.connectionState==='closed'&&failures.length===0,'same native target closed after all local owners');
  }
 },spec);
}catch(error){failed=error;throw error;}
finally{if(stun){const stats=await stun.close();await emit('owned-stun',stats);}
 const cleanup=await closeOwnedBrowser({browser,context,assets,protocol:engine==='firefox'?'bidi':'cdp'});if(!failed&&cleanup.failures.length)throw new AggregateError(cleanup.failures.map(x=>Error(x.phase+': '+x.name)));}
await emit('browser-result',result);
