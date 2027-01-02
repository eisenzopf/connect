import {BrowserClient,BrowserEnrollmentKey,BrowserEnrollmentStore,BrowserSdkClient,browserOperationKinds,sdkId} from '/sdk/browser.js';
import {BrowserMediaRenderer} from '/sdk/browser_media_renderer.js';
import {BrowserRtcConnection} from '/sdk/browser_sdk_webrtc.js';
const assert=(v,m)=>{if(!v)throw Error(m);},sleep=ms=>new Promise(r=>setTimeout(r,ms));
const decode=s=>Uint8Array.from(atob(s.replaceAll('-','+').replaceAll('_','/')),v=>v.charCodeAt(0));
const one=first=>({first,rest:[]}),trace=[],decoded=new Map(),rtc=new Map();
// Who waits for the first audible decoded frame of a connection. The observer
// below wakes them; nothing here supplies or alters sound.
const listeners=[];
const audible=(ids,bound)=>new Promise(resolve=>{const left=new Set(ids),entry={left,done:()=>{clearTimeout(timer);resolve(left.size===0);}},timer=setTimeout(()=>{listeners.splice(listeners.indexOf(entry),1);resolve(false);},bound);if(left.size===0)entry.done();else listeners.push(entry);});
const originalBegin=BrowserClient.prototype.begin;
BrowserClient.prototype.begin=function(...args){trace.push({request:args[0],operation:args[2]?.operation_id});return originalBegin.apply(this,args);};
// Test observers inspect actual decoded PCM / the owned RTC receiver. They do
// not supply frames, mark readiness, alter routing, or complete any operation.
const originalAudio=BrowserMediaRenderer.prototype.audio;
BrowserMediaRenderer.prototype.audio=function(binding,frame){const values=new Float32Array(frame.numberOfFrames);frame.copyTo(values,{planeIndex:0,format:'f32-planar'});const list=decoded.get(binding.connectionId)??[];list.push({at:performance.now(),rms:Math.sqrt(values.reduce((n,v)=>n+v*v,0)/values.length)});if(list.length>1200)list.shift();decoded.set(binding.connectionId,list);if(list.at(-1).rms>0.01)for(const entry of [...listeners]){if(entry.left.delete(binding.connectionId)&&entry.left.size===0){listeners.splice(listeners.indexOf(entry),1);entry.done();}}return originalAudio.call(this,binding,frame);};
const originalRtc=BrowserRtcConnection.begin;
BrowserRtcConnection.begin=function(peer,input,...args){const begun=originalRtc.call(this,peer,input,...args);rtc.set(input.connectionId,begun.owner);return begun;};
async function post(path,value){const response=await fetch(path,{method:'POST',headers:{'Content-Type':'application/json'},credentials:'omit',body:JSON.stringify(value)});assert(response.ok,'bounded fixture approval');return response.json();}
globalThis.runBrowserFixture=async cfg=>{const reports=[],clients=[];try{
 const key=await crypto.subtle.importKey('raw',decode(cfg.server_public_raw),{name:'Ed25519'},true,['verify']),server={key,keyId:cfg.server_keyid,algorithm:'EdDSA',notBefore:cfg.server_not_before,expiresAt:cfg.server_expires_at};
 const identities=[cfg.identity_id,cfg.recipient_id,cfg.handoff_identity],vault=new BrowserEnrollmentStore('connect-handoff-browser'),profiles=[];
 const operations=['connection.end','connection.update','connection.offer','conversation.get','create','operation.get','session.accept','session.end','session.handoff','session.invite','session_get','stream.subscribe'];
 for(let actor=0;actor<3;actor++){
  const device='handoff-device-'+cfg.suffix+'-'+actor,byPath={};
  for(const transport of ['webtransport','wss-webrtc']){
   const name=cfg.suffix+'-'+actor+'-'+transport,key=await BrowserEnrollmentKey.generate('EdDSA'),now=Math.floor(Date.now()/1000);
   await vault.prepare(name,cfg.api_origin,{operation_id:'handoff-approve-'+name,completion_operation_id:'handoff-claim-'+name,identity_id:identities[actor],device:{id:device,kind:'browser',platform:'owned-Chrome'},key_id:'handoff-key-'+name,algorithm:key.algorithm,public_key:key.publicKey,transport,endpoint_address:location.origin+'/handoff-device/'+name,capabilities:['audio','control'],browser_origin:location.origin,operations,recipients:identities,credential_expires_at:now+300,challenge_expires_at:now+120},key);
   const offer=(await post('/handoff-approve',await vault.request(name))).result.Ok,session=await vault.acceptOffer(name,offer);await session.claim();await post('/typed-verify',{endpoint_id:offer.endpoint_id,operation_id:'handoff-verify-'+name});
   byPath[transport]={name,contact:{url:transport==='webtransport'?cfg.wt_url:cfg.wss_url,server,...(transport==='webtransport'?{serverCertificateHashes:[{algorithm:'sha-256',value:decode(cfg.certificate_sha256)}]}:{})}};
  }
  profiles.push({device,byPath});
 }
 for(const path of (cfg.wss_audio_probe?['wss-webrtc']:['webtransport','wss-webrtc'])){
  const current=[],resolutions=[],resources=[],observations=[];const suffix=cfg.suffix+'-'+path,options={timeoutMs:10000},mutation=name=>({...options,operationId:sdkId('handoff-'+name+'-'+suffix)});
  try{
   for(let actor=0;actor<3;actor++){const resolved=[],resolve=vault.resolveProfiles(profiles[actor].byPath);resolutions.push(resolved);const client=await BrowserSdkClient.connect({tenantId:'tnt_default',identityId:identities[actor],deviceId:profiles[actor].device,endpoints:{webtransport:path==='webtransport'?cfg.wt_url:cfg.unreachable_wt_url,'wss-webrtc':cfg.wss_url},timeoutMs:5000,attemptTimeoutMs:350,resolveEnrollment:context=>{resolved.push(context.transport);return resolve(context);}});current.push(client);clients.push(client);}
   assert(current.every(c=>c.transport.selectedTransport===path),'actual selected transport');assert(resolutions.every(v=>JSON.stringify(v)===JSON.stringify(path==='webtransport'?['webtransport']:['webtransport','wss-webrtc'])),'bounded transport-bound fallback');
   const [owner,remote,target]=current,create=await owner.conversations.create({policy:'persistent',participants:identities.slice(1).map(sdkId)},mutation('room')),room=(await create.wait(options)).value;
   const participants=await Promise.all(identities.map(value=>room.participants.byIdentity(sdkId(value),options)));
   const readers=[remote.incomingInvitations(options),target.incomingInvitations(options)];
   const invitation=await room.sessions.invite({sessionId:sdkId('handoff-session-'+suffix),to:participants.slice(1).map(p=>p.id),medium:'voice',intent:'synthetic',capabilities:{audio:['opus']}},mutation('invite')),session=(await invitation.wait(options)).value,sessions=[session];
   const accept=async i=>{const hint=(await readers[i].next()).value;assert(hint.session.id===session.id,'incoming handles resolve original invitation');const view=await hint.session.refresh(options),accepted=await hint.session.accept({capabilities:hint.capabilities,expectedTopologyRevision:view.topologyRevision},mutation('accept-'+i));await accepted.wait(options);sessions.push(hint.session);await readers[i].close();};
   await accept(0);
   const media=[];
   const join=async actor=>{
    const input={connectionId:sdkId('handoff-connection-'+actor+'-'+suffix),streams:one({id:sdkId('handoff-audio-'+actor+'-'+suffix),kind:'audio',direction:'sendrecv',codecs:one('opus')}),...(actor===2?{purpose:'handoff-preparation'}:{})};
    const offer=await sessions[actor].connections.offer(input,mutation('offer-'+actor));
    const connection=sessions[actor].connections.byId(input.connectionId),context=new AudioContext(),tone=context.createOscillator(),gain=context.createGain(),sink=context.createMediaStreamDestination();tone.frequency.value=[440,660,880][actor];gain.gain.value=0;tone.connect(gain);gain.connect(sink);tone.start();await context.resume();
    const capture=await connection.capture({audio:true,stream:sink.stream},options),completion=await offer.wait(options),renderer=await connection.render({audio:true},options);
    const item={connection,offer,completion,capture,renderer,context,tone,gain,stream:sink.stream};media.push(item);resources.push(item);
    if(path==='wss-webrtc'){const receiver=rtc.get(connection.id).peer.getReceivers().find(v=>v.track.kind==='audio'),source=context.createMediaStreamSource(new MediaStream([receiver.track])),analyser=context.createAnalyser(),mute=context.createGain();mute.gain.value=0;source.connect(analyser);analyser.connect(mute);mute.connect(context.destination);item.analyser=analyser;}
   };
   await join(0);await join(1);
   for(let actor=0;actor<2;actor++){
    const connection=media[actor].connection,operation=await connection.streams.subscribe({selectors:one({participant:participants[1-actor].id,kinds:one('audio')}),expectedStreamRevision:(await connection.refresh(options)).streamRevision},mutation('subscribe-'+actor));
    await operation.wait(options);
   }
   const probe=async(source,allowed,label)=>{
    media.forEach((v,i)=>v.gain.gain.value=i===source?0.2:0);await sleep(700);
    // The first sound of a route arrives some time after its subscription is
    // complete, and the time is not the same on every machine. For a receiver
    // that must hear, the window starts at its first audible decoded frame,
    // not at a fixed moment; one that stays silent for the whole bound fails
    // the count below as before. For a receiver that must NOT hear, the
    // silence is measured from here, so the wait itself is watched too. The
    // wait goes into the report: a slow first sound stays visible.
    const before=performance.now();if(path==='webtransport')await audible(allowed.map(i=>media[i].connection.id),options.timeoutMs);
    const since=performance.now(),max=[0,0,0],counts=[0,0,0],emittedBefore=path==='wss-webrtc'?await Promise.all(media.map(async v=>[...(await rtc.get(v.connection.id).peer.getStats()).values()].find(v=>v.type==='inbound-rtp'&&v.kind==='audio')?.jitterBufferEmittedCount??0)):undefined;
    if(path==='wss-webrtc'){for(let n=0;n<50;n++){await sleep(10);media.forEach((v,i)=>{const data=new Float32Array(2048);v.analyser.getFloatTimeDomainData(data);max[i]=Math.max(max[i],Math.sqrt(data.reduce((sum,v)=>sum+v*v,0)/data.length));counts[i]++;});}}else await sleep(500);
    if(path==='webtransport')media.forEach((v,i)=>{const frames=(decoded.get(v.connection.id)??[]).filter(v=>v.at>=(allowed.includes(i)?since:before));max[i]=Math.max(0,...frames.map(v=>v.rms));counts[i]=frames.length;});
    if(path==='wss-webrtc')for(let i=0;i<media.length;i++){const after=[...(await rtc.get(media[i].connection.id).peer.getStats()).values()].find(v=>v.type==='inbound-rtp'&&v.kind==='audio')?.jitterBufferEmittedCount??0;counts[i]=Math.floor((after-emittedBefore[i])/960);}
    const observation={label,source,allowed,max,counts,...(path==='webtransport'?{first_sound_wait_ms:Math.round(since-before)}:{}),...(path==='wss-webrtc'?{rtc:await Promise.all(media.map(async v=>({context:v.context.state,captureClosed:v.capture.closed,render:v.renderer.diagnostics,negotiated:rtc.get(v.connection.id).peer.remoteDescription.sdp.split('\r\n').filter(line=>/^a=(rtpmap|fmtp):/.test(line)),tracks:rtc.get(v.connection.id).peer.getTransceivers().map(t=>({sent:t.sender.track?.readyState,received:t.receiver.track.readyState,muted:t.receiver.track.muted})),stats:[...(await rtc.get(v.connection.id).peer.getStats()).values()].filter(x=>['inbound-rtp','outbound-rtp','media-source','codec'].includes(x.type)).map(x=>({type:x.type,kind:x.kind,packetsSent:x.packetsSent,packetsReceived:x.packetsReceived,totalAudioEnergy:x.totalAudioEnergy,audioLevel:x.audioLevel,totalSamplesReceived:x.totalSamplesReceived,codecId:x.codecId,payloadType:x.payloadType,mimeType:x.mimeType,clockRate:x.clockRate,bytesReceived:x.bytesReceived,packetsDiscarded:x.packetsDiscarded,concealedSamples:x.concealedSamples,jitterBufferEmittedCount:x.jitterBufferEmittedCount,jitter:x.jitter,totalSamplesDuration:x.totalSamplesDuration,decoderImplementation:x.decoderImplementation}))}))) }:{})};observations.push(observation);trace.push({media_probe:observation,path});for(let i=0;i<3;i++){if(allowed.includes(i))assert(max[i]>0.01&&counts[i]>=10,label+' decoded receiver '+i+' '+JSON.stringify(observation));else assert(max[i]<0.003,label+' forbidden receiver '+i+' '+JSON.stringify(observation));}
    media[source].gain.gain.value=0;
   };
   if(cfg.wss_audio_probe){
    await accept(1);await probe(0,[1],'fallback-owner');await probe(1,[0],'fallback-remote');media[1].renderer.pause();assert(media[1].renderer.diagnostics.paused,'fallback renderer pauses');await media[1].renderer.resume();assert(!media[1].renderer.diagnostics.paused,'fallback renderer resumes');await probe(0,[1],'fallback-after-renderer-resume');
    const end=await session.end({reasonCode:200,reason:'Owned fallback complete',expectedTopologyRevision:(await session.refresh(options)).topologyRevision},mutation('end'));await end.wait(options);
    reports.push({path,resolutions,observations,decodedPublicAudio:true});continue;
   }
   // A role change needs an active call: the two people hear each other before
   // the third accepts, who has no public audio until the handoff.
   await probe(0,[1],'activation-owner');await probe(1,[0],'activation-remote');assert((await session.refresh(options)).state==='active','decoded audio both ways activates the Session');
   await accept(1);await join(2);
   for(const [receiver,source,label] of [[0,2,'public-to-prepared'],[2,0,'prepared-to-public']]){
    const connection=media[receiver].connection;let operation,refusal;
    try{operation=await connection.streams.subscribe({selectors:one({participant:participants[source].id,kinds:one('audio')}),expectedStreamRevision:(await connection.refresh(options)).streamRevision},mutation(label));await operation.wait(options);}catch(error){refusal=error;}
    const status=operation?await operation.status(options):undefined;trace.push({preparation_subscription:label,path,kind:refusal?.kind,certainty:refusal?.certainty,status});
    assert(refusal?.kind==='application'&&refusal.certainty==='recorded'&&status?.state==='failed'&&status.problem?.code==='forbidden','preparation subscription is refused before audience change '+label+' '+JSON.stringify({kind:refusal?.kind,certainty:refusal?.certainty,status}));
   }
   await probe(0,[1],'public-owner');await probe(1,[0],'public-remote');await probe(2,[],'prepared-target-isolated');
   if(cfg.privacy_probe){const end=await sessions[1].end({reasonCode:200,reason:'Owned privacy rehearsal complete',expectedTopologyRevision:(await sessions[1].refresh(options)).topologyRevision},mutation('end'));await end.wait(options);reports.push({path,resolutions,observations,preparedSubscriptionsRefused:true,publicAudioContinues:true});continue;}
   const input={via:media[0].connection.id,from:participants[0].id,to:participants[2].id,retain:media[1].connection.id,candidate:media[2].connection.id,outgoing:'leave',role:{scope:'session'},expectedTopologyRevision:(await session.refresh(options)).topologyRevision,policyRef:media[2].completion.snapshot.recordId};
   assert(typeof input.policyRef==='string','consenting target supplies actual original offer receipt');
   {const wrong={...input,policyRef:media[0].completion.snapshot.recordId},badKey=mutation('wrong-policy');sessionStorage.setItem('handoff-wrong-policy-intent',JSON.stringify({input:wrong,mutation:badKey}));const operation=await session.handoff(wrong,badKey);sessionStorage.setItem('handoff-wrong-policy-reference',JSON.stringify(operation.referenceJson()));let refused;try{await operation.wait(options);}catch(error){refused=error;}const failed=await operation.status(options);assert(refused?.kind==='application'&&refused.certainty==='recorded'&&failed.state==='failed'&&failed.problem?.code==='forbidden'&&failed.problem?.source==='native-handoff','copied source offer cannot authorize the target');const original=await owner.operations.restore(JSON.parse(sessionStorage.getItem('handoff-wrong-policy-reference')),browserOperationKinds.session_handoff).status(options);assert(original.recordId===failed.recordId&&original.state==='failed','failed original is recovered without resubmission');assert((await session.refresh(options)).topologyRevision===input.expectedTopologyRevision,'refused policy never switches topology');await probe(0,[1],'refused-policy-preserves-public-audio');}
   const descriptors=async connection=>Promise.all((await connection.streams.list(options)).map(stream=>stream.refresh(options)));
   const beforeDescriptors=await Promise.all(media.map(v=>descriptors(v.connection)));assert(beforeDescriptors.every(v=>v.length===1),'each prepared/public audio Connection has its actual descriptor before handoff');
   const beforeHandoff=await Promise.all(media.map(v=>v.connection.refresh(options)));
   const key=mutation('switch');sessionStorage.setItem('handoff-intent-'+path,JSON.stringify({input,mutation:key}));const handoff=await session.handoff(input,key);sessionStorage.setItem('handoff-reference-'+path,JSON.stringify(handoff.referenceJson()));let completed;try{completed=await handoff.wait(options);}catch(error){try{trace.push({handoff_status:await handoff.status(options),observations});}catch(statusError){trace.push({handoff_status_error:{kind:statusError.kind,certainty:statusError.certainty,message:statusError.message},observations});}throw error;}
   assert(completed.value.admitted.some(v=>v.id===media[2].connection.id)&&completed.value.retained.some(v=>v.id===media[1].connection.id)&&completed.value.retired.includes(media[0].connection.id),'captured handoff topology');
   {const until=Date.now()+10000;while(!media[0].capture.closed&&Date.now()<until)await sleep(20);}
   assert(media[0].capture.closed&&media[0].stream.getTracks().every(t=>t.readyState==='ended'),'outgoing physical capture retired');await media[0].renderer.finished;
   await probe(2,[1],'handoff-target-to-remote');await probe(1,[2],'handoff-remote-to-target');
   const afterHandoff=await Promise.all(media.slice(1).map(v=>v.connection.refresh(options)));for(let n=0;n<2;n++){assert(afterHandoff[n].generation===beforeHandoff[n+1].generation&&afterHandoff[n].streamRevision>beforeHandoff[n+1].streamRevision,'server records the committed audience revision for the same physical generation');}
   const observer=sessions[2].connections.byId(media[1].connection.id),observed=await observer.refresh(options);assert(observed.streamRevision===afterHandoff[0].streamRevision,'foreign owner observes the same committed revision');let captureRefused;try{await observer.capture({audio:true},options);}catch(error){captureRefused=error;}assert(captureRefused?.kind==='receipt-unavailable','server revision does not mint foreign capture');
   const descriptorContinuity=[];for(const actor of [1,2]){const before=beforeDescriptors[actor],after=await descriptors(media[actor].connection);assert(after.length===before.length&&after.every(v=>before.some(old=>old.id===v.id&&old.connectionId===v.connectionId&&old.medium===v.medium)),'route commit preserves the same observed logical Streams');if(actor===1)assert(after[0].resourceRevision===before[0].resourceRevision,'route-only receiver revision changes no Stream resource observation');else assert(after[0].state==='active'&&after[0].resourceRevision>before[0].resourceRevision,'admitted target descriptor reflects the captured actual gate');descriptorContinuity.push({actor,id:after[0].id,beforeResourceRevision:before[0].resourceRevision,afterResourceRevision:after[0].resourceRevision,state:after[0].state});}
   let lastGateResourceRevision=descriptorContinuity.find(v=>v.actor===2).afterResourceRevision;const gateResourceRevisions=[];
   const gateRevisions=[];for(const action of ['mute','unmute']){const revision=(await media[2].connection.refresh(options)).streamRevision,operation=await media[2].connection.update({action,streams:one(sdkId('handoff-audio-2-'+suffix))},revision,mutation('post-'+action)),receipt=(await operation.wait(options)).value;assert(receipt.streamRevision===revision+1&&receipt.outcome.kind==='gates'&&receipt.outcome.action===action,'original post-handoff control result advances exactly once');gateRevisions.push(receipt.streamRevision);const descriptor=await media[2].connection.streams.byId(sdkId('handoff-audio-2-'+suffix)).refresh(options),captured=receipt.outcome.streams.find(v=>v.parameters.id===descriptor.id);assert(captured&&descriptor.state===captured.state&&descriptor.resourceRevision>lastGateResourceRevision,'gate descriptor follows the captured original state with a distinct resource version');lastGateResourceRevision=descriptor.resourceRevision;gateResourceRevisions.push(descriptor.resourceRevision);await probe(2,action==='mute'?[]:[1],'post-handoff-'+action);assert(!media[1].capture.closed&&!media[2].capture.closed,'post-handoff gates retain both physical owners');}
   await probe(1,[2],'post-controls-remote-to-target');
   const restored=owner.operations.restore(JSON.parse(sessionStorage.getItem('handoff-reference-'+path)),browserOperationKinds.session_handoff),recovered=await restored.wait(options);assert(recovered.snapshot.recordId===completed.snapshot.recordId&&recovered.value.topologyRevision===completed.value.topologyRevision,'original handoff status recovery');let refused;try{await recovered.value.admitted[0].capture({audio:true},options);}catch(error){refused=error;}assert(refused?.kind==='receipt-unavailable','historical handoff result cannot mint capture');
   const end=await sessions[1].end({reasonCode:200,reason:'Owned rehearsal complete',expectedTopologyRevision:(await sessions[1].refresh(options)).topologyRevision},mutation('end'));await end.wait(options);
   reports.push({path,resolutions,observations,recordId:completed.snapshot.recordId,operationId:key.operationId,topologyRevision:completed.value.topologyRevision,recoveredOriginal:true,outgoingCaptureRetired:true,postHandoffRevisions:afterHandoff.map(v=>v.streamRevision),postControlRevisions:gateRevisions,gateResourceRevisions,descriptorContinuity,foreignCaptureRefused:true});
  }finally{for(const item of resources){item.renderer.close();item.capture.close();item.tone.stop();await item.context.close();}for(const client of current)await client.close({timeoutMs:5000});}
 }
 const mutations=trace.filter(v=>v.operation&&['conversation.create','session.invite','session.accept','connection.offer','connection.update','stream.subscribe','session.handoff','session.end'].includes(v.request));assert(mutations.length===(cfg.wss_audio_probe?9:cfg.privacy_probe?24:32)&&new Set(mutations.map(v=>v.operation)).size===mutations.length,'exactly one original per mutation, status recovery submits none');return {passed:true,reports,original_mutations:mutations.length,trace};
}catch(error){return {passed:false,error:{name:error.name,kind:error.kind,certainty:error.certainty,message:error.message,stack:error.stack,problem:error.problem},reports,trace};}finally{for(const client of clients)await client.close({timeoutMs:5000}).catch(()=>{});}};
