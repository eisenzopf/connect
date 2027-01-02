// Controlled original native APIs + real constructor/signaling/readiness/render.
// No browser/Core/F/wire qualification is claimed by these component controls.
import {OperationWatch} from '../typescript/dist/operation_watch.js';
import {mock,test} from 'node:test';
import assert from 'node:assert/strict';
import {BrowserRtcConnection} from '../typescript/dist/browser_sdk_webrtc.js';
import {BrowserClient} from '../typescript/dist/browser_client.js';
import {fixture as signedControl} from './fixtures/browser_control_peer.mjs';
import {WebRtcReceiveReservationIntentOwner} from '../typescript/dist/browser_webrtc_receive_reservation.js';
import {BrowserWebRtcPublicVideoLifecycle} from '../typescript/dist/browser_webrtc_public_video_lifecycle.js';
import {BrowserDeadline} from '../typescript/dist/browser_deadline.js';
import {ConnectError} from '../typescript/dist/errors.js';
import {canonicalJson} from '../typescript/dist/uctp_json.js';
import {envelope} from '../typescript/dist/uctp_wire.js';
import {WEBRTC_BRIDGE_OPT_IN} from '../typescript/dist/browser_webrtc_public_video_bridge.js';

const tick=()=>new Promise(resolve=>setImmediate(resolve));
const deferred=()=>{let resolve,reject;const promise=new Promise((yes,no)=>{resolve=yes;reject=no;});return{promise,resolve,reject};};
const root={recordId:'record',operationId:'move',conversationId:'room',sessionId:'session',sourceConnectionId:'old',retainedConnectionId:'retained',targetConnectionId:'target',endpointId:'endpoint',deviceId:'device'};
const scope={recordId:'record',operationId:'move',targetConnectionId:'target',audioStreamId:'audio',previewStreamId:'camera-a',publicStreamId:'public-b'};
const intent={profile:'connect/webrtc-public-video-reservation/1',phase:'intent',reservation_id:'reservation',nonce:'reservation-nonce',preview_stream_id:'camera-a',preview_role:'receive',public_stream_id:'public-b'};
const binding={stream_id:'public-b',preview_stream_id:'camera-a',mid:'2',stream_generation:1,physical_writer_incarnation:'writer',connection_generation:1,primary_ssrc:44,payload_type:96,clock_rate_hz:90000,codec:'vp8'};
const sdp=answer=>['v=0','o=- 1 1 IN IP4 127.0.0.1','s=original reserved B','c=IN IP4 127.0.0.1','t=0 0',
    'm=audio 9 UDP/TLS/RTP/SAVPF 111','a=mid:0','a=sendrecv','a=rtpmap:111 opus/48000/2',
    'm=video 9 UDP/TLS/RTP/SAVPF 96','a=mid:1','a=sendrecv','a=rtpmap:96 VP8/90000',
    'm=video 9 UDP/TLS/RTP/SAVPF 96','a=mid:2',answer?'a=sendonly':'a=recvonly','a=rtpmap:96 VP8/90000',''].join('\r\n');

async function scenario(run,options={}){
    const saved=new Map(),peers=[],workers=[],elements=[],contexts=[],worklets=[],closeListeners=new Set(),eventListeners=new Set();
    const privateSink=deferred(),publicSink=deferred(),privateSeen=deferred(),publicAttempt=deferred(),publicCaptured=deferred(),decodedObserved=deferred(),receiverStarted=deferred();
    const originalAbort=new AbortController(),heldPublicReply=deferred();
    let now=10,revision=0,phaseName,committed=false,privateFrames=1,privateBFrames=0,publicFrames=0,statusState,
        phaseChange=options.phaseChange,publicCalls=0,privateCalls=0,statusCalls=0,wholeQueries=0,receiverQueries=0,blockedStats;
    const requests=[],canvasDraws=[],stages=[],privatePaints=[],readbacks=[],canvasReady=deferred();
    const previewStages=[],previewPaints=[],previewReadbacks=[];
    let contextLost=false;
    const canvas={getContext(type){
        assert.equal(type,'2d');
        canvasReady.resolve();
        return {isContextLost:()=>contextLost,drawImage(source,...args){
            assert.deepEqual(args,[0,0,640,360]);
            options.publicDraw?.();
            if(options.loseContext)contextLost=true;
            canvasDraws.push(source);
        }};
    }};
    function privateSurface(){
        const preview=privateCalls===0,paints=preview?previewPaints:privatePaints;
        const surface={width:0,height:0,isConnected:false,getContext(kind){
            assert.equal(kind,'2d');
            if(!preview&&options.noStage)return null;
            return {drawImage(source,...args){
                assert.deepEqual([surface.width,surface.height],[640,360]);
                assert.deepEqual(args,[0,0,640,360]);
                assert.equal(phaseName,preview?'negotiated-never-fed':'cut-bound-post-f');
                assert.deepEqual(source.srcObject.getVideoTracks(),[peers[0].transceivers[preview?1:2].receiver.track]);
                if(!preview)options.stagingDraw?.();
                paints.push({source,presented:source.presented});
            },getImageData(...args){
                assert.deepEqual(args,[320,180,1,1]);
                assert.equal(paints.length,1);
                (preview?previewReadbacks:readbacks).push(paints[0].presented);
                return {data:new Uint8ClampedArray([0,0,0,!preview&&options.transparent?0:255])};
            }};
        }};
        (preview?previewStages:stages).push(surface);return surface;
    }
    const selectedBinding={...binding,physical_writer_incarnation:options.physicalWriter??'a'.repeat(32)};
    const bridgeSeen=deferred(),keyframesPolled=deferred(),keyframeReads=[];let bridgeFeeding=false,bridgeMarker,bridgeCalls=0;
    let keyframes=options.noPreCutKeyframes?undefined:[12000];
    const bridgeSnapshot=()=>({opt_in:{...WEBRTC_BRIDGE_OPT_IN},feeding:bridgeFeeding?{profile:WEBRTC_BRIDGE_OPT_IN.profile,phase:'feeding',reservation_id:intent.reservation_id,operation_record_id:root.recordId,operation_id:root.operationId,target_connection_id:root.targetConnectionId,target_generation:2,binding:{...selectedBinding},bridge_readiness:{nonce:'bridge-nonce',expires_at:Math.floor(Date.now()/1000)+5,decoder_startup:'fresh-b-receiver-precut-keyframe'}}:null,decoded_ready:bridgeMarker??null});
    // Immutable original Store challenge, never renewed on a metadata read.
    const bridgeExpiry=Math.floor(Date.now()/1000)+5;
    const witness=profile=>({profile,operation_record_id:'record',operation_id:'move',reservation_id:'reservation',source_connection_id:'old',target_connection_id:'target',stream_id:'public-b',stream_generation:1,connection_generation:1,target_generation:2,source_cut_id:'cut',original_frame:{realm:'b'.repeat(32),ordinal:'8',last_old_ordinal:'7'},floor:{carrier:'webrtc-rtp',physical_writer_incarnation:selectedBinding.physical_writer_incarnation,primary_ssrc:44,first_public_rtp_timestamp:options.releaseTimestamp??(options.bridge?21000:15000)}});
    const publicationPayload=()=>({streams:[{strm_id:'public-b',kind:'video',codec:{name:'vp8',params:{sample_rate:90000,channels:1,payload_type:96}},direction:'recvonly',stream_local_id:3}],receiver_video_release:witness('connect-receiver-video-release-v1')});
    class Track{constructor(kind,index){this.kind=kind;this.id=`original-${index}`;this.readyState='live';this.stops=0;}stop(){this.stops++;this.readyState='ended';}}
    class Stream{constructor(tracks){this.tracks=tracks;}getTracks(){return this.tracks;}getAudioTracks(){return this.tracks.filter(t=>t.kind==='audio');}getVideoTracks(){return this.tracks.filter(t=>t.kind==='video');}}
    const receiverReport=()=>new Map([
        ['vp8',{id:'vp8',type:'codec',mimeType:'video/VP8',payloadType:selectedBinding.payload_type,clockRate:90000}],
        ['b',{id:'b',type:'inbound-rtp',kind:'video',mid:'2',trackIdentifier:'original-2',codecId:'vp8',ssrc:selectedBinding.primary_ssrc,framesDecoded:publicFrames,keyFramesDecoded:options.omitBridgeKeys?undefined:(publicFrames>0?1:0)}],
    ]);
    class Peer extends EventTarget{
        connectionState='new';iceConnectionState='new';iceGatheringState='complete';signalingState='stable';localDescription=null;remoteDescription=null;transceivers=[];closes=0;
        constructor(configuration){super();this.configuration=configuration;peers.push(this);}
        getConfiguration(){return this.configuration??{};}
        addTransceiver(kind,settings){const index=this.transceivers.length,track=new Track(kind,index);
            const tx={mid:null,direction:settings.direction,currentDirection:null,
                sender:{track:null,transform:null,getParameters:()=>({encodings:settings.sendEncodings??[]}),async setParameters(){},async replaceTrack(track){this.track=track;}},
                receiver:{track,jitterBufferTarget:0,getStats:()=>{receiverQueries++;receiverStarted.resolve();if(bridgeMarker&&phaseName==='cut-bound-post-f')bridgeSeen.resolve();return blockedStats?.promise??Promise.resolve(receiverReport());}},setCodecPreferences(){}};
            this.transceivers.push(tx);return tx;}
        getTransceivers(){return this.transceivers;}getReceivers(){return this.transceivers.map(tx=>tx.receiver);}
        async createOffer(){return{type:'offer',sdp:sdp(false)};}
        async setLocalDescription(value){this.localDescription=value;this.signalingState='have-local-offer';}
        async setRemoteDescription(value){this.remoteDescription=value;this.signalingState='stable';
            for(const[index,tx]of this.transceivers.entries()){tx.mid=String(index);tx.currentDirection=tx.direction;this.ontrack?.({transceiver:tx,receiver:tx.receiver,track:tx.receiver.track});}
            this.connectionState=this.iceConnectionState='connected';this.dispatchEvent(new Event('connectionstatechange'));}
        async getStats(){wholeQueries++;return new Map([
            ['audio',{type:'inbound-rtp',kind:'audio',mid:'0',trackIdentifier:options.omitTrackIdentifiers?undefined:'original-0',totalSamplesReceived:1920,concealedSamples:0}],
            ['a',{type:'inbound-rtp',kind:'video',mid:'1',trackIdentifier:options.omitTrackIdentifiers?undefined:'original-1',framesDecoded:privateFrames,keyFramesDecoded:privateFrames>0?1:0}],
            ['b',{type:'inbound-rtp',kind:'video',mid:'2',trackIdentifier:options.omitTrackIdentifiers?undefined:'original-2',framesDecoded:options.bridge?publicFrames:privateBFrames,keyFramesDecoded:(options.bridge?publicFrames:privateBFrames)>0?1:0,packetsReceived:options.bridge?publicFrames:privateBFrames}],
        ]);}
        close(){this.closes++;this.connectionState='closed';this.dispatchEvent(new Event('connectionstatechange'));}
    }
    class Node{gain={value:1};connect(){}disconnect(){this.disconnected=true;}}
    class Context extends EventTarget{sampleRate=48000;state='running';destination={};audioWorklet={async addModule(){}};closes=0;
        constructor(){super();contexts.push(this);}createMediaStreamSource(){const node=new Node();node.context=this;return node;}createGain(){return new Node();}
        async resume(){this.state='running';}async suspend(){this.state='suspended';}async close(){this.closes++;this.state='closed';}}
    class Worklet extends Node{port={onmessage:null,postMessage(){},close(){this.closed=true;}};constructor(){super();worklets.push(this);}}
    class Worker{constructor(){workers.push(this);}terminate(){this.terminated=true;}}
    let nextCallback=0;
    class Element{constructor(kind){this.kind=kind;this.srcObject=null;this.muted=false;this.readyState=2;this.videoWidth=640;this.videoHeight=360;this.callbacks=new Map();this.presented=0;this.pauses=0;elements.push(this);}
        play(){this.paused=false;if(options.bridgePlayPending&&this.srcObject?.getVideoTracks()[0]?.id==='original-2'){this.firstPlay??=deferred();this.firstPlayPending??=true;return this.firstPlay.promise;}return this.rejectPlay?Promise.reject(Error('controlled original play rejection')):Promise.resolve();}
        pause(){this.paused=true;this.pauses++;if(this.firstPlayPending){this.firstPlayPending=false;this.firstPlay.reject(new DOMException('Original media play stopped','AbortError'));}}
        requestVideoFrameCallback(fn){const id=++nextCallback;this.callbacks.set(id,fn);
            const idTrack=this.srcObject?.getVideoTracks()[0]?.id;
            if(idTrack==='original-1')privateSink.resolve(this);if(idTrack==='original-2')publicSink.resolve(this);return id;}
        cancelVideoFrameCallback(id){this.callbacks.delete(id);}}
    const document=Object.assign(new EventTarget(),{visibilityState:'visible',createElement:kind=>kind==='canvas'?privateSurface():new Element(kind)});
    const values={RTCPeerConnection:Peer,RTCRtpSender:{getCapabilities:kind=>({codecs:[{mimeType:kind==='audio'?'audio/opus':'video/VP8',clockRate:kind==='audio'?48000:90000,channels:kind==='audio'?2:0}]})},RTCRtpScriptTransform:class{},Worker,MediaStream:Stream,AudioContext:Context,AudioWorkletNode:Worklet,document,performance:{now:()=>now,timeOrigin:1794700000000}};
    const phase=()=>({profile:'connect/webrtc-public-video-phase/1',phase:phaseName,reservation_id:intent.reservation_id,
        operation_record_id:root.recordId,operation_id:root.operationId,target_connection_id:root.targetConnectionId,target_generation:2,binding:{...selectedBinding},
        ...(phaseName!=='negotiated-never-fed'?{source_cut_id:'cut',public_readiness:{nonce:'public-nonce',decoder_startup:'fresh-receiver-first-decoded-frame'}}:{})});
    const receipt=()=>{const ready={stream_revision:4,streams:['audio','camera-a','public-b'],participant_revision:2};return{activation_state:'ready',connection_id:'target',replaces:'old',generation:2,endpoint_id:'endpoint',device_id:'device',retained_connection_ids:['retained'],admitted_connection_ids:['target'],retired_connection_ids:['old'],readiness:ready,physical_readiness:{...ready}};};
    const record=(connection,state)=>{const observed=phaseName?(phaseChange?phaseChange(phase()):phase()):undefined;const payload={operation_id:'move',record_id:'record',command_type:'connection.replace',revision:options.sameRevision?1:++revision,state,native_replacement_prepared:true,
        ...(state==='preparing'?{webrtc_video_receive_reservation:{...intent}}:{}),
        ...(observed!==undefined?{webrtc_public_video_phase:observed}:{}),
        ...(options.bridge?{webrtc_public_video_bridge:(()=>{const v=bridgeSnapshot();if(v.feeding)v.feeding.bridge_readiness.expires_at=bridgeExpiry;return v;})()}:{}),
        ...(options.bridge&&bridgeFeeding&&phaseName==='negotiated-never-fed'&&state==='preparing'&&keyframes!==undefined?{receiver_video_pre_cut_keyframes:options.preCutKeysChange?options.preCutKeysChange(keyframes,phaseName):keyframes}:{}),
        ...(options.crossPhaseKeys&&phaseName==='cut-bound-post-f'?{receiver_video_pre_cut_keyframes:[12000]}:{}),
        ...(options.bridge&&phaseName==='cut-bound-post-f'?{receiver_video_post_cut:witness('connect-receiver-video-post-cut-v1')}:{ }),
        ...(options.bridge&&phaseName==='decoded-ready'&&options.decodedWitnessChange?{receiver_video_post_cut:options.decodedWitnessChange(witness('connect-receiver-video-post-cut-v1'))}:{ }),
        ...(state==='completed'&&!options.missingRelease?{receiver_video_release:options.releaseChange?options.releaseChange(witness('connect-receiver-video-release-v1')):witness('connect-receiver-video-release-v1')}:{ }),
        ...(state==='completed'?{result:options.resultChange?.(receipt())??receipt()}:{}),
    };
        if(state==='completed')options.completedChange?.(payload);
        return envelope('operation.updated',payload,{cid:'room',sid:'session',connid:connection,operation_id:'move'});};
    const watches=new Set();
    const client={closed:false,watchOperation(){const watch=new OperationWatch(()=>watches.delete(watch));watches.add(watch);return watch;},controlTransport:'websocket',deviceId:'device',onClose(fn){closeListeners.add(fn);return()=>closeListeners.delete(fn);},onEvent(fn){
            eventListeners.add(fn);
            if(options.queuedPublication&&phaseName==='negotiated-never-fed')fn(envelope('connection.ready',{receiver_video_release:witness('connect-receiver-video-release-v1')},{cid:'room',sid:'session',connid:'target',operation_id:'move'}));
            return()=>eventListeners.delete(fn);
        },
        async requestReplacementContinuation(type,body,sentScope){requests.push({type,body:structuredClone(body),scope:structuredClone(sentScope)});
            if(type==='operation.get'){statusCalls++;const lost=options.loseRead?.({bridgeFeeding,keyframes});if(lost)throw lost;if(bridgeFeeding&&!bridgeMarker){keyframesPolled.resolve();for(const read of keyframeReads.splice(0))read.resolve();}if(phaseName==='decoded-ready')decodedObserved.resolve();return[record('old',committed?'completed':statusState??'preparing')];}
            assert.equal(type,'connection.offer');const marker=body.replacement_preparation;
            const refusal=options.refuseReady?.(marker.profile);if(refusal)throw refusal;
            if(marker.profile==='connect-replacement-preparation-v1')return[record('target','preparing')];
            if(marker.profile==='connect-replacement-media-v1'){
                phaseName='negotiated-never-fed';return[envelope('connection.answer',{substrate:'websocket+webrtc',substrate_setup:{kind:'websocket+webrtc',sdp:sdp(true)},capabilities:{},
                    streams_answered:[{id:'audio',kind:'audio',direction:'sendrecv',codec:'opus'},{id:'camera-a',kind:'video',direction:'sendrecv',codec:'vp8'},{id:'public-b',kind:'video',direction:'sendonly',codec:'vp8'}],
                    replacement_preparation:{profile:'connect-replacement-media-v1',operation_record_id:'record',readiness:{nonce:'private-nonce',source_generation:1,target_generation:2,stream_revision:2}},
                },{cid:'room',sid:'session',connid:'target',operation_id:'move'})];}
            if(marker.profile==='connect-replacement-ready-v1'){
                privateCalls++;assert.equal(marker.readiness.audio.stream_id,'audio');assert.equal(marker.readiness.video.stream_id,'camera-a');
                assert.equal(marker.readiness.video.painted_frames,1);
                assert.equal(previewStages.length,1);
                assert.equal(previewStages[0].width,0);
                assert.deepEqual(previewReadbacks,[1]);
                if(options.bridge){assert.deepEqual({...body.webrtc_public_video_bridge_opt_in},WEBRTC_BRIDGE_OPT_IN);bridgeFeeding=true;}else phaseName='cut-bound-post-f';privateSeen.resolve();return[record('target','preparing')];}
            if(marker.profile==='connect-replacement-public-video-bridge-ready-v1'){bridgeCalls++;bridgeMarker=structuredClone(marker);assert.equal(marker.bridge_readiness.decoded_rtp_timestamp,options.expectedBridgeTimestamp??12000);phaseName='cut-bound-post-f';return[record('target','preparing')];}
            assert.equal(marker.profile,'connect-replacement-public-video-ready-v1');
            assert.equal(privatePaints.length,1);
            assert.deepEqual(readbacks,[privatePaints[0].presented]);
            assert.equal(stages[0].width,0);
            assert.equal(marker.public_video_readiness.painted_frames,1);
            assert.ok(marker.public_video_readiness.decoded_frames>=1);
            publicCalls++;publicAttempt.resolve();
            if(options.public503&&publicCalls===1)throw new ConnectError('refused','controlled preeffect storage refusal',{code:503,category:'storage',reason:'storage_unavailable'});
            phaseName='decoded-ready';publicCaptured.resolve();
            if(options.holdPublicReply)await heldPublicReply.promise;
            if(options.lostPublicReply)throw new ConnectError('transport','controlled original reply loss');
            return[record('target','preparing')];
        },
    };
    // The signed cases use the same BrowserClient for release delivery, replacement
    // ownership and idle queueing. Only the offer/status replies use the controlled fixture.
    const control=options.publicationClient??client;
    const continuation=options.publicationClient&&mock.method(control,'requestReplacementContinuation',client.requestReplacementContinuation);
    let begun,workError;
    for(const[name,value]of Object.entries(values)){saved.set(name,Object.getOwnPropertyDescriptor(globalThis,name));Object.defineProperty(globalThis,name,{configurable:true,writable:true,value});}
    try{
        const owner=new WebRtcReceiveReservationIntentOwner(scope),selected=owner.observe(intent,root),reservation={owner,intent:selected};
        begun=BrowserRtcConnection.beginReplacement(control,{conversationId:'room',sessionId:'session',connectionId:'target',operationId:'move',audio:'audio',video:'camera-a',receiveVideo:'public-b'},'participant',{},root,{timeoutMs:1000,signal:originalAbort.signal},reservation);
        const wait=promise=>Promise.race([promise,begun.completed.then(()=>{throw Error('completed before requested fixture stage');})]);
        const frame=(element,extra={})=>{if(element.firstPlayPending){element.firstPlayPending=false;element.firstPlay.resolve();}now++;const callbacks=[...element.callbacks.values()];element.callbacks.clear();assert(callbacks.length>0);element.presented++;for(const callback of callbacks)callback(now,{width:640,height:360,mediaTime:element.presented/30,presentedFrames:element.presented,presentationTime:now,rtpTimestamp:9000+element.presented*3000,...extra});};
        await run({begun,client,reservation,peers,elements,contexts,worklets,requests,canvasDraws,privatePaints,stages,wait,frame,
            async privateInput(beforePump){const element=await wait(privateSink.promise);beforePump?.();worklets[0].port.onmessage({data:{epoch:0,timestampUs:1000,samples:new Float32Array(960)}});frame(element);return element;},
            publicElement:()=>wait(publicSink.promise),
            async publicInput(){const element=await wait(publicSink.promise);publicFrames=1;frame(element);return element;},
            keyframesPolled:()=>wait(keyframesPolled.promise),setKeyframes(value){keyframes=value;const read=deferred();keyframeReads.push(read);for(const watch of watches)watch.notify();return read.promise;},
            bridgeSeen:()=>wait(bridgeSeen.promise),privateSeen:()=>wait(privateSeen.promise),publicAttempt:()=>wait(publicAttempt.promise),publicCaptured:()=>wait(publicCaptured.promise),decodedObserved:()=>wait(decodedObserved.promise),receiverStarted:()=>wait(receiverStarted.promise),
            releasePublicReply(){heldPublicReply.resolve();},
            publicationPayload,
            publish(change=value=>value,scopeChange={}){
                const payload=change(publicationPayload());
                const frame=envelope('connection.ready',payload,{cid:'room',sid:'session',connid:'target',operation_id:'move',...scopeChange});
                for(const listener of [...eventListeners])listener(frame);
                return payload;
            },
            notice(){for(const watch of watches)watch.notify();},advance(value){now+=value;},expire(){now=5000;},commit(){committed=true;phaseName='activated';for(const watch of watches)watch.notify();},unknown(){statusState='unknown';},
            phaseChange(fn){phaseChange=fn;},setPrivateFrames(value){privateFrames=value;},setPrivateBFrames(value){privateBFrames=value;},blockReceiver(){blockedStats=deferred();},releaseReceiver(){blockedStats?.resolve(receiverReport());blockedStats=undefined;},
            abort(){originalAbort.abort();},closeClient(){client.closed=true;for(const fn of [...closeListeners])fn();},
            canvas,
            canvasReady:()=>canvasReady.promise,
            counts:()=>({privateCalls,publicCalls,statusCalls,wholeQueries,receiverQueries,bridgeCalls}),
            async renderFrame(work,element){for(;;){if(element.callbacks.size){frame(element);return;}await Promise.race([tick(),work.then(()=>{throw Error('render finished without actual frame');})]);}},
        });
    }catch(error){workError=error;}finally{
        blockedStats?.resolve(receiverReport());heldPublicReply.resolve();
        if(begun){await begun.owner.shutdown();await begun.completed.catch(()=>{});}
        continuation?.mock.restore();
        const closed=peers.every(peer=>peer.connectionState==='closed'&&peer.closes===1&&peer.transceivers.every(tx=>tx.receiver.track.stops===1));
        const decoderClean=elements.every(element=>element.srcObject===null&&element.callbacks.size===0)&&contexts.every(context=>context.closes===1)&&worklets.every(node=>node.port.closed);
        const listenersGone=closeListeners.size===0&&eventListeners.size===0,workersGone=workers.every(worker=>worker.terminated);
        for(const[name,descriptor]of saved){if(descriptor)Object.defineProperty(globalThis,name,descriptor);else delete globalThis[name];}
        assert([...previewStages,...stages].every(surface=>surface.width===0),'No retained staging pixels');
        assert(closed&&decoderClean&&listenersGone&&workersGone,'All original native/decoder/callback/listener owners clean before behavior outcome');
    }
    if(workError)throw workError;
}

test('actual reserved constructor privately decodes A/audio then adopts same warmed B only after original completed Activated',()=>scenario(async f=>{
    await f.begun.prepared;assert.deepEqual(f.peers[0].transceivers.map(tx=>tx.direction),['sendrecv','sendrecv','recvonly']);
    await f.privateInput();await f.privateSeen();const picture=await f.publicInput();await f.publicCaptured();
    assert.equal(f.canvasDraws.length,0);assert.equal(f.counts().privateCalls,1);assert.equal(f.counts().publicCalls,1);
    const original=f.begun.owner.signaling.originalPublicVideoReplacement();
    const status=await original.reservedStatus({timeoutMs:100});
    assert.ok(Object.isFrozen(status)&&Object.isFrozen(status.webrtc_public_video_phase.binding));
    assert.throws(()=>{status.state='completed';},TypeError);
    assert.throws(()=>{status.webrtc_public_video_phase.binding.mid='1';},TypeError);
    const forged=structuredClone(status);forged.state='completed';forged.result={activation_state:'ready'};
    assert.throws(()=>original.reservedCompleted(forged),{code:'protocol'});
    forged.state='preparing';forged.webrtc_public_video_phase.phase='cut-bound-post-f';
    const marker=f.requests.find(row=>row.body.replacement_preparation?.profile==='connect-replacement-public-video-ready-v1').body.replacement_preparation;
    await assert.rejects(original.reservedPublicReady(marker,{timeoutMs:100},forged),{code:'protocol'});
    assert.equal(f.counts().publicCalls,1,'A mutable copied status cannot authorize another continuation');
    const stream=picture.srcObject;f.commit();await f.begun.completed;assert.equal(picture.srcObject,stream);assert.equal(picture.callbacks.size,0);
    const completed=await original.reservedStatus({timeoutMs:100});
    assert.ok(Object.isFrozen(completed.result.readiness.streams));
    assert.throws(()=>completed.result.readiness.streams.push('foreign'),TypeError);
    f.expire();const rendered=f.begun.owner.render({audio:false,video:{'public-b':f.canvas}},{timeoutMs:200});
    await f.renderFrame(rendered,picture);const handle=await rendered;assert.deepEqual(f.canvasDraws,[picture]);handle.close();await handle.closed;
    assert.equal(picture.srcObject,stream,'Renderer returns same decoder to completed connection ownership');
    const retry=f.begun.owner.render({audio:false,video:{'public-b':f.canvas}},{timeoutMs:200});await f.renderFrame(retry,picture);const again=await retry;again.close();await again.closed;
    assert.equal(f.canvasDraws[1],picture);assert.equal(f.counts().publicCalls,1);assert.equal(f.peers[0].transceivers[1].sender.track,null,'Camera sender is not replaced by decoder adoption');
}));

test('incumbent overlap renders only original B frames at or above the final signed RTP floor', () => scenario(async f => {
    await f.privateInput();
    await f.privateSeen();
    const picture = await f.publicInput();
    await f.publicCaptured();
    const selectedTrack = picture.srcObject;
    f.commit();
    await f.begun.completed;
    const rendered = f.begun.owner.render({audio:false,video:{'public-b':f.canvas}},{timeoutMs:200});
    await f.renderFrame(rendered, picture); // 15,000 still belonged to OLD.
    await f.renderFrame(rendered, picture); // 18,000 also predates final release.
    assert.deepEqual(f.canvasDraws, []);
    await f.renderFrame(rendered, picture); // The original decoder reached 21,000.
    const renderer = await rendered;
    assert.deepEqual(f.canvasDraws, [picture]);
    assert.equal(picture.srcObject, selectedTrack);
    renderer.close();
    await renderer.closed;
}, {releaseTimestamp:21000}));

test('incumbent overlap rejects missing and foreign final release receipts', async () => {
    for (const options of [{missingRelease:true}, {releaseChange:v=>({...v,operation_id:'other'})}]) {
        await scenario(async f => {
            await f.privateInput();
            await f.privateSeen();
            await f.publicInput();
            await f.publicCaptured();
            f.commit();
            await assert.rejects(f.begun.completed);
            assert.equal(f.canvasDraws.length, 0);
        }, options);
    }
});

test('reserved public readiness replays identical frozen marker only after current original cut-bound read and never reruns private decode',()=>scenario(async f=>{
    await f.privateInput();await f.privateSeen();await f.publicInput();await f.publicAttempt();await tick();f.advance(100);await f.publicCaptured();
    const sends=f.requests.filter(row=>row.body.replacement_preparation?.profile==='connect-replacement-public-video-ready-v1');
    assert.equal(sends.length,2);assert.equal(canonicalJson(sends[0].body),canonicalJson(sends[1].body));assert.equal(f.counts().privateCalls,1);
    assert(f.requests.slice(f.requests.indexOf(sends[0])+1,f.requests.indexOf(sends[1])).some(row=>row.type==='operation.get'));
    f.commit();await f.begun.completed;
},{public503:true,sameRevision:true}));

const readinessProfiles={
    private:'connect-replacement-ready-v1',
    bridge:'connect-replacement-public-video-bridge-ready-v1',
    public:'connect-replacement-public-video-ready-v1',
};
for(const [stage,profile] of Object.entries(readinessProfiles))
    test(`a repeatedly refused ${stage} readiness replays once, then only after a notice`,()=>{
        let refused=0;
        return scenario(async f=>{
            const sends=()=>f.requests.filter(row=>row.body.replacement_preparation?.profile===profile);
            const settle=async()=>{for(let turn=0;turn<20;turn++)await tick();};
            await f.begun.prepared;await f.publicElement();await f.privateInput();
            if(stage!=='private'){
                await f.privateSeen();const picture=await f.publicInput();
                if(stage==='public'){await f.bridgeSeen();for(let i=0;i<3;i++)f.frame(picture);}
            }
            await settle();assert.equal(sends().length,2);
            const count=f.requests.length;
            f.advance(400);await new Promise(resolve=>setTimeout(resolve,200));await settle();
            assert.equal(f.requests.length,count,'no timer may send or read again');
            f.notice();await settle();assert.equal(sends().length,3);
            assert.equal(refused,2);
            for(const send of sends())assert.equal(canonicalJson(send.body),canonicalJson(sends()[0].body));
            assert.equal(f.requests[f.requests.indexOf(sends()[2])-1].type,'operation.get');
            f.abort();await assert.rejects(f.begun.completed);
        },{bridge:true,refuseReady:value=>value===profile&&refused<2&&++refused
            ?new ConnectError('refused','controlled refusal',{code:503,category:'storage',reason:'storage_unavailable'}):undefined});
    });

for(const [stage,profile] of Object.entries(readinessProfiles))
    test(`one lost ${stage} readiness and one lost status read still replay without a notice`,()=>{
        let refused=false,loseNext=false;
        return scenario(async f=>{
            const sends=()=>f.requests.filter(row=>row.body.replacement_preparation?.profile===profile);
            await f.begun.prepared;await f.publicElement();await f.privateInput();
            if(stage!=='private'){
                await f.privateSeen();const picture=await f.publicInput();
                if(stage==='public'){await f.bridgeSeen();for(let i=0;i<3;i++)f.frame(picture);}
            }
            for(let turn=0;turn<20;turn++)await tick();
            assert.equal(sends().length,2);assert.equal(loseNext,false);
            assert.equal(canonicalJson(sends()[0].body),canonicalJson(sends()[1].body));
            f.abort();await assert.rejects(f.begun.completed);
        },{bridge:true,
            refuseReady:value=>value===profile&&!refused?(refused=loseNext=true,new ConnectError('timeout','controlled readiness loss')):undefined,
            loseRead:()=>loseNext?(loseNext=false,new ConnectError('timeout','controlled status loss')):undefined});
    });

test('decoded-ready and uncertain original status recover by reads only without resubmitting a public marker',()=>scenario(async f=>{
    await f.privateInput();await f.privateSeen();await f.publicInput();await f.publicCaptured();await f.decodedObserved();f.unknown();f.advance(100);
    await tick();f.commit();await f.begun.completed;assert.equal(f.counts().publicCalls,1);assert.equal(f.counts().privateCalls,1);
},{lostPublicReply:true}));

test('expired original unadopted B lease cannot use late completed status or fresh render budget to mint another observation',()=>scenario(async f=>{
    await f.privateInput();await f.privateSeen();const picture=await f.publicInput();await f.publicCaptured();f.expire();
    await assert.rejects(f.begun.completed,{code:'timeout'});assert.equal(picture.srcObject,null);f.commit();
    await assert.rejects(f.begun.owner.render({audio:false,video:{'public-b':f.canvas}},{timeoutMs:200}),{code:'unsupported-media-profile'});
    assert.equal(f.canvasDraws.length,0);assert.equal(f.counts().publicCalls,1);
    const original=f.begun.owner.signaling.originalPublicVideoReplacement();
    assert.throws(()=>new BrowserWebRtcPublicVideoLifecycle(original,f.peers[0],f.begun.owner.receiveRoles,scope,new BrowserDeadline(1000),new AbortController().signal,work=>work),{code:'conflict'});
}));

test('private A readiness cannot aggregate B decoded counters or receive a public marker before original A evidence',()=>scenario(async f=>{
    await f.privateInput(()=>{f.setPrivateFrames(0);f.setPrivateBFrames(99);});await assert.rejects(f.begun.completed,{code:'unsupported-media-profile'});
    assert.equal(f.counts().privateCalls,0);assert.equal(f.counts().publicCalls,0);assert.equal(f.canvasDraws.length,0);
},{omitTrackIdentifiers:true}));

test('completed Root with missing or changed Activated B proof refuses before any public draw',async()=>{
    for(const change of [value=>({...value,binding:{...value.binding,mid:'1'}}),()=>undefined,
        value=>({...value,operation_id:'foreign'}),value=>({...value,source_cut_id:'different-cut'}),
        value=>({...value,public_readiness:{...value.public_readiness,nonce:'private-nonce'}})])
        await scenario(async f=>{
            await f.privateInput();await f.privateSeen();await f.publicInput();await f.publicCaptured();
            f.phaseChange(value=>value.phase==='activated'?change(value):value);f.commit();
            await assert.rejects(f.begun.completed,{code:'protocol'});assert.equal(f.canvasDraws.length,0);
        });
});

test('original cancellation joins a pending B native report without retaining a decoder or sending public readiness',()=>scenario(async f=>{
    await f.privateInput();await f.privateSeen();f.blockReceiver();const picture=await f.publicInput();await f.receiverStarted();
    f.abort();await assert.rejects(f.begun.completed,{code:'cancelled'});
    assert.equal(picture.srcObject,null);assert.equal(picture.callbacks.size,0);assert.equal(f.counts().publicCalls,0);
    const samples=f.counts().receiverQueries;f.releaseReceiver();await tick();assert.equal(f.counts().receiverQueries,samples);
    assert.equal(f.canvasDraws.length,0);
}));

test('original client retirement after B readiness revokes pending lease and never grants late Activated rendering',()=>scenario(async f=>{
    await f.privateInput();await f.privateSeen();const picture=await f.publicInput();await f.publicCaptured();
    f.closeClient();await assert.rejects(f.begun.completed,error=>['closed','cancelled'].includes(error.code));
    assert.equal(picture.srcObject,null);assert.equal(picture.callbacks.size,0);f.commit();
    await assert.rejects(f.begun.owner.render({audio:false,video:{'public-b':f.canvas}},{timeoutMs:200}),{code:'closed'});
    assert.equal(f.counts().publicCalls,1);assert.equal(f.canvasDraws.length,0);
}));


test('explicit signed bridge prearms hidden B before private Ready and retains that decoder through exact post-F and final receiver release',()=>scenario(async f=>{
    await f.begun.prepared;
    const picture=await f.publicElement();assert.equal(f.counts().privateCalls,0);assert.equal(f.canvasDraws.length,0);assert.equal(picture.firstPlayPending,true);
    assert.equal(f.elements.filter(e=>e.srcObject?.getVideoTracks()[0]?.id==='original-2').length,1);
    await f.privateInput();await f.privateSeen();assert.equal(picture.firstPlayPending,true,'media-dependent B play cannot block original private Ready');
    assert.equal(await f.publicInput(),picture);await f.bridgeSeen();await tick();
    assert.equal(f.counts().bridgeCalls,1);assert.equal(f.counts().privateCalls,1);assert.equal(f.counts().publicCalls,0,'cached pre-F RTP 12000 cannot satisfy postcut floor21000');
    f.frame(picture);await tick();assert.equal(f.counts().publicCalls,0); //15000 delayed private callback
    f.frame(picture);await tick();assert.equal(f.counts().publicCalls,0); //18000 still beforefloor
    assert.equal(f.stages.length,0,'Neither bridge frames nor late callbacks below the floor are paint evidence');
    f.frame(picture);await f.publicCaptured();assert.equal(f.counts().publicCalls,1);assert.equal(f.canvasDraws.length,0);
    assert.deepEqual(f.privatePaints,[{source:picture,presented:4}]);
    const privateB=f.requests.filter(r=>r.type==='connection.offer'&&r.body.replacement_preparation.profile==='connect-replacement-public-video-bridge-ready-v1');
    assert.equal(privateB.length,1);assert.equal('painted_frames' in privateB[0].body.replacement_preparation.bridge_readiness,false);assert.equal(privateB[0].body.replacement_preparation.bridge_readiness.decoded_rtp_timestamp,12000);
    assert.equal(privateB[0].body.replacement_preparation.bridge_readiness.binding.primary_ssrc,44);
    assert.ok(f.requests.filter(r=>r.type==='connection.offer').every(r=>canonicalJson(r.body.webrtc_public_video_bridge_opt_in)===canonicalJson(WEBRTC_BRIDGE_OPT_IN)));
    f.commit();await f.begun.completed;
    const renderer=f.begun.owner.render({audio:false,video:{'public-b':f.canvas}},{timeoutMs:500});await f.renderFrame(renderer,picture);const lease=await renderer;
    assert.equal(f.canvasDraws[0],picture);assert.equal(f.elements.filter(e=>e.srcObject?.getVideoTracks()[0]?.id==='original-2').length,1);
    assert.equal(f.counts().privateCalls,1);assert.equal(f.counts().bridgeCalls,1);assert.equal(f.counts().publicCalls,1);lease.close();await lease.closed;
},{bridge:true,omitBridgeKeys:true,bridgePlayPending:true,releaseChange:value=>({
    ...value,
    original_frame:{...value.original_frame,last_old_ordinal:'8',ordinal:'9'},
    floor:{...value.floor,first_public_rtp_timestamp:24000},
})}));

test('signed bridge rejects an advanced release that rolls back the incumbent frontier',()=>scenario(async f=>{
    await f.begun.prepared;
    const picture=await f.publicElement();
    await f.privateInput();await f.privateSeen();await f.publicInput();await f.bridgeSeen();
    for(let i=0;i<3;i++)f.frame(picture);
    await f.publicCaptured();
    f.commit();
    await assert.rejects(f.begun.completed,{code:'protocol'});
    assert.equal(f.canvasDraws.length,0);
},{bridge:true,releaseChange:value=>({
    ...value,
    original_frame:{...value.original_frame,last_old_ordinal:'6',ordinal:'9'},
    floor:{...value.floor,first_public_rtp_timestamp:24000},
})}));

test('post-cut coordinate is retained across decoded-ready reads that omit the transient projection',()=>scenario(async f=>{
    await f.begun.prepared;const picture=await f.publicElement();await f.privateInput();await f.privateSeen();
    await f.publicInput();await f.bridgeSeen();
    for(let i=0;i<3;i++)f.frame(picture);
    await f.publicCaptured();await f.decodedObserved();
    await tick();assert.equal(f.canvasDraws.length,0);assert.equal(f.counts().publicCalls,1);
    const stream=picture.srcObject;f.commit();await f.begun.completed;
    assert.equal(picture.srcObject,stream);assert.equal(f.counts().publicCalls,1);
},{bridge:true}));

for(const audioOutput of [undefined,'element'])test(`signed public Ready waits for selected replacement audio (${audioOutput??'graph'}) while public video waits for activation`,()=>scenario(async f=>{
    await f.begun.prepared;
    const selected=deferred(), started=deferred(), playback=deferred(), accept=deferred();
    const rendering=f.begun.owner.render({video:{'public-b':f.canvas},audioOutput,onReplacementAudio(selection){
        assert.equal(f.counts().publicCalls,0);
        selected.resolve(selection);
        return accept.promise;
    }},{timeoutMs:500});
    void rendering.catch(()=>{});
    const picture=await f.publicElement();await f.privateInput();await f.privateSeen();
    const audio=f.elements.find(element=>element.kind==='audio');assert.ok(audio);
    audio.play=()=>{audio.paused=false;started.resolve();return playback.promise;};
    await f.publicInput();await f.bridgeSeen();
    for(let frame=0;frame<3;frame++)f.frame(picture);
    await f.wait(started.promise);
    assert.equal(f.counts().publicCalls,0);assert.equal(f.canvasDraws.length,0);
    assert.equal(audio.muted,audioOutput!=='element');
    assert.equal(f.contexts[0].closes,audioOutput==='element'?1:0);
    playback.resolve();
    assert.deepEqual(await f.wait(selected.promise),{operationId:'move',sourceConnectionId:'old',targetConnectionId:'target',targetGeneration:2});
    await tick();assert.equal(f.counts().publicCalls,0);
    accept.resolve();
    await f.publicCaptured();assert.equal(f.canvasDraws.length,0);
    f.commit();await f.begun.completed;await f.renderFrame(rendering,picture);
    const renderer=await rendering;assert.deepEqual(f.canvasDraws,[picture]);
    renderer.close();await renderer.retirement;
    assert.equal(f.contexts[0].closes,1);
},{bridge:true}));

test('refusing the replacement audio renderer does not submit public Ready',()=>scenario(async f=>{
    await f.begun.prepared;
    const rendering=f.begun.owner.render({video:{'public-b':f.canvas},onReplacementAudio(){
        throw Error('refused playback cannot select audio');
    }},{timeoutMs:500});
    const refusal=assert.rejects(rendering,{code:'media',message:'Audio playback failed'});
    const picture=await f.publicElement();await f.privateInput();await f.privateSeen();
    const audio=f.elements.find(element=>element.kind==='audio');assert.ok(audio);
    audio.play=()=>Promise.reject(Error('controlled playback refusal'));
    await f.publicInput();await f.bridgeSeen();
    for(let frame=0;frame<3;frame++)f.frame(picture);
    await refusal;await assert.rejects(f.begun.completed,{code:'media'});
    assert.equal(f.counts().publicCalls,0);assert.equal(f.canvasDraws.length,0);
},{bridge:true}));

for (const audioOutput of [undefined, 'element']) {
    test(`cancelling during replacement audio selection never publishes public Ready (${audioOutput ?? 'graph'})`, () => scenario(async f => {
        await f.begun.prepared;
        const selectionStarted = deferred();
        const selectionAccepted = deferred();
        const rendering = f.begun.owner.render({
            video: {'public-b': f.canvas},
            audioOutput,
            onReplacementAudio(selection) {
                selectionStarted.resolve(selection);
                return selectionAccepted.promise;
            },
        }, {timeoutMs: 500});
        const renderRefused = assert.rejects(rendering, {code: 'cancelled'});
        const completionRefused = assert.rejects(f.begun.completed, {code: 'cancelled'});
        const picture = await f.publicElement();
        await f.privateInput();
        await f.privateSeen();
        await f.publicInput();
        await f.bridgeSeen();
        for (let frame = 0; frame < 3; frame++) f.frame(picture);
        const selection = await f.wait(selectionStarted.promise);
        assert.equal(selection.targetConnectionId, 'target');
        assert.equal(f.counts().publicCalls, 0);
        f.abort();
        selectionAccepted.resolve();
        await Promise.all([renderRefused, completionRefused]);
        await tick();
        assert.equal(f.counts().publicCalls, 0);
        assert.equal(f.canvasDraws.length, 0);
        assert.equal(picture.srcObject, null);
        assert.equal(f.contexts[0].closes, 1);
        assert.equal(f.elements.find(element => element.kind === 'audio').srcObject, null);
    }, {bridge: true}));
}

test('repeated post-cut metadata cannot change the retained original receiver coordinate',()=>scenario(async f=>{
    await f.begun.prepared;const picture=await f.publicElement();await f.privateInput();await f.privateSeen();
    await f.publicInput();await f.bridgeSeen();
    for(let i=0;i<3;i++)f.frame(picture);
    await f.publicCaptured();await f.decodedObserved();
    await assert.rejects(f.begun.completed,{code:'protocol'});
    assert.equal(f.canvasDraws.length,0);assert.equal(f.counts().publicCalls,1);
},{bridge:true,decodedWitnessChange:value=>({...value,floor:{...value.floor,first_public_rtp_timestamp:24000}})}));

test('explicit bridge keeps pre-F B hidden and original cancellation closes decoder without private re-observation or public Ready',()=>scenario(async f=>{
    await f.begun.prepared;const picture=await f.publicElement();await f.privateInput();await f.privateSeen();assert.equal(await f.publicInput(),picture);await f.bridgeSeen();await tick();
    assert.equal(f.counts().publicCalls,0);assert.equal(f.canvasDraws.length,0);f.abort();await assert.rejects(f.begun.completed);
    assert.equal(f.canvasDraws.length,0);assert.equal(f.counts().privateCalls,1);assert.equal(f.counts().bridgeCalls,1);assert.equal(picture.srcObject,null);
},{bridge:true}));


test('bridge first delta callback stays pending until original signed retained keyframe matches a later actual B callback',()=>scenario(async f=>{
    await f.begun.prepared;const picture=await f.publicElement();const sameStream=picture.srcObject;
    await f.privateInput();await f.privateSeen();await f.publicInput();await f.keyframesPolled();await tick();
    assert.equal(f.counts().bridgeCalls,0);assert.equal(f.counts().publicCalls,0);assert.equal(f.canvasDraws.length,0);
    // Actual callback15000 is retained while server metadata is absent. The
    // first callback12000 is a delta and must never be guessed to be a keyframe.
    f.frame(picture);await tick();assert.equal(f.counts().bridgeCalls,0);
    await f.setKeyframes([9000]);await tick();assert.equal(f.counts().bridgeCalls,0);
    f.setKeyframes([15000]);await f.bridgeSeen();
    const ready=f.requests.find(r=>r.body.replacement_preparation?.profile==='connect-replacement-public-video-bridge-ready-v1');
    assert.equal(ready.body.replacement_preparation.bridge_readiness.decoded_rtp_timestamp,15000);
    assert.ok(f.requests.filter(r=>r.type==='operation.get').length>2);
    assert.equal(picture.srcObject,sameStream);assert.equal(f.counts().privateCalls,1);
    f.frame(picture);f.frame(picture);await f.publicCaptured();f.commit();await f.begun.completed;
    assert.equal(picture.srcObject,sameStream);assert.equal(f.counts().bridgeCalls,1);assert.equal(f.counts().publicCalls,1);
    assert.equal(f.elements.filter(e=>e.srcObject?.getVideoTracks()[0]?.id==='original-2').length,1);
    assert.equal(f.canvasDraws.length,0);
},{bridge:true,noPreCutKeyframes:true,expectedBridgeTimestamp:15000}));

test('malformed retained keyframe lists and cross-phase projections refuse without counter or private A substitution',async()=>{
    for(const value of [null,[],[12000,12000],[-1],[0x100000000],[1.5],[15000,12000],Array(17).fill(12000)])
        await scenario(async f=>{
            await f.begun.prepared;await f.publicElement();await f.privateInput();await f.privateSeen();
            await assert.rejects(f.begun.completed,{code:'protocol'});
            assert.equal(f.counts().bridgeCalls,0);assert.equal(f.counts().publicCalls,0);assert.equal(f.canvasDraws.length,0);
        },{bridge:true,preCutKeysChange:()=>value});
    await scenario(async f=>{
        await f.begun.prepared;await f.publicElement();await f.privateInput();await f.privateSeen();await f.publicInput();
        await assert.rejects(f.begun.completed,{code:'protocol'});
        assert.equal(f.counts().bridgeCalls,1);assert.equal(f.counts().publicCalls,0);assert.equal(f.canvasDraws.length,0);
    },{bridge:true,crossPhaseKeys:true});
});

test('missing retained keyframe metadata remains cancellable on the same original budget without a Ready marker',()=>scenario(async f=>{
    await f.begun.prepared;const picture=await f.publicElement();await f.privateInput();await f.privateSeen();
    await f.publicInput();await f.keyframesPolled();await tick();
    assert.equal(f.counts().bridgeCalls,0);assert.equal(f.counts().publicCalls,0);f.abort();
    await assert.rejects(f.begun.completed,{code:'cancelled'});assert.equal(picture.srcObject,null);
    assert.equal(f.counts().privateCalls,1);assert.equal(f.canvasDraws.length,0);
},{bridge:true,noPreCutKeyframes:true}));

test('released public B starts during original audio resume and renderer still awaits audio playback',()=>scenario(async f=>{
    await f.privateInput();await f.privateSeen();const picture=await f.publicInput();await f.publicCaptured();
    f.commit();await f.begun.completed;
    const resume=deferred(),play=deferred(),audio=f.elements.find(element=>element.kind==='audio');
    assert.ok(audio);
    f.contexts[0].resume=()=>resume.promise;
    audio.play=()=>play.promise;
    let returned=false;
    const rendered=f.begun.owner.render({video:{'public-b':f.canvas}},{timeoutMs:200});
    const finished=rendered.then(handle=>{returned=true;return handle;});
    void finished.catch(()=>{});
    await f.renderFrame(rendered,picture);
    assert.deepEqual(f.canvasDraws,[picture]);
    assert.equal(returned,false);
    resume.resolve();await tick();
    assert.equal(returned,false);
    play.resolve();
    const handle=await finished;
    handle.close();await handle.retirement;
}));

test('audio startup refusal or cancellation closes the exact concurrent public B renderer',async()=>{
    for(const cancelled of [false,true])await scenario(async f=>{
        await f.privateInput();await f.privateSeen();const picture=await f.publicInput();await f.publicCaptured();
        f.commit();await f.begun.completed;
        const control=new AbortController(),play=deferred(),started=deferred();
        const audio=f.elements.find(element=>element.kind==='audio');
        assert.ok(audio);
        audio.play=()=>{started.resolve();return play.promise;};
        const rendered=f.begun.owner.render({video:{'public-b':f.canvas}},{timeoutMs:200,signal:control.signal});
        const result=assert.rejects(rendered,cancelled?{code:'cancelled'}:{code:'media',message:'Audio playback failed'});
        await started.promise;
        await f.renderFrame(rendered,picture);
        if(cancelled)control.abort();
        else play.reject(Error('original audio playback refused'));
        await result;
        play.resolve();
        assert.equal(picture.callbacks.size,0);
        assert.equal(f.contexts[0].closes,1);
        assert.equal(f.canvasDraws.length,1);
    });
});


test('signed original physical publication renders the same B while the FIRST public Ready reply and terminal receipt remain held',()=>scenario(async f=>{
    await f.begun.prepared;
    await f.privateInput();await f.privateSeen();const picture=await f.publicInput();await f.publicCaptured();
    let settled=false;void f.begun.completed.finally(()=>{settled=true;}).catch(()=>{});
    let selection;const rendering=f.begun.owner.render({audio:false,video:{'public-b':f.canvas},onReplacementVideo(value){selection=value;}},{timeoutMs:500});
    void rendering.catch(()=>{});
    await tick();assert.equal(f.canvasDraws.length,0);assert.equal(selection,undefined);
    // A foreign operation's verified notification is not this target's release.
    f.publish(value=>value,{operation_id:'foreign'});await tick();assert.equal(selection,undefined);
    const original=f.begun.owner.signaling.originalPublicVideoReplacement();
    const fake=f.publish();
    const phase=(await original.reservedStatus({timeoutMs:100})).webrtc_public_video_phase;
    assert.throws(()=>original.reservedPublication(structuredClone(fake),phase),{code:'protocol'});
    await Promise.race([f.canvasReady(),rendering]);
    assert.equal(selection,undefined,'A signed publication without paint cannot select B');
    await f.renderFrame(rendering,picture);const renderer=await rendering;
    assert.ok(selection,'First successful public paint selects B while completion is held');
    assert.equal(settled,false);assert.equal(f.canvasDraws[0],picture);assert.equal(f.counts().publicCalls,1);
    assert.equal(selection.operationId,'move');assert.equal(selection.receiverVideoRelease.profile,'connect-receiver-video-release-v1');
    assert.equal(selection.receiverVideoRelease.floor.first_public_rtp_timestamp,15000);
    assert.ok(Object.isFrozen(selection)&&Object.isFrozen(selection.receiverVideoRelease.floor));
    f.commit();f.releasePublicReply();await f.begun.completed;
    f.frame(picture);assert.equal(f.canvasDraws.length,2);assert.equal(f.counts().publicCalls,1);
    renderer.close();await renderer.retirement;
},{holdPublicReply:true}));

function emitRelease(peer,payload,scopeChange={}){
    const release=payload.receiver_video_release;
    return peer.socket().emit('connection.ready',payload,undefined,{cid:root.conversationId,sid:root.sessionId,connid:release.target_connection_id,operation_id:release.operation_id,...scopeChange});
}

for(const retireBeforeRelease of [false,true]){
    const outcome=retireBeforeRelease?'refuses the delayed original after receiver retirement':'keeps one renderer across repeated notices for the live original';
    test(`WebRTC receiver ignores a sibling's signed connection.ready and ${outcome}`,()=>signedControl(async peer=>{
        const signed=await BrowserClient.open({...peer.options,device:{...peer.options.device,id:root.deviceId}});
        try{
            await scenario(async f=>{
                await f.privateInput();await f.privateSeen();
                const picture=await f.publicInput();await f.publicCaptured();
                const selected=[];
                const rendering=f.begun.owner.render({audio:false,video:{'public-b':f.canvas},onReplacementVideo(value){selected.push(value);}},{timeoutMs:500});
                void rendering.catch(()=>{});
                const deliver=async payload=>{
                    const release=payload.receiver_video_release;
                    const received=deferred();
                    const stop=signed.onEvent(frame=>{
                        if(frame.type==='connection.ready'&&frame.operation_id===release.operation_id)received.resolve(frame);
                    });
                    const timer=setTimeout(()=>received.reject(Error('signed release did not reach the verified event dispatcher')),500);
                    try{
                        await emitRelease(peer,payload);
                        const frame=await received.promise;
                        assert.ok(Object.isFrozen(frame.payload.receiver_video_release.floor));
                    }finally{clearTimeout(timer);stop();}
                };
                // A previous handoff on this same logical target has its own reservation and cut.
                const sibling=f.publicationPayload();
                Object.assign(sibling.receiver_video_release,{operation_id:'prior-move',operation_record_id:'prior-record',reservation_id:'prior-reservation',source_cut_id:'prior-cut'});
                await deliver(sibling);
                await tick();
                if(picture.callbacks.size)f.frame(picture);
                await tick();
                assert.deepEqual(selected,[]);
                assert.deepEqual(f.canvasDraws,[]);
                if(retireBeforeRelease){
                    const refused=assert.rejects(rendering);
                    f.begun.owner.close();
                    await refused;
                    await deliver(f.publicationPayload());
                    assert.deepEqual(selected,[]);
                    assert.equal(picture.srcObject,null);
                    assert.equal(picture.callbacks.size,0);
                    assert.deepEqual(f.canvasDraws,[]);
                }else{
                    await deliver(f.publicationPayload());
                    await f.renderFrame(rendering,picture);
                    const renderer=await rendering;
                    assert.deepEqual(selected.map(value=>value.operationId),[root.operationId]);
                    assert.deepEqual(f.canvasDraws,[picture]);
                    // A new signed connection.ready envelope repeats the same release witness.
                    await deliver(f.publicationPayload());
                    await assert.rejects(f.begun.owner.render({audio:false,video:{'public-b':f.canvas}},{timeoutMs:500}),{code:'conflict'});
                    assert.equal(picture.callbacks.size,1);
                    f.frame(picture);
                    assert.deepEqual(f.canvasDraws,[picture,picture]);
                    assert.deepEqual(selected.map(value=>value.operationId),[root.operationId]);
                    assert.equal(f.counts().publicCalls,1);
                    f.commit();f.releasePublicReply();await f.begun.completed;
                    renderer.close();await renderer.retirement;
                }
            },{holdPublicReply:true,publicationClient:signed});
        }finally{await signed.shutdown();}
    }));
}

test('idle signed release queue coalesces only the original notice already accepted by the renderer',()=>signedControl(async peer=>{
    const signed=await BrowserClient.open({...peer.options,device:{...peer.options.device,id:root.deviceId}});
    try{
        await scenario(async f=>{
            await f.privateInput();await f.privateSeen();
            const picture=await f.publicInput();await f.publicCaptured();
            const rendering=f.begun.owner.render({audio:false,video:{'public-b':f.canvas}},{timeoutMs:500});
            void rendering.catch(()=>{});
            const first=await emitRelease(peer,f.publicationPayload());
            await signed.createConversation('active-release-barrier');
            await f.renderFrame(rendering,picture);
            const renderer=await rendering;
            assert.deepEqual(f.canvasDraws,[picture]);
            f.commit();f.releasePublicReply();await f.begun.completed;
            renderer.close();await renderer.retirement;
            await f.begun.owner.shutdown();

            const repeated=await emitRelease(peer,f.publicationPayload());
            assert.notEqual(repeated.id,first.id);
            const changedFloor=f.publicationPayload();
            changedFloor.receiver_video_release.floor.first_public_rtp_timestamp+=3000;
            const changed=await emitRelease(peer,changedFloor);
            const scoped=await emitRelease(peer,f.publicationPayload(),{sid:'another-session'});
            const next=f.publicationPayload();
            Object.assign(next.receiver_video_release,{operation_id:'next-move',operation_record_id:'next-record',reservation_id:'next-reservation',source_cut_id:'next-cut'});
            const unseen=await emitRelease(peer,next);
            // A later signed reply on the same ordered control channel proves all four
            // unsolicited events finished verification before installing a new listener.
            await signed.createConversation('idle-queue-barrier');
            const queued=[];
            const stop=signed.onEvent(frame=>queued.push(frame.id));
            stop();
            assert.deepEqual(queued,[changed.id,scoped.id,unseen.id]);
            assert.equal(signed.closed,false);
            // Even a previously coalesced envelope ID still falls under replay protection.
            peer.socket().text(canonicalJson(repeated));
            await assert.rejects(signed.createConversation('replayed-release-barrier'),{code:'protocol'});
            assert.equal(signed.closed,true);
        },{holdPublicReply:true,publicationClient:signed});
    }finally{await signed.shutdown();}
}));

test('published public B survives original terminal read expiry and closes on original physical control retirement',()=>scenario(async f=>{
    await f.privateInput();await f.privateSeen();const picture=await f.publicInput();await f.publicCaptured();
    const rendering=f.begun.owner.render({audio:false,video:{'public-b':f.canvas}},{timeoutMs:500});
    f.publish();await f.renderFrame(rendering,picture);const renderer=await rendering;
    f.expire();f.releasePublicReply();await assert.rejects(f.begun.completed,{code:'timeout'});
    f.publish(); // Repeated same physical truth cannot renew the expired operation or retire its live decoder.
    f.frame(picture);assert.equal(f.canvasDraws.length,2,'Original operation cap cannot withdraw the installed decoder');
    assert.equal(f.counts().publicCalls,1);f.closeClient();await renderer.retirement;
    assert.equal(picture.srcObject,null);assert.equal(picture.callbacks.size,0);
},{holdPublicReply:true}));

for(const [name,change] of [
    ['reservation',value=>({...value,receiver_video_release:{...value.receiver_video_release,reservation_id:'foreign'}})],
    ['writer',value=>({...value,receiver_video_release:{...value.receiver_video_release,floor:{...value.receiver_video_release.floor,physical_writer_incarnation:'c'.repeat(32)}}})],
    ['stream direction',value=>({...value,streams:[{...value.streams[0],direction:'sendrecv'}]})],
    ['preparation witness',value=>({...value,receiver_video_release:{...value.receiver_video_release,profile:'connect-receiver-video-post-cut-v1'}})],
])test(`published B rejects a changed ${name} without public output`,()=>scenario(async f=>{
    await f.privateInput();await f.privateSeen();await f.publicInput();await f.publicCaptured();
    const rendering=f.begun.owner.render({audio:false,video:{'public-b':f.canvas}},{timeoutMs:500});
    const refused=assert.rejects(rendering);f.publish(change);await refused;f.releasePublicReply();await assert.rejects(f.begun.completed);
    assert.equal(f.canvasDraws.length,0);assert.equal(f.counts().publicCalls,1);
},{holdPublicReply:true}));

test('a changed terminal release cannot retag a decoder already published by its original signed event',()=>scenario(async f=>{
    await f.privateInput();await f.privateSeen();const picture=await f.publicInput();await f.publicCaptured();
    const rendering=f.begun.owner.render({audio:false,video:{'public-b':f.canvas}},{timeoutMs:500});
    f.publish();await f.renderFrame(rendering,picture);const renderer=await rendering;
    f.commit();f.releasePublicReply();await assert.rejects(f.begun.completed,{code:'protocol'});await renderer.retirement;
    assert.equal(f.canvasDraws.length,1);assert.equal(picture.srcObject,null);
},{holdPublicReply:true,releaseChange:value=>({...value,floor:{...value.floor,first_public_rtp_timestamp:18000}})}));

test('a physical publication before the original decoded public Ready is refused and joined',()=>scenario(async f=>{
    await f.begun.prepared;f.publish();await assert.rejects(f.begun.completed);
    assert.equal(f.counts().publicCalls,0);assert.equal(f.canvasDraws.length,0);
}));

test('duplicate physical release is immutable and a changed signed floor retires the published decoder',()=>scenario(async f=>{
    await f.privateInput();await f.privateSeen();const picture=await f.publicInput();await f.publicCaptured();
    const rendering=f.begun.owner.render({audio:false,video:{'public-b':f.canvas}},{timeoutMs:500});
    f.publish();await f.renderFrame(rendering,picture);const renderer=await rendering;
    f.publish();f.frame(picture);assert.equal(f.canvasDraws.length,2);
    f.publish(value=>({...value,receiver_video_release:{...value.receiver_video_release,floor:{...value.receiver_video_release.floor,first_public_rtp_timestamp:18000}}}));
    f.releasePublicReply();await assert.rejects(f.begun.completed);await renderer.retirement;
    assert.equal(picture.srcObject,null);assert.equal(f.counts().publicCalls,1);
},{holdPublicReply:true}));


test('a release accepted before physical retirement cannot select a fresh signed client’s receiver', {timeout:5000}, ()=>signedControl(async peer=>{
    const options={...peer.options,device:{...peer.options.device,id:root.deviceId}};
    const original=await BrowserClient.open(options);
    const originalSocket=peer.socket();
    let originalFloor;
    try{
        await scenario(async f=>{
            await f.privateInput();await f.privateSeen();
            const picture=await f.publicInput();await f.publicCaptured();
            const selections=[];
            const rendering=f.begun.owner.render({audio:false,video:{'public-b':f.canvas},onReplacementVideo:value=>selections.push(value)},{timeoutMs:500});
            originalFloor=(await emitRelease(peer,f.publicationPayload())).payload;
            await original.createConversation('original-release-observed');
            await f.renderFrame(rendering,picture);
            const renderer=await rendering;
            assert.equal(selections.length,1);
            assert.equal(canonicalJson(selections[0].receiverVideoRelease),canonicalJson(originalFloor.receiver_video_release));
            assert.deepEqual(f.canvasDraws,[picture]);
            f.commit();f.releasePublicReply();await f.begun.completed;
            originalSocket.close();
            await renderer.retirement;
            assert.equal(original.closed,true);
            assert.equal(picture.srcObject,null);
            assert.equal(picture.callbacks.size,0);
        },{holdPublicReply:true,publicationClient:original});
    }finally{await original.shutdown();}

    // Reconnect the same enrolled identity and keep every logical operation/track ID.
    // A new physical writer is the only difference in the signed publication payload.
    const fresh=await BrowserClient.open(options);
    try{
        assert.notEqual(peer.socket(),originalSocket);
        assert.equal(peer.sockets.length,2);
        await scenario(async f=>{
            await f.privateInput();await f.privateSeen();
            const picture=await f.publicInput();await f.publicCaptured();
            const expected=f.publicationPayload();
            assert.notEqual(expected.receiver_video_release.floor.physical_writer_incarnation,
                originalFloor.receiver_video_release.floor.physical_writer_incarnation);
            const selections=[];
            const rendering=f.begun.owner.render({audio:false,video:{'public-b':f.canvas},onReplacementVideo:value=>selections.push(value)},{timeoutMs:500});
            const refused=assert.rejects(rendering,{code:'protocol',message:'Original receiver release changed'});
            await emitRelease(peer,originalFloor);
            await refused;
            assert.deepEqual(selections,[]);
            assert.deepEqual(f.canvasDraws,[]);
            assert.equal(picture.srcObject,null);
            assert.equal(picture.callbacks.size,0);
            assert.equal(f.counts().publicCalls,1);
        },{holdPublicReply:true,publicationClient:fresh,physicalWriter:'c'.repeat(32)});
    }finally{await fresh.shutdown();}
}));

test('a queued premature signed publication retires the listener even during its original registration',()=>scenario(async f=>{
    await assert.rejects(f.begun.completed);assert.equal(f.counts().publicCalls,0);assert.equal(f.canvasDraws.length,0);
},{queuedPublication:true}));

function stoppedCompletion(value) {
    delete value.webrtc_public_video_phase;
    delete value.webrtc_public_video_bridge;
    delete value.receiver_video_release;
    value.webrtc_video_receive_reservation={...intent};
    value.native_replacement_prepared=false;
    Object.assign(value.result,{
        activation_state:'stopped',readiness:null,retired_connection_ids:['old','target'],
        participant_id:'participant',membership_epoch:1,session_revision:2,conversation_revision:null,
        native_activation:{
            profile:'connect/native-public-sequence-cut/1',operation_record_id:'record',operation_id:'move',
            source_connection_id:'old',target_connection_id:'target',target_generation:2,stream_revision:4,
            audience:{scope:'unsupported',reason:'non-native-adapter'},
        },
    });
}

async function expectTerminalRejection(bridge,completedChange,code) {
    await scenario(async f=>{
        await f.begun.prepared;
        if(bridge)await f.publicElement();
        await f.privateInput();await f.privateSeen();
        const picture=await f.publicInput();
        if(bridge){
            await f.bridgeSeen();
            for(let frame=0;frame<3;frame++)f.frame(picture);
        }
        await f.publicCaptured();await f.decodedObserved();
        const original=f.begun.owner.signaling.originalPublicVideoReplacement();
        f.commit();
        await assert.rejects(f.begun.completed,{code});
        assert.equal(original.mayHaveCommitted,code!=='refused','Only an original stopped receipt settles the target');
        assert.equal(f.counts().privateCalls,1);
        assert.equal(f.counts().publicCalls,1);
        assert.equal(f.counts().bridgeCalls,bridge?1:0);
        assert.equal(f.canvasDraws.length,0);
    },{bridge,completedChange});
}

test('reserved stopped completion refuses without live phase or bridge for either opt-in',async()=>{
    for(const bridge of [false,true])await expectTerminalRejection(bridge,stoppedCompletion,'refused');
    await expectTerminalRejection(false,value=>{
        stoppedCompletion(value);
        value.result.native_activation=null;
    },'refused');
});

test('reserved stopped completion rejects forged ready, activated, foreign or incomplete history',async()=>{
    for(const change of [
        (value,live)=>{value.result=live.result;},
        (value,live)=>{value.webrtc_public_video_phase=live.webrtc_public_video_phase;},
        (value,live)=>{value.receiver_video_release=live.receiver_video_release;},
        value=>{value.result.connection_id='foreign';},
        value=>{value.result.generation++;},
        value=>{value.result.retired_connection_ids=['old'];},
        value=>{value.result.readiness=value.result.physical_readiness;},
        value=>{value.result.physical_readiness.streams=['audio'];},
        value=>{delete value.result.native_activation;},
        value=>{value.result.native_activation.operation_id='foreign';},
        value=>{value.result.native_activation.operation_record_id='foreign';},
        value=>{value.result.native_activation.target_generation++;},
        value=>{value.result.native_activation.stream_revision++;},
        value=>{value.result.native_activation.audience={scope:'private-consultation',original_operation:'other'};},
        value=>{value.result.participant_id='foreign';},
        value=>{value.result.membership_epoch=0;},
        value=>{value.result.session_revision=0;},
        value=>{value.result.conversation_revision=1;},
    ]) await expectTerminalRejection(false,value=>{
        const live=structuredClone(value);
        stoppedCompletion(value);
        change(value,live);
    },'protocol');
    await expectTerminalRejection(true,value=>{
        const bridge=value.webrtc_public_video_bridge;
        stoppedCompletion(value);
        value.webrtc_public_video_bridge=bridge;
    },'protocol');
});


// Follow the actual offer workflow to a post-cut B frame. The bridge can
// already have decoded frames when its signed witness first arrives.
async function postCutCandidate(f,bridge){
    await f.begun.prepared;
    await f.privateInput();
    await f.privateSeen();
    const picture=await f.publicElement();
    if(bridge){
        await f.publicInput();
        await f.bridgeSeen();
        f.frame(picture); // RTP 15000
        f.frame(picture); // RTP 18000
        assert.equal(f.counts().publicCalls,0);
    }
    assert.equal(f.stages.length,0);
    assert.deepEqual(f.canvasDraws,[]);
    return picture;
}

for(const bridge of [false,true]){
    const path=bridge?'pre-cut bridge':'ordinary receiver';
    for(const failure of ['missing context','draw refused','transparent frame','cancelled']){
        test(`${path} never offers public readiness after private paint is ${failure}`,()=>scenario(async f=>{
            const picture=await postCutCandidate(f,bridge);
            const refused=assert.rejects(f.begun.completed,error=>error.code!=='timeout');
            if(failure==='cancelled')f.abort();
            else await f.publicInput();
            await refused;
            assert.equal(f.counts().publicCalls,0);
            assert.equal(f.requests.some(r=>r.body.replacement_preparation?.public_video_readiness),false);
            assert.equal(f.stages.length,failure==='cancelled'?0:1);
            assert.deepEqual(f.canvasDraws,[]);
            assert.equal(picture.callbacks.size,0);
            assert.equal(picture.srcObject,null);
        },{bridge,noStage:failure==='missing context',transparent:failure==='transparent frame',
            stagingDraw(){if(failure==='draw refused')throw Error('controlled private paint refusal');}}));
    }
    for(const outcome of ['success','failed draw','cancel during draw','zero width','clipped height','lost context']){
        const signal=new AbortController();
        test(`${path} selects B only once after its first eligible public paint (${outcome})`,()=>scenario(async f=>{
            const picture=await postCutCandidate(f,bridge);
            await f.publicInput();
            await f.publicCaptured();
            assert.deepEqual(f.privatePaints,[{source:picture,presented:bridge?4:1}]);
            assert.equal(f.stages[0].width,0);
            f.commit();await f.begun.completed;
            const selections=[];
            const rendering=f.begun.owner.render({
                audio:false,video:{'public-b':f.canvas},
                onReplacementVideo(value){selections.push([value.operationId,f.canvasDraws.length]);},
            },{timeoutMs:500,signal:signal.signal});
            await Promise.race([f.canvasReady(),rendering]);
            assert.deepEqual(selections,[]);
            f.frame(picture,{rtpTimestamp:bridge?18000:12000});
            assert.deepEqual(f.canvasDraws,[]);
            assert.deepEqual(selections,[]);
            if(outcome!=='success'){
                if(outcome==='zero width')f.canvas.width=0;
                if(outcome==='clipped height')f.canvas.height=359;
                const refused=assert.rejects(rendering,{code:outcome==='cancel during draw'?'cancelled':'media'});
                f.frame(picture);
                await refused;
                assert.deepEqual(selections,[]);
                if(!['cancel during draw','lost context'].includes(outcome))assert.deepEqual(f.canvasDraws,[]);
                if(outcome==='lost context')assert.deepEqual(f.canvasDraws,[picture]);
                assert.equal(picture.callbacks.size,0);
                return;
            }
            f.frame(picture);
            const renderer=await rendering;
            assert.deepEqual(selections,[['move',1]]);
            f.frame(picture);
            assert.deepEqual(f.canvasDraws,[picture,picture]);
            assert.deepEqual(selections,[['move',1]]);
            renderer.close();await renderer.retirement;
        },{bridge,loseContext:outcome==='lost context',publicDraw(){
            if(outcome==='failed draw')throw Error('controlled public paint refusal');
            if(outcome==='cancel during draw')signal.abort();
        }}));
    }
}
