import assert from 'node:assert/strict';
import {test} from 'node:test';
import {BrowserSdkClient,BrowserMediaPeer} from '../typescript/dist/browser.js';
import {fixture} from './fixtures/browser_control_peer.mjs';
import {BrowserRtcConnection} from '../typescript/dist/browser_sdk_webrtc.js';
import {nativeIdentity,nativeBoundary} from './native_activation_fixture.mjs';
import {originalWebRtcReceiveIntent} from '../typescript/dist/browser_webrtc_receive_reservation.js';
const reference={operationId:'original',command:'connection.replace',scope:{conversationId:'room',sessionId:'session',connectionId:'source'},
    continuation:{kind:'replacement',retained_connection_id:'remote',target:{kind:'endpoint',id:'endpoint'}}};
// Signed current-root recovery plus an intercepted physical-preparation boundary.
// The low-level state machine is exercised separately; neither test is live media.
async function scenario(run,{path='webtransport',mode}={}) {
    const previous=BrowserMediaPeer.prototype.beginReplacementConnection,previousRtc=BrowserRtcConnection.beginReplacement;
    let captured,finish,complete=false,reads=0,refusedCompletedRead=false;
    BrowserMediaPeer.prototype.beginReplacementConnection=function(input,root,options){
        captured={input,root,options};
        return {prepared:Promise.resolve({id:input.connectionId,onClose(){return()=>{};}}),
            completed:new Promise(resolve=>{finish=()=>{complete=true;resolve({generation:2,recordId:'record',streamRevision:6});};}),submissionAttempted:true};
    };
    BrowserRtcConnection.beginReplacement=function(client,input,participant,configuration,root,options,receiveReservation){const result=BrowserMediaPeer.prototype.beginReplacementConnection.call({},input,root,options);captured.receiveReservation=receiveReservation;return result;};
    try{await fixture(async f=>{
        const client=await BrowserSdkClient.connect({tenantId:'tnt_default',identityId:f.options.identityId,deviceId:f.options.device.id,
            endpoints:{webtransport:'https://fixture.invalid/connect','wss-webrtc':'wss://fixture.invalid/connect'},
            preferredTransport:path,allowFallback:false,timeoutMs:500,resolveEnrollment:async()=>f.options});
        if(path==='webtransport')f.transports.at(-1).datagrams.maxDatagramSize=1200;
        try{await run({client,f,session:client.conversations.byId('room').sessions.byId('session'),
            captured:()=>captured,finish:()=>finish?.()});}
        finally{finish?.();captured?.receiveReservation?.owner.close();await client.close({timeoutMs:500});}
    },{wtMode:path==='webtransport'?'ok':undefined,handler:async({peer,frame})=>{
        if(frame.type==='conversation.get'){
            await peer.emit('conversation.snapshot',{revision:7,cursor:'current',has_more:false,items:[
                {kind:'conversation',data:{conversation_id:'room',revision:7,closed:false,policy:'persistent'}},
                {kind:'participant',data:{participant_id:'participant',conversation_id:'room',identity_id:'wss_identity',kind:'human',role:'participant',membership_epoch:1,active:true,removal_reason:null}},
                {kind:'session_participant',data:{session_id:'session',participant_id:'participant',membership_epoch:1,role:'participant',state:'present'}},
            ]},frame.id,frame);await peer.emit('ack',{},frame.id,frame);return true;
        }
        if(frame.type!=='operation.get')return false;reads++;
        if(mode==='transient-completed-status'&&complete&&!refusedCompletedRead){
            refusedCompletedRead=true;
            await peer.emit('operation.updated',{operation_id:'original',state:complete?'completed':'preparing',revision:reads},undefined,{operation_id:'original'});
            await peer.emit('error',{code:503,category:'storage',reason:'storage_unavailable'},frame.id,frame);return true;
        }
        if(['transient-initial-status','transient-terminal-status','transient-foreign-scope'].includes(mode)&&reads===1){
            assert.equal(captured,undefined,'503 before current preparation cannot construct a target');
            await peer.emit('operation.updated',{operation_id:'original',state:complete?'completed':'preparing',revision:reads},undefined,{operation_id:'original'});
            await peer.emit('error',{code:503,category:'authorization',reason:'authority_unavailable'},frame.id,frame);return true;
        }

        const readiness={stream_revision:6,streams:['audio','out','in'],participant_revision:2};
        const value={operation_id:'original',record_id:'record',command_type:'connection.replace',expected_revision:7,
            revision:reads,state:complete?'completed':'preparing',native_replacement_prepared:mode==='bad-flag'?'true':reads>=2};
        if(mode==='transient-terminal-status')value.state='failed';
        if((!complete||mode==='intent-retained-completed')&&mode?.startsWith('intent')&&!(mode==='intent-disappears'&&reads>1))value.webrtc_video_receive_reservation={profile:'connect/webrtc-public-video-reservation/1',phase:'intent',reservation_id:'reservation',nonce:mode==='intent-changes'&&reads>1?'changed-nonce':'reservation-nonce',preview_stream_id:'out',preview_role:'receive',public_stream_id:mode==='intent-wrong-public'?'foreign':'in',...(mode==='intent-cut-smuggled'?{source_cut_id:'not-yet'}:{})};
        if(complete){
            // Parser/model metadata only: this fixture intercepts preparation;
            // these synthetic cuts never stand in for live decoder evidence.
            const native_activation=nativeBoundary(captured.root,path==='webtransport'?[
                {strm_id:'audio',stream_local_id:1,native_egress:nativeIdentity(1,2)},
                {strm_id:'in',stream_local_id:2,native_egress:nativeIdentity(2,2)},
            ]:[],2,readiness.stream_revision);
            if(path==='wss-webrtc')native_activation.audience={scope:'unsupported',reason:'non-native-adapter'};
            value.result={activation_state:'ready',connection_id:'replacement_record',replaces:'source',generation:2,
                participant_id:'participant',membership_epoch:1,endpoint_id:'endpoint',device_id:'wss_device',
                retained_connection_ids:['remote'],admitted_connection_ids:['replacement_record'],retired_connection_ids:['source'],
                session_revision:8,conversation_revision:null,readiness,physical_readiness:readiness,native_activation};
        }
        // A durable preparation observation wakes the target. It never
        // grants a target until the next authorized status proves prepared.
        if (reads === 1 && value.native_replacement_prepared === false) {
            await peer.emit('operation.updated', {
                operation_id:'original', state:'preparing', revision:value.revision,
            }, undefined, {cid:'room',sid:'session',operation_id:'original'});
        }
        await peer.emit('operation.updated',value,frame.id,{...frame,connid:['foreign-scope','transient-foreign-scope'].includes(mode)?'foreign':frame.connid});
        await peer.emit('ack',{},frame.id,frame);return true;
    }});}finally{BrowserMediaPeer.prototype.beginReplacementConnection=previous;BrowserRtcConnection.beginReplacement=previousRtc;}
}
for(const path of ['webtransport','wss-webrtc'])test(`typed ${path} target observes preparation progress and verifies the current original and exposes capture before completion`,()=>scenario(async f=>{
    const input={operation:structuredClone(reference),audio:'audio',video:{send:'out',receive:'in'}};
    const pending=f.session.connections.prepareReplacement(input,{timeoutMs:500});
    input.audio='mutated';input.video.send='mutated';input.operation.operationId='mutated';
    const target=await pending;assert.equal(target.connection.id,'replacement_record');
    assert.equal(f.captured().root.operationId,'original');assert.equal(f.captured().root.deviceId,'wss_device');
    assert.equal(f.captured().root.endpointId,'endpoint');assert.equal(f.captured().input.audio,'audio');assert.equal(f.captured().input.video,'out');
    assert.equal(f.captured().input.receiveVideo,'in');assert.equal(f.captured().root.recordId,'record');
    let settled=false;
    const completionSettled=target.completion.then(()=>{settled=true;},()=>{settled=true;});
    try{
        await Promise.resolve();assert.equal(settled,false);
        f.finish();const receipt=await target.completion;assert.equal(receipt.value.connection.id,target.connection.id);
        assert.equal(receipt.value.binding.generation,2);assert.equal(receipt.snapshot.key.operationId,'original');
        assert.equal(f.f.sent.filter(frame=>frame.type==='connection.replace'||frame.type==='connection.offer').length,0);
        assert.ok(f.f.sent.filter(frame=>frame.type==='operation.get').every(frame=>frame.connid==='source'));
    }finally{
        f.finish();await completionSettled;
    }
},{path}));
for(const mode of ['bad-flag','foreign-scope'])test(`typed replacement ${mode} cannot allocate target media`,()=>scenario(async f=>{
    await assert.rejects(()=>f.session.connections.prepareReplacement({operation:reference,audio:'audio'}, {timeoutMs:200}),{kind:'protocol'});
    assert.equal(f.captured(),undefined);
},{mode}));

test('typed target derives optional B only from the original verified preparing snapshot and exact frozen mapping',()=>scenario(async f=>{
 const target=await f.session.connections.prepareReplacement({operation:reference,audio:'audio',video:{send:'out',receive:'in'}},{timeoutMs:500});
 const original=f.captured(),reservation=original.receiveReservation,scope={recordId:'record',operationId:'original',targetConnectionId:'replacement_record',audioStreamId:'audio',previewStreamId:'out',publicStreamId:'in'};
 try{
  assert.ok(reservation);assert.equal(Object.isFrozen(reservation),true);assert.equal(Object.isFrozen(reservation.intent),true);
  assert.equal(originalWebRtcReceiveIntent(reservation.intent,scope),true);assert.equal(reservation.owner.owns(reservation.intent,scope),true);
  assert.equal(reservation.intent.nonce,'reservation-nonce');assert.equal(reservation.intent.preview_role,'receive');
  assert.equal(originalWebRtcReceiveIntent({...reservation.intent},scope),false);
  assert.equal(f.f.sent.filter(frame=>frame.type==='connection.replace'||frame.type==='connection.offer').length,0,'this intercepted boundary cannot claim native construction/negotiation');
 }finally{f.finish();await target.completion;}
},{path:'wss-webrtc',mode:'intent'}));

test('typed reserved B refuses foreign IDs premature cut fields and non-RTC propagation before target allocation',async()=>{
 for(const [path,mode]of [['wss-webrtc','intent-wrong-public'],['wss-webrtc','intent-cut-smuggled'],['wss-webrtc','intent-changes'],['wss-webrtc','intent-disappears'],['webtransport','intent']])await scenario(async f=>{
  await assert.rejects(()=>f.session.connections.prepareReplacement({operation:reference,audio:'audio',video:{send:'out',receive:'in'}},{timeoutMs:500}),{kind:'protocol'});
  assert.equal(f.captured(),undefined);
 },{path,mode});
});

test('completed original snapshot may retain immutable reservation history without enabling a fresh B constructor',()=>scenario(async f=>{
 const input={operation:reference,audio:'audio',video:{send:'out',receive:'in'}};
 const target=await f.session.connections.prepareReplacement(input,{timeoutMs:500});
 const original=f.captured();assert.ok(original.receiveReservation);f.finish();
 const completed=await target.completion;assert.equal(completed.snapshot.state,'completed');
 await assert.rejects(()=>f.session.connections.prepareReplacement(input,{timeoutMs:500}),{kind:'conflict'});
 assert.equal(f.captured(),original,'Historical intent never creates another physical reservation');
},{path:'wss-webrtc',mode:'intent-retained-completed'}));

for(const path of ['webtransport','wss-webrtc'])test(`typed ${path} target retries only original status before one preparation`,()=>scenario(async f=>{
 const target=await f.session.connections.prepareReplacement({operation:reference,audio:'audio',video:{send:'out',receive:'in'}},{timeoutMs:500});
 try{
  assert.equal(target.connection.id,'replacement_record');assert.equal(f.captured().root.operationId,'original');
  const reads=f.f.sent.filter(frame=>frame.type==='operation.get');assert.equal(reads.length,2);
  assert.equal(new Set(reads.map(frame=>frame.id)).size,2);assert.ok(reads.every(frame=>frame.payload.operation_id==='original'&&frame.connid==='source'));
  assert.equal(f.f.sent.filter(frame=>['connection.replace','connection.offer'].includes(frame.type)).length,0);
 }finally{f.finish();await target.completion;}
},{path,mode:'transient-initial-status'}));

test('typed source wait and target completion recover the same completed original after a signed503 read refusal',()=>scenario(async f=>{
 const target=await f.session.connections.prepareReplacement({operation:reference,audio:'audio',video:{send:'out',receive:'in'}},{timeoutMs:500});
 f.finish();
 const restored=f.client.operations.restore({schema:'connect-operation-reference/1',operation_id:reference.operationId,
  command:reference.command,scope:{conversation_id:'room',session_id:'session',connection_id:'source'},
  continuation:reference.continuation},f.client.operationKinds.connection_replace);
 assert.throws(()=>f.client.operations.recover(reference),{kind:'validation'});
 const source=f.client.operations.recover(restored.reference);
 const [a,b]=await Promise.all([source.wait({timeoutMs:500}),target.completion]);
 assert.equal(a.snapshot.state,'completed');assert.equal(b.snapshot.state,'completed');
 assert.equal(a.snapshot.recordId,b.snapshot.recordId);assert.equal(a.value.connection.id,target.connection.id);
 assert.equal(f.f.sent.filter(frame=>['connection.replace','connection.offer'].includes(frame.type)).length,0);
 assert.ok(f.f.sent.filter(frame=>frame.type==='operation.get').every(frame=>frame.payload.operation_id==='original'&&frame.connid==='source'));
},{path:'wss-webrtc',mode:'transient-completed-status'}));

for(const [mode,kind] of [['transient-terminal-status','conflict'],['transient-foreign-scope','protocol']])test(`typed initial503 cannot bypass current ${mode}`,()=>scenario(async f=>{
 await assert.rejects(f.session.connections.prepareReplacement({operation:reference,audio:'audio'},{timeoutMs:500}),{kind});
 assert.equal(f.captured(),undefined);assert.equal(f.f.sent.filter(frame=>frame.type==='operation.get').length,2);
 assert.equal(f.f.sent.filter(frame=>['connection.replace','connection.offer'].includes(frame.type)).length,0);
},{path:'wss-webrtc',mode}));
