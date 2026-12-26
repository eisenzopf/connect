import assert from 'node:assert/strict';
import {test} from 'node:test';
import {BrowserSdkClient} from '../typescript/dist/browser.js';
import {fixture} from './fixtures/browser_control_peer.mjs';

// A server may end an accepted operation itself. The caller must be able to
// read why, and must not mistake it for a cancellation of its own.
const options=()=>({timeoutMs:500});
const ended=(state,problem,run)=>fixture(async f=>{
    const client=await BrowserSdkClient.connect({tenantId:'tnt_default',identityId:f.options.identityId,
        deviceId:f.options.device.id,endpoints:{'wss-webrtc':'wss://fixture.invalid/connect'},
        preferredTransport:'wss-webrtc',allowFallback:false,timeoutMs:500,resolveEnrollment:async()=>f.options});
    try{await run(client.operations.restore({schema:'connect-operation-reference/1',operation_id:'original',
        command:'conversation.close',scope:{conversation_id:'room'}},client.operationKinds.conversation_close),client);}
    finally{await client.close({timeoutMs:500});}
},{handler:async({peer,frame})=>{
    if(frame.type!=='operation.get')return false;
    await peer.emit('operation.updated',{operation_id:'original',record_id:'opr_original',command_type:'close',
        conversation_id:'room',state,revision:2,...(problem?{problem}:{})},frame.id,frame);
    await peer.emit('ack',{},frame.id,frame);return true;
}});
for(const [state,code,kind] of [['failed','expired','application'],['failed','interrupted','application'],
    ['failed','unavailable','application'],['failed','refused','application'],['cancelled',undefined,'cancelled']])
    for(const wait of ['wait','waitUntilReady'])test(`${wait} reports a recorded ${state}${code?' as '+code:''}`,()=>
        ended(state,code&&{code},async(operation,client)=>{
            await assert.rejects(operation[wait](options()),error=>{
                assert.equal(error.kind,kind);assert.equal(error.certainty,'recorded');
                assert.equal(error.operation.operationId,'original');
                assert.equal(error.observation.state,state);assert.equal(error.observation.recordId,'opr_original');
                assert.equal(error.observation.problem?.code,code);return true;
            });
            assert.equal(client.transport.state,'connected');
        }));
