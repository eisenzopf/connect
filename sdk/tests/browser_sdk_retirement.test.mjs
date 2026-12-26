import assert from 'node:assert/strict';
import {test} from 'node:test';
import {BrowserSdkClient} from '../typescript/dist/browser.js';
import {fixture} from './fixtures/browser_control_peer.mjs';

// The server's signed end of authority against a lost transport. Each held
// reply is released only after the notice, as a reply ready in the server is.
const options=id=>({timeoutMs:500,...(id?{operationId:id}:{})});
const notice=async(peer,reason='authority-retired')=>{
    await peer.emit('identity.assurance-changed',{previous:'pseudonymous',current:'anonymous',reason});
    await peer.emit('auth.bye',{reason});
};
const scenario=(path,handler,run)=>fixture(async f=>{
    const client=await BrowserSdkClient.connect({tenantId:'tnt_default',identityId:f.options.identityId,
        deviceId:f.options.device.id,endpoints:{webtransport:'https://fixture.invalid/connect','wss-webrtc':'wss://fixture.invalid/connect'},
        preferredTransport:path,allowFallback:false,timeoutMs:500,resolveEnrollment:async()=>f.options});
    try{await run({client,room:client.conversations.byId('room'),f});}finally{await client.close({timeoutMs:500});}
},{wtMode:path==='webtransport'?'ok':undefined,handler});
// The connection is gone at once, with whatever the platform had not delivered.
const abort=peer=>{
    if(peer.path==='webtransport'){
        const lost=new DOMException('Connection lost.','WebTransportError');
        peer.controller.error(lost);peer.input.error(lost);peer.didClose=true;peer.finish();
    }else{peer.readyState=3;peer.dispatchEvent(new Event('error'));}
};
// Deliver a signed notice only after `change` altered its bytes.
const altered=async(peer,change)=>{
    if(peer.path==='webtransport'){
        const real=peer.controller,chunks=[];
        peer.controller={enqueue:chunk=>chunks.push(chunk)};
        try{await notice(peer);}finally{peer.controller=real;}
        real.enqueue(change(chunks[0]));
    }else{
        const texts=[];peer.text=text=>texts.push(text);
        try{await notice(peer);}finally{delete peer.text;}
        peer.text(new TextDecoder().decode(change(new TextEncoder().encode(texts[0]))));
    }
};
// Hold the client's verification of server frames until released.
const holding=async run=>{
    const subtle=crypto.subtle,verify=subtle.verify,hold={key:undefined,gate:Promise.withResolvers()};
    subtle.verify=async function(...args){if(args[1]===hold.key)await hold.gate.promise;return verify.apply(subtle,args);};
    try{await run(hold);}finally{hold.gate.resolve();delete subtle.verify;}
};
const settle=async()=>{for(let turn=0;turn<5;turn++)await new Promise(setImmediate);};
const sent=(f,type)=>f.sent.filter(frame=>frame.type===type).length;

for(const path of ['webtransport','wss-webrtc']){
    test(`${path}: a read reply held until after the notice returns no retired data`,()=>scenario(path,async({peer,frame})=>{
        if(frame.type!=='message.history')return false;
        // The assurance change alone already ends the authority.
        await peer.emit('identity.assurance-changed',{previous:'pseudonymous',current:'anonymous',reason:'authority-retired'});
        await peer.emit('message.history',{messages:[{secret:'retired'}]},frame.id,frame);
        await peer.emit('ack',{},frame.id,frame);await peer.emit('auth.bye',{reason:'authority-retired'});return true;
    },async({room,f})=>{
        await assert.rejects(room.history({limit:1},options()),{kind:'authentication',certainty:'refused'});
        assert.equal(sent(f,'message.history'),1);
        // Nothing after the notice is written to the server.
        await assert.rejects(room.history({limit:1},options()),{kind:'authentication',certainty:'refused'});
        await assert.rejects(room.refresh(options()),{kind:'authentication',certainty:'refused'});
        assert.equal(sent(f,'message.history'),1);assert.equal(sent(f,'conversation.get'),0);
    }));
    for(const close of [false,true])test(`${path}: a sent mutation keeps its original ID and an unknown outcome after the notice${close?' and an immediate close':''}`,()=>scenario(path,async({peer,frame})=>{
        if(frame.type!=='conversation.close')return false;
        await notice(peer);if(close)peer.close();return true;
    },async({client,room,f})=>{
        const key={operationId:'original-close',command:'conversation.close',scope:{conversationId:'room'}};
        await assert.rejects(room.close({reason:'done'},options(key.operationId)),error=>{
            assert.equal(error.kind,'authentication');assert.equal(error.certainty,'uncertain');
            assert.deepEqual(error.operation,key);return true;
        });
        await assert.rejects(room.close({reason:'done'},options('never-sent')),error=>{
            assert.equal(error.kind,'authentication');assert.equal(error.certainty,'refused');
            assert.equal(error.operation.operationId,'never-sent');return true;
        });
        const saved=client.operations.restore({schema:'connect-operation-reference/1',operation_id:key.operationId,
            command:key.command,scope:{conversation_id:'room'}},client.operationKinds.conversation_close);
        await assert.rejects(saved.status(options()),{kind:'authentication',certainty:'refused'});
        assert.equal(sent(f,'conversation.close'),1);assert.equal(sent(f,'operation.get'),0);
    }));
    test(`${path}: losing the connection without a notice is uncertain transport, not a protocol fault`,()=>scenario(path,async({peer,frame})=>{
        if(frame.type!=='conversation.close')return false;
        if(path==='webtransport'){
            // Chrome ends the stream with its own error type, not ours.
            peer.controller.error(new DOMException('Connection lost.','WebTransportError'));
            peer.didClose=true;peer.finish();
        }else peer.close();
        return true;
    },async({room,f})=>{
        await assert.rejects(room.close({reason:'done'},options('original-close')),{kind:'transport-uncertain',certainty:'uncertain'});
        await assert.rejects(room.history({limit:1},options()),{kind:'transport-uncertain',certainty:'read-only'});
        assert.equal(sent(f,'conversation.close'),1);assert.equal(sent(f,'message.history'),0);
    }));
    for(const [end,kind] of [['notice','authentication'],['loss','transport-uncertain']])
        test(`${path}: an open event reader reports ${end} as ${kind}, not as a cancellation`,()=>{let live;return scenario(path,async({peer,frame})=>{
            if(frame.type==='conversation.get'){
                await peer.emit('conversation.snapshot',{revision:0,cursor:'cursor-0',items:[{kind:'conversation',
                    data:{conversation_id:'room',revision:0,closed:false,policy:'persistent'}}],has_more:false},frame.id,frame);
                await peer.emit('ack',{},frame.id,frame);live=peer;return true;
            }
            // The read stays open until the peer ends.
            return frame.type==='conversation.subscribe';
        },async({client,room})=>{
            const reader=room.events({},options());
            try{
                await reader.ready();
                const open=assert.rejects(reader.next(),{kind});
                if(end==='notice')await notice(live);else live.close();
                await open;
                assert.notEqual(client.transport.state,'connected');
                await assert.rejects(reader.next(),{kind});
            }finally{await reader.close();}
        });});
    test(`${path}: a notice behind an unverified frame survives an abrupt end`,()=>holding(hold=>scenario(path,async({peer,frame})=>{
        if(frame.type!=='message.history')return false;
        hold.key=hold.server;
        await peer.emit('error',{code:403,category:'auth',reason:'forbidden'},frame.id,frame);
        await settle();await notice(peer);await settle();
        abort(peer);await settle();hold.gate.resolve();return true;
    },async({room,f})=>{
        hold.server=f.options.server.key;
        await assert.rejects(room.history({limit:1},options()),{kind:'authentication',certainty:'read-only'});
        await settle();
        await assert.rejects(room.close({reason:'done'},options('never-sent')),{kind:'authentication',certainty:'refused'});
        await assert.rejects(room.history({limit:1},options()),{kind:'authentication',certainty:'refused'});
        assert.equal(sent(f,'conversation.close'),0);
    })));
    test(`${path}: a mutation whose write never started is refused, not uncertain`,()=>holding(hold=>{let live;return scenario(path,async({peer,frame})=>{
        if(frame.type!=='operation.get')return false;
        live=peer;await peer.emit('error',{code:404,category:'state',reason:'resource_not_found'},frame.id,frame);return true;
    },async({client,room,f})=>{
        const saved=client.operations.restore({schema:'connect-operation-reference/1',operation_id:'missing',
            command:'conversation.close',scope:{conversation_id:'room'}},client.operationKinds.conversation_close);
        await assert.rejects(saved.status(options()),{kind:'application',certainty:'read-only'});
        // The notice is here, but not yet verified, when the connection ends.
        hold.key=f.options.server.key;await notice(live);await settle();abort(live);
        const unsent=assert.rejects(room.close({reason:'done'},options('never-sent')),error=>{
            assert.equal(error.kind,'authentication');assert.equal(error.certainty,'refused');
            assert.equal(error.operation.operationId,'never-sent');return true;
        });
        await settle();hold.gate.resolve();await unsent;
        assert.equal(sent(f,'conversation.close'),0);
    });}));
    for(const [name,change] of [
        ['a badly signed notice',bytes=>{const at=Buffer.from(bytes).indexOf('authority-retired');bytes=bytes.slice();bytes[at]^=1;return bytes;}],
        ...(path==='webtransport'?[['half a notice',bytes=>bytes.slice(0,bytes.length>>1)]]:[]),
    ])test(`${path}: ${name} is lost transport, not a refusal`,()=>scenario(path,async({peer,frame})=>{
        if(frame.type!=='conversation.close')return false;
        await altered(peer,change);await settle();peer.close();return true;
    },async({room,f})=>{
        await assert.rejects(room.close({reason:'done'},options('original-close')),error=>{
            assert.equal(error.kind,'transport-uncertain');assert.equal(error.certainty,'uncertain');
            assert.equal(error.operation.operationId,'original-close');return true;
        });
        await assert.rejects(room.history({limit:1},options()),{kind:'transport-uncertain',certainty:'read-only'});
        assert.equal(sent(f,'conversation.close'),1);assert.equal(sent(f,'message.history'),0);
    }));
    test(`${path}: a completed step-up does not retire the peer`,()=>scenario(path,async({peer,frame})=>{
        if(frame.type!=='operation.get')return false;
        await peer.emit('identity.assurance-changed',{previous:'pseudonymous',current:'identified',reason:'step-up'});
        await peer.emit('error',{code:404,category:'state',reason:'resource_not_found'},frame.id,frame);return true;
    },async({client})=>{
        const saved=client.operations.restore({schema:'connect-operation-reference/1',operation_id:'missing',
            command:'conversation.close',scope:{conversation_id:'room'}},client.operationKinds.conversation_close);
        await assert.rejects(saved.status(options()),{kind:'application',certainty:'read-only'});
        assert.equal(client.transport.state,'connected');
    }));
}
