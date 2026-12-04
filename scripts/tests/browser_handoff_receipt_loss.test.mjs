import assert from 'node:assert/strict';
import {test} from 'node:test';
import {dropFirstHandoffReceipt} from '../lib/browser_handoff_receipt_loss.mjs';
import {canonicalJson} from '../../sdk/typescript/dist/uctp_json.js';
import {signEnvelope, verifyEnvelope} from '../../sdk/typescript/dist/uctp_signing.js';

test('only the first signed receiver receipt is lost and retries use the same physical socket', async () => {
    const [server, receiver] = await Promise.all(['server', 'receiver'].map(async keyId => {
        const pair = await crypto.subtle.generateKey('Ed25519', true, ['sign', 'verify']);
        const common = {algorithm: 'EdDSA', keyId, notBefore: 0, expiresAt: Date.now() / 1000 + 60};
        return {signing: {...common, key: pair.privateKey}, trust: {...common, key: pair.publicKey},
            jwk: await crypto.subtle.exportKey('jwk', pair.privateKey)};
    }));
    class Socket extends EventTarget {
        constructor(url) { super(); this.url = url; }
        sent = [];
        send(encoded) { this.sent.push(JSON.parse(encoded)); }
    }
    const hold = Promise.withResolvers(), dropped = Promise.withResolvers();
    const scope = {operation_id: 'operation', cid: 'conversation', sid: 'session', connid: 'target'};
    const track = {stream_id:'video',stream_generation:3,stream_revision:4,physical_receiver_incarnation:'receiver-b',
        codec_binding_id:'vp8.96.2',medium:'video'};
    const digest = Buffer.from(await crypto.subtle.digest('SHA-256',new TextEncoder().encode(canonicalJson([track])))).toString('hex');
    const binding = {profile:'connect/publication-receipt/1', operation_id: scope.operation_id, effect_id:'effect',
        publication_id:'publication',notice_id:'notice',target_connection_id:'target',target_generation:2,
        owner_incarnation:'writer',track_set_sha256:digest};
    const url = 'wss://localhost/connect';
    const loss = await dropFirstHandoffReceipt({Socket, url, operationId: scope.operation_id,
        enrollment:{signing:receiver.signing,server:server.trust},actor:{signing:{jwk:receiver.jwk}},
        verify:verifyEnvelope, canonical:canonicalJson,
        onDropped(value){dropped.resolve(value);return hold.promise;}});
    const ws = new loss.Socket(url);
    const capabilities = {handoff_profiles:[binding.profile]};
    const incoming = frame => ws.dispatchEvent(new MessageEvent('message',{data:JSON.stringify(frame)}));
    ws.send(JSON.stringify({type:'auth.hello',payload:{capabilities}}));
    incoming({type:'auth.session',payload:{capabilities}});
    const ts = new Date().toISOString();
    incoming(await signEnvelope({...scope,ts,type:'connection.answer',id:'answer',
        payload:{replacement_preparation:{readiness:{stream_revision:4}}}},server.signing));
    ws.send(JSON.stringify(await signEnvelope({...scope,ts,type:'connection.offer',id:'B-ready',
        payload:{handoff_receipt_track:track}},receiver.signing)));
    assert.deepEqual(ws.sent.map(f=>f.type),['auth.hello','connection.offer']);
    const controlCount=ws.sent.length;
    async function round(index) {
        const ts = new Date().toISOString();
        const notice = await signEnvelope({...scope,ts,id:'notice-' + index,type:'handoff.published',
            payload:{...binding,remaining_ms:5000-index}},server.signing);
        ws.dispatchEvent(new MessageEvent('message',{data:JSON.stringify(notice)}));
        const ack = await signEnvelope({...scope,ts,id:'ack-' + index,type:'handoff.received',in_reply_to:notice.id,
            payload:{...binding,status:'received'}},receiver.signing);
        ws.send(JSON.stringify(ack));
    }
    await round(1);
    assert.equal((await dropped.promise).acknowledgment,'ack-1');
    await round(2);
    assert.equal(ws.sent.length,controlCount);
    hold.resolve();
    const result = await loss.proof();
    assert.deepEqual(ws.sent.slice(controlCount).map(frame=>frame.id),['ack-2']);
    assert.equal(result.discarded_receipts,1);
    assert.equal(result.first_notice,'notice-1');
    assert.equal(result.retry_notice,'notice-2');
    assert.deepEqual(result.binding,{...binding,status:'received'});
    const renderer = {track:{id:'{receiver-b}'},phase:{binding:{stream_id:'video',stream_generation:3,codec:'vp8',payload_type:96,mid:'2'}},
        release:{floor:{physical_writer_incarnation:'writer'},source_cut_id:'publication',target_connection_id:'target'}};
    assert.equal((await loss.verifyOriginalReceiver(renderer)).track_set_sha256,digest);
    await assert.rejects(loss.verifyOriginalReceiver({...renderer,track:{id:'other-receiver'}}),/actual warmed B track/);
});
