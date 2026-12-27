import { test } from 'node:test';
import assert from 'node:assert/strict';
import { fixture } from './fixtures/browser_control_peer.mjs';
import { BrowserClient } from '../typescript/dist/browser_client.js';
import { BrowserHandoffReceipt, receiptTrackDigest, reserveReceipt, receiptFor, publicationProfile, receiverOverlapProfile } from '../typescript/dist/browser_handoff_receipts.js';
import { envelope } from '../typescript/dist/uctp_wire.js';
import { createHash } from 'node:crypto';

const descriptor = { handoff_profiles: [publicationProfile] };
const scope = { conversationId:'room', sessionId:'session', targetConnectionId:'receiver',
    operationId:'move', publicationId:'cut', targetGeneration:4, ownerIncarnation:'writer',
    trackSetDigest:'a'.repeat(64) };
const outer = {cid:'room',sid:'session',connid:'receiver',operation_id:'move'};
const identity = {profile:publicationProfile,operation_id:'move',publication_id:'cut',notice_id:'notice',effect_id:'effect',
    target_connection_id:'receiver',target_generation:4,owner_incarnation:'writer',track_set_sha256:'a'.repeat(64)};
const notice = (change={},extra={}) => envelope('handoff.published',{...identity,remaining_ms:5000,...change},{...outer,...extra});
const bounded = async condition => {
    const until = performance.now() + 750;
    while (!condition() && performance.now() < until) await new Promise(resolve=>setTimeout(resolve,1));
    assert.ok(condition());
};

test('authenticated physical receiver re-acks a fresh alias for the exact original cut', async () => {
    await fixture(async f => {
        const client=await BrowserClient.open({...f.options,publicationReceipts:true});
        try {
            assert.ok(client.negotiatedPublicationReceipts);
            assert.deepEqual({...f.sent[0].payload.capabilities},descriptor);
            assert.deepEqual({...f.sent[1].payload.capabilities},descriptor);
            const stop=reserveReceipt(client,scope,performance.now()+5000,()=>true);
            const emit=(remaining_ms)=>f.socket().emit('handoff.published',{...identity,remaining_ms},undefined,outer);
            const first=await emit(4900);
            const acks=()=>f.sent.filter(frame=>frame.type==='handoff.received');
            await bounded(()=>acks().length===1);
            const second=await emit(4700);
            await bounded(()=>acks().length===2);
            assert.deepEqual(acks().map(x=>x.in_reply_to),[first.id,second.id]);
            assert.notEqual(acks()[0].id,acks()[1].id);
            for(const ack of acks()) {
                assert.deepEqual({...ack.payload},{...identity,status:'received'});
                assert.deepEqual([ack.cid,ack.sid,ack.connid,ack.operation_id],Object.values(outer));
            }
            await assert.rejects(client.send('handoff.received',acks()[0].payload,outer),/original receiver/);
            assert.throws(()=>client.begin('handoff.received',acks()[0].payload,outer),/original receiver/);
            stop(); assert.equal(receiptFor(client,scope.operationId),undefined);
        } finally { await client.shutdown(); }
    },{challengeProfiles:[publicationProfile],sessionProfiles:[publicationProfile],handler:({frame})=>frame.type==='handoff.received'});
});

test('missing or unrequested negotiated receipts never enable a physical receiver', async () => {
    for(const [requested,challengeProfiles,sessionProfiles] of [
        [true,undefined,undefined],[true,[publicationProfile],undefined],
        [true,[publicationProfile],['other']],[false,[publicationProfile],[publicationProfile]],
    ]) await fixture(async f=>{
        await assert.rejects(BrowserClient.open({...f.options,publicationReceipts:requested}),/required handoff|authenticate/);
        assert.equal(f.sent.some(x=>x.type==='handoff.received'),false);
    },{challengeProfiles,sessionProfiles});
    await fixture(async f=>{
        const c=await BrowserClient.open(f.options);
        assert.equal(c.negotiatedPublicationReceipts,false);
        assert.equal('capabilities' in f.sent[1].payload,false);
        await c.shutdown();
    });
});

test('scope, generation, signup, fixed local authority and six envelope aliases fence receipt handling', () => {
    let current=true;
    const owner=new BrowserHandoffReceipt(scope,performance.now()+5000,()=>current);
    for (const [key,value] of Object.entries({operation_id:'other',publication_id:'other',target_connection_id:'other',
        target_generation:5,owner_incarnation:'different',track_set_sha256:'b'.repeat(64),profile:'other',remaining_ms:5001}))
        assert.equal(owner.accept(notice({[key]:value})),undefined,key);
    for(const k of ['cid','sid','connid','operation_id','in_reply_to'])
        assert.equal(owner.accept(notice({},{[k]:'foreign'})),undefined,k);
    assert.equal(owner.accept(notice({unexpected:true})),undefined);
    const first=notice();
    assert.equal(owner.accept(first).in_reply_to,first.id);
    assert.equal(owner.accept(first),undefined);
    for(const k of ['effect_id','notice_id']) assert.equal(owner.accept(notice({[k]:'another'})),undefined,k);
    for(let n=1;n<6;n++) assert.ok(owner.accept(notice()));
    assert.equal(owner.accept(notice()),undefined);
    current=false; assert.equal(owner.active(),false);
    assert.equal(new BrowserHandoffReceipt(scope,performance.now()-1,()=>true).accept(notice()),undefined);
});

test('track digest binds actual receiver incarnation, codec and revision in ASCII stream order', async () => {
    const v={stream_id:'v',stream_generation:1,stream_revision:3,physical_receiver_incarnation:'track-v',codec_binding_id:'vp8.120.2',medium:'video'};
    const a={...v,stream_id:'a',physical_receiver_incarnation:'track-a',codec_binding_id:'opus.111.0',medium:'audio'};
    const bytes=JSON.stringify([a,v].map(t=>Object.fromEntries(Object.entries(t).sort(([l],[r])=>l < r ? -1 : 1))));
    const digest=await receiptTrackDigest([v,a]);
    assert.equal(digest,createHash('sha256').update(bytes).digest('hex'));
    await assert.rejects(receiptTrackDigest([v,{...v,medium:'audio'}]),/distinct stream/);
    await assert.rejects(receiptTrackDigest([]),/distinct stream/);
    for(const changed of [{...v,stream_revision:4},{...v,physical_receiver_incarnation:'old'},{...v,codec_binding_id:'vp8.121.2'}])
        assert.notEqual(await receiptTrackDigest([a,changed]),digest);
});

test('queued receipt expires at the earliest local bound and retirement cancels its write guard', async () => {
    const peer={}, until=performance.now()+5000;
    const stop=reserveReceipt(peer,scope,until,()=>true);
    const owner=receiptFor(peer,scope.operationId);assert.ok(owner);
    assert.ok(owner.accept(notice({remaining_ms:8})));
    assert.ok(owner.accept(notice({remaining_ms:4500})));
    await new Promise(resolve=>setTimeout(resolve,15));
    assert.equal(owner.active(),false); assert.equal(owner.accept(notice()),undefined);
    stop();
    const stopNext=reserveReceipt(peer,scope,until,()=>true);
    const next=receiptFor(peer,scope.operationId);
    assert.ok(next.accept(notice())); stopNext();
    assert.equal(next.active(),false); assert.equal(receiptFor(peer,scope.operationId),undefined);
});

test('one signed physical preparation cannot evict another even before either is ready', () => {
    const peer={}, until=performance.now()+5000;
    const stops=Array.from({length:16},(_,i)=>reserveReceipt(peer,{...scope,operationId:'op'+i},until,()=>false));
    assert.throws(()=>reserveReceipt(peer,scope,until,()=>true),/capacity/);
    assert.throws(()=>reserveReceipt(peer,{...scope,operationId:'op3'},until,()=>true),/capacity/);
    stops[3]();
    const stop=reserveReceipt(peer,scope,until,()=>true);
    assert.ok(receiptFor(peer,scope.operationId).active());
    stop(); stops.forEach(close=>close());
});

test('CO-R043 signed takeover names the accepted publication and is sent once', () => {
    const owner=new BrowserHandoffReceipt(scope,performance.now()+5000,()=>true);
    assert.equal(owner.present(['public-b']),undefined,'no takeover before an accepted publication notice');
    assert.ok(owner.accept(notice()));
    for(const bad of [[],['a','a'],['bad id!'],Array.from({length:17},(_,i)=>'t'+i)])
        assert.equal(owner.present(bad),undefined,JSON.stringify(bad));
    const frame=owner.present(['public-b','public-a']);
    assert.equal(frame.type,'handoff.presented');
    assert.equal(frame.in_reply_to,undefined);
    assert.deepEqual({...frame.payload},{...identity,presented_track_ids:['public-a','public-b']});
    assert.deepEqual([frame.cid,frame.sid,frame.connid,frame.operation_id],Object.values(outer));
    assert.equal(owner.present(['public-b']),undefined,'a takeover is sent at most once');
    const expired=new BrowserHandoffReceipt(scope,performance.now()+5000,()=>false);
    assert.equal(expired.present(['public-b']),undefined);
});

test('CO-R043 a picture presented before its notice still sends one signed takeover', async () => {
    const both=[publicationProfile,receiverOverlapProfile];
    await fixture(async f=>{
        const client=await BrowserClient.open({...f.options,publicationReceipts:true,receiverOverlap:true});
        try {
            const stop=reserveReceipt(client,scope,performance.now()+5000,()=>true);
            const sent=()=>f.sent.filter(frame=>frame.type.startsWith('handoff.')).map(frame=>frame.type);
            client.reportHandoffPresented('move',['public-b']);
            for(const remaining_ms of [4900,4700]) await f.socket().emit('handoff.published',{...identity,remaining_ms},undefined,outer);
            await bounded(()=>sent().length===3);
            assert.deepEqual(sent(),['handoff.received','handoff.presented','handoff.received']);
            const presented=f.sent.find(frame=>frame.type==='handoff.presented');
            assert.deepEqual({...presented.payload},{...identity,presented_track_ids:['public-b']});
            client.reportHandoffPresented('move',['public-b']);
            await f.socket().emit('handoff.published',{...identity,remaining_ms:4500},undefined,outer);
            await bounded(()=>sent().length===4);
            assert.equal(sent().filter(type=>type==='handoff.presented').length,1);
            stop();
        } finally { await client.shutdown(); }
    },{challengeProfiles:both,sessionProfiles:both,handler:({frame})=>frame.type.startsWith('handoff.')});
});

test('CO-R043 receiver overlap is offered only with receipts and must be echoed exactly', async () => {
    const both=[publicationProfile,receiverOverlapProfile];
    await fixture(async f=>{
        await assert.rejects(BrowserClient.open({...f.options,receiverOverlap:true}));
        await assert.rejects(BrowserClient.open({...f.options,publicationReceipts:true,receiverOverlap:'yes'}));
        assert.equal(f.sent.length,0,'invalid overlap options never reach the wire');
    });
    await fixture(async f=>{
        const c=await BrowserClient.open({...f.options,publicationReceipts:true,receiverOverlap:true});
        try {
            assert.deepEqual([...f.sent[0].payload.capabilities.handoff_profiles],both);
            assert.equal(c.negotiatedReceiverOverlap,true);
        } finally { await c.shutdown(); }
    },{challengeProfiles:both,sessionProfiles:both});
    for(const [challengeProfiles,sessionProfiles] of [[[publicationProfile],[publicationProfile]],[both,[publicationProfile]],[[publicationProfile],both]])
        await fixture(async f=>{
            await assert.rejects(BrowserClient.open({...f.options,publicationReceipts:true,receiverOverlap:true}),/required handoff|authenticate/);
        },{challengeProfiles,sessionProfiles});
    await fixture(async f=>{
        const c=await BrowserClient.open({...f.options,publicationReceipts:true});
        try { assert.equal(c.negotiatedReceiverOverlap,false); } finally { await c.shutdown(); }
    },{challengeProfiles:[publicationProfile],sessionProfiles:[publicationProfile]});
});
