import assert from 'node:assert/strict';
import test from 'node:test';
import {OperationWatches,until} from '../typescript/dist/operation_watch.js';
const notice=(operation_id,extra={},payload={})=>({v:2,type:'operation.updated',id:'n',ts:'t',operation_id,payload:{operation_id,state:'preparing',revision:2,...payload},...extra});
const took=async work=>{const at=performance.now();await work;return performance.now()-at;};
test('a notice wakes only its own operation, and one that came first is not lost',async()=>{
 const all=new OperationWatches(),mine=all.watch('move'),other=all.watch('other');
 assert.equal(all.accept(notice('move')),true);
 assert.ok(await took(mine.next(1000))<20);          // remembered
 const waiting=took(mine.next(1000));setTimeout(()=>all.accept(notice('move')),5);
 assert.ok(await waiting<35);                         // woken before the 40 ms timer
 assert.ok(await took(other.next(1000))>=35);         // untouched
});
test('without a notice the checks become rarer, and a notice makes them prompt again',async()=>{
 const all=new OperationWatches(),watch=all.watch('move'),waits=[];
 for(let i=0;i<3;i++)waits.push(await took(watch.next(1000)));
 assert.ok(waits[0]>=35&&waits[1]>=75&&waits[2]>=155,waits.join());
 all.accept(notice('move'));await watch.next(1000);
 assert.ok(await took(watch.next(1000))<75);
 assert.ok(await took(watch.next(5))<35);             // the caller's budget wins
});
test('replies, journal hints and full records are left to their owners',()=>{
 const all=new OperationWatches();
 for(const frame of [notice('move',{in_reply_to:'r'}),notice('move',{},{journal_hint:true}),notice('move',{},{record_id:'record'}),{...notice('move'),type:'session.ended'}])assert.equal(all.accept(frame),false);
 assert.equal(all.accept(notice('nobody-waits')),true);
});
test('a passed replay time never causes a busy loop',()=>{
 assert.equal(until(performance.now()-1),Infinity);assert.ok(until(performance.now()+50)>0);
});
test('a caller busy with something else takes a notice once',async()=>{
 const all=new OperationWatches(),watch=all.watch('move');
 assert.equal(watch.take(),false);
 all.accept(notice('move'));all.accept(notice('move'));
 assert.equal(watch.take(),true);assert.equal(watch.take(),false);
 assert.ok(await took(watch.next(1000))>=35);         // already taken
});
