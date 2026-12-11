import assert from 'node:assert/strict';
import test from 'node:test';
import {OperationNews,OperationWatches,until} from '../typescript/dist/operation_watch.js';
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

test('a wait for the outcome is not woken by progress on the way there',async()=>{
 const all=new OperationWatches(),watch=all.watch('move',state=>state==='completed');
 const waiting=took(watch.next(1000));setTimeout(()=>all.accept(notice('move')),5);
 assert.ok(await waiting>=35);
 all.accept(notice('move',{},{state:'completed'}));
 assert.ok(await took(watch.next(1000))<20);
});
test('following an operation moves to the new connection and lets go of the old one',async()=>{
 const one=new OperationWatches(),two=new OperationWatches();
 const source=all=>({watchOperation:(id,wants)=>all.watch(id,wants)}),first=source(one),second=source(two);let now=first;
 const news=new OperationNews(()=>now,'move');
 news.follow();one.accept(notice('move'));news.follow();
 assert.ok(await took(news.next(1000))<20);           // following again kept it
 now=second;news.follow();one.accept(notice('move'));
 assert.ok(await took(news.next(1000))>=35);          // the old connection no longer counts
 two.accept(notice('move'));assert.ok(await took(news.next(1000))<20);
 now=undefined;news.follow();assert.ok(await took(news.next(1000))>=35);
 news.close();
});
test('an aborted wait for news ends at once',async()=>{
 const news=new OperationNews(()=>undefined,'move'),abort=new AbortController();news.follow();
 await took(news.next(1000));                         // 40 ms, then 80 ms
 const waiting=took(news.next(1000,abort.signal));setTimeout(()=>abort.abort(),5);
 assert.ok(await waiting<40);
 assert.ok(await took(news.next(1000,abort.signal))<5);news.close();
});
