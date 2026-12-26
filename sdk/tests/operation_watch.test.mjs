import assert from 'node:assert/strict';
import test from 'node:test';
import {OperationNews,OperationWatches} from '../typescript/dist/operation_watch.js';
const notice=(operation_id,extra={},payload={})=>({v:2,type:'operation.updated',id:'n',ts:'t',operation_id,payload:{operation_id,state:'preparing',revision:2,...payload},...extra});
const clock = t => {
    t.mock.timers.enable({apis: ['setTimeout']});
    return async ms => {
        t.mock.timers.tick(ms);
        // Drain the promises returned by watch.next and the abort wrapper.
        await new Promise(setImmediate);
    };
};
test('a notice wakes only its operation and a wake during the read is retained', async t => {
    const tick = clock(t);
    const all = new OperationWatches(), mine = all.watch('move'), other = all.watch('other');
    assert.equal(all.accept(notice('move')), true);
    await mine.next(1000);
    let count = 0;
    const waiting = mine.next(1000).then(() => count++);
    const unaffected = other.next(1000).then(() => count++);
    await tick(200);
    assert.equal(count, 0);
    all.accept(notice('move'));
    await waiting;
    assert.equal(count, 1);
    await tick(800);
    await unaffected;
    assert.equal(count, 2);
});
test('an idle operation has one genuine deadline and no backoff wakeups', async t => {
    const tick = clock(t);
    const all = new OperationWatches(), watch = all.watch('move');
    let woke = false;
    const waiting = watch.next(60000).then(() => {woke = true;});
    await tick(59999);
    assert.equal(woke, false);
    await tick(1);
    await waiting;
    assert.equal(woke, true);
});
test('replies, journal hints and full records are left to their owners',()=>{
 const all=new OperationWatches();
 for(const frame of [notice('move',{in_reply_to:'r'}),notice('move',{},{journal_hint:true}),notice('move',{},{record_id:'record'}),{...notice('move'),type:'session.ended'}])assert.equal(all.accept(frame),false);
 assert.equal(all.accept(notice('nobody-waits')),true);
});
test('a returning consultation keeps its news and wakes no waiter of the consult operation',()=>{
 const all=new OperationWatches(),watch=all.watch('consult');
 const consultation={state:'returning',connection_id:'agent-browser',remote_continuing:true};
 assert.equal(all.accept(notice('consult',{},{record_id:'record',state:'completed',consultation})),false);
 assert.equal(watch.take(),false);
 watch.close();
});
test('a crossed or malformed progress hint cannot release an operation waiter',()=>{
 const all=new OperationWatches(),watch=all.watch('move');
 for(const fields of [{operation_id:'foreign'},{revision:0.5},{revision:-1},{revision:'1'},{state:null},{extra:'unknown'}]){
  assert.equal(all.accept(notice('move',{},fields)),false);
  assert.equal(watch.take(),false);
 }
 watch.close();
});
test('a busy caller coalesces notices and accepts the same revision again after a read', async () => {
    const all = new OperationWatches(), watch = all.watch('move');
    assert.equal(watch.take(), false);
    all.accept(notice('move'));
    all.accept(notice('move'));
    assert.equal(watch.take(), true);
    assert.equal(watch.take(), false);
    all.accept(notice('move'));
    await watch.next(1000);
    assert.equal(watch.take(), false);
});
test('a wait for the outcome ignores unrelated readiness progress', async t => {
    const tick = clock(t);
    const all = new OperationWatches(), watch = all.watch('move', state => state === 'completed');
    let woke = false;
    const waiting = watch.next(1000).then(() => {woke = true;});
    all.accept(notice('move'));
    await tick(999);
    assert.equal(woke, false);
    all.accept(notice('move', {}, {state:'completed'}));
    await waiting;
    assert.equal(woke, true);
});
test('disconnect wakes a parked wait and reconnect rearms only the new physical', async t => {
    const tick = clock(t);
    const one = new OperationWatches(), two = new OperationWatches();
    const source = all => ({watchOperation:(id,wants) => all.watch(id,wants)});
    const opened = new AbortController();
    let now = source(one);
    const news = new OperationNews(() => now,'move',undefined,() => opened.signal);
    assert.equal(news.follow(), true);
    one.accept(notice('move'));
    news.follow();
    await news.next(1000);
    const waiting = news.next(1000);
    now = undefined;
    one.close();
    await waiting;
    assert.equal(news.follow(), false);
    let count = 0;
    const reconnect = news.next(1000).then(() => count++);
    await tick(900);
    assert.equal(count, 0);
    now = source(two);
    opened.abort();
    await reconnect;
    assert.equal(news.follow(), true);
    const resumed = news.next(1000).then(() => count++);
    one.accept(notice('move'));
    await tick(900);
    assert.equal(count, 1);
    two.accept(notice('move'));
    await resumed;
    assert.equal(count, 2);
    news.close();
});
test('abort and close release a disconnected wait without a timer tick', async t => {
    clock(t);
    const news = new OperationNews(() => undefined,'move'), abort = new AbortController();
    news.follow();
    const waiting = news.next(1000,abort.signal);
    abort.abort();
    await waiting;
    await news.next(1000,abort.signal);
    const closing = news.next(1000);
    news.close();
    await closing;
});
test('retiring a physical releases all operation followers', async t => {
    clock(t);
    const all = new OperationWatches();
    const watches = [all.watch('move'), all.watch('move'), all.watch('other')];
    const waiting = Promise.all(watches.map(w => w.next(1000)));
    all.close();
    await waiting;
    all.accept(notice('move'));
    for (const w of watches) assert.equal(w.take(), false);
});
