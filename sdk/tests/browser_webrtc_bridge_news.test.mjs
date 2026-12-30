// The pre-cut wait for a recorded keyframe; a model, no browser or server pass.
import assert from 'node:assert/strict';
import test from 'node:test';
import {OperationWatch} from '../typescript/dist/operation_watch.js';
import {BrowserDeadline} from '../typescript/dist/browser_deadline.js';
import {prearmWebRtcPublicVideoBridge} from '../typescript/dist/browser_webrtc_public_video_readiness.js';
const sleep=ms=>new Promise(resolve=>setTimeout(resolve,ms));
const binding={stream_id:'public-b',mid:'2',primary_ssrc:0,payload_type:96,clock_rate_hz:90000};
const feeding=()=>({operation_record_id:'record',reservation_id:'reservation',binding,bridge_readiness:{nonce:'nonce',expires_at:Date.now()/1000+60}});
async function fixture(run){
 const saved=new Map(),track={id:'track-2',kind:'video',readyState:'live'},abort=new AbortController();let picture;
 const values={MediaStream:class{constructor(tracks){this.tracks=tracks;}getVideoTracks(){return this.tracks;}},document:{createElement:kind=>{assert.equal(kind,'video','No pre-cut staging surface');return picture={play:async()=>{},pause(){},requestVideoFrameCallback(fn){this.callback=fn;return 1;},cancelVideoFrameCallback(){}};}}};
 for(const[name,value]of Object.entries(values)){saved.set(name,Object.getOwnPropertyDescriptor(globalThis,name));Object.defineProperty(globalThis,name,{configurable:true,value});}
 const report=new Map([['in',{id:'in',type:'inbound-rtp',kind:'video',ssrc:0,codecId:'codec',framesDecoded:1,keyFramesDecoded:1}],['codec',{id:'codec',type:'codec',mimeType:'video/VP8',clockRate:90000,payloadType:96}]]);
 const role={streamId:'public-b',mid:'2',track,transceiver:{},receiver:{track,getStats:async()=>report}};
 const yes=()=>true,owner={check(){},bridgeEnabled:yes,exactLocalPeer:yes,acceptsPreCutBinding:yes,acceptsBridgeFeeding:yes,negotiated:()=>({binding}),onRetire:()=>()=>{},expectBridgeMarker(value){this.expected=value;}};
 try{
  const lease=await prearmWebRtcPublicVideoBridge(owner,{connectionState:'connected'},{binding:()=>role},new BrowserDeadline(5000),abort.signal,work=>work);
  await run({lease,owner,frame:rtpTimestamp=>picture.callback(0,{width:640,height:360,mediaTime:0,presentedFrames:1,rtpTimestamp})});
  await lease.release();
 }finally{
  abort.abort();
  for(const[name,value]of saved)if(value)Object.defineProperty(globalThis,name,value);else delete globalThis[name];
 }
}
test('an actual frame only checks retained evidence, a notice authorizes another read',()=>fixture(async f=>{
 const moved=new OperationWatch(()=>{});
 let asked=0,recorded;
 const ready=f.lease.bridgeReady(feeding(),async()=>{asked++;return recorded;},moved);
 await new Promise(setImmediate);
 f.frame(9000);
 await sleep(205);
 assert.equal(asked,1);
 recorded=[9000];moved.notify();
 const marker=await ready;
 assert.equal(marker.bridge_readiness.decoded_rtp_timestamp,9000);assert.strictEqual(f.owner.expected,marker);
 assert.equal(asked,2);
}));
test('silent keyframe loss cannot fabricate a bridge proof or trigger a periodic status read',()=>fixture(async f=>{
 let asked=0,recorded;
 const source=feeding();
 source.bridge_readiness.expires_at=(Date.now()+270)/1000;
 const ready=f.lease.bridgeReady(source,async()=>{asked++;return recorded;},new OperationWatch(()=>{}));
 f.frame(9000);await new Promise(setImmediate);recorded=[9000];
 await assert.rejects(ready,{code:'timeout'});
 assert.equal(asked,1);
 assert.equal(f.owner.expected,undefined);
}));
test('a keyframe this receiver did not decode does not count',()=>fixture(async f=>{
 const moved=new OperationWatch(()=>{});
 const ready=f.lease.bridgeReady(feeding(),async()=>[1234],moved);
 f.frame(9000);await new Promise(setImmediate);
 moved.close();
 await assert.rejects(ready,{code:'closed'});
 assert.equal(f.owner.expected,undefined);
}));
test('an announcement during a retained-keyframe read is consumed once',()=>fixture(async f=>{
 const moved=new OperationWatch(()=>{});
 let asked=0;
 const ready=f.lease.bridgeReady(feeding(),async()=>{
  if(++asked===1){moved.notify();return undefined;}
  return [9000];
 },moved);
 f.frame(9000);
 assert.equal((await ready).bridge_readiness.decoded_rtp_timestamp,9000);
 assert.equal(asked,2);
}));
