// The pre-cut wait for a recorded keyframe; a model, no browser or server pass.
import assert from 'node:assert/strict';
import test from 'node:test';
import {BrowserDeadline} from '../typescript/dist/browser_deadline.js';
import {prearmWebRtcPublicVideoBridge} from '../typescript/dist/browser_webrtc_public_video_readiness.js';
const sleep=ms=>new Promise(resolve=>setTimeout(resolve,ms));
const binding={stream_id:'public-b',mid:'2',primary_ssrc:0,payload_type:96,clock_rate_hz:90000};
const feeding=()=>({operation_record_id:'record',reservation_id:'reservation',binding,bridge_readiness:{nonce:'nonce',expires_at:Date.now()/1000+60}});
async function fixture(run){
 const saved=new Map(),track={id:'track-2',kind:'video',readyState:'live'},abort=new AbortController();let picture;
 const values={MediaStream:class{},document:{createElement:()=>picture={play:async()=>{},pause(){},requestVideoFrameCallback(fn){this.callback=fn;return 1;},cancelVideoFrameCallback(){}}}};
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
test('the server is asked for keyframes when it announces one, not on every local check',()=>fixture(async f=>{
 let asked=0,news=false,recorded;
 const ready=f.lease.bridgeReady(feeding(),async()=>{asked++;return recorded;},()=>{const was=news;news=false;return was;});
 f.frame(9000);await sleep(110);
 assert.equal(asked,1,'several local checks, one question');
 recorded=[9000];news=true;await sleep(60);
 assert.equal(asked,2,'asked again because of the notice');
 const marker=await ready;
 assert.equal(marker.bridge_readiness.decoded_rtp_timestamp,9000);assert.strictEqual(f.owner.expected,marker);
 assert.equal(asked,2);
}));
test('a lost notice only delays the answer',()=>fixture(async f=>{
 let asked=0,recorded;
 const ready=f.lease.bridgeReady(feeding(),async()=>{asked++;return recorded;},()=>false);
 f.frame(9000);await sleep(50);recorded=[9000];
 const marker=await Promise.race([ready,sleep(1500).then(()=>undefined)]);
 assert.equal(marker?.bridge_readiness.decoded_rtp_timestamp,9000);
 assert.equal(asked,2);
}));
test('a keyframe this receiver did not decode does not count',()=>fixture(async f=>{
 let done=false;
 const ready=f.lease.bridgeReady(feeding(),async()=>[1234],()=>true);void ready.then(()=>done=true,()=>{});
 f.frame(9000);await sleep(100);
 assert.equal(done,false);
}));
