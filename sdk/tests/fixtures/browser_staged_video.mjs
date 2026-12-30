import assert from 'node:assert/strict';

// Controlled canvas for component tests only. The first pixel stays transparent
// until a full draw succeeds. Black with opaque alpha is a valid frame.
export function stagedVideo({failure,onDraw}={}) {
 const surfaces=[],draws=[],readbacks=[];
 function createElement(kind){
  assert.equal(kind,'canvas');
  let opaque=false;
  const surface={width:0,height:0,isConnected:false,getContext(type){
   assert.equal(type,'2d');
   if(failure==='context')return null;
   return {drawImage(source,...args){
    assert.deepEqual([surface.width,surface.height],[640,360]);
    assert.deepEqual(args,[0,0,640,360]);
    assert.ok(source&&!source.closed);
    draws.push(source);
    onDraw?.(source);
    if(failure==='draw')throw Error('Controlled draw refusal');
    opaque=failure!=='empty';
   },getImageData(...args){
    assert.deepEqual(args,[320,180,1,1]);
    readbacks.push(surface);
    if(failure==='tainted')throw new DOMException('Controlled taint','SecurityError');
    return {data:new Uint8ClampedArray([0,0,0,opaque?255:0])};
   }};
  }};
  surfaces.push(surface);
  return surface;
 }
 function withDocument(callback){
  const saved=Object.getOwnPropertyDescriptor(globalThis,'document');
  Object.defineProperty(globalThis,'document',{configurable:true,value:{createElement}});
  try{return callback();}
  finally{if(saved)Object.defineProperty(globalThis,'document',saved);else delete globalThis.document;}
 }
 return {surfaces,draws,readbacks,createElement,withDocument};
}
