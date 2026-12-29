import {test} from "node:test";
import assert from "node:assert/strict";
import {generateKeyPairSync,createPrivateKey,sign,verify,webcrypto} from "node:crypto";
import {fixtureBrowserSigning,fixturePrivateJwk,fixtureServerJwk} from "../lib/browser_matrix_keys.mjs";
test("RFC5958 Ed25519 fixture normalization preserves the actual signing key and enrolled public binding",async()=>{
    const {privateKey,publicKey}=generateKeyPairSync("ed25519"),original=privateKey.export({format:"jwk"});
    const raw=Buffer.from(original.x,"base64url"),seed=Buffer.from(original.d,"base64url");
    const v2=Buffer.concat([Buffer.from("3051020101300506032b657004220420","hex"),seed,Buffer.from("812100","hex"),raw]);
    const normalized=fixturePrivateJwk(v2,"EdDSA",raw);
    assert.ok(normalized.d===original.d&&normalized.x===original.x);
    const restored=createPrivateKey({key:normalized,format:"jwk"});
    const body=Buffer.from("original synthetic browser command");assert.equal(verify(null,body,publicKey,sign(null,body,restored)),true);
    assert.ok((await fixtureServerJwk(raw,"EdDSA")).x===original.x);
    assert.throws(()=>fixturePrivateJwk(v2,"EdDSA",Buffer.alloc(32)));
    assert.throws(()=>fixturePrivateJwk(Buffer.concat([v2,Buffer.from([0])]),"EdDSA",raw));
});
test("standard ES256 fixture import checks the declared cohort and exact enrolled public key",async()=>{
    const {privateKey}=generateKeyPairSync("ec",{namedCurve:"P-256"}),original=privateKey.export({format:"jwk"});
    const raw=Buffer.concat([Buffer.from([4]),Buffer.from(original.x,"base64url"),Buffer.from(original.y,"base64url")]);
    const encoded=privateKey.export({format:"der",type:"pkcs8"});
    const imported=fixturePrivateJwk(encoded,"ES256",raw);assert.ok(imported.d===original.d);
    assert.ok((await fixtureServerJwk(raw,"ES256")).y===original.y);
    assert.throws(()=>fixturePrivateJwk(encoded,"EdDSA",raw));
    const changed=Buffer.from(raw);changed[1]^=1;assert.throws(()=>fixturePrivateJwk(encoded,"ES256",changed));
});

function ringFixture() {
    const {privateKey,publicKey}=generateKeyPairSync("ed25519");
    const {d,x}=privateKey.export({format:"jwk"});
    const der=Buffer.concat([Buffer.from("3051020101300506032b657004220420","hex"),
        Buffer.from(d,"base64url"),Buffer.from("812100","hex"),Buffer.from(x,"base64url")]);
    return {der,publicKey};
}

test("browser_setup signing DER reaches a nonextractable page signer for both installed cohorts",async()=>{
    const message=Buffer.from("synthetic browser fixture");
    for(const algorithm of ["EdDSA","ES256"]){
        const ed=algorithm==="EdDSA";
        const pair=ed?ringFixture():generateKeyPairSync("ec",{namedCurve:"P-256"});
        const der=ed?pair.der:pair.privateKey.export({format:"der",type:"pkcs8"});
        const part=fixtureBrowserSigning({algorithm,key_id:"fixture",key:der.toString("base64url")});
        assert.deepEqual(Object.keys(part).sort(),["algorithm","jwk","key_id"]);
        assert.equal(part.algorithm,algorithm);
        assert.equal(part.key_id,"fixture");
        const params=ed?{name:"Ed25519"}:{name:"ECDSA",namedCurve:"P-256"};
        const signer=await webcrypto.subtle.importKey("jwk",part.jwk,params,false,["sign"]);
        assert.equal(signer.extractable,false);
        const signature=await webcrypto.subtle.sign(ed?params:{name:"ECDSA",hash:"SHA-256"},signer,message);
        const verifier=ed?pair.publicKey:{key:pair.publicKey,dsaEncoding:"ieee-p1363"};
        assert.ok(verify(ed?null:"sha256",message,verifier,Buffer.from(signature)));
    }
});

test("installed signing rejects corrupt or mismatched fixtures without reporting key material",()=>{
    const {der}=ringFixture();
    const changed=Buffer.from(der);
    changed[changed.length-1]^=1;
    const key=der.toString("base64url");
    for(const signing of [
        {algorithm:"EdDSA",key:changed.toString("base64url")},
        {algorithm:"EdDSA",key:der.subarray(0,-1).toString("base64url")},
        {algorithm:"EdDSA",key:key+"!"},
        {algorithm:"ES256",key},
        {algorithm:"other",key},
    ]){
        assert.throws(()=>fixtureBrowserSigning(signing),error=>
            error.message==="Invalid browser signing fixture"&&error.cause===undefined);
    }
});
