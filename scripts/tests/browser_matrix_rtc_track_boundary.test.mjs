import assert from 'node:assert/strict';
import test from 'node:test';
import {rtcTrackBoundary} from '../lib/browser_matrix_rtc_track_boundary.mjs';

test('native decoder retains each delivered pair despite estimated timestamp jitter', async () => {
    const old=globalThis.MediaStreamTrackProcessor;
    const original=[1000,3900,23500,33800,77500];
    const values=[.25,.5,0,-.125,.75];
    let notify;
    const finished=new Promise(resolve=>{notify=resolve;});
    let read=0,closed=0;
    globalThis.MediaStreamTrackProcessor=class {
        constructor({track,maxBufferSize}) {
            assert.equal(track.kind,'audio');
            assert.equal(maxBufferSize,16);
            this.readable={getReader:()=>({
                read:async()=>{
                    if(read===original.length){notify();return {done:true};}
                    const index=read++;
                    return {done:false,value:{timestamp:original[index],numberOfFrames:480,
                        sampleRate:48000,numberOfChannels:1,
                        copyTo(out){out.fill(values[index]);},close(){closed++;}}};
                },cancel:async()=>{},releaseLock(){}
            })};
        }
    };
    const seen=[];
    const origin=performance.now()-2000;
    const boundary=rtcTrackBoundary(()=>origin);
    try {
        boundary.attach('same-track',{mediaStream:{getAudioTracks:()=>[{kind:'audio'}]}},
            (time,at,samples)=>seen.push({time,at,samples:[...samples]}));
        await finished;
        await boundary.close();
        assert.equal(closed,5);
        assert.deepEqual(seen.map(row=>row.time),[1000,21000]);
        assert.ok(seen.every((row,index)=>row.at>=origin+1000&&(!index||row.at>=seen[index-1].at)));
        assert.deepEqual(seen.flatMap(row=>[row.samples.slice(0,480),row.samples.slice(480)]),
            values.slice(0,4).map(value=>Array(480).fill(value)));
        const [result]=boundary.report();
        assert.equal(result.qualified_window_frames,5);
        assert.equal(result.forwarded_original_frames,4);
        assert.equal(result.direct_zero_frames,1);
        assert.equal(result.bad_direct_timestamp_steps,3);
        assert.equal(result.joined,true);
        assert.equal(result.error,null);
    } finally {
        if(old===undefined)delete globalThis.MediaStreamTrackProcessor;
        else globalThis.MediaStreamTrackProcessor=old;
    }
});
