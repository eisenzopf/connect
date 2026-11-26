// Private side-by-side input evidence. The original render graph still owns
// PCM qualification and playback. Each tap borrows its exact existing track.
export function rtcTrackBoundary(measurementOrigin){
    const owners=new Map();
    function attach(connection,source,observeDecoded){
        if(owners.has(connection)||owners.size>=10)return;
        const track=source.mediaStream?.getAudioTracks()[0],Processor=globalThis.MediaStreamTrackProcessor;
        const summary={frames:0,qualified_window_frames:0,direct_zero_frames:0,
            bad_direct_timestamp_steps:0,forwarded_original_frames:0,overwritten_suspects:0,interleaved_graph_witnesses:[],error:null,joined:false};
        owners.set(connection,{summary,latest:[]});
        const owner=owners.get(connection);
        if(track?.kind!=='audio'||typeof Processor!=='function'){
            summary.error='original-decoded-track-observer-unavailable';
            return;
        }
        let reader;
        try{reader=new Processor({track,maxBufferSize:16}).readable.getReader();}
        catch(error){summary.error=error.name;return;}
        let firstTimestamp=null,previousTimestamp=null,previousFrames=null;
        const pcm=new Float32Array(960);
        const pair=observeDecoded?new Float32Array(960):null;
        let pairSamples=0;
        const work=(async()=>{
            try{
                for(;;){
                    const {done,value}=await reader.read();
                    if(done)break;
                    try{
                        const at=performance.now(),count=value.numberOfFrames;
                        if(value.sampleRate!==48000||!value.numberOfChannels||count<1||count>pcm.length
                            ||!Number.isSafeInteger(value.timestamp))
                            throw Error('Invalid original decoded track frame');
                        summary.frames++;
                        const samples=pcm.subarray(0,count);
                        value.copyTo(samples,{planeIndex:0,format:'f32-planar'});
                        firstTimestamp??=value.timestamp;
                        if(pair){
                            if(count!==480)throw Error('Native decoded audio blocks must contain 480 actual samples');
                            pair.set(samples,pairSamples);
                            pairSamples+=count;
                            if(pairSamples===pair.length){
                                // AudioData timestamps on this Chromium reader are estimated
                                // playout times. Join only successive frames from this exact
                                // original reader and count delivered PCM on its own sample
                                // clock. Keep native timestamp gaps and wall callback times
                                // separately. Never fill a missing frame or switch tracks.
                                const pcmTimestamp=firstTimestamp+summary.forwarded_original_frames*10000;
                                observeDecoded(pcmTimestamp,at,pair);
                                summary.forwarded_original_frames+=2;
                                pairSamples=0;
                            }
                        }
                        let square=0,zeros=0;
                        for(const sample of samples){square+=sample*sample;if(sample===0)zeros++;}
                        const gap=previousTimestamp===null?0:value.timestamp-previousTimestamp-previousFrames/0.048;
                        previousTimestamp=value.timestamp;
                        previousFrames=count;
                        const selected=measurementOrigin(connection);
                        const elapsed=Number.isFinite(selected)?(at-selected)/1000:null;
                        if(elapsed===null||elapsed<1||elapsed>=61)continue;
                        summary.qualified_window_frames++;
                        if(zeros===count)summary.direct_zero_frames++;
                        if(Math.abs(gap)>5000)summary.bad_direct_timestamp_steps++;
                        const record={relative_timestamp_us:value.timestamp-firstTimestamp,at_ms:at,count,
                            exact_zero_samples:zeros,rms:Math.sqrt(square/count),gap_us:gap};
                        const latest=owner.latest;
                        if(latest.length===24)latest.shift();
                        latest.push(record);
                        for(const suspect of summary.interleaved_graph_witnesses){
                            if(at>suspect.graph_at_ms&&at-suspect.graph_at_ms<100&&suspect.after.length<16)
                                suspect.after.push(record);
                        }
                    }finally{value.close();}
                }
            }catch(error){summary.error=String(error.message??error).slice(0,96);}
            finally{reader.releaseLock();summary.joined=true;}
        })();
        owner.stop=async()=>{
            if(!summary.joined){try{await reader.cancel();}catch{}}
            await work;
        };
    }
    return {
        attach,
        graph(connection,at,samples){
            const owner=owners.get(connection);
            if(!owner?.latest.length)return;
            let zeros=0,maximum=0;
            for(const sample of samples){
                zeros=sample===0?zeros+1:0;
                maximum=Math.max(zeros,maximum);
            }
            if(maximum<240)return;
            const ledger=owner.summary.interleaved_graph_witnesses;
            if(ledger.length===16){owner.summary.overwritten_suspects++;return;}
            ledger.push({graph_at_ms:at,graph_zero_samples:maximum,
                before:owner.latest.filter(row=>at-row.at_ms<150),after:[]});
        },
        report(){return [...owners].map(([connection,entry])=>({connection,...entry.summary}));},
        async close(){
            await Promise.all([...owners.values()].map(entry=>entry.stop?.()));
            for(const entry of owners.values())entry.latest.length=0;
        },
    };
}
