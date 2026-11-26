// Diagnostics of original samples. They never substitute for decoded quality.
export function pcmBoundary(samples) {
    if(samples.length!==960||!samples.every(Number.isFinite))throw Error('Actual finite mono20ms PCM required');
    let zero=0,longest=0,near=0,largestStep=0,peak=0,leading=0,trailing=0;
    const rms1ms=[];
    for(let at=0;at<960;at+=48){let energy=0;for(let i=at;i<at+48;i++)energy+=samples[i]**2;rms1ms.push(Math.sqrt(energy/48));}
    const rms2ms=Array.from({length:10},(_,i)=>Math.sqrt((rms1ms[i*2]**2+rms1ms[i*2+1]**2)/2));
    for(let i=0;i<960;i++){
        const value=samples[i];zero=value===0?zero+1:0;longest=Math.max(longest,zero);
        if(Math.abs(value)<=1e-8)near++;peak=Math.max(peak,Math.abs(value));
        if(i)largestStep=Math.max(largestStep,Math.abs(value-samples[i-1]));
    }
    while(leading<960&&samples[leading]===0)leading++;
    while(trailing<960&&samples[959-trailing]===0)trailing++;
    return {sample_count:960,sample_rate:48000,rms_1ms:rms1ms,rms_2ms:rms2ms,
        longest_exact_zero_run_samples:longest,leading_exact_zero_samples:leading,trailing_exact_zero_samples:trailing,
        near_zero_samples:near,near_zero_absolute_limit:1e-8,maximum_absolute_sample_step:largestStep,
        absolute_peak:peak,first_sample:samples[0],last_sample:samples[959]};
}

/** Bounded retained output from original WebTransport decoder callbacks.
 * Copies are diagnostic and preserve distinct physical and RTP clock epochs. */
export function webTransportPcmFacts() {
    const limit=8,ownerLimit=10,owners=new Map(),events=[];
    let omitted=0,closed=false;
    const firstObserved=[],timestampSteps=[];
    let omittedTimestampSteps=0;
    const copy=row=>({timestamp_us:row.timestamp,callback_ms:row.at,
        rtp_timestamp:row.rtp,rtp_sequence:row.sequence,samples:Array.from(row.samples),
        ...(row.opus?{opus:Array.from(row.opus)}:{})});
    return {
        observe({owner,timestamp,at,samples,native,sourceIdentified}){
            if(closed||typeof sourceIdentified!=='boolean'||!native?.identity
                ||!Number.isSafeInteger(native.rtpTimestamp)||samples.length!==960)return;
            const identity=native.identity, key=JSON.stringify([
                identity.physical_incarnation,identity.connection_generation,identity.stream_generation,native.ssrc
            ]);
            let previous=owners.get(owner);
            if(!previous){
                if(owners.size===ownerLimit){omitted++;return;}
                previous={samples:new Float32Array(960)};
                owners.set(owner,previous);
            }
            const rtp=native.rtpTimestamp;
            const rtpStep=(rtp-previous.rtp)>>>0;
            const contiguous=previous.key===key&&rtpStep===960
                &&timestamp-previous.timestamp===20000;
            const payload=native.originalOpusPayload;
            const opus=payload instanceof Uint8Array&&payload.length>0&&payload.length<=1160
                ?payload.slice():null;
            const row={timestamp,at,rtp,samples,sequence:native.rtpSequence,opus};
            const clock=()=>({physical_incarnation:identity.physical_incarnation,
                connection_generation:identity.connection_generation,stream_generation:identity.stream_generation,
                ssrc:native.ssrc});
            // Keep both original packets for a large RTP clock step even when
            // the decoded identity still passes. A sequence gap or a different
            // clock epoch cannot certify consecutive media here.
            if(previous.key===key&&previous.opus&&opus&&rtpStep>=2880&&rtpStep<0x80000000
                &&Number.isInteger(previous.sequence)&&Number.isInteger(row.sequence)
                &&((row.sequence-previous.sequence)&0xffff)===1){
                if(timestampSteps.length===limit)omittedTimestampSteps++;
                else timestampSteps.push({owner,clock:clock(),rtp_step:rtpStep,
                    before:copy(previous),current:copy(row),current_source_identified:sourceIdentified});
            }
            if(previous.key!==key&&opus){
                if(firstObserved.length===ownerLimit*2)omitted++;
                else firstObserved.push({owner,ssrc:native.ssrc,frame:copy(row)});
            }
            if(previous.pending!==undefined){
                const event=events[previous.pending];
                event.after=contiguous?copy(row):null;
                event.after_status=contiguous?'captured':'discontinuous';
            }
            let pending;
            if(!sourceIdentified){
                if(events.length===limit)omitted++;
                else{
                    pending=events.length;
                    events.push({owner,clock:clock(),before:contiguous?copy(previous):null,current:copy(row),
                        after:null,after_status:'not-yet-observed'});
                }
            }
            previous.samples.set(samples);
            Object.assign(previous,{key,pending,timestamp,at,rtp,sequence:row.sequence,opus});
        },
        report(){return {profile:'connect/original-webtransport-suspect-pcm/1',limit,owner_limit:ownerLimit,omitted,
            scope:'Original WebCodecs output copied at public observations. No quality credit or inferred sender identity.',
            first_observed:structuredClone(firstObserved),events:structuredClone(events),
            timestamp_steps:structuredClone(timestampSteps),omitted_timestamp_steps:omittedTimestampSteps};},
        close(){closed=true;owners.clear();},
    };
}

export class MatrixMediaStages {
    constructor(){this.owners=new Map();this.overflow=false;}
    owner(connection,index){
        let row=this.owners.get(connection);
        if(!row){
            if(this.owners.size>=10){this.overflow=true;return null;}
            row={connection,index,audio_input:0,audio_accepted:0,video_input:0,video_accepted:0,
                last_audio_timestamp_us:null,audio_timestamp_gaps:0,nonforward_audio_timestamps:0,
                maximum_audio_timestamp_step_us:0,last_sample:null,maximum_cross_block_sample_step:0,
                suspect_audio:[],omitted_suspect_audio:0,snapshots:[],last_second:null};
            this.owners.set(connection,row);
        }
        return row;
    }
    snapshot(row, at, peer, refusal = false) {
        const second = Math.floor(at), sameSecond = row.last_second === second;
        if (sameSecond && !refusal) return;
        if (!sameSecond && row.snapshots.length >= 63) { this.overflow = true; return; }
        const routes = peer?.routeDiagnostics?.filter(route => route.connectionId === row.connection).slice(0,16) ?? null;
        const videoEncoders = routes?.filter(route => route.kind === 'video' && route.encoding).map(route => ({
            stream_id:route.streamId,
            encoding:Object.fromEntries(['inputCalls','acceptedFrames','nativeOutputs','forwardedOutputs',
                'stoppedRefusals','queueRefusals','timestampRefusals','rateRefusals','suspendedRefusals',
                'outputRateDrops','outputWaitingForKeyDrops','maxEncoderQueue',
                'lastInputTimestampUs','lastEncodedTimestampUs'].map(key => [key, route.encoding[key]]))
        })) ?? [];
        const snapshot = {callback_seconds:at, peer:peer?.diagnostics ?? null, routes, video_encoders:videoEncoders};
        if (sameSecond) row.snapshots[row.snapshots.length - 1] = snapshot;
        else row.snapshots.push(snapshot);
        row.last_second = second;
    }
    audio(connection,index,timestamp,at,samples,identity,accepted,peer){
        const row=this.owner(connection,index);if(!row)return;row.audio_input++;if(accepted)row.audio_accepted++;
        if(row.last_audio_timestamp_us!==null){
            const delta=timestamp-row.last_audio_timestamp_us;
            if(delta>20000)row.audio_timestamp_gaps++;if(delta<=0)row.nonforward_audio_timestamps++;
            row.maximum_audio_timestamp_step_us=Math.max(row.maximum_audio_timestamp_step_us,delta);
        }
        row.last_audio_timestamp_us=timestamp;
        const cross=row.last_sample===null?null:Math.abs(samples[0]-row.last_sample);
        if(cross!==null)row.maximum_cross_block_sample_step=Math.max(row.maximum_cross_block_sample_step,cross);
        row.last_sample=samples.at(-1);
        if(!identity.identified||identity.rms<.03){
            if(row.suspect_audio.length<32)row.suspect_audio.push({original_timestamp_us:timestamp,callback_seconds:at,
                identity,boundary:pcmBoundary(samples),cross_block_absolute_step:cross,encoder_accepted:accepted,
                codec:peer?.routeDiagnostics?.filter(r=>r.connectionId===connection&&r.kind==='audio').slice(0,4)??null});
            else row.omitted_suspect_audio++;
        }
        this.snapshot(row,at,peer);
    }
    video(connection,index,at,accepted,peer){
        const row=this.owner(connection,index);if(!row)return;row.video_input++;if(accepted)row.video_accepted++;
        this.snapshot(row,at,peer,!accepted);
    }
    report(){return {scope:'Original capture/codec diagnostics only; no media-quality pass',owner_bound:10,
        snapshot_bound_per_owner:63,suspect_bound_per_owner:32,low_rms_diagnostic_limit:.03,overflow:this.overflow,
        owners:[...this.owners.values()].map(({last_sample,last_second,...row})=>row)};}
}

export function browserMatrixRtcStages(read=()=>globalThis.connectPeerMediaDiagnostics?.(),{bindingBoundaries=false}={}) {
    if(typeof bindingBoundaries!=='boolean')throw Error('Explicit native binding witness option required');
    let origin=null,timer=null,stopped=false,pending=null,closing,attempts=0;const rows=[],failures=[];
    const stopTimer=()=>{if(timer!==null){clearInterval(timer);timer=null;}};
    const sample=()=>{
        if(stopped||pending)return;
        if(attempts>=64){stopTimer();return;}
        attempts++;const began=performance.now();
        pending=Promise.resolve().then(read).then(value=>{
            if(value===undefined)throw Error('RTC media statistics unavailable');
            if(rows.length<64)rows.push({requested_seconds:(began-origin)/1000,
                completed_seconds:(performance.now()-origin)/1000,peers:value});
        }).catch(()=>{if(failures.length<16)failures.push({at_seconds:(performance.now()-origin)/1000,
            reason:'original-rtc-statistics-unavailable'});}).finally(()=>{pending=null;});
    };
    return {
        start(value){if(origin!==null||stopped||!Number.isFinite(value))throw Error('One original statistics clock');
            origin=value;sample();timer=setInterval(sample,1000);},
        report(){
            const value={scope:'Read-only original RTC statistics; no decoded-quality or delivery pass',sample_bound:64,attempts,
                samples:structuredClone(rows),failures:structuredClone(failures),pending:pending!==null};
            if(bindingBoundaries){
                let terminal={profile:'connect/rtc-native-binding-boundaries/1',origin_ms:origin,complete:false,peers:[]};
                try{const actual=globalThis.connectPeerDiagnostics?.();
                    if(!actual||actual.omitted_peers!==0||!Array.isArray(actual.peers)||actual.peers.length>16)throw Error('Bounded original peers required');
                    terminal={...terminal,complete:true,pending_periodic_statistics_peers:actual.pending_periodic_statistics_peers??[],peers:structuredClone(actual.peers.map(({peer_index,connection_id,terminal_binding,public_binding,receiver_retirement_statistics})=>({peer_index,connection_id,
                            ...(terminal_binding?{terminal_binding}:{}),...(public_binding?{public_binding}:{}),...(receiver_retirement_statistics?{receiver_retirement_statistics}:{})})))};
                }catch{terminal.reason='original-native-binding-export-unavailable';}
                value.binding_boundaries=terminal;
            }
            return value;
        },
        close(){return closing??=(async()=>{
            stopped=true;stopTimer();read=null;
            if(!pending)return {joined:true};let wait;
            const original=pending;
            const joined=await Promise.race([original.then(()=>true),new Promise(resolve=>{wait=setTimeout(()=>resolve(false),500);})]);
            clearTimeout(wait);return {joined,outstanding_original_snapshot:!joined};
        })();},
    };
}
