// Installed before SDP on one real receiver of the handoff candidate.
export async function withholdFirstEncodedUnit(transformer, held, release, forwarded) {
    const track = transformer.options.track;
    if (track !== 'audio' && track !== 'video') throw Error('unexpected decoder hold track');
    let opened = false;
    await transformer.readable.pipeThrough(new TransformStream({
        async transform(frame, output) {
            if (opened) { output.enqueue(frame); return; }
            // A delta cannot initialize a fresh VP8 decoder. Hold the original keyframe.
            if (track === 'video' && frame.type !== 'key') return;
            const original = {track, frame_type: track === 'video' ? frame.type : 'audio',
                rtp_timestamp: frame.timestamp, bytes: frame.data.byteLength};
            if (!original.bytes) throw Error('empty encoded unit cannot prove decoder readiness');
            if (!Number.isInteger(original.rtp_timestamp)) throw Error('missing original encoded RTP timestamp');
            held(original);
            await release;
            output.enqueue(frame);
            opened = true;
            forwarded(original);
        }
    })).pipeTo(transformer.writable);
}

if (typeof globalThis.postMessage === 'function' && typeof globalThis.document === 'undefined') {
    let resume, attached = false;
    const release = new Promise(resolve => { resume = resolve; });
    globalThis.onmessage = event => {
        if (event.data === 'release') resume();
    };
    globalThis.onrtctransform = event => {
        if (attached) throw Error('duplicate receiver transform');
        attached = true;
        const notify = stage => value => globalThis.postMessage({stage, value});
        void withholdFirstEncodedUnit(event.transformer, notify('held'), release, notify('forwarded'))
            .catch(error => notify('failed')(String(error.message)));
    };
}
