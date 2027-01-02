// Local Firefox proof. No effect on source codecs, sender, playout, or SDK readiness.
export function candidateDecoderHold({track, remaining, checkpoint, target, operationId}) {
    if (!['audio','video'].includes(track)) throw Error('unexpected held decoder');
    const check = (condition, message) => { if (!condition) throw Error(message); };
    const worker = new Worker('/decoder-track-worker.mjs', {type:'module'});
    const transceivers = new Map();
    let held, forwarded, peer, peerId, restored = false, handoff, failure, lastSiblingDecoded;
    let fail, prematureOffers = 0;
    const failed = new Promise((_, reject) => { fail = reject; });
    failed.catch(() => {});
    const wait = () => new Promise(resolve => setTimeout(resolve, 10));
    const read = async kind => {
        const tx = transceivers.get(kind);
        if (!tx?.mid || !peer) return 0;
        const rows = [...(await peer.getStats()).values()].filter(row => row.type === 'inbound-rtp' &&
            !row.isRemote && row.mid === tx.mid && (row.kind ?? row.mediaType) === kind);
        if (!rows.length) return 0;
        check(rows.length === 1, 'expected one original private inbound RTP stream per MID');
        const row = rows[0];
        check(!row.trackIdentifier || row.trackIdentifier === tx.receiver.track.id, 'inbound stats changed receiver');
        if (kind === 'video') return row.framesDecoded || 0;
        // Exclude synthetic packet-loss concealment as in the production readiness guard.
        return Number.isSafeInteger(row.totalSamplesReceived) && Number.isSafeInteger(row.concealedSamples)
            ? Math.max(0, row.totalSamplesReceived - row.concealedSamples) : 0;
    };
    async function proveHold() {
        const sibling = track === 'audio' ? 'video' : 'audio';
        let siblingDecoded;
        const minimum = sibling === 'audio' ? 960 : 1;
        do {
            remaining();
            siblingDecoded = await read(sibling);
            lastSiblingDecoded = siblingDecoded;
            if (siblingDecoded < minimum) await wait();
        } while (siblingDecoded < minimum);
        check(held && !forwarded && !restored, 'held payload escaped before the witness');
        const heldDecoded = await read(track);
        check(heldDecoded === 0, 'decoder reported usable output with no original encoded input: ' + heldDecoded);
        const ack = await checkpoint({operation_id:operationId,target:peerId,held,held_decoded:heldDecoded,
            sibling,sibling_decoded:siblingDecoded,held_mid:transceivers.get(track).mid,sibling_mid:transceivers.get(sibling).mid});
        check(ack.commit_observed === false && ack.core_publications === 0, 'old route retired before valid receiver evidence');
        check(await read(track) === 0 && !forwarded, 'held decoder advanced before the coordinator released its encoded input');
        restored = true;
        worker.postMessage('release');
    }
    const reject = error => { failure ??= error; fail(failure); };
    worker.onmessage = ({data}) => {
        if (data.stage === 'failed') { reject(Error(data.value)); return; }
        if (data.stage === 'held') {
            held = data.value;
            void proveHold().catch(reject);
        } else if (data.stage === 'forwarded') {
            forwarded = data.value;
        }
    };
    worker.onerror = event => reject(Error(event.message || 'candidate transform worker failed'));
    return {
        connect(connection, kind, tx, direction) {
            if (direction !== 'sendrecv') return;
            check(connection === peer || !peer, 'a second peer cannot satisfy this hold');
            check(!transceivers.has(kind), 'duplicate private candidate receiver');
            peer = connection; peerId = target(); transceivers.set(kind, tx);
            if (kind === track) {
                check('transform' in tx.receiver && typeof RTCRtpScriptTransform === 'function', 'encoded receiver transform unavailable');
                const transform = new RTCRtpScriptTransform(worker, {track});
                tx.receiver.transform = transform;
                check(tx.receiver.transform === transform, 'original receiver did not retain its transform');
            }
        },
        async signingSocket({Socket, url, verify, actor, enrollment}) {
            const jwk = {...actor.signing.jwk, key_ops:['verify']}; delete jwk.d;
            const key = await crypto.subtle.importKey('jwk', jwk, enrollment.signing.key.algorithm, false, ['verify']);
            const trust = {...enrollment.server, ...enrollment.signing, key};
            let challenge;
            return class extends Socket {
                constructor(...args) {
                    super(...args);
                    if (this.url === url) this.addEventListener('message', e => {
                        if (typeof e.data !== 'string') return;
                        const wire = JSON.parse(e.data);
                        if (wire.type === 'connection.answer' && wire.operation_id === operationId &&
                            wire.payload?.replacement_preparation?.readiness && !challenge) challenge = wire;
                    });
                }
                send(data) {
                    // A failed observation must never intercept the application's original bytes.
                    const sent = super.send(data);
                    if (this.url === url && typeof data === 'string') {
                        let wire;
                        try { wire = JSON.parse(data); } catch { return sent; }
                        const marker = wire?.payload?.replacement_preparation;
                        if (wire?.type === 'connection.offer' && wire.operation_id === operationId && marker?.profile === 'connect-replacement-ready-v1') {
                            if (!restored) {
                                prematureOffers++;
                                reject(Error('SDK signed private Ready before missing decoder became available'));
                            } else if (!handoff) {
                                handoff = (async () => {
                                    check(challenge && wire.connid === peerId && challenge.connid === peerId &&
                                        wire.cid === challenge.cid && wire.sid === challenge.sid, 'private Ready differs from original signed scope');
                                    await Promise.all([verify(wire, trust), verify(challenge, enrollment.server)]);
                                    const r = marker.readiness, original = challenge.payload.replacement_preparation;
                                    check(marker.operation_record_id === original.operation_record_id, 'private Ready changed original record');
                                    for (const field of ['nonce','source_generation','target_generation','stream_revision']) {
                                        check(r[field] !== undefined && r[field] === original.readiness[field], 'private Ready changed signed ' + field);
                                    }
                                    check(r.source_generation === 1 && r.target_generation === 2 &&
                                        r.audio.stream_id === 'mixed-target-audio' && r.audio.decoded_samples >= 960 &&
                                        r.video.stream_id === 'mixed-target-video' && r.video.decoded_frames > 0 &&
                                        Number.isSafeInteger(r.video.painted_frames) && r.video.painted_frames > 0 &&
                                        r.video.painted_frames <= r.video.decoded_frames &&
                                        (r.video.decoded_keyframes === null || r.video.decoded_keyframes > 0) &&
                                        r.video.decoder_startup === 'fresh-peer-first-decoded-frame', 'private Ready lacks original two-track decoding');
                                    while (!forwarded) { remaining(); await wait(); }
                                    check(held.rtp_timestamp === forwarded.rtp_timestamp && held.bytes === forwarded.bytes &&
                                        held.track === forwarded.track && held.frame_type === forwarded.frame_type, 'released a different encoded unit');
                                    return {record_id:marker.operation_record_id, target:wire.connid, ready_id:wire.id,
                                        challenge_id:challenge.id, readiness:r, released:forwarded, premature_ready_offers:prematureOffers};
                                })();
                                handoff.catch(reject);
                            }
                        }
                    }
                    return sent;
                }
            };
        },
        async proof() { if (failure) throw failure; check(handoff, 'missing signed original private Ready'); return handoff; },
        observed: () => ({track, held, forwarded, restored, sibling_decoded:lastSiblingDecoded,
            signed_ready:!!handoff, premature_ready_offers:prematureOffers, error:failure?.message}),
        failed,
        close() { worker.terminate(); }
    };
}
