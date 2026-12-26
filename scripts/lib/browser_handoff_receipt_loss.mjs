// Test-only observation of the target's real signed physical WebSocket.
export async function dropFirstHandoffReceipt({Socket, url, operationId, enrollment, actor, verify, canonical, onDropped}) {
    const publicJwk = {...actor.signing.jwk, key_ops: ['verify']};
    delete publicJwk.d;
    const verifyKey = await crypto.subtle.importKey('jwk', publicJwk, enrollment.signing.key.algorithm, false, ['verify']);
    const receiverTrust = {...enrollment.server, ...enrollment.signing, key: verifyKey};
    const notices = new Map();
    const receipts = [];
    let markRetry;
    const retry = new Promise(resolve => { markRetry = resolve; });
    let offeredProfiles, selectedProfiles, signedReady, signedAnswer;
    const check = (ok, message) => { if (!ok) throw Error(message); };
    const requireProof = async () => {
        check(receipts.length >= 2, 'expected a dropped and a retransmitted signed receiver acknowledgment');
        const [first, retry] = receipts;
        const [original, repeated] = [first, retry].map(frame => notices.get(frame.in_reply_to));
        check(original && repeated, 'both receiver acknowledgments answer an observed publication');
        check(original.id !== repeated.id && first.id !== retry.id, 'each delivery has a fresh envelope ID');
        check(canonical(first.payload) === canonical(retry.payload), 'receipt binding changed on retry');
        for (const [notice, ack] of [[original, first], [repeated, retry]]) {
            await verify(notice, enrollment.server);
            await verify(ack, receiverTrust);
            const {remaining_ms, ...binding} = notice.payload;
            check(notice.type === 'handoff.published' && remaining_ms > 0 && remaining_ms <= 5000, 'invalid publication lifetime');
            check(canonical(ack.payload) === canonical({...binding, status:'received'}), 'receipt does not match the original publication');
            check(binding.profile === 'connect/publication-receipt/1' && binding.operation_id === operationId &&
                binding.target_connection_id === ack.connid && binding.target_generation === 2, 'receipt has foreign target scope');
            for (const field of ['cid','sid','connid','operation_id']) {
                check(typeof ack[field] === 'string' && ack[field] === notice[field], 'mismatched signed scope ' + field);
            }
        }
        await firstDropProof;
        if (sendError) throw sendError;
        return {binding: first.payload, first_notice: original.id, retry_notice: repeated.id,
            first_ack: first.id, retry_ack: retry.id, discarded_receipts: 1};
    };
    let firstDropProof, releaseRetries = false, sendError;
    class LossSocket extends Socket {
        constructor(...args) {
            super(...args);
            if (this.url !== url) return;
            this.addEventListener('message', event => {
                if (typeof event.data !== 'string') return;
                const frame = JSON.parse(event.data);
                if (frame.type === 'auth.session') selectedProfiles = frame.payload?.capabilities?.handoff_profiles;
                if (frame.type === 'connection.answer' && frame.operation_id === operationId &&
                    frame.payload?.replacement_preparation?.readiness) signedAnswer = frame;
                if (frame.type === 'handoff.published' && frame.operation_id === operationId) {
                    check(notices.size < 6, 'publication exceeded bounded retry count');
                    notices.set(frame.id, frame);
                }
            });
        }
        send(data) {
            if (this.url === url && typeof data === 'string') {
                const frame = JSON.parse(data);
                if (frame.type === 'auth.hello') offeredProfiles = frame.payload?.capabilities?.handoff_profiles;
                if (frame.type === 'connection.offer' && frame.operation_id === operationId &&
                    frame.payload?.handoff_receipt_track) signedReady = frame;
                if (frame.type === 'handoff.received' && frame.operation_id === operationId) {
                    check(receipts.length < 6, 'receiver exceeded bounded acknowledgment count');
                    receipts.push(frame);
                    if (receipts.length === 1) {
                        firstDropProof = (async () => {
                            const notice = notices.get(frame.in_reply_to);
                            check(notice, 'first dropped receipt answers an observed publication');
                            await verify(notice, enrollment.server);
                            await verify(frame, receiverTrust);
                            await onDropped({operation_id: operationId, target: frame.connid,
                                notice: notice.id, acknowledgment: frame.id, family: frame.type, binding: frame.payload});
                            releaseRetries = true;
                        })();
                        // The proof is awaited after playout. Surface an early rejection there too.
                        firstDropProof.catch(() => {});
                        return;
                    }
                    if (!releaseRetries) {
                        // Hold retries only until the server observes that the first
                        // receipt was lost. All retry bytes then enter the real WSS.
                        firstDropProof.then(() => { super.send(data); markRetry(); }).catch(error => { sendError = error; markRetry(); });
                        return;
                    }
                    const sent = super.send(data);
                    markRetry();
                    return sent;
                }
            }
            return super.send(data);
        }
    }
    async function verifyOriginalReceiver({phase, track, release}) {
        const profiles = canonical(['connect/publication-receipt/1']);
        check(canonical(offeredProfiles) === profiles && canonical(selectedProfiles) === profiles,
            'original physical peer did not explicitly negotiate receipt profile');
        check(signedReady && signedAnswer, 'expected signed B-ready offer and signed original challenge');
        await verify(signedReady, receiverTrust);
        await verify(signedAnswer, enrollment.server);
        const b = phase.binding;
        const descriptor = {stream_id:b.stream_id, stream_generation:b.stream_generation,
            stream_revision:signedAnswer.payload.replacement_preparation.readiness.stream_revision,
            physical_receiver_incarnation:track.id.replace(/^\{([^{}]+)\}$/, '$1'),
            codec_binding_id:`${b.codec}.${b.payload_type}.${b.mid}`,medium:'video'};
        check(canonical(signedReady.payload.handoff_receipt_track) === canonical(descriptor), 'actual warmed B track differs from signed ready');
        const bytes = await crypto.subtle.digest('SHA-256', new TextEncoder().encode(canonical([descriptor])));
        const digest = Array.from(new Uint8Array(bytes), value => value.toString(16).padStart(2, '0')).join('');
        const recovered = receipts[1].payload;
        check(digest === recovered.track_set_sha256 && release.floor.physical_writer_incarnation === recovered.owner_incarnation &&
            release.source_cut_id === recovered.publication_id && release.target_connection_id === recovered.target_connection_id,
            'typed receipt does not name the actual negotiated receiver, writer and installed cut');
        return {offered_profiles:offeredProfiles, selected_profiles:selectedProfiles, track:descriptor, track_set_sha256:digest};
    }
    return {Socket: LossSocket, retry, ready: () => receipts.length >= 2, proof: requireProof, verifyOriginalReceiver,
        observed: () => ({publication_count: notices.size, receipt_count: receipts.length,
            offered_profiles:offeredProfiles, selected_profiles:selectedProfiles, saw_ready:!!signedReady, saw_answer:!!signedAnswer})};
}

// Scope a delayed outbound write to one real SDK socket. Closing that socket
// discards queued writes; the fixture never transfers a receipt to another peer.
export async function delayOriginalReceiptWrites({Socket, url, operationId, enrollment, actor, verify, canonical}) {
    const publicJwk = {...actor.signing.jwk, key_ops: ['verify']};
    delete publicJwk.d;
    const key = await crypto.subtle.importKey('jwk', publicJwk, enrollment.signing.key.algorithm, false, ['verify']);
    const trust = {...enrollment.server, ...enrollment.signing, key};
    const notices = new Map();
    const queued = [];
    let markQueued;
    const queuedSignal = new Promise(resolve => { markQueued = resolve; });
    let originalSocket;
    let firstProof;
    let released = false;
    const check = (ok, message) => { if (!ok) throw Error(message); };
    class QueuedSocket extends Socket {
        constructor(...args) {
            super(...args);
            if (this.url !== url) return;
            this.addEventListener('message', event => {
                if (typeof event.data !== 'string') return;
                const frame = JSON.parse(event.data);
                if (frame.type !== 'handoff.published' || frame.operation_id !== operationId) return;
                check(!originalSocket || originalSocket === this, 'publication moved between physical sockets');
                originalSocket = this;
                check(!notices.has(frame.id) && notices.size < 6, 'expected a fresh bounded publication');
                notices.set(frame.id, {frame, at: performance.now()});
            });
        }
        send(data) {
            if (this.url !== url || typeof data !== 'string') return super.send(data);
            const frame = JSON.parse(data);
            if (released || frame.type !== 'handoff.received' || frame.operation_id !== operationId) return super.send(data);
            const notice = notices.get(frame.in_reply_to);
            check(this === originalSocket && this.readyState === Socket.OPEN && notice, 'expected receipt for the live original target');
            check(queued.length < 6, 'expected at most six delayed receiver writes');
            queued.push(() => super.send(data));
            if (!firstProof) {
                firstProof = (async () => {
                    await verify(notice.frame, enrollment.server);
                    await verify(frame, trust);
                    const {remaining_ms, ...binding} = notice.frame.payload;
                    check(remaining_ms > 0 && remaining_ms <= 5000, 'publication lifetime is bounded');
                    check(canonical(frame.payload) === canonical({...binding, status:'received'}), 'original receipt binding differs');
                    check(binding.profile === 'connect/publication-receipt/1' && binding.target_connection_id === frame.connid &&
                        binding.operation_id === operationId && binding.target_generation === 2, 'unexpected publication target');
                    for (const field of ['cid','sid','connid','operation_id']) {
                        check(typeof frame[field] === 'string' && frame[field] === notice.frame[field], 'unexpected receipt scope ' + field);
                    }
                    return {notice:notice.frame.id, acknowledgment:frame.id, binding, remaining_ms};
                })();
                firstProof.catch(() => {}); // awaited at the in-flight checkpoint
                markQueued();
            }
        }
    }
    return {
        Socket: QueuedSocket,
        queued: queuedSignal,
        ready: () => !!firstProof,
        first: () => firstProof,
        resume: async () => {
            check(!released && firstProof && queued.length, 'resume the queued SDK writes exactly once');
            released = true;
            const state = originalSocket.readyState;
            const writes = queued.splice(0);
            for (const complete of writes) complete();
            const proof = await firstProof;
            const ageMs = performance.now() - notices.get(proof.notice).at;
            check(ageMs < proof.remaining_ms, 'ordinary revocation must win before original receipt expiry');
            check([Socket.OPEN, Socket.CLOSING, Socket.CLOSED].includes(state), 'unknown original socket state');
            return {...proof, resumed_writes:writes.length, socket_state:state, age_ms:ageMs,
                disposition:state === Socket.OPEN ? 'submitted-on-original-wss' : 'discarded-by-closing-or-closed-original-wss'};
        },
    };
}
