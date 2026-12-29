// The release gate's own admission, sources, observer and programme with
// seven browser SDK devices. The people of the two calls stay on six
// connections; the first one moves in both calls at once, and then back.
import {BrowserSdkClient} from '/sdk/typescript/dist/browser.js';
import {BrowserMediaPeer} from '/sdk/typescript/dist/browser_media.js';
import {BrowserMediaRenderer} from '/sdk/typescript/dist/browser_media_renderer.js';
import {browserMatrixAdmission, browserMatrixPlan} from '/scripts/lib/browser_matrix_admission.mjs';
import {browserMatrixObservation} from '/scripts/lib/browser_matrix_observation.mjs';
import {browserMatrixKeepalive, browserMatrixProgramme} from '/scripts/lib/browser_matrix_programme.mjs';
import {browserMatrixSources} from '/scripts/lib/browser_matrix_sources.mjs';
import {watchCallStarts} from '/scripts/lib/calls_started.mjs';

const bytes = text => Uint8Array.from(atob(text.replaceAll('-', '+').replaceAll('_', '/')), c => c.charCodeAt(0));

async function connect(input, actor) {
    const key = (jwk, use) => crypto.subtle.importKey('jwk', jwk, {name: 'Ed25519'}, false, [use]);
    const enrollment = {
        identityId: actor.identityId, device: actor.device, credential: actor.credential,
        signing: {key: await key(actor.signing.jwk, 'sign'), keyId: actor.signing.keyId, algorithm: 'EdDSA'},
        server: {key: await key(actor.server.jwk, 'verify'), keyId: actor.server.keyId, algorithm: 'EdDSA',
            notBefore: actor.server.notBefore, expiresAt: actor.server.expiresAt},
        serverCertificateHashes: [{algorithm: 'sha-256', value: bytes(input.certificateSha256)}],
    };
    const client = await BrowserSdkClient.connect({tenantId: 'tnt_default', identityId: actor.identityId,
        deviceId: actor.device.id, endpoints: {webtransport: input.endpoint}, preferredTransport: 'webtransport',
        allowFallback: false, timeoutMs: 8000, attemptTimeoutMs: 3000, nativeVideoFeedback: true,
        resolveEnrollment: async () => enrollment});
    return {identityId: actor.identityId, deviceId: actor.device.id, endpointId: actor.endpointId, client};
}

export async function run(input) {
    const actors = {}, report = {}, state = {}, journal = async event => {
        if (/failure/.test(event.kind)) console.log(JSON.stringify(event));
    };
    for (const [name, actor] of Object.entries(input.actors)) actors[name] = await connect(input, actor);
    const keepalive = browserMatrixKeepalive(actors), plan = browserMatrixPlan();
    const sources = await browserMatrixSources();
    const observer = browserMatrixObservation(BrowserMediaRenderer, plan, BrowserMediaPeer, null,
        {rtcVideoObserver: 'native-decoded-frames/1'});
    let callsStarted;
    await browserMatrixAdmission({actors, plan, state, selectedTransport: 'webtransport', journal,
        startMedia: media => sources.start(media),
        afterControl: async () => {
            callsStarted = await watchCallStarts([...new Set(plan.routes.map(route => route.role))].map(role => ({role,
                conversation: actors[role].client.conversations.byId(state.conversation.id),
                sessions: plan.sessions.filter(session => plan.routes.some(route =>
                    route.role === role && route.session === session.index)).map(session => session.id)})));
        }});
    await browserMatrixProgramme({state, actors, plan, sources, journal, keepalive, report, observer,
        selectedTransport: 'webtransport', callsStarted});
    const {moves, failures, blocked_moves, calls_started, decoded_media} = report;
    return {moves, failures, blocked_moves, calls_started,
        routes: decoded_media?.routes?.map(route => ({index: route.index, audio_seconds: route.audio?.decoded_seconds,
            frames: route.video?.decoded_frames ?? null}))};
}
