// Runs inside the page. Only the exported browser API controls the scene; the
// fixture's native peers own all media.
import {BrowserSdkClient, BrowserSdkError, browserOperationKinds} from '/sdk/browser.js';

const opts = {timeoutMs: 4000}, clients = [], mutation = operationId => ({...opts, operationId});
let connect, client, operation, kind, saved, record, detail, spent = 'nothing';
const check = (value, label) => {if (!value) throw new Error('check: ' + label);};
const same = (left, right, label) => check(JSON.stringify(left) === JSON.stringify(right), label);
const refusal = error => ({kind: error.kind, certainty: error.certainty, code: error.problem?.code ?? null});
async function refused(work, label) {
  let error;
  try {await work();} catch (caught) {error = caught;}
  check(error instanceof BrowserSdkError, label);
  return error;
}
export const failure = error => error instanceof BrowserSdkError
  ? {...refusal(error), step: spent}
  : {kind: 'consumer-assertion', step: spent, message: /^check: /.test(error?.message) ? error.message : String(error?.name)};

const algorithm = name => name === 'EdDSA' ? {name: 'Ed25519'} : {name: 'ECDSA', namedCurve: 'P-256'};
async function open(spec) {
  const imported = (part, use) => crypto.subtle.importKey('jwk', part.jwk, algorithm(part.algorithm), false, [use]);
  const {signing, server} = spec, key = await imported(signing, 'sign'), trust = await imported(server, 'verify');
  const enrollment = {
    identityId: spec.identity, device: spec.device, credential: spec.credential,
    signing: {key, keyId: signing.key_id, algorithm: signing.algorithm},
    server: {key: trust, keyId: server.key_id, algorithm: server.algorithm, notBefore: server.not_before, expiresAt: server.expires_at},
    ...(spec.transport === 'webtransport'
      ? {serverCertificateHashes: [{algorithm: 'sha-256', value: new Uint8Array(spec.certificate)}]} : {}),
  };
  connect = async () => {
    const opened = await BrowserSdkClient.connect({
      tenantId: spec.tenant, identityId: spec.identity, deviceId: spec.device.id,
      endpoints: {[spec.transport]: spec.url}, preferredTransport: spec.transport, allowFallback: false,
      timeoutMs: 8000, attemptTimeoutMs: 5000, resolveEnrollment: async () => enrollment,
    });
    check(opened.transport.selectedTransport === spec.transport, 'selected transport');
    clients.push(opened);
    return opened;
  };
  client = await connect();
  return {};
}
const ids = handles => handles.map(handle => handle.id).sort();
function consulted(value, revision) {
  same(value.topologyRevision, revision, 'topology revision');
  same(value.session.id, detail.sid, 'session');
  same(ids(value.retained), [detail.via, detail.retain].sort(), 'retained');
  same(ids(value.admitted), ['private-consultant'], 'admitted');
  same([...value.retired], [], 'retired');
}

const topology = value => ({retained: value.retained.map(c => c.id), admitted: value.admitted.map(c => c.id),
  retired: [...value.retired], topology_revision: value.topologyRevision, conversation_revision: value.conversationRevision ?? null});
// The page observes these connections. It owns none of their negotiations.
function movement(value) {
  for (const c of [...value.retained, ...value.admitted]) check(c.nativeNegotiation === undefined, 'no negotiation custody');
  const role = value.roleChange;
  if (kind === browserOperationKinds.session_handoff)
    return {topology: topology(value), role_change: {participant_revision: role.participantRevision, role_scope: role.roleScope,
      outgoing: role.outgoing, source_participant: role.sourceParticipant, target_participant: role.targetParticipant, cleanup: role.cleanup}};
  const {binding} = value;
  return {topology: topology(value), connection_id: value.connection.id, native_owned: value.connection.nativeNegotiation !== undefined,
    binding: {generation: binding.generation, participant_id: binding.participantId, membership_epoch: binding.membershipEpoch,
      endpoint_id: binding.endpointId, device_id: binding.deviceId}};
}
async function stopped(state) {
  same((await operation.status(opts)).state, state, 'recorded state');
  const error = await refused(() => operation.wait(opts), 'stopped movement');
  same([error.certainty, error.observation.state], ['recorded', state], 'recorded end');
  return {state, certainty: 'recorded'};
}

const exchange = async (type, payload, operation) => (await client.raw.request(client.raw.validate({
  v: 2, id: 'view-attempt', ts: '2026-01-01T00:00:00Z', type, cid: detail.cid, payload, ...(operation ? {operation_id: operation} : {}),
}), opts)).map(frame => frame.value);

const steps = {
  open,
  async consult(input) {
    detail = input;
    const [first, ...rest] = input.participants;
    operation = await client.conversations.byId(input.cid).sessions.byId(input.sid).consult({
      via: input.via, retain: input.retain, with: {first, rest}, hold: input.hold, expectedTopologyRevision: input.revision,
    }, mutation(input.operation_id));
    saved = operation.referenceJson();
    const snapshot = await operation.status(opts);
    check(snapshot.state !== 'completed' && snapshot.recordId, 'accepted is not completed');
    record = snapshot.recordId;
    same(operation.reference.scope, {conversationId: input.cid, sessionId: input.sid, connectionId: input.via}, 'scope');
    return {reference: saved};
  },
  async completed({revision}) {
    if (revision === undefined) return steps.moved();
    const completion = await operation.wait(opts);
    same(completion.snapshot.recordId, record, 'original record');
    consulted(completion.value, revision);
    // The page observes the consultant's connection. It owns no negotiation.
    check(completion.value.admitted[0].nativeNegotiation === undefined, 'no negotiation custody');
    const denied = await refused(() => operation.returnToRetained({expectedTopologyRevision: revision},
      mutation('node-return-without-grant')), 'return without grant');
    same(refusal(denied), {kind: 'authentication', certainty: 'refused', code: 403}, 'return refusal');
    same([denied.operation.operationId, denied.operation.command], ['node-return-without-grant', 'session.consult.return'], 'refused operation');
    const fresh = await connect(), replay = await fresh.operations.restore(saved, browserOperationKinds.session_consult).wait(opts);
    same(replay.snapshot.recordId, record, 'recovered record');
    consulted(replay.value, revision);
    await fresh.close(opts);
    return {record_id: record, fresh_observation: true, return_without_grant_refused: true};
  },
  async return({reference, revision}) {
    const original = client.operations.restore(reference, browserOperationKinds.session_consult);
    operation = await original.returnToRetained({expectedTopologyRevision: revision}, mutation('return-private-native'));
    saved = operation.referenceJson();
    same(saved.continuation.retained_connection_id, reference.continuation.retained_connection_id, 'return retains');
    same(saved.continuation.consultation_record_id, reference.continuation.record_id, 'return continues');
    const completion = await operation.wait(opts);
    same(completion.value.id, original.reference.scope.sessionId, 'returned session');
    record = completion.snapshot.recordId;
    const recovered = await client.operations.restore(saved, browserOperationKinds.session_consult_return).wait(opts);
    check(record && recovered.snapshot.recordId === record, 'recovered return');
    return {reference: saved, original_record_recovered: true};
  },
  // Handoff and device move. Preparation is a separate phase, so that the
  // fixture can count this control peer before anything is submitted.
  async handoff(input) {
    detail = input;
    const {command} = input;
    await client.conversations.byId(command.conversation_id).refresh(opts);
    kind = command.intent.type === 'session.handoff' ? browserOperationKinds.session_handoff : browserOperationKinds.connection_replace;
    return {};
  },
  move: input => steps.handoff(input),
  async begin() {
    const {command, consultation} = detail, {intent} = command;
    const session = client.conversations.byId(command.conversation_id).sessions.byId(command.session_id);
    const {policy_ref: policyRef, consultation_record_id: record, ...others} = command.payload_extensions ?? {};
    same(others, {}, 'only named references accompany the command');
    if (intent.type === 'session.handoff') {
      same(record, consultation.continuation.record_id, 'original consultation');
      operation = await session.handoff({...(policyRef == null ? {} : {policyRef}), via: command.connection_id, from: intent.source_participant, to: intent.target_participant,
        retain: intent.retained_connid, ...(intent.candidate_connid == null ? {} : {candidate: intent.candidate_connid}),
        outgoing: intent.outgoing, role: intent.role_scope === 'session' ? {scope: 'session'}
          : {scope: 'conversation', expectedConversationRevision: intent.expected_conversation_revision},
        expectedTopologyRevision: command.expected_revision,
        consultation: client.operations.restore(consultation, browserOperationKinds.session_consult)}, mutation(command.operation_id));
    } else {
      operation = await session.connections.byId(command.connection_id).replaceDevice({retain: intent.retained_connid,
        target: intent.endpoint_id == null ? {candidate: intent.candidate_connid} : {endpoint: intent.endpoint_id},
        expectedTopologyRevision: command.expected_revision}, mutation(command.operation_id));
      check((await operation.status(opts)).state !== 'completed', 'preparation is not a completed move');
    }
    saved = operation.referenceJson();
    same([operation.reference.operationId, operation.reference.scope], [command.operation_id, {conversationId: command.conversation_id,
      sessionId: command.session_id, connectionId: command.connection_id}], 'movement scope');
    return {reference: saved};
  },
  async moved() {
    const completion = await operation.wait(opts), summary = movement(completion.value);
    const fresh = await connect(), replay = await fresh.operations.restore(saved, kind).wait(opts);
    same(replay.snapshot.recordId, completion.snapshot.recordId, 'recovered movement');
    same(movement(replay.value), summary, 'recovered movement value');
    await fresh.close(opts);
    return {recovered: true, summary};
  },
  async 'move-recovery'({reference, state}) {
    operation = client.operations.restore(reference, browserOperationKinds.connection_replace);
    return stopped(state);
  },
  async stopped({state, original_revoked}) {
    if (!original_revoked) return stopped(state);
    const error = await refused(() => operation.status(opts), 'revoked movement read');
    check(['read-only', 'refused'].includes(error.certainty) &&
      ['cancelled', 'authentication', 'transport-uncertain', 'application'].includes(error.kind), 'revoked movement certainty');
    return {state, original_revoked};
  },
  async revoked() {
    const error = await refused(() => operation.status(opts), 'revoked read');
    check(['refused', 'read-only'].includes(error.certainty) &&
      (['authentication', 'cancelled', 'transport-uncertain'].includes(error.kind) ||
        error.certainty === 'refused' && error.kind === 'application'), 'revoked certainty');
    return {operation: operation.reference.operationId, scope: operation.reference.scope};
  },
  // A telephone call that the server lost in a restart.
  async custody(input) {
    operation = client.operations.restore(input.reference, browserOperationKinds.connection_offer);
    const before = await operation.status(opts);
    const evidence = await refused(async () => (await operation.reconcile(
      {outcome: 'completed', evidenceId: input.evidence_id}, mutation(input.evidence_operation))).wait(opts), 'evidence form');
    const early = await refused(async () => (await operation.releaseLostCall(
      {expectedRevision: before.revision, attestation: input.attestation}, mutation(input.early_operation))).wait(opts), 'early release');
    return {state: before.state, custody: before.custody, revision: before.revision, record_id: before.recordId,
      evidence: refusal(evidence), early: refusal(early)};
  },
  async release(input) {
    operation = client.operations.restore(input.reference, browserOperationKinds.connection_offer);
    const {revision} = await operation.status(opts);
    const decision = await operation.releaseLostCall({expectedRevision: revision, attestation: input.attestation}, mutation(input.release_operation));
    const {value, snapshot} = await decision.wait(opts), after = await operation.status(opts);
    const again = await refused(async () => (await operation.releaseLostCall(
      {expectedRevision: revision, attestation: input.attestation}, mutation(input.repeat_operation))).wait(opts), 'second release');
    const fresh = await connect();
    const replay = await fresh.operations.restore(decision.referenceJson(), browserOperationKinds.operation_reconcile).wait(opts);
    same([replay.snapshot.recordId, replay.value.evidenceId], [snapshot.recordId, value.evidenceId], 'recovered decision');
    await fresh.close(opts);
    return {target: value.target, observed_state: value.observedState, disposition: value.disposition,
      evidence: typeof value.evidenceId, state: after.state, custody: after.custody, record_id: after.recordId, again: refusal(again)};
  },
  // One participant's own view, and the finite catch-up after its cursor.
  async view({cid}) {
    detail = {cid};
    const {payload} = (await exchange('conversation.get', {limit: 100})).find(frame => frame.type === 'conversation.snapshot');
    same(payload.has_more, false, 'complete snapshot');
    detail.cursor = payload.cursor;
    return {connections: payload.items.filter(item => item.kind === 'connection').map(item => item.data.connection_id).sort()};
  },
  'view-other': input => steps.view(input),
  async say({payload, operation_id}) {
    same((await exchange('message.send', payload, operation_id)).at(-1).type, 'ack', 'sent');
    return {};
  },
  async 'catch-up'() {
    const replay = await exchange('conversation.subscribe', {after: detail.cursor, live: false, limit: 100});
    const {details} = replay.at(-1).payload, facts = replay.filter(frame => frame.type === 'conversation.event').map(frame => frame.payload);
    same([details.live, details.has_more, details.resync_required], [false, false, false], 'finite catch-up');
    // The typed events resume from the same cursor and tell the same facts.
    const events = client.conversations.byId(detail.cid).events({after: detail.cursor}, opts), typed = [];
    while (typed.length < facts.length) typed.push((await events.next()).value.eventId);
    await events.close();
    same(typed, facts.map(fact => fact.event_id), 'typed facts');
    return {messages: facts.filter(fact => fact.data.data.kind === 'message').map(fact => fact.data.data.data.id)};
  },
  // Only connect/2 envelopes leave this page.
  async versions({versions}) {
    return {refused: versions.map(v => {
      try {client.raw.validate({v, id: 'other-version', ts: '2026-01-01T00:00:00Z', type: 'conversation.get', cid: detail.cid, payload: {limit: 1}});}
      catch (error) {check(error instanceof BrowserSdkError, 'version refusal');return [v, error.kind, error.certainty];}
      return [v];
    })};
  },
  // This package has no data channel over WebRTC. It has to say so before
  // anything reaches the server.
  async 'data-offer'() {
    const connections = client.conversations.byId(detail.cid).sessions.byId('no-such-session').connections;
    return refusal(await refused(() => connections.offer({connectionId: 'data-connection', streams: {
      first: {id: 'data-audio', kind: 'audio', direction: 'sendrecv', codecs: {first: 'opus', rest: []}},
      rest: [{id: 'data-text', kind: 'data', direction: 'sendrecv', codecs: {first: 'text', rest: []}}],
    }}, mutation('offer-data')), 'data over WebRTC'));
  },
  async 'cut-off'() {
    const error = await refused(() => exchange('conversation.subscribe', {after: detail.cursor, live: false, limit: 100}), 'revoked catch-up');
    check(['refused', 'read-only'].includes(error.certainty), 'revoked certainty');
    return {refused: true};
  },
  async close() {
    for (const active of clients) await active.close(opts);
    return {clients_closed: clients.length};
  },
};
export async function run(step, input) {
  check(Object.hasOwn(steps, step), 'known step');
  spent = step;
  return steps[step](input);
}
