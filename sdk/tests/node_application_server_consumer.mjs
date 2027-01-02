// Installed public Node functions for the application HTTP operations, each
// compared with the same operation sent over plain HTTP to the same server.
//
// For every function: the result (equal to the HTTP answer), a refusal for a
// caller whose sign-in lacks the right (with the server's public problem), a
// refusal for wrong input, and for a changing call the exact repeat and a
// changed body under the same id. A function that went to another endpoint
// cannot pass: the HTTP repeat under its id would answer something else.
import assert from 'node:assert/strict';
import {createHash} from 'node:crypto';
import {readFile, realpath} from 'node:fs/promises';
import {createInterface} from 'node:readline';
import {fileURLToPath} from 'node:url';
import {CanonicalHttpClient, NodeClient, NodeSdkError} from '@rudeless/connect';

const spec = JSON.parse(await readFile(process.argv[2], 'utf8'));
assert.ok((await realpath(fileURLToPath(import.meta.resolve('@rudeless/connect')))).startsWith(spec.project + '/node_modules/'));
const opts = {timeoutMs: 8000};
const emit = value => process.stdout.write(JSON.stringify(value) + '\n');
const open = who => new NodeClient({config: spec[who].config, executable: spec.executable});
const owner = open('owner'), peer = open('peer'), narrow = open('narrow'), bare = open('bare');
// A group may let another sign-in stand for a caller in plain HTTP.
const alias = {};
const closing = [owner, peer, narrow, bare];
const id = (() => {let n = 0; return word => `${spec.group}-${word}-${++n}`;})();

// The same operation over plain HTTP, as the same caller.
async function http(who, body) {
  who = alias[who] ?? who;
  const response = await fetch(spec[who].http + '/v1/operations', {method: 'POST', redirect: 'error',
    headers: {'content-type': 'application/json', authorization: 'Bearer ' + spec[who].credential}, body: JSON.stringify(body)});
  const {result} = await response.json();
  return result;
}
// The function under test, named when the group fails.
let step = 'start';
const plain = value => JSON.parse(JSON.stringify(value));
const sdkError = (kind, certainty, problem) => error => {
  assert.ok(error instanceof NodeSdkError, String(error));
  assert.equal(error.kind, kind);
  if (certainty) assert.equal(error.certainty, certainty);
  if (problem) assert.deepEqual(plain(error.problem), problem);
  return true;
};
// The public problem of a sign-in that lacks the right.
const forbidden = {code: 403, category: 'auth', reason: 'forbidden'};
const conflict = {code: 409, category: 'conflict', reason: 'operation_conflict'};
const notSent = sdkError('validation', 'not-submitted');

/** A reading function.
 * call(client) is the function; body the HTTP operation it stands for. */
async function read(name, {call, body, as = 'owner', clients = {owner, peer}, refused = true, wrong, same = assert.deepEqual}) {
  step = name;
  const result = plain(await call(clients[as]).catch(async error => {throw new Error(`${name}: ${error.message} ${JSON.stringify(error.problem)}; HTTP says ${JSON.stringify(await http(as, body)).slice(0, 600)}`, {cause: error});}));
  const direct = await http(as, body);
  assert.ok(direct.Ok, `${name}: HTTP answered ${JSON.stringify(direct.Err)}`);
  same(result, direct.Ok.data, name);
  if (refused) {
    await assert.rejects(call(narrow), sdkError('authentication', 'read-only', forbidden), name + ' without the right');
    assert.equal((await http('narrow', body)).Err.code, 'forbidden', name);
  }
  await wrong(clients[as]);
  emit({proven: name});
  return result;
}
/** A changing function.
 * call(client, id) is the function; body(id) its HTTP operation;
 * changed(client, id) the same call with another body. */
async function change(name, {call, body, changed, as = 'owner', clients = {owner, peer}, wrong, repeat = true, problem = conflict}) {
  step = name;
  const saved = id(name.split('.').at(-1));
  const result = plain(await call(clients[as], saved).catch(async error => {throw new Error(`${name}: ${error.message} ${JSON.stringify(error.problem)}; HTTP says ${JSON.stringify(await http(as, body(saved))).slice(0, 600)}`, {cause: error});}));
  // The exact repeat over HTTP under the caller's id is the same answer.
  const direct = await http(as, body(saved));
  assert.ok(direct.Ok, `${name}: HTTP answered ${JSON.stringify(direct.Err)}`);
  assert.deepEqual(result, direct.Ok.data, name);
  if (repeat) assert.deepEqual(plain(await call(clients[as], saved)), result, name + ' repeated');
  if (changed) await assert.rejects(changed(clients[as], saved), sdkError('conflict', 'refused', problem), name + ' changed under the same id');
  const other = id('refused');
  await assert.rejects(call(narrow, other), sdkError('authentication', 'refused', forbidden), name + ' without the right');
  assert.equal((await http('narrow', body(other))).Err.code, 'forbidden', name);
  await wrong(clients[as]);
  emit({proven: name});
  return result;
}
// Without the application part of the configuration nothing is sent.
const unsupported = call => assert.rejects(call(bare), sdkError('unsupported'));

async function room(by = owner) {
  const operation = await by.conversations.create({participants: [spec.peer.identity], policy: 'persistent'}, {...opts, operationId: id('room')});
  const created = (await operation.wait(opts)).value;
  return created.id;
}
const at = (client, cid) => client.conversations.byId(cid);
const soon = seconds => Math.floor(Date.now() / 1000) + seconds;

// One line from the program that started this consumer.
const line = (() => {
  const lines = createInterface({input: process.stdin})[Symbol.asyncIterator]();
  return async () => JSON.parse((await lines.next()).value);
})();

const groups = {
  // The starting program holds the check of another file. Each call here is
  // made once; whether to call again is the caller's choice, told by a line.
  async held() {
    const cid = await room();
    emit({room: cid});
    const {file} = await line();
    const body = {op: 'artifact_get', conversation_id: cid, artifact_id: file, offset: 0, limit: 12};
    const error = await at(owner, cid).files.read(file, 0, 12, opts).then(value => assert.fail('answered ' + JSON.stringify(value)), error => error);
    assert.ok(error instanceof NodeSdkError, String(error));
    emit({refused: {kind: error.kind, certainty: error.certainty, problem: plain(error.problem), http: (await http('owner', body)).Err?.code}});
    await line();
    const chunk = await at(owner, cid).files.read(file, 0, 12, opts);
    emit({read: chunk.data, offset: chunk.offset});
  },
  async receipts() {
    const cid = await room();
    const members = (await at(owner, cid).refresh(opts)).participants;
    const to = members.find(p => p.identityId === spec.peer.identity).id;
    const messageId = id('message');
    await (await at(owner, cid).send({messageId, to: {first: to, rest: []}, text: 'to be reported'}, {...opts, operationId: id('send')})).wait(opts);
    await change('Conversation.reportDelivered', {
      as: 'peer',
      call: (client, saved) => at(client, cid).reportDelivered(messageId, {...opts, operationId: saved}),
      body: saved => ({op: 'message_receipt', request_id: saved, conversation_id: cid, message_id: messageId, state: 'delivered'}),
      wrong: async client => {await assert.rejects(async () => at(client, cid).reportDelivered('', {...opts, operationId: id('wrong')}), notSent);},
    });
    const set = await change('Conversation.receiptPreferences.set', {
      call: (client, saved) => at(client, cid).receiptPreferences.set({delivery: true, read: false}, {...opts, operationId: saved}),
      body: saved => ({op: 'receipt_preferences_set', request_id: saved, conversation_id: cid, delivery: true, read: false}),
      changed: (client, saved) => at(client, cid).receiptPreferences.set({delivery: false, read: false}, {...opts, operationId: saved}),
      wrong: async client => {await assert.rejects(async () => at(client, cid).receiptPreferences.set({delivery: 'yes', read: false}, {...opts, operationId: id('wrong')}), notSent);},
    });
    const got = await read('Conversation.receiptPreferences.get', {
      call: client => at(client, cid).receiptPreferences.get(opts),
      body: {op: 'receipt_preferences_get', conversation_id: cid},
      wrong: async client => {await assert.rejects(async () => at(client, '').receiptPreferences.get(opts), notSent);},
    });
    assert.deepEqual([got.delivery, got.read], [set.delivery, set.read]);
    await unsupported(client => at(client, cid).receiptPreferences.get(opts));
  },
  async conversations() {
    const cid = await room();
    const query = {filter: {state: 'all', identity_id: spec.peer.identity}, limit: 10};
    const page = plain(await owner.conversations.list(query, opts));
    // The same command over HTTP is POST /v2/commands: sent here with the
    // package's canonical HTTP client and the same sign-in, and compared whole.
    const direct = (await new CanonicalHttpClient({endpoint: spec.owner.http, credential: spec.owner.credential})
      .request('conversation.list', query, {}, opts)).at(-1).payload.details.page;
    assert.deepEqual(page, plain(direct));
    assert.ok(page.conversations.some(c => c.id === cid));
    // One page for one call: a limit of one answers one and a cursor.
    await room();
    const first = plain(await owner.conversations.list({...query, limit: 1}, opts));
    assert.equal(first.conversations.length, 1);
    assert.equal(typeof first.next_cursor, 'string');
    const second = plain(await owner.conversations.list({...query, limit: 1, cursor: first.next_cursor}, opts));
    assert.notEqual(second.conversations[0].id, first.conversations[0].id);
    await assert.rejects(narrow.conversations.list(query, opts), error => error instanceof NodeSdkError);
    await assert.rejects(async () => owner.conversations.list({limit: 1}, opts), notSent);
    await assert.rejects(async () => owner.conversations.list({...query, limit: 0}, opts), notSent);
    emit({proven: 'Client.conversations.list'});
  },
  async membership() {
    const operator = open('operator');
    closing.push(operator);
    // Inviting and sharing need the named rights of collaboration.
    const owner = open('manager');
    closing.push(owner);
    alias.owner = 'manager';
    const clients = {owner, peer, operator};
    const cid = await room(owner);
    const member = client => at(client, cid).membership;
    const http_ = (who, saved, revision, change) => ({op: 'membership', request: {operation_id: saved, conversation_id: cid, expected_revision: revision, change}});
    const snapshot = await read('Conversation.membership.snapshot', {
      call: client => member(client).snapshot(opts),
      body: {op: 'membership_snapshot', conversation_id: cid},
      wrong: async client => {await assert.rejects(async () => at(client, '').membership.snapshot(opts), notSent);},
    });
    const revision = async () => (await http('manager', {op: 'membership_snapshot', conversation_id: cid})).Ok.data.revision;
    assert.equal(snapshot.revision, await revision());
    const expiresAt = soon(600);
    const invite = async () => {
      const at_ = await revision();
      const input = {identityId: spec.operator.identity, kind: 'human', role: 'member', expiresAt};
      return {at_, input, wire: {action: 'invite', identity_id: input.identityId, kind: 'human', role: 'member', expires_at: expiresAt}};
    };
    let step1 = await invite();
    const invited = await change('Conversation.membership.invite', {
      clients,
      call: (client, saved) => member(client).invite(step1.input, step1.at_, {...opts, operationId: saved}),
      body: saved => http_('owner', saved, step1.at_, step1.wire),
      changed: (client, saved) => member(client).invite({...step1.input, role: 'observer'}, step1.at_, {...opts, operationId: saved}),
      wrong: async client => {await assert.rejects(async () => member(client).invite({...step1.input, identityId: ''}, step1.at_, {...opts, operationId: id('wrong')}), notSent);},
    });
    assert.equal(invited.kind, 'invitation');
    const listed = await read('Client.membershipInvitations', {
      as: 'operator', clients,
      call: client => client.membershipInvitations({limit: 10}, opts),
      body: {op: 'membership_invitations', after: null, limit: 10},
      wrong: async client => {await assert.rejects(async () => client.membershipInvitations({limit: 0}, opts), notSent);},
    });
    assert.ok(listed.invitations.some(i => i.invitation_id === invited.invitation.invitation_id));
    let now = await revision();
    await change('Conversation.membership.decline', {
      as: 'operator', clients,
      call: (client, saved) => member(client).decline(invited.invitation.invitation_id, now, {...opts, operationId: saved}),
      body: saved => http_('operator', saved, now, {action: 'decline', invitation_id: invited.invitation.invitation_id}),
      wrong: async client => {await assert.rejects(async () => member(client).decline('', now, {...opts, operationId: id('wrong')}), notSent);},
    });
    step1 = await invite();
    const again = plain(await member(owner).invite(step1.input, step1.at_, {...opts, operationId: id('invite')}));
    now = await revision();
    await change('Conversation.membership.cancelInvitation', {
      clients,
      call: (client, saved) => member(client).cancelInvitation(again.invitation.invitation_id, now, {...opts, operationId: saved}),
      body: saved => http_('owner', saved, now, {action: 'cancel_invitation', invitation_id: again.invitation.invitation_id}),
      wrong: async client => {await assert.rejects(async () => member(client).cancelInvitation('', now, {...opts, operationId: id('wrong')}), notSent);},
    });
    step1 = await invite();
    const third = plain(await member(owner).invite(step1.input, step1.at_, {...opts, operationId: id('invite')}));
    now = await revision();
    const joined = await change('Conversation.membership.join', {
      as: 'operator', clients,
      call: (client, saved) => member(client).join(third.invitation.invitation_id, now, {...opts, operationId: saved}),
      body: saved => http_('operator', saved, now, {action: 'join', invitation_id: third.invitation.invitation_id}),
      wrong: async client => {await assert.rejects(async () => member(client).join('', now, {...opts, operationId: id('wrong')}), notSent);},
    });
    assert.equal(joined.kind, 'participant');
    const members = (await at(owner, cid).refresh(opts)).participants;
    const messageId = id('message');
    await (await at(owner, cid).send({messageId, to: {first: members.find(p => p.identityId === spec.peer.identity).id, rest: []}, text: 'before the join'}, {...opts, operationId: id('send')})).wait(opts);
    now = await revision();
    const share = {resources: [{kind: 'message', id: messageId}], participants: [joined.participant.participant_id], provenance: 'shared by the owner'};
    const shared = await change('Conversation.membership.shareHistory', {
      clients,
      call: (client, saved) => member(client).shareHistory(share, now, {...opts, operationId: saved}),
      body: saved => http_('owner', saved, now, {action: 'share_history', ...share}),
      wrong: async client => {await assert.rejects(async () => member(client).shareHistory({...share, participants: ['']}, now, {...opts, operationId: id('wrong')}), notSent);},
    });
    assert.equal(shared.kind, 'sharing');
    let then = await revision();
    await change('Conversation.membership.revokeHistoryShare', {
      clients,
      call: (client, saved) => member(client).revokeHistoryShare(shared.sharing_id, then, {...opts, operationId: saved}),
      body: saved => http_('owner', saved, then, {action: 'revoke_history_share', sharing_id: shared.sharing_id}),
      wrong: async client => {await assert.rejects(async () => member(client).revokeHistoryShare('', then, {...opts, operationId: id('wrong')}), notSent);},
    });
    const last = await revision();
    await change('Conversation.membership.leave', {
      as: 'operator', clients,
      call: (client, saved) => member(client).leave(last, {...opts, operationId: saved}),
      body: saved => http_('operator', saved, last, {action: 'leave'}),
      wrong: async client => {await assert.rejects(async () => member(client).leave(-1, {...opts, operationId: id('wrong')}), notSent);},
    });
    await unsupported(client => at(client, cid).membership.snapshot(opts));
  },
  async directory() {
    const cid = await room();
    const address = 'connect:agent@local';
    const identity = await read('Client.resolve', {
      call: client => client.resolve(address, opts),
      body: {op: 'resolve', address},
      wrong: async client => {await assert.rejects(async () => client.resolve('', opts), notSent);},
    });
    assert.equal(identity.id, spec.peer.identity);
    await read('Client.capabilitiesOf', {
      call: client => client.capabilitiesOf(address, cid, opts),
      body: {op: 'capabilities', address, conversation_id: cid},
      wrong: async client => {await assert.rejects(async () => client.capabilitiesOf('', cid, opts), notSent);},
    });
    {
      // Browser voice is not configured on this server: the function must
      // carry the server's refusal, the same that plain HTTP answers.
      step = 'Client.browserBinding';
      await assert.rejects(owner.browserBinding({}, opts), sdkError('unsupported', 'read-only', {code: 501, category: 'unsupported', reason: 'unsupported_feature'}));
      assert.equal((await http('owner', {op: 'browser_binding'})).Err.code, 'unsupported-operation');
      await assert.rejects(async () => owner.browserBinding({conversationId: cid}, opts), notSent);
      emit({proven: 'Client.browserBinding (refusal only: browser voice is not configured on this server)'});
    }
    await read('Client.health', {
      call: client => client.health(opts),
      body: {op: 'health'},
      refused: false,
      wrong: async client => {await assert.rejects(async () => client.health({timeoutMs: -1}), error => error instanceof NodeSdkError);},
    });
    await read('Conversation.providerStatus', {
      call: client => at(client, cid).providerStatus(opts),
      body: {op: 'provider_status', conversation_id: cid},
      wrong: async client => {await assert.rejects(async () => at(client, '').providerStatus(opts), notSent);},
    });
    const conversation = await at(owner, cid).refresh(opts);
    const target = conversation.participants.find(p => p.identityId === spec.peer.identity);
    const route = {purpose: 'message', direction: 'outgoing', media: ['messages'], transports: ['quic'], failover: 'none'};
    const wire = {conversation_id: cid, participant_id: target.id, purpose: 'message', direction: 'outgoing', media: ['messages'], transports: ['quic'], preferred_device_id: null, failover: 'none'};
    await read('Participant.route', {
      call: client => at(client, cid).participants.byId(target.id).route(route, opts),
      body: {op: 'participant_route', request: wire},
      wrong: async client => {await assert.rejects(async () => at(client, cid).participants.byId(target.id).route({...route, failover: undefined}, opts), notSent);},
    });
    const capabilities = {audio: ['g.711-mu'], video: ['vp8'], screen: ['vp8'], data: ['reliable-ordered']};
    const session = (await (await at(owner, cid).sessions.invite({sessionId: id('session'), to: [], medium: 'voice', intent: 'observed', capabilities}, {...opts, operationId: id('invite')})).wait(opts)).value;
    const query = {after: null, limit: 10, wait_ms: 0};
    await read('Session.observations', {
      call: client => at(client, cid).sessions.byId(session.id).observations(query, opts),
      body: {op: 'session_observations', conversation_id: cid, session_id: session.id, query},
      // The cursor is sealed anew for every answer; the rest is equal.
      same: (left, right, name) => {
        assert.deepEqual({...left, cursor: ''}, {...right, cursor: ''}, name);
        assert.ok(typeof left.cursor === 'string' && typeof right.cursor === 'string');
      },
      wrong: async client => {await assert.rejects(async () => at(client, cid).sessions.byId(session.id).observations(null, opts), notSent);},
    });
    await unsupported(client => client.health(opts));
  },
  async availability() {
    const expiresAt = soon(600);
    await change('Client.availability.set', {
      call: (client, saved) => client.availability.set({state: 'available', expiresAt}, {...opts, operationId: saved}),
      body: saved => ({op: 'availability_set', request_id: saved, state: 'available', preferred_route: null, expires_at: expiresAt}),
      changed: (client, saved) => client.availability.set({state: 'unavailable', expiresAt}, {...opts, operationId: saved}),
      wrong: async client => {
        await assert.rejects(async () => client.availability.set({state: 'available', expiresAt: -1}, {...opts, operationId: id('wrong')}), notSent);
        await assert.rejects(async () => client.availability.set({state: 'available', expiresAt}, {...opts, operationId: id('wrong'), extensions: {}}), notSent);
        // A state the server does not know is the helper's refusal; nothing is sent.
        await assert.rejects(client.availability.set({state: 'asleep', expiresAt}, {...opts, operationId: id('wrong')}), notSent);
      },
    });
    const seen = await read('Client.availability.get', {
      call: client => client.availability.get(spec.owner.identity, opts),
      body: {op: 'availability_get', identity_id: spec.owner.identity},
      wrong: async client => {await assert.rejects(async () => client.availability.get('', opts), notSent);},
    });
    assert.equal(seen.state, 'available');
    await unsupported(client => client.availability.get(spec.owner.identity, opts));
  },
  async contacts() {
    const expiresAt = soon(600);
    const pairing = await change('Client.contacts.startPairing', {
      call: (client, saved) => client.contacts.startPairing(spec.peer.identity, expiresAt, {...opts, operationId: saved}),
      body: saved => ({op: 'contact_pairing_start', request_id: saved, peer_identity_id: spec.peer.identity, expires_at: expiresAt}),
      changed: (client, saved) => client.contacts.startPairing(spec.peer.identity, expiresAt + 1, {...opts, operationId: saved}),
      wrong: async client => {await assert.rejects(async () => client.contacts.startPairing('', expiresAt, {...opts, operationId: id('wrong')}), notSent);},
    });
    assert.equal(pairing.state, 'pending');
    const complete = await change('Client.contacts.completePairing', {
      as: 'peer',
      call: (client, saved) => client.contacts.completePairing(pairing.id, pairing.challenge, {...opts, operationId: saved}),
      body: saved => ({op: 'contact_pairing_complete', request_id: saved, pairing_id: pairing.id, challenge: pairing.challenge}),
      wrong: async client => {await assert.rejects(async () => client.contacts.completePairing(pairing.id, '', {...opts, operationId: id('wrong')}), notSent);},
    });
    assert.equal(complete.state, 'verified_native');
    const state = await read('Client.contacts.state', {
      call: client => client.contacts.state(spec.peer.identity, opts),
      body: {op: 'contact_state', peer_identity_id: spec.peer.identity},
      wrong: async client => {await assert.rejects(async () => client.contacts.state('no identity', opts), notSent);},
    });
    assert.equal(state.peer_identity_id, spec.peer.identity);
    const revoked = await change('Client.contacts.revokePairing', {
      call: (client, saved) => client.contacts.revokePairing(pairing.id, {...opts, operationId: saved}),
      body: saved => ({op: 'contact_pairing_revoke', request_id: saved, pairing_id: pairing.id}),
      wrong: async client => {await assert.rejects(async () => client.contacts.revokePairing('', {...opts, operationId: id('wrong')}), notSent);},
    });
    assert.equal(revoked.state, 'revoked');
    await unsupported(client => client.contacts.state(spec.peer.identity, opts));
  },
  async inbox() {
    const cid = await room();
    const message = await at(owner, cid).refresh(opts);
    const to = message.participants.find(p => p.identityId === spec.peer.identity).id;
    await (await at(owner, cid).send({messageId: id('message'), to: {first: to, rest: []}, text: 'for the inbox'}, {...opts, operationId: id('send')})).wait(opts);
    const page = await read('Client.inbox.read', {
      as: 'peer',
      call: client => client.inbox.read({limit: 50, waitMs: 0}, opts),
      body: {op: 'inbox', cursor: null, limit: 50, wait_ms: 0},
      wrong: async client => {
        await assert.rejects(async () => client.inbox.read({limit: 50, waitMs: 5001}, opts), notSent);
        // The wait has to fit into the caller's own time limit.
        await assert.rejects(async () => client.inbox.read({limit: 50, waitMs: 2000}, {timeoutMs: 2000}), notSent);
      },
    });
    assert.ok(page.events.some(event => event.conversation_id === cid && event.message?.body === 'for the inbox'));
    // The cursor is the caller's to follow: the next page starts after it.
    const next = plain(await peer.inbox.read({cursor: page.cursor, limit: 50, waitMs: 0}, opts));
    assert.deepEqual(next, (await http('peer', {op: 'inbox', cursor: page.cursor, limit: 50, wait_ms: 0})).Ok.data);
    assert.ok(!next.events.some(event => event.message?.body === 'for the inbox'));
    await unsupported(client => client.inbox.read({limit: 1, waitMs: 0}, opts));
  },
  async context() {
    const cid = await room();
    const view = await read('Conversation.context.view', {
      call: client => at(client, cid).context.view(20, opts),
      body: {op: 'context_view', conversation_id: cid, limit: 20},
      wrong: async client => {await assert.rejects(async () => at(client, cid).context.view(0, opts), notSent);},
    });
    assert.equal(view.conversation_id ?? cid, cid);
    await read('Conversation.context.deliveries', {
      call: client => at(client, cid).context.deliveries({limit: 20}, opts),
      body: {op: 'context_deliveries', conversation_id: cid, before: null, limit: 20},
      wrong: async client => {await assert.rejects(async () => at(client, cid).context.deliveries({limit: 0}, opts), notSent);},
    });
    await unsupported(client => at(client, cid).context.view(20, opts));
  },
  async tasks() {
    // Tasks belong to the developer's sign-in.
    const owner = open('operator');
    closing.push(owner);
    const cid = await room(owner);
    const created = id('task');
    const definition = {conversation_id: cid, scope: {operations: ['history'], recipients: [spec.peer.identity], sms_enrollments: []}, expires_at: soon(600), initiating_event_id: null};
    const command = {action: 'create', request_id: created, definition};
    const record = plain(await owner.tasks.command(command, opts));
    const direct = await http('operator', {op: 'task', request: {task_profile: 'connect-task/1', command}});
    assert.ok(direct.Ok, JSON.stringify(direct.Err));
    assert.deepEqual(record, direct.Ok.data);
    assert.equal(record.kind, 'record');
    const fetched = plain(await owner.tasks.command({action: 'get', task_id: record.data.id}, opts));
    assert.deepEqual(fetched, (await http('operator', {op: 'task', request: {task_profile: 'connect-task/1', command: {action: 'get', task_id: record.data.id}}})).Ok.data);
    // The same id with another definition is the server's conflict.
    await assert.rejects(owner.tasks.command({...command, definition: {...definition, expires_at: definition.expires_at + 1}}, opts), sdkError('conflict', 'refused', conflict));
    await assert.rejects(narrow.tasks.command({action: 'get', task_id: record.data.id}, opts), sdkError('authentication', 'read-only', forbidden));
    // A command the server does not know is refused before it is sent.
    await assert.rejects(owner.tasks.command({action: 'no-such-action'}, opts), notSent);
    await assert.rejects(async () => owner.tasks.command(null, opts), notSent);
    emit({proven: 'Client.tasks.command'});
    await unsupported(client => client.tasks.command({action: 'get', task_id: record.data.id}, opts));
  },
  async files() {
    const cid = await room();
    const bytes = Buffer.from('six by six by six by six by six by six by six', 'utf8');
    const input = {name: 'note.txt', mediaType: 'text/plain', size: bytes.length, sha256: createHash('sha256').update(bytes).digest('hex'), to: 'all'};
    const begun = await change('Conversation.files.begin', {
      call: (client, saved) => at(client, cid).files.begin(input, {...opts, operationId: saved}),
      body: saved => ({op: 'artifact_begin', to: 'all', request_id: saved, conversation_id: cid, name: input.name, media_type: input.mediaType, size: input.size, sha256: input.sha256}),
      changed: (client, saved) => at(client, cid).files.begin({...input, name: 'other.txt'}, {...opts, operationId: saved}),
      wrong: async client => {await assert.rejects(async () => at(client, cid).files.begin({...input, size: -1}, {...opts, operationId: id('wrong')}), notSent);},
    });
    const fileId = begun.id, files = client => at(client, cid).files;
    const part = (from, to) => new Uint8Array(bytes.subarray(from, to));
    const b64 = (from, to) => bytes.subarray(from, to).toString('base64');
    const raw = async (who, method, path, query, body) => fetch(`${spec[who].http}${path}?${new URLSearchParams(query)}`, {method, body,
      headers: {'content-type': 'application/octet-stream', authorization: 'Bearer ' + spec[who].credential}});
    const path = `/v1/conversations/${cid}/artifacts/${fileId}`;
    let appended = await change('Conversation.files.append', {
      call: (client, saved) => files(client).append(fileId, 0, part(0, 6), {...opts, operationId: saved}),
      body: saved => ({op: 'artifact_append', request_id: saved, conversation_id: cid, artifact_id: fileId, offset: 0, data: b64(0, 6)}),
      changed: (client, saved) => files(client).append(fileId, 0, part(0, 5), {...opts, operationId: saved}),
      wrong: async client => {await assert.rejects(async () => files(client).append(fileId, 0, new Uint8Array(32 * 1024 + 1), {...opts, operationId: id('wrong')}), notSent);},
    });
    assert.equal(appended.received, 6);
    // The byte route: the repeat over HTTP is the raw PUT under the same id.
    {
      const saved = id('upload');
      const uploaded = plain(await files(owner).upload(fileId, 6, part(6, 12), {...opts, operationId: saved}));
      const again = await (await raw('owner', 'PUT', path, {request_id: saved, offset: 6}, part(6, 12))).json();
      assert.deepEqual(uploaded, again.result.Ok.data);
      assert.equal(uploaded.received, 12);
      assert.deepEqual(plain(await files(owner).upload(fileId, 6, part(6, 12), {...opts, operationId: saved})), uploaded);
      await assert.rejects(files(owner).upload(fileId, 6, part(6, 11), {...opts, operationId: saved}), sdkError('conflict', 'refused', conflict));
      await assert.rejects(files(narrow).upload(fileId, 12, part(12, 18), {...opts, operationId: id('refused')}), sdkError('authentication', 'refused', forbidden));
      await assert.rejects(async () => files(owner).upload(fileId, 12, new Uint8Array(0), {...opts, operationId: id('wrong')}), notSent);
      emit({proven: 'Conversation.files.upload'});
    }
    const inspected = await read('Conversation.files.inspect', {
      call: client => files(client).inspect(fileId, opts),
      body: {op: 'artifact_inspect', conversation_id: cid, artifact_id: fileId},
      wrong: async client => {await assert.rejects(async () => files(client).inspect('', opts), notSent);},
    });
    assert.equal(inspected.received, 12);
    // A link is issued anew for each call, so the two answers differ in the secret path only.
    const sameLink = (a, b, name) => assert.deepEqual({...a, path: ''}, {...b, path: ''}, name);
    const up = await read('Conversation.files.issueUploadLink', {
      call: client => files(client).issueUploadLink(fileId, 60, opts),
      body: {op: 'artifact_upload_link', conversation_id: cid, artifact_id: fileId, expires_in: 60},
      same: sameLink,
      wrong: async client => {await assert.rejects(async () => files(client).issueUploadLink(fileId, -1, opts), notSent);},
    });
    assert.equal(up.purpose, 'upload');
    appended = await change('Conversation.files.appendByLink', {
      call: (client, saved) => files(client).appendByLink(fileId, up.path, 12, part(12, 18), {...opts, operationId: saved}),
      body: saved => ({op: 'artifact_link_append', request_id: saved, conversation_id: cid, artifact_id: fileId, link: up.path, offset: 12, data: b64(12, 18)}),
      changed: (client, saved) => files(client).appendByLink(fileId, up.path, 12, part(12, 17), {...opts, operationId: saved}),
      wrong: async client => {await assert.rejects(async () => files(client).appendByLink(fileId, '', 12, part(12, 18), {...opts, operationId: id('wrong')}), notSent);},
    });
    assert.equal(appended.received, 18);
    {
      const saved = id('upload-by-link');
      const uploaded = plain(await files(owner).uploadByLink(up, 18, part(18, bytes.length), {...opts, operationId: saved}));
      const again = await (await raw('owner', 'PUT', up.path, {request_id: saved, offset: 18}, part(18, bytes.length))).json();
      assert.deepEqual(uploaded, again.result.Ok.data);
      assert.equal(uploaded.received, bytes.length);
      await assert.rejects(files(owner).uploadByLink(up, 18, part(18, bytes.length - 1), {...opts, operationId: saved}), sdkError('conflict', 'refused', conflict));
      await assert.rejects(files(narrow).uploadByLink(up, 18, part(18, bytes.length), {...opts, operationId: id('refused')}), sdkError('authentication', 'refused', forbidden));
      await assert.rejects(async () => files(owner).uploadByLink({...up, conversation_id: 'another'}, 18, part(18, bytes.length), {...opts, operationId: id('wrong')}), notSent);
      emit({proven: 'Conversation.files.uploadByLink'});
    }
    const finished = await change('Conversation.files.finish', {
      call: (client, saved) => files(client).finish(fileId, {...opts, operationId: saved}),
      body: saved => ({op: 'artifact_finish', request_id: saved, conversation_id: cid, artifact_id: fileId}),
      wrong: async client => {await assert.rejects(async () => files(client).finish('', {...opts, operationId: id('wrong')}), notSent);},
    });
    assert.equal(finished.state, 'ready');
    const chunk = await read('Conversation.files.read', {
      call: client => files(client).read(fileId, 6, 12, opts),
      body: {op: 'artifact_get', conversation_id: cid, artifact_id: fileId, offset: 6, limit: 12},
      wrong: async client => {await assert.rejects(async () => files(client).read(fileId, 0, 0, opts), notSent);},
    });
    assert.equal(chunk.data, b64(6, 18));
    {
      const got = await files(owner).download(fileId, 6, 12, opts);
      const direct = await raw('owner', 'GET', path, {offset: 6, limit: 12});
      assert.deepEqual(Buffer.from(got.data), Buffer.from(await direct.arrayBuffer()));
      assert.deepEqual(Buffer.from(got.data), bytes.subarray(6, 18));
      assert.deepEqual([got.offset, got.eof], [Number(direct.headers.get('x-connect-offset')), direct.headers.get('x-connect-eof') === 'true']);
      assert.equal((await files(owner).download(fileId, 6, bytes.length, opts)).eof, true);
      await assert.rejects(files(narrow).download(fileId, 6, 12, opts), sdkError('authentication', 'read-only', forbidden));
      await assert.rejects(async () => files(owner).download(fileId, 0, 1024 * 1024 + 1, opts), notSent);
      emit({proven: 'Conversation.files.download'});
    }
    // A download link belongs to a message that carries the file.
    const members = (await at(owner, cid).refresh(opts)).participants;
    const messageId = id('message');
    await owner.raw.request(owner.raw.validate({v: 2, id: id('frame'), ts: new Date().toISOString(), type: 'message.send', cid, operation_id: id('send'),
      payload: {msg_id: messageId, to: [members.find(p => p.identityId === spec.peer.identity).id], content_type: 'text/plain', body: 'with a file', body_encoding: 'utf8',
        label: 'connect-messages', attachments: [{id: fileId, content_type: 'text/plain', size_bytes: bytes.length}], in_reply_to_msg: null}}), opts);
    const down = await read('Conversation.files.issueDownloadLink', {
      as: 'peer',
      call: client => files(client).issueDownloadLink(fileId, messageId, 60, opts),
      body: {op: 'artifact_download_link', conversation_id: cid, artifact_id: fileId, message_id: messageId, expires_in: 60},
      same: sameLink,
      wrong: async client => {await assert.rejects(async () => files(client).issueDownloadLink(fileId, '', 60, opts), notSent);},
    });
    assert.equal(down.purpose, 'download');
    const linked = await read('Conversation.files.readByLink', {
      as: 'peer',
      call: client => files(client).readByLink(fileId, down.path, 0, 6, opts),
      body: {op: 'artifact_link_get', conversation_id: cid, artifact_id: fileId, link: down.path, offset: 0, limit: 6},
      wrong: async client => {await assert.rejects(async () => files(client).readByLink(fileId, '', 0, 6, opts), notSent);},
    });
    assert.equal(linked.data, b64(0, 6));
    {
      const got = await files(peer).downloadByLink(down, 0, 6, opts);
      const direct = await raw('peer', 'GET', down.path, {offset: 0, limit: 6});
      assert.deepEqual(Buffer.from(got.data), Buffer.from(await direct.arrayBuffer()));
      assert.deepEqual(Buffer.from(got.data), bytes.subarray(0, 6));
      assert.equal(got.eof, false);
      await assert.rejects(files(narrow).downloadByLink(down, 0, 6, opts), sdkError('authentication', 'read-only', forbidden));
      await assert.rejects(async () => files(peer).downloadByLink({...down, path: ''}, 0, 6, opts), notSent);
      emit({proven: 'Conversation.files.downloadByLink'});
    }
    const deleted = await change('Conversation.files.delete', {
      call: (client, saved) => files(client).delete(fileId, {...opts, operationId: saved}),
      body: saved => ({op: 'artifact_delete', request_id: saved, conversation_id: cid, artifact_id: fileId}),
      wrong: async client => {await assert.rejects(async () => files(client).delete('', {...opts, operationId: id('wrong')}), notSent);},
    });
    assert.equal(deleted.state, 'deleted');
    await unsupported(client => files(client).inspect(fileId, opts));
    // No refusal of this group names a link's secret path.
    for (const secret of [up.path, down.path]) {
      const error = await files(narrow).readByLink(fileId, secret, 0, 6, opts).catch(error => error);
      assert.ok(!JSON.stringify([error.message, error.problem, error.stack]).includes(secret.split('/').at(-1)));
    }
  },
};

let failed;
try {
  await groups[spec.group]();
} catch (error) {
  failed = error;
  process.stderr.write(`${spec.group} at ${step}: ${error?.stack ?? error}\n`);
}
for (const client of closing) await client.close(opts).catch(() => {});
emit(failed ? {group: spec.group, failed: String(failed?.message ?? failed).slice(0, 2000)} : {group: spec.group, done: true});
process.exitCode = failed ? 1 : 0;
// Standard input may still be open in the starting program.
process.stdin.destroy();
