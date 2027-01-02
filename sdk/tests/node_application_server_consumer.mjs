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
import {createServer} from 'node:http';
import {readFile, realpath} from 'node:fs/promises';
import {createInterface} from 'node:readline';
import {fileURLToPath} from 'node:url';
import {CanonicalHttpClient, NodeAdministrativeClient, NodeClient, NodeEnrollment, NodeSdkError} from '@rudeless/connect';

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
  // A request that the listener cuts off has no JSON answer.
  const text = await response.text();
  try {
    return JSON.parse(text).result;
  } catch {
    return {Err: {code: 'http-' + response.status}};
  }
}
// The function under test, named when the group fails.
let step = 'start';
const plain = value => JSON.parse(JSON.stringify(value));
const plainValue = plain;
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
// A call or leg whose end the server cannot tell by itself.
const reconcile = {code: 409, category: 'state', reason: 'reconciliation_required'};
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

const enrollmentApproval = (name, publicKey, tens) => ({
    completion_operation_id: 'complete-' + name, identity_id: spec.owner.identity,
    device: {id: 'device-' + name, kind: 'desktop', platform: 'node-fixture'}, key_id: 'key-' + name, algorithm: 'EdDSA', public_key: publicKey,
    transport: 'quic', endpoint_address: `quic://device.fixture.invalid:4443/${name}`, capabilities: ['control', 'data'], browser_origin: null,
    operations: ['operation.get'], recipients: [spec.peer.identity], credential_expires_at: tens(240), challenge_expires_at: tens(120),
});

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
  // The starting program makes a provider call and a phone leg of the room in
  // its server. Status is compared with HTTP. A release is decided by the
  // server, which holds both itself: the refusal is the proof here, and the
  // success needs a restored copy.
  async calls() {
    const trusted = open('trusted'), operator = open('operator');
    closing.push(trusted, operator);
    const cid = await room(trusted);
    emit({room: cid});
    const {call, leg} = await line();
    const statement = {attestation: 'The old machine is switched off', original_stopped: true, call_over: true, accepted_by_unknown: false, without_ring_limit: false};
    const clients = {trusted};
    // The operator is no member of the room: the sign-in without the right.
    const outside = async (name, run, body, certainty) => {
      await assert.rejects(run(operator), sdkError('authentication', certainty, forbidden), name + ' without the right');
      assert.equal((await http('operator', body)).Err.code, 'forbidden', name);
    };
    const notLost = async (name, run, body) => {
      step = name;
      const saved = id('release');
      const error = await run(trusted, saved).then(value => assert.fail(`${name} answered ${JSON.stringify(value)}`), error => error);
      assert.ok(error instanceof NodeSdkError, String(error));
      assert.deepEqual([error.kind, error.certainty, plain(error.problem)], ['conflict', 'uncertain', reconcile], name);
      assert.equal(error.operation.operationId, saved, name);
      assert.equal((await http('trusted', body(saved))).Err.code, 'reconciliation-required', name);
      await outside(name, client => run(client, id('outside')), body(id('outside-http')), 'refused');
      // An empty statement is the server's to refuse.
      await assert.rejects(run(trusted, id('wrong'), {...statement, attestation: ''}), sdkError('validation', 'refused'), name + ' with an empty statement');
      await assert.rejects(async () => run(trusted, id('wrong'), {}), notSent, name);
      emit({proven: name + ` (refusal only: this server holds the ${name.includes('calls') ? 'call' : 'leg'} itself)`});
    };
    const status = await read('Conversation.calls.status', {
      as: 'trusted', clients, refused: false,
      call: client => at(client, cid).calls.status(call, opts),
      body: {op: 'call_status', conversation_id: cid, call_id: call},
      wrong: async client => {
        await assert.rejects(async () => at(client, cid).calls.status('', opts), notSent);
        // A leg's id names no call.
        await assert.rejects(at(client, cid).calls.status(leg, opts), sdkError('authentication', 'read-only', forbidden));
        await outside('Conversation.calls.status', other => at(other, cid).calls.status(call, opts), {op: 'call_status', conversation_id: cid, call_id: call}, 'read-only');
      },
    });
    assert.deepEqual([status.id, status.conversation_id, status.route_id, status.state, status.custody ?? null], [call, cid, 'calls-route', 'pending', null]);
    await notLost('Conversation.calls.release',
      (client, saved, said = statement) => at(client, cid).calls.release(call, said, {...opts, operationId: saved}),
      saved => ({op: 'call_release', request_id: saved, conversation_id: cid, call_id: call, release: statement}));
    const phone = await read('Conversation.phoneLegs.status', {
      as: 'trusted', clients, refused: false,
      call: client => at(client, cid).phoneLegs.status(leg, opts),
      body: {op: 'sip_status', conversation_id: cid, sip_leg_id: leg},
      wrong: async client => {
        await assert.rejects(async () => at(client, cid).phoneLegs.status('', opts), notSent);
        await assert.rejects(at(client, cid).phoneLegs.status(call, opts), sdkError('authentication', 'read-only', forbidden));
        await outside('Conversation.phoneLegs.status', other => at(other, cid).phoneLegs.status(leg, opts), {op: 'sip_status', conversation_id: cid, sip_leg_id: leg}, 'read-only');
      },
    });
    assert.deepEqual([phone.id, phone.conversation_id, phone.destination, phone.state, phone.custody ?? null], [leg, cid, 'sip:peer@127.0.0.1:9', 'pending', null]);
    await notLost('Conversation.phoneLegs.release',
      (client, saved, said = statement) => at(client, cid).phoneLegs.release(leg, said, {...opts, operationId: saved}),
      saved => ({op: 'sip_release', request_id: saved, conversation_id: cid, sip_leg_id: leg, release: statement}));
    await unsupported(client => at(client, cid).calls.status(call, opts));
    await unsupported(client => at(client, cid).phoneLegs.status(leg, opts));
  },
  // Wave 3. These functions have routes of their own; each is proven by its
  // result against the server's own state (the starting program looks the
  // result up in its Store), the exact repeat, a changed body under the same
  // id, a sign-in without the right and wrong input.
  async taskAccess() {
    const developer = open('developer'), plain = open('manager');
    closing.push(developer, plain);
    const cid = await room();
    emit({room: cid});
    const {task, expires} = await line();
    const definition = external => ({task_id: task, binding: {kind: 'native', adapter: 'wave3-adapter', external_id: external}, operations: ['inbox'], expires_at: expires});
    const refusedChange = (problem, kind = 'authentication') => sdkError(kind, 'refused', problem);
    step = 'Client.tasks.issueAccess';
    const issued = plainValue(await developer.tasks.issueAccess({definition: definition('node-binding')}, {...opts, operationId: 'node-grant'}));
    assert.equal(issued.kind, 'issued');
    const grant = issued.data.grant;
    assert.deepEqual([grant.task_id, grant.binding, grant.operations, grant.expires_at, grant.revoked], [task, definition('node-binding').binding, ['inbox'], expires, false]);
    assert.deepEqual(plainValue(await developer.tasks.issueAccess({definition: definition('node-binding')}, {...opts, operationId: 'node-grant'})), issued, 'the exact repeat');
    await assert.rejects(developer.tasks.issueAccess({definition: definition('node-other-binding')}, {...opts, operationId: 'node-grant'}), refusedChange(conflict, 'conflict'));
    await assert.rejects(plain.tasks.issueAccess({definition: definition('node-plain-binding')}, {...opts, operationId: 'node-plain-grant'}), refusedChange(forbidden));
    await assert.rejects(developer.tasks.issueAccess({definition: {...definition('node-unknown'), task_id: 'tsk_00000000000000000000000000'}}, {...opts, operationId: 'node-unknown'}), refusedChange(forbidden));
    await assert.rejects(developer.tasks.issueAccess({definition: {...definition('node-empty'), operations: []}}, {...opts, operationId: 'node-empty'}), sdkError('validation'));
    await assert.rejects(async () => developer.tasks.issueAccess('no object', {...opts, operationId: 'node-wrong'}), notSent);
    await unsupported(client => client.tasks.issueAccess({definition: definition('node-bare')}, {...opts, operationId: 'node-bare'}));
    emit({proven: 'Client.tasks.issueAccess'});
    step = 'Client.tasks.revokeAccess';
    await assert.rejects(plain.tasks.revokeAccess({grant_id: grant.id}, {...opts, operationId: 'node-plain-revoke'}), refusedChange(forbidden));
    await assert.rejects(developer.tasks.revokeAccess({grant_id: 'grt_00000000000000000000000000'}, {...opts, operationId: 'node-revoke-unknown'}), refusedChange({code: 401, category: 'auth', reason: 'authentication_failed'}));
    await assert.rejects(developer.tasks.revokeAccess({grant_id: ''}, {...opts, operationId: 'node-revoke-empty'}), sdkError('validation'));
    const revoked = plainValue(await developer.tasks.revokeAccess({grant_id: grant.id}, {...opts, operationId: 'node-revoke'}));
    assert.deepEqual(revoked, {kind: 'revoked', data: {grant_id: grant.id}});
    assert.deepEqual(plainValue(await developer.tasks.revokeAccess({grant_id: grant.id}, {...opts, operationId: 'node-revoke'})), revoked, 'the exact repeat');
    await unsupported(client => client.tasks.revokeAccess({grant_id: grant.id}, {...opts, operationId: 'node-bare-revoke'}));
    // The server held exactly this grant: an unknown one was answered 401 above.
    emit({proven: 'Client.tasks.revokeAccess'});
    // No refusal or error names the grant's secret.
    assert.ok(typeof issued.data.bearer === 'string' && issued.data.bearer.length > 0);
  },
  async discovery() {
    step = 'Client.discoverTransports';
    const found = plainValue(await owner.discoverTransports(opts));
    const response = await fetch(spec.owner.http + '/v2/discovery', {redirect: 'error', headers: {authorization: 'Bearer ' + spec.owner.credential}});
    assert.equal(response.status, 200);
    assert.deepEqual(found, await response.json());
    assert.equal(found.profile, 'connect/2');
    await unsupported(client => client.discoverTransports(opts));
    await assert.rejects(async () => owner.discoverTransports({timeoutMs: 0}), sdkError('validation', 'read-only')); // a read that was not sent
    // Without a valid sign-in: the starting program revokes this caller's.
    emit({revoke: 'owner'});
    await line();
    await assert.rejects(owner.discoverTransports(opts), sdkError('authentication', 'read-only', {code: 401, category: 'auth', reason: 'authentication_failed'}));
    assert.equal((await fetch(spec.owner.http + '/v2/discovery', {redirect: 'error', headers: {authorization: 'Bearer ' + spec.owner.credential}})).status, 401);
    emit({proven: 'Client.discoverTransports'});
  },
  // The claim of an approved device. The starting program holds the device's
  // key and signs; the package sends the claim through the `connect` command
  // and checks whose credential comes back. A claim carries no sign-in: its
  // right is the approval, so "without the right" is a revoked approval.
  async enrollment() {
    const admin = new NodeAdministrativeClient({config: spec.trusted.config, executable: spec.executable});
    closing.push(admin);
    const tens = seconds => Math.floor(Date.now() / 10000) * 10 + seconds;
    emit({key: true});
    const {public_key: publicKey} = await line();
    const offer = plainValue(await admin.enrollments.approve(enrollmentApproval('node', publicKey, tens), {...opts, operationId: 'node-approve'}));
    // The claim of the approved device: the starting program holds the key
    // and signs; the package sends the claim and checks whose credential it is.
    step = 'Enrollment.claim';
    const enrollment = new NodeEnrollment({endpoint: spec.owner.http, executable: spec.executable});
    emit({sign: offer});
    const {claim} = await line();
    const claimed = plainValue(await enrollment.claim(offer.enrollment_id, claim, opts));
    assert.deepEqual([claimed.enrollment_id, claimed.key_id, claimed.device_id, claimed.credential.identity_id], [offer.enrollment_id, 'key-node', 'device-node', spec.owner.identity]);
    assert.deepEqual(plainValue(await enrollment.claim(offer.enrollment_id, claim, opts)), claimed, 'the exact repeat');
    emit({authenticate: claimed.credential.credential});
    assert.deepEqual(await line(), {credential_id: claimed.credential.credential_id, identity_id: spec.owner.identity});
    // Wrong input: a proof that the approved key did not make.
    const forged = {...claim, signature: claim.signature.slice(0, -2) + (claim.signature.endsWith('AA') ? 'BB' : 'AA')};
    await assert.rejects(enrollment.claim(offer.enrollment_id, forged, opts), sdkError('authentication', undefined, forbidden));
    await assert.rejects(async () => enrollment.claim('another-enrollment', claim, opts), notSent);
    emit({proven: 'Enrollment.claim'});
    // The real command does not compare. A stand-in for the server answers the
    // command with the credential just issued, first as it is, then as one
    // made for another enrollment, device or key: the package keeps the first
    // and throws the others away.
    const answers = [];
    const standIn = createServer((request, response) => {
      request.resume();
      request.on('end', () => response.end(JSON.stringify({profile: 'connect-enrollment/1', result: {Ok: answers.shift()}})));
    });
    await new Promise(resolve => standIn.listen(0, '127.0.0.1', resolve));
    try {
      const through = new NodeEnrollment({endpoint: `http://127.0.0.1:${standIn.address().port}`, executable: spec.executable});
      answers.push(claimed);
      assert.deepEqual(plainValue(await through.claim(offer.enrollment_id, claim, opts)), claimed, 'the stand-in answers in the form the command reads');
      for (const [field, value] of [['enrollment_id', 'enr_another'], ['device_id', 'device-another'], ['key_id', 'key-another']]) {
        answers.push({...claimed, [field]: value});
        const error = await through.claim(offer.enrollment_id, claim, opts).then(kept => assert.fail(`kept a credential for another ${field}: ${kept[field]}`), error => error);
        sdkError('protocol', 'uncertain')(error);
        assert.ok(!JSON.stringify([error.message, error.problem ?? null, {...error}]).includes(claimed.credential.credential), field);
      }
      assert.equal(answers.length, 0);
    } finally {
      await new Promise(resolve => standIn.close(resolve));
    }
    emit({proven: 'Enrollment.claim (a credential for another enrollment, device or key is thrown away)'});

    // Without the right to claim: the approval was revoked before the claim.
    emit({key: true});
    const other = (await line()).public_key;
    const second = plainValue(await admin.enrollments.approve(enrollmentApproval('revoked', other, tens), {...opts, operationId: 'node-approve-revoked'}));
    await admin.enrollments.revoke(second.enrollment_id, {...opts, operationId: 'node-revoke-before-claim'});
    emit({sign: second});
    const late = (await line()).claim;
    await assert.rejects(enrollment.claim(second.enrollment_id, late, opts), sdkError('authentication', undefined, forbidden));
    emit({proven: 'Enrollment.claim (refused once the approval is revoked)'});

  },
  async administration() {
    const administrative = who => new NodeAdministrativeClient({config: spec[who].config, executable: spec.executable});
    const admin = administrative('trusted'), plain = administrative('manager'), human = administrative('consenter');
    closing.push(admin, plain, human);
    const refused = (problem, kind = 'authentication') => sdkError(kind, 'refused', problem);
    const tens = seconds => Math.floor(Date.now() / 10000) * 10 + seconds;
    // What a changing route owes: result, repeat, changed body, no right.
    const changing = async (name, {by = admin, call, input, changed, check}) => {
      step = name;
      const saved = id(name.split('.').slice(-2).join('-'));
      const original = input();
      const result = plainValue(await call(by, original, {...opts, operationId: saved}));
      assert.deepEqual(plainValue(await call(by, original, {...opts, operationId: saved})), result, name + ' repeated');
      await assert.rejects(call(by, changed(original), {...opts, operationId: saved}), refused(conflict, 'conflict'), name + ' changed under the same id');
      await assert.rejects(call(plain, input(), {...opts, operationId: id('plain')}), refused(forbidden), name + ' without the right');
      await assert.rejects(async () => call(by, 'no object', {...opts, operationId: id('wrong')}), notSent, name);
      await assert.rejects(async () => call(by, input(), opts), notSent, name + ' without an id');
      await check(result, original);
      emit({proven: name});
      return result;
    };
    const credential = () => ({identity_id: spec.owner.identity, operations: ['operation.get'], recipients: [spec.peer.identity], expires_at: tens(240)});
    await changing('AdministrativeClient.credentials.issue', {
      call: (client, input, options) => client.credentials.issue(input, options),
      input: credential,
      changed: input => ({...input, expires_at: input.expires_at + 10}),
      check: async (issued, input) => {
        assert.deepEqual([issued.identity_id, issued.operations, issued.recipients, issued.expires_at], [input.identity_id, input.operations, input.recipients, input.expires_at]);
        await assert.rejects(admin.credentials.issue({...credential(), identity_id: 'no-such-identity'}, {...opts, operationId: id('unknown')}), refused(forbidden));
        // The server holds exactly this credential: the secret signs in as it.
        emit({authenticate: issued.credential});
        assert.deepEqual(await line(), {credential_id: issued.credential_id, identity_id: spec.owner.identity});
      },
    });
    emit({key: true});
    const {public_key: publicKey} = await line();
    const approval = name => enrollmentApproval(name, publicKey, tens);
    const offer = await changing('AdministrativeClient.enrollments.approve', {
      call: (client, input, options) => client.enrollments.approve(input, options),
      input: () => approval('node'),
      changed: input => ({...input, capabilities: ['control']}),
      check: async (offer, input) => {
        assert.equal(offer.request.key_id, 'key-node');
        assert.equal(offer.request.public_key, publicKey);
        await assert.rejects(admin.enrollments.approve({...approval('late'), challenge_expires_at: tens(3720), credential_expires_at: tens(7440)}, {...opts, operationId: id('late')}), sdkError('validation', 'refused'));
      },
    });
    step = 'AdministrativeClient.enrollments.revoke';
    await assert.rejects(plain.enrollments.revoke(offer.enrollment_id, {...opts, operationId: id('plain-revoke')}), refused(forbidden));
    const revoked = plainValue(await admin.enrollments.revoke(offer.enrollment_id, {...opts, operationId: 'node-enrollment-revoke'}));
    assert.deepEqual([revoked.enrollment_id, revoked.revoked], [offer.enrollment_id, true]);
    assert.deepEqual(plainValue(await admin.enrollments.revoke(offer.enrollment_id, {...opts, operationId: 'node-enrollment-revoke'})), revoked, 'the exact repeat');
    await assert.rejects(admin.enrollments.revoke('no-such-enrollment', {...opts, operationId: id('unknown-revoke')}), refused(forbidden));
    await assert.rejects(async () => admin.enrollments.revoke('', {...opts, operationId: id('wrong')}), notSent);
    await assert.rejects(admin.enrollments.revoke('..', {...opts, operationId: id('dots')}), sdkError('validation'));
    emit({proven: 'AdministrativeClient.enrollments.revoke'});
    const delegation = () => ({identity_id: spec.owner.identity, operations: ['history'], recipients: [spec.owner.identity, spec.peer.identity], expires_at: tens(300)});
    await changing('AdministrativeClient.delegations.issue', {
      by: human,
      call: (client, input, options) => client.delegations.issue(input, options),
      input: delegation,
      changed: input => ({...input, expires_at: input.expires_at + 10}),
      check: async issued => {
        assert.deepEqual([issued.user_id, issued.identity_id], [spec.consenter.identity, spec.owner.identity]);
        await assert.rejects(human.delegations.issue({...delegation(), operations: ['send']}, {...opts, operationId: id('wider')}), refused(forbidden));
        emit({authenticate: issued.credential});
        assert.deepEqual(await line(), {credential_id: issued.credential_id, identity_id: spec.owner.identity});
      },
    });
  },
  async records() {
    const administrative = who => new NodeAdministrativeClient({config: spec[who].config, executable: spec.executable});
    const curator = administrative('curator'), plain = administrative('manager'), keeper = administrative('trusted');
    // The operator is no member of the conversation.
    const outsider = open('operator');
    closing.push(curator, plain, keeper, outsider);
    emit({ready: true});
    const made = await line();
    const session = client => at(client, made.cid).sessions.byId(made.sid);
    const refused = (problem, kind = 'authentication') => sdkError(kind, 'refused', problem);
    const unknown = '6b0f3c1e-5d2a-4c7e-9a41-0d2f4b8c9e10';
    step = 'Session.recordings.fetch';
    const first = plainValue(await session(owner).recordings.fetch({uuid: made.uuid}, opts));
    assert.equal(first.delivery, 'inline');
    assert.equal(first.record.uuid, made.uuid);
    assert.equal(JSON.parse(first.record.body).uuid, made.uuid);
    // The signed command needs no application part of the configuration.
    assert.deepEqual(plainValue(await session(bare).recordings.fetch({uuid: made.uuid}, opts)), first);
    await assert.rejects(session(outsider).recordings.fetch({uuid: made.uuid}, opts), sdkError('authentication', 'read-only', forbidden));
    await assert.rejects(session(owner).recordings.fetch({uuid: unknown}, opts), sdkError('application', 'read-only', {code: 404, category: 'recording', reason: 'record_not_found'}));
    await assert.rejects(async () => session(owner).recordings.fetch({}, opts), notSent);
    await assert.rejects(async () => session(owner).recordings.fetch({uuid: made.uuid, other: 'x'}, opts), notSent);

    step = 'AdministrativeClient.records.redact';
    const redaction = revision => ({conversation_id: made.cid, session_id: made.sid, expected_revision: revision,
      sources: [{target: {kind: 'participant', participant_id: made.own, membership_epoch: 1}, mode: 'metadata'}]});
    await assert.rejects(plain.records.redact(made.uuid, redaction(made.revision), {...opts, operationId: 'node-redact-plain'}), refused(forbidden));
    await assert.rejects(curator.records.redact(unknown, redaction(made.revision), {...opts, operationId: 'node-redact-unknown'}), refused({code: 404, category: 'state', reason: 'resource_not_found'}, 'application'));
    await assert.rejects(async () => curator.records.redact('', redaction(made.revision), {...opts, operationId: 'node-redact-wrong'}), notSent);
    const receipt = plainValue(await curator.records.redact(made.uuid, redaction(made.revision), {...opts, operationId: 'node-redact'}));
    assert.deepEqual([receipt.operation_id, receipt.uuid, receipt.action, receipt.revision], ['node-redact', made.uuid, 'redact', made.revision + 1]);
    assert.deepEqual(plainValue(await curator.records.redact(made.uuid, redaction(made.revision), {...opts, operationId: 'node-redact'})), receipt, 'the exact repeat');
    await assert.rejects(curator.records.redact(made.uuid, redaction(made.revision + 1), {...opts, operationId: 'node-redact'}), refused(conflict, 'conflict'));
    // The record the server now gives is another one: the participant is gone.
    const second = plainValue(await session(owner).recordings.fetch({uuid: made.uuid}, opts));
    assert.notEqual(second.record.content_hash, first.record.content_hash);
    assert.ok(!JSON.parse(second.record.body).parties.some(party => party.connect_participant_id === made.own));
    emit({proven: 'Session.recordings.fetch'});
    emit({proven: 'AdministrativeClient.records.redact'});

    // A larger record comes as a reference; the download reads it once.
    step = 'Client.records.download';
    emit({enlarge: true});
    await line();
    const large = await session(owner).recordings.fetch({uuid: made.uuid}, opts);
    assert.equal(large.delivery, 'url');
    // The reference shows nothing of the link it stands for.
    assert.ok(!/record-references|https?:/.test(JSON.stringify(large) + String(large.reference) + Object.keys(large.reference).join()));
    const bytes = await owner.records.download(large.reference, opts);
    assert.equal(bytes.mediaType, 'application/vcon+json');
    assert.ok(bytes.data instanceof Uint8Array && bytes.data.length > 3 * 1024 * 1024); // a line above the usual 2 MiB
    assert.equal(JSON.parse(Buffer.from(bytes.data).toString('utf8')).uuid, made.uuid);
    // Another client's helper does not know the reference: nothing is sent.
    await assert.rejects(async () => outsider.records.download(large.reference, opts), notSent);
    await assert.rejects(async () => owner.records.download({}, opts), notSent);
    await assert.rejects(async () => owner.records.download('ref_0123456789abcdef0123456789abcdef', opts), notSent);

    step = 'AdministrativeClient.records.delete';
    const deletion = revision => ({conversation_id: made.cid, session_id: made.sid, expected_revision: revision});
    const current = made.revision + 2;
    // Somebody who took part may remove what is theirs, not the whole record.
    await assert.rejects(curator.records.delete(made.uuid, deletion(current), {...opts, operationId: 'node-delete-part'}), refused(forbidden));
    await assert.rejects(plain.records.delete(made.uuid, deletion(current), {...opts, operationId: 'node-delete-plain'}), refused(forbidden));
    await assert.rejects(keeper.records.delete(made.uuid, deletion(made.revision), {...opts, operationId: 'node-delete-stale'}), refused(conflict, 'conflict'));
    await assert.rejects(async () => keeper.records.delete(made.uuid, 'no object', {...opts, operationId: 'node-delete-wrong'}), notSent);
    const deleted = plainValue(await keeper.records.delete(made.uuid, deletion(current), {...opts, operationId: 'node-delete'}));
    assert.deepEqual([deleted.action, deleted.revision], ['delete', current + 1]);
    assert.deepEqual(plainValue(await keeper.records.delete(made.uuid, deletion(current), {...opts, operationId: 'node-delete'})), deleted, 'the exact repeat');
    await assert.rejects(keeper.records.delete(made.uuid, deletion(current + 1), {...opts, operationId: 'node-delete'}), refused(conflict, 'conflict'));
    // Deleted: the server has no record to give, and the reference is void.
    await assert.rejects(session(owner).recordings.fetch({uuid: made.uuid}, opts), sdkError('application', 'read-only', {code: 404, category: 'recording', reason: 'record_not_found'}));
    await assert.rejects(owner.records.download(large.reference, opts), sdkError('application', 'read-only', {code: 404, category: 'state', reason: 'resource_not_found'}));
    emit({proven: 'Client.records.download'});
    emit({proven: 'AdministrativeClient.records.delete'});
  },
  async incomingContacts() {
    const administrative = who => new NodeAdministrativeClient({config: spec[who].config, executable: spec.executable});
    // Held contacts are the installation administrator's to decide.
    const admin = administrative('operator'), plain = administrative('manager');
    closing.push(admin, plain);
    emit({ready: true});
    const {rooms} = await line();
    const refused = (problem, kind = 'authentication') => sdkError(kind, 'refused', problem);
    const readRefused = sdkError('authentication', 'read-only', forbidden);
    step = 'AdministrativeClient.incomingContacts.list';
    // One page for one call.
    const page = plainValue(await admin.incomingContacts.list({after: null, limit: 1}, opts));
    assert.equal(page.kind, 'page');
    assert.equal(page.page.contacts.length, 1);
    const first = page.page.contacts[0];
    assert.deepEqual([first.state, first.candidates.length], ['held', 2]);
    assert.ok(page.page.next, 'a second page waits for a second call');
    const next = plainValue(await admin.incomingContacts.list({after: page.page.next, limit: 1}, opts));
    assert.equal(next.page.contacts.length, 1);
    const second = next.page.contacts[0];
    assert.notEqual(second.id, first.id);
    await assert.rejects(plain.incomingContacts.list({after: null, limit: 8}, opts), readRefused);
    await assert.rejects(admin.incomingContacts.list({after: 'not-a-cursor', limit: 8}, opts), sdkError('validation', 'read-only', {code: 400, category: 'validation', reason: 'invalid_request'}));
    await assert.rejects(admin.incomingContacts.list({after: null, limit: 0}, opts), sdkError('validation'));
    await assert.rejects(async () => admin.incomingContacts.list('no object', opts), notSent);
    emit({proven: 'AdministrativeClient.incomingContacts.list'});

    step = 'AdministrativeClient.incomingContacts.get';
    assert.deepEqual(plainValue(await admin.incomingContacts.get({contact_id: first.id}, opts)), {kind: 'contact', contact: first});
    await assert.rejects(plain.incomingContacts.get({contact_id: first.id}, opts), readRefused);
    await assert.rejects(admin.incomingContacts.get({contact_id: 'no-such-contact'}, opts), readRefused);
    await assert.rejects(async () => admin.incomingContacts.get(7, opts), notSent);
    emit({proven: 'AdministrativeClient.incomingContacts.get'});

    step = 'AdministrativeClient.incomingContacts.resolve';
    const chosen = first.candidates.find(c => c.conversation_id === rooms[1]), other = first.candidates.find(c => c.conversation_id === rooms[0]);
    const selection = () => ({contact_id: first.id, candidate_id: chosen.id, expected_revision: 0});
    await assert.rejects(plain.incomingContacts.resolve(selection(), {...opts, operationId: 'node-resolve-plain'}), refused(forbidden));
    await assert.rejects(admin.incomingContacts.resolve({...selection(), expected_revision: 1}, {...opts, operationId: 'node-resolve-stale'}), refused(conflict, 'conflict'));
    await assert.rejects(async () => admin.incomingContacts.resolve(selection(), opts), notSent);
    const resolved = plainValue(await admin.incomingContacts.resolve(selection(), {...opts, operationId: 'node-resolve'}));
    assert.deepEqual([resolved.kind, resolved.contact.state, resolved.contact.decision.operation_id, resolved.contact.decision.candidate_id], ['contact', 'resolved', 'node-resolve', chosen.id]);
    // The held message is now in the chosen conversation and not in the other.
    for (const [cid, expected] of [[rooms[1], 1], [rooms[0], 0]]) {
      const history = plainValue(await at(owner, cid).history({limit: 100}, opts));
      assert.equal(JSON.stringify(history).split('held for a decision').length - 1, expected, cid);
    }
    assert.deepEqual(plainValue(await admin.incomingContacts.resolve(selection(), {...opts, operationId: 'node-resolve'})), resolved, 'the exact repeat');
    await assert.rejects(admin.incomingContacts.resolve({...selection(), candidate_id: other.id}, {...opts, operationId: 'node-resolve'}), refused(conflict, 'conflict'));
    emit({proven: 'AdministrativeClient.incomingContacts.resolve'});

    step = 'AdministrativeClient.incomingContacts.reject';
    const rejection = () => ({contact_id: second.id, expected_revision: 0, reason: 'not for these rooms'});
    await assert.rejects(plain.incomingContacts.reject(rejection(), {...opts, operationId: 'node-reject-plain'}), refused(forbidden));
    const rejected = plainValue(await admin.incomingContacts.reject(rejection(), {...opts, operationId: 'node-reject'}));
    assert.deepEqual([rejected.contact.state, rejected.contact.decision.operation_id], ['rejected', 'node-reject']);
    assert.deepEqual(plainValue(await admin.incomingContacts.reject(rejection(), {...opts, operationId: 'node-reject'})), rejected, 'the exact repeat');
    await assert.rejects(admin.incomingContacts.reject({...rejection(), reason: 'another reason'}, {...opts, operationId: 'node-reject'}), refused(conflict, 'conflict'));
    await assert.rejects(admin.incomingContacts.reject({...rejection(), contact_id: 'no-such-contact'}, {...opts, operationId: 'node-reject-unknown'}), refused(forbidden));
    // Both are decided: a get reads what the decisions left.
    assert.deepEqual(plainValue(await admin.incomingContacts.get({contact_id: second.id}, opts)), rejected);
    emit({proven: 'AdministrativeClient.incomingContacts.reject'});
  },
  // On a restored copy the server no longer holds the call and the leg
  // itself: a member whose sign-in may reconcile releases them.
  async copiedCalls() {
    const trusted = open('trusted'), releaser = open('releaser');
    closing.push(trusted, releaser);
    emit({ready: true});
    const {room: cid, call, leg} = await line();
    const statement = {attestation: 'The old machine is switched off', original_stopped: true, call_over: true, accepted_by_unknown: false, without_ring_limit: false};
    const clients = {trusted};
    for (const [name, group, op, key, value] of [['calls', 'calls', 'call', 'call_id', call], ['phoneLegs', 'phoneLegs', 'sip', 'sip_leg_id', leg]]) {
      const status = {op: op + '_status', conversation_id: cid, [key]: value};
      const held = await read(`Conversation.${name}.status`, {
        as: 'trusted', clients, call: client => at(client, cid)[group].status(value, opts), body: status,
        wrong: async client => {await assert.rejects(async () => at(client, cid)[group].status('', opts), notSent);},
      });
      assert.deepEqual([held.id, held.state, held.custody], [value, 'uncertain', 'held']);
      // A call that is not over is not released, also on the copy.
      const notOver = {...statement, call_over: false};
      await assert.rejects(at(trusted, cid)[group].release(value, notOver, {...opts, operationId: id('not-over')}), sdkError('conflict', undefined, reconcile));
      assert.equal((await http('trusted', {op: op + '_release', request_id: id('not-over-http'), conversation_id: cid, [key]: value, release: notOver})).Err.code, 'reconciliation-required');
      const released = await change(`Conversation.${name}.release`, {
        as: 'trusted', clients,
        call: (client, saved) => at(client, cid)[group].release(value, statement, {...opts, operationId: saved}),
        body: saved => ({op: op + '_release', request_id: saved, conversation_id: cid, [key]: value, release: statement}),
        wrong: async client => {
          await assert.rejects(async () => at(client, cid)[group].release(value, {}, {...opts, operationId: id('wrong')}), notSent);
          // A member whose sign-in has the release operations but may not
          // reconcile or observe: refused by the function and by plain HTTP.
          const other = id('releaser');
          await assert.rejects(at(releaser, cid)[group].release(value, statement, {...opts, operationId: other}), sdkError('authentication', 'refused', forbidden));
          assert.equal((await http('releaser', {op: op + '_release', request_id: id('releaser-http'), conversation_id: cid, [key]: value, release: statement})).Err.code, 'forbidden');
          // The same person's ordinary sign-in may not release.
          await assert.rejects(at(owner, cid)[group].release(value, statement, {...opts, operationId: id('ordinary')}), sdkError('authentication', 'refused', forbidden));
        },
      });
      assert.deepEqual([released.id, released.state], [value, 'uncertain']);
      assert.notEqual(released.custody, 'held');
      assert.equal((await http('trusted', status)).Ok.data.custody, 'released');
      await unsupported(client => at(client, cid)[group].status(value, opts));
    }
  },
  // No bound of the package or its helper lies below the server's 1 MiB for
  // a file piece: a piece above the helper's usual 64 KiB line reaches the
  // server, and what the server says comes back.
  async largePiece() {
    const cid = await room();
    const tooLarge = sdkError('validation', 'refused', {code: 413, category: 'validation', reason: 'request_too_large'});
    const begin = async (name, bytes) => plain(await at(owner, cid).files.begin({name, mediaType: 'application/octet-stream', size: bytes.length, sha256: createHash('sha256').update(bytes).digest('hex'), to: 'all'}, {...opts, operationId: id('begin')}));
    // This server takes pieces of up to 1 MiB. Two pieces of 100 KiB, one by
    // each function, make a whole file that reads back the same.
    const bytes = Buffer.alloc(200 * 1024);
    for (let i = 0; i < bytes.length; i++) bytes[i] = (i * 31 + (i >> 9)) & 255;
    const half = bytes.length / 2, file = await begin('large.bin', bytes);
    step = 'Conversation.files.append';
    const appended = plain(await at(owner, cid).files.append(file.id, 0, new Uint8Array(bytes.subarray(0, half)), {...opts, operationId: id('piece')}));
    assert.equal(appended.received, half);
    step = 'Conversation.files.upload';
    const uploaded = plain(await at(owner, cid).files.upload(file.id, half, new Uint8Array(bytes.subarray(half)), {...opts, operationId: id('piece')}));
    assert.equal(uploaded.received, bytes.length);
    await at(owner, cid).files.finish(file.id, {...opts, operationId: id('finish')});
    step = 'reading the two pieces back';
    const back = [];
    for (let offset = 0; offset < bytes.length; offset += 32 * 1024) back.push(Buffer.from((await at(owner, cid).files.read(file.id, offset, 32 * 1024, opts)).data, 'base64'));
    assert.ok(Buffer.concat(back).equals(bytes));
    emit({answer: 'two pieces of 100 KiB', accepted: true});
    // A whole megabyte. As raw bytes the server takes it. As base64 inside an
    // operation it is longer than any request the server reads: the request
    // is cut off, which the function tells as the server's refusal, as plain
    // HTTP is answered 413.
    const whole = Buffer.alloc(1024 * 1024, 'm');
    const second = await begin('megabyte.bin', whole);
    step = 'Conversation.files.append of 1 MiB';
    const saved = id('megabyte');
    await assert.rejects(at(owner, cid).files.append(second.id, 0, new Uint8Array(whole), {...opts, operationId: saved}), tooLarge);
    assert.deepEqual(await http('owner', {op: 'artifact_append', request_id: id('direct'), conversation_id: cid, artifact_id: second.id, offset: 0, data: whole.toString('base64')}), {Err: {code: 'http-413'}});
    step = 'Conversation.files.upload of 1 MiB';
    const megabyte = plain(await at(owner, cid).files.upload(second.id, 0, new Uint8Array(whole), {...opts, timeoutMs: 20000, operationId: id('megabyte')}));
    assert.equal(megabyte.received, whole.length);
    emit({answer: 'a megabyte', accepted: true});
    // Above the server's own maximum nothing is sent.
    await assert.rejects(async () => at(owner, cid).files.append(second.id, 0, new Uint8Array(1024 * 1024 + 1), {...opts, operationId: id('over')}), notSent);
    await assert.rejects(async () => at(owner, cid).files.upload(second.id, 0, new Uint8Array(1024 * 1024 + 1), {...opts, operationId: id('over')}), notSent);
    emit({answer: 'above a megabyte', sent: false});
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
    await assert.rejects(async () => owner.conversations.list({...query, limit: -1}, opts), notSent);
    // The signed command needs no application part of the configuration.
    // (The cursor is sealed anew for every answer.)
    const unconfigured = plain(await bare.conversations.list({...query, limit: 1}, opts));
    assert.deepEqual(unconfigured.conversations, first.conversations);
    assert.equal(typeof unconfigured.next_cursor, 'string');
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
      wrong: async client => {await assert.rejects(async () => client.membershipInvitations({limit: -1}, opts), notSent);
        // The server's own bound: 100 is sent, 101 is not.
        await client.membershipInvitations({limit: 100}, opts);
        await assert.rejects(async () => client.membershipInvitations({limit: 101}, opts), notSent);
        await assert.rejects(async () => client.membershipInvitations({limit: 0}, opts), notSent);},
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
  // A link the running server issued passes the helper's byte verb both ways.
  async link() {
    const cid = await room();
    const bytes = Buffer.from('bytes that travel by a link of the running server', 'utf8');
    const files = client => at(client, cid).files;
    const begun = plain(await files(owner).begin({name: 'linked.txt', mediaType: 'text/plain', size: bytes.length, sha256: createHash('sha256').update(bytes).digest('hex'), to: 'all'}, {...opts, operationId: id('begin')}));
    const up = plain(await files(owner).issueUploadLink(begun.id, 60, opts));
    // The server's own token, far longer than a short test value.
    assert.ok(up.path.startsWith(`/v1/conversations/${cid}/artifacts/${begun.id}/links/`) && up.path.split('/').at(-1).length > 512, 'not a real link');
    const half = Math.floor(bytes.length / 2);
    assert.equal(plain(await files(owner).uploadByLink(up, 0, new Uint8Array(bytes.subarray(0, half)), {...opts, operationId: id('part')})).received, half);
    assert.equal(plain(await files(owner).uploadByLink(up, half, new Uint8Array(bytes.subarray(half)), {...opts, operationId: id('part')})).received, bytes.length);
    assert.equal(plain(await files(owner).finish(begun.id, {...opts, operationId: id('finish')})).state, 'ready');
    const members = (await at(owner, cid).refresh(opts)).participants;
    const messageId = id('message');
    await owner.raw.request(owner.raw.validate({v: 2, id: id('frame'), ts: new Date().toISOString(), type: 'message.send', cid, operation_id: id('send'),
      payload: {msg_id: messageId, to: [members.find(p => p.identityId === spec.peer.identity).id], content_type: 'text/plain', body: 'with a file', body_encoding: 'utf8',
        label: 'connect-messages', attachments: [{id: begun.id, content_type: 'text/plain', size_bytes: bytes.length}], in_reply_to_msg: null}}), opts);
    const down = plain(await files(peer).issueDownloadLink(begun.id, messageId, 60, opts));
    assert.ok(down.path.split('/').at(-1).length > 512, 'not a real link');
    const got = await files(peer).downloadByLink(down, 0, bytes.length, opts);
    assert.deepEqual(Buffer.from(got.data), bytes);
    assert.equal(got.eof, true);
    // The same bytes by the plain route, as the plain HTTP caller.
    const direct = await fetch(`${spec.peer.http}${down.path}?${new URLSearchParams({offset: 0, limit: bytes.length})}`, {headers: {authorization: 'Bearer ' + spec.peer.credential}});
    assert.deepEqual(Buffer.from(await direct.arrayBuffer()), bytes);
    emit({proven: 'a real link passes application_bytes'});
  },
  // A request the helper cannot read is refused, and the same helper
  // answers the next call.
  async malformed() {
    const cid = await room();
    const expiresAt = soon(600);
    // The `application` verb: a body that is no operation.
    await assert.rejects(owner.availability.set({state: 'asleep', expiresAt}, {...opts, operationId: id('wrong')}), notSent);
    assert.equal(plain(await owner.health(opts)).status ?? 'ok', (await http('owner', {op: 'health'})).Ok.data.status ?? 'ok');
    // The `application_bytes` verb: a link with a field the helper does not know.
    const bytes = Buffer.from('twelve bytes', 'utf8');
    const begun = plain(await at(owner, cid).files.begin({name: 'a.txt', mediaType: 'text/plain', size: bytes.length, sha256: createHash('sha256').update(bytes).digest('hex'), to: 'all'}, {...opts, operationId: id('begin')}));
    const up = plain(await at(owner, cid).files.issueUploadLink(begun.id, 60, opts));
    await assert.rejects(at(owner, cid).files.uploadByLink({...up, surprise: true}, 0, new Uint8Array(bytes), {...opts, operationId: id('wrong')}), notSent);
    // The same client, so the same helper process, still uploads and reads.
    assert.equal(plain(await at(owner, cid).files.uploadByLink(up, 0, new Uint8Array(bytes), {...opts, operationId: id('part')})).received, bytes.length);
    assert.equal(plain(await at(owner, cid).files.finish(begun.id, {...opts, operationId: id('finish')})).state, 'ready');
    assert.deepEqual(Buffer.from((await at(owner, cid).files.download(begun.id, 0, bytes.length, opts)).data), bytes);
    emit({proven: 'the helper lives on after a malformed request'});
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
        await assert.rejects(async () => client.inbox.read({limit: 50, waitMs: -1}, opts), notSent);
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
      wrong: async client => {await assert.rejects(async () => at(client, cid).context.view(-1, opts), notSent);},
    });
    assert.equal(view.conversation_id ?? cid, cid);
    await read('Conversation.context.deliveries', {
      call: client => at(client, cid).context.deliveries({limit: 20}, opts),
      body: {op: 'context_deliveries', conversation_id: cid, before: null, limit: 20},
      wrong: async client => {await assert.rejects(async () => at(client, cid).context.deliveries({limit: -1}, opts), notSent);},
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
      wrong: async client => {await assert.rejects(async () => files(client).append(fileId, 0, new Uint8Array(1024 * 1024 + 1), {...opts, operationId: id('wrong')}), notSent);},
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
