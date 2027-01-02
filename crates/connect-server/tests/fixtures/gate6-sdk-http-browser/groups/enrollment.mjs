// Enrollment: the page claims a sign-in the administrator approved. The claim
// is one request without a sign-in: POST /v2/enrollments/{id}/claim.
import {BrowserEnrollmentKey, BrowserEnrollmentStore} from '/sdk/browser.js';

export async function run(t) {
  const {assert, cfg} = t;
  const outer = globalThis.fetch, now = t.soon(0);
  const vault = new BrowserEnrollmentStore('sdk-http-claim-' + cfg.suffix);
  // What the package sends for a claim is kept, and can be changed on the way.
  const sent = [];
  let alter = cfg.plant === 'claim' ? broken : undefined;
  // The answer the package is given in place of the server's own.
  let answer;
  function broken(body) {
    const claim = JSON.parse(body), last = claim.signature.at(-5);
    return JSON.stringify({...claim, signature: claim.signature.slice(0, -5) + (last === 'A' ? 'B' : 'A') + claim.signature.slice(-4)});
  }
  globalThis.fetch = (address, init) => {
    if (String(address).endsWith('/claim')) {
      sent.push({address: String(address), body: init.body});
      if (alter) init = {...init, body: alter(init.body)};
    }
    if (answer && String(address).endsWith('/claim')) {
      const body = answer;
      return outer(address, init).then(response => new Response(JSON.stringify(body), {status: response.status, headers: {'Content-Type': 'application/json'}}));
    }
    return outer(address, init);
  };
  const direct = async (address, body) => {
    const response = await outer(address, {method: 'POST', redirect: 'error', credentials: 'omit', cache: 'no-store', headers: {'Content-Type': 'application/json'}, body});
    const whole = await response.json();
    return {status: response.status, result: whole.result, whole};
  };
  async function approved(word) {
    const name = `${cfg.suffix}-claim-${word}`, pair = await BrowserEnrollmentKey.generate('EdDSA');
    await vault.prepare(name, cfg.api_origin, {
      operation_id: 'approve-' + name, completion_operation_id: 'claim-' + name, identity_id: cfg.identity_id,
      device: {id: `device-claim-${word}-${cfg.suffix}`, kind: 'browser', platform: 'owned-Chrome'}, key_id: 'key-' + name, algorithm: pair.algorithm,
      public_key: pair.publicKey, transport: 'wss-webrtc', endpoint_address: location.origin + '/device/' + name, capabilities: ['control'],
      browser_origin: location.origin, operations: ['history', 'inbox'], recipients: [cfg.identity_id, cfg.recipient_id],
      credential_expires_at: now + 300, challenge_expires_at: now + 120,
    }, pair);
    const answer = await outer('/approve', {method: 'POST', headers: {'Content-Type': 'application/json'}, credentials: 'omit', body: JSON.stringify(await vault.request(name))});
    assert.equal(answer.status, 200, 'approved');
    return vault.acceptOffer(name, (await answer.json()).result.Ok);
  }
  try {
    t.step('Enrollment.claim');
    const session = await approved('first');
    // Wrong input is not sent.
    await assert.rejects(async () => session.claim({timeoutMs: 0}), error => error?.code === 'invalid-request');
    await assert.rejects(async () => session.claim({timeoutMs: 60001}), error => error?.code === 'invalid-request');
    assert.equal(sent.length, 0, 'wrong input sends nothing');
    // The claim: one request to the claim address of this enrollment.
    const issued = await session.claim();
    assert.equal(sent.length, 1, 'one request');
    assert.equal(sent[0].address, `${cfg.api_origin}/v2/enrollments/${session.offer.enrollment_id}/claim`, 'the claim address');
    const claim = JSON.parse(sent[0].body);
    assert.equal(claim.enrollment_id, session.offer.enrollment_id, 'names the enrollment');
    assert.equal(claim.operation_id, session.offer.request.completion_operation_id, 'under the id the request named');
    // The sign-in it answers is a real one: the server takes it.
    const grant = session.applicationReadOptions(issued, cfg.api_origin);
    const health = await outer(cfg.api_origin + '/v1/operations', {method: 'POST', redirect: 'error', credentials: 'omit',
      headers: {'Content-Type': 'application/json', Authorization: 'Bearer ' + grant.credential}, body: JSON.stringify({op: 'inbox', cursor: null, limit: 1, wait_ms: 0})});
    assert.equal(health.status, 200, 'the claimed sign-in is accepted');
    assert.ok((await health.json()).result.Ok, 'the claimed sign-in is accepted');
    // The exact repeat, over plain HTTP and through the package, is the same answer.
    const repeat = await direct(sent[0].address, sent[0].body);
    assert.equal(repeat.status, 200, 'the repeat over HTTP');
    const again = await session.claim();
    assert.equal(sent.length, 2, 'one request for the repeat');
    assert.equal(sent[1].body, sent[0].body, 'the repeat is the same bytes');
    assert.deepEqual(t.plain(again), t.plain(issued), 'the repeat through the package');
    assert.deepEqual(t.plain(session.applicationReadOptions(again, cfg.api_origin)), t.plain(grant), 'the same sign-in');
    assert.equal(repeat.result.Ok.credential.credential, grant.credential, 'the same sign-in as over HTTP');
    // A claim the server refuses: the signature is changed on the way. The
    // package reports the server's code and status, never its text.
    const second = await approved('second');
    alter = broken;
    const error = await second.claim().then(value => assert.ok(false, 'answered ' + JSON.stringify(value)), error => error);
    alter = undefined;
    const refused = await direct(sent[2].address, broken(sent[2].body));
    assert.ok(refused.result.Err, 'refused over HTTP');
    assert.equal(error.name, 'ConnectError', 'a typed refusal');
    assert.equal(error.code, refused.result.Err.code, 'the server\'s code');
    assert.equal(error.httpStatus, refused.status, 'the server\'s status');
    assert.equal(error.message, 'Enrollment refused; retain the original offer and key', 'no text of the server');
    for (const secret of [second.offer.challenge, claim.signature, grant.credential])
      assert.ok(!JSON.stringify([error.message, error.code, String(error.stack)]).includes(secret), 'no secret in the error');
    // The refusal spent nothing: the unchanged claim is answered.
    const late = await second.claim();
    assert.ok(second.applicationReadOptions(late, cfg.api_origin).credential !== grant.credential, 'a sign-in of its own');
    // An answer that belongs to another claim is thrown away: the whole
    // answer of the second enrollment, then the first's own answer with one
    // field of another enrollment, device, key, transport, page, id or person.
    const other = (await direct(sent[3].address, sent[3].body)).whole, own = repeat.whole;
    assert.ok(other.result.Ok && own.result.Ok, 'two real answers');
    const one = (field, inner) => {
      const copy = JSON.parse(JSON.stringify(own)), from = other.result.Ok;
      if (inner) copy.result.Ok.credential[field] = field === 'identity_id' ? cfg.recipient_id : from.credential[field];
      else copy.result.Ok[field] = field === 'transport' ? 'webtransport' : field === 'browser_origin' ? 'https://other.example' : from[field];
      return copy;
    };
    const strangers = {'another enrollment\'s answer': other, enrollment_id: one('enrollment_id'), endpoint_id: one('endpoint_id'), device_id: one('device_id'),
      key_id: one('key_id'), transport: one('transport'), browser_origin: one('browser_origin'),
      operation_id: one('operation_id', true), identity_id: one('identity_id', true)};
    for (const [label, body] of Object.entries(strangers)) {
      assert.ok(JSON.stringify(body) !== JSON.stringify(own), label + ' differs');
      answer = cfg.plant === 'answer' ? undefined : body;
      const thrown = await session.claim().then(value => ({kept: value}), error => error);
      answer = undefined;
      assert.ok(!thrown.kept, label + ': the sign-in is not kept');
      assert.equal(thrown.code, 'protocol', label);
      assert.ok(!JSON.stringify([thrown.message, String(thrown.stack)]).includes(other.result.Ok.credential.credential), label + ': no secret in the error');
    }
    assert.deepEqual(t.plain(await session.claim()), t.plain(issued), 'the server\'s own answer is still taken');
    t.proven('Enrollment.claim');
  } finally {
    globalThis.fetch = outer;
  }
}
