// The built browser package in a real page. Four callers sign in through the
// public enrollment: `owner` and `peer` with the group's rights, `narrow` (the
// owner's identity with a sign-in that lacks them) and `bare` (no application
// part at all). The group's module then calls every function once and
// compares it with the same operation sent by plain fetch as the same caller.
//
// For every function: the result (equal to the HTTP answer), a refusal for a
// caller whose sign-in lacks the right (with the server's public problem), a
// refusal for wrong input, and for a changing call the exact repeat and a
// changed body under the same id.
import {applicationProblem} from '/sdk/application_problems.js';
import {BrowserEnrollmentKey, BrowserEnrollmentStore, BrowserSdkClient, BrowserSdkError, sdkId} from '/sdk/browser.js';

const plainFetch = globalThis.fetch.bind(globalThis);
const decode = s => Uint8Array.from(atob(s.replaceAll('-', '+').replaceAll('_', '/')), v => v.charCodeAt(0));
const sorted = value => Array.isArray(value) ? value.map(sorted)
  : value && typeof value === 'object' && !(value instanceof Uint8Array)
    ? Object.fromEntries(Object.keys(value).sort().map(key => [key, sorted(value[key])]))
    : value;
/** JSON form of a value: what the wire carried, bytes as numbers. */
export const plain = value => JSON.parse(JSON.stringify(value, (_, v) => v instanceof Uint8Array ? [...v] : v));

export const assert = Object.assign((value, label) => {
  if (!value) throw Error('assertion failed: ' + label);
}, {
  ok: (value, label) => assert(value, label),
  equal: (left, right, label) => {
    if (left !== right) throw Error(`${label ?? 'equal'}: ${JSON.stringify(left)} is not ${JSON.stringify(right)}`);
  },
  deepEqual: (left, right, label) => {
    const [a, b] = [JSON.stringify(sorted(plain(left))), JSON.stringify(sorted(plain(right)))];
    if (a !== b) throw Error(`${label ?? 'deepEqual'}: ${a} is not ${b}`);
  },
  /** The promise (or the call) fails, and `check` accepts its error. */
  rejects: async (work, check, label) => {
    let error;
    try {
      await (typeof work === 'function' ? work() : work);
    } catch (caught) {
      error = caught;
    }
    if (!error) throw Error((label ?? 'rejects') + ': it answered');
    try {
      check(error);
    } catch (wrong) {
      throw Error(`${label ?? 'rejects'}: ${wrong.message}`);
    }
  },
});

/** An SDK error of this kind, certainty and public problem. Never a message text of the server. */
export const sdkError = (kind, certainty, problem) => error => {
  if (!(error instanceof BrowserSdkError)) throw Error('not an SDK error: ' + String(error?.stack ?? error));
  assert.equal(error.kind, kind, 'kind');
  if (certainty) assert.equal(error.certainty, certainty, 'certainty');
  if (problem) assert.deepEqual(error.problem, problem, 'problem');
};
/** As `check`, and nothing of the error holds `text` (the server's message
 * of the same refusal over plain HTTP, or a secret). */
export const silent = (check, text) => error => {
  check(error);
  if (text) assert.equal(JSON.stringify([error.message, error.problem, String(error.stack), String(error)]).includes(text), false, 'the error holds none of the server\'s text');
};
export const forbidden = {code: 403, category: 'auth', reason: 'forbidden'};
export const conflict = {code: 409, category: 'conflict', reason: 'operation_conflict'};
export const invalidRequest = {code: 400, category: 'validation', reason: 'invalid_request'};
export const notSent = sdkError('validation', 'not-submitted');

async function post(path, value) {
  const response = await plainFetch(path, {method: 'POST', headers: {'Content-Type': 'application/json'}, credentials: 'omit', body: JSON.stringify(value)});
  assert(response.ok, 'the fixture backend answered ' + response.status + ' for ' + path);
  return response.json();
}

globalThis.runBrowserFixture = async cfg => {
  let step = 'sign-in';
  const clients = [];
  try {
    const key = await crypto.subtle.importKey('raw', decode(cfg.server_public_raw), {name: 'Ed25519'}, true, ['verify']);
    const server = {key, keyId: cfg.server_keyid, algorithm: 'EdDSA', notBefore: cfg.server_not_before, expiresAt: cfg.server_expires_at};
    const pins = [{algorithm: 'sha-256', value: decode(cfg.certificate_sha256)}];
    const vault = new BrowserEnrollmentStore('sdk-http-' + cfg.suffix), now = Math.floor(Date.now() / 1000);
    const wt = cfg.transport === 'webtransport';
    const contact = {url: wt ? cfg.wt_url : cfg.wss_url, server, ...(wt ? {serverCertificateHashes: pins} : {})};
    const everyone = [cfg.identity_id, cfg.recipient_id];

    // One sign-in of one device: approved by the deployment's backend, claimed by the page.
    async function enrol(name, identity, device, transport, capabilities, operations) {
      const pair = await BrowserEnrollmentKey.generate('EdDSA');
      await vault.prepare(name, cfg.api_origin, {
        operation_id: 'approve-' + name, completion_operation_id: 'claim-' + name, identity_id: identity,
        device: {id: device, kind: 'browser', platform: 'owned-Chrome'}, key_id: 'key-' + name, algorithm: pair.algorithm,
        public_key: pair.publicKey, transport, endpoint_address: location.origin + '/device/' + name, capabilities,
        browser_origin: location.origin, operations, recipients: everyone,
        credential_expires_at: now + 300, challenge_expires_at: now + 120,
      }, pair);
      const offer = (await post('/approve', await vault.request(name))).result.Ok;
      const session = await vault.acceptOffer(name, offer);
      return {session, issued: await session.claim()};
    }
    const callers = {};
    async function caller(who, identity, operations) {
      const device = `device-${who}-${cfg.suffix}`, control = `${cfg.suffix}-${who}-control`;
      await enrol(control, identity, device, cfg.transport, ['control', 'data'],
        ['conversation.get', 'conversation.subscribe', 'create', 'history', 'operation.get', 'send', ...(who === 'narrow' ? [] : cfg.scene?.control ?? [])]);
      let application;
      if (operations) {
        const {session, issued} = await enrol(`${cfg.suffix}-${who}-application`, identity, device, 'wss-webrtc', ['control'], operations);
        application = session.applicationReadOptions(issued, cfg.api_origin);
      }
      const client = await BrowserSdkClient.connect({
        tenantId: 'tnt_default', identityId: identity, deviceId: device,
        endpoints: {[cfg.transport]: contact.url}, preferredTransport: cfg.transport, timeoutMs: 8000,
        resolveEnrollment: vault.resolveProfiles({[cfg.transport]: {name: control, contact}}),
        ...(application ? {resolveApplicationRead: async () => application} : {}),
      });
      clients.push(client);
      assert.equal(client.transport.selectedTransport, cfg.transport, who + ' on the transport of this run');
      callers[who] = {client, identity, application};
      return client;
    }
    const owner = await caller('owner', cfg.identity_id, cfg.operations);
    const peer = await caller('peer', cfg.recipient_id, cfg.operations);
    const narrow = await caller('narrow', cfg.identity_id, cfg.narrow_operations ?? ['history']);
    const bare = await caller('bare', cfg.identity_id);
    // More callers of the owner's identity, each with its own rights:
    // scene.callers = {name: [rights]} gives t.callers[name] and t.http(name, ..).
    for (const [name, rights] of Object.entries(cfg.scene?.callers ?? {})) {
      assert.ok(!callers[name], 'a new caller name');
      await caller(name, cfg.identity_id, rights);
    }

    // A planted fault changes requests of the SDK only; plain HTTP below
    // keeps the real fetch. "<op>=<other op>" sends one operation to a
    // neighbouring endpoint. "bytes:<GET|PUT>:<file|link>" moves the offset
    // of that raw byte route by one.
    if (cfg.plant?.startsWith('bytes:')) {
      const [, method, route] = cfg.plant.split(':');
      globalThis.fetch = (address, init) => {
        const url = new URL(String(address));
        if (init?.method === method && /\/artifacts\/[^/]+(\/links\/[^/]+)?$/.test(url.pathname) && url.pathname.includes('/links/') === (route === 'link')) {
          url.searchParams.set('offset', String(Number(url.searchParams.get('offset')) + 1));
          address = url.href;
        }
        return plainFetch(address, init);
      };
    } else if (cfg.plant) {
      const [from, to] = cfg.plant.split('=');
      globalThis.fetch = (address, init) => {
        if (typeof init?.body === 'string' && String(address).endsWith('/v1/operations')) {
          const body = JSON.parse(init.body);
          if (body.op === from) init = {...init, body: JSON.stringify({...body, op: to})};
        }
        return plainFetch(address, init);
      };
    }

    const opts = {timeoutMs: 8000}, proven = [];
    const id = (() => {
      let n = 0;
      return word => `${cfg.group}-${word}-${cfg.suffix.slice(0, 8)}-${++n}`;
    })();
    /** The same operation over plain HTTP, as the same caller. */
    async function http(who, body) {
      const response = await plainFetch(cfg.api_origin + '/v1/operations', {
        method: 'POST', redirect: 'error', credentials: 'omit',
        headers: {'Content-Type': 'application/json', Authorization: 'Bearer ' + callers[who].application.credential},
        body: JSON.stringify(body),
      });
      return (await response.json()).result;
    }
    /** A raw byte route over plain HTTP, as the same caller. `path` starts at /v1. */
    async function httpBytes(who, method, path, data, type = 'application/octet-stream') {
      const response = await plainFetch(cfg.api_origin + path, {
        method, redirect: 'error', credentials: 'omit', cache: 'no-store',
        headers: {...(who ? {Authorization: 'Bearer ' + callers[who].application.credential} : {}),
          ...(data ? {'Content-Type': type} : {})},
        ...(data ? {body: data} : {}),
      });
      return response;
    }
    /** A signed-connection command over plain HTTP (POST /v2/commands), as the
     * same caller. `extra` are envelope fields such as cid. Answers the JSON. */
    async function command(who, {type, payload, ...extra}) {
      const response = await plainFetch(cfg.api_origin + '/v2/commands', {
        method: 'POST', redirect: 'error', credentials: 'omit',
        headers: {'Content-Type': 'application/json', Authorization: 'Bearer ' + callers[who].application.credential},
        body: JSON.stringify({v: 2, type, id: 'env_' + crypto.randomUUID().replaceAll('-', ''), ts: new Date().toISOString(), payload, ...extra}),
      });
      return response.json();
    }
    /** fn fails with the public problem of the Err that plain HTTP gave. */
    const refused = (fn, httpResult, label) => assert.rejects(fn, error => {
      if (!(error instanceof BrowserSdkError)) throw Error('not an SDK error: ' + String(error?.stack ?? error));
      const e = httpResult?.Err;
      assert.ok(e, 'HTTP refused too');
      assert.deepEqual(error.problem, applicationProblem(String(e.code)), 'the public problem of ' + e.code);
    }, label);
    const prove = name => {
      if (!proven.includes(name)) proven.push(name);
    };
    const pick = who => callers[who].client;
    /** A reading function. call(client) is the function; body the HTTP operation it stands for. */
    async function read(name, {call, body, as = 'owner', refused = true, wrong, same = assert.deepEqual, direct}) {
      step = name;
      const result = plain(await call(pick(as)));
      const answer = direct ? await direct(as) : await http(as, body);
      assert.ok(answer.Ok, `${name}: HTTP answered ${JSON.stringify(answer.Err)}`);
      same(result, answer.Ok.data, name);
      if (refused) {
        const direct = body ? (await http('narrow', body)).Err : undefined;
        if (body) assert.equal(direct.code, 'forbidden', name + ' over HTTP without the right');
        await assert.rejects(call(narrow), silent(sdkError('authentication', 'read-only', forbidden), direct?.message), name + ' without the right');
      }
      await wrong(pick(as));
      prove(name);
      return result;
    }
    /** A changing function. call(client, id) is the function; body(id) its HTTP
     * operation; changed(client, id) the same call with another body. */
    async function change(name, {call, body, changed, as = 'owner', wrong, repeat = true, refused = true, problem = conflict, direct}) {
      step = name;
      const saved = id(name.split('.').at(-1));
      const result = plain(await call(pick(as), saved));
      // The exact repeat over HTTP under the caller's id is the same answer.
      const answer = direct ? await direct(as, saved) : await http(as, body(saved));
      assert.ok(answer.Ok, `${name}: HTTP answered ${JSON.stringify(answer.Err)}`);
      assert.deepEqual(result, answer.Ok.data, name);
      if (repeat) assert.deepEqual(plain(await call(pick(as), saved)), result, name + ' repeated');
      if (changed) await assert.rejects(changed(pick(as), saved), sdkError('conflict', 'refused', problem), name + ' changed under the same id');
      if (refused) {
        const other = id('refused');
        const direct = body ? (await http('narrow', body(id('refused')))).Err : undefined;
        if (body) assert.equal(direct.code, 'forbidden', name + ' over HTTP without the right');
        await assert.rejects(call(narrow, other), silent(sdkError('authentication', 'refused', forbidden), direct?.message), name + ' without the right');
      }
      await wrong(pick(as));
      prove(name);
      return result;
    }
    /** Without the application part of the configuration nothing is sent. */
    const unsupported = call => assert.rejects(async () => call(bare), sdkError('unsupported'), 'without an application part');
    /** A conversation of owner and peer. */
    async function room() {
      const operation = await owner.conversations.create({participants: [sdkId(cfg.recipient_id)], policy: 'persistent'}, {...opts, operationId: sdkId(id('room'))});
      return (await operation.wait(opts)).value.id;
    }
    const t = {
      cfg, scene: cfg.scene,
      spec: {owner: {identity: cfg.identity_id, address: cfg.owner_address}, peer: {identity: cfg.recipient_id, address: cfg.peer_address}}, transport: cfg.transport, owner, peer, narrow, bare, callers, opts, id, http, httpBytes, read, change,
      unsupported, room, command, refused, assert, plain, sdkError, silent, forbidden, conflict, invalidRequest, notSent, sdkId,
      at: (client, cid) => client.conversations.byId(cid),
      soon: seconds => Math.floor(Date.now() / 1000) + seconds,
      step: name => {
        step = name;
      },
      proven: prove,
      /** One line to the test that started the server; its answer comes back. */
      exchange: value => post('/exchange', value),
    };
    const group = await import(`/groups/${cfg.group}.mjs`);
    await group.run(t);
    return {passed: true, group: cfg.group, transport: cfg.transport, proven};
  } catch (error) {
    throw Error(`${cfg.group} on ${cfg.transport} at ${step}: ${String(error?.stack ?? error)}`);
  } finally {
    globalThis.fetch = plainFetch;
    for (const client of clients) await client.close({timeoutMs: 5000}).catch(() => {});
  }
};
