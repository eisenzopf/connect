// The three answers whose check once used Node's `Buffer`, read in a real
// browser: a snapshot, an event page and an observation page. A browser has
// no `Buffer`; with it in the check every one of them ended as "invalid".
//
// `BrowserHttpClient` (conversationSnapshot, conversationEvents,
// sessionObservations) takes only a loopback http address, which this
// fixture's https server is not, so its function is shown at the step that
// failed: the package's own check of a real answer of this server.
import {decodeResponse} from '/sdk/protocol.js';
import {ConnectError} from '/sdk/errors.js';
export async function run(t) {
  const {opts, assert, owner} = t;
  assert.equal(typeof globalThis.Buffer, 'undefined', 'this page has no Buffer');
  const cid = await t.room();
  const members = (await t.at(owner, cid).refresh(opts)).participants;
  const to = members.find(p => p.identityId === t.spec.peer.identity).id;
  await (await t.at(owner, cid).send({messageId: t.id('message'), to: {first: to, rest: []}, text: 'an event with text: \u00e4\u4e2d\ud83d\ude00'}, {...opts, operationId: t.id('send')})).wait(opts);
  const capabilities = {audio: ['g.711-mu'], video: ['vp8'], screen: ['vp8'], data: ['reliable-ordered']};
  const session = (await (await t.at(owner, cid).sessions.invite({sessionId: t.id('session'), to: [], medium: 'voice', intent: 'observed', capabilities}, {...opts, operationId: t.id('invite')})).wait(opts)).value;
  const read = async (name, kind, body, seen) => {
    t.step(name);
    const result = await t.http('owner', body);
    assert.ok(result.Ok, `${name}: HTTP answered ${JSON.stringify(result.Err)}`);
    const data = decodeResponse({profile: 'connect-control/1', result}, kind).data;
    assert.deepEqual(t.plain(data), result.Ok.data, name);
    seen(data);
    t.proven(name);
    return result;
  };
  // The server answers the other two only over the canonical commands today,
  // so no browser reaches their check any more. That is asserted, not assumed.
  for (const [name, op] of [['conversationSnapshot', 'conversation_snapshot'], ['conversationEvents', 'conversation_events']]) {
    t.step('BrowserHttpClient.' + name);
    const refused = await t.http('owner', {op, conversation_id: cid, query: {}});
    assert.equal(refused.Err?.code, 'unsupported-command', name + ' is refused by the server: ' + JSON.stringify(refused).slice(0, 200));
    t.proven('BrowserHttpClient.' + name + ' (always refused by the server)');
  }
  const page = await read('BrowserHttpClient.sessionObservations', 'session_observations',
    {op: 'session_observations', conversation_id: cid, session_id: session.id, query: {after: null, limit: 10, wait_ms: 0}}, data => assert.equal(data.session_id, session.id));
  // The two rules the check kept: no lone surrogate, and no page over 512 KiB.
  t.step('the rules of the check');
  const bad = change => {
    const result = JSON.parse(JSON.stringify(page));
    change(result.Ok.data);
    try {
      decodeResponse({profile: 'connect-control/1', result}, 'session_observations');
    } catch (error) {
      return error instanceof ConnectError;
    }
    return false;
  };
  assert.ok(!bad(() => {}), 'the unchanged answer is valid');
  assert.ok(bad(data => {data.conversation_id = 'conv_\ud800';}), 'a lone surrogate is refused');
  assert.ok(bad(data => {data.conversation_id = 'x'.repeat(513 * 1024);}), 'a page over 512 KiB is refused');
  t.proven('the rules of the check');
}
