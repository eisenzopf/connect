// Browser functions of the group "directory", each compared with the same
// operation over plain HTTP as the same caller. The scene is made here with
// the SDK itself: a room of owner and peer and an observed voice Session.
export async function run(t) {
  const {opts, assert, owner} = t, at = (client, cid) => client.conversations.byId(cid);
  const cid = await t.room();
  const address = t.spec.peer.address;
  const identity = await t.read('Client.resolve', {
    call: client => client.resolve(address, opts),
    body: {op: 'resolve', address},
    wrong: async client => {
      await assert.rejects(async () => client.resolve('', opts), t.notSent);
      const nobody = {op: 'resolve', address: 'connect:nobody-' + t.id('x') + '@local'};
      await t.refused(() => client.resolve(nobody.address, opts), await t.http('owner', nobody));
    },
  });
  assert.equal(identity.id, t.spec.peer.identity);
  await t.read('Client.capabilitiesOf', {
    call: client => client.capabilitiesOf(address, cid, opts),
    body: {op: 'capabilities', address, conversation_id: cid},
    wrong: async client => {
      await assert.rejects(async () => client.capabilitiesOf('', cid, opts), t.notSent);
      await assert.rejects(async () => client.capabilitiesOf(address, '', opts), t.notSent);
    },
  });
  await t.read('Client.capabilitiesOf', {
    call: client => client.capabilitiesOf(address, undefined, opts),
    body: {op: 'capabilities', address, conversation_id: null},
    wrong: async () => {},
  });
  // Browser voice is not configured on this server: the function must carry
  // the server's refusal, the same that plain HTTP answers this caller.
  {
    t.step('Client.browserBinding');
    const unsupported = {code: 501, category: 'unsupported', reason: 'unsupported_feature'};
    await assert.rejects(owner.browserBinding({}, opts), t.sdkError('unsupported', 'read-only', unsupported), 'the binding');
    assert.equal((await t.http('owner', {op: 'browser_binding'})).Err.code, 'unsupported-operation');
    await assert.rejects(owner.browserBinding({conversationId: cid, sessionId: t.id('session')}, opts), t.sdkError('unsupported', 'read-only', unsupported), 'the binding of a Session');
    assert.equal((await t.http('owner', {op: 'browser_binding', conversation_id: cid, session_id: t.id('session')})).Err.code, 'unsupported-operation');
    // Without the right the refusal is the other one, as over plain HTTP.
    await assert.rejects(t.narrow.browserBinding({}, opts), t.sdkError('authentication', 'read-only', t.forbidden), 'the binding without the right');
    assert.equal((await t.http('narrow', {op: 'browser_binding'})).Err.code, 'forbidden');
    await assert.rejects(async () => owner.browserBinding({conversationId: cid}, opts), t.notSent);
    await assert.rejects(async () => owner.browserBinding({sessionId: t.id('session')}, opts), t.notSent);
    t.proven('Client.browserBinding');
  }
  await t.read('Client.health', {
    call: client => client.health(opts),
    body: {op: 'health'},
    wrong: async client => {await assert.rejects(async () => client.health({timeoutMs: -1}), t.notSent);},
  });
  await t.read('Conversation.providerStatus', {
    call: client => at(client, cid).providerStatus(opts),
    body: {op: 'provider_status', conversation_id: cid},
    wrong: async client => {await assert.rejects(async () => at(client, '').providerStatus(opts), t.notSent);},
  });
  const target = (await at(owner, cid).refresh(opts)).participants.find(p => p.identityId === t.spec.peer.identity);
  const route = {purpose: 'message', direction: 'outgoing', media: ['messages'], transports: ['quic'], failover: 'none'};
  const wire = {conversation_id: cid, participant_id: target.id, purpose: 'message', direction: 'outgoing', media: ['messages'], transports: ['quic'], preferred_device_id: null, failover: 'none'};
  await t.read('Participant.route', {
    call: client => at(client, cid).participants.byId(target.id).route(route, opts),
    body: {op: 'participant_route', request: wire},
    wrong: async client => {
      await assert.rejects(async () => at(client, cid).participants.byId(target.id).route({...route, failover: undefined}, opts), t.notSent);
      await assert.rejects(async () => at(client, cid).participants.byId(target.id).route({...route, media: 'messages'}, opts), t.notSent);
    },
  });
  const capabilities = {audio: ['g.711-mu'], video: ['vp8'], screen: ['vp8'], data: ['reliable-ordered']};
  const session = (await (await at(owner, cid).sessions.invite({sessionId: t.id('session'), to: [], medium: 'voice', intent: 'observed', capabilities}, {...opts, operationId: t.id('invite')})).wait(opts)).value;
  const query = {after: null, limit: 10, wait_ms: 0};
  await t.read('Session.observations', {
    call: client => at(client, cid).sessions.byId(session.id).observations(query, opts),
    body: {op: 'session_observations', conversation_id: cid, session_id: session.id, query},
    // The cursor is sealed anew for every answer; the rest is equal.
    same: (left, right, name) => {
      assert.deepEqual({...left, cursor: ''}, {...right, cursor: ''}, name);
      assert.ok(typeof left.cursor === 'string' && typeof right.cursor === 'string');
    },
    wrong: async client => {await assert.rejects(async () => at(client, cid).sessions.byId(session.id).observations(null, opts), t.notSent);},
  });
  await t.unsupported(client => client.health(opts));
}
