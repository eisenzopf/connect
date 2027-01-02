// Inbox: one page of what arrived for the caller.
export async function run(t) {
  const {assert, opts, id, notSent, cfg, at, owner, peer, sdkId} = t;
  const cid = await t.room();
  const to = (await at(owner, cid).refresh(opts)).participants.find(p => p.identityId === cfg.recipient_id).id;
  await (await at(owner, cid).send({messageId: sdkId(id('message')), to: {first: to, rest: []}, text: 'for the inbox'}, {...opts, operationId: sdkId(id('send'))})).wait(opts);
  const page = await t.read('Client.inbox.read', {
    as: 'peer',
    call: client => client.inbox.read({limit: 50, waitMs: 0}, opts),
    body: {op: 'inbox', cursor: null, limit: 50, wait_ms: 0},
    wrong: async client => {
      await assert.rejects(async () => client.inbox.read({limit: 50, waitMs: -1}, opts), notSent);
      await assert.rejects(async () => client.inbox.read({limit: 2 ** 32, waitMs: 0}, opts), notSent);
      await assert.rejects(async () => client.inbox.read({limit: 50, waitMs: 0, cursor: 7}, opts), notSent);
    },
  });
  assert.ok(page.events.some(event => event.conversation_id === cid && event.message?.body === 'for the inbox'), 'the message is in the inbox');
  // The cursor is the caller's to follow: the next page starts after it.
  const next = t.plain(await peer.inbox.read({cursor: page.cursor, limit: 50, waitMs: 0}, opts));
  assert.deepEqual(next, (await t.http('peer', {op: 'inbox', cursor: page.cursor, limit: 50, wait_ms: 0})).Ok.data, 'the next page');
  assert.ok(!next.events.some(event => event.message?.body === 'for the inbox'), 'the next page starts after the cursor');
  await t.unsupported(client => client.inbox.read({limit: 1, waitMs: 0}, opts));
}
