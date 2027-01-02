// Context: the recent view of a conversation and its deliveries.
export async function run(t) {
  const {assert, opts, notSent, at} = t;
  const cid = await t.room();
  const view = await t.read('Conversation.context.view', {
    call: client => at(client, cid).context.view(20, opts),
    body: {op: 'context_view', conversation_id: cid, limit: 20},
    wrong: async client => {
      await assert.rejects(async () => at(client, cid).context.view(-1, opts), notSent);
    },
  });
  assert.equal(view.conversation_id ?? cid, cid, 'the view of this conversation');
  await t.read('Conversation.context.deliveries', {
    call: client => at(client, cid).context.deliveries({limit: 20}, opts),
    body: {op: 'context_deliveries', conversation_id: cid, before: null, limit: 20},
    wrong: async client => {
      await assert.rejects(async () => at(client, cid).context.deliveries({limit: 2 ** 32}, opts), notSent);
    },
  });
  await t.unsupported(client => at(client, cid).context.view(20, opts));
}
