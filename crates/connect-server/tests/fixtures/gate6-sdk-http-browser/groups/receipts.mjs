// Browser functions of the group "receipts", each compared with the same
// operation over plain HTTP as the same caller. The scene is made here with
// the SDK itself: a room of owner and peer and one message of the owner.
//
// The right of all three is "history", which every sign-in of this fixture
// has, so no caller lacks it. The refusal shown instead is the server's for
// somebody who is no member of the room: the peer in a room of the owner
// alone, with the same public problem over the SDK and over plain HTTP.
export async function run(t) {
  const {opts, assert, owner} = t, at = (client, cid) => client.conversations.byId(cid);
  const cid = await t.room();
  const members = (await at(owner, cid).refresh(opts)).participants;
  const to = members.find(p => p.identityId === t.spec.peer.identity).id;
  const alone = (await (await owner.conversations.create({participants: [], policy: 'persistent'}, {...opts, operationId: t.sdkId(t.id('alone'))})).wait(opts)).value.id;
  const outside = async (name, call, body) => {
    const direct = await t.http('peer', body);
    assert.equal(direct.Err?.code, 'forbidden', name + ' over HTTP for somebody outside the room');
    await t.refused(call(), direct, name + ' for somebody outside the room');
  };
  const messageId = t.id('message');
  await (await at(owner, cid).send({messageId, to: {first: to, rest: []}, text: 'to be reported'}, {...opts, operationId: t.id('send')})).wait(opts);
  await t.change('Conversation.reportDelivered', {
    as: 'peer',
    refused: false,
    call: (client, saved) => at(client, cid).reportDelivered(messageId, {...opts, operationId: saved}),
    body: saved => ({op: 'message_receipt', request_id: saved, conversation_id: cid, message_id: messageId, state: 'delivered'}),
    wrong: async client => {
      await assert.rejects(async () => at(client, cid).reportDelivered('', {...opts, operationId: t.id('wrong')}), t.notSent);
      await assert.rejects(async () => at(client, cid).reportDelivered(messageId, {...opts, operationId: t.id('wrong'), extensions: {}}), t.notSent);
      const saved = t.id('outside');
      await outside('Conversation.reportDelivered', () => at(t.peer, alone).reportDelivered(messageId, {...opts, operationId: saved}),
        {op: 'message_receipt', request_id: saved, conversation_id: alone, message_id: messageId, state: 'delivered'});
      // A message the room does not have is the server's refusal, unchanged.
      const unknown = {op: 'message_receipt', request_id: t.id('unknown'), conversation_id: cid, message_id: t.id('no-message'), state: 'delivered'};
      await t.refused(at(client, cid).reportDelivered(unknown.message_id, {...opts, operationId: unknown.request_id}), await t.http('peer', unknown), 'a message the room does not have');
    },
  });
  const set = await t.change('Conversation.receiptPreferences.set', {
    refused: false,
    call: (client, saved) => at(client, cid).receiptPreferences.set({delivery: true, read: false}, {...opts, operationId: saved}),
    body: saved => ({op: 'receipt_preferences_set', request_id: saved, conversation_id: cid, delivery: true, read: false}),
    changed: (client, saved) => at(client, cid).receiptPreferences.set({delivery: false, read: false}, {...opts, operationId: saved}),
    wrong: async client => {
      await assert.rejects(async () => at(client, cid).receiptPreferences.set({delivery: 'yes', read: false}, {...opts, operationId: t.id('wrong')}), t.notSent);
      await assert.rejects(async () => at(client, cid).receiptPreferences.set({delivery: true}, {...opts, operationId: t.id('wrong')}), t.notSent);
      const saved = t.id('outside');
      await outside('Conversation.receiptPreferences.set', () => at(t.peer, alone).receiptPreferences.set({delivery: true, read: false}, {...opts, operationId: saved}),
        {op: 'receipt_preferences_set', request_id: saved, conversation_id: alone, delivery: true, read: false});
    },
  });
  const got = await t.read('Conversation.receiptPreferences.get', {
    refused: false,
    call: client => at(client, cid).receiptPreferences.get(opts),
    body: {op: 'receipt_preferences_get', conversation_id: cid},
    wrong: async client => {
      await assert.rejects(async () => at(client, '').receiptPreferences.get(opts), t.notSent);
      await outside('Conversation.receiptPreferences.get', () => at(t.peer, alone).receiptPreferences.get(opts), {op: 'receipt_preferences_get', conversation_id: alone});
    },
  });
  assert.deepEqual([got.delivery, got.read], [set.delivery, set.read]);
  assert.deepEqual([got.delivery, got.read], [true, false]);
  await t.unsupported(client => at(client, cid).receiptPreferences.get(opts));
}
