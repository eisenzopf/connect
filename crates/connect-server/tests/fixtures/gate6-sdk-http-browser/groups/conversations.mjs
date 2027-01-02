// Browser function of the group "conversations": one signed
// `conversation.list` on the client's own connection for one call, compared
// whole with the same command over plain HTTP (POST /v2/commands) as the same
// caller.
export async function run(t) {
  const {opts, assert, owner} = t;
  const cid = await t.room();
  const query = {filter: {state: 'all', identity_id: t.spec.peer.identity}, limit: 10};
  const page = await t.read('Client.conversations.list', {
    call: client => client.conversations.list(query, opts),
    // The acknowledgement, the last envelope of the answer, carries the page.
    direct: async who => ({Ok: {data: (await t.command(who, {type: 'conversation.list', payload: query})).envelopes.at(-1).payload.details.page}}),
    // The narrow sign-in has its own answer to this command, checked below.
    refused: false,
    wrong: async client => {
      await assert.rejects(async () => client.conversations.list({limit: 1}, opts), t.notSent);
      await assert.rejects(async () => client.conversations.list({...query, limit: -1}, opts), t.notSent);
      await assert.rejects(async () => client.conversations.list({...query, cursor: 'not a cursor'}, opts), t.notSent);
      await assert.rejects(async () => client.conversations.list({...query, page: 1}, opts), t.notSent);
    },
  });
  assert.ok(page.conversations.some(c => c.id === cid));
  // One page for one call: a limit of one answers one and a cursor, and the
  // caller follows it.
  await t.room();
  const first = await owner.conversations.list({...query, limit: 1}, opts);
  assert.equal(first.conversations.length, 1);
  assert.equal(typeof first.next_cursor, 'string');
  const second = await owner.conversations.list({...query, limit: 1, cursor: first.next_cursor}, opts);
  assert.ok(second.conversations[0].id !== first.conversations[0].id, 'the cursor answers the next page');
  // The command travels on the signed connection, so it needs no application
  // part in the configuration.
  t.step('Client.conversations.list without an application part');
  assert.deepEqual(t.plain(await t.bare.conversations.list(query, opts)).conversations.map(c => c.id).sort(),
    (await t.command('owner', {type: 'conversation.list', payload: query})).envelopes.at(-1).payload.details.page.conversations.map(c => c.id).sort(), 'without an application part');
  // Without the right on the signed connection the command is refused, as it
  // is over plain HTTP for a sign-in without it.
  t.step('Client.conversations.list without the right');
  await assert.rejects(t.narrow.conversations.list(query, opts), t.sdkError('authentication', 'read-only'), 'without the right');
  const direct = await t.command('narrow', {type: 'conversation.list', payload: query});
  assert.ok(!direct.envelopes?.at(-1)?.payload?.details?.page, 'plain HTTP refuses it too: ' + JSON.stringify(direct).slice(0, 300));
}
