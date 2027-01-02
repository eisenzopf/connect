// Browser functions of the group "membership", each compared with the same
// operation over plain HTTP as the same caller. The scene is made here with
// the SDK itself: a room of owner and peer and one message of the owner.
// The peer leaves first, so that the owner can invite the same person three
// times (declined, cancelled, joined) and then share the earlier message
// with the person who joined anew.
export async function run(t) {
  const {opts, assert, owner, peer, at} = t, operator = peer;
  const cid = await t.room();
  // A refusal of the server: plain HTTP answers this code, and the function
  // fails with the public problem that stands for it (code, category, reason).
  const invalid = {code: 400, category: 'validation', reason: 'invalid_request'};
  const refusals = {
    forbidden: ['authentication', t.forbidden],
    conflict: ['conflict', t.conflict],
    'invalid-request': ['validation', invalid],
  };
  const refused = async (code, certainty, fn, httpResult) => {
    assert.equal(httpResult?.Err?.code, code, 'the refusal over HTTP');
    await assert.rejects(fn, t.sdkError(refusals[code][0], certainty, refusals[code][1]), 'the server answers ' + code);
  };
  const member = client => at(client, cid).membership;
  const wire = (saved, revision, change) => ({op: 'membership', request: {operation_id: saved, conversation_id: cid, expected_revision: revision, change}});
  const snapshot = await t.read('Conversation.membership.snapshot', {
    call: client => member(client).snapshot(opts),
    body: {op: 'membership_snapshot', conversation_id: cid},
    wrong: async client => {
      await assert.rejects(async () => at(client, '').membership.snapshot(opts), t.notSent);
      // A Conversation the server does not have is the server's refusal, unchanged.
      const unknown = {op: 'membership_snapshot', conversation_id: t.id('no-room')};
      await refused('forbidden', 'read-only', () => at(client, unknown.conversation_id).membership.snapshot(opts), await t.http('owner', unknown));
    },
  });
  const revision = async () => (await t.http('owner', {op: 'membership_snapshot', conversation_id: cid})).Ok.data.revision;
  assert.equal(snapshot.conversation_id, cid);
  assert.equal(snapshot.revision, await revision());
  assert.deepEqual(snapshot.participants.map(p => p.identity_id).sort(), [t.spec.owner.identity, t.spec.peer.identity].sort());
  assert.ok(snapshot.participants.every(p => p.active), 'both are active members at the start');

  // A message from before the peer left, which the joined person is then shown.
  const members = (await at(owner, cid).refresh(opts)).participants;
  const messageId = t.id('message');
  await (await at(owner, cid).send({messageId, to: {first: members.find(p => p.identityId === t.spec.peer.identity).id, rest: []}, text: 'before the peer left'}, {...opts, operationId: t.id('send')})).wait(opts);

  const last = await revision();
  await t.change('Conversation.membership.leave', {
    as: 'peer',
    call: (client, saved) => member(client).leave(last, {...opts, operationId: saved}),
    body: saved => wire(saved, last, {action: 'leave'}),
    wrong: async client => {await assert.rejects(async () => member(client).leave(-1, {...opts, operationId: t.id('wrong')}), t.notSent);},
  });
  const away = t.plain(await member(owner).snapshot(opts));
  assert.equal(away.participants.filter(p => p.identity_id === t.spec.peer.identity && p.active).length, 0, 'the person who left is still an active member');

  const expiresAt = Math.floor(Date.now() / 1000) + 600;
  const input = {identityId: t.spec.peer.identity, kind: 'human', role: 'member', expiresAt};
  const invitation = {action: 'invite', identity_id: input.identityId, kind: 'human', role: 'member', expires_at: expiresAt};
  let now = await revision();
  const invited = await t.change('Conversation.membership.invite', {
    call: (client, saved) => member(client).invite(input, now, {...opts, operationId: saved}),
    body: saved => wire(saved, now, invitation),
    changed: (client, saved) => member(client).invite({...input, role: 'observer'}, now, {...opts, operationId: saved}),
    wrong: async client => {
      await assert.rejects(async () => member(client).invite({...input, identityId: ''}, now, {...opts, operationId: t.id('wrong')}), t.notSent);
      await assert.rejects(async () => member(client).invite({...input, expiresAt: -1}, now, {...opts, operationId: t.id('wrong')}), t.notSent);
      await assert.rejects(async () => member(client).invite(input, 1.5, {...opts, operationId: t.id('wrong')}), t.notSent);
      // The longest name the function lets through (128 characters) is a
      // name for the server too, which refuses a person it does not know;
      // one character more is not sent, and the server refuses it as well.
      const long = 'a'.repeat(128), late = await revision();
      const sent = wire(t.id('long'), late, {...invitation, identity_id: long});
      await refused('forbidden', 'refused', () => member(client).invite({...input, identityId: long}, late, {...opts, operationId: sent.request.operation_id}), await t.http('owner', sent));
      await assert.rejects(async () => member(client).invite({...input, identityId: long + 'a'}, late, {...opts, operationId: t.id('wrong')}), t.notSent);
      assert.equal((await t.http('owner', wire(t.id('longer'), late, {...invitation, identity_id: long + 'a'}))).Err?.code, 'invalid-request', 'a name of 129 characters over HTTP');
      // An invitation that has already run out is the server's refusal.
      const past = wire(t.id('past'), late, {...invitation, expires_at: 1});
      await refused('invalid-request', 'refused', () => member(client).invite({...input, expiresAt: 1}, late, {...opts, operationId: past.request.operation_id}), await t.http('owner', past));
      // An outdated revision is the server's refusal.
      const stale = wire(t.id('stale'), late + 7, invitation);
      await refused('conflict', 'refused', () => member(client).invite(input, late + 7, {...opts, operationId: stale.request.operation_id}), await t.http('owner', stale));
    },
  });
  assert.equal(invited.kind, 'invitation');
  const first = invited.invitation.invitation_id;

  const listed = await t.read('Client.membershipInvitations', {
    as: 'peer',
    call: client => client.membershipInvitations({limit: 10}, opts),
    body: {op: 'membership_invitations', after: null, limit: 10},
    wrong: async client => {
      await assert.rejects(async () => client.membershipInvitations({limit: 0}, opts), t.notSent);
      await assert.rejects(async () => client.membershipInvitations({limit: 10, after: 7}, opts), t.notSent);
      // The server's own upper limit is 100 to a page, and the function's
      // bound is the same: 100 is answered by both; 101 is the server's
      // refusal over plain HTTP and is not sent by the function.
      const most = {op: 'membership_invitations', after: null, limit: 100};
      assert.deepEqual(t.plain(await client.membershipInvitations({limit: 100}, opts)), (await t.http('peer', most)).Ok.data);
      assert.ok((await t.http('peer', {...most, limit: 101})).Err, 'the server refuses a page of 101');
      await assert.rejects(async () => client.membershipInvitations({limit: 101}, opts), t.notSent);
    },
  });
  assert.ok(listed.invitations.some(i => i.invitation_id === first));
  // One page for one call: after the only invitation nothing follows.
  const one = t.plain(await operator.membershipInvitations({limit: 1}, opts));
  assert.equal(one.invitations.length, 1);
  if (one.next !== null && one.next !== undefined) {
    const rest = t.plain(await operator.membershipInvitations({limit: 1, after: one.next}, opts));
    assert.deepEqual(rest, (await t.http('peer', {op: 'membership_invitations', after: one.next, limit: 1})).Ok.data);
    assert.ok(!rest.invitations.some(i => i.invitation_id === first));
  }

  now = await revision();
  const declined = await t.change('Conversation.membership.decline', {
    as: 'peer',
    call: (client, saved) => member(client).decline(first, now, {...opts, operationId: saved}),
    body: saved => wire(saved, now, {action: 'decline', invitation_id: first}),
    wrong: async client => {
      await assert.rejects(async () => member(client).decline('', now, {...opts, operationId: t.id('wrong')}), t.notSent);
      const unknown = wire(t.id('unknown'), await revision(), {action: 'decline', invitation_id: t.id('no-invitation')});
      await refused('forbidden', 'refused', () => member(client).decline(unknown.request.change.invitation_id, unknown.request.expected_revision, {...opts, operationId: unknown.request.operation_id}), await t.http('peer', unknown));
    },
  });
  assert.equal(declined.kind, 'invitation');
  assert.ok(!t.plain(await operator.membershipInvitations({limit: 10}, opts)).invitations.some(i => i.invitation_id === first));

  const again = async () => {
    const at_ = await revision();
    const made = t.plain(await member(owner).invite(input, at_, {...opts, operationId: t.id('invite')}));
    return made.invitation.invitation_id;
  };
  const second = await again();
  now = await revision();
  await t.change('Conversation.membership.cancelInvitation', {
    call: (client, saved) => member(client).cancelInvitation(second, now, {...opts, operationId: saved}),
    body: saved => wire(saved, now, {action: 'cancel_invitation', invitation_id: second}),
    wrong: async client => {
      await assert.rejects(async () => member(client).cancelInvitation('', now, {...opts, operationId: t.id('wrong')}), t.notSent);
      // A cancelled invitation cannot be joined: the server's refusal.
      const late = wire(t.id('late'), await revision(), {action: 'join', invitation_id: second});
      await refused('conflict', 'refused', () => member(operator).join(second, late.request.expected_revision, {...opts, operationId: late.request.operation_id}), await t.http('peer', late));
    },
  });

  const third = await again();
  now = await revision();
  const joined = await t.change('Conversation.membership.join', {
    as: 'peer',
    call: (client, saved) => member(client).join(third, now, {...opts, operationId: saved}),
    body: saved => wire(saved, now, {action: 'join', invitation_id: third}),
    wrong: async client => {await assert.rejects(async () => member(client).join('', now, {...opts, operationId: t.id('wrong')}), t.notSent);},
  });
  assert.equal(joined.kind, 'participant');
  const after = t.plain(await member(owner).snapshot(opts));
  assert.ok(after.participants.some(p => p.participant_id === joined.participant.participant_id && p.identity_id === t.spec.peer.identity && p.active));

  now = await revision();
  const share = {resources: [{kind: 'message', id: messageId}], participants: [joined.participant.participant_id], provenance: 'shared by the owner'};
  const shared = await t.change('Conversation.membership.shareHistory', {
    call: (client, saved) => member(client).shareHistory(share, now, {...opts, operationId: saved}),
    body: saved => wire(saved, now, {action: 'share_history', ...share}),
    changed: (client, saved) => member(client).shareHistory({...share, provenance: 'another reason'}, now, {...opts, operationId: saved}),
    wrong: async client => {
      await assert.rejects(async () => member(client).shareHistory({...share, participants: ['']}, now, {...opts, operationId: t.id('wrong')}), t.notSent);
      await assert.rejects(async () => member(client).shareHistory({...share, resources: 'all'}, now, {...opts, operationId: t.id('wrong')}), t.notSent);
      // A message the room does not have is the server's refusal.
      const unknown = wire(t.id('unknown'), await revision(), {action: 'share_history', ...share, resources: [{kind: 'message', id: t.id('no-message')}]});
      await refused('forbidden', 'refused', () => member(client).shareHistory({...share, resources: unknown.request.change.resources}, unknown.request.expected_revision, {...opts, operationId: unknown.request.operation_id}), await t.http('owner', unknown));
    },
  });
  assert.equal(shared.kind, 'sharing');
  const then = await revision();
  await t.change('Conversation.membership.revokeHistoryShare', {
    call: (client, saved) => member(client).revokeHistoryShare(shared.sharing_id, then, {...opts, operationId: saved}),
    body: saved => wire(saved, then, {action: 'revoke_history_share', sharing_id: shared.sharing_id}),
    wrong: async client => {await assert.rejects(async () => member(client).revokeHistoryShare('', then, {...opts, operationId: t.id('wrong')}), t.notSent);},
  });

  await t.unsupported(client => at(client, cid).membership.snapshot(opts));
}
