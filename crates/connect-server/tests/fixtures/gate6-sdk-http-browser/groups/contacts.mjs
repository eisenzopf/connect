// Contacts: pair with a person, read the state, revoke.
export async function run(t) {
  const {assert, opts, id, notSent, cfg} = t;
  const expiresAt = t.soon(600), saved = word => ({...opts, operationId: id(word)}), other = cfg.recipient_id;
  const pairing = await t.change('Client.contacts.startPairing', {
    call: (client, saved) => client.contacts.startPairing(other, expiresAt, {...opts, operationId: saved}),
    body: saved => ({op: 'contact_pairing_start', request_id: saved, peer_identity_id: other, expires_at: expiresAt}),
    changed: (client, saved) => client.contacts.startPairing(other, expiresAt + 1, {...opts, operationId: saved}),
    wrong: async client => {
      await assert.rejects(async () => client.contacts.startPairing('', expiresAt, saved('wrong')), notSent);
    },
  });
  assert.equal(pairing.state, 'pending', 'started');
  const complete = await t.change('Client.contacts.completePairing', {
    as: 'peer',
    call: (client, saved) => client.contacts.completePairing(pairing.id, pairing.challenge, {...opts, operationId: saved}),
    body: saved => ({op: 'contact_pairing_complete', request_id: saved, pairing_id: pairing.id, challenge: pairing.challenge}),
    wrong: async client => {
      await assert.rejects(async () => client.contacts.completePairing(pairing.id, '', saved('wrong')), notSent);
    },
  });
  assert.equal(complete.state, 'verified_native', 'completed');
  const state = await t.read('Client.contacts.state', {
    call: client => client.contacts.state(other, opts),
    body: {op: 'contact_state', peer_identity_id: other},
    wrong: async client => {
      await assert.rejects(async () => client.contacts.state('no identity', opts), notSent);
    },
  });
  assert.equal(state.peer_identity_id, other, 'the state of this person');
  const revoked = await t.change('Client.contacts.revokePairing', {
    call: (client, saved) => client.contacts.revokePairing(pairing.id, {...opts, operationId: saved}),
    body: saved => ({op: 'contact_pairing_revoke', request_id: saved, pairing_id: pairing.id}),
    wrong: async client => {
      await assert.rejects(async () => client.contacts.revokePairing('', saved('wrong')), notSent);
    },
  });
  assert.equal(revoked.state, 'revoked', 'revoked');
  await t.unsupported(client => client.contacts.state(other, opts));
}
