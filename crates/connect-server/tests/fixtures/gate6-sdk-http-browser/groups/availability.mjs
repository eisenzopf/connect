// Availability: set your own, read a person's.
export async function run(t) {
  const {assert, opts, id, notSent, cfg} = t;
  const expiresAt = t.soon(600), saved = word => ({...opts, operationId: id(word)});
  await t.change('Client.availability.set', {
    call: (client, saved) => client.availability.set({state: 'available', expiresAt}, {...opts, operationId: saved}),
    body: saved => ({op: 'availability_set', request_id: saved, state: 'available', preferred_route: null, expires_at: expiresAt}),
    changed: (client, saved) => client.availability.set({state: 'unavailable', expiresAt}, {...opts, operationId: saved}),
    wrong: async client => {
      await assert.rejects(async () => client.availability.set({state: 'available', expiresAt: -1}, saved('wrong')), notSent);
      await assert.rejects(async () => client.availability.set({state: 'available', expiresAt}, {...saved('wrong'), extensions: {}}), notSent);
      // A state the server does not know is refused by the server before
      // anything is done: plain HTTP answers 422, the function an invalid request.
      const word = id('asleep');
      const unknown = await t.httpBytes('owner', 'POST', '/v1/operations',
        JSON.stringify({op: 'availability_set', request_id: word, state: 'asleep', preferred_route: null, expires_at: expiresAt}), 'application/json');
      assert.equal(unknown.status, 422, 'an unknown state over HTTP');
      await assert.rejects(client.availability.set({state: 'asleep', expiresAt}, {...opts, operationId: word}), t.sdkError('validation', 'refused', t.invalidRequest), 'an unknown state');
    },
  });
  const seen = await t.read('Client.availability.get', {
    call: client => client.availability.get(cfg.identity_id, opts),
    body: {op: 'availability_get', identity_id: cfg.identity_id},
    wrong: async client => {
      await assert.rejects(async () => client.availability.get('', opts), notSent);
    },
  });
  assert.equal(seen.state, 'available', 'the state that was set');
  await t.unsupported(client => client.availability.get(cfg.identity_id, opts));
}
