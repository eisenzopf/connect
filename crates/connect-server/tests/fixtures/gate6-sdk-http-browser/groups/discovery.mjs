// Browser function `Client.discoverTransports`, compared with the same
// request by plain fetch as the same caller (GET /v2/discovery under the
// application sign-in). The server answers every signed-in caller, so there
// is no caller "without the right": the refusal shown is the one without a
// sign-in, over HTTP, and the function without an application part.
export async function run(t) {
  const {opts, assert, cfg} = t;
  const direct = async who => {
    const response = await t.httpBytes(who, 'GET', '/v2/discovery');
    const body = await response.json();
    return response.status === 200 ? {Ok: {data: body}} : {Err: {status: response.status, ...body.problem}};
  };
  const found = await t.read('Client.discoverTransports', {
    call: client => client.discoverTransports(opts),
    direct,
    refused: false,
    wrong: async client => {
      await assert.rejects(async () => client.discoverTransports({...opts, operationId: t.id('wrong')}), t.notSent);
      await assert.rejects(async () => client.discoverTransports(), t.notSent);
    },
  });
  // What it states is this server's own configuration.
  assert.equal(found.profile, 'connect/2');
  assert.equal(found.webtransport.url, cfg.wt_url, 'the WebTransport address of this server');
  assert.equal(found.websocket.url, cfg.wss_url, 'the WSS address of this server');
  assert.equal(found.webtransport.origin_required, true);
  assert.equal(found.websocket.origin_required, true);
  assert.equal(found.webtransport.datagrams, 'per-session');
  assert.ok(Number.isSafeInteger(found.max_control_envelope_bytes) && found.max_control_envelope_bytes > 0);
  assert.ok(Number.isSafeInteger(found.max_physical_peers) && found.max_physical_peers > 0);
  // The narrow sign-in is answered the same on both ways.
  assert.deepEqual(t.plain(await t.narrow.discoverTransports(opts)), (await direct('narrow')).Ok.data);
  // Without a sign-in the server answers 401 with its public problem.
  assert.deepEqual(await direct(null), {Err: {status: 401, code: 401, category: 'auth', reason: 'authentication_failed'}});
  await t.unsupported(client => client.discoverTransports(opts));
}
