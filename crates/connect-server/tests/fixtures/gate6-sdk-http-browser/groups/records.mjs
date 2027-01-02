// Browser function `Session.recordings.fetch`, compared with the same signed
// command by plain fetch as the same caller (POST /v2/commands,
// recording.vcon-fetch). The scene (records.rs) is a real ended Session with
// its record. The record is read while it is small (delivered in the answer),
// then the test makes it too large for an answer: the server then delivers a
// reference, which the function refuses as unsupported, because the server's
// record address admits no sign-in of a page.
export async function run(t) {
  const {opts, assert, owner} = t, {cid, sid, uuid} = t.scene;
  const session = client => t.at(client, cid).sessions.byId(sid);
  // The command over plain HTTP: the fetched payload, or the server's public problem.
  const direct = async (who, payload = {uuid}) => {
    const answer = await t.command(who, {type: 'recording.vcon-fetch', payload, cid, sid});
    if (answer.problem) return {Err: answer.problem};
    const fetched = answer.envelopes.filter(e => e.type === 'recording.vcon-fetched');
    if (fetched.length !== 1) return {Err: answer.envelopes.find(e => e.type === 'error')?.payload ?? answer};
    assert.equal(answer.envelopes.at(-1).type, 'ack', 'the answer ends with its acknowledgement');
    return {Ok: {data: fetched[0].payload}};
  };
  const named = data => ({delivery: data.delivery, vcon: data.vcon, contentHash: data.content_hash});
  // A refusal of the server: the function fails with the public problem
  // that plain HTTP answered (code, category, reason).
  const refused = async (kind, problem, fn, httpResult) => {
    assert.deepEqual(httpResult?.Err?.problem ?? httpResult?.Err, problem, 'the refusal over HTTP');
    await assert.rejects(fn, t.sdkError(kind, 'read-only', problem), 'the server answers ' + problem.reason);
  };
  const record = await t.read('Session.recordings.fetch', {
    call: client => session(client).recordings.fetch({uuid}, opts),
    direct,
    same: (result, data, name) => assert.deepEqual(result, named(data), name),
    wrong: async client => {
      await assert.rejects(async () => session(client).recordings.fetch({}, opts), t.notSent);
      // A selector that names no record is not sent: the server could
      // only refuse such an envelope without naming the request.
      await assert.rejects(async () => session(client).recordings.fetch({}, opts), t.notSent);
      await assert.rejects(async () => session(client).recordings.fetch({contentHash: 'sha512-x'}, opts), t.notSent);
      await assert.rejects(async () => session(client).recordings.fetch({uuid: 'not-a-uuid'}, opts), t.notSent);
      await assert.rejects(async () => session(client).recordings.fetch({uuid, contentHash: ''}, opts), t.notSent);
      await assert.rejects(async () => session(client).recordings.fetch({uuid, extra: 1}, opts), t.notSent);
      const other = '00000000-0000-4000-8000-000000000000', first = (await direct('owner')).Ok.data;
      // The server's own refusals, equal on both ways: a record it does
      // not have, a record that is no longer the one named by its hash, and
      // a Session the Conversation does not have.
      await refused('application', {code: 404, category: 'recording', reason: 'record_not_found'},
        () => session(client).recordings.fetch({uuid: other}, opts), await direct('owner', {uuid: other}));
      await refused('conflict', {code: 409, category: 'recording', reason: 'record_view_changed'},
        () => session(client).recordings.fetch({uuid, contentHash: 'sha512-other'}, opts), await direct('owner', {uuid, content_hash: 'sha512-other'}));
      await refused('authentication', t.forbidden,
        () => t.at(client, cid).sessions.byId('no-such-session').recordings.fetch({uuid}, opts),
        {Err: await t.command('owner', {type: 'recording.vcon-fetch', payload: {uuid}, cid, sid: 'no-such-session'})});
      // The hash the caller names is sent and, when it is the record's, answered.
      const again = await direct('owner', {uuid, content_hash: first.content_hash});
      assert.deepEqual(t.plain(await session(client).recordings.fetch({uuid, contentHash: first.content_hash}, opts)), named(again.Ok.data));
    },
  });
  assert.equal(record.delivery, 'inline');
  assert.equal(JSON.parse(record.vcon).uuid, uuid, 'the record of this Session');
  // The hash is the record's own: SHA-512 of the text, as the server names it.
  const digest = new Uint8Array(await crypto.subtle.digest('SHA-512', new TextEncoder().encode(record.vcon)));
  assert.equal(record.contentHash, 'sha512-' + btoa(String.fromCharCode(...digest)).replaceAll('+', '-').replaceAll('/', '_').replaceAll('=', ''), 'the hash of the record');
  // The peer of the Session reads the same record; the sign-in without the right over HTTP is refused too.
  assert.deepEqual(t.plain(await session(t.peer).recordings.fetch({uuid}, opts)), named((await direct('peer')).Ok.data));
  assert.deepEqual((await direct('narrow')).Err, t.forbidden);
  // The function travels on the client's signed connection, so the caller
  // without an application part reads the record as well.
  assert.deepEqual(t.plain(await session(t.bare).recordings.fetch({uuid}, opts)), record);

  // The test makes the record larger than the server delivers in an answer.
  await t.exchange({step: 'enlarge'});
  const large = (await direct('owner')).Ok.data;
  assert.equal(large.delivery, 'url', 'the server delivers a reference');
  assert.ok(typeof large.url === 'string' && large.url.startsWith('https://') && large.vcon === undefined, 'a reference without the record');
  await assert.rejects(session(owner).recordings.fetch({uuid}, opts), t.sdkError('unsupported', 'read-only'), 'a delivery by reference');
  await assert.rejects(session(t.peer).recordings.fetch({uuid}, opts), t.sdkError('unsupported', 'read-only'), 'a delivery by reference, for the peer');
  t.proven('Session.recordings.fetch (a delivery by reference is refused as unsupported)');

  // The record address: the page has no function for it, its own fetch of
  // the reference fails, and the test asks the address with this page's
  // sign-in what it answers (401, no CORS headers).
  t.step('Client.records.download');
  assert.equal(owner.records, undefined, 'no records functions in the browser');
  await assert.rejects(fetch(large.url, {headers: {Authorization: 'Bearer ' + t.callers.owner.application.credential}}),
    error => assert.ok(error instanceof TypeError, 'the page cannot read the record address'));
  const asked = await t.exchange({step: 'record address', url: large.url, credential: t.callers.owner.application.credential, origin: location.origin});
  assert.deepEqual(asked, {status: 401, cors: false});
  t.proven('Client.records.download (not offered: the record address answers a page\'s sign-in 401 without CORS headers)');
}
