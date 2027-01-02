// Browser functions of the group "calls", each compared with the same
// operation over plain HTTP as the same caller. The scene was made before
// the server started: it runs on a restored copy of an installation that
// holds one phone leg and one provider call, both sent out before the backup
// and therefore `uncertain` and `held` here. Only there a release succeeds.
export async function run(t) {
  const {opts, assert} = t, at = (client, cid) => client.conversations.byId(cid);
  // One leg and one call for each transport: a release can be shown once.
  const {conversation: cid, call, leg} = t.scene[t.transport];
  // What a person who knows says about a call of the stopped original.
  const statement = {attestation: 'The old machine is switched off', original_stopped: true, call_over: true};

  const ringing = await t.read('Conversation.calls.status', {
    call: client => at(client, cid).calls.status(call, opts),
    body: {op: 'call_status', conversation_id: cid, call_id: call},
    wrong: async client => {
      await assert.rejects(async () => at(client, cid).calls.status('', opts), t.notSent);
      // A call the Conversation does not have is the server's refusal, unchanged.
      const unknown = {op: 'call_status', conversation_id: cid, call_id: t.id('no-call')};
      await t.refused(() => at(client, cid).calls.status(unknown.call_id, opts), await t.http('owner', unknown));
    },
  });
  assert.deepEqual([ringing.state, ringing.custody], ['uncertain', 'held']);
  const dialled = await t.read('Conversation.phoneLegs.status', {
    call: client => at(client, cid).phoneLegs.status(leg, opts),
    body: {op: 'sip_status', conversation_id: cid, sip_leg_id: leg},
    wrong: async client => {
      await assert.rejects(async () => at(client, cid).phoneLegs.status('', opts), t.notSent);
      const unknown = {op: 'sip_status', conversation_id: cid, sip_leg_id: t.id('no-leg')};
      await t.refused(() => at(client, cid).phoneLegs.status(unknown.sip_leg_id, opts), await t.http('owner', unknown));
    },
  });
  assert.deepEqual([dialled.state, dialled.custody], ['uncertain', 'held']);

  // A statement that leaves the call running is the server's refusal, and
  // nothing is released by it.
  const running = {...statement, call_over: false};

  t.step('Conversation.calls.release');
  {
    // The release operation alone does not entitle: without the two rights
    // to settle calls the answer is forbidden, as over plain HTTP.
    const unentitled = t.callers.unentitled.client, denied = t.id('unentitled-call');
    const plainly = await t.http('unentitled', {op: 'call_release', request_id: denied, conversation_id: cid, call_id: call, release: statement});
    assert.equal(plainly.Err.code, 'forbidden');
    await t.refused(() => at(unentitled, cid).calls.release(call, statement, {...opts, operationId: denied}), plainly);
    const saved = t.id('running-call');
    await t.refused(() => at(t.owner, cid).calls.release(call, running, {...opts, operationId: saved}),
      await t.http('owner', {op: 'call_release', request_id: saved, conversation_id: cid, call_id: call, release: running}));
  }
  const released = await t.change('Conversation.calls.release', {
    call: (client, saved) => at(client, cid).calls.release(call, statement, {...opts, operationId: saved}),
    body: saved => ({op: 'call_release', request_id: saved, conversation_id: cid, call_id: call, release: statement}),
    changed: (client, saved) => at(client, cid).calls.release(call, {...statement, attestation: 'Another text'}, {...opts, operationId: saved}),
    wrong: async client => {
      await assert.rejects(async () => at(client, cid).calls.release('', statement, {...opts, operationId: t.id('wrong')}), t.notSent);
      await assert.rejects(async () => at(client, cid).calls.release(call, {original_stopped: true}, {...opts, operationId: t.id('wrong')}), t.notSent);
      await assert.rejects(async () => at(client, cid).calls.release(call, statement, {...opts, operationId: t.id('wrong'), extensions: {}}), t.notSent);
    },
  });
  assert.equal(released.state, 'uncertain');
  t.step('Conversation.phoneLegs.release');
  {
    const unentitled = t.callers.unentitled.client, denied = t.id('unentitled-leg');
    const plainly = await t.http('unentitled', {op: 'sip_release', request_id: denied, conversation_id: cid, sip_leg_id: leg, release: statement});
    assert.equal(plainly.Err.code, 'forbidden');
    await t.refused(() => at(unentitled, cid).phoneLegs.release(leg, statement, {...opts, operationId: denied}), plainly);
    const saved = t.id('running-leg');
    await t.refused(() => at(t.owner, cid).phoneLegs.release(leg, running, {...opts, operationId: saved}),
      await t.http('owner', {op: 'sip_release', request_id: saved, conversation_id: cid, sip_leg_id: leg, release: running}));
  }
  const hung = await t.change('Conversation.phoneLegs.release', {
    call: (client, saved) => at(client, cid).phoneLegs.release(leg, statement, {...opts, operationId: saved}),
    body: saved => ({op: 'sip_release', request_id: saved, conversation_id: cid, sip_leg_id: leg, release: statement}),
    changed: (client, saved) => at(client, cid).phoneLegs.release(leg, {...statement, attestation: 'Another text'}, {...opts, operationId: saved}),
    wrong: async client => {
      await assert.rejects(async () => at(client, cid).phoneLegs.release('', statement, {...opts, operationId: t.id('wrong')}), t.notSent);
      await assert.rejects(async () => at(client, cid).phoneLegs.release(leg, {original_stopped: true}, {...opts, operationId: t.id('wrong')}), t.notSent);
      await assert.rejects(async () => at(client, cid).phoneLegs.release(leg, statement, {...opts, operationId: t.id('wrong'), extensions: {}}), t.notSent);
    },
  });
  assert.equal(hung.state, 'uncertain');

  // Both stay uncertain and are no longer held, as plain HTTP shows too.
  for (const [body, read] of [
    [{op: 'call_status', conversation_id: cid, call_id: call}, () => at(t.owner, cid).calls.status(call, opts)],
    [{op: 'sip_status', conversation_id: cid, sip_leg_id: leg}, () => at(t.owner, cid).phoneLegs.status(leg, opts)],
  ]) {
    const now = JSON.parse(JSON.stringify(await read()));
    assert.deepEqual(now, (await t.http('owner', body)).Ok.data);
    assert.deepEqual([now.state, now.custody], ['uncertain', 'released']);
  }
  await t.unsupported(client => at(client, cid).calls.status(call, opts));
}
