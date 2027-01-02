// Tasks: one connect-task/1 command. A command carries its own request id.
export async function run(t) {
  const {assert, opts, id, notSent, owner, narrow, http, plain} = t;
  const cid = await t.room();
  t.step('Client.tasks.command');
  // A task may not outlive the sign-in that makes it (300 s here).
  const definition = {conversation_id: cid, scope: {operations: ['history'], recipients: [t.spec.peer.identity], sms_enrollments: []}, expires_at: t.soon(200), initiating_event_id: null};
  const command = {action: 'create', request_id: id('task'), definition};
  const task = command => ({op: 'task', request: {task_profile: 'connect-task/1', command}});
  const record = plain(await owner.tasks.command(command, opts));
  const direct = await http('owner', task(command));
  assert.ok(direct.Ok, JSON.stringify(direct.Err));
  assert.deepEqual(record, direct.Ok.data, 'created');
  assert.equal(record.kind, 'record', 'a task record');
  assert.deepEqual(plain(await owner.tasks.command(command, opts)), record, 'repeated');
  const get = {action: 'get', task_id: record.data.id};
  assert.deepEqual(plain(await owner.tasks.command(get, opts)), (await http('owner', task(get))).Ok.data, 'read');
  // The same id with another definition is the server's conflict.
  await assert.rejects(owner.tasks.command({...command, definition: {...definition, expires_at: definition.expires_at + 1}}, opts), t.sdkError('conflict', 'refused', t.conflict), 'changed under the same id');
  // Without the right: the changing command and the reading one.
  const other = {...command, request_id: id('refused')};
  await assert.rejects(narrow.tasks.command(other, opts), t.sdkError('authentication', 'refused', t.forbidden), 'create without the right');
  assert.equal((await http('narrow', task(other))).Err.code, 'forbidden', 'create over HTTP without the right');
  await assert.rejects(narrow.tasks.command(get, opts), t.sdkError('authentication', 'read-only', t.forbidden), 'read without the right');
  assert.equal((await http('narrow', task(get))).Err.code, 'forbidden', 'read over HTTP without the right');
  // A command the server does not know is refused by the server before
  // anything is done: plain HTTP answers 422, the function an invalid request.
  const unknown = await t.httpBytes('owner', 'POST', '/v1/operations', JSON.stringify(task({action: 'no-such-action'})), 'application/json');
  assert.equal(unknown.status, 422, 'an unknown command over HTTP');
  await assert.rejects(owner.tasks.command({action: 'no-such-action'}, opts), t.sdkError('validation', 'read-only', t.invalidRequest), 'an unknown command');
  await assert.rejects(async () => owner.tasks.command(null, opts), notSent);
  t.proven('Client.tasks.command');
  await t.unsupported(client => client.tasks.command(get, opts));
}
