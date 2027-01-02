// Tasks: one connect-task/1 command. A command carries its own request id.
export async function run(t) {
  const {assert, opts, id, notSent, owner, narrow, http, plain} = t;
  const cid = await t.room();
  t.step('Client.tasks.command');
  const definition = {conversation_id: cid, title: 'Read one page', scope: {permissions: ['history'], recipients: []}, expires_at: t.soon(600)};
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
  await assert.rejects(owner.tasks.command({...command, definition: {...definition, title: 'Another'}}, opts), t.sdkError('conflict', 'refused', t.conflict), 'changed under the same id');
  // Without the right: the changing command and the reading one.
  const other = {...command, request_id: id('refused')};
  await assert.rejects(narrow.tasks.command(other, opts), t.sdkError('authentication', 'refused', t.forbidden), 'create without the right');
  assert.equal((await http('narrow', task(other))).Err.code, 'forbidden', 'create over HTTP without the right');
  await assert.rejects(narrow.tasks.command(get, opts), t.sdkError('authentication', 'read-only', t.forbidden), 'read without the right');
  assert.equal((await http('narrow', task(get))).Err.code, 'forbidden', 'read over HTTP without the right');
  // A command the server does not know: its own refusal, as over HTTP.
  await t.refused(owner.tasks.command({action: 'no-such-action'}, opts), await http('owner', task({action: 'no-such-action'})), 'an unknown command');
  await assert.rejects(async () => owner.tasks.command(null, opts), notSent);
  t.proven('Client.tasks.command');
  await t.unsupported(client => client.tasks.command(get, opts));
}
