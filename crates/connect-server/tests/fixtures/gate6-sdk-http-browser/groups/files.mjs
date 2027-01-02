// Files: begin, chunks as JSON and as raw bytes, finish, inspect, read,
// links for upload and download, delete.
const text = new TextEncoder();
const hex = async bytes => Array.from(new Uint8Array(await crypto.subtle.digest('SHA-256', bytes)), b => b.toString(16).padStart(2, '0')).join('');
const base64 = bytes => btoa(String.fromCharCode(...bytes));

export async function run(t) {
  if (t.scene?.held) return held(t);
  const {assert, opts, id, at, notSent, http, httpBytes} = t;
  const cid = await t.room();
  const files = client => at(client, cid).files;
  const body = text.encode('The first half. And the second half of the file.'), half = 16;
  const sha256 = await hex(body);
  const saved = word => ({...opts, operationId: id(word)});
  // A raw byte answer in the form of the JSON operation's data.
  const bytesAnswer = async response => {
    if (!response.ok) return (await response.json()).result;
    return {Ok: {data: {offset: Number(response.headers.get('x-connect-offset')), eof: response.headers.get('x-connect-eof') === 'true',
      data: [...new Uint8Array(await response.arrayBuffer())]}}};
  };
  const artifactAnswer = async response => (await response.json()).result;
  const file = `/v1/conversations/${cid}/artifacts/`;

  // begin
  const input = {name: 'note.txt', mediaType: 'text/plain', size: body.length, sha256, to: 'all'};
  const begun = await t.change('Conversation.files.begin', {
    call: (client, saved) => files(client).begin(input, {...opts, operationId: saved}),
    body: saved => ({op: 'artifact_begin', to: 'all', request_id: saved, conversation_id: cid, name: input.name, media_type: input.mediaType, size: input.size, sha256}),
    changed: (client, saved) => files(client).begin({...input, name: 'other.txt'}, {...opts, operationId: saved}),
    wrong: async client => {
      await assert.rejects(async () => files(client).begin({...input, size: -1}, saved('wrong')), notSent);
      await assert.rejects(async () => files(client).begin(input, {...saved('wrong'), extensions: {}}), notSent);
    },
  });
  assert.equal(begun.state, 'uploading', 'begun');
  const fid = begun.id;

  // append: the first half as a JSON operation
  const appended = await t.change('Conversation.files.append', {
    call: (client, saved) => files(client).append(fid, 0, body.slice(0, half), {...opts, operationId: saved}),
    body: saved => ({op: 'artifact_append', request_id: saved, conversation_id: cid, artifact_id: fid, offset: 0, data: base64(body.slice(0, half))}),
    changed: (client, saved) => files(client).append(fid, 0, text.encode('other bytes here!'), {...opts, operationId: saved}),
    wrong: async client => {
      await assert.rejects(async () => files(client).append(fid, 0, new Uint8Array(1024 * 1024 + 1), saved('wrong')), notSent);
      await assert.rejects(async () => files(client).append('', 0, body, saved('wrong')), notSent);
    },
  });
  assert.equal(appended.received, half, 'appended');

  // upload: the second half as raw bytes
  const uploaded = await t.change('Conversation.files.upload', {
    call: (client, saved) => files(client).upload(fid, half, body.slice(half), {...opts, operationId: saved}),
    direct: async (who, saved) => artifactAnswer(await httpBytes(who, 'PUT', `${file}${fid}?offset=${half}&request_id=${saved}`, body.slice(half))),
    changed: (client, saved) => files(client).upload(fid, half, text.encode('x'), {...opts, operationId: saved}),
    wrong: async client => {
      await assert.rejects(async () => files(client).upload(fid, -1, body, saved('wrong')), notSent);
      await assert.rejects(async () => files(client).upload(fid, 0, new Uint8Array(0), saved('wrong')), notSent);
    },
  });
  assert.equal(uploaded.received, body.length, 'uploaded');
  // More bytes than the server reads for one request: it answers 413 without
  // a problem object, and the function says "too large", refused.
  const large = new Uint8Array(100 * 1024), word = id('large');
  assert.equal((await httpBytes('owner', 'PUT', `${file}${fid}?offset=${body.length}&request_id=${word}`, large)).status, 413, 'a large body over HTTP');
  await assert.rejects(files(t.owner).upload(fid, body.length, large, {...opts, operationId: id('large')}),
    t.sdkError('validation', 'refused', {code: 413, category: 'validation', reason: 'request_too_large'}), 'a large body');
  // The same for an append as JSON: the SDK has no bound of its own below
  // the server's 1 MiB, so 64 KiB are sent and the listener's answer shows.
  const piece = new Uint8Array(64 * 1024);
  const sent = text.encode(JSON.stringify({op: 'artifact_append', request_id: id('large'), conversation_id: cid, artifact_id: fid, offset: body.length, data: base64(piece)}));
  assert.equal((await httpBytes('owner', 'POST', '/v1/operations', sent, 'application/json')).status, 413, 'a large append over HTTP');
  await assert.rejects(files(t.owner).append(fid, body.length, piece, {...opts, operationId: id('large')}),
    t.sdkError('validation', 'refused', {code: 413, category: 'validation', reason: 'request_too_large'}), 'a large append');
  assert.equal((await artifactAnswer(await httpBytes('narrow', 'PUT', `${file}${fid}?offset=${half}&request_id=${id('raw')}`, body.slice(half)))).Err.code, 'forbidden', 'raw upload without the right');

  // finish
  const finished = await t.change('Conversation.files.finish', {
    call: (client, saved) => files(client).finish(fid, {...opts, operationId: saved}),
    body: saved => ({op: 'artifact_finish', request_id: saved, conversation_id: cid, artifact_id: fid}),
    wrong: async client => {
      await assert.rejects(async () => files(client).finish('', saved('wrong')), notSent);
    },
  });
  assert.equal(finished.state, 'ready', 'finished');

  // inspect
  const inspected = await t.read('Conversation.files.inspect', {
    call: client => files(client).inspect(fid, opts),
    body: {op: 'artifact_inspect', conversation_id: cid, artifact_id: fid},
    wrong: async client => {
      await assert.rejects(async () => files(client).inspect('', opts), notSent);
    },
  });
  assert.equal(inspected.sha256, sha256, 'inspected');

  // read
  const chunk = await t.read('Conversation.files.read', {
    call: client => files(client).read(fid, 4, 12, opts),
    body: {op: 'artifact_get', conversation_id: cid, artifact_id: fid, offset: 4, limit: 12},
    wrong: async client => {
      await assert.rejects(async () => files(client).read(fid, 0, 0, opts), notSent);
      await assert.rejects(async () => files(client).read(fid, 0, 1024 * 1024 + 1, opts), notSent);
    },
  });
  assert.equal(chunk.data, base64(body.slice(4, 16)), 'read');

  // download: raw bytes
  const raw = await t.read('Conversation.files.download', {
    call: client => files(client).download(fid, 4, 12, opts),
    direct: async who => bytesAnswer(await httpBytes(who, 'GET', `${file}${fid}?offset=4&limit=12`)),
    wrong: async client => {
      await assert.rejects(async () => files(client).download(fid, 0, 0, opts), notSent);
    },
  });
  assert.deepEqual(raw.data, [...body.slice(4, 16)], 'downloaded');
  assert.equal((await bytesAnswer(await httpBytes('narrow', 'GET', `${file}${fid}?offset=4&limit=12`))).Err.code, 'forbidden', 'raw download without the right');

  // A second file is filled through an upload link.
  const second = t.plain(await files(t.owner).begin({...input, name: 'linked.txt'}, saved('second')));
  // Every issue makes another link; equal are the fields that are not the secret.
  const sameLink = (left, right, label) => {
    const open = ({path, expires_at, ...rest}) => rest;
    assert.deepEqual(open(left), open(right), label);
    assert.ok(left.path.startsWith(`${file}${left.artifact_id}/links/`) && right.path.startsWith(`${file}${right.artifact_id}/links/`), label + ' path');
  };
  const upload = await t.read('Conversation.files.issueUploadLink', {
    call: client => files(client).issueUploadLink(second.id, 60, opts),
    body: {op: 'artifact_upload_link', conversation_id: cid, artifact_id: second.id, expires_in: 60},
    same: sameLink,
    wrong: async client => {
      await assert.rejects(async () => files(client).issueUploadLink(second.id, -1, opts), notSent);
    },
  });
  assert.equal(upload.purpose, 'upload', 'upload link');

  // appendByLink: JSON with the link
  const linked = await t.change('Conversation.files.appendByLink', {
    call: (client, saved) => files(client).appendByLink(second.id, upload.path, 0, body.slice(0, half), {...opts, operationId: saved}),
    body: saved => ({op: 'artifact_link_append', request_id: saved, conversation_id: cid, artifact_id: second.id, link: upload.path, offset: 0, data: base64(body.slice(0, half))}),
    changed: (client, saved) => files(client).appendByLink(second.id, upload.path, 0, text.encode('other bytes here!'), {...opts, operationId: saved}),
    wrong: async client => {
      await assert.rejects(async () => files(client).appendByLink(second.id, '', 0, body, saved('wrong')), notSent);
    },
  });
  assert.equal(linked.received, half, 'appended by link');

  // uploadByLink: raw bytes to the link's own address
  const byLink = await t.change('Conversation.files.uploadByLink', {
    call: (client, saved) => files(client).uploadByLink(upload, half, body.slice(half), {...opts, operationId: saved}),
    direct: async (who, saved) => artifactAnswer(await httpBytes(who, 'PUT', `${upload.path}?offset=${half}&request_id=${saved}`, body.slice(half))),
    changed: (client, saved) => files(client).uploadByLink(upload, half, text.encode('x'), {...opts, operationId: saved}),
    wrong: async client => {
      await assert.rejects(async () => files(client).uploadByLink({...upload, path: upload.path.replace('/links/', '/other/')}, half, body.slice(half), saved('wrong')), notSent);
      await assert.rejects(async () => files(client).uploadByLink({...upload, conversation_id: 'another'}, half, body.slice(half), saved('wrong')), notSent);
    },
  });
  assert.equal(byLink.received, body.length, 'uploaded by link');
  assert.equal(t.plain(await files(t.owner).finish(second.id, saved('finish-second'))).state, 'ready', 'second file');

  // The test that started the server sends a message that carries the first
  // file to the peer. The peer asks for a link to it.
  const {message} = await t.exchange({attach: {conversation_id: cid, artifact_id: fid, media_type: input.mediaType, size: body.length}});
  const download = await t.read('Conversation.files.issueDownloadLink', {
    as: 'peer',
    call: client => files(client).issueDownloadLink(fid, message, 60, opts),
    body: {op: 'artifact_download_link', conversation_id: cid, artifact_id: fid, message_id: message, expires_in: 60},
    same: sameLink,
    wrong: async client => {
      await assert.rejects(async () => files(client).issueDownloadLink(fid, '', 60, opts), notSent);
    },
  });
  assert.equal(download.purpose, 'download', 'download link');

  // readByLink
  const read = await t.read('Conversation.files.readByLink', {
    as: 'peer',
    call: client => files(client).readByLink(fid, download.path, 0, 16, opts),
    body: {op: 'artifact_link_get', conversation_id: cid, artifact_id: fid, link: download.path, offset: 0, limit: 16},
    wrong: async client => {
      await assert.rejects(async () => files(client).readByLink(fid, '', 0, 16, opts), notSent);
    },
  });
  assert.equal(read.data, base64(body.slice(0, 16)), 'read by link');

  // downloadByLink: raw bytes from the link's own address
  const rawLink = await t.read('Conversation.files.downloadByLink', {
    as: 'peer',
    call: client => files(client).downloadByLink(download, 16, 64, opts),
    direct: async who => bytesAnswer(await httpBytes(who, 'GET', `${download.path}?offset=16&limit=64`)),
    wrong: async client => {
      // A link that is not this file's own path is refused before anything is sent.
      await assert.rejects(async () => files(client).downloadByLink({...download, artifact_id: second.id}, 0, 16, opts), t.sdkError('validation', 'read-only'));
      await assert.rejects(async () => files(client).downloadByLink({...download, conversation_id: 'another'}, 0, 16, opts), notSent);
    },
  });
  assert.deepEqual(rawLink.data, [...body.slice(16)], 'downloaded by link');
  assert.equal(rawLink.eof, true, 'the end of the file');

  // delete
  const deleted = await t.change('Conversation.files.delete', {
    call: (client, saved) => files(client).delete(second.id, {...opts, operationId: saved}),
    body: saved => ({op: 'artifact_delete', request_id: saved, conversation_id: cid, artifact_id: second.id}),
    wrong: async client => {
      await assert.rejects(async () => files(client).delete('', saved('wrong')), notSent);
    },
  });
  assert.equal(deleted.state, 'deleted', 'deleted');

  // No refusal names a link's secret.
  for (const link of [upload, download]) {
    const secret = link.path.split('/').at(-1);
    await assert.rejects(files(t.narrow).readByLink(link.artifact_id, link.path, 0, 6, opts), t.silent(t.sdkError('authentication', 'read-only', t.forbidden), secret), 'a refused link');
    await assert.rejects(files(t.owner).downloadByLink({...link, artifact_id: 'another'}, 0, 6, opts), t.silent(t.sdkError('validation'), secret), 'a link of another file');
  }
  // No application part: nothing is sent.
  await t.unsupported(client => files(client).inspect(fid, opts));
  await t.unsupported(client => files(client).download(fid, 0, 4, opts));
}

/** The file check of this tenant is held by the test. One call, one answer. */
async function held(t) {
  const {assert, opts, at} = t;
  const cid = await t.room();
  const {file} = await t.exchange({room: cid});
  const error = await at(t.owner, cid).files.read(file, 0, 12, opts).then(value => assert.ok(false, 'answered ' + JSON.stringify(value)), error => error);
  const direct = await t.http('owner', {op: 'artifact_get', conversation_id: cid, artifact_id: file, offset: 0, limit: 12});
  await t.exchange({refused: {sdk: String(error?.name), kind: error.kind, certainty: error.certainty, problem: t.plain(error.problem ?? null), http: direct.Err?.code ?? null}});
  const chunk = await at(t.owner, cid).files.read(file, 0, 12, opts);
  await t.exchange({read: chunk.data, offset: chunk.offset});
}
