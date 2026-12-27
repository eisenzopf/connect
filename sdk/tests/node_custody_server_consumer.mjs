// Installed public Node controls for a telephone call that the server lost in
// a restart: the evidence form, an early release, and the release itself.
import assert from 'node:assert/strict';
import {readFile, realpath} from 'node:fs/promises';
import {createInterface} from 'node:readline';
import {fileURLToPath} from 'node:url';
import {NodeClient, NodeSdkError} from '@rudeless/connect';

const spec = JSON.parse(await readFile(process.argv[2], 'utf8')), detail = spec.detail;
assert.ok((await realpath(fileURLToPath(import.meta.resolve('@rudeless/connect')))).startsWith(spec.project + '/node_modules/'));
const opts = {timeoutMs: 4000}, clients = [], mutation = operationId => ({...opts, operationId});
const open = () => {const client = new NodeClient({config: spec.config, executable: spec.executable});clients.push(client);return client;};
const emit = value => process.stdout.write(JSON.stringify(value) + '\n');
const lines = createInterface({input: process.stdin});
async function refused(work) {
  let refusal;
  await assert.rejects(async () => (await work()).wait(opts), error => {
    assert.ok(error instanceof NodeSdkError);
    refusal = {kind: error.kind, certainty: error.certainty, code: error.problem?.code ?? null};return true;
  });
  return refusal;
}
let checkpoint = spec.mode;
try {
  const client = open(), operation = client.operations.restore(detail.reference, client.operationKinds.connection_offer);
  const before = await operation.status(opts);
  const release = {expectedRevision: before.revision, attestation: detail.attestation};
  if (spec.mode === 'custody') {
    const evidence = await refused(() => operation.reconcile({outcome: 'completed', evidenceId: detail.evidence_id}, mutation(detail.evidence_operation)));
    const early = await refused(() => operation.releaseLostCall(release, mutation(detail.early_operation)));
    emit({phase: 'held', state: before.state, custody: before.custody, revision: before.revision, record_id: before.recordId, evidence, early});
  } else {
    assert.equal(spec.mode, 'release');
    const decision = await operation.releaseLostCall(release, mutation(detail.release_operation));
    const {value, snapshot} = await decision.wait(opts), after = await operation.status(opts);
    const again = await refused(() => operation.releaseLostCall(release, mutation(detail.repeat_operation)));
    const fresh = open(), replay = await fresh.operations.restore(decision.referenceJson(), fresh.operationKinds.operation_reconcile).wait(opts);
    assert.equal(replay.snapshot.recordId, snapshot.recordId);assert.equal(replay.value.evidenceId, value.evidenceId);
    await fresh.close(opts);
    emit({phase: 'released', target: value.target, observed_state: value.observedState, disposition: value.disposition,
      evidence: typeof value.evidenceId, state: after.state, custody: after.custody, record_id: after.recordId, again});
  }
  for await (const line of lines) {
    assert.ok(line.length <= 4096);
    assert.equal(JSON.parse(line).action, 'close');checkpoint = 'close';
    for (const active of clients) await active.close(opts);
    const pids = (await readFile(spec.pid_file, 'utf8')).trim().split('\n').map(Number);
    for (const pid of pids) assert.throws(() => process.kill(pid, 0), error => error.code === 'ESRCH');
    emit({phase: 'closed', mode: spec.mode, helpers_joined: pids.length});break;
  }
} catch (error) {
  emit({phase: 'failed', checkpoint, kind: error instanceof NodeSdkError ? error.kind : 'consumer-assertion',
    certainty: error instanceof NodeSdkError ? error.certainty : null, code: error?.problem?.code ?? null,
    at: /custody-consume\.mjs:\d+:\d+/.exec(String(error?.stack))?.[0] ?? null});
  process.exitCode = 1;
} finally {
  for (const active of clients) await active.close(opts).catch(() => {process.exitCode = 1;});
  lines.close();
}
