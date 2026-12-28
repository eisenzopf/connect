// The Node SDK of this repository asks for one device move with video and waits
// for its result. The new device itself is another process.
import assert from 'node:assert/strict';
import {readFile} from 'node:fs/promises';
import {pathToFileURL} from 'node:url';

const spec = JSON.parse(await readFile(process.argv[2], 'utf8'));
const {NodeClient} = await import(pathToFileURL(spec.sdk));
const emit = value => process.stdout.write(JSON.stringify(value) + '\n');
const {command} = spec, move = command.intent;
const options = {timeoutMs: 15000};
const client = new NodeClient({config: spec.config, executable: spec.executable});
try {
    const conversation = client.conversations.byId(command.conversation_id);
    await conversation.refresh(options);
    const session = conversation.sessions.byId(command.session_id);
    const {topologyRevision} = await session.refresh(options);
    const operation = await session.connections.byId(command.connection_id).replaceDevice({
        retain: move.retained_connid,
        target: {endpoint: move.endpoint_id},
        expectedTopologyRevision: topologyRevision,
        video: move.video,
    }, {...options, operationId: command.operation_id});
    emit({phase: 'accepted'});
    const {value} = await operation.wait(options);
    assert.deepEqual(value.retired, [command.connection_id]);
    assert.equal(value.binding.endpointId, move.endpoint_id);
    emit({phase: 'completed', connection: value.connection.id});
} finally {
    await client.close(options);
}
