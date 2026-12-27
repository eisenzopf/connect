# Use Connect with curl

These examples send a first Message, start and end a Session, and recover an
operation after a lost reply. They use `curl` and `jq` and no SDK. The
[HTTP reference](server-http.html) explains every route and command.

Status: Gate 6 draft for the current source.
`python3 scripts/rehearse-reference-examples.py --binary <connect>` runs every
block on this page, in order, against the server that you name. The task needs
that run on an installed release candidate. A run on a source build doesn't
count for it.

You need a `connect` server binary on your `PATH`, `curl`, `jq` and `openssl`.
Use a new, empty directory. Everything stays on this computer.

## Start a disposable server

```sh
umask 077
connect init --directory first --example review-loop \
  --bind 127.0.0.1:4433 --http-bind 127.0.0.1:8080
connect serve --config first/server.toml > server.log 2>&1 &
echo $! > server.pid
until grep -q '^http_json=' server.log; do
  kill -0 "$(cat server.pid)" || { cat server.log; exit 1; }
  sleep 0.2
done
```

`server.log` now has a line that starts with `ready transport=quic`. The example
installation has two people, `reviews` and `agent`. Each has a private credential.

## Prepare a request

The next block puts each credential in a private header file, so that it doesn't
show up in the process list. The `connect_command` function builds one UCTP envelope and
sends it. Every envelope gets a new `id`. The `operation_id` is yours to choose.

```sh
API=http://127.0.0.1:8080
for person in reviews agent; do
  sed -n 's/^credential = "\(.*\)"$/Authorization: Bearer \1/p' \
    "first/$person.application.toml" > "$person.header"
done

# connect_command PERSON TYPE PAYLOAD [SCOPE]
connect_command() {
  jq -n --arg type "$2" --argjson payload "$3" --argjson scope "${4:-{\}}" \
    --arg id "env_$(openssl rand -hex 16)" --arg ts "$(date -u +%Y-%m-%dT%H:%M:%SZ)" \
    '{v: 2, type: $type, id: $id, ts: $ts, payload: $payload} + $scope' |
    curl --silent --show-error --max-time 30 "$API/v2/commands" \
      -H "@$1.header" -H 'Content-Type: application/json' --data-binary @-
}
```

## Send a first Message

Create a Conversation with the other person in it:

```sh
AGENT=$(curl --silent --show-error "$API/v1/operations" \
  -H @reviews.header -H 'Content-Type: application/json' \
  --data '{"op":"resolve","address":"connect:agent@local"}' | jq -er '.result.Ok.data.id')

connect_command reviews conversation.create \
  "$(jq -n --arg agent "$AGENT" '{tenant_id: "tnt_default", policy: "persistent",
    initial_participants: [{identity_id: $agent, role: "agent"}]}')" \
  '{"operation_id": "example-create-1"}' > create.json
jq -e '.envelopes[-1].type == "ack"' create.json
CID=$(jq -er '[.envelopes[].cid | strings][0]' create.json)
```

`jq -e` prints `true`. Send a Message to everybody in the Conversation, then
read it as the other person:

```sh
connect_command reviews message.send \
  '{"msg_id": "example-message-1", "to": "all", "content_type": "text/plain", "body": "Can you look at the draft?"}' \
  "$(jq -n --arg cid "$CID" '{cid: $cid, operation_id: "example-send-1"}')" > send.json
jq -e '.envelopes[-1].type == "ack"' send.json

connect_command agent message.history '{"limit": 20}' \
  "$(jq -n --arg cid "$CID" '{cid: $cid}')" > history.json
jq -r '.envelopes[] | select(.type == "message.send") | .payload.body' history.json
```

The last command prints `Can you look at the draft?`.

## Read events with a cursor

The first read, without a cursor, gives you the current state as a snapshot. The
`ack` has the cursor for everything after it. Save it:

```sh
connect_command agent conversation.subscribe '{"live": false, "limit": 100}' \
  "$(jq -n --arg cid "$CID" '{cid: $cid}')" > events.json
CURSOR=$(jq -er '.envelopes[-1].payload.details.cursor' events.json)
```

You use this cursor after the Session below.

## Start and end a Session

`session.invite` asks people of the Conversation into a Session. It takes
Participant IDs, which the answer to `conversation.create` already gave you:

```sh
PARTICIPANT=$(jq -er --arg agent "$AGENT" \
  '.envelopes[0].payload.participants[] | select(.identity_id == $agent) | .participant_id' create.json)
SID="sess_$(openssl rand -hex 16)"

connect_command reviews session.invite \
  "$(jq -n --arg to "$PARTICIPANT" '{to: [$to], medium: "voice", intent: "consult", capabilities_offer: {audio: ["opus"]}}')" \
  "$(jq -n --arg cid "$CID" --arg sid "$SID" \
    '{cid: $cid, sid: $sid, operation_id: "example-invite-1"}')" > invite.json
jq -e '.envelopes[-1].type == "ack"' invite.json
```

`capabilities_offer` must name at least one kind of media. A new Session needs no
`expected_revision`. The Session now exists, and the other person is invited. Nobody can hear anything
yet. Audio needs a client that carries media, over
[another transport](protocol.html#transports).

End the Session. This change needs its current revision, which the snapshot shows:

```sh
connect_command reviews conversation.get '{}' \
  "$(jq -n --arg cid "$CID" '{cid: $cid}')" > snapshot.json
REVISION=$(jq -er --arg sid "$SID" \
  '.envelopes[].payload.items[]? | select(.kind == "session" and .data.id == $sid)
    | .data.topology_revision' snapshot.json)

connect_command reviews session.end '{"reason_code": 0, "reason": "example finished"}' \
  "$(jq -n --arg cid "$CID" --arg sid "$SID" --argjson revision "$REVISION" \
    '{cid: $cid, sid: $sid, operation_id: "example-end-1", expected_revision: $revision}')" > end.json
jq -e '.envelopes[-1].type == "ack"' end.json
```

Now read what happened since you saved the cursor:

```sh
connect_command agent conversation.subscribe \
  "$(jq -n --arg after "$CURSOR" '{live: false, limit: 100, after: $after}')" \
  "$(jq -n --arg cid "$CID" '{cid: $cid}')" > events.json
jq -r '.envelopes[] | select(.type == "conversation.event") | .payload.kind' events.json
CURSOR=$(jq -er '.envelopes[-1].payload.details.cursor' events.json)
```

You see one line for each new event. Save the new cursor after you handled them.

## Recover after a lost reply

Suppose that the connection broke and you never saw the reply to
`example-send-1`. You know the `operation_id`, because you saved it before you
sent the command. Ask for its state:

```sh
connect_command reviews operation.get '{"operation_id": "example-send-1"}' \
  "$(jq -n --arg cid "$CID" '{cid: $cid}')" > status.json
jq -r '.envelopes[] | select(.type == "operation.updated") | .payload.state' status.json
```

It prints `completed`. The Message was sent, so there is nothing to repeat.

You can also repeat the exact command with the same `operation_id`. You get the
original result, and the other person still has one Message:

```sh
connect_command reviews message.send \
  '{"msg_id": "example-message-1", "to": "all", "content_type": "text/plain", "body": "Can you look at the draft?"}' \
  "$(jq -n --arg cid "$CID" '{cid: $cid, operation_id: "example-send-1"}')" > again.json
jq -e '.envelopes[-1].type == "ack"' again.json

connect_command agent message.history '{"limit": 20}' \
  "$(jq -n --arg cid "$CID" '{cid: $cid}')" > history.json
jq -e '[.envelopes[] | select(.type == "message.send")] | length == 1' history.json
```

A different request under the same `operation_id` is refused:

```sh
connect_command reviews message.send \
  '{"msg_id": "example-message-2", "to": "all", "content_type": "text/plain", "body": "Something else"}' \
  "$(jq -n --arg cid "$CID" '{cid: $cid, operation_id: "example-send-1"}')" > conflict.json
jq -r '.envelopes[-1].payload | "\(.code) \(.category)/\(.reason)"' conflict.json
```

It prints `409 conflict/operation_conflict`.

If a state is `unknown`, don't repeat the action under a new ID. Something may have
happened outside Connect. Read [Long-running operations](server-http.html#operations).

## Stop the server

```sh
kill -TERM "$(cat server.pid)"
wait "$(cat server.pid)"
```

The directory `first` holds private keys and credentials. Delete it when you don't need it.
