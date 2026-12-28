# Connect snapshots, events and observations

Gate 6 target; G6-008.

## Durable facts

Each Conversation event binds opaque event ID, installation cursor, Conversation
ID, optional Session/Connection/Participant IDs, operation correlation, kind,
authoritative revision, provenance, audience and observed time. One installation
sequence orders all subjects. The source of a Conversation fact is correlated to
its Conversation ID, that of a Session fact to its Session ID, and that of a
participant joined or left fact to the event ID itself. Commit related facts and
exact recipients in one
[atomic append](connect-operations.md#runtime-ownership-and-journal-checkpoints).

`conversation.get` returns an authorized snapshot at a committed high watermark.
`conversation.subscribe` accepts `after` and a bounded live lease. Arm the waiter,
read the snapshot or resync boundary, then drain strictly newer authorized
`conversation.event` items in sequence. Recheck changes before waiting. Filtering
and unrelated subjects can leave gaps. Never merge by observed time, use a pair
of independent journal positions or disclose the number of private events.

When a client asks for the current state just after an offer completed, the read
waits until that Connection is listed. After two seconds it answers `authority-busy`
instead, never a partial page. Retry the same read. It holds no authority while
waiting. A Connection hidden from the reader never delays it.

Persist the last processed cursor. Reauthenticate on reconnect and deduplicate
redelivery by event ID. Seal cursors to the installation, identity, Conversation,
membership epoch and operation and recipient ceilings. Require an authorized snapshot
resync on a changed ceiling, unknown order, position below the retained floor or beyond
the restored high watermark. Use fresh request IDs and current grants on every replay.

## Who is alone

In a snapshot, the `session_participant` item of a Participant carries `alone: true`
while nobody else whom the reader may see is connected to that Session in public.
Otherwise the field is absent, which means the same as `false`. It clears when
somebody the reader may see joins.

- The live Session answers for every snapshot. The value is never stored, counted or
  sent as an event. The journal facts `session_participant_joined` and
  `session_participant_left` tell a client when to read again.
- Only a reader who may see that Participant's item can see the field.
- It is counted over the Participants whose items this reader gets. Somebody the
  reader may not see changes nothing, so the field can't tell that they are
  connected. Such a reader can see one Participant as alone while others are there.
  A reader who sees only the caller sees the caller as alone while an agent it may
  not see is serving them. An application that requeues or ends calls when somebody
  is alone must read with a credential that may see everyone in the call.
- It counts public connections and nothing else. A private consultation changes
  nothing: a customer on hold is not alone, and an agent whose customer has hung up is
  shown as alone while they still talk to a consultant. The field can't tell anybody
  that a private talk is going on.

This breaks clients built before December 24, 2026. The item's fields are a closed set,
so an older Rust, TypeScript or Python SDK refuses a snapshot that carries it. Snapshot
readers over HTTP have no negotiation that could hide it from them. Connect is
pre-alpha, so the SDKs change together with the server.

## Session start

Initial activation requires a current ready public Connection for every accepted
Participant. Multiple Connections for one Participant cannot cover another
Participant. The native source is an independently observed direction-appropriate
flow under its original installed lifetime; provisional readiness JSON and
negotiation alone cannot satisfy it. Private candidates, retired generations,
foreign runtime rows and sources without current authority do not supply public
readiness. A native (QUIC, WebTransport) or browser (WebRTC) source is the first
authenticated media that really crossed its activated audio ports in every
negotiated direction. Video and data decide only for a Connection without audio,
because a camera may stay off and a person's own data stream may never carry
anything back. Silence that is sent counts. A completed offer, a connected ICE or DTLS state and a
client's own report cannot satisfy it. SIP additionally requires the actual
owned connected observation and current independent Endpoint/route authority.
Pending invitees do not count as accepted Participants. The bounded lifecycle worker rechecks accepted Sessions
after membership/public-scope changes without another media submission.

Known limits of browser and native readiness, which both require audio in every
negotiated direction, or without audio all streams in theirs:

- A browser that never sends on a negotiated audio stream is not admitted at
  all: its offer fails when the setup deadline passes. A browser that is
  admitted and then falls silent before its first authenticated packet crosses
  the activated ports keeps the Session accepted until it is heard. A native
  client that sends nothing also keeps the Session accepted. The Browser SDK's
  mute still sends silence and counts.
- A browser offer that only listens is refused as `unsupported_feature`. A
  listen-only native client flows from what it hears, but a speaker who
  negotiated both directions and hears nobody does not. That Session stays
  accepted.
- What a person receives of somebody else's data comes on that person's stream.
  A native Connection without audio that offers its data stream both ways
  therefore never flows, and its Session stays accepted.

Telephone readiness differs: it follows the owned connected dialog and guarded
media admission and waits for no packet in either direction.

Commit the last required readiness observation, Active phase, observed start
time and immutable `session_started` fact together. Record the ready public
Connections and exact deliveries to admitted present Participants in that batch.
Retry a known metadata failure using the same observation without resubmitting
media. After start, apply last-Connection loss and permitted-negotiation grace
separately. A later invitation cannot rewrite the original start. An accepted
initial solo invitation alone supplies no public readiness or activation.

The transport name for actual telephone interop is `sip-interop`. Global selected
capabilities retain only common descriptors. A `connections` extension records
exact selected descriptors per Connection when they differ; a transcoded codec
pair is not reported as a common endpoint format. The same current actual native
and SIP origins govern this metadata snapshot; rows cannot reconstruct IO origins.

`session.started` carries CID/SID, original `started_at`, `participants_present`,
`active_connections` with Connection ID, Participant ID and transport, and actual
`negotiated_capabilities`. An unsolicited native hint has no Connection scope,
operation ID or reply correlation. Each current authenticated recipient route
is independently authorized immediately before writing. That physical recipient
route needs no media Connection or subscription of its own; another current
Device may supply readiness for the same accepted Participant. A narrow recipient
ceiling cannot expose the snapshot.
Finite HTTP/native journal catch-up also emits the original typed hint before
its cursor-bearing event, with the subscription's reply correlation.

Hints are bounded best effort. Later invitations, replay and hint loss do not
rewrite the original fact. Current source access and membership epochs govern
recovery. The native and browser first-start implementation does not yet qualify
Participant joined/left, last-Connection loss/grace, SIP or remote hosting
profiles.

## Bounded delivery

Default page limit is 100, maximum 500 and 512 KiB encoded response. Default live
lease is 30 seconds and ends no later than credential expiry. A subscriber queue
holds at most 256 event references; notification pressure never blocks media or
the journal. Queue loss requires a detectable gap, resync or disconnect. Apply
revocation immediately and check each queued delivery against current access.

An event's `source.kind` names the part of the server that recorded it. It is
informational. New values can appear at any time, so a client must accept a value
it does not know and must not decide anything by it. Event `kind` and its typed
`data` carry the meaning.

## Transient observations

`session.observation` has a typed kind: transcript, speech or action-request.
It includes participant, Connection/generation, provider source, correlation,
turn/fragment ID where available, observed time and completeness. Transcript
fields distinguish interim/final/incomplete; speech reports started/stopped;
action-request names a declared supported action and provider tool-call ID.

The server binds provenance from the actual provider/media route, not from a
model-selected session or recipient. A provider lacking speech or tool events
advertises that limitation. Missing speech events are not proof of silence.
Only policy-selected bounded observations become durable context; they retain
their original audience and attribution.

A separate worker may wait for observed speech completion and validate an action
proposal. It owns scheduling, prompts, approval decisions and business state.
Connect supplies observations, durable operations, context and authorized
execution. A model's requested action is not permission or completion.

## Participant connected presence

Accepted Session membership and verified public presence are separate.
The first public ready observation appends `session_participant_joined` with
the original authorized display name, identity, role, kind, epoch and Connection.
A rename cannot rewrite that label. More Connections in the same appearance do
not repeat the join. Keep held or replacing paths until settlement. Append one
immutable departure when the appearance ends. Re-entry creates a distinct join
on the same SID. An absent packet or an unverified connection timeout alone
cannot end an appearance.

Start, joined and left use one bounded source-ordered native hint worker. Every
actual write reacquires current recipient authority; hints hold no idle media
reader and confer no IO rights. Historical typed hints are available through
finite HTTP/native catch-up and precede their original cursor-bearing events.
Role/name changes do not rewrite prior joined bodies. Full reconnect grace,
rapid-loss/restart aggregation and private promotion require separate evidence.

Participant facts retain their own stable `fact_id`. Every native or catch-up
hint has a fresh envelope ID. Native delivery authorizes the exact internal fact
reference and CID/SID before the guarded transport assigns the final signed wire
ID; wire IDs are not source grants or journal deduplication keys.
Journal recipient PID/epoch and owner-only operation correlation are supplied
at insertion, including when departure removes the subject's current membership.
Later admission cannot rewrite or revive an old recipient epoch.

Preserve the observed `session.participant.left` cause across live delivery,
catch-up and restart. Use `explicit-leave` for a requested leave, `kicked` for
removal and `transferred-out` for outgoing transfer. `all-connections-ended`
records confirmed final termination of the appearance's Connections. Use
`disconnected` for observed loss of the last eligible public Connection after
accounting for pending replacements and applicable grace. It records a loss
of connected presence, without asserting voluntary departure, removal or
termination of the Session. Never collapse a more specific recorded cause.

## Returning during reconnect grace

Under [GAP6-03](../docs/decisions/013-gate-6-model.md), losing the last
observed public Connection starts reconnect grace even during negotiation.
Acceptance or allocation alone cannot arm it. A verified public flow under
the exact attachment, generation, membership epoch and deadline cancels
the timer. Without a committed start, return to negotiation and require
the full set of accepted Participants for initial activation. After start,
one such flow can resume the same engagement without another start.
Private flow, stale generation and allocation without flow cannot resume it.
Expiry still requires the absence of a permitted pending negotiation.
An offer admitted before the deadline brings its own: its first verified flow
resumes the call until that offer expires, also after a late answer. Without
flow by then, or once its rights or its device are gone, the Session ends as
`reconnect-grace-expired`. A device admitted after the deadline is refused.
