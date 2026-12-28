# Native handoff implementation

G6-040 is implemented and qualified in the recorded local macOS arm64/native
QUIC/PCMU scope. Public `session.handoff` admits durable intention. The
native coordinator executes both the known private-pair human profile and
independently prepared human/AI targets through actual managed Core role/media
controls. An incoming Observer remains isolated until the same atomic commit
promotes its participant role and actual audio speaking fence. Its Store/Core and actual native failure/recovery evidence is recorded in
`docs/evidence/gate-6/native-handoff-complete.json`. Other transport, provider
context, remote/performance and acceptance qualification remain in their assigned tasks.

The local native QUIC fixture verifies observe and leave, both audio directions,
strict observer non-publication, continued audio beyond the original bounded
reader interval, observer EOF recovery and stable remote/main Session IDs. It
checks both Session and Conversation role scope through public clients, including
the unchanged Session-scope defaults and the single Conversation default revision.
Copied-policy and unsupported-preparation refusals retain a public problem and
no native effect, while the original private duplex and silent remote hold remain
usable. The four handoff scenarios and two refusal cases use 27 strict audio
probes with zero audio allowed outside each specified audience.
It uses provider-free audio endpoints. It does not qualify live models, opaque provider memory, other media or
remote/browser/Linux profiles.

`Store::native_handoff_origin` accepts an already admitted exact
`TransitionCommand` under a current `session.handoff` credential. Its immutable
`NativeHandoffOrigin` pins the operation record, complete original digest/request,
original expiry, current credential ID and installation runtime. It retains only
a weak kernel reference and no owned authority reader, transaction, media grant
or execution token. Status acceptance cannot manufacture incoming readiness.

The target can now prepare its own physical Connection independently of the
caller's handoff operation. `CanonicalClient::prepare_handoff_native_audio`
consumes a fresh native client with its own current named `session.handoff` and
`connection.offer` permissions. Supply the native QUIC offer with exactly
`"handoff_preparation":{"profile":"connect-handoff-preparation-v1"}`, one duplex
PCMU audio stream and the normal `CommandScope` (original Conversation/Session,
fresh Connection ID, logical operation ID, expected revision zero). The returned
`PreparedHandoffNativeAudio` owns audio IO and exposes `policy_record_id()` for
the later caller's `policy_ref`. No caller ID, transferable grant or ready flag
is accepted in the preparation marker. Mixed private/preparation profiles fail
before allocation. This is a closed, muted preparation, including for Observer;
it does not change the Session role or claim actual duplex readiness. Its
completed result contains the same profile and `prepared_muted: true`.
Preparation journal recipients stay target-only, including after handoff.
Current Connection metadata may include only the exact captured handoff members
after a confirmed attributed commit. This preparation does not initialize model
memory. The server separately owns a bounded readiness worker: it installs a
scene-issued decoder-only capability, discards decoded input without publishing
samples, and generates neutral local silence through the exact negotiated codec
and guarded native writer. Current own physical credentials authorize each IO
attempt; no reader is retained while idle. EOF/Session/server retirement stops
the worker. Enqueuing output is not proof: only actual decoder and successful
writer completion mint the sealed duplex observation used by handoff.

The native source requires an opaque identifier in `payload_extensions.policy_ref`.
An optional `payload_extensions.consultation_record_id` names an existing known
applied private context. In the canonical wire payload these fields remain
preserved extension fields. HTTP `TransitionCommand` uses its explicit
`payload_extensions` map. Both references remain in the original business digest;
changing them under the same logical operation ID cannot acquire a source.
A policy reference alone is not consent or approval. The native reader resolves
it to the exact incoming signed native offer operation record ID. The credential
bound to that physical offer must independently and currently permit
`session.handoff`, `connection.offer` and `stream.subscribe`, with current recipient
ceilings for the proposed routes. This is explicit target preauthorization; it
does not claim a new human consent gesture. Default collaboration credentials
do not include `session.handoff`. The caller must hold its own current named
handoff grant; it cannot lend that grant to the incoming peer. A copied offer
reference or model request alone cannot authorize the target.

`Store::native_handoff_context` rechecks the original owner's current named grant,
request, topology, original membership epochs, captured generations and current
resource assertions. Cancellation, a generic worker's execution lease, another
installation kernel or a predecessor runtime cannot supply native source custody.
Before any execution attempt, a fresh same-owner credential may acquire a new
source for the same original intention; it cannot revive a cached old source or
renew the original operation expiry.

A referenced private context must belong to the same Conversation/main Session
and exact retained remote. Source and target Participants must be the original
two private members. Omitted physical assertions select their exact original
incarnations. An explicit separate prepared source/target may belong to the same
original member epoch, with its own generation frozen at handoff admission. The
selected source, incoming and retained remote must have current native lifetimes
and Session appearances. This allows a separate safe public AI instance without
publishing the original private model memory. A returned context is unsuitable.
The lookup does not borrow the consultation's completed/revoked execution grant.

`Store::try_native_handoff_read` takes that origin and the complete current native
Session scene. It refuses missing, duplicate, foreign, stale and retired source
bindings. It rechecks current signed physical credentials, verified Endpoints,
Devices, signing keys, membership epochs and bilateral recipient ceilings. The
owned reader expires within five seconds or the earliest source/operation expiry,
fences relevant writers, and resolves the complete footprint again after fence
acquisition. `NativeHandoffRead::into_selection` drops the readers; the resulting
selection is metadata only and must reacquire current authority before reuse.

The proposed route map permits incoming and retained remote to hear each other.
With `observe`, every current outgoing Participant Connection may receive those
two sources under its own `session.observation` and `stream.subscribe` grants;
none publishes back into the new pair. With `leave`, those outgoing Connections
receive no handoff source. Unrelated private groups and held remote legs cannot
be taken by the handoff. Unaffected outside routes retain current bilateral/private
scope restrictions. These are planning permissions, not actual route changes.

A private AI Connection cannot become the incoming public speaker. Select a
separate safe public native/model instance. An unselected original private
candidate is quarantined from all handoff media, including subscription grants.
Current physical closure facts remain required even when its private provider
is unavailable. Private history and ordinary private media restrictions remain
intact; role changes never share that history. These controlled Store tests do
not claim live model memory qualification or decoded incoming readiness.

`Store::prepare_native_handoff` drops planning readers, obtains current writer
fences, and stores one exact selected-origin snapshot and plan digest. The plan
pins the scene/audience and participant revisions, selected runtime ports,
current source role, outgoing disposition, complete stream revision map and
exact required route/group sets. Preparation reserves one native effect and
worker token. Generic worker claims, effects, cleanup and reconciliation cannot
adopt this native attempt or manufacture a result.

`native_handoff_attempt_read` reacquires current caller/target/physical authority.
`begin_native_handoff` consumes a prepared lease plus its fresh exact reader and
atomically marks the single possibly submitted attempt. Duplicate begin, stale
roles/revisions/generations, cancellation and changed target grants refuse before
execution. An error after begin never authorizes another Core call. If Core was
never entered or answered that it published nothing, and the prepared switch is
gone, the handoff ends `failed` (or `cancelled` when that was requested) with
`problem.code=native-handoff-not-applied`. Both people keep what they had and the
next handoff may follow. Every other error records uncertainty and keeps the
reservation. Restart fails an unsubmitted preparation, keeps a possibly submitted
attempt unknown, and cannot borrow predecessor tokens.

A published handoff that waits to be saved keeps the next Session revision, so
`session.end` answers `conflict` until it is saved. That refusal asks the Store
again.

If the switch began and the server can't learn or save what Core did, nobody knows
who hears whom. That is so when the worker died, when Core could not say, or when
the Store refuses the result for good. The server then ends the Session itself. It
fences all media at once, waits until the media has stopped, and records the end
with the reason `handoff-interrupted` and no participant as its author. If that
record can't be written, the call stays silent and the next Store release or commit
brings the next try. If its media never confirms that it stopped, or its roster is
lost, there is no further try: the call stays silent and looks open until the server
restarts. The handoff ends `unknown`. The call does not end when a handoff only waits
for a busy Store, or when the switch is saved and only its completion is missing.

A server that crashes before it records that end leaves no trace of the interruption.
After the restart the handoff is `unknown`, and the call ends by its reconnect grace or
goes on with new connections.

If Core itself crashes before its first effect, the handoff ends `failed` and the call
goes on. Core then refuses another handoff on the same connections. Removing a person or
revoking a key still stops their audio at once.
Consultations and returns that stop this way keep their reservation, and
`session.end` works for them.

The trusted native runtime may turn an actual paired Core media/participant
observation into `NativeHandoffApplied`. Attribution must match the original
operation, Session, selected Participants/epochs, retained/admitted ports, exact
role/disposition/retired set and next audience/participant/stream revisions.
`record_native_handoff_applied` records that captured fact after cancellation or
credential revocation without acquiring a live IO grant. It updates only matching
native incarnations at the captured previous stream revision and persists a
bounded attributed operation observation/causal ID. Unrelated scene ports and
private provider state are absent from the public observation. Re-recording is
idempotent. A captured fact survives restart even when current role projection
must remain unresolved.

`complete_native_handoff` projects an already recorded outcome in one transaction.
Session scope changes only the selected engagement. Conversation scope atomically
updates the source default to observer, the target default to the captured source
role and the selected Session; other Sessions retain their admitted roles. It
changes Conversation roles, so admission refuses it as `forbidden` unless the
caller is the creator, a `manager` or an administrator, or both people already
have those roles. An assistant is no exception.
Observe preserves the source presence as observer. Leave marks that presence
left and the captured outgoing Connections retiring; physical cleanup remains a
separate pending result. Conversation membership and historical access remain
intact. Result IDs, role/default events, Session topology and completion are
recorded once. Replays emit no additional events. Capacity failure rolls back the
role/result/event transaction and allows the same captured fact to be retried.
Newer topology, Conversation revision, membership epochs or changed selected
generations remain untouched; completion returns pending rather than
overwriting them. A late cancel after captured application requires reconciliation
and cannot report cancellation before commit.

A selected port can end before role projection: the outgoing one by leaving, any
one by a revocation or a lost connection. Its exact original native lifetime,
completed offer and confirmed effect identify the retired tombstone after the
normal one-generation advance and live-field clear. The confirmed switch completes
without reviving that port. A missing retirement marker, later generation or
different runtime remains pending. Immutable offer, endpoint and native
origin bindings cannot be reassigned to make another port inherit this fact.

This is fresh schema 55. Existing incompatible local state needs the documented
backup/reset flow; there is no automatic historical migration or downgrade path.
The canonical signed/HTTP dispatcher queues an owned runtime job. It uses the
actual private audience handle, actual Core participant/audience revisions and
an opaque `ManagedAudioHandoffPlan`. The same exact plan is approved separately
by the participant and `Handoff` media-control leases under the bounded Store
read. The caller's current bearer membership is separate from each signed
physical peer's native binding. A controller needs no native media Connection.
Native confirmation follows the actual audience commit; only then are the
attributed result and current role projection recorded. Runtime retries retain
captured metadata and an opaque actual handle, not command readers or IO grants.

Current audio after capture follows a distinct handoff lifetime. Each peer keeps
its own current credential, Device/key, Endpoint, membership/presence and native
incarnation checks; pairs require the same captured group, exact permitted
routing and bilateral recipient/subscription permissions. Incoming target policy
and outgoing observation grants remain current. A lost observer cannot retire
an otherwise healthy retained peer. A pending un-attributed attempt denies media
without falsely asserting definitive physical retirement. Known pending role
projection uses the actual captured role until the durable role transaction
finishes. Native role reconciliation preserves the receive-only observer role.

A consumed private context cannot be restored or reused as a private media grant.
Its retained provenance and private history remain unchanged. The new exception
is purpose-bound audio for the captured handoff group; it grants no new private
history, messages, files, provider memory or other media access.

Authorized `operation.get` status and transition replies expose `record_id` as
the stable Store reference. The typed native SDK retains that optional field,
including the target's own offer reference used for `policy_ref`. The extension
is pinned in `gate6-operation-record-reference.patch` with a source-lock digest
and documented in the generated wire/HTTP references. An identifier is never a
grant or a new consent gesture.

`fail_native_handoff_preflight` records a bounded definitive refusal only for the
exact accepted owner command under a current named grant, with no worker, native
custody or effect. It records an attributable `problem`, a failed intention and
one operation event; replay changes nothing. It can report a changed target
policy without pretending that policy remains executable. It cannot turn a
prepared or submitted attempt into a known failure; only that attempt can prove
that it changed nothing (`record_native_handoff_not_applied`). The coordinator
distinguishes missing actual decoded audio (`not-ready`) from a definitive
unsupported profile or policy refusal. Status and transition replies preserve
the durable optional `problem` through the typed SDK and HTTP surface.

Core now also exposes `plan_staged_prepared_audio_handoff` for an independently
prepared one-member closed target audience and an optional prior outgoing
audience. Both exact scene-issued contexts are consumed together; unselected
old private ports retain a closed quarantine. Actual decode and guarded local
output after preparation remain required. This engine extension grants no
permission, creates no provider and makes no claim about opaque model memory.
`prepare_staged_audio_endpoint` now captures only the actual one-member muted
admission of this scene, under separate current preparation policy. Its owned
capability keeps decode-only input separate from normal publication, including
for Observer. Dropping it invalidates captured decoded proof, old readiness plans and
queued local prompts. A cloned scene handle is metadata and cannot replace
current IO or current permission. Consuming it changes the mute gate only in the handoff
commit. A media-only unmanaged commit cannot promote an Observer; the separately
authorized managed participant commit updates both its logical role and audio
consumer fence together.

The public coordinator chooses this exact independent capability when the
incoming signed offer uses `connect-handoff-preparation-v1`, with an optional
original private audience. Store custody requires `activate_muted` to name only
that incoming runtime Connection; missing or outgoing/remote assertions refuse
before any effect. A private source cannot omit its original context reference.
The existing original-private-human profile remains available with that context.

The actual public native test qualifies human-to-AI and AI-to-human takeover,
including initially Observer targets of both kinds, observe with Session scope
and leave with Conversation scope. In the AI-to-human case with Conversation scope
the assistant did not create the Conversation: it is refused as a plain member and
hands over once it holds the `manager` role. That step was added on December 23,
2026; earlier runs had no such rule. Four scenarios use 23 strict audio probes:
the original duplex stays usable through preparation, incoming/retained audio
flows only after the attributed commit, outgoing Observer never publishes, and
leave retires its physical port. Each completes one attempt and replays the same
result while retaining the original remote Connection and main Session.
This is native endpoint/role qualification, not a claim about opaque model memory.
A later distinct handoff in the same live Session consumes the actual current
post-handoff audience, selected by its committed source membership and audience
revision. Receiver pins alone do not identify that audience: they can include
quarantined ports. Core still checks the opaque scene/group/controller identity
under current independent authority. Store custody requires exact empty receive
programmes for prior members omitted from the new audience. Earlier Observers
retain no automatic access to the later pair; current Connection metadata follows
the latest applied receiver programme without republishing preparation events.
Replaying either completed operation observes its original result and cannot
restore the earlier audience.

An unrelated audience commit can invalidate a still-closed target's earlier IO
proof. Its bounded preparation owner remains available to obtain fresh actual
output under the same independently current physical grant. Old proof never
substitutes for current duplex IO, and a consumed/retired preparation fails the
writer's exact group/port checks. The native repeated-transfer fixture prepares
two targets before either transfer, then exercises human-to-AI-to-human in one
Session with the same remote incarnation and twelve strict audio probes.

A readiness-only planning miss keeps the accepted handoff in a bounded owned
wait. Each retry rechecks the original intent and independent current grants;
no reader or role fence remains held while waiting. Actual late target input
can complete that original request without a readiness replay. A competing
request for the occupied transition footprint is refused at admission before
ledger effects. The actual native test cancels an unready request through public
HTTP, revokes a separate controller credential while another intention waits,
and checks both original audio directions before recovery. A fresh same-owner
grant replays that same second intention without extending its expiry; real
input then completes one native attempt. Stale topology requests are refused.
Cancellation, stale topology, policy denial and uncertainty are not readiness retries. The complete Gate 6 qualification matrix remains in its assigned tasks. A model tool
request, declared ready row or generic receipt cannot stand in for actual decoded
duplex readiness, current policy or the actual role/media commit.

### When the caller is on a phone

The Connection a handoff retains may be a phone that this server called. The
phone is not called again: its call goes on, and its audio changes hands with the
same switch as everyone else's.

- **Who hears whom.** The new agent and the phone hear each other. A former agent
  who stays with `observe` listens to both and is heard by neither. Everyone else
  who listened before is outside the new audience, as after any handoff, and
  asking again is refused. Nothing sent before the switch comes out later than
  200 ms after it.
- **Why the new agent may.** A phone is normally heard only by those named in the
  invitation that called it. The completed handoff stands in for that one
  condition. Both credentials, their recipient lists, memberships and roles are
  still checked, and a later handoff ends what an earlier one gave.
- **Key presses** go the way the sound goes. A former agent who listens gets the
  phone's keys and can send it none. A key held down over the switch reaches at
  most one side.
- **Hang-ups and lost permission.** Before the switch the handoff ends as failed,
  and nothing changes for the others. After it, the sound stops in both
  directions. If the new agent loses permission or
  their connection right after the switch, the sound stops at once and the
  operation still finishes as `completed`: the switch was made. A device that
  ended can't undo it either, whichever side of the handoff it was on.

These are refused:

- a phone as the outgoing or the incoming side of a handoff: not supported yet;
- a phone whose call moved to it from another device: not supported yet;
- a handoff between others that does not name a phone in the same call;
- a private consultation by the new agent after the handoff. The call goes on as
  it was.

The agent of such a caller may change to another device of their own: before a
handoff, or as the new agent once the former one has left. The phone's call goes
on as it was. The conditions are in
[device-replacement.md](../../contracts/device-replacement.md), "Connect operation
source and preparation control". Refused, with nothing changed: a former agent, a
phone on hold, and a phone whose own account ended meanwhile. No private
consultation can begin while the new device gets ready. A device that waited for a
direct handoff can't be exchanged, with or without a phone. One that was asked in
private first can.

They may also go on with their own phone. Connect calls it, waits for the digits
that confirm it, and joins the two phones in one step. The caller's phone is not
called again and hears no digits. The two phones may use different G.711 codecs.
Refused, with the call left as it was: a phone account that does not name both
people, somebody else in the call, and another change of device from that phone.

### When a prepared handoff can no longer switch

A Rust Session-owned handoff that is reserved but has not switched ends at once
as failed with `forbidden`, and its unsent effect is cancelled, when one of these
is lost: the connection of the current agent, the caller or the new device, or
the requester's permission. The same happens when any member is removed from the
Conversation, also one who has no part in the handoff, because the switch names
the member revision it was planned for. Revoking only the credential of an
uninvolved member leaves the handoff open.

A cancelled handoff leaves its prepared device connected and muted, because a
later handoff may use the same preparation. The server's test silence to that
device can therefore continue after the cancel, for up to 30 seconds from its
start or until the first packet is delivered.

### Recovering an original under a different model

For a Rust Session-owned native Observe handoff, the admission transaction records
the compiled model version, the SHA-256 of the exact chart bytes, the Store schema
version and the Session incarnation on the original operation. The original's
protected admission observation has its own digest. The server checks this
binding on control recovery. Established media has no dependency on this lookup.

The reader accepts the exact identities in its compiled recovery policy for its
own version. V2 recognizes V1 and V2. V1 recognizes V1 alone. The two charts
have the same handoff rules. Changing those rules requires separate review and
qualification before adding a compatibility edge.
[Reviewed model identities and directions](../../orchestration/native-handoff-recovery.json)

If a compatible server finds a confirmed physical switch with unfinished Session
role projection after process death, the signed caller reads the original as
`unknown` with the confirmed effect. Nobody is left to report that switch, so the
result is final. A reader that cannot interpret the admission
binding returns `unknown` with `problem.code=unsupported-orchestration-model`
to a currently authorized caller. That is what the caller can read now, not the
stored result. The unfinished original, its revision and its
applied observation remain available for a compatible server. This also applies
to Rust-owned originals whose older admission observation lacks a model pin.
Retry using the same logical operation ID.

This compatibility policy starts with pin-aware server binaries. Both qualification
binaries contain the admission and recovery checks. A server built before those
checks has no way to enforce the policy when it opens an installation. Keep an
installation with pinned originals on pin-aware builds during rollout.

### Reconnecting participants after a recorded switch

After the old listener dies, participants can explicitly reconnect to the same
Session within its reconnect grace period. Each client opens a new signed
Connection, negotiates new Streams and subscribes to its chosen sources under
its current authority. The qualification exercises two send/receive participants
and a third participant who negotiates receive-only audio from both speakers.

The signed original remains available for status and exact replay throughout
reconnection. A crash between recording the physical switch and committing
Session roles leaves it at `unknown` with one confirmed effect. Fresh offers
have their own operation IDs and acquire media on the new runtime.
[Mac verification procedure](connect-orchestration-verification-guide.md)

If the outgoing participant requests send/receive in this crash window, the
server uses its current durable Session role for the fresh Connection. In the
signed Mac check that role was still `participant`. The physical switch had
made the outgoing participant an `observer` on the old connection group, but the
server died before it committed that role to the Session. The server selected
send/receive for the new stream. Each receiver heard its audio once it
subscribed, including while the original handoff remained `unknown`. Exact
replay preserved the original effect. Applications that require a continuing
receive-only restriction across restart must account for this interval.
[Signed outgoing-participant reconnect evidence](orchestration-readiness/outgoing-sendrecv-handoff-reconnect.json)

The Session owner can independently commit a signed `session.update` role
change while the original handoff is still `unknown`. For native RTP, the
Store invalidates affected packet grants during the role transaction, before
the server acknowledges it. Each new grant captures the publishing
participant’s committed role. On an incoming edge that participant is the
source of the audio. An Observer can keep its negotiated send/receive stream
and subscribe to other speakers while its own publication is disabled. The
native role worker continues to update the mixer asynchronously.

A rejected role update leaves the existing speaker authorized. After an
acknowledged demotion, a packet submitted by the Observer must be inaudible
to subscribers even if the SDK accepts the local send. Previously published
audio can already be buffered at a receiver. The Mac check distinguishes
these cases by generating a new set of source markers after the acknowledgment.
It checks the active connection and a fresh signed connection for the same
membership, alongside continued audio in both directions between the other
peers. The original handoff and its one confirmed effect remain independently
observable.

In five independent Mac native PCMU runs, each of two subscribers decoded all
32 outgoing markers immediately before demotion. Neither decoded any of the
32 new markers on the active connection or any of the 32 after reconnect in
any run. The Observer continued decoding both speakers, and the speakers
continued decoding one another. During the active post-acknowledgment window,
the longest run of missing incoming source markers was five toward the Observer
and one between the other peers (20 ms per marker). These counts describe
decoded source audio at the SDK endpoints. The serial native regression passed
all 17 cases.
[Verified Observer publication fix](orchestration-readiness/observer-publication-fence.json)

Earlier Mac runs caught post-acknowledgment publication on the active
connection, with the latest new marker arriving 86 ms after acknowledgment.
[Earlier signed evidence](orchestration-readiness/committed-observer-publishing.json) ·
[Store grant construction](../../crates/connect-store/src/peer_authority/connection_media/established.rs) ·
[Store commit boundary](../../crates/connect-store/src/authority_writer_boundary/route_changes.rs)
