# Same-participant device replacement (G6-023)

Replacement preserves the Participant, Conversation, main Session and retained
remote Connection. A distinct provisioned Endpoint receives a new Connection.
Other devices of the same Participant keep their existing bindings. A QUIC path
migration changes no logical Connection and cannot be submitted as device
replacement on the same Endpoint.

The replacement model prepares a candidate from the exact original binding
incarnation. Its lineage names the original Connection and next binding
generation. Preparation and adapter observations do not publish the candidate,
change roles, or retire the source. A replacement can use the same logical slot
at commit; it does not add a second permanent Connection at capacity. Temporary
physical resources still require the coordinator's bounded reservation.

The host selects an explicit confirmation policy. `MediaOnly` requires actual
current media readiness. `AnsweredDtmf` additionally requires an attributed
answer and the configured exact digits after media readiness. There is no
hardcoded telephone product action or default confirmation digit. No-answer,
voicemail without the configured confirmation, incorrect digits, early digits,
and callbacks naming another Connection or generation do not complete the
replacement. Duplicate confirmation is an observation, not a second effect.
Only the trusted adapter/coordinator may record these observations after matching
its actual IO/callback to the ticket; a wire body cannot be mapped directly to
the model methods. Observations grant no authority.

The owner's final fence rechecks current memberships and verified target
Endpoint, the original binding incarnation, Participant revision, retained
remote and configured confirmation. It stages a complete local model candidate
before publishing anything. The managed coordinator publishes that candidate together with the actual guarded
media programme under current operator/media authority and actual input/output
generation proof. Qualification is recorded separately from implementation. Only the
intended old Connection retires. The Participant role and other devices remain
unchanged. Cancellation, deadlines, stale state or denial before commit preserve
the healthy original route.

A local observation records replaced/admitted/retained Connection IDs, Endpoint,
device, membership epoch, binding generation and one Participant revision.
Exact historical replay requires fresh current authority, binds actor and target
identity/epoch and original intent, and preserves original correlation metadata.
Operation-ID protection shares capacity and namespace with other participant
mutations and handoffs. Old IDs remain tombstoned; an old-leg end event cannot
remove the new binding. History does not assert that a bridge remains active.

Physical cleanup is a later observation. Unknown external outcomes cannot undo
a known local commit or cause redial. Connect's durable journal and restart
reconciliation remain authoritative for complete public operations.

The current patch contains model staging, lineage, confirmation and explicit
provisional resource activation through sealed `PreparedMediaObservation`.
Ordinary initial activation still refuses replacement lineage. The explicit
replacement resource view pins the candidate and original binding incarnations,
current owner/endpoint/generation and same Participant/Session. Current policy
must authorize provisional IO and keep the candidate quarantined. The resource
view retires only a local copy of the source metadata and does not change the
Participant model, require DTMF to have completed, or claim working duplex media.
Fresh packet policy merges only a committed, uncancelled resource observation;
a cached aborted proof, retired/recreated source, revoked Endpoint or foreign
owner cannot authorize it. The actual held policy guard remains owned through
resource preparation; retained proof objects keep no authorization reader.

The Core scene primitive now prepares a sealed swap from an actually isolated
candidate, its exact pending binding and current decoded-input/successful-output
generation evidence. It requires configured confirmation independently. It
retargets only the original Connection and logical stream selections, keeps
Participant selection intent and exclusions, transfers the original receiver
programme, and preserves unrelated devices. The original closed audience is
retargeted to the new controller while the candidate isolation is removed in
the same drained commit. Previously blocked exact receiver selections remain
dormant metadata behind the new audience fences. The primitive copies the
original pause, directional hold, source mute and actual speaking role without
copying physical codecs, handles or transport IDs. Cached restore is disabled.
Only the intended original controller closes after publication; local cleanup
can remain unknown while the new bridge stays active.

A separately authorized local audio path supplies a preparation prompt without
borrowing private call media or inventing a remote source. The default
`MediaPolicy::current_local_audio` returns Unsupported. The host must authorize
the exact `LocalAudioPurpose::EndpointPreparation` operation at enqueue and
actual send under current ownership. Payloads use the current negotiated audio
binding and bounded egress queue; queued objects keep no authorization reader.
Actual send repeats credential, port, consumer, scene and subscription checks,
retains the current grant and delivery guards through bounded IO, and records
output readiness only after successful completion. Failed sends, changed
credentials/generations, closed resources and stale queued prompts cannot lend
readiness to another preparation or to the committed call.

Staged ordinary admission now adopts the actual verified controller binding
incarnation under its final publication fence. It refuses replacement lineage
as ordinary admission. This preserves one real source identity for later moves
instead of constructing a second binding with the same public IDs.

The managed preparation reserves its never-reused Connection ID before physical
allocation. `ParticipantLimits::replacement_preparations` separately bounds extra
temporary resources (default one, zero disables preparation). Admitted connection
capacity is independent: the committed new route inherits the original route's
slot, and only the temporary reservation is released. Filling the admitted slots
does not prevent an authorized make-before-break move.

`prepare_staged_device_replacement_with_held` creates an owned, bounded preparation
with no idle authorization reader. Native allocation consumes its exact reservation
through `prepare_peer_native_device_replacement` and a real authenticated physical
peer. Other transports must explicitly opt into synchronous dormant allocation via
`prepare_device_replacement_connection`. The request contains exact frozen
relationship facts and a trusted adapter context; the adapter returns its derived
authenticated endpoint principal. Allocation cannot signal, publish events or call
Core. Ordinary origination cannot consume the reservation. A separate current
operator grant controls `start_adapter_device_replacement_with_held`; activation
uses the same adapter route and idempotent stable external receipt. A lost receipt
remains uncertainty; Core does not automatically allocate or dial again.

The physical resource lifetime is independent from the caller's preparation
cancellation. Before known commit, cancel/drop/deadline/source loss disposes only
the candidate and returns its temporary reservation. Actual authoritative adapter
liveness is checked as well as lifecycle identities; event hints are insufficient.
After known commit, late cancellation cannot tear down the new route or roll back
the bridge. Normal adapter/Session teardown owns that route afterward.

The candidate must have explicitly authorized muted audio before private
attachment. Activation installs a singleton closed audience. The separate
`current_local_audio` hook can permit host-generated preparation audio; call media
cannot be borrowed to make readiness. `capture_device_replacement_event` accepts
only the actual native peer or a concrete trusted adapter callback context. It
pins source and target credential incarnations. `MediaObserved` evaluates real
isolated duplex IO, never a caller readiness boolean. Answer and DTMF remain
separate attributed observations. The explicit `current_device_replacement_signal`
hook defaults to Unsupported and can reuse a callback's actual held domain grant
without acquiring another reader behind a queued writer.

The final compound fence validates current role/media control, memberships,
Endpoint, source/retained/candidate lifecycles, exact isolated IO generations,
confirmation, revision and owned reservation. One publication replaces the intended
Session/ParticipantSession binding and media programme; it preserves role, other
devices, retained remote and main Session. `participant_replacement` is populated
only by this managed commit. Raw scene outcomes retain no logical receipt. Local
cleanup and fresh-current-authorized historical replay are separate observations.

`scripts/check-gate6-device-replacement.py` requires the managed browser/native/
telephone failure/recovery fixtures, Core regressions, current contract vectors,
source stability and exact executable digests. Runtime results are written to
`docs/evidence/gate-6/device-replacement.json`. Earlier Core/model/resource/raw
scene checkpoints remain historical and do not by themselves qualify the managed
implementation. A task completion must cite the successful complete report.
General wire DTMF/transport/quality stays G6-024; production Store/HTTP/SDK/journal
and public Session projection stay in their assigned tasks. Linux ARM64, the
approved remote/native/browser profiles and complete Gate 6 acceptance require
their own assigned evidence. Publication remains separate.


## Connect operation source and preparation control (G6-041)

The Store now exposes `native_replacement_origin` for an already admitted exact
`connection.replace` command, plus `native_replacement_context` for current
metadata. The weak source pins its installation/runtime, original owner,
credential, digest and expiry without retaining an authority reader. A new
same-owner credential can acquire a fresh source before custody begins; it
cannot lend its grant to a revoked old source or extend the original expiry.
Cancellation, generic worker custody, changed original generations, membership,
topology and target endpoint revision invalidate the source.

A person other than the one who moves switching a stream of their own off or on
while the new device is prepared also ends that move: it fails with the problem
code `conflict`, the old device keeps the call, and the same move asked for
again under a new operation ID starts from the changed call.

The destination is the original provisioned endpoint, or the endpoint frozen
with the asserted candidate at admission. It must belong to the same participant
identity, use a current unrevoked Device, remain verified, support audio and
differ from the original endpoint. Connection/endpoint ownership is immutable.
Caller extension fields cannot replace its provisioned address. The
source ID resolves to the current installation's original confirmed native
lifetime. The retained ID resolves to such a lifetime, or to a phone that this
server called. Metadata does not assert actual engine liveness or candidate IO.
Debug views redact source and destination details.

For a retained phone these conditions replace the retained peer's signed
connection:

- The phone's own route account and endpoint credential are current for the
  whole move, and both permit the moving person as recipient.
- The moving person is already entitled to that phone's call: named in its
  original invitation, or by the latest completed handoff. Both current audio
  directions name the two people, their roles and membership epochs. A phone's
  permission to send, which names no listener, is never enough alone.
- The phone is live, not on hold, and in no private consultation, whether begun,
  applied or unknown.
- These are read at admission, before anything is allocated, and again at the
  switch. Losing one ends the move. Losing one afterwards ends the sound in both
  directions, by event.
- The phone is never called again, re-invited or muted by the move. The earlier
  device stops being heard on it in the same step in which the new one starts.
- Anybody else is refused as for a connection that does not exist.

The target may be the moving person's own phone. Its route account then takes
the place of the new device's credential: it is current for the whole move and
permits both people as recipients. The moving person's own credential still
permits the retained person. The two phones may use different G.711 codecs.
Sound passes between two phones only as the result of such a move. Two phones
that were invited to the same call do not hear each other. The digits that
confirm the new phone never reach the retained one, and a key pressed on one of
the two phones is refused, never passed to the other. While somebody else in the
call hears or sees the moving person, or is heard or seen by them, the move to a
phone is refused before that phone is called, and at the switch if this begins
while it rings. The call stays as it was. The new phone cannot itself be moved on from.

A phone to which a call was moved cannot be retained.

After such a move the person may change device again, renew their sign-in, or
hand the call over, each under its own conditions. A private consultation asked
for from a device that its person moved to ends as
`native-consultation-not-applied`, beside a phone as beside any other device,
and the call goes on as it was. From the
recorded move on, the ordinary route decides both directions with the phone, so
a later sign-in needs no new move. If the phone hangs up while the new device
gets ready, the move ends at once and does not wait for the preparation limit.
Losing the phone afterwards leaves everybody else in the call as they were.

**Known gap:** when somebody renews their sign-in after such a change between two
devices, these two do not hear each other until the renewal is saved. With a free
database that takes 20 to 80 milliseconds. While something else holds the
database it takes as long as that lasts: measured 0.4 seconds for a hold of 0.25
seconds, and 2.1 seconds for one of 2 seconds. A renewal that cannot be saved in
its time ends that person's connection. The repair prepares the route for the
new sign-in before the media core takes it.

**Known gap:** after a move to one's own phone beside a called one, a person who
becomes a listener is no longer heard, and still hears. Made a speaker again,
that person stays unheard for the rest of the call.

`try_native_replacement_preparation_read` additionally resolves the exact opaque
source and retained `NativeMediaOrigin` values and independently current signed
physical credentials under one merged current-authority interval. The original
controller and both physical peers retain separate permission checks. The owned
reader expires within five seconds or an earlier source/operation deadline,
checks again after fence acquisition and grants no candidate publication,
readiness, answer, DTMF or final commit. Original physical audience members remain
in its required footprint; unrelated identities can proceed. It must be dropped
after the bounded Core control action, never retained in a preparation ticket.

Public replacement now queues the bounded, real Core preparation described
below, plus the independently signed target allocation phase. Isolated target IO,
configured telephone callback/DTMF, commit/projection and the complete failure/recovery matrix remain
required before G6-041 can close.

## Durable managed preparation custody

Use [journal checkpoints](connect-operations.md#runtime-ownership-and-journal-checkpoints)
for the reservation and each required phase. `prepare_native_replacement`
takes a bounded Rust authority snapshot and freezes the original source,
provisioned target revision/Device, source role, candidate logical/runtime IDs,
next binding generation, Core participant revision, original confirmation policy
and a bounded deadline. Reservation does not create a Connection, allocate a
native peer, dial, promote a role or establish media readiness. The configured
telephone path requires answer/DTMF policy; there is no default confirmation digit.
The host-only `TelephoneReplacementPolicy` additionally binds a configured trunk
reference, SIP authority, protected confirmation policy and a 1–60 second
deadline. Preparation requires the operator's independent
`sip_dial` permission as well as `connection.replace`, the verified telephone
Endpoint's matching secret reference and a current route owner. The route owner
is fenced in the same merged source/retained authority interval. The dial URI is
derived only from the Endpoint's provisioned E.164 address and configured SIP
authority; payload extension destinations and confirmation digits confer no
authority. Bind the exact policy and route by integrity-checked private reference
in the original plan. Never copy raw confirmation digits into intent or journal
facts. Begin compares the bound policy. Changes conflict and revocation refuses
begin. An uncertain preparation cannot reserve another attempt. This reservation
alone establishes neither a call nor an attributed answer or confirmation.
Candidate IDs remain reserved after cancellation/failure/unknown and cannot be
adopted by another intention. Duplicate preparation retains the original IDs,
policy and deadline; changed inputs conflict.

The preparation lease retains metadata only. Immediately before the actual Core
reservation action, `native_replacement_preparation_attempt_read` reacquires
current independent source/retained grants, then
`begin_native_replacement_preparation` rechecks the exact plan and atomically
records the single possibly invoked preparation attempt. Concurrent duplicate
begin never permits a second call. Changed role, endpoint, generation, current
permission or cancelled intention refuses. Generic workers, cleanup and operator
reconciliation cannot take this native custody or manufacture its result.

Only a trusted runtime holding that attempt may capture the exact real owned
Core ticket via `NativeReplacementPreparationAttempt::prepared`. Attribution
must match the original operation, Session, participant/epoch, retained/source/
candidate runtime IDs, target Endpoint/Device, generation and participant revision.
Additional ready fields refuse. `record_native_replacement_prepared` persists
that historical fact idempotently even after cancellation/revocation, without
minting an IO grant or result. Its owner-only progress explicitly reports
`media_ready: false`. A foreign installation cannot record the ticket.

A possibly invoked preparation is never automatically reexecuted. Uncertainty
keeps its effect/ID reservation. Restart fails an unstarted preparation and
retains started/captured work as unknown; predecessor handles do not become
successor grants. Preserve the original reservation, attempt sequence,
observations, custody references and disposition as immutable journal evidence.
Backup and verify every referenced private object with its corresponding facts.

The installed custody covers **prepare** and **allocate** as distinct attempts.
Start and commit remain closed. Target negotiation/resources, callback/DTMF,
actual managed commit, durable Connection projection/retirement and their complete
failure matrix still remain G6-041.


## Installed Core preparation worker

For a live original native source and retained route with a current provisioned
Quic target, the public `connection.replace` command now queues one actual
`prepare_staged_device_replacement_with_held` invocation. The installed
`ParticipantReplacementControl` checks the independent current original physical
sources and operator, exact Session/participant/epoch, original role, target
Endpoint/Device and frozen mutation. It grants only `ReplacementPhase::Prepare`.
This hook does not grant later control phases. Native allocation uses the separate
current signed-target boundary below; target media/start/commit and uninstalled
transports remain closed.

The runtime captures the actual owned ticket's binding and appearance, verifies
its role and complete prepared plan, and records the fact through the once-only
Store attempt. The owned ticket and recording receipt retain no authority reader.
A fresh nonblocking source check watches for cancellation, current authority or
endpoint loss; transient writer contention does not by itself cancel the ticket.
Core separately watches its original resource lifecycles and bounded deadline.
The original native media and role remain usable during preparation. This phase
allocates no target peer or Connection and claims no target media readiness.

Definitive preflight refusal before reservation records an attributable failure
for the exact original command. It cannot close reserved or possibly invoked
work. After actual cancellation of an uncommitted Core ticket,
`record_native_replacement_preparation_stopped` records idempotent local cleanup
only if no allocation/start/commit attempt has begun. It can capture this fact
after controller revocation, without restoring that controller's grant. A
preparation receipt cannot claim that a possibly submitted call was undone.
Captured preparation retries only its metadata write; it never invokes Core a
second time. Cancellation releases the owned Core preparation capacity while
candidate IDs remain tombstoned in the journal's durable reservation.


## Signed native target allocation

A separately authenticated target calls the public SDK's
`allocate_native_replacement_target(original_command, original_reply, offer)`.
The SDK preserves the original replacement operation ID, Conversation and main
Session. It selects the command's candidate ID, or the stable default
`replacement_<record_id>`, and sends a fresh signed native `connection.offer` with
`expected_revision: 0` and this application profile:

```json
{"replacement_preparation":{"profile":"connect-replacement-preparation-v1","operation_record_id":"<original replacement record>"}}
```

The offer must contain exactly one duplex audio stream. The marker is an exact
reference, not authority. The Store independently checks the target's current
`connection.offer` permission, signed Device/key and current same-participant
membership, the exact original candidate, current provisioned Endpoint/Device,
original operator and both original physical sources. It refuses foreign,
changed, expired and combined consultation/handoff profiles. The existing target
command interval must cover the entire original footprint; there is no nested
reader or fallback to a smaller authority set.

A completed handoff adds no permission to this list. The role that the person
received in it belongs to the person, and the new device carries it. That device
does not need `session.handoff`, because it hands nothing over. It still needs
its own `connection.offer` and `stream.subscribe` permissions and the person's
current membership.

`begin_native_replacement_allocation_with_peer` atomically records one possibly
invoked **allocate** effect, freezing the complete target intent/credential/key
binding before Core allocation. The runtime consumes the exact actual
`DeviceReplacementPreparation` through `prepare_peer_native_device_replacement`
and retains it on the admitted physical peer. It captures the actual Core ticket
binding/generation and actual live native peer allocation. A second physical peer
cannot take that allocation; identical replay on the original peer returns
progress, while changed content conflicts. Uncertainty never permits another
allocation, including after restart. Captured recording retries only metadata;
it reuses an existing target interval when that interval is already held.

Allocation leaves the candidate's media closed and does not negotiate streams,
answer an offer, confirm readiness, admit a speaking route, change roles or
commit movement. The operation remains `preparing` with no result. At this
checkpoint, an immutable observation links the actual Core binding to the
reservation and attempt. No public Connection or media authority is created.
Original decoded audio and roles continue. Independent target key/endpoint loss,
controller revocation, physical loss, public cancellation or the original bounded
deadline cancels the owned candidate. On `ORCH-REPLACE/preparation-refused`, `ServiceMedia::media` dispatches `Effect::Discard` for the original candidate.
The adapter must observe native absence before confirming cleanup. Cancellation or a failed operation receipt cannot prove absence.
A prepare-only receipt cannot settle allocation. An allocation receipt cannot settle started or committing work.
An unknown callback or possible target IO remains unresolved until definitive evidence arrives. A failed candidate alone never retires the incumbent.
`ORCH-PRESENCE/last-connection` records an actual last-route departure exactly once, even if its writer waits across replacement settlement.

## Signed native resource start

After allocation, the same target physical peer calls
`begin_native_replacement_media(original_command, original_reply, original_offer)`.
This returns the fresh request ID and scope. It sends the same frozen target
offer with profile `connect-replacement-media-v1`; changing the Device, key,
stream, endpoint, original operation or candidate conflicts before media IO.
The client receives the correlated `connection.answer` followed by the server's
`connection.offer`, then signs `answer_connection_offer` with the exact offered
parameters and returned scope. As for initial native negotiation, an answered
offer has no invented final ACK. Read the original operation status to observe
the resource capture. This phase must not emit `connection.ready` or complete
endpoint movement.

A separate once-only **start** effect freezes the fresh signed target intent
before resource configuration. Metadata planning and historical recording may
retry; resource configuration and negotiation cannot. The resource policy adopts
the actual Core `PreparedParticipantReplacement` binding and appearance, with
next generation and `replaces` lineage. It never reconstructs an ordinary
first-generation binding. Native resource activation requires the signed exact
full-batch parameter confirmation and the sealed Core resource observation.
The actual negotiated audio controller is initially muted at stream revision 2.
The captured observation explicitly records `media_ready: false`.

The provisional policy keeps public publish/receive closed and requires fresh
current original source, retained route, operator and target authority. The
stored media origin contains immutable metadata, with no idle authority reader.
Captured resource proof alone cannot attach a candidate, establish duplex IO,
confirm an endpoint or commit movement. The owned private continuation described below separately establishes attachment,
activation and real input/output readiness. Durable candidate Connection projection
and final movement remain later phases.

A rejected signed parameter answer or local negotiation failure records an
uncertain start and cancels the owned candidate. Historical uncertainty is saved
before awaiting its metadata write, so the owned watcher can finish recording
without executing again. Only actual retirement of that exact local native
runtime ID and generation can settle the failed resource preparation. This does
not infer that a telephone callback or any provider submission was undone. A
captured or uncertain start cannot settle cleanup after movement commit has
possibly begun. Cancellation or authority loss also cleans an already cancelled
owned preparation; committed replacement handles refuse cancellation. Old source
media and role remain intact throughout this preparation and cleanup.

## Signed WebRTC target preparation and readiness

WSS/WebRTC endpoint movement shares the original replacement command, durable
phase effects and candidate reservation above. Allocation uses the typed Core
peer-WebRTC preparation and the target's actual authenticated physical peer.
It cannot enter through a generic adapter preparation path. A replay may recover
the same reservation; it cannot allocate another peer or restart a completed
phase. Target loss or cancellation retires only the uncommitted candidate.

The target's `connect-replacement-media-v1` offer carries the frozen SDP and
logical stream intent. One duplex audio port and complementary video send and
receive ports may share one physical video m-line. Ambiguous duplicate directions
and simultaneous camera/screen publication refuse. The target's outgoing media
remains privately muted; a sealed Core preparation permits only the exact
retained video sources to reach its new decoder. That temporary route is absent
from public subscriptions and pins both source and target port generations.
The old public audio/video routes keep running throughout preparation.

After SDP/ICE/DTLS and private media startup, the target signs another
`connection.offer` with profile `connect-replacement-ready-v1`, the same original
record and unchanged SDP/stream intent. Its readiness payload includes the
answer's nonce, source and target generations, stream revision, decoded audio
samples and, when applicable, decoded frames, keyframes and a positive count of privately painted video frames. A fresh decoder's
first decoded frame can establish startup when the browser omits its keyframe
counter; the observation records that method explicitly. The signed observation
is an endpoint report, not independent proof that an untrusted endpoint decoded
media. Core separately checks actual resources, current generations, completed
private IO and current authorization before movement publication.

The service releases the initiating authority interval before waiting on media
and reacquires current authority for later phases. The original bounded deadline
does not restart. Lost replies recover the original operation and cannot repeat
activation. Commit drains private video writes, changes public ownership once,
then retires the old resources. Closing a private preparation after commit
cannot cancel the adopted target. Failure cleanup joins owned workers even when
recording cleanup metadata fails; no stored readiness flag substitutes for a
current resource observation.

## Signed native target decoder readiness

Native QUIC and WebTransport replacements require a decoder acknowledgment on
that exact original authenticated physical target, including audio-only moves.
The server supplies the identical `replacement_preparation` challenge marker in
its signed native `connection.answer` and its subsequent parameter
`connection.offer`. The marker has profile `connect-replacement-media-v1`, the
original `operation_record_id`, and `readiness` containing `nonce`,
`source_generation`, `target_generation` and `stream_revision: 2`. The target
validates both signed callbacks and their exact connection, original offer ID,
logical IDs, handles and generations. The parameter setup revision is 1; the
challenge's revision 2 identifies the ensuing private-mute/preparation state.
The host constructs this typed challenge; arbitrary client extensions are never
reflected into it.

The host-generated neutral preparation source emits one actual encoded 20 ms
frame for the current slot of its original sample clock. Scheduling jitter
within a slot leaves its codec timestamp stable; a missed full slot remains a
real timestamp gap. The source neither catches up nor restarts its clock, and
stops at original cancellation or preparation expiry. Current local-purpose
authorization is checked again at actual delivery. This preparation source does
not alter remote media timestamps or qualify public audio/video coverage.

Before original public retirement, the target sends the original immutable
media offer and scope again with profile `connect-replacement-ready-v1`. Its
`readiness` repeats the challenge and includes `audio: {stream_id,
decoded_samples}` from actual private decoded PCM. If the original signed move
maps an incoming video receiver, it also includes `video: {stream_id,
decoded_frames, painted_frames, decoded_keyframes, decoder_startup}` with positive actual frame
and keyframe counts and `decoder_startup: "fresh-peer-first-decoded-frame"`.
Every video receiver must first paint a complete frame to a private surface
on the exact selected stream and current generation. A source epoch change
invalidates the old paint. Require `1 <= painted_frames <= decoded_frames`.
The receiver keeps pixels private. Audio-only movement requires no video proof.
Native does not use the browser's missing-keyframe-counter fallback. Counts are
frozen before the first signed observation; a transport reply loss may only
reobserve that same observation/original operation. Different counts, nonce,
generations, original peer, current key or stream intent cannot repeat capture
or movement. The gate is in-memory and bounded by the original preparation
cutoff; process restart cannot reconstruct readiness from a journal receipt.
The ready response acknowledges capture/status and does not wait for completed
projection. Current authorization remains mandatory on observational replay.

The existing explicit video mappings inherit their intended gates only at the
atomic Core move. Before that, video delivery uses a receiver-only private copy
of exact retained selections and current source/target tickets. The target may
start its original encoder and decoder during preparation; it must not wait for
a completed-root file or reset decoder history at completion. A genuinely
changed signed video epoch still requires a new keyframe. Omitted video mappings
remain conservatively muted and require no fictional video proof. Data keeps its
separate post-completion controls. Actual Core duplex IO, current private route,
current generation and Store authorization are required in addition to the
signed endpoint report; the report is not independent proof against a malicious
endpoint.

See [the normative readiness schema](schemas/replacement-decoder-readiness-1.schema.json)
and `ReplacementReadiness*` OpenAPI components. These fields add no HTTP media or
readiness route. This protocol does not by itself claim Gate 6 quality coverage.

## Private native continuation

A signed resource start queues an owned local continuation. Preserve separate
once-only `attach`, `activate` and `readiness` observations. Each decision needs
current target, original operator, source and retained authority. A scene change
also covers every existing native controller and authorized source pair.
A scene route grants no implicit `stream.subscribe` permission. Under engine
fences, Rust authority admission is nonblocking. Stamp the affected dependencies
and enforce immediate revocation. A single final precommit check can validate
the complete set. No media path waits on SQL, status or watch requests. Keep
each physical use within its exact original generation and current grants.

The target controller uses the same policy object as the managed scene. An exact
weak target registry dispatches its separately typed replacement grants without
constructing an ordinary first-generation Connection. Attachment consumes the
actual Core candidate and authenticated native peer. The explicit sealed muted
activation plan keeps the one-target closed audience muted with an empty receive
programme. The muted mode participates in exact plan identity; ordinary private
consultation activation retains its existing speaking behavior. Cancellation
retires this candidate-only audience rather than retaining a restoration entry.

The scene issues a decoder-only preparation for that exact current one-member
closed muted audience. Its live controller, port, generation and scene group
must remain current. Input is decoded and discarded without ordinary publishing
permission, including for an Observer. Separately authorized local silence uses
the exact negotiated codec and actual guarded writer; enqueue alone proves no
output. Each decode and send reacquires current independent authority. The probe
and queued payloads retain no idle authorization reader. Dropped preparations,
retired consumers, replaced groups or changed credentials invalidate old IO.

Only a trusted event captured against the actual owned native peer and candidate
can evaluate decoded input and completed output. The current signal grant is
separate from public routing. A positive Core `MediaObserved` result under the
configured native `MediaOnly` policy permits recording the historical readiness
observation. It cannot admit the candidate Connection, publish the target,
change its role or complete the movement operation. A later movement commit must
revalidate actual current media and endpoint confirmation; a stored readiness
flag cannot substitute for that proof.

Captured local phase facts remain historical after cancellation. Actual
retirement of the exact native runtime/generation can settle local attachment
and activation cleanup, including a possibly started phase whose outcome is
unknown. The same proof refuses after movement commit may have begun. It says
nothing about telephone/provider submission outcomes. Managed movement publication
and the telephone confirmation/recovery matrix remain separate required work.


## Store movement custody and established target projection

Schema 57 gives movement its own once-only `commit` attempt under the complete
current scene grant, after confirmed private attachment, activation and actual
readiness. The expected managed participant observation pins the source,
candidate, retained connection, membership epoch, endpoint, device, next binding
generation, role, configured confirmation and next participant revision. A
captured ready observation must identify that exact target and negotiated
streams. These trusted runtime capture APIs accept no wire ready claim.

The owner retains a known or uncertain capture before awaiting its metadata
write. Retrying a captured write cannot execute movement. A possibly started
commit prevents candidate-only cleanup, generic worker execution and automatic
retry, including after cancellation. Historical recording remains possible
after original controller revocation. A confirmed movement capture alone does
not complete the public operation or create a connection.

A live owner that refuses adoption preparation before invoking Core may instead
consume the exact reservation as `not_submitted`. Its durable commit-step
observation is `{"submission":"not-started"}` and its original effect becomes
`failed`, preserving the one attempt and submission generation. This is a
historical negative fact, not permission to retry the movement. Only that exact
marker and failed effect allow candidate-only cleanup after actual target
absence. The source and retained connections remain unchanged. Cleanup settles
the original root as failed/cancelled without a Ready event. Repeated capture
and cleanup are unchanged reads. A still-owned negative capture may resolve
generic timeout metadata without recreating execution authority. An uncertain
Core return, timeout, recorded attempt or successor-runtime absence cannot
create this capture or use this exception.

A separate atomic projection consumes that exact confirmed capture. Native
Service preallocates an inactive ordinary entry and Data observer, installs them
after capture, then supplies exact entry custody through the final transaction.
Current target authority is checked before activation. The ready outcome records
the candidate's actual generation and replaces lineage, preserves its participant
and main session, retires only the old connection, advances topology, records
ready/retired journal facts and completes the original replacement operation.

Commit the final projection with one journal append inside the publication
callback. Pin the signed resource observation, controller state and exact active
port metadata without blocking. The final cancellation read is the lifecycle
ordering point: cancellation already observed refuses publication and rolls the
transaction back. Cancellation after that point still closes packet admission
immediately; the overlapping retirement cannot remove the pinned resources until
the synchronous callback returns. If the append commits, Ready precedes the
retirement fact. On known rollback, publish no Ready. The same known movement
is reconciled without replay. No native IO, await, or fresh authority acquisition
is permitted inside this callback. This orders overlapping lifecycle operations;
it does not promise continuing network connectivity after the ordering point.
The implementation and focused checks are recorded separately from qualification.

If the new target has already stopped, an exact absence observation instead
settles the known move as `activation_state: "stopped"`. Its original physical
admission/lifetime and subsequent retirement are recorded in one transaction;
no public Ready state or connection_ready journal event is emitted. The target
appears in both historical admitted and retired lists, with null `readiness` and
separate captured `physical_readiness`. The retained peer is unchanged. Completed
means the movement outcome is known; it does not promise continuing connectivity.
Never replay the physical effect to repair activation or a lost response.

The immutable commit capture also retains the original target projection,
recipient scope and source expiry as historical facts. Nothing
reads these facts back to finish a move after a restart.

After a restart, the Session owner settles moves from its own operation journal,
before the service admits new work. It restores no live media, sends nothing and
repeats no attempt. It closes every move that an earlier process left unfinished:

- If nothing was sent, the move fails as `interrupted`, or as `expired` when its
  deadline has passed. It holds no capacity. An interrupted move may be submitted
  again under its original operation ID only while its original source connection
  is current at the original membership epoch. Any other retry returns the
  failed record.
- If a device signal, a takeover or a call may have been sent, the move and that
  attempt become `unknown`. The move keeps its reserved capacity, also after
  further restarts, and no retry sends it again. For a move to a phone, its
  original owner can end that with an attributed release through
  `operation.reconcile`. The move stays `unknown`, and nothing is sent. A begun call is never
  redialled. Start-up finds it by its recorded Call-ID and only counts it in the
  log. The dead process cannot cancel the call, so the INVITE itself limits the
  ringing: its `Expires` value tells the phone to give up. See
  [Ringing time of outgoing calls](connect-operations.md#ringing-time-of-outgoing-calls).
  **Known gap:** nothing hangs up a call that was answered before the restart.
  This is a fault to fix, not accepted behaviour.

All close-outs and their journal events are written in one transaction. If one
of them cannot be written, none is, and the service does not start. A second
restart closes nothing more and emits no second event for the same close-out.

A completed move keeps its original record, result and topology revision. A
replay returns that result and moves nothing. Media admitted by the earlier
process stays closed for every device in the call, old and new, even when its
lease has not expired. The members reconnect with new offers. A device
registration that `connection.offer` left open in the earlier process is recorded
as retired once, for its original recipients only.

A moved private consultation also stays closed. Its completed record reads back
unchanged, but it is not current and cannot be returned. Its two original
connections stay restricted, so the caller who was on hold cannot hear them.

Start-up does not settle device moves of the former Store worker. No importer
converts them, and a Store with a mounted Session writer refuses new ones. An
unfinished one written in any other way stays as it is.

A failed append rolls back the entire projection. Retrying a known rollback
creates no second connection, operation or lifecycle event. Old native cleanup
may arrive before or after publication. Compare immutable native admission
generations, so a later retirement of an old incarnation cannot invalidate
its already committed successor.

Bind the real replacement root to the independent target credential incarnation,
signing key reference, device, endpoint and original key lifetime in a journal
fact. Rust resolves both initial and replacement admissions for stream, data,
handoff, replacement and Session authority without fabricating an initial offer.
The replacement root still identifies its original
source; established controls resolve the separate candidate connection. Current
packet reads check the target's own authority. Old operator/source revocation
cannot revoke the target, and target revocation cannot borrow the old source's
permission. Original readiness deadlines do not become the established target's
lifetime. Cleanup retains its own journal capacity reservation.

Store tests qualify these controlled captures, atomic projection failures,
retirement ordering, independent revocation, subsequent generation-three
planning and authorized generation-two stream command admission. They perform
no physical movement. The native service now continues through the actual managed commit, carries
existing signed native resource confirmation across that exact scene commit and
adopts the real committed binding into an independent established runtime owner.
Generation-two and generation-three moves are verified through public signed
clients and actual PCMU delivery. The old operation's completed result is a
historical fact, not a claim that its target remains the current live device.


## Actual native movement and audience revision custody

The final continuation approves `DeviceReplacement` control with the exact
sealed managed plan. Candidate receive pairs are retargeted only from already
authorized source pairs. The candidate supplies its own current named receive
permission and both physical peers retain independent recipient ceilings.
Authority to own a route never supplies `stream.subscribe` implicitly. A move
always needs decoded audio on its target. A native target without its own
`stream.subscribe` is therefore refused at its signed replacement offer, and a
telephone account without it is refused before any dial. A move to a phone is
also refused before any dial, as `unsupported_feature`, while somebody else
in the call hears or sees the moving person, or is heard or seen by them. The
same check runs again at the switch, since that can begin while the phone rings.
Core
rechecks actual private duplex stamps and configured confirmation at publication.

The runtime captures the actual managed participant observation and new target
readiness before any metadata await. It retains that capture through retries.
The established entry adopts the actual Core binding incarnation, selected media
profile and resource activation; later generations cannot construct an ordinary
initial binding. Old source retirement, controller cancellation, credential
revocation and preparation deadlines cannot lend or remove the new target's
independent packet authority. Current target loss ends only that exact route.
Actual native absence settles its own lifetime and journal retirement even when
its execution or target credentials have been revoked. Lifecycle inserts include
the original operation correlation for its owner rather than rewriting immutable
journal metadata afterward.

Immutable journal facts preserve the exact audience captures for actual
activation and movement commits. Each capture binds the original root, effect,
runtime and exact connection generations to before/after stream revisions.
The complete scene read issues the snapshot; the actual Core outcome supplies
observed revisions. Unknown/missing/extra controllers and a non-successor revision
cannot be recorded as this audience effect. These plain metadata objects retain
no authority reader and authorize no future IO.

The phase append binds the audience and stream revision changes atomically.
Only confirmed commit publishes the new Rust projections. Rollback changes neither.
Retries require the same captured audience and never repeat Core work. A retired
incarnation or a later independent revision is never revived or overwritten.
The retained peer's control revision advances together with the actual audience
change, and the candidate's private activation revision becomes the baseline for
its final movement. Public stream commands remain usable after both generation
two and generation three; Observer media remains receive-only.

The native regression scope includes preparation cancellation and separate
controller, endpoint and target-key loss; rejected signed parameters; actual
movement with old-source retirement; independent established audio; late
cancellation; later endpoint movement; current target EOF/credential/endpoint
loss; and actual durable retirement while the retained peer stays live.
Telephone callback/configured answer-DTMF, the complete unknown/late-event/restart
matrix, durable retargeted-selector replay under later churn and the additional
approved hosting/browser/provider profiles remain required qualification. G6-041
remains in progress.


A known commit also survives delayed projection. The physical fence already
checked the original revision; recording that known result advances the current
monotonic topology instead of discarding later metadata or rerunning the effect.
If target authorization or native confirmation is lost before established-owner
adoption, the owner immediately drains only the new route and records its exact
retirement. It does not leave an unconfirmed connection waiting for a normal
established-lifetime monitor, or restore the retired source. A blocked projection
followed by target-key revocation is an explicit local failure/recovery fixture.

The SIP adapter's replacement seam consumes Core's exact reserved candidate ID
through `prepare_device_replacement_connection`. Its protected context binds the
actual preparation incarnation, verified SIP Endpoint, target principal and
adapter instance. Allocation constructs a dormant outbound route without a
Participant binding, SIP packet or per-route task. Ordinary origination cannot
consume this context. Activation uses the existing retained SIP attempt and
stable Call-ID receipt, so dropping a waiter cannot authorize another call.
After dormant allocation, `prepared_call_reference` exposes the exact planned
Call-ID so the host can record correlation before its single submission begins.
This reference is neither an activation receipt nor evidence of a sent or
answered INVITE. A later successful activation receipt must carry that same ID.
Cancellation before activation is local; cancellation after submission uses that
same route's actual CANCEL or BYE. Resource authorization expiry must not be
reported as physical route absence while teardown is still required.

Only the exact live SIP route translator can mint replacement answer/DTMF signal
sources. `SipDeviceReplacementContext` itself is not a signal source. A bounded
queue carries opaque Core events captured synchronously from actual dialog
observations. Recording an event still requires fresh current signal authority;
old epochs, retired routes and caller-configured contexts cannot supply it.
For DTMF confirmation, capture pins whether the candidate was already answered
and had actual private duplex IO. Delayed observation cannot turn pre-answer or
pre-media digits into a later confirmation. Current readiness and authority are
also checked at observe.
A SIP final answer alone does not establish replacement media readiness.

The protected context installs one held-policy controller for the exact reserved
binding and negotiated audio port. Private input goes through current Core
ingress and decoder probes. Guarded output keeps its packet custody through the
actual exact-session RTP encode/send; queue admission does not assert output
success. Output alone cannot establish duplex readiness. Cleanup cancels and
joins the retained bridge even while idle or backpressured. Raw replacement
stream access and legacy codec renegotiation are refused. Local loopback evidence
in `docs/evidence/gate-6/sip-guarded-media.json` covers one actual SIP Core move,
private preparation, retained duplex after old-device loss and cancellation/EOF.

Core assembles the configured 1–16-key confirmation from attributed callbacks.
`PendingDigits` records a valid prefix; `AlreadyObserved` records an opaque
callback whose sequence or a later sequence has already been observed. These are
internal SPI observations, not new HTTP response kinds. Both still require
current callback authority. A repeated actual key has its own observation;
replaying the same captured event cannot supply another key. A sequence gap or
out-of-order observation cannot join digits across lost callbacks. Invalid
batches discard the prefix, and unmatched keys retain only a suffix that is a
prefix of the configured sequence.

The prefix and completed confirmation retain the actual duplex incarnation,
including controller revision, credential, ports, consumer and subscription
fences. A delayed callback from an older incarnation is refused. A media change
before movement invalidates the completed confirmation and requires a fresh
sequence; the final physical commit checks the captured confirmation stamp with
the target state already locked. Captures never wait on controller mutation state
while holding connection fences in reverse commit order. Transient metadata
contention cannot lend readiness or permission.

These adapter hooks do not install the public Connect telephone workflow.
Independent production target authority and established lifetime, durable
callback submission/receipt custody and the complete telephone recovery matrix
remain required before telephone replacement can be exposed or G6-041 can close.

## Telephone allocation and submission custody

The Store's typed `TelephoneReplacementRead` is a short current-authority
interval, not a signed native target or a readiness proof. Host configuration
selects a route credential and the already frozen telephone policy. The
credential must currently belong to the verified Endpoint's independent route
owner, permit `sip_dial`, and permit the intended endpoint owner and retained
recipient. The original operator and source/retained physical credentials keep
their separate checks. A wrong route identity, changed policy, revoked Endpoint,
expired credential or insufficient recipient ceiling refuses the phase.

The merged interval includes the route owner's identity fence and expires within
five seconds or an earlier backing expiry. It must be dropped after the bounded
control/IO action, before idle answer waits or metadata recording. A writer cannot
pass the held interval, and a new reader cannot nest behind an already held
writer. The route principal and logical target member remain separate facts.

`begin_telephone_replacement_allocation` records one possible dormant allocation
before invoking Core. The trusted capture supplies the actual reserved Core
binding observation and that route's planned Call-ID. The Store compares the
captured binding with the immutable expectation; the runtime must obtain these
fields from Core and the SIP context, not manufacture them from the plan.
Confirm the exact capture before `begin_telephone_replacement_submission`
can run. Its one journaled attempt binds that same Call-ID before any possible
call. Record each observation against the original reservation and phase. These
typed telephone APIs do not construct a `PeerAuthorityGuard` or a native
target descriptor.

An opaque attempt owns metadata only, so the runtime can retain it while dropping
its authority interval. Lost results can mark the exact phase unknown. Repeating
that observation is idempotent; neither another phase attempt nor generic worker
custody is granted. A later exact receipt can record historical knowledge after
cancellation or revocation, without restoring the root state or granting future
IO. A different Call-ID conflicts with the immutable recorded capture. Restart
retains the original phase attempts and correlation; an old runtime's capture is
not accepted by its successor.

This Store custody layer does not itself send SIP, establish media, observe DTMF
or install the public telephone workflow. Connecting actual submission to a
bounded current grant, releasing that grant before answer waits, adopting the
independent established target and completing the full telephone failure/restart
matrix remain required work.

## Current permission at actual INVITE writes

The SIP `SipOriginateContext` and outbound INVITE builder retain an optional
`ClientRequestWriteAuthority` policy. It reaches the existing transaction egress
boundary before publication, including each retransmission, candidate and
401/407 or session-timer retry. The callback receives the immutable actual request,
transaction and prepared route plus the exact send future. A refusal never falls
back to an unprotected INVITE. The policy owns metadata between writes and must
acquire current permission anew, retaining the interval through bounded IO and
releasing it before retry timers or answer waits. The policy also states how long
the call may ring. That time is written as the one `Expires` header before the
request is signed. Generated non-2xx ACKs complete
the existing transaction on its retained route; they do not pass through the
application's INVITE submission policy or count as a new call attempt. A completed
policy refusal before the exact IO future is polled is zero-wire. A lost observer
or an error after IO begins remains uncertain and retains cleanup ownership.
A verified late 487 must be ACKed on the exact retained transaction route before
terminal delivery. Its exact-attempt delivery fact can settle cleanup independently
of the immutable earlier transport-failure outcome; a 200 to CANCEL alone cannot.

`telephone_replacement_submission_write_read` provides a distinct Store interval
for an exact already begun telephone submission attempt. It rechecks current
source, retained route, operator, independent route credential, Endpoint and
policy, then requires the exact durable start attempt, effect, descriptor and
Call-ID correlation in submitting state. Allocation alone, a foreign correlation,
recorded submission, uncertainty, cancellation or a successor runtime cannot
lend this interval. The host must also match the actual request Call-ID and
provisioned destination before polling IO. This API does not install the host
bridge or authorize an idle answer wait.

## Canonical host telephone submission

`Service::install_telephone_replacement_adapter` registers the server-owned SIP
adapter on the canonical Core before the first physical native intake. The host
supplies verified route credentials, frozen callback policy and SIP originate
options; duplicate installation and installation after intake are refused. The
server owns network construction and coordinator shutdown. The canonical
server's optional `telephone` TOML section supplies this hook before HTTP/native
intake. It is not a public route-creation command.

A public `connection.replace` still names only a verified Endpoint. Its secret
reference selects the installed policy. The route account may differ from the
logical Participant identity: the trusted Store resolver binds that current
account to the verified logical membership and Endpoint. Original operator,
source and retained grants remain independent; native peer credentials are not
copied into the telephone account.

Actual Core allocation produces the binding capture and planned Call-ID. Both
must be durable before a once-only start attempt records that same correlation.
Core retains metadata across ringing. Each distinct control action uses short
current Rust authority and releases it before waiting. The physical write reader
requires the original committed attempt, exact Call-ID and complete current
scope under one immediate guard. Neither engine locks nor a SIP writer can
wait for SQL. Metadata admission can resume on a change signal. Never repeat
Core allocation, start or a physical submission after an uncertain result.
Protocol retransmissions stay within the same SIP transaction and Call-ID.
Reauthorize every actual write independently.

The actual INVITE must match the recorded Call-ID and parsed destination URI,
including its parameters and headers. URI formatting can escape E.164's leading
plus; textual spelling alone is not an identity comparison. Permission is held
through the supplied exact IO future, bounded by both the current interval and
the monotonic preparation deadline. Every IO poll rechecks that deadline. The
interval is released before idle answer waits.
Current route or Endpoint loss, public cancellation and the preparation deadline
cancel the same candidate. The old native route stays active. Unknown submission
remains unknown; replay cannot allocate or dial again. A definite preparation
refusal can settle only the exact unstarted reservation. Once Core preparation
has begun, it cannot be reclassified as an unstarted refusal.

The preparation policy applies only until movement commits. Established
telephone ownership uses the separate lifetime described below. Normal server
composition and the complete failure/restart matrix require their own behavior
evidence before G6-041 closes.

## Telephone media resource provenance

Schema 59 records one telephone resource attempt after the exact SIP activation
receipt is durable. `TelephoneReplacementMediaOrigin` contains that captured
provenance without a permission reader. Its current read combines the original
source/retained/operator scope with the independent route credential, logical
membership, verified Endpoint, frozen policy and exact confirmed Call-ID. It
uses the logical member's accepted Session media; it does not fabricate a signed
native target or inherit the old native offer's selected codec.

The SIP context reports the actual bound audio codec and payload type as
metadata. The host applies current Endpoint/Session acceptance before beginning
resources, then initializes the Core-reserved guarded controller, prepares one
audio stream and mutes it. Its sealed Core resource observation must match the
original binding and generation. The captured stream handles, generation,
revision, codec shape and payload type are recorded once. Metadata retries keep
the same capture; ambiguous preparation cannot start another controller.

Resource preparation grants no programme input/output, private prompt,
confirmation, Participant admission or public ready/completed status. Those
policy hooks remain default denied until their own current and journaled phases
are implemented. The current resource policy grants only its exact initialization,
first stream preparation and initial mute. The temporary Store interval is dropped
before idle waits. Route loss cancels the same candidate and preserves confirmed
resource facts and the Call-ID. Abandoning the host continuation leaves the root
unknown; it asserts no remote absence or failed call and permits no redial.

Resource provenance alone does not authorize the private preparation or final
movement phases below. Each phase has its own actual observation and current
authorization boundary.

## Canonical telephone private preparation

Schema 60 adds `telephone_replacement_phases` for once-only attachment, muted
activation and private readiness. Each phase begins against the exact known
telephone resources, runtime epoch and current complete native scene. Its effect
is recorded before Core runs. Actual Core output is retained before recording
metadata; recording retries cannot run Core again. Unknown outcomes retain the
reservation, and late observations add knowledge without restoring a cancelled
or unknown operation. Snapshot digests cover these phase rows.

The SIP candidate remains a telephone route with independent current account
and recipient permissions. It does not acquire a native peer identity. Real
native controllers use their existing current scene views. Activation records
actual successor controller revisions atomically with its effect. Route pairs
require the receiving credential's named subscription permission and the
applicable physical recipient ceilings.

Private decoder input and local silence require the actual Core preparation
operation and a fresh current read of the confirmed private activation. No
reader remains held while waiting for RTP or digits. Ordinary publication and
receive remain refused for this provisional telephone owner. Decoded private
input never enters the main audience. Successful RTP output alone is not duplex
readiness.

Only opaque events captured by the installed SIP adapter may apply attributed
answer and DTMF observations. Current authority is checked separately when each
event is applied. Capture-time media eligibility, exact route/generation,
sequence and replay checks remain Core responsibilities. Early or incorrect
digits and retransmitted INFO cannot satisfy the configured confirmation.
Private readiness requires actual decoded input, successful output and the
configured confirmation; recording readiness leaves the public operation in
preparation until the separate final movement commits.

## Telephone movement and established lifetime

Schema 61 retains the once-only telephone commit attempt, exact observed Core
movement and complete audience revisions. The actual Core compound operation
retargets the existing logical Participant programme to the verified candidate,
then retires only the selected source connection. A separately authenticated
route account may serve that same logical member only through the sealed
replacement binding. Exact connection and stream selectors retain physical
owner and controller checks. Current packet policy remains mandatory.

Known Core output is retained before metadata writes. Recording and projection
retry metadata only; neither may repeat the switch or dial. Projection creates
the actual SIP connection and its independent telephone lifetime, preserves the
original operation correlation and advances the current stream revisions
atomically. An uncertain outcome retains its single attempt; a late known
capture may add facts without another physical operation. Historical captures
cannot overwrite a later generation or resurrect a retired connection.

The established owner requires the current configured route credential,
verified Endpoint and Device, logical membership epoch, present Session role,
accepted negotiated codec and exact current connection generation. It retains
no native source origin or original operator grant. Native/telephone packet
pairs acquire one complete current interval, require each receiver's named
subscription permission and enforce both physical recipient ceilings. An
Observer role immediately blocks telephone publication.

Established in-dialog INVITE writes require their own short current interval,
exact dialog correlation and configured destination authority. They do not
reuse the preparation cancellation token or deadline. Every physical IO poll
checks the interval and actual SIP liveness. Metadata contention is retried
before adoption; it is not interpreted as target revocation.

After commit, old source credential loss, original operator revocation, late
cancellation and preparation expiry cannot end the new connection. Its own
route loss or physical disconnect ends only that connection. Durable retirement
requires exact actual adapter absence at the captured generation. The completed
operation and retained peer remain intact. Canonical configuration owns the
local SIP listener, explicit RTP range, independent account references and
optional trunk/registration. It installs before either intake, drains after
Core shutdown and retains cleanup ownership on failed startup or server drop.
Mixed selector/role/private-context churn and the full failure/restart matrix
remain open qualification work.


## Telephone restart and receipt recovery

Graceful restart during private preparation preserves actual known resources,
phase captures and once-only attempts while the incomplete root remains unknown.
A completed movement keeps its historical receipt/result after restart; it does
not assert a current physical connection. Current connection observations are
retired or interrupted at a successor generation with readiness/runtime cleared.
When server-owner drop retires authority before cleanup can be recorded, the
exclusive successor uses the existing connection-epoch fence. The old telephone
lifetime remains historical, with no fabricated confirmed cleanup or new owner.

Actual late old-dialog INFO and RTP cannot become attributed confirmation,
restore a preparation or publish programme in the new runtime. Matching public
get/replay retains record, result, revision, known captures and original attempt
IDs without another INVITE. A lost command reply uses that same logical operation
ID even when an actual callback was already submitted. No-answer still resolves
to unknown with the old speaking route intact. These local graceful/drop and
discarded-response cases do not replace the process-kill/provider matrix in G6-047.

## Retained participant selection across endpoint movement

Participant selection retains tenant, Conversation, logical identity,
Participant and membership epoch. It does not pin the replaced endpoint's
physical account. Materialization validates the actual current source principal,
connection, endpoint and receiver permissions, including independent telephone
route authority and both recipient ceilings. Explicit physical connection and
stream selections keep their physical scope.

A named stream exclusion suppresses that source even while Participant intent
is retained. Named reselection clears the guarded media exclusion and restores
actual delivery without dropping the retained logical intent. A signed native
control uses its exact original attempt and complete authority interval;
telephone source lookup cannot lend a different command or route permission.

An established telephone source is selected through its own current SIP
lifetime and actual compound-move capture. It cannot be replaced by the retired
native admission that preceded it. Native target allocation uses the new
device's exact signed command and includes the independent source route owner in
the original merged authority interval. A queued route writer cannot require a
nested reader or a second physical attempt.

A telephone-to-native move retains the original logical member, epoch, Session
and retained connection, advances the replacement generation, and requires actual
native duplex readiness. Until commit, the telephone remains the speaking route.
After commit, current native credentials govern the new route. The old telephone
cleanup flag is settled only after actual SIP absence; historical operation
results do not restore that route or permit redial.


## Ordinary pending native candidates (G6-062)

An explicit public candidate is not a private replacement ticket. The current
Connect continuation admits only the exact ordinary native offer that is still
preparing at generation one, has started its original current-runtime attempt,
and has neither observed runtime nor readiness. Ordinary ready bindings cannot
be claimed through this continuation. The original offer receipt and logical
mutation ID remain reserved.

Before fresh preparation, an immutable Store claim freezes the original offer,
credential/key/device/Endpoint, attempt, effect, runtime epoch, Core Connection
and generation. One attributed retirement effect owns cancellation and cleanup.
The host closes the exact ordinary worker lane and joins its cleanup before
taking the role projection mutex. It records actual absence through both native
adapters and exact original cleanup metadata; that observation grants no media
readiness. A revoked initiator can finish known negative cleanup metadata but
cannot obtain a new ticket.

Only afterwards does the host reacquire current source, retained route and
target authority, freeze the current Participant revision and request a fresh
managed Core preparation with a distinct never-reused Core Connection ID. The
public candidate slot remains retired until the actual managed commit has been
recorded. Its projection atomically transfers the exact claimed slot and offer
mapping to the fresh incarnation. Historical original cleanup uses the frozen
claim rather than the newer mapping; it cannot retire the replacement.

A successor settles a pre-ticket claim only after actual original absence and
exclusive installation ownership. A durable full reservation excludes this
negative-only path. Started uncertainty stays unknown until known cleanup, and
no operator assertion can manufacture replacement completion. No new wire route
is added: the existing connection.replace and native offer continuations retain
their public authority and result rules.

Every managed replacement reservation authorizes the complete scope at Rust
admission and permits at most one fresh check at the commit boundary. Never
wait for authority under a journal or engine lock. On contention before issue,
drop transient guards and await the dependency change or deadline under the
same original. This also applies to a later move from an adopted candidate.

The original ordinary offer remains a separate signed exchange. The fixture
verifies its correlated terminal rejection before expecting the fresh media
answer on the same authenticated physical peer. An old reply cannot be treated
as the new request's answer.

All 142 controlled replacement and 29 native-wire Store checks pass. The current
local installed Node cases also pass both signing algorithms through candidate
adoption and a subsequent generation-three Endpoint move. They verify actual
decoded native audio, current control and key-loss behavior, original-reference
recovery and original helper/server joins and media drains. Current local Node
control, HTTPS and Python native restart/authority regressions pass on the same
source and executables. See docs/evidence/gate-6/native-candidate-production-local.json.
Earlier failures remain in docs/evidence/gate-6/native-candidate-adoption.json.
The complete current Linux matrix, full SDK and Gate 6 acceptance remain
unqualified; publication stays separate.


## Established private primary replacement

The native primary of an established private consultation can use the existing
`connection.replace` intent with its exact private partner as `retained_connid`.
The target completes the ordinary signed allocation and real decoded-media
readiness phases. During preparation and any failed or cancelled target attempt,
the original private route and its restore capability remain current. Pending
private replacement is never authorized through the public continuation path.

The successful atomic Core move creates a successor of the original private
consultation handle. It preserves that consultation ID, private audience,
held-remote treatment, unrelated receiver selections and saved public restore
programs. Only the intended original primary physical connection is translated
to the replacement. The prior exact handle cannot restore or revive a stale
route. Metadata handles retain weak physical owners, not live authority readers.

The Store records the successor's actual physical tuple and its immediate
predecessor operation/capture digest in the existing immutable replacement
observation. It leaves the original consultation selection and audience intact.
Each media and return read resolves this same completed, confirmed lineage and
then applies current credential, signing-key, Device, Endpoint, membership,
role, runtime and recipient checks. A historical capture is not an IO grant.
Repeated replacements must descend from the preceding confirmed owner of this
same original slot; cancelled, stopped, conflicting or foreign-runtime captures
cannot publish a replacement. The private interval retains its earliest
already-observed absolute ceiling; a longer new-device credential does not renew
it, and the retired device's key does not authorize the new owner.

`session.consult.return` continues to name the original consultation record,
the current primary connection and original held remote. It requires fresh
return authority and restores the original saved public programs with the
current primary substitution; the private consultant remains isolated after
return. A missing or denied private context is never converted into public
permission. This implementation transfers the established native **primary**
slot only. Replacing the private consultant/provider or held remote is refused
before movement rather than inventing a different restoration policy.

The focused Store controls use explicitly controlled engine observations;
actual Core decoded PCM and signed server private-replacement/return controls
are separate required behavior evidence. Source changes or typechecks alone do
not qualify Gate 6 continuity or idle-resource requirements.


## Optional original public B receiver

The explicit public-video profile freezes one audio duplex stream, A camera plus
private preview on one sendrecv stream, and a distinct B recvonly stream/MID on
the same original WebRTC peer. Store records the server Intent before the first
target offer; client echo cannot select this class without its actual original
reservation. Private audio/A readiness does not count B. The original final
replacement plan keeps A publication and B reception; private setup uses a local
A-only receive copy.

The separate public acknowledgment uses the original signed `connection.offer`
with `connect-replacement-public-video-ready-v1`, not another physical target or
an HTTP command. It freezes the exact original B binding/cut/public nonce and
native decoder and staging paint counts. The Host retains the whole parsed marker before replay;
Store metadata does not reconstruct a browser decoder lease or compare counts
that were never persisted. No phase or endpoint report alone grants movement.

The source-cut ordinal stays server-owned exact u64 within its original realm;
wire status uses only opaque `source_cut_id`. Actual original OLD drain/seal,
post-F B writer/keyframe/decoder, current source+target authority, atomic same
writer adoption, whole-candidate abort joins and fresh OLD restoration remain
independent required owners/checks. No preparation deadline is renewed. After
actual publication, ordinary current admission and its continuous published
floor/protection own media independently of the expired preparation budget.
See [the closed wire and HTTP status reference](webrtc-public-video.md). This
contract does not assert an implemented/qualified matrix cell.

## What viewers of a moving person see

The people who watch the camera of the person who moves hear and see the new
device from the switch on. Saving the move does not hold either back: a save
that waits delays neither the sound nor the picture. Between the last picture
of the old camera and the first of the new one a viewer keeps the last picture
it decoded. No bound is promised for that time.
