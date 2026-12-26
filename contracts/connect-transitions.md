# Connect live transition contract

Gate 6 target; G6-006. All transitions use the operation contract and current
audience/authority rules. Handoff, consultation and device replacement are
operations on the six nouns, not new primary communication nouns.

## State and readiness

Legal operation states include accepted, preparing, ready, committing, completed,
cancelled, failed, interrupted and unknown. Admission failure returns a typed
error without accepting work. The [v3 chart](../orchestration/connect.yaml)
selects transitions within the contract. Terminal results never regress.

Accepted optional transition payload fields remain part of the original business
digest, preserving nested values, array order and explicit nulls. A changed or
omitted extension under the same logical operation ID conflicts. Known typed
fields retain their published normalization and defaults; extension fields cannot
override them or grant execution authority. The Rust transition request represents
these fields in a separate `payload_extensions` map, bounded to 32 KiB.

Mutations of an existing membership or media topology require its expected
revision. Only one conflicting topology transition can hold its execution lease.
Readiness requires permitted participant/endpoint, negotiated compatible media,
verified ingress and egress readiness, and any configured endpoint confirmation.
SDP generation, a SIP answer, WebRTC signaling state or API acceptance alone is
insufficient. A readiness observation must match the current connection generation.

Before commit, cancellation restores the retained usable route and retires only
prepared resources. At/after commit, cancellation cannot promise rollback; report
the committed result and use a new authorized transition. If actual commit is
uncertain, hold conflicting new actions until reconciliation.

## Consultation

`session.consult` names the retained remote connection, explicit private
participant set and desired hold treatment. Connect prepares the private leg and
context, then switches only the authorized audience. Conversation, main Session
and remote Connection IDs remain stable. A separate provider AI session may be
required; it retains the logical AI Participant identity and receives only the
private projection. Never reuse a provider context that leaks consultation into
the public leg.

Cancel/return restores the earlier authorized speaking relationship. If the
remote hangs up, end or explicitly settle the affected engagement and cancel
pending media. Holding a connection does not fabricate a continuing remote call.
An applied private consultation stays open for its private members, as
`contracts/private-consultation.md` states.

A consultation is `completed` as soon as the private switch is recorded. That says who
is connected to whom, not that somebody has spoken: a muted or silent consultant
is healthy. The consultant's first private sound is a separate recorded fact. A
handoff that names the consultation is refused with `not-ready` until that fact
exists, and accepted afterwards under the same operation ID. A return never needs
it. Nothing that happens after the switch changes the consultation's result. If the
agent or the consultant is lost, the server gives the call back and records that
beside it. Only a server that stops between the switch and its record leaves the
operation `unknown`.

## Participant handoff

`session.handoff` names source and target participants, retained remote connection,
candidate connection if already prepared, expected revision and outgoing
disposition (`leave` or permitted `observe`). The coordinator verifies policy,
target admission and media readiness before committing speaking responsibility.
It changes only the intended role/speaking bindings and reports retained, admitted
and retired connection IDs. A model action request is merely intent.

`role_scope` defaults to `conversation`; require an additional
`expected_conversation_revision` and atomically update the Conversation role
defaults and selected Session's responsibility. Explicit `session` scope changes
only that live engagement. Other active Sessions retain their admitted role
assignments. `conversation` scope makes the outgoing Participant an observer in the
Conversation, so it needs the authority to change roles in `connect-audiences.md`,
"Membership and effective access". Any other caller is refused as `forbidden` and
uses `session` scope, also when it left `role_scope` out. `leave` retires the source's Session
presence, not its Conversation membership or historical access. Ordinary message
arrival advances journal order, not these topology/membership revisions.

`expected_conversation_revision` has to be current until the switch starts. Any
membership change before that, also one of a Participant who has no part in the
handoff, refuses the handoff as `forbidden` and nothing is switched.

A confirmed media switch is recorded where it happened in the order of the
Session, and every later change applies on top of that record: whoever is removed
right after the switch is silent and deaf at once, and an end stops the sound at
once, while their own record follows the handoff. The result of such an end or
leave names the revision after both records, two after the one its caller
expected. If the Conversation has changed
since the switch, or the requester no longer has the authority for its roles, the
handoff completes for this Session only: `conversation_revision` is `null`,
`conversation_roles` is `not_applied` and `conversation_roles_reason` is
`conversation-changed` or `requester-not-manager`.

Both AI-to-human and human-to-AI use the same operation. The outgoing observer
has no automatic access to private streams or historical content. Failed target
admission leaves the existing usable route intact.

## Target-owned native handoff preparation

A target with its own current `connection.offer` and named `session.handoff`
permissions can prepare independently of any caller operation. Its signed native
QUIC `connection.offer` contains exactly
`"handoff_preparation":{"profile":"connect-handoff-preparation-v1"}` and one
duplex audio stream. This marker cannot coexist with `private_consultation` or
carry a client readiness assertion. The actual Core admission is closed and
muted before publication, with the original Session role preserved, including
Observer. Preparation events and Connection metadata are target-only until an
attributed handoff; existing preparation events are never republished.

The public SDK `prepare_handoff_native_audio` consumes the target's physical
client and returns its immutable signed offer record through `policy_record_id`.
That record is a later handoff's `policy_ref`; no caller operation is required to
prepare it. Its signed completed result confirms `prepared_muted: true`, not
decoded duplex readiness, speaking responsibility or provider memory freshness.
Current physical grants remain necessary for media and replay. HTTP offers
remain unsupported. The native coordinator captures the actual closed admission,
decodes and discards isolated input under separate current authority, and sends
neutral local silence through the guarded writer. Its real duplex observation
is independent of the preparation receipt. Generic prepared human/AI takeover
uses that scene-issued capability, optionally consumes the old private audience,
and unmutes only the exact incoming physical Connection in the atomic managed
role/media commit. Initially Observer targets gain a speaking fence only at that
commit. Dropped capabilities, changed physical incarnations and stale queued
prompts cannot supply readiness. Provider-memory and remaining failure/recovery
qualification remain separate.

A later handoff consumes the current actual source audience, with fresh target
IO and independent current authorization. Prior unselected Observers receive
empty programmes and gain no access to the later audience or its physical
metadata. The same applies to anyone else who heard the retained remote, on a
device or by phone, and isn't named in the handoff. Completed operation replay
cannot restore an earlier audience. A phone that a handoff retained can't be put
on hold for a private consultation yet: that is refused as `forbidden`, and the
call goes on. An
unrelated audience commit can invalidate a closed target's old IO proof; its
bounded owner can obtain fresh actual output through the same guarded writer.

## Same-participant endpoint replacement

`connection.replace` targets the current participant's Connection and a provisioned
replacement Endpoint or already prepared candidate Connection. It retains the
Conversation, main Session and Participant; a new Connection is expected. The
original remote connection remains unchanged. Browser/phone is one configuration
of this generic operation.

An endpoint confirmation policy may require a configured sequence of 1–16
attributed DTMF keys after answer and media readiness (for example, `1`), with a
45-second default callback deadline. Separate keypresses assemble only within
the same current media incarnation. Replayed callbacks, missing observations and
digits captured before readiness cannot complete a later sequence. Voicemail,
incorrect/no confirmation, no-answer, cancellation or timeout cannot steal the
speaking route. Client-supplied phone numbers do not bypass endpoint provisioning.
The old route remains until commit; it is then explicitly retired. A late event
from its old generation cannot reactivate it.

## Identity and stream invariants

| Action | Stable | Replaced / updated |
|---|---|---|
| Consultation | Conversation, main Session, remote Connection | Private audience and provider consulting leg |
| Handoff | Conversation, main Session, remote Connection | Active participant responsibility and intended media binding |
| Device replace | Conversation, main Session, Participant, remote Connection | Participant endpoint Connection and its physical streams |
| QUIC migration | All logical objects and Connection | Physical network path only |
| Media reconnect in grace | Conversation, Session, Participant | Lost Connection and physical stream bindings |
| Session end | Conversation and authorized history | Live resources terminate; outcome record emitted |

Logical stream references can retain application continuity through an explicit
replacement mapping; transport stream IDs and RTP bindings are never falsely
reported unchanged. Physical-peer datagram handles are not reused.

## Failures and concurrency

Test before/after each prepare, readiness, commit and retirement boundary:
remote hangup, candidate failure, revocation, lease expiry, worker loss, server
restart, duplicate/reordered callbacks and competing controllers. A state conflict
is not latest-wins. Only current authority can reconcile an unknown external state;
a human attestation is recorded as an attestation, not a remote termination command.


## Current consultation admission boundary

The installed consultation admission recognizes actual native
`ready` routes only through the completed offer, confirmed effect and current
unretired same-generation runtime lifetime. A declared ready row cannot serve
as a retained native route. The private set has at least two unique Participants,
excludes the retained remote, and includes the Participant of an explicit primary
Connection. Initial admission creates no media switch. Once the registered private
candidate has completed its signed muted preparation, exact authenticated replay
can queue one actual private audio audience application and silent remote hold.
The recorded switch completes the consultation. Its exact private preparation is
checked before the switch.
A consultant that is neither a person nor an AI is refused before it, with
`unsupported-consultant`. Once the switch is recorded, the consultation can only
end `completed`. A server stop, the deadline, a cancel, a refused completion and a
lost confirmation don't change that: the consultation is then completed from the
recorded switch. If the talk ends or loses its audio, that and its reason are
recorded separately. The consultation ends `unknown` only when the switch may have
happened and no record says so. A return sent before the completion is recorded
is refused with `not-ready`. Nothing is kept under its operation ID. The
completion moves the Session to its next revision, so the client sends the same
operation ID again with the current revision. A return isn't held back to wait
for the completion, because the revision it carries would be stale afterwards.
The SDKs pass this refusal up to the application unchanged. They don't yet
read the consultation again and repeat the return on its operation notice.

The live Session decides a return. If the record says that the talk is private and
the Session never learned that the switch happened, a return is refused with
`forbidden` for the rest of the call. The private talk goes on, nothing gives the
caller back by mistake, and the call can still be ended.
Current configured provider initialization and authorized
restoration are installed and qualified in the G6-039 completion audit. See
[native consultation](../docs/developer/native-consultation.md).

The current internal native invitation registration pins a fresh candidate's
original private context before allocation. Its exact signed offer negotiates
one duplex audio stream and is muted/quarantined before managed scene admission.
The signed native operation result must confirm the exact private profile, parent
record and `prepared_muted: true` before any private application content starts.
This scoped preparation does not complete the consultation or initialize provider
memory. See the native consultation implementation boundary above.

Schema 49 installs the primary's private original-audience floor before possible
audience IO. Actual Core application confirms only the audience effect. The
consultation completes right after that record. The completion increments the
Session revision once and releases the execution lease. The begin before it bound the exact current
physical scene and the verified private preparation. The pair's audio lasts from the
recorded switch, before this completion. The first decoded private sound is recorded
separately and changes neither the operation nor a revision. See
[private consultation](private-consultation.md#how-long-the-private-audio-lasts). Established media follows current peer/membership authority independently
of the original execution credential; replay still requires current authorization.
AI provider context readiness remains required before an AI consultant is switched in.
Whole-Session provider transcript/context paths require Connection-bound context
after a private candidate has existed, including after restoration. Known applied audience effects survive actual media interruption, and
uncertainty does not authorize replay or remove the private floor.


## Native authorized return

`session.consult.return` is a new logical operation with its own named permission,
Conversation/Session scopes, explicit primary `connid`, `expected_revision` and
payload `{consultation_record_id, retained_connid}`. The referenced record is an
identifier, never a media grant. The caller must be the original operator or
primary owner in the original membership epoch, with current recipient ceilings.
An independent current return credential works after the preparation credential
is revoked. Replay preserves the exact request, including optional payload fields.

The runtime uses the actual original Core audience handle and a fresh bounded
complete native scene. One exact durable plan reserves at most one native attempt.
An uncertain attempt cannot resubmit. Captured actual restoration may be recorded
after command revocation; that receipt grants recording only. It restores surviving
original speaking programs and removes only the primary private floor. The private
candidate stays isolated permanently, including from an older public context with
the same Participant identity. Completion waits for actual native candidate retirement
and updates the Session topology once. Known departure of either the original
primary or remote requires the exact original native lifetime retirement observation;
a retired row alone cannot authorize return. `remote_continuing` is false when either
original Connection is gone. Restoration cannot revive or substitute the primary.
Surviving peers may make independent current subscription decisions afterward;
hold/ACK/restore alone cannot invent a continuing original call.

The return result contains `consultation_record_id`, `retained_connection_ids`,
`admitted_connection_ids` (empty), `retired_connection_ids`, `session_revision`,
`conversation_revision` (null), and `remote_continuing`. It does not change the
Conversation, main Session, original Participant or retained remote identifiers.
The current [G6-039 completion audit](../docs/evidence/gate-6/private-consultation-complete.json)
records invitation/provider and failure/recovery behavior; broader Gate6
profile, journey and acceptance qualification remain their assigned tasks.


Schema52's internal provider initialization has separate single-attempt creation
and export phases. Private JSON is unavailable until a captured actual fresh
provider reference has been recorded and checked against existing public/private
instances. Native AI audience preparation and begin refuse without independent
confirmed initialization and current exact physical sources. Captured delivery/termination records are historical
observations, not current IO grants or remote cleanup commands. The Store contract
and controlled probes are documented in [private provider context](../docs/developer/private-provider-context.md);
actual provider orchestration and its complete behavior evidence remain required.


The server library's private Vapi bridge composes this contract with a fresh
signed private native Connection and a separate owned provider transport. It
records the provider's exact-message conversation acknowledgment before queuing
native audience work, keeps current history policy on ongoing candidate media,
and records actual provider termination separately from native return. This is
not a new wire/HTTP command or a model tool. Stock automatic configuration and
the remaining failure matrix are not qualified by that composition API.

An unsubmitted native preparation now carries an opaque recording-only
`NativeConsultationPreparation`. Settlement rechecks its exact kernel, attempt,
effect and plan digest under a Conversation write fence. Only durable
`started=0`, no applied observation and an unattempted prepared effect can be
cancelled. It releases only the provisional primary floor; the candidate floor
remains. A possible submission cannot be cancelled with this receipt or retried.
Primary publication is suspended while that provisional preparation is unsubmitted,
so its queued speech cannot later be reclassified as public during settlement.

Provider creation and termination remain independent. An abandoned or expired unstarted
native preparation stays open while its provider's owner can report the end. Captured
termination settles it as a no-IO failure; without one it finishes `unknown`, for good.
Recording outages roll back the settlement and retry metadata with the same receipt.
This receipt grants no new media IO, even when the execution credential is gone.

The private PCMU profile also bounds locally queued provider audio to 1280 bytes
and 200 ms from receipt of its earliest fragment. A metadata/authority stall
discards expired complete and partial frames and emits silence while awaiting
fresh speech. Current audience/history authorization is still required for every
actual forwarding interval; queue age is not an authorization substitute.

An installed protected consultation initializer now accepts ordinary public
signed or HTTP `session.consult` admissions. It selects only host-configured AI
peers and application/provider profiles. Caller context authority and the
independent native delegate remain separate; the host cannot substitute owner
authority. Configured jobs are bounded, once-only and owned through shutdown.
Their original handles drain before installation retirement; incomplete drains
retain those handles. No new HTTP/wire command or model tool is introduced.

An authorized configured AI join commits distinct invitation and acceptance
child receipts with their immutable parent binding and events in one journal
append before private physical IO. Require both `session.invite`/management
and independent `session.accept`/recipient authority. The original
consultation command and digest remain unchanged. Only the exact recorded
two-revision delta is recognized for that parent's execution/completion; an
unrelated topology mutation still conflicts. The result reports the resulting
Session revision, including these child mutations. The existing signed native
candidate admission remains mandatory. The configured join profile is voice
with PCMU support; public stock host configuration remains G6-044 integration.

Cancellation during provider initialization does not undo an already submitted
authorized creation/export. Captured late responses record only their exact
observations; a current cancellation forbids the next phase. If no native audience
attempt exists, initialization settles as `cancelled` only when every possible
provider is known closed. Lost creation response and unconfirmed termination
remain `unknown`, including on cancellation/replay; no new creation or export is
authorized. Captured creation/termination recording retries never repeat IO.

The Rust owner binds the consultation's complete original intent, digest,
principal, tenant and runtime to the immutable child revision delta. Enforce
current permission on media use. Never read SQLite, cache SQL query results or
reload the historical operation on a packet path.

Completed private work retains its primary, candidate and held remote against
competing consultation admission while the context is active or uncertain.
Disjoint private receiver sets remain independent. Actual return frees the original
primary/held receiver for new work, without converting the old private candidate
into a public context. Independent returns preserve the other current private
pair's speaking programs and exclusions. Candidate discovery uses only its own
current parent registration and exact native incarnation; another completed
context's old execution credential cannot authorize or obstruct that lookup.


### Explicit video during native replacement

`connection.replace` accepts optional `video: { publications, receivers }`.
Each list contains `{ previous, replacement }` logical stream IDs. Both lists
are required when video is supplied, with 1–32 mappings in total. Previous IDs
must be unique within each list; replacement IDs must be unique across both.
A duplex old stream can appear once in each list, using distinct new ports.

Publications transfer the old camera's mute/pause/hold gates to the exact new
negotiated video source and retarget its existing selected receivers. Receiver
mappings transfer only the old receiver's existing source selection to the
specified new negotiated video sink; any extra input on that new port stays
muted. Resource identities, codecs and generations are validated at preparation
and commit. Current authorization is required again at commit. Missing selected
camera mappings, stale resources or denied authority refuse the compound move;
no separate post-completion video subscribe/unmute is needed for the mapped
routes. Omitting video keeps auxiliary ports quarantined. Data is independent.
Telephone replacement does not accept this native video intent.

These fields describe routing intent, not a keyframe, decoded output, quality
receipt or permission grant. Fresh bootstrap and authenticated media epochs are
separate Gate 6 requirements. Rust, Node, browser and Python movement inputs
carry the same explicit mappings. The HTTP canonical schema describes the wire
shape; endpoint/session media capabilities still constrain actual negotiation.

### Joined termination and loss of authority

Accept explicit Conversation close only with current authority and revision.
Fence new work in the closing scope, end owned Sessions and join the actual
resource releases before publishing closure. Idle expiry additionally requires
an empty Session set. Ending one Session preserves its Conversation. Confirm
the original generations, release evidence, cause and record obligation before
reporting a clean Session end. An unresolved release remains in recovery.

Withdrawal fences the affected participant, assistant, writer or route
immediately. Do not await the next journal append or let a replayed admission
recreate access. Before commit a superseded grant cannot authorize the original
decision. Preserve known release observations under independent recording
authority. On restart rebuild outstanding custody before serving the scope.
A stored acceptance never proves a live attachment or completed cleanup.

## Session membership during negotiation

An accepted appearance can leave before the first confirmed media flow.
A manager can change a live appearance’s Session role while the Session is
negotiating or active. Both requests must name the current epoch and satisfy
their authority and revision guards. The negotiation branches use
`ORCH-SESSION-UPDATE/leave-negotiating` and `ORCH-SESSION-UPDATE/role-negotiating`.
The active branches use `ORCH-SESSION-UPDATE/leave` and `ORCH-SESSION-UPDATE/role`.
Only a correlated applied change can record the update. Neither command
establishes readiness, starts media or transfers a Conversation role.
A priority withdrawal of authority follows its own revocation rule.

Before media start, an authorized manager may prepare a compatible medium
upgrade or codec policy for a negotiating Session. This records the policy
only. Live adapter actions still need an eligible, bound target and a separate
observation. A Session in grace, an outstanding invitation without acceptance
or a closing Session cannot prepare either policy change. The negotiation
rules preserve the exact revision and the same applied-witness requirements
as their active counterparts.

## Consulting after a handoff

The agent who took a call over may ask a colleague in private. The new private
audience takes over the audience of the newest completed `session.handoff` whose
target and retained Connections are exactly the new primary and held remote,
whether that handoff was direct or ended a consultation, and whether its source
left or observes. A consultation that such a handoff ended no longer holds the
retained remote; any other active or uncertain consultation still does. An
observer hears nothing of the private audience and hears the public call again
after its return.

An agent who received the call through a consulted handoff may pass it on. A
private invitation is spent only for the Connection to which a completed handoff
gave the call when it ended that very consultation. Until then it still refuses
every handoff by that Connection, and a consultation that no completed handoff
ended still holds its remote.

That agent becomes public at the confirmed commit of the handoff, for presence,
key tones and device changes too. Accepting or preparing the handoff changes
nothing, and while its commit is unknown the agent stays private.

A handoff closes the audience of the previous one only while that audience is
still the public one. Once a consultation has taken the audience over, the
consultation's own end or return accounts for it, and the next handoff neither
closes it again nor names it as its predecessor. Everyone who could hear in it
and has no part in the new audience is excluded from the new one.

An accepted consultation that is refused before its private audience is
submitted ends as `failed` with a problem code. Missing the short scheduling
interval gives `preflight-timeout`. An attempt that may have been submitted stays
`unknown`, and an original whose private Connection is not ready stays `accepted`.
