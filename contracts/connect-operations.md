# Connect logical operations and external effects

Gate 6 target, G6-007. The durable installation uses the runtime and journal
rules below. A transport envelope and a logical mutation have distinct identities.

The native server may also generate a stable operation ID for materializing an
already committed Participant receive intent. Its internal `stream.reconcile`
record retains the explicit subscription record ID, exact plan, original native
source and one-attempt effect custody. It is not a wire command or another
subscription grant. Existing current-authorized operation status and cancellation
apply. Captured native outcomes retry durable recording without repeating Core
or retaining old authorization readers; unknown outcomes are never resubmitted.

Authorized `operation.get` status and durable transition admission replies include
`record_id`, the journal's stable record identifier for that operation. Native
control status replies expose the same identifier. It is distinct from the
caller-owned `operation_id`; it conveys no permission or completion by itself.
The initial signed native control `operation.updated` also includes the original
`command_type` and `expected_revision`, matching the current-authorized
`operation.get` journal projection. Native `message.send` retains an explicit
null `expected_revision`. Its completed `core_queue_admission` result proves
local admission; recipient writes and application consumption need separate
observations.
For `connection.replace`, current-authorized `operation.get` also returns
`native_replacement_prepared`: a boolean derived from the unique original
`native-replacement-prepare` effect being confirmed at attempt one without
compensation. The `preparing` state and revision alone include reservation and
in-flight preparation. Clients observe this fact before submitting a signed
target allocation; it grants no allocation authority, bindings or media
readiness. Allocation revalidates current authority and immediately refuses an
absent or unrecorded original capture, without retaining a reader while waiting
for the preparation worker. Full effect details are not exposed on this wire
projection.

For an explicitly recorded public video B replacement, the specialized current
`operation.get` projection may additionally carry
`webrtc_video_receive_reservation` (original closed Intent) and
`webrtc_public_video_phase` (closed original phase). A phase requires that same
Intent, record and logical operation; matching native binding, cut, nonces and
current authorization are enforced by the runtime. Generic status does not
expose these optional fields. They confer no media grant. A known stopped
native completion has no Activated phase. Completed replay never repairs missing
Activated after publication. Before B has a real negotiated binding, cleanup is
an internal terminal marker and status invents no binding/Phase. See
[original public video](webrtc-public-video.md).

A handoff target may reference its own signed native offer record as `policy_ref`
only while that physical peer's current named handoff policy permits the route.

Current-authorized status and transition replies also retain the optional
durable `problem` object. A definitive native handoff refusal before any native
attempt records `failed`, an attributable bounded reason and no media effect or
success result. Repeating that intent returns the same refusal. This path cannot
settle prepared or possibly submitted native work; uncertainty retains its
original custody and requires reconciliation. Temporary missing decoded audio
readiness is not classified as a definitive policy refusal.

## Admission and identity

A mutating command has a caller-generated stable `operation_id`. One namespace
spans all verbs, owners and transports for the installation epoch, tenant and
authenticated stable principal. Verify current access on every request. Credential
rotation preserves identity. Caller-supplied actor and tenant fields confer no rights.

The service validates and normalizes the typed command, then hashes its canonical
business intent (type, resource IDs, expected revision and payload). Transport
ID/timestamp/signature and credentials are excluded. The canonical byte form is
UTF-8 [JSON Canonicalization Scheme](https://www.rfc-editor.org/rfc/rfc8785);
duplicate keys and nonfinite numbers are
invalid. The server computes the authoritative digest. After authorization,
matching identity and digest return the original receipt or applicable status.
Changed intent conflicts even after completion, uncertainty, eviction or restart.

A durable admission receipt binds operation ID, state, resource scope and
status reference. It proves local acceptance only. Commit local changes,
receipts, audience and intended effects together before dispatch. Authorize
query, replay, cancel and reconcile under current grants before disclosing
existence or results. A stored receipt cannot restore revoked access.
The same holds for a new command: whether the caller may give it (its
permission, its membership, the recipients its credential reaches and the
connections it names) is decided before any refusal that depends on the state of
the call. A caller without that right is answered `forbidden` and never
`conflict`, on every transport. A caller with it is told of a waiting operation
as `conflict` on every transport, and of a stale revision as `conflict` over
HTTP. The signed protocol compares the revision at admission, where every
refusal is `forbidden`, so there such a caller learns less and never more.

## Effects of an operation

`effects` of an operation record lists what the operation attempted outside the
server, in the order the attempts began: empty until something was sent, then one
entry per attempt with its saved state (`submitting`, `confirmed`, `failed`,
`unknown`). A retried attempt adds an entry; the record keeps the first and the
latest 63. The list is the same in the reply that ended the operation, in a later
status read and after a restart. A retired operation shows none. One gap: a
device replacement that was dispatched and not yet answered shows no entry in a
live read; its entry appears with the answer and in every stored read.

An entry's `id` is stable for the installation and names nothing: it cannot be
turned into a key or a neighbour's id without the installation's secret.
`correlation_key` is the operation's record ID. An entry never carries a provider
reference (a SIP Call-ID, a number, an address, an account) or an idempotency key.

`provider` is one of this closed list and nothing else:

| `provider` | Attempt |
| --- | --- |
| `native-offer` | the signal of a `connection.offer` |
| `native-replacement-prepare` | the preparation of a `connection.replace` in records written before the Session owned them |
| `native-replacement-commit` | the switch of a `connection.replace` |
| `native-handoff` | the switch of a `session.handoff` |
| `native-consultation` | the switch of a `session.consult` or `session.consult.return` |
| `native-stream` | a change to a connection's streams: update, end, subscribe, unsubscribe, reconcile, capabilities, data and key tones |
| `native-session-end` | the release of a `session.end` |
| `telephone` | a telephone call placed or changed for the operation |
| `assistant` | a call to an assistant provider |
| `transcription` | a call to a transcription provider |

## Signed transport retry

Each wire retry has a fresh envelope `id` and current `ts`/signature while retaining
the same `operation_id` and business intent. The signature covers all present
envelope fields except signature itself, including operation ID and revision.
Signature replay protection rejects reused/stale signed envelopes independently
of operation deduplication. The client first queries the accepted operation after
uncertain transport failure rather than generating a new mutation ID.

## Allowed transitions

| From | To |
|---|---|
| accepted | preparing, cancelled, failed, interrupted |
| preparing | ready, committing, cancelled, failed, interrupted, unknown |
| ready | committing, cancelled, failed, interrupted |
| committing | completed, failed, interrupted, unknown |
| interrupted | preparing (proven safe), completed, cancelled, failed, unknown |
| unknown | same terminal state only |
| completed / cancelled / failed | same terminal state only |

`failed` requires known failure. A cancellation or deadline after a possible submission leaves the
operation open while its exact confirmation can still arrive. When none can arrive it finishes as
`unknown`. That finish is final: a later observation is evidence and does not change the state.
A dial that the server itself ended frees what it held at once. It is `failed` only if the far
end's refusal was received or an answer was recorded; otherwise it is `unknown`. This is not the
release of a call lost in a restart.
Retain conflicting reservations across interruption and uncertainty until safe reconciliation or
an [early release](#reservations-of-an-unknown-operation). Cancel and reconcile have independent
mutation IDs. Neither rewrites the target operation's intent or digest.

A backup is another copy of the installation, and the original may still be running.
A copy never submits, cancels or ends an effect that another copy accepted. An
effect still queued in the backup becomes `unknown` in the copy and releases its
reservation there, because the copy never submitted it. An effect already submitted
in the backup keeps its reservation until a provider read shows that it ended, or,
where no read exists, until an attested release. A provider read is allowed because
it changes nothing at the provider.

The original and its copies share one provider account. Only the installation that
holds the account may search for incoming calls, register for them, or adopt one. A new
installation holds it. A backup, a restore and a plain copy do not. They refuse an
incoming call as temporarily unavailable before anything is stored or anyone is
invited, and never end it. An operator can record in a stopped copy that it takes over,
stating that the original is stopped for good. Nothing else, no timeout included,
transfers the account. The copy then takes calls that ring from that moment. It may
also end a call that another copy accepted, once per provider read that starts after the
end was requested and finds the call live. The read counts for ten seconds. The copy
still never submits what another copy queued.

## External effects

Record each effect's provider correlation key, submission attempt, known state,
idempotency capability and observations. If submission may have reached an
external service, do not blindly resubmit after a crash. Query provider state
where supported; otherwise require an attributed reconciliation decision.
Final observations are monotonic and deduplicated; reused provider IDs with
changed content conflict. No exactly-once guarantee is claimed across providers.

The local revision/lease and current policy fence commits. Provider calls and
media graph changes are outside the database transaction. Compensation is an
explicit new action with observations; reverting a row is not compensation.
Worker leases use fencing generations; an expired worker cannot retire or
reactivate a connection after a newer operation commits.

## Retention

Operation receipts and digest tombstones remain at least as long as any referenced
external effect can be retried/reconciled. Default full operation records are
retained with the Conversation; a configured 30-day post-close receipt window is
the minimum advertised retry window. Expiry and explicit purge preserve
the scoped digest tombstone. Authorized exact replay returns gone after result
expiry. Changed intent still conflicts. Only explicit installation reinitialization
can create a new namespace. Preserve live effects and evidence across rotation.

## Current shared receipt boundary

Ordinary control receipts are immutable journal facts with typed origin,
frozen recipient IDs and original actor membership epoch.
A message acknowledgement includes a local-mutation receipt and exact status
reference. Completion proves local acceptance. Recipient and provider delivery
are separate observations. Refusal before admission needs no append. A promised
failure receipt for an admitted mutation records the definitive failure without
fabricating success. Roll back the whole append on a known infrastructure abort.
Task receipts retain task/grant origin and remain private to that facade.
[Earlier control receipt evidence](../docs/developer/control-receipts.md)
covers its recorded scope only. Production integration remains open.

## Operation notices

The server may send the operation's owner an `operation.updated` frame that
answers no request. It has no `in_reply_to`, and its payload holds only
`operation_id`, `state` and `revision`. The payload and envelope must identify
the same operation. A notice follows a committed journal fact for any of
these changes.

- The operation reached `ready`, `committing`, `completed`, `failed` or
  `cancelled`.
- The operation reached `unknown`. Wake both readiness and completion
  waiters to read the original again. If the authorized read still reports
  `unknown`, keep waiting within the original budget. Attributed reconciliation
  can add evidence; a finished `unknown` keeps its state. Do not repeat the effect.
  Only an [early release](#reservations-of-an-unknown-operation) frees a reservation here.
- The original replacement preparation became observable or a pre-cut keyframe
  was recorded. The state and revision can stay unchanged. Read the authorized
  preparation or video fact again before acting on the notice.

A notice is a hint for the owner's connected peers. It proves no result.
When the people of a Session or their roles change, the server checks the reader's
right to this operation again before it sends the notice. A reader who keeps that
right gets the notice, and the connection and its media stay as they are.
Arm the wait before reading the generation and current-authorized `operation.get`.
Recheck the generation before sleeping. Read again on change, reconnect or loss.
A dropped or coalesced hint must leave a detectable wake, force resync or
disconnect the affected waiter. Bound the wait by actual leases, authorization
expiry and request deadlines. On expiry perform only a permitted final read
or return uncertainty. No periodic status reads or retry ticks. A local wait
timeout never cancels a durable operation.

**The agent is back with the remote.** When a private consultation loses somebody,
the server gives the call back and nobody asked for it. The agent's own clients then
get one more kind of `operation.updated` without `in_reply_to`. It names the original
consult operation, carries its `record_id`, and adds this object to the payload.

- `consultation.state` is `returning`.
- `consultation.connection_id` is the agent's connection that hears the remote again.
- `consultation.remote_continuing` says whether the remote is still connected.

It settles nothing: the consult operation keeps its state and revision, and no waiter
wakes. Show it to the person at once, because the remote may hear their next word.
Only the agent's own identity gets it, and only with `session.consult` or a permission
to read the Session. Nobody else learns of the private consultation. It may arrive
again when the remote has come or gone since. Nothing orders its arrival against the
restored audio. If no client of the agent was connected, the first one that comes back
gets it. A client that did not get it learns the same from the Session's streams and from
the consult operation.

**A refused journal write.** The server keeps the original and its selected
result when the installation writer refuses to record a settled offer or end.

- If another connection holds the database, wait for its release.
- For any other storage fault, wait for a newer commit. A read that succeeds
  does not prove that writes work again.
- Each deadline still ahead earns one attempt: the offer's expiry, and the
  deadline of a `connection.end` that waits for this record.
- After the last deadline the result is uncertain. Only a newer commit, an
  orderly shutdown or the next start-up can settle it. There is no timed retry.
- No signed connection command waits for such a save. After a few immediate
  attempts it is answered with its open operation, normally `committing`,
  without a result. The connection is free for everything but another control:
  messages, reads, invitations and media go on. This holds for
  `connection.update`, `stream.subscribe`, `stream.unsubscribe`,
  `capability.advertise` and `connection.end`. The caller reads the original
  operation, or repeats the command under the same operation ID. Neither applies
  the change again.
- `committing` promises nothing. No other member sees the change, and no right
  follows from it, until the result is saved.
- A connection has at most one such result. Another control on it is refused
  with `conflict` until the result is saved, and leaves no record. Renewing the
  sign-in of the connection is refused with `authority-busy`. Each such refusal
  earns the waiting result one more attempt, so the caller can repeat. The one
  exception is `connection.end`: it ends the media at once, and its own result is
  saved after the earlier one.
- Somebody else's change of the audience applies to the media at once. Its stream
  revision is counted after the revision of the waiting result.
- An orderly shutdown that cannot save such a result reports failure.
- A `connection.end` whose release is not confirmed at its deadline answers
  `reconciliation-required`. The caller reads the original operation again.
  The end itself is never repeated.

**The one timed repeat.** The owner approved one exception on December 22, 2026:
the signed `connection.ready` that carries `receiver_video_release` for a
published replacement. [Decision 018, VC-D04](../docs/decisions/018-orchestration-handoff-and-file-contracts.md)
and CO-R046 require recovery when that notice is lost. The server can send it at
most six times within five seconds, as the
[public video contract](webrtc-public-video.md) states. It stops when the
receiver's signed `handoff.received` is verified, or when the operation, route,
credential or peer loses authority. A receiver that did not negotiate
`connect/publication-receipt/1` cannot confirm, so only the count and time limits
apply to it. No other notice, readiness message or status read may use this
exception.

**Asking a carrier about a phone call.** The owner approved a second exception
on December 24, 2026. Some carriers, such as Twilio, agree to no SIP session
interval, so a phone that vanished would stay unnoticed. For a connected phone
call at such a carrier, Connect may ask the carrier about every 15 minutes
whether the call still exists. It asks with one SIP refresh inside that call,
from that call's own timer. The answers 408 and 481 end the call. After no answer
Connect asks once more, some minutes later, and a second silence ends the call.
Any other answer leaves it running. A refusal such as 491 or 503 waits for the
next question, about 15 minutes later. Asking stops when the call ends. It writes
nothing unless the call ends. Silence on the audio path is no reason to ask or to
end. No other check may use this exception.

## Runtime ownership and journal checkpoints

These requirements govern every durable transaction, including work entered
through a library, worker or adapter. Earlier schema descriptions in profile
documents record implementation history. They confer no extra write allowance.
The ephemeral installation has no restart guarantee.

**Ownership.** [YAML v3](../orchestration/connect.yaml) is the sole source of
executable transition rules. Rust owns live aggregates, original and attempt
indexes, grants, delivery reservations, capacity and deadlines. Read live state
from those owners. SQLite is used only for the journal. Journal reads support
recovery, history, catch-up and exact verification of a cold or uncertain
original. No SQLite query-result cache or packet-path SQL is permitted.

**One atomic append.** One ordered installation writer executes one batched
`INSERT` into `durable_journal_facts` and, for addressed facts only, one batched
`INSERT` into `durable_journal_deliveries` for all recipients. Two data writes
maximum, including trigger work. No other SQLite writes, mutable projections,
secondary ledgers, link updates or per-recipient statements. A direct response
alone needs no delivery row. Bind each delivery to the exact sequence, recipient,
epoch where applicable and authorized projection. Include original references,
attribution, typed version, actor, revision and sufficient replay evidence at
insertion. Each subject has an unambiguous kind and key. A decision that links
an existing fact records the link on the new fact. Never edit the predecessor.

**Commit boundary.** Commit related facts known and authorized together in one
batch. Refuse the whole batch on overflow or validation failure. Failure of
either insert rolls back both. Grouped jobs wait for the outer commit. Publish
the corresponding Rust change and issue a receipt only after confirmed commit.
A lost acknowledgement blocks conflicting work until the exact original, phases
and audience are verified. An unresolved commit cannot justify another effect.

**Separate checkpoints.** A local decision can finish in its original batch.
Record acceptance separately when the caller can observe an unissued queue
entry before execution becomes eligible. Persist each exact attempt before
crossing the physical boundary. Combine admission and issue only when already
authorized for immediate dispatch with no separately promised queue interval.
After dispatch, append the correlated outcome or uncertainty. A later observed
release or resolution has its own evidence. Batch each child once when it shares
its parent's boundary. Duplicate observations and exact replays add no writes.
No network or media work runs inside the journal transaction.

**Disposition.** Validate the actual adapter witness against the original,
attempt, generation, scope and selected v3 outcome before committing success.
Keep refusal, applied and unknown paths distinct. A known observation can be
recorded after withdrawal under recording-only authority. It cannot authorize
execution, release an uncertain sibling attempt or revive a retired route.
Cancel and reconcile receipts preserve `target_operation_id`, `state_at_decision`,
disposition and any evidence ID. Their own status reference uses the recorded
decision scope. Authorize before returning an already-settled refusal. Never
fall back to a different target owner after denial or an absent match. A provider request already under way at a cancellation may finish within its own limit, at most five seconds.

**Authority.** Authorize at admission. Reserve bounded capacity for work and
promised deliveries. Stamp affected grants, epochs, expiries and revisions.
Permit at most one fresh precommit check per decision at the final group boundary.
Order the check with withdrawal and protect it through commit. An earlier
savepoint cannot authorize a later commit. Immediately fence affected work and
queued delivery on revocation. A genuine withdrawal stays fenced through storage
failure. Acknowledge durable withdrawal only on commit. Only a proven rollback
of a tentative restriction permits restoring independently revalidated current
authority. Never revive retired grants. Every later physical use, disclosure
or distinct decision still requires its own current authority and deadline. A call's membership facts draw on the same journal and receipt limits as every other write: a new invitation, a role change, an upgrade and a renegotiation are refused `capacity-exceeded` before they are saved when their room is missing, and an invitation reserves the room for its answers, its departures and its end, which are never refused for room. A device move or handoff admitted at a nearly full journal may pass the limit by the rows of its one confirmation fact; new calls, messages and tasks are refused from then on. Lifecycle facts (joined, started, left) are counted and never refused; they are bounded by admitted device attaches.

**Recovery.** Verify installation epoch, exclusive ownership and supported
versions. Rebuild from retained journal facts in installation sequence, or
from a verified recovery image plus its complete suffix. Validate subject
dispatch, original and attempt links, terminal uniqueness, complete batches,
recipient sets and epoch bindings. Rebuild authority state, held capacity,
deadlines, receipt indexes, outstanding effects and delivery progress before
serving affected work. Fail closed on incomplete or divergent evidence. Retain
original protection after eviction. Historical facts cannot restore a live
grant, socket or proof of physical readiness.

**Private custody.** An immutable private fact binds the original operation,
scope, content digest and protected reference. Stage required private bytes
under separate access controls outside SQLite before committing that reference.
Preserve integrity, authorized recovery, backup and erasure obligations for
each referenced object. Never copy secrets, raw tones, SDP or credentials into
general intent, result, event or diagnostic bodies. Reject missing or mismatched
evidence. A dangling staged object cannot authorize work or prove publication.

**Evidence.** For each tested path record scope, Sessions, recipients, append
count, data reads and writes, controls, changed rows, trigger invocations and
body statements, SQLite VM steps and elapsed time. Report per append and for
the whole request. Include failed attempts, rollback, lost acknowledgements,
revocation and restart. Count protected object IO separately.

### Private library receipts and retirement

An operation admitted by the library without a public source or Conversation
journal address has no delivery audience. Keep its original binary ID, tenant,
principal, command, digest, revision and any reserved capacity in the Rust
operation owner. Persist immutable admission, attempted effects and outcomes
as private journal facts. A private receipt never authorizes a physical action,
proves a Session membership or projects an event. A scoped operation cannot
use this path to omit its source, delivery or closure requirements.

A closed period and the eligible time cutoff are both required to retire a
completed private receipt. Unsettled, interrupted, ambiguous, pinned or
retryable work stays recoverable. For one owner a bounded list of eligible
answers shares one authenticated retirement fact. Replay verifies each
original and its outcome before removing access to any answer. Preserve the
original ID and digest after restart. Identical retries return gone, while
changed intent conflicts. Account for payloads in the proof. Retirement
removes access to the answer and does not claim physical erasure.

## Ringing time of outgoing calls

Every initial SIP INVITE carries exactly one `Expires` header. This holds for a
device move to a phone, a first call from an invitation, a consultation call and
a Session's own SIP leg. The value is the smaller of the time left to the
operation's deadline and 180 seconds. The 180 seconds are a working default,
defined once as `LONGEST_RING` in `crates/connect-store/src/ringing.rs`.

The number is fixed before the first INVITE is sent, and that INVITE states it
unchanged. For a first call and a consultation call it is fixed when the call is
recorded. If the preparation takes time, the phone's limit can therefore end a
little after the server's own deadline. A retry after a 401, 407 or 422 states the
seconds still left and does not start again. A UDP repeat is byte for byte the
same request, so its value does not count down.

The value is for the case where the server dies while the phone rings: a phone
that follows RFC 3261 then ends the ringing by itself. While the server runs, its
own deadline and CANCEL still apply. **Known gap:** `Expires` does not end a call
that was answered. If the server dies after the answer, nothing hangs that call up.

## Reservations of an unknown operation

Three things may free a reservation earlier, while the operation stays `unknown`: the
captured closure of the exact original leg, once the server has read a clear live
topology; a named person's custody release, when the server has itself checked the
facts that make it safe; or the server's own release of an unanswered telephone dial,
described below. Only one of these frees a reservation here. None of them changes the
outcome, so waiters keep waiting.

- A closure frees the claim of a consultation whose media switch was never submitted and
  that finished before its provider's end was known.
  The topology is then the one before it, and what it left behind is its own provider
  or telephone leg. The end of another leg, a deadline or a restart is no evidence.
- A submitted switch keeps its reservation. The end of a leg does not show who controls
  the call.
- A release applies to one claim, which is a record and its generation. It never frees
  the claim of a movement that began later.
- The custody release is not available for these reservations yet.
- The server itself may end the custody of an `unknown` telephone dial of an ended runtime
  when the journal records no answer, the ring limit its INVITE carried has passed with
  twice the SIP transaction timeout, and the dial was made by this copy of the
  installation. No answer to a dial is acknowledged before it is recorded. The server
  records the release as its own decision, sends nothing and leaves the outcome `unknown`.
  It frees the connection slot and the hold of that dial, and never the Session claim of a
  submitted media switch. A dial with a recorded answer, without a recorded ring limit or
  from another copy needs a named person. This holds for a telephone dial only. For a
  consultation, handoff or return, a deadline or a restart is still no evidence.
  This rule is off for a trunk until that trunk has been checked for it.

### A committed change that cannot be shown

A Session change can commit while the live roster that shows it never reaches
its readers. Before the answer, end every presence that the new roster would
have ended or narrowed. Grant nothing that only the new roster would have
given. Everybody else keeps established audio. Without a roster to compare,
or when the Session itself has ended, everybody in the Session loses presence.

When nobody can say whether the change committed, treat it as committed for
taking a right away and as not committed for giving one. No later roster
restores a presence ended in this way. That person returns only through a fresh
Conversation membership, or after a restart has recovered the Session from the
journal. Ordinary contention cannot lead here: a busy writer refuses the change
before it commits, and that refusal is a proven rollback.
