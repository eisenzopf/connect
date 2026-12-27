# Settling a telephone call lost in a restart

**Status: built on this branch, for review with its code.** A person can release a
first call, a consultation leg and a move to a phone. The server never does so by
itself. "Today" means the code at `254097687`. This document does not change
[telephone-restart-replies.md](telephone-restart-replies.md).

Revised after both validators' reviews. Both accept the approach at `5954409ac`, with
seven additions that are now in this text. Parts marked
**[waits for Jonathan]** depended on a question that Jonathan answered on 2026-12-23.

## Problem

A server dies after it may have sent an INVITE. At start-up the call becomes
`unknown`. Nothing in the running server can ever move it on, so what it
reserved stays reserved for good. This blocks ALIGN-029.

A call that was already **connected** when the server died is stuck in the same
way. Its operation correctly reads `completed`, but its slot and its provider
release are held after every restart, and only the runtime that dialled may
retire it. The adversarial review showed this with a test for a consultation leg.
A busy server loses one slot for each connected call, so this is the larger case.

In this document a **lost call** is one whose INVITE may have left, that was
never retired, and that belongs to an earlier runtime. Its outcome may be
`unknown` or `completed`. Every rule below about releasing keys on that, never on
the outcome.

## Proposal in short

Two facts have been treated as one. Keep them apart:

1. **Custody:** what this installation still reserves for the call.
2. **Outcome:** what happened to the call at the far end.

An authorised, attributed decision can end custody. The outcome stays exactly as
it was, `unknown` or `completed`, and the record says who released it and why.
Rule D7 stands: nothing changes a recorded `unknown` outcome, a release least of all.
No SIP reply can do any of this.

## What a lost call holds today

It is more than "one journal slot":

| Kind of call | Held after every restart |
| --- | --- |
| Device move to a phone | In the in-memory `CapacityLedger`: one journal unit plus the terminal reserve (one more, plus one per recipient), and one receipt unit |
| First call, consultation leg | One **connection** slot, counted until `sip.retired` is set ([reservation.rs](../../crates/connect-store/src/transitions/private_execution/sip/reservation.rs)). The `session_unknown` fence refuses any other first phone call or consultation call in that Session. A provider release named `sip:{record}` is also restored, which keeps the Session from ending and its conversation from closing |
| Session SIP leg | An `uncertain` leg. Only in the older `RunningServer`, not under `connect serve` |

**The installation's connection limit runs out first.** The connection slot counts
against `limits.connections`, which covers the whole installation and is 64 by
default. `connection.prepare`, a first phone call and a consultation by phone all
check it. So at the default, 64 lost dials stop those three for everyone, and
restarts do not help. The review found no such check on offers admitted by the
Session owner, so this does not say that every browser call is refused.

The Session effects come next: one crash can leave a Session that can neither
dial again nor end.

The test `a_lost_dial_keeps_its_connection_slot_and_its_session_after_every_restart`
shows this for a **first call** in the Store, over two restarts. It reopens the
installation, it does not kill a server process. It checks the condition that
stops a Session's end, not the whole end. The tests in
`session_runtime/replace/custody/tests.rs` show it for a move.

A move to a phone may also hold a second provider release,
`sip-replacement:{record}`, sealed in the release journal
([releases.rs](../../crates/connect-store/src/runtime_membership/releases.rs)).
Only the older Store path opens one. The test
`a_released_move_gives_its_units_back_once_and_stays_unknown_after_two_more_starts`
shows that an unknown move of the Session runtime holds none after a restart. A
completed one opens none by reading. Tests must still show whether a consultation's
parent command stays open and keeps its own reservation, which I could not settle by
reading.

A journal unit is a promise of room for a closing event. Settling writes that
event, so the promise is spent on it and any unused remainder returns.

## Who may settle, and on what evidence

| Evidence | Who supplies it | May end custody | May change the outcome |
| --- | --- | --- | --- |
| Person's attestation | A current credential with the rights below | **Yes** | **No.** It is stored as an attestation |
| Provider record, for example a carrier's call record | An adapter that made an authenticated read and matched exactly one call to this attempt | **Yes** | **No** today. Rule D7 would have to change first |
| Local absence: the process that dialled is gone | The server itself, never a caller | Required for every release. Enough alone for unanswered calls only, see the end | No |
| Any SIP message | Nobody | No | No |

There is no authenticated call-record adapter for a plain SIP trunk today. The
type leaves room for one, but this change does not build it. Until then every
such call keeps the outcome `unknown`. That is the truth.

`completed` is never allowed. No media from the dead process can be revived.

**Rights, both already defined:**

- The original owner, through `operation.reconcile` with its own mutation ID, on
  an attestation carried by the same request (see the wire gap below).
- A protected backend principal with `operation.cleanup` and `session_get`, in
  the same tenant, within its audience and recipient ceilings, as
  [operations.md](operations.md) describes. It is not exposed on HTTP or to model
  tools.

**Wire gap.** Four things stood in a person's way before this branch:

- `operation.reconcile` must name `completed`, `cancelled` or `failed`. It cannot
  ask for "release only".
- It must name evidence that already exists, but only tests call
  `record_transition_evidence`. Nothing on a running server can record any.
- The backend cleanup methods are also called only by tests, and both paths
  refuse telephone calls outright.

- It carries no revision. `OperationAction::Reconcile` has only the operation,
  the target, the outcome and the evidence, so a stale decision cannot be noticed.

There is one new outcome, `unresolved`: the recorded outcome stays as it is and
only custody ends. With it, and only with it, the request carries an object
`release` instead of an `evidence_id`:

| Field in `release` | Meaning |
| --- | --- |
| `expected_revision` | The target's revision that the person read |
| `attestation` | The bounded text of the claim |
| `without_ring_limit` | Optional. The person knows that the dial had no ring limit, see condition 4 |

The server creates the evidence ID
and commits attestation and decision in the same append, naming the credential
for both. Such a request needs `operation.reconcile` **and** `operation.observe`,
because recording evidence needs the latter today. A body can carry an
attestation for `unresolved` only, never provider or local evidence. One person
may do both steps, because no contract asks for two.

The text has the same bounds as a cancel reason: 1 to 512 bytes, no control
characters. It is a claim by the named credential. It is never delivered to other
participants, whose notice says only that custody was released. The digest of the
request covers the target, the expected revision, the outcome **and the text**. The
same ID with another text is a conflict.

The receipt gets a disposition of its own, `custody_released`. An SDK that does
not know the value must report it as unrecognised, never as completed or failed.
This needs the operations contract, the HTTP and wire schemas, all three SDKs and
their WIRE and SDK rows. It does not wait for Jonathan: calls with an answer need
a person under every answer but one.

**A person must be able to see which call is lost.** Today a lost connected call
reads `completed` like any other, and the refusal that stops a Session from ending
names no operation. So:

- The operation gets an optional `custody` value, `held` or `released`, present only
  for a lost call. It appears wherever the operation can be read today, under the
  same current read right. It is a projection of the journal, not a new row.
- The refusal at a Session end names the operations that hold it, but only those
  the caller may read at that moment. For any others it says only that something is
  held, without a count, a phone number or an ID.
- It is part of the wire change and comes with it.

Rights are checked first, and again when the decision is written. A withdrawn
credential, another tenant and an unknown target all get the same refusal, so it
does not reveal whether the call exists. Only a caller who passes that check can
learn that a revision is stale or that it is too early. A caller that types
`provider_status` as its evidence source for one of these calls is refused, because
only an adapter can create that evidence.

**Conditions the server checks for every release:**

1. The call's effect was sent and the call is neither retired nor released. Its
   revision is the one the decision names.
2. It belongs to an earlier runtime epoch, and this process owns the installation.
   A call of the current runtime is always refused.
3. The recorded start of the dial is at least the ring limit plus 2 × 64*T1 ago
   (180 s + 32 s + 32 s by default). The phone counts `Expires` from the INVITE it
   receives, which may be the retry after a 401 or 407, so one 64*T1 covers that
   retry and one covers delivery. After this an unanswered phone **should** no
   longer be ringing. It is not certain: RFC 3261 section 13.3.1 says a phone
   SHOULD answer 487 when `Expires` runs out, and a gateway may ignore it. The
   clock is checked when someone asks. There is no timer. An earlier request is
   refused with the time from which it can succeed.
4. Each dial stores which ring limit its INVITE carried, or that it carried none.
   No INVITE carries one today, so every existing lost call is in the second group.
   The server never releases such a call by itself. A person's request is refused
   until it says so in a field of its own, `without_ring_limit: true`, because the
   server cannot check free text. The earliest time is then counted from the
   recorded start with today's limit, and the receipt keeps the field. The same
   field on a call that has a limit is refused.

**What these conditions do not prove.**

- *That the old process is gone.* It should be, but owning the installation does
  not show it. The lock goes with the owner, not with the process:
  `RunningCanonicalServer::drop` retires the installation first and leaves the SIP
  drain to a spawned task, and a normal shutdown goes on to retire it even if the
  telephone drain failed. A server reopened in the same process can therefore
  meet an old stack that still holds a call. A release then lets one call more
  than the limit exist for a while. It cannot disturb the old call: the release
  sends nothing, touches no media and has no handle to the old stack. A test
  covers this case.
- *That the far end stopped or hung up.* A call answered just before the crash may
  still be up at the carrier.
- *That the clock is right.* The start is wall-clock time. A clock set forward
  allows an early release.

That is why these conditions never change the outcome, and the decision must say
so in its text.

## Why a forged late SIP reply can never count

Anyone who saw the INVITE can copy its From tag and Call-ID, and can forge a UDP
source address. A valid tag therefore shows that a sender saw the INVITE, not
that the callee sent the reply. A restart also loses the retained transaction
route that `device-replacement.md` requires before a late 487 may settle cleanup.

The protection is in the structure, not in a check that could be forgotten:

- The settle function takes a closed evidence type with two constructors: one
  needs an authenticated credential, the other an adapter's authenticated read.
  Neither accepts a SIP message, a tag, a Call-ID or a source address.
- The late-reply code gets no handle that can write a decision. Its chart rows
  assign no state.
- A model check asserts that no `effect.residual:*` event changes
  `Operation.effect` or `Capacity.hold`.
- A server test sends a perfect forged 180, 200, 487 and 200 to BYE for an
  unknown call. The operation, its revision and its reservations must not move.

A person may of course look at a phone or a trunk console before attesting. The
record then names that person, not the reply.

The late-reply list must keep its entry when custody ends. Ending a call that
still rings stays useful, and the outcome is still `unknown`.

## How the slot comes back

Yes, it can be separate from the outcome. `ORCH-OPERATION/capacity-release`
already takes `unknown` to `absent` without touching `Operation.effect`. It is
not enough alone, for two reasons:

- It checks only `correlated`. The rule about who may release would live in
  hand-written Rust.
- The hold returns at the next start, for a different reason in each kind:
  - **Device move:** `recovery/chart.rs` sends every unfinished move through the
    chart, and `restart-unknown-kept` holds it again.
  - **First call and consultation leg:** these do not go through the chart at a
    restart. The slot, the fence and the provider release are rebuilt because the
    signed journal has no retirement for the call.

### Chart changes

The compatibility rule for the chart is that each release keeps every earlier row
unchanged and only adds. So no row is edited. A row that must change is kept in the
history, listed as `history_only`, and replaced by a new row under a new event name.

- New value `Capacity.hold = released`. No row leaves it.
- New row `ORCH-OPERATION/custody-release`, on `custody.release`, from
  `Operation.effect` in {`unknown`, `applied`} with `Capacity.hold = unknown`. Guards:
  `correlated`, `currentAuthority`, `lostCall` (new: effect sent, never retired,
  earlier runtime), `ringingOver` (new, conditions 3 and 4) and `attributedEvidence`
  (new). It assigns `released` and emits
  `journal.recordCustodyRelease`. `Operation.effect` is not assigned.
- New row `ORCH-OPERATION/restart-connected`, on `operation.restart:connected`, from
  `Operation.effect = applied` with `Capacity.hold = absent`. An ordinary finished
  operation is in the same state, so the row has the guard `lostCall`: effect sent,
  never retired or released, earlier runtime. It assigns `Capacity.hold = unknown`
  and emits nothing. The twin `restart-connected-released` keeps `released`.
  The caller is named below.
- **No row changes an outcome yet.** A reviewed rule (D7) says that no row leaves the
  terminal `unknown`, and a test pins it. A provider record would need two rows that
  do. They would be dead code today, and the validators confirm that D7 stands. An
  adapter would need its own reviewed change to D7. If one comes: one authenticated
  provider record, once, `failed` or `cancelled` only, and the slot is not returned
  a second time.
- New row `ORCH-OPERATION/restart-unknown-released`, on
  `operation.restart:unknown`, from `Operation.effect = unknown` with
  `Capacity.hold = released`. It keeps both values and emits nothing. **Without it
  the server could not start:** no row would match, the refusal becomes
  `RejectedRecord`, and all close-outs share one transaction. Recovery passes
  `released` from the journal into the chart and reads "no hold" from the result.
- `capacity-release-known`, on `capacity.release:known`, replaces `capacity-release`
  and does not accept `Capacity.hold = unknown`. The old row needs
  only `correlated`, which would be a way round the new guards. The ledger's
  production callers release only holds that are `held` or `inFlight`: an unknown
  finish keeps its hold, and a finished move is never finished again. Unit tests
  that released an unknown hold now show that it is refused.
- `capacity-live-started` replaces `capacity-live` in the same way. Otherwise
  `unknown`, `live`, `absent` would be a second way round. No production code calls
  it today; one unit test does.
- A model check covers paths of **any length**: the only step out of an `unknown`
  hold is `custody-release`, and `released` has no step out.

**Who fires the restart rows.** Recovery of operations reads only unfinished ones,
so a completed call never gets there. The callers are:

| Kind | Caller at start-up | Row |
| --- | --- | --- |
| Move, still `unknown` | `recovery/chart.rs`, with `released` from the movement journal | `restart-unknown-kept` or `restart-unknown-released` |
| First call and leg, `unknown` or connected | The end of the start-up fold of the signed telephone journal, `Replay::install` in `private_execution.rs`, once every record is read. For each call that was sent, is not retired and has an earlier runtime, it asks `connect-call-settlement`, which runs the generated step | All four restart rows |
| Move, completed | Nobody. A finished move gave its ledger units back and opens no provider release, so it holds nothing. Holding it again would take room that was never held | None |

The fold already rebuilds what a call holds. It now does so on the row's answer and
no longer because a retirement is missing. It is in memory, writes nothing and sends
nothing. A refused step stops the start with the record's ID, as recovery does today.

The old `operation.reconcile` row stays retired. The previous chart goes to
`orchestration/history/` with an entry in `v3-changes.md`.

### What is stored

One journal append per decision, in one transaction with its deliveries. It
names the original, attempt, Call-ID, decision ID, person, evidence, the expected
revision, `state_at_decision` and the resulting custody. There is no new table, trigger or cache, and no read of
SQLite: the live owner already has the facts. After the commit, memory drops the
reservation and the Session fence, and the provider release last. They sit behind
separate locks. For a moment too much may be held, never too little.

- **Move:** one decision fact in the Session journal, the same kind that records a
  cancel of a move, with an optional `release` part. A decision without it keeps its
  old bytes. It names the exact dial: Call-ID, start and runtime. The start reads all
  decisions first, checks each release against its dial and the rule, and then asks
  the chart with `released`. A release that does not fit its dial stops the start.
  This replaces the new observation in the movement journal that earlier versions of
  this design proposed: a second entry would have said the same thing twice. The
  original stays `unknown`. No ring limit is recorded for a move, so each release
  needs `without_ring_limit`.
- **First call and consultation leg:** a new signed action, `Release`, beside
  `Retire`. It sets a **separate `released` mark** and changes neither the outcome
  nor `retired`. `Retire` cannot be reused: it turns `unknown` into `failed`, and it
  is refused for an earlier runtime.

  | Reads the `released` mark | Does not |
  | --- | --- |
  | `occupied`, `releases`, `session_unknown`, and every check that a call is live or usable | `spent`, which means "something was sent". It must stay true, or a consultation above the leg could be cancelled as `cancelled_before_commit` although an INVITE left |

  After `Release`, `sip_step` accepts only `Cancel`. The slot counter moves on the
  first of retired or released, and never again. The action for a provider record
  (`Settle` in earlier versions of this design) is added with its adapter, under the
  rule above. A released call therefore does not count as finished.
  **Other people must see the phone leave.** After a restart a connected call still
  reads as connected, because the connection looks only at `retired`. After
  `Release` its connection reads as ended, `connection_revision` rises once, and the
  release's own notice carries that revision. A `Cancel` after it does not raise it
  again. The notice says that custody was released, not that the phone hung up.
- **Session SIP leg:** not covered, because `connect serve` does not run it.

A repeated decision with the same ID returns the same receipt. A different
decision on a released call is refused. A crash before the commit changes
nothing; after it, restart shows the release.

### Where the code goes

The decision and its evidence type go in a small new crate,
`connect-call-settlement`, which depends on `connect-orchestration` and calls the
generated `step`. It has no SQLite and no SIP types. It is a crate because both
the Session runtime (moves) and the Store's signed telephone journal (first calls
and legs) need the same rule, and neither may depend on the other. It brings no new registry crate. The layering
list and the runtime's closure rule each gain its name.
The two journal formats stay with their present owners. The service joins them.
Nothing here touches the media path or a live call: condition 2 excludes every
call of the current process.

## What the contracts already settle

| Point | Source |
| --- | --- |
| What is held can end by an attributed decision of current authority. The outcome `unknown` cannot (rule D7). The line in `connect-operations.md` that allows more is being corrected, and nothing here relies on it | `connect-transitions.md`, Failures and concurrency; `connect-operations.md`, External effects |
| An attestation is recorded as an attestation. It cannot manufacture a remote ending | `connect-transitions.md`; `operations.md` |
| Provider state where supported, otherwise an attributed decision | `connect-operations.md`, External effects |
| Reservations stay until that decision, across restarts, and nothing is redialled | `connect-operations.md`; `device-replacement.md`, restart section |
| A late SIP result counts only on the exact retained route | `device-replacement.md` |
| The decision has its own ID and never rewrites the original | `connect-operations.md` |

**So a release by an authorised person needs no new decision.** Three texts need
an addition, not a reversal: `device-replacement.md` ("keeps its reserved
capacity, also after further restarts") gains "until an attributed release", and
`initial-telephone-admission.md`, which says operator assertions cannot assert
cleanup, must say that such a release ends local custody and proves nothing
about the far end. `operations.md` says reconcile needs "an existing attributed
`evidence_id`" and "A body cannot create evidence". It gains the one exception
above, for an attestation with `unresolved`.

## Decided by Jonathan on 2026-12-23: yes, for unanswered calls only

The rule that follows from it is in
[The server frees the space of an unanswered lost call](telephone-unanswered-release.md).
The rest of this section is the question as it was put.

**May the server also release custody by itself, without a person, for a lost call
with no recorded answer, once conditions 1 to 3 hold?** The contracts say no
today.

- *For:* what is reserved belongs to a dead process. A crash with a thousand
  dials would otherwise need a thousand decisions, and each affected Session
  stays blocked until someone acts.
- *Against:* the connection limit also bounds how many calls the trunk carries.
  Someone who can crash the server and can dial would get fresh slots each time,
  with nobody approving it.

**Recommended: yes, for unanswered calls only.** The wait makes a live call
unlikely there. A call with a recorded answer, or one that was connected, is the
one most likely still up, so it needs a person. The alternative for those is a
longest call time that Jonathan sets. The server would check when something needs
the room: a new dial, a Session end or a start-up. No timer. Each release is
recorded as the server's own, the outcome stays as it is, and a count of them is
visible to the operator. Calls without a ring limit still need a person.

**It stays off even after a yes until one test passes.** "No recorded answer" is
safe only if the answer is stored before the ACK leaves. Otherwise a crash between
the two leaves a live call that looks unanswered. If the ACK never left, the phone
gives up by itself after about 32 seconds. The test stops the server between the 200
and the commit and shows which is true. I have not checked it. A release by a person
does not depend on it.

The chart rows, the journal record, the restart rule and the forgery protection
are the same either way, so building can start with them. So is the wire
addition: under the recommended answer and under "no", answered calls need a
person, so it belongs in the first version. The answer decides only whether the
row also accepts local absence alone, and for which calls. The texts that say
"retain until reconciliation" would need Jonathan's agreement to change.

## Tests, written first

1. Lose the server during a dial **and during a connected call**, for each of the
   three covered kinds. Show what stays held, in counts, and that the Session
   cannot dial or end. Fill the connection limit with lost calls: a new phone call
   and `connection.prepare` are refused in other Sessions too. After the change,
   release and show both are admitted. The dial case for a first call exists.
2. Release. Counts return exactly to those before the dial, and the Session can
   dial and end. The operation still reads `unknown` or `completed`, with the
   attributed release beside it.
3. Restart twice more. The server starts, nothing is held again and no second
   event appears.
4. Refused, with nothing changed: another tenant, a withdrawn credential, no
   right, only `operation.reconcile` without `operation.observe`, a stale revision, a
   call of the current process, too early, a typed `provider_status`, a request for
   `completed`, a text that is empty, too long or has control characters. The
   first three read the same as a target that does not exist.
5. The forged replies above, before and after a release.
6. The same decision twice, the same ID with another text, and two different
   decisions at once. The slot returns once.
7. A released leg that is still `unknown`, then a cancel of the consultation above
   it, in the same runtime and after a restart. It never reads
   `cancelled_before_commit`.
8. A lost call is visible: `custody` reads `held`, then `released`. A caller who may
   not read the operation gets a Session end refusal that names nothing. An ordinary
   completed call shows no custody, also after a restart.
9. The server is reopened in one process while the test keeps the old SIP stack
   draining a call on purpose. A release does not end or disturb that call.
10. 1,000 lost calls: one append per release, and no change to an established
    call's audio.
11. A crash just before and just after the commit.
12. A connected phone in a Session with other people is lost and released. They see
    it leave, its revision rises once, and a later cancel does not raise it again.
13. A completed move: the ledger's counts are the same before the crash, after each of
    two restarts and after a release.
14. A dial with no stored ring limit: refused without the field, accepted with it. A
    dial with a limit: refused with the field.

Each guard is removed once in a scratch copy to show that a test fails.

## Settled in review

The independent validator answered the first version's questions:

1. An attestation never changes the outcome. `failed` requires known failure.
2. A released record does **not** count as finished for retention. A provider
   record could still arrive once an adapter exists. Keeping the row costs storage, not call
   capacity. Retention is left out of this change.
3. `unresolved` is the wire addition, not a new command.
4. One person may attest and decide. Both are recorded.
