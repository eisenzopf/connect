# Addendum: three more holds that a person may release

**Status: kinds 1 and 2 and the release of this server's own SIP leg are built, with the
conditions below, and wait for review. Kind 3 and browser moves are text only.** Keeping Core's own answer to each switch comes first, and is separate
work. It settles most of these holds, so kind 3 is built only if enough are left. This
page extends
[telephone-unknown-settlement.md](telephone-unknown-settlement.md). What it says about
code comes from reading only: this branch, and PR 24 at `4cb52bf5` for restored
copies.

## The shared part

All three use the rule that already exists. A person with current rights states what
they know. The server ends what it holds and nothing else. The recorded outcome stays,
nothing is sent, and one journal append records who, why and when, with the
disposition `custody_released`. Rights are checked before anything is disclosed and
again at the commit. The same ID returns the same receipt.

What differs is what is held, what the server must read first, and what the person
must state.

| Hold | What is kept | The server reads first | The person states |
| --- | --- | --- | --- |
| 1. A SIP leg that another copy accepted | The Conversation's place for one call | That another copy accepted it | The original server is stopped, or no longer has the call |
| 2. A route call, `uncertain`, no provider ID, from another copy | The same | The same, and that there is no provider ID | The same |
| 3. A handoff, consultation or return that ended `unknown` | The lock on the Session and both connections | The live topology, and that no switch is running | They accept the topology the server shows as the one to go on from |

## 1 and 2: calls a restored copy holds

A backup opened as a new copy also holds calls that the original server accepted.

**The clock proves nothing here.** For a call lost in a restart, the server that
dialled is gone, so ringing can be counted from the recorded dial. The original of a
restored copy may still be running. It can be on the call, or dial it later. So:

- The request must carry a statement in a field of its own, `original_stopped: true`:
  the original server is stopped or no longer has the call. Free text cannot stand in
  for it, because the server cannot check text. Without it the release is refused. The
  receipt repeats it.
- Where an operator already ran `connect provider-takeover` for this copy, the record
  stands in for the field. No order has to be compared: every backup and restore clears
  the record, so one that is valid for this copy is newer than every call the copy
  brought with it. The signed decision says that the takeover was used.
- `call_over` is a statement of its own: the call has ended, or its phone can no longer
  ring. A stopped server says nothing about that, because the carrier or the provider can
  keep the call up. It is always needed, and a takeover never stands in for it.
- The ring limit is not used, and `without_ring_limit` is refused for these calls.

**"Another copy" has one definition**: the shared function of PR 24, which compares
copy ID, file number and owner. The release calls it in one place. Copying a file or
restoring it in place can make an installation disown its own calls, so when that
function cannot tell, the release is refused and says why. The file number alone is
never enough. A call that names no copy has a way out: the person repeats the request
with `accepted_by_unknown: true`, which says that `original_stopped` speaks for every
server that may have accepted it. A takeover does not stand in for that. This is a second,
explicit case beside "an earlier runtime dialled", not a wider version of it. A leg
that this copy itself left `uncertain` after a crash is not covered here.

**Where it is written.** Both kinds are rows in the telephone journal and not
`operations` records, so `operation.reconcile` cannot name them. They need a request
that names the leg or the call: `sip_release` and `call_release`, with a `release`
object of their own (`attestation`, `original_stopped`, `call_over`,
`accepted_by_unknown`). It has no
`expected_revision`, because these rows show none, and an uncertain call can only become
settled, which the same check refuses. They need `operation.reconcile` and
`operation.observe`, and the right to end this exact call. The decision is
one more signed change in that journal. It sets the `released` mark that PR 24 adds,
which already gives the Conversation's place back. The mark then has two causes, so
the change must say which: never sent by this copy, or released by a person.

A release never lets this copy dial or hang up the call. A later provider report may
still be recorded and does not hold the Conversation again.

## 3: a handoff that ended `unknown`

The next handoff in the Session is refused until the lock goes
([fences.rs](../../crates/connect-store/src/transitions/handoff_control/fences.rs),
`advance`). Where the closure of the original leg is confirmed, other work frees the
lock. This is only for the case in which no confirmation ever comes. Today it lasts
until the Session ends.

**The danger is two owners.** If a media switch still runs when the lock goes, it can
finish after a newer handoff. The lock has a generation, but that guards only the
journal: Core compares participant and audience revisions and never sees it. So the
server checks these itself, and a person cannot attest them:

1. **The switch of this attempt has ended.** See the next section.
2. **The Session owner and Core show the same clear state.** The owner alone is not
   enough: Core can commit a switch, report `EffectPossible` and still clean up well.
   The owner then names agent 1 while the customer hears agent 2. So the server also
   reads Core's own participant revision, roles, audience operation and connections. If
   anything differs, if a controller is missing or if there are two, the release is
   refused. Ending the Session then stays the only way out.
3. **The person saw that state.** The request names the topology revision and the
   controlling participant. If either has changed, the release is refused as stale.

Both states are read in one turn, under the same role lock that the next handoff takes,
and once more at the commit.

### Which lock is released

The lock is one exact claim: a record **and** a generation. The release marks that claim
as used. The operation stays `unknown`, so the mark and not the state is what lets the
next handoff take the following generation. Without it, a second release, or the work
that frees the lock on a confirmed closure, could free the lock of a newer handoff.
Whichever of the two comes first uses the claim, and the other finds nothing to free.
`InitialFences` keeps older holds of its own. It honours the same mark.

### Who may see the picture

The state shows who controls the call and who hears whom. A caller on hold must not
learn that during a private consultation. So seeing it, and getting the answers "stale"
and "still private", needs current rights to **both** sides of the call. Everyone else
gets the same `forbidden` as for an operation that does not exist, before anything is
read. The receipt with the revision and controller follows the same rule.

### How the server knows that the switch has ended

It cannot show this today. For handoffs most of it exists.

| What the server has for the record, attempt and effect | Meaning | Answer |
| --- | --- | --- |
| An entry in the registry of started handoffs ([effects.rs](../../crates/connect-service/src/orchestration_owner/effects.rs), `run_original`) | The call into Core has not returned, or its result is not settled | Refused |
| No entry, and nothing else | It ended, or this process never ran it. The two look the same | Refused |
| A new fact: settled as uncertain, cleanup not confirmed | Something of the switch may remain | Refused |
| A new fact: settled as uncertain, cleanup confirmed | Nothing of the switch still runs. **It may have happened**, which is why check 2 reads Core | May go on |
| The attempt belongs to an earlier runtime | See below | Only when its Core is gone |

The new fact is written in memory when an uncertain attempt settles. It is bound to
all three IDs and carries `cleanup_confirmed`, which
[managed_final.rs](../../crates/connect-service/src/canonical_handoff/managed_final.rs)
knows already and only logs. It goes away with the release or the Session, so it is
bounded by the unknown handoffs that this process still holds. It is live state and is
never written to disk. An attempt whose begin could not be confirmed returns no
attempt to settle, so it gets no fact and stays refused in this process.

**Consultations and returns have neither the registry nor the fact.** They record
`uncertain` without them (`canonical_consultation.rs`,
`canonical_consultation_return.rs`). They stay refused for as long as the process that
ran them lives. After a restart they follow the rule for an earlier runtime. Adding the
fact there is separate work, and only worth it if such holds turn out to be common.

**After a restart** no process has the fact. The attempt names its runtime. Two cases:

- *A new process.* Core's media graph, its connections and its private routes went with
  the old one, and the installation lock keeps a second process out. Everyone
  reconnects with new offers. The topology is the last one that the journal committed.
- *A server reopened inside one process.* The installation is given up even when a drain
  has failed, and before any drain when a running server is dropped. The old media can
  still carry sound on the old connections, so an agent could still hear a customer whom
  the new server has given to someone else. That the old Core object is gone does not
  prove otherwise: each media graph is a task of its own, holds no reference to Core,
  and ends only when its last handle goes. Therefore each Core gets one **token**, made
  before it can carry any sound, with a copy inside every media task and every running
  switch. The process keeps a weak reference to the token of each earlier Core of the
  same installation. An attempt of an earlier runtime may be released only when no such
  token is alive. This needs no timer and nothing on disk.

The release for a phone move, already on this branch, does not need this. It applies
only to moves of an earlier runtime, and gives back room in the journal. It frees no
lock, so it lets nobody take over a call.

### What the server does today when the owner and Core disagree

Nothing puts them right. From reading `canonical_handoff.rs`: after `EffectPossible` the
attempt is recorded as uncertain and a debug line is written. The lock stays, so no other
handoff can start. The Session owner keeps the old roles, and Core keeps whatever it
committed, until the Session ends. A release must not hide this, so it refuses. Bringing
the two together is a fault of its own and not part of this work.

### What the person states and what changes

**The person states** that they accept the shown topology as the one to go on from. The
receipt repeats its revision and controller. The release changes no role, route or
permission, and does not say whether the handoff happened. If the wrong person is in
control, the next handoff puts that right.

**Audio is not touched.** The release only lets go of the lock. People keep hearing
exactly what they heard before.

A handoff has an `operations` record, so `operation.reconcile` with `unresolved` fits.
It needs one more object in `release`, for the topology.

A consultation needs one rule more. Its lock also protects the private talk. The
release must not make anything public that was private: if the shown topology is still
private, only a return or an end of the consultation may follow, not a new handoff.
The Store enforces this today; see the chart change below.

## A move between two browsers that ended `unknown`

It keeps `r` journal units, plus one unit and one receipt while its first cancel is still
possible (`capacity.rs`), and nothing else. No route frees them. That follows the
contract as written, "do not release reservations until attributed reconciliation", but
the server offers no such reconciliation for a move, so in effect they stay for good. It
was so before this work.

*What is left once Core's own answer is kept:* the server died after the switch may have
started and before its result was recorded; a panic inside the switch; and a result that
the Store refused for good or that a stopping server could not record.

*Proposal.* A person frees it with the request that already exists, `operation.reconcile`
with `unresolved` and `release`, but only for a move of an **ended runtime**. Its media,
connections and offers ended with that process, and there is no phone that can still
ring, so no time has to pass. `without_ring_limit` is refused, because there was no
dial. The outcome stays `unknown`, the decision is the same journal entry, and the units
come back once.

*What proves that the runtime ended.* There is no waiting time, so this proof is the only
protection. It does not rest on a comparison of times or numbers:

1. One runtime at a time owns the installation. It holds an exclusive kernel lock on the
   lock file, and its database writer lives under that lock
   ([installation_ownership.rs](../../crates/connect-store/src/installation_ownership.rs)).
   A second start is refused with `installation-busy` until the last user of the lock is
   gone, also inside one process. So an old writer cannot record a result later.
2. The moves that may be released are listed once, from the journal, during the start
   and before the first request. This runtime has written none of them. A move that this
   runtime begins never enters the list, whatever happens to it.
3. As a second check, each effect row names the epoch of the runtime that wrote it, and
   the release is refused if that is the current one. Epochs are only compared for being
   equal. They start from the wall clock, so a smaller one can be the later one.

What the lock does not prove is that a media task of the old Core has stopped when a
server is reopened inside one process. That is harmless here, because this release gives
back journal room and never a role, a route or a lock.

*What frees the units while the old runtime is still alive.* Nothing a person can ask
for, and this is on purpose, since the list above cannot hold such a move:

| What happened in the running server | Until when the units stay |
| --- | --- |
| A panic inside the switch | The next start. The move is then on the list. |
| The Store refused the result for good | The next start. The journal still shows the move as open, so the start closes it as `unknown` and lists it. |
| A stopping server could not record the result | The next start, in the same way. |

Until then the Session is held too, and it ends by the ordinary route. The cost is the
few units of that one move, not the tenant's whole room. If running servers turn out to
collect such moves, the answer is Core's own report of the ended switch (the token
above) and not a person's word.

*Proposed chart row.*

| | |
| --- | --- |
| Row | `ORCH-OPERATION/custody-release-move` |
| Event | `custody.release:move` |
| From, to | `unknown` to `unknown`, custody held to released |
| Guards | `correlated`, `currentAuthority`, `endedRuntime`, `noDial`, `attributedEvidence` |
| `endedRuntime` | The start of this runtime found the move in the journal, and the move's effect names another runtime. |
| `noDial` | No telephone dial is recorded for the move. A move with a dial takes the row for calls, with its ring limit. |

It also needs a contract sentence, and in the journal entry a second form that names the
move's own effect in place of a dial. No code is written for this section.

## A SIP leg of this server's own that a crash left uncertain

**Nothing freed it before this change.** Checked by reading:

- The settlement after a restart sets the leg to `uncertain` if it was being dialled or
  ended, and to `failed` if it was connected (`Change::Interrupted` in
  [sip_legs/journal.rs](../../crates/connect-store/src/sip_legs/journal.rs)). An
  `uncertain` leg blocks its Conversation. A later report can only settle it through a
  connection that the process itself made, and that is gone.
- [Acting on a late reply](telephone-restart-replies.md) would send a CANCEL or a BYE. It
  doesn't settle a record, and it covers a leg only in a server that runs such legs.
- The proposal for vanished phones watches connected calls of the running server. It
  makes no statement about a call whose process is gone.
- `sip_release` refused it, because this server accepted it itself.

`connect serve` never dials such a leg, so it can only come from an older installation or
from the assistant task command (`vapi_task`), which runs the older server.

*The rule for lost first calls, on the request that exists (approved by both validators,
built).* A person releases it with `sip_release` when all of this holds:

1. **The runtime ended.** The start found the leg in the journal, before the first
   request. The lock and the list are the same proof as for a browser move. A leg that
   became uncertain in the running process is refused, because its connection can still
   report the end. In code: this process has claimed no work of the leg.
2. **The phone stopped ringing.** The leg has the time of its dial and no ring limit, so
   180 seconds and twice SIP's 32 seconds must have passed since then.
3. **The person says so.** `call_over: true`, since only the person can judge whether
   somebody was connected before the crash, `attestation` as now, and a new field
   `without_ring_limit: true`. `original_stopped` is refused here, since there is no other
   server.
4. **This is not a restored copy**, or it took over. That is the same check as for first
   calls and moves. It shows that the original is off, and not that the leg was never
   answered.

The leg stays `uncertain`, nothing is sent, and a phone that was answered before the
crash stays the stated gap. The decision goes in the same journal entry, with the reason
"ended runtime" in place of the copy. When it is read back, the same rule runs again at
the recorded time. The chart needs no new row: it is
`custody-release`, as for a first call.

*A route call of this server's own* needs no rule when it has a provider ID, because a
read settles it. `connect serve` has no reader for these older calls, though, so there it
stays held. Without a provider ID the same proposal fits, but its ring limit belongs to
the provider and is not known here. I would leave route calls out until one is seen.

*Not covered on purpose:* a leg or call still `pending` in this server's own journal
under `connect serve`. It was never sent, so the start can end it as `cancelled` without a
person. That is a change to the restart settlement and not a release.

## First calls and phone moves on a restored copy

Both are released for a lost call of an earlier runtime. A backup that is opened
elsewhere is a later runtime too, while the original may still have the phone. So a
restored copy refuses the release until an operator runs `connect provider-takeover`,
which says that the original is stopped. No new field is stored for this, because every
backup and restore clears that record. A decision taken before the backup stays valid in
the copy. The limit: a copy that runs beside its original on purpose can't release its
own lost calls either, unless it takes over.

**Why this is enough for a person's release, without a mark of the copy that dialled.**
Before the takeover every such release is refused, so a running original can't lose a
call to its copy. The takeover says that the original is stopped, and it is newer than
every call the copy brought with it. What stays open is whether the carrier still has the
call. The person answers that, as for a call lost in an ordinary crash, and the guide
tells them that the original may have connected it after the backup.

**It is not enough for a release by the server itself.** The original may have recorded an
answer after the backup, and the copy can't see it. So the automatic release needs the
mark: each dial records the copy that made it, and only a dial of this very copy can
qualify, whether it took over or not
([rule](telephone-unanswered-release.md)).

## What must change in the rules

- The chart gets a release row for each: from an unknown hold to a released one, with
  the facts above as guards, and restart rows that keep it released.
- **`ORCH-HANDOFF/begin` needs a new condition.** The Store refuses a new handoff
  while a private context is open (`transitions/authority.rs`), but the chart does not
  say so. The condition goes into the chart as a new row that supersedes the old one,
  by the usual convention.
- `connect-operations.md`: this release is attributed, but it is **not a
  reconciliation**, because the outcome stays unresolved. Two places need an exception.
  "Port outdated provider dispatch tests" edits both for this rule and its own:
  - "Two things may free a reservation earlier, while the operation stays `unknown`:
    the captured closure of the exact original leg, once the server has read a clear
    live topology; or a named person's custody release, when the server has itself
    checked the facts that make it safe."
  - "Only that confirmed closure or a custody release frees a reservation here. Neither
    changes the outcome, so waiters keep waiting."
- `connect-call-settlement` gets one evidence type for each statement, so that the
  code for one hold cannot accept the statement for another.

## Tests, written first

1. Each hold, then a release: the held place or lock comes back once, the outcome is
   unchanged, also after two more restarts.
2. Kinds 1 and 2 without `original_stopped` and without a takeover record: refused.
   Without `call_over`: refused, also after a
   takeover. With a takeover of this copy and `call_over`: accepted, and the decision says
   that the takeover was used. After a backup and
   restore of that copy: refused again. With an identity in doubt: refused, with a reason.
3. A call that this copy accepted: refused as kind 1 or 2.
4. The original is still running and hangs up or answers after the release: this copy
   dials nothing and ends nothing.
5. A handoff whose switch is held open inside Core, not only in the journal: refused.
   It is refused as well when the cleanup was not confirmed, when the fact names
   another attempt or effect, and when this process never ran the attempt. Once the
   switch has ended with its cleanup confirmed, the release goes through and one
   controller remains.
6. Core commits the switch and then reports `EffectPossible`, and its cleanup succeeds:
   refused, because the owner and Core name different people.
7. A topology that changed after the person read it: refused as stale. A half-applied
   switch and a second controller: refused.
8. A consultation that is still private: a release discloses nothing to the customer,
   and a new handoff is refused.
9. Established audio runs without a gap during a release.
10. The server is reopened in the same process while a switch is held open in the old
    Core, and again while only a media handle is held after the old Core object is
    gone: refused both times, until the last copy of the token goes.
11. A release and a confirmed closure at the same moment, in both orders: one generation
    is used, and a handoff that began in between keeps its lock. The same for a hold
    kept by `InitialFences`.
12. A caller on hold, another tenant and an unknown record get the same `forbidden`, also
    when the picture is stale or still private.
13. An uncertain consultation and an uncertain return: refused while the process lives.
14. Each guard is removed once in a scratch copy to show that a test fails.

## Review so far

Both validators read `334e9d61` or the version before it, and the adversarial one read
`2a9926cb`, all without running anything. The independent one approved the approach at
the earlier version. The adversarial one accepts kinds 1 and 2, and kind 3 as an
approach with the token above. The section on browser moves is new and unread. Kinds 1
and 2 are built since. `accepted_by_unknown` was added after both readings and needs
their word.
