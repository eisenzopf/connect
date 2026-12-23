# Addendum: three more holds that a person may release

**Status: design for review. No code until both validators have read it.** It extends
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
- Where an operator already ran `connect provider-takeover` on this copy, the release
  names that record instead of asking again. The server finds the record itself. A
  request that carries the field as well is accepted, and the receipt names the record.
- The ring limit is not used, and `without_ring_limit` is refused for these calls.

**"Another copy" has one definition**: the shared function of PR 24, which compares
copy ID, file number and owner. The release calls it in one place. This is a second,
explicit case beside "an earlier runtime dialled", not a wider version of it. A leg
that this copy itself left `uncertain` after a crash is not covered here.

**Where it is written.** Both kinds are rows in the telephone journal and not
`operations` records, so `operation.reconcile` cannot name them. They need a request
that names the leg or the call and carries the same `release` object. The decision is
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
2. **The live topology is one clear state.** The Session owner reports one topology
   revision, one controller, and who hears whom. A missing or second controller, or a
   half-applied switch, is refused. Ending the Session then stays the only way out.
3. **The person saw that state.** The request names the topology revision and the
   controlling participant. If either has changed, the release is refused as stale.

The checks and the decision happen in one turn of the Session owner, and are made
again at the commit. The release also uses up the lock's generation, so a late commit
to the journal by the old attempt fails too.

### How the server knows that the switch has ended

It cannot show this today, but most of it exists.

| What the server has for the record, attempt and effect | Meaning | Answer |
| --- | --- | --- |
| An entry in the registry of started handoffs ([effects.rs](../../crates/connect-service/src/orchestration_owner/effects.rs), `run_original`) | The call into Core has not returned, or its result is not settled | Refused |
| No entry, and nothing else | It ended, or this process never ran it. The two look the same | Refused |
| A new fact: settled as uncertain, cleanup not confirmed | Something of the switch may remain | Refused |
| A new fact: settled as uncertain, cleanup confirmed | The switch has ended | May go on |
| The attempt belongs to an earlier runtime | See below | May go on |

The new fact is written in memory when an uncertain attempt settles. It is bound to
all three IDs and carries `cleanup_confirmed`, which
[managed_final.rs](../../crates/connect-service/src/canonical_handoff/managed_final.rs)
knows already and only logs. It goes away with the release or the Session, so it is
bounded by the unknown handoffs that this process still holds. It is live state and is
never written to disk. An attempt whose begin could not be confirmed returns no
attempt to settle, so it gets no fact and stays refused in this process.

**After a restart** no process has the fact, and none is needed. The attempt names its
runtime. If that is an earlier one and this process owns the installation, the switch
cannot reach the present call: Core's media graph lived in the old process, a restart
restores no media, and everyone reconnects with new offers and new connections. The
topology is then the last one the journal committed. If a server is reopened inside
one process, an old Core may still be draining. It has none of the new connections,
and a test must show that it cannot change who hears whom among them.

This covers handoffs, consultations and returns only. Whether device moves need the
same fact has not been checked. The release for a phone move already on this branch
applies only to moves of an earlier runtime.

### What the person states and what changes

**The person states** that they accept the shown topology as the one to go on from. The
receipt repeats its revision and controller. The release changes no role, route or
permission, and does not say whether the handoff happened. If the wrong person is in
control, the next handoff puts that right.

**Audio is not touched.** The release only lets go of the lock. People keep hearing
exactly what they heard before.

A handoff has an `operations` record, so `operation.reconcile` with `unresolved` fits.
It needs one more object in `release`, for the topology. Because a restart ends all
media, after one the topology is the last committed one, and check 1 holds by itself.

A consultation needs one rule more. Its lock also protects the private talk. The
release must not make anything public that was private: if the shown topology is still
private, only a return or an end of the consultation may follow, not a new handoff.
The Store enforces this today; see the chart change below.

## What must change in the rules

- The chart gets a release row for each: from an unknown hold to a released one, with
  the facts above as guards, and restart rows that keep it released.
- **`ORCH-HANDOFF/begin` needs a new condition.** The Store refuses a new handoff
  while a private context is open (`transitions/authority.rs`), but the chart does not
  say so. The condition goes into the chart as a new row that supersedes the old one,
  by the usual convention.
- `connect-operations.md`: this release is attributed, but it is **not a
  reconciliation**, because the outcome stays unresolved. Two places need an exception.
  Proposed wording, to be agreed with the work that changes the same passages for a
  confirmed closure:
  - After "Retain conflicting reservations across interruption and uncertainty until
    safe reconciliation": "A named person's custody release may free a reservation
    earlier, when the server has itself checked the facts that make this safe. The
    operation stays `unknown`."
  - Under the wake rule for `unknown`, after "Do not release reservations or repeat
    the attempted effect": "Only a custody release frees a reservation here. It
    changes no outcome, so waiters keep waiting."
- `connect-call-settlement` gets one evidence type for each statement, so that the
  code for one hold cannot accept the statement for another.

## Tests, written first

1. Each hold, then a release: the held place or lock comes back once, the outcome is
   unchanged, also after two more restarts.
2. Kinds 1 and 2 without `original_stopped` and without a takeover record: refused.
   With a takeover record: accepted, and the receipt names it.
3. A call that this copy accepted: refused as kind 1 or 2.
4. The original is still running and hangs up or answers after the release: this copy
   dials nothing and ends nothing.
5. A handoff whose switch is held open inside Core, not only in the journal: refused.
   It is refused as well when the cleanup was not confirmed, when the fact names
   another attempt or effect, and when this process never ran the attempt. Once the
   switch has ended with its cleanup confirmed, the release goes through and one
   controller remains.
6. A topology that changed after the person read it: refused as stale.
7. A half-applied switch and a second controller: refused.
8. A consultation that is still private: a release discloses nothing to the customer,
   and a new handoff is refused.
9. Established audio runs without a gap during a release.
10. Each guard is removed once in a scratch copy to show that a test fails.

## Review so far

The independent validator approves the approach, by reading, with the changes that are
now in this text: the positive fact that a switch has ended, the missing condition on
a new handoff, and the wording for the contract. The adversarial review is still open.
