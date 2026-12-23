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
finish after a newer handoff. So the server checks these itself. A person cannot
attest them:

1. **No switch is running.** Either its runtime is gone, or this process shows that
   the worker of exactly this attempt has ended and holds no lease. If that cannot be
   shown, the answer is `reconciliation-required`.
2. **The live topology is one clear state.** The Session owner reports one topology
   revision, one controller, and who hears whom. A missing or second controller, or a
   half-applied switch, is refused. Ending the Session then stays the only way out.
3. **The person saw that state.** The request names the topology revision and the
   controlling participant. If either has changed, the release is refused as stale.
4. **A late switch is refused.** The lock has a generation. The release uses it up, so
   the next handoff gets a higher one, and a commit by the old worker with the lower
   one must fail. A test must prove this for the media switch as well as the journal.

Checks 1 to 3 and the decision happen in one turn of the Session owner, and are made
again at the commit.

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

## What must change in the rules

- The chart gets a release row for each: from an unknown hold to a released one, with
  the facts above as guards, and restart rows that keep it released. Existing rows
  stay as they are.
- `connect-operations.md` says "Retain conflicting reservations across interruption
  and uncertainty until safe reconciliation". The release is that reconciliation: an
  attributed decision. The text should name it, as for phone calls.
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
5. A handoff whose switch is held open on purpose: refused. Then the switch is let go
   after a release that was allowed: its commit is refused, and one controller remains.
6. A topology that changed after the person read it: refused as stale.
7. A half-applied switch and a second controller: refused.
8. A consultation that is still private: a release discloses nothing to the customer,
   and a new handoff is refused.
9. Established audio runs without a gap during a release.
10. Each guard is removed once in a scratch copy to show that a test fails.

## Open points for the reviewers

1. Can the Session owner show today that the worker of one attempt has ended, in the
   same process? I found the lock's generation but have not traced the media switch.
2. Is `connect.yaml` the right place for the private consultation rule, or does an
   existing consultation row already refuse that handoff?
