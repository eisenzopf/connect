# The server frees the space of an unanswered lost call

**Status: rule for review, revised after both validators' reports on `d1d234c2`.
No product code exists for it, and none is written before both validators approve.** Statements about today's code
were read, not tested. It adds to
[Settling a call that a restart left unknown](telephone-unknown-settlement.md).

Jonathan decided on 2026-12-23, on a card with the question "Let the server free space held
by unanswered calls after a crash?": **"Yes, unanswered calls only."** About four minutes
after dialling their space can be freed by itself. A call with a recorded answer still
needs a person. The contracts change to allow this.

## The rule

The server may release what it holds for a lost call when all of this is in its journal:

1. **The runtime that dialled has ended.** This process owns the installation, and its
   start found the call in the journal.
2. **No answer is recorded**, and the outcome is `unknown`. A call that was ever connected
   is out. No recorded answer proves something only because no answer is ever
   acknowledged before it is recorded, see below.
3. **Its INVITE carried a ring limit, and the dial recorded it.** The limit plus twice
   SIP's 32 seconds has passed since the dial: 180 + 64 seconds by default.
4. **This very copy dialled.** The dial records the copy of the installation that made it,
   and that is the copy that decides. A call that came with a backup never qualifies, also
   not after a takeover: the original may have recorded an answer after the backup, and
   then the carrier still has a connected call. A dial that names no copy never qualifies.

The outcome stays `unknown`, nothing is sent, and nothing is dialled.

**What is freed.** The connection slot and the hold of this one dial on its Session. If the
dial belongs to a private consultation whose media switch was submitted, the Session claim
of the consultation stays, because nobody knows who controls the call. It keeps its own
rule. By order this can't happen to an unanswered dial, since the switch comes after the
answer, but the server checks it and does not rely on that.

**The clock.**

- *Set back:* the server waits longer and never releases early.
- *Set forward,* for example while the clock settles after a reboot: the time can seem
  over too early. That frees the slot of a phone that is still ringing. It can't free a
  connected call, because an answer would be recorded.
- *Ahead at the dial and corrected later:* the call is held for as long as the clock was
  ahead. A person can still release it, by the same time rule, or wait.

A call without a recorded ring limit still needs a person. That is every call dialled
before the ring limit arrives. A phone move needs one too for now: its journal records
neither a ring limit nor an answer. A person releases all of these by the existing rule.

## When it is checked

There is no timer and no polling. The server looks at one of three moments:

| Moment | What it looks at |
| --- | --- |
| A start, before the first request | Every lost call |
| A request is about to be refused because the connections are full | Every lost call, since any of them frees a slot |
| A dial, a consultation or an end is about to be refused because of a lost call in that Session | The lost calls of that Session |

The request that found the room then goes on, in the same transaction. All calls released
at one moment are one journal append, so a start with a thousand lost calls makes one
write. If nobody asks, nothing is written and nothing is in anybody's way.

The list of lost calls is already in memory. Only a request that would be refused looks at
it, so an ordinary dial costs nothing more.

## Who is named

The decision names the server and not a person: evidence `local_absence`, the runtime that
decided, the time, and for each call its ring limit. Nobody can send such a decision. There
is no request for it, and `operation.reconcile` still needs a person's attestation.

A reader of the operation sees `custody: released`, as after a person's release. An operator
sees the number of calls that the server released since its start in the diagnostics. A
rising number means that the server keeps crashing during dials. That matters, because
someone who can crash the server and can dial gets fresh slots each time.

## It must not go live before one change to the ACK

**"No answer is recorded" does not prove today that nobody answered.** When a phone
answers, the SIP library sends the ACK first and tells Connect afterwards
(`state_tables/default.yaml` of rvoip-sip: `SendACK` comes before `CallAnswered` is
published). Only then does Connect store the answer
([initial_telephone.rs](../../crates/connect-service/src/initial_telephone.rs), after
`wait_answered`). If the server dies between the two, the carrier has a connected call and
the journal shows an unanswered one. The window is as long as one write, and longer when
the database is busy.

**Rule: no 2xx to a dial is acknowledged before the journal has the answer.** It holds on
every path on which the library sends an ACK for a dial:

| Path | Today | With the rule |
| --- | --- | --- |
| Ordinary answer | ACK, then Connect is told and stores it | Store, then ACK |
| Answer while a cancel is running (`CancelPending`) | ACK and BYE, and nobody is told | Store that it was answered, then ACK and BYE |
| A repeated 200 while the first is still being handled (`transaction_integration.rs` of sip-dialog, about line 4538 and 4570) | ACK at once | No ACK while the answer is not stored. Once it is stored, the ACK as today |
| The store refuses the answer or stays busy | Does not occur before the ACK | **No ACK.** The phone repeats its answer and gives up |
| Late answer after a restart ([design](telephone-restart-replies.md), not built) | ACK and one BYE | Store that it was answered, then ACK and BYE |

A crash or a lost BYE after the ACK then always leaves a call with a recorded answer, and
such a call waits for a person. The recorded fact is "answered", whatever happened next.

The library gets a step before every such ACK that waits for the host. For an ordinary
answer it is the same single write as today, only earlier.

- The server died before the ACK: the phone repeats its answer for 32 seconds and should
  then end the call by itself. That is RFC 3261's advice to the phone (13.3.1.4) and not
  something every carrier guarantees. It is checked once with a real trunk.
- The caller hears the other side later by the length of one commit. Established calls are
  not touched, because the step is on the new call only.
- A phone repeats its 200 after about 500 ms. A repeat during the wait starts no second
  commit and gets no ACK of its own. The ACK that follows the commit answers it.

**The wait must not hold up other calls.** The library handles call events on 8 to 64
workers for all calls, and a worker waits for each event to its end
(`rvoip-sip/src/adapters/session_event_handler.rs`). A step that waits for the store
inside that worker would delay a hang-up or an answer of someone else's call. So the step
has two halves:

1. The 200 arrives. The library keeps what the ACK needs with this one dial, marks it
   "answer being stored", hands the answer to Connect and is done with the event.
2. Connect commits and sends the library an event of this dial, "answer stored" or "answer
   refused". Only the first sends the ACK, starts the media and reports the answer.

While the mark is set, a cancel or a local hang-up of this dial waits for the second event
too: then the ACK goes out first and the BYE after it, or neither. A BYE from the phone
ends the dial at once. If Connect never reports back, the dial ends without an ACK at
SIP's own limit of 64*T1 after the 200, 32 seconds. This is one protocol deadline for each
dial that waits. I have not checked whether the library already has it at this point.

- The late answer after a restart belongs to the builder's design. That document needs one
  sentence for it, which I send to the builder and don't write there.

*Alternative:* accept the gap and say so in the guide. I advise against it. The rule would
free the slot of a call that is still connected and costs money, which is what "unanswered
calls only" is meant to prevent.

Until the rule holds on all paths, condition 2 can't be met and the server releases
nothing by itself.

## Chart

| | |
| --- | --- |
| Row | `ORCH-OPERATION/custody-release-unanswered` |
| Event | `custody.release:unanswered` |
| From, to | `Operation.effect: unknown`, `Capacity.hold` from `unknown` to `released` |
| Guards | `correlated`, `lostCall`, `ringingOver`, `unanswered`, `dialledHere` |
| `unanswered` | The journal records no answer. The answer of this dial would have been stored before its ACK. |
| `dialledHere` | The dial names the copy that made it, and this is that copy. A takeover never satisfies this. |
| Effect | `journal.recordCustodyRelease` |

`currentAuthority` and `attributedEvidence` are missing on purpose: no person decides. The
existing rows stay as they are, and `restart-unknown-released` keeps the result after
every further start. Each dial records that its answer is stored before the ACK, so a call
from before the change never qualifies.

## Contract text

`contracts/connect-operations.md` is edited by "Port outdated provider dispatch tests" for
both of us. That thread changes the frame, as it proposed: "Two things" becomes "Three
things", with the third being "the server's own release of an unanswered telephone dial,
described below", and "Only that confirmed closure or a custody release" becomes "Only one
of these". Then follows, as a point of its own:

> The server itself may end the custody of an `unknown` telephone dial of an ended runtime
> when the journal records no answer, the ring limit its INVITE carried has passed with
> twice the SIP transaction timeout, and the dial was made by this copy of the
> installation. No answer to a dial is acknowledged before it is recorded. The server
> records the release as its own decision, sends nothing and leaves the outcome `unknown`.
> It frees the connection slot and the hold of that dial, and never the Session claim of a
> submitted media switch. A dial with a recorded answer, without a recorded ring limit or
> from another copy needs a named person. This holds for a telephone dial only. For a
> consultation, handoff or return, a deadline or a restart is still no evidence.

## Tests, written first

1. Stop the server between the phone's 200 and the commit, on a real SIP peer: no ACK was
   sent, and the peer gives up by itself. Stop it after the commit: the call counts as
   answered and is never released by the server. The same for an answer during a cancel
   and for a late answer after a restart. Once with a real trunk.
   Keep the store busy past the first repeat of the 200, so past 500 ms: still no ACK.
2. The same worker has two calls. While the store is held for the first, a BYE and an
   answer on the second are handled without delay. The database is held while the phone answers: established calls keep their audio, and
   the new call is either stored and acknowledged, or not acknowledged at all.
3. A lost dial, one second before and at the end of the time: refused, then released. The
   refused request goes through in the same step.
4. The connections are full of lost dials: a dial, a `connection.prepare` and a
   consultation in another Session go through once the time is over.
5. An answered call, a call without a ring limit, a dial from before the ACK change and a
   phone move: never released by the server. In a restored copy, before and after a
   takeover: never for a dial of the original, also when the original recorded an answer
   after the backup, and yes for a dial that the copy made itself. A dial that names no copy: never.
6. A thousand lost calls at a start: one append. Two more starts: nothing is held again,
   and nothing is written.
7. A person's release and the server's at the same moment, in both orders: one release.
8. Nothing asks: nothing is written, whatever the time.
9. A clock that was set back: no early release, and the server starts. A clock ten minutes
   ahead: a ringing phone's slot is freed, and an answered call is not.
10. A changed or forged server decision stops the replay.
11. Each guard is removed once in a scratch copy to show that a test fails.

## Order of work

1. This text and the chart row, for both validators.
2. The ring limit and the name of the copy in the dial's record, once the ring limit is on
   PR 15. Both are fields of the one record that a dial writes today.
3. The rule for the ACK as a patch for the SIP library, on every path, with tests 1 and 2.
4. The release itself.
