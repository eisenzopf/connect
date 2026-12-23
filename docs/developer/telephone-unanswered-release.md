# The server frees the space of an unanswered lost call

**Status: rule for review. No product code exists for it.** Statements about today's code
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
   is out.
3. **Its INVITE carried a ring limit, and the dial recorded it.** The limit plus twice
   SIP's 32 seconds has passed since the dial: 180 + 64 seconds by default.
4. **This is not a restored copy**, or an operator said that it takes over. Otherwise the
   original may still be on the call.

The outcome stays `unknown`, nothing is sent, and nothing is dialled. If the clock was set
back, the server waits longer and never shorter than the recorded times say.

A call without a recorded ring limit still needs a person. That is every call dialled
before the ring limit arrives. A phone move needs one too for now: its journal records
neither a ring limit nor an answer.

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

**Proposal: store the answer, then send the ACK.** The library gets a step before the ACK
that waits for the host. Connect commits the answer in it, which is the same write as
today, only earlier.

- The server died before the ACK: the phone repeats its answer for 32 seconds and gives up.
  That is inside the time in condition 3.
- The store refuses or stays busy: the wait ends well before those 32 seconds. The library
  then sends ACK and BYE, as for an answer that comes after a cancel.
- The caller hears the other side later by the length of one commit. Established calls are
  not touched, because the step is on the new call only.
- A repeated 200 during the wait starts no second commit. The ACK that follows answers it.

*Alternative:* accept the gap and say so in the guide. I advise against it. The rule would
free the slot of a call that is still connected and costs money, which is what "unanswered
calls only" is meant to prevent.

Until the change is in, condition 2 can't be met and the server releases nothing by itself.

## Chart

| | |
| --- | --- |
| Row | `ORCH-OPERATION/custody-release-unanswered` |
| Event | `custody.release:unanswered` |
| From, to | `Operation.effect: unknown`, `Capacity.hold` from `unknown` to `released` |
| Guards | `correlated`, `lostCall`, `ringingOver`, `unanswered` |
| `unanswered` | The journal records no answer. The answer of this dial would have been stored before its ACK. |
| Effect | `journal.recordCustodyRelease` |

`currentAuthority` and `attributedEvidence` are missing on purpose: no person decides. The
existing rows stay as they are, and `restart-unknown-released` keeps the result after
every further start. Each dial records that its answer is stored before the ACK, so a call
from before the change never qualifies.

## Contract text

`contracts/connect-operations.md` is edited by "Port outdated provider dispatch tests" for
both of us. Proposed sentence, after the one about a named person's custody release:

> The server itself may end the custody of an `unknown` telephone dial of an ended runtime
> when the journal records no answer, the ring limit its INVITE carried has passed with
> twice the SIP transaction timeout, and the installation is not a restored copy that has
> not taken over. It records this as its own decision, sends nothing and leaves the outcome
> `unknown`. A dial with a recorded answer or without a recorded ring limit needs a named
> person.

## Tests, written first

1. Stop the server between the phone's 200 and the commit, on a real SIP peer: no ACK was
   sent, and the peer gives up by itself. Stop it after the commit: the call counts as
   answered and is never released by the server.
2. The database is held while the phone answers: established calls keep their audio, and
   the new call is either stored and acknowledged, or acknowledged and ended.
3. A lost dial, one second before and at the end of the time: refused, then released. The
   refused request goes through in the same step.
4. The connections are full of lost dials: a dial, a `connection.prepare` and a
   consultation in another Session go through once the time is over.
5. An answered call, a call without a ring limit, a dial from before the ACK change, a
   phone move and a restored copy: never released by the server.
6. A thousand lost calls at a start: one append. Two more starts: nothing is held again,
   and nothing is written.
7. A person's release and the server's at the same moment, in both orders: one release.
8. Nothing asks: nothing is written, whatever the time.
9. A clock that was set back: no early release, and the server starts.
10. A changed or forged server decision stops the replay.
11. Each guard is removed once in a scratch copy to show that a test fails.

## Order of work

1. This text and the chart row, for both validators.
2. The ring limit in the dial's record, once it is on PR 15.
3. The ACK change as a patch for the SIP library, with tests 1 and 2.
4. The release itself.
