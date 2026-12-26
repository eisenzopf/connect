# The server frees the space of an unanswered lost call

**Status: approved as text by both validators at `b92c22f2`, with the additions that are in
this version. The change to the SIP library, the rule and its journal part are written and in
review; [what differs from the approved text](#what-the-code-does-differently) is listed
below. Each dial now records its ring limit of 180 seconds, but no trunk is switched on, so
nothing is freed. The rule stays off until the check with a real trunk below.** Statements
about the code before this work were read, not tested. It adds to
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

**One gap that the server can't see.** A backup, a restore, a second restore and a move of
the file to another disk all change the name of the copy, so older dials no longer match.
A disk or virtual machine set back to an earlier snapshot, or an older file copied over the
live one, keeps the name. A dial that was still open in the snapshot and was answered later
then looks unanswered, and the server could free the slot of a call that is still up.
Nothing in the file shows this. So the guide has to tell the operator, before this rule is
turned on:

- Go back with `connect restore` and not with a snapshot of the disk or the machine.
- If a snapshot was put back anyway, don't start the server on it. Make a backup of its
  files with `connect backup`, restore that with `connect restore`, and start the restored
  copy. It has a new name, so a person has to release every call that was open.

A command that gives the file a new name in place would be shorter. It is a small addition
to `connect` and I suggest it with this work.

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
before dials recorded one. A phone move needs one too for now: its journal records
neither a ring limit nor an answer. A person releases all of these by the existing rule.

## When it is checked

There is no timer and no polling. The server looks at one of three moments:

| Moment | What it looks at |
| --- | --- |
| A start, before the first request | Every lost call |
| A request is about to be refused because the connections are full | Every lost call, since any of them frees a slot |
| A dial, a consultation or an end is about to be refused because of a lost call in that Session | The lost calls of that Session |

The release commits first, and the request that needs the room then goes on. Up to 256
calls released at one moment are one journal append, so a start with a thousand lost calls
makes four writes. If nobody asks, nothing is written and nothing is in anybody's way.

The list of lost calls is already in memory. Only a request that would be refused looks at
it, so an ordinary dial costs nothing more.

## Who is named

The decision names the server and not a person: evidence `local_absence`, the runtime that
decided, the time, and for each call its ring limit. Nobody can send such a decision. There
is no request for it, and `operation.reconcile` still needs a person's attestation.

A reader of the operation sees `custody: released`, as after a person's release. The server
writes a warning to its log with the number of calls, once for each append. Frequent
warnings mean that the server keeps crashing during dials. That matters, because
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
| A 200 from a second phone or a failover attempt, with another To tag (`acknowledge_and_cleanup_late_invite_success`) | ACK and BYE at once | Nothing while no answer of this dial is stored. Once one is stored, the ACK and BYE as today, because the journal then already says "answered" |
| The store refuses the answer or stays busy | Does not occur before the ACK | **No ACK.** The phone repeats its answer and gives up |
| Late answer after a restart ([design](telephone-restart-replies.md), not built) | ACK and one BYE | Store that it was answered, then ACK and BYE |

A crash or a lost BYE after the ACK then always leaves a call with a recorded answer, and
such a call waits for a person. The recorded fact is "answered", whatever happened next.

The library gets a step before every such ACK that waits for the host. For an ordinary
answer it is the same single write as today, only earlier.

- The server died before the ACK: the phone repeats its answer for 64*T1, 32 seconds, and
  should then end the call with a BYE. RFC 3261 says SHOULD (13.3.1.4), so a carrier need
  not do it. After a crash only that advice is left. A carrier that never gives up would
  keep a call whose slot was freed. See "Switched on for each trunk".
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
ends the dial at once.

**When no ACK goes out.** Four rules for the library:

1. A phone that gives up sends a BYE. After a restart that BYE names a dialog that the
   server doesn't know. It gets a 481 and nothing else happens.
2. In a running server the slot stays held until that BYE or the 32 seconds below, and no
   sound of the phone is played to anybody.
3. "Answer stored" that arrives after the 32 seconds sends no ACK any more. The journal
   then says "answered" and a person releases the call, which is the safe side.
4. A forked dial can be answered twice, with different tags. A stored answer lets the call
   go on only for its own tag. The other tag gets its ACK and BYE after the store and never
   before.

If Connect never reports back, the dial ends without an ACK at 64*T1 after the first 200,
32 seconds. This is one protocol deadline for each dial that waits. The library then sends
**one BYE without an ACK before it** to each tag that answered, so the phone doesn't depend
on giving up by itself while this server still runs.

This departs from RFC 3261 on purpose. Section 13.2.2.4 says that the caller MUST send an
ACK for each 2xx. We don't, when the answer couldn't be stored, because an acknowledged call
that nobody recorded is worse. The BYE itself is allowed: the 2xx confirmed the dialog, and
the caller may end a confirmed or an early one (section 15).

- The late answer after a restart belongs to the builder's design. That document needs one
  sentence for it, which I send to the builder and don't write there.

*Alternative:* accept the gap and say so in the guide. I advise against it. The rule would
free the slot of a call that is still connected and costs money, which is what "unanswered
calls only" is meant to prevent.

Until the rule holds on all paths, condition 2 can't be met and the server releases
nothing by itself.

## Switched on for each trunk

The rule is off for a trunk until its operator says that this check passed on it. The
setting belongs to the trunk's entry in the server configuration and is off when absent. A
changed carrier or trunk address needs the check again. A dial records whether the rule was
on for its trunk, so switching it on later frees no older dial.

**What has to be done**, once per trunk, with a phone that the tester holds:

1. Start the server in its check mode, in which it stores no answer and sends no ACK. Dial
   the phone and answer it. Keep the server running.
2. The same again, but kill the server (`kill -9`) after the phone was answered and before
   an ACK went out. Don't start it for two minutes.
3. The same as 2 with an ordinary answer, killed after the ACK.

**What has to be seen**, in the packet capture on the trunk and in the carrier's console:

| Step | Capture | Phone and carrier |
| --- | --- | --- |
| 1 | The 200 repeats, no ACK, one BYE from us at about 32 seconds and a final reply to it | The phone hangs up. The console shows no live call |
| 2 | The 200 repeats and then stops, no ACK. A BYE from the carrier is good but not needed | The phone hangs up and the console shows no live call before the ring limit plus 64 seconds is over |
| 3 | ACK, then nothing from us | The call may stay up. After the start the server shows it as held and does not free it |

If step 2 leaves a live call, the rule stays off for that trunk, and a person releases its
lost calls as today. The guide says this, and names the reason: after a crash nothing but
the carrier ends such a call.

The setting is `release_unanswered = true` in the trunk's entry of `telephone.initial`.

**It may not be turned on for any trunk yet.** One proof is still owed: in one tree with
the SIP library's fix for late answers (rvoip patch `connect-sip-late-answer-after-cancel`,
commit 628a6fd2f), a phone that answers 64 to 90 seconds after its dial was given up must
get a BYE and no ACK. The hold is built for that and its own tests pass, but the two have
not run together.
 The
check mode of step 1 is `telephone.unanswered_check = ["<route_reference>"]`, a list of
trunks. No call that the server dials on a listed trunk can be answered, and the other
trunks work as usual. For each listed trunk the server's status shows the component
`telephone-trunk-check:<route_reference>` with the reason
`check-on-dialled-calls-unanswerable`. The server
stays ready, because its other trunks work: `/healthz` reports the server as not ready as
soon as one component isn't `ready`, so `degraded` here would take every trunk out of
service. The start also writes a warning to the log. A listed trunk can't have `release_unanswered`
at the same time. Remove the entry afterwards.

## What the code does differently

- **One append holds at most 256 calls of one tenant**, the limit that the durable writer
  has for every group. The approved text promised one append for all. A call that an append
  could not free stays held and is not tried again in the same pass, so the pass still
  reaches the calls of every other tenant. Such a call keeps its hold until the next start
  of the server or the next request that needs room, whichever looks first. A person can
  release it at any time.
- **The release is its own transaction, just before the one of the request.** A write
  transaction may hold only one movement, and the request brings its own. If the server
  dies or the request is refused in between, the calls are released and the request is not
  made. That is safe: the release stands on its own evidence.
- **The room is made a moment earlier than "about to be refused".** The look happens before
  the request takes its locks. It releases only what would refuse the request: all lost
  calls when the connections are full, else those of its Session.
- **The ACK of a public call goes out between its two steps.** Such a call was always
  recorded in two steps: the answer, then a Session command that accepts the call. That is
  unchanged, and costs no write more than before. The ACK is allowed as soon as the first
  step is stored. It can't wait for the second: an ending Session lets that command wait
  until the call is over, and the call needs its ACK to end. A private call still needs one
  step.
- **An answer more than two seconds after our CANCEL gets no reply.** By then the SIP
  library has dropped the dial, as it did before this work: no ACK and no BYE. The journal
  shows no answer and the phone gives up by itself, so the rule holds. A fix of the library
  keeps such a dial for 90 seconds and ends a late answer properly. The hold lasts longer
  than that, so the late answer gets a BYE and still no ACK.
- **A phone that was picked up after its dial was given up is hung up at once.** It used
  to wait up to 32 seconds for its BYE, although nobody was left to record the answer.
- **The number of released calls is in the server log and not in the diagnostics.** The
  diagnostics are a closed structure in all SDKs, and a new field there would break every
  older client.

## A dial that this server ended itself

This is not the release above, and its switch does not cover it. The release is for a call
that was lost across a restart. Here the server still runs, and it ended the dial: the
caller cancelled, nobody answered in time, or the Session ended.

- The room of the dial is free as soon as our own side is confirmed gone. Nothing can
  connect to it any more: a late answer gets a BYE and never an ACK.
- The outcome is `failed` only if the phone's refusal was received, as a SIP status from
  300 to 699 for the INVITE that was sent last. A 487 after our CANCEL is such a refusal.
- Without it the outcome is `unknown`. Our own end proves nothing about the phone: it may
  have been picked up, with a reply that was lost. Nobody has to release such a dial, and
  its record shows no `custody`.
- A dial with a recorded answer is not affected.
- After a restart nothing of this applies. Then the release above decides.

The SIP library reports the refusal on the same hold that keeps back the ACK
(`SipInitialAnswerHold::refused`). A later INVITE of the same call forgets an earlier
refusal, so a retry that got no reply is `unknown` too.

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
> installation, on a trunk for which the operator switched this on. No answer to a dial is acknowledged before it is recorded. The server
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
6. Many lost calls at a start: one append for each 256 of them. Two more starts: nothing is held again,
   and nothing is written.
7. A person's release and the server's at the same moment, in both orders: one release.
8. Nothing asks: nothing is written, whatever the time.
9. A clock that was set back: no early release, and the server starts. A clock ten minutes
   ahead: a ringing phone's slot is freed, and an answered call is not.
10. A changed or forged server decision stops the replay.
11. Two answers with different tags while the store is held: no ACK for either. After the
    store: an ACK for the stored tag, an ACK and a BYE for the other. A store that never
    reports: one BYE for each tag at 32 seconds and no ACK. A store that reports after 33
    seconds: no ACK, and the call counts as answered. A BYE for an unknown dialog after a
    restart: 481.
12. A trunk on which the rule is off, and a dial made before it was switched on: held.
13. A snapshot put back over the live file, with an answer after the snapshot: the server
    frees the slot. The test documents the gap. The same after a backup and restore of
    that file: held for a person.
14. Each guard is removed once in a scratch copy to show that a test fails.

## Order of work

1. This text and the chart row, for both validators.
2. The ring limit and the name of the copy in the dial's record, once the ring limit is on
   PR 15. Both are fields of the one record that a dial writes today.
3. The rule for the ACK as a patch for the SIP library, on every path, with tests 1 and 2.
4. The release itself, switched off for every trunk.
5. The check with the real trunk, before anybody switches it on.
