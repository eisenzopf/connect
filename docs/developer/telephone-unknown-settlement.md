# Settling a telephone call left unknown by a restart

**Status: design for review. No product code exists for it.** Statements about
today's code were read at `254097687`, not tested. This document does not change
[telephone-restart-replies.md](telephone-restart-replies.md).

## Problem

A server dies after it may have sent an INVITE. At start-up the call becomes
`unknown`. Nothing in the running server can ever move it on, so what it
reserved stays reserved for good. This blocks ALIGN-029.

## Proposal in short

Two facts have been treated as one. Keep them apart:

1. **Custody:** what this installation still reserves for the call.
2. **Outcome:** what happened to the call at the far end.

An authorised, attributed decision can end custody. The outcome then stays
`unknown`, permanently if need be, and the record says who released it and why.
Only authenticated evidence from the provider can change the outcome.
No SIP reply can do either.

## What an unknown call holds today

It is more than "one journal slot":

| Kind of call | Held after every restart |
| --- | --- |
| Device move to a phone | In the in-memory `CapacityLedger`: one journal unit plus the terminal reserve (one more, plus one per recipient), and one receipt unit |
| First call, consultation leg | One **connection** slot, counted until `sip.retired` is set ([reservation.rs](../../crates/connect-store/src/transitions/private_execution/sip/reservation.rs)). The `session_unknown` fence refuses any other first phone call or consultation call in that Session. A provider release named `sip:{record}` is also restored, which keeps the Session from ending and its conversation from closing |
| Session SIP leg | An `uncertain` leg. Only in the older `RunningServer`, not under `connect serve` |

The Session effects matter more to a user than the slot: one crash can leave a
Session that can neither dial again nor end. **This was found by reading. The
first test must prove it.** Tests must also show whether a consultation's parent
command stays open and keeps its own reservation, which I could not settle by
reading.

A journal unit is a promise of room for a closing event. Settling writes that
event, so the promise is spent on it and any unused remainder returns.

## Who may settle, and on what evidence

| Evidence | Who supplies it | May end custody | May change the outcome |
| --- | --- | --- | --- |
| Person's attestation | A current credential with the rights below | **Yes** | **No.** It is stored as an attestation |
| Provider record, for example a carrier's call record | An adapter that made an authenticated read and matched exactly one call to this attempt | **Yes** | **Yes**, to `failed` or `cancelled` only |
| Local absence: the process that dialled is gone | The server itself, never a caller | Required for every release. Enough alone only if Jonathan agrees, see below | No |
| Any SIP message | Nobody | No | No |

There is no authenticated call-record adapter for a plain SIP trunk today. The
type leaves room for one, but this change does not build it. Until then every
such call keeps the outcome `unknown`. That is the truth.

`completed` is never allowed. No media from the dead process can be revived.

**Rights, both already defined:**

- The original owner, through `operation.reconcile` with its own mutation ID, on
  evidence recorded earlier by a credential that holds `operation.observe`.
- A protected backend principal with `operation.cleanup` and `session_get`, in
  the same tenant, within its audience and recipient ceilings, as
  [operations.md](operations.md) describes. It is not exposed on HTTP or to model
  tools.

**Wire gap.** `operation.reconcile` must name a wanted outcome of `completed`,
`cancelled` or `failed`. It cannot ask for "release only". I propose one new
value, `unresolved`, meaning that the outcome stays `unknown` and only custody
ends. That is a contract, schema and SDK addition. The backend methods are Rust
calls with no server command behind them, so today no person can reach them on a
running server either.

Rights are checked again when the decision is written. A withdrawn credential,
another tenant or a stale revision is refused, and the refusal does not reveal
whether the call exists. A caller that types `provider_status` as its evidence
source for one of these calls is refused, because only an adapter can create that
evidence.

**Conditions the server checks for every release:**

1. The operation is `unknown` and its revision is the one the decision names.
2. It belongs to an earlier runtime epoch, and this process owns the
   installation. So no local socket, media port or call of it can exist.
3. The recorded start of the dial is at least the ring limit plus 64*T1 ago
   (180 s + 32 s by default), so our own dial can no longer be ringing. The clock
   is checked when someone asks. There is no timer. An earlier request is
   refused with the time from which it can succeed.
4. A dial made before the ring limit existed has no such bound. It needs an
   attestation that says so.

These conditions do not show that the far end hung up. A call answered and
acknowledged just before the crash may still be up at the carrier. That is why
they never change the outcome, and the decision must say so in its text.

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
- `restart-unknown-kept` holds every unknown call again at each start, so the
  slot would come back only until the next restart.

### Chart changes

- New value `Capacity.hold = released`. No row leaves it.
- New row `ORCH-OPERATION/custody-release`, on `custody.release`, from
  `Operation.effect = unknown` with `Capacity.hold = unknown`. Guards:
  `correlated`, `currentAuthority`, `attributedEvidence` (new) and
  `localCustodyGone` (new, conditions 2 to 4). It assigns `released` and emits
  `journal.recordCustodyRelease`. `Operation.effect` is not assigned.
- New rows `ORCH-OPERATION/outcome-settle:failed` and `:cancelled`, from
  `Operation.effect = unknown`. Guards: `correlated`, `providerWitness` (new).
  They assign the outcome and `released`, and emit
  `journal.finishOriginalOperation`. They are modelled now and unreachable at
  run time until an adapter exists.
- A restart restores `released` from the journal, so `restart-unknown-kept`,
  which starts from `absent`, cannot hold the call again.

The old `operation.reconcile` row stays retired. The previous chart goes to
`orchestration/history/` with an entry in `v3-changes.md`.

### What is stored

One journal append per decision, in one transaction with its deliveries. It
names the original, attempt, Call-ID, decision ID, person, evidence, `state_at_decision` and
the resulting custody. There is no new table, trigger or cache, and no read of
SQLite: the live owner already has the facts. After the commit, memory drops the
reservation, the Session fence and the provider release together.

- **Move:** a new observation in the movement journal, folded on restart. The
  original stays `unknown`.
- **First call and consultation leg:** a new signed action beside `Retire`. It
  sets the retired mark but keeps `unknown`. `Retire` cannot be reused: it turns
  `unknown` into `failed`, and it is refused for an earlier runtime.
- **Session SIP leg:** not covered, because `connect serve` does not run it.

A repeated decision with the same ID returns the same receipt. A different
decision on a released call is refused. A crash before the commit changes
nothing; after it, restart shows the release.

### Where the code goes

The decision and its evidence type go in a new module of
`connect-session-runtime`, driven by the generated `step`, without SQLite. The
two journal formats stay with their present owners. The service joins them.
Nothing here touches the media path or a live call: condition 2 excludes every
call of the current process.

## What the contracts already settle

| Point | Source |
| --- | --- |
| `unknown` can end after attributed reconciliation, by current authority | `connect-operations.md`, Allowed transitions; `connect-transitions.md`, Failures and concurrency |
| An attestation is recorded as an attestation. It cannot manufacture a remote ending | `connect-transitions.md`; `operations.md` |
| Provider state where supported, otherwise an attributed decision | `connect-operations.md`, External effects |
| Reservations stay until that decision, across restarts, and nothing is redialled | `connect-operations.md`; `device-replacement.md`, restart section |
| A late SIP result counts only on the exact retained route | `device-replacement.md` |
| The decision has its own ID and never rewrites the original | `connect-operations.md` |

**So a release by an authorised person needs no new decision.** Two texts need
an addition, not a reversal: `device-replacement.md` ("keeps its reserved
capacity, also after further restarts") gains "until an attributed release", and
`initial-telephone-admission.md`, which says operator assertions cannot assert
cleanup, must say that such a release ends local custody and proves nothing
about the far end.

## Needs Jonathan's decision

**May the server also release custody by itself once conditions 1 to 4 hold,
without a person?** The contracts say no today.

- *For:* what is reserved belongs to a dead process. A crash with a thousand
  dials would otherwise need a thousand decisions, and each affected Session
  stays blocked until someone acts.
- *Against:* a call that was answered just before the crash may still be up when
  a new call goes to the same person.

**Recommended: yes.** The server would check when something needs the room: a
new dial, a Session end or a start-up. No timer. The release is recorded as the
server's own, the outcome stays `unknown`, and calls without a ring limit still
need a person.

The chart rows, the journal record, the restart rule and the forgery protection
are the same either way, so building can start with them. The answer decides two
things: whether the row accepts local absence alone, and whether the wire
addition above is needed in the first version or can wait. The texts that say
"retain until reconciliation" would need Jonathan's agreement to change.

## Tests, written first

1. Kill the server during a dial, for each of the three covered kinds. Show what
   stays held, in counts, and that the Session cannot dial or end.
2. Release. Counts return exactly to those before the dial, the Session can dial
   and end, and the operation reads `unknown` with the attributed release.
3. Restart twice more. Nothing is held again and no second event appears.
4. Refused, with nothing changed: another tenant, a withdrawn credential, no
   right, a stale revision, a call of the current process, too early, a typed
   `provider_status`, a request for `completed`.
5. The forged replies above, before and after a release.
6. The same decision twice, and two different decisions at once.
7. 1,000 unknown calls: one append per release, and no change to an established
   call's audio.
8. A crash just before and just after the commit.

Each guard is removed once in a scratch copy to show that a test fails.

## Questions for the reviewers

1. Is it right that an attestation never changes the outcome? The alternative is
   `failed` marked as attested, but `connect-operations.md` says `failed`
   requires known failure.
2. A record that stays `unknown` is never purged, because the purge needs a final
   state. May a released record count as finished for retention?
3. Is `unresolved` the right wire addition, or should a release be its own
   command?
4. Should the owner's path need evidence from someone else, or may one person
   with both `operation.observe` and `operation.reconcile` do both? I propose to
   allow it and record both.
