# Controls on a call that has moved to a phone

**Current Linux status.** Tones work in both directions under the
[installed phone rules](telephone-replacement.md#tones-after-the-move).
The proposed private hold remains open. The [native return implementation](../releases/v0.1.1.md#gate-6-phone-return-and-transport-verification)
passed all four selected return cases on Linux at `8787dac7d`. Direct phone
end, private consultation and the complete TX-009 journal cost remain open.
The initial findings below describe the original failures. The consultation
design also covers a call that began on a phone.

A person can move a running call from a device to their phone. After that move
three controls stopped working for the people on the call:

1. The other person's tones do not reach the phone.
2. The other person cannot consult a third person in private.
3. The person on the phone cannot take the call back onto a device.

All three have one common origin. The running Session installs the phone itself
as a live line (`canonical_media/owner_telephone/line.rs`). The three controls
still look for a phone in the older registry and tables, which only the retired
replacement worker filled.

## What was run and what was only read

The test is `telephone_after_move.rs` in the `behaviour_telephone` suite. Its
control test runs the tone and the consultation before the move, and passes.

| Control | Result after the move | Where it stopped | How the cause is known |
| --- | --- | --- | --- |
| Tone | operation `failed`, `not-recipient`, no recipients | `Runtime` tone work in `canonical_native_dtmf.rs` | Result run. Cause read, not traced: recipients came from `initial_dtmf_targets` and `established_dtmf_targets`, and only the retired worker fills `telephone_targets`. |
| Consultation | `forbidden` at admission | `transitions/authority.rs`: `current_admission` → `add_connection` → `adapter_slot` | Run under a debugger. The backtrace ends in `adapter_slot`. |
| Moving back | `forbidden` at admission | `canonical_transitions/replacement.rs`: `capture` → `controller`, reading `submit.old` | Run under a debugger. The backtrace ends where only a native media entry is accepted. |

For consultation and moving back only the first refusal is proven. The later
refusals listed below were found by reading. There may be more behind them.

The SQL tables `endpoints` and `devices` are empty in a serving installation
(see "Tones"). The endpoint checks for these two controls in
`private_consultation.rs`, `sip_consultation.rs` and `transitions/authority.rs`
already read the live endpoint directory first. New checks must do the same.

## Common approach

Reuse the live phone that the Session already publishes. Add no Session state,
no table, no new state machine and no timer.

- The Session's publications already hold each committed phone as a weak link
  to its live line, with its attachment generation. A lookup returns a phone
  only if its publication has committed, its Session is open, its attachment
  is active at the same generation, and its line is still present.
- The Store gets a new kind of phone, **installed**. It carries the names of
  the phone and three live vetoes: the pair of members, the route account's
  credential, and the verified endpoint. It grants nothing. Each read checks
  the current route account, endpoint, device, membership, visibility, role
  and expiry again.
- The installed kind is its own type (`InstalledTelephoneOrigin`). Media,
  publication and consultation code takes other types, so it cannot use an
  installed phone by accident.
- The existing rows in `orchestration/connect.yaml` stay as they are:
  `ORCH-SIGNAL/dtmf.send`, `ORCH-CONSULT/*` and `ORCH-REPLACE/*`.
- Established audio never waits for any of these lookups or reads.

## Tones

Contract: U6-REQ-0187.

The tone work adds the installed phones of the same call to its recipients,
except the sender's own. The rest of the path is unchanged: one journalled
operation, one attempt per phone, and no resend.

The sender's authority must also cover the account behind the phone. The signed
command now includes the route owners named by the verified telephone endpoints
of the Session's members.

Those endpoints, and the endpoint in the shared route check
(`telephone_route_projection`), are read from the installation's live endpoint
directory. A serving installation keeps its endpoints and devices there. The
SQL tables `endpoints` and `devices` were empty in the running test server, so
a check that reads them refuses every phone. This was run and traced: both the
sender's authority and the route check stopped there first.

**Final check.** Immediately before the write the code takes a fresh authority
read of the phone and the sender. The journal commit that reserves the attempt
checks that the read and the line are still current. The write lease checks
both again at each write.

**During a private talk.** The pair's tones reach only the pair, and a phone
outside the pair exchanges no tones with it. The installed phone passes the
same private-pair check as every other phone
(`require_sip_native_pair_context`), in both directions. It runs again before
every digit, so it also stops a tone queued before the talk opened, and one
still waiting when it ends.

**A move that is not recorded yet.** A phone counts as on the call only through
a committed publication. While the journal's answer to the move is in doubt, the
phone gets no tone.

**The phone hangs up between the lookup and the send.** The line is retired and
the final check refuses. The attempt is recorded as not started, and the
operation fails. If the loss comes after the first byte may have left, the
outcome is recorded as unknown. In neither case is the tone sent again.

**Tones from the phone.** The original live line lacked a signal subscription.
The [line listener](../../crates/connect-service/src/canonical_media/owner_telephone/line.rs#L210)
now registers the installed SIP leg and passes each observation to `enqueue_received_dtmf`.
The [Linux tests](../../crates/connect-server/tests/behaviour/telephone_after_move.rs#L765)
at `2aa20eb2d` verified the first digit after success and the receive-only restriction.
Losing the subscription leaves the audio call running.

## Private consultation with a phone in the call

This is one design for two kinds of phone:

- **A call that began on a phone.** The server called the person's phone when
  they were invited.
- **A call that moved to a phone.** The person joined on a device and then
  moved the running call to their phone.

Either phone can have either place in a consultation: it waits on hold (the
retained party), or it is one of the two people who talk in private (the
primary). `docs/developer/private-sip-primary-store.md` describes a phone as
the primary as supported.

### What happens today

| Phone | On hold | One of the private pair |
| --- | --- | --- |
| Call began on it | Accepted. | Accepted. `place` in `private_consultation/session.rs` finds a device or this kind of phone, for admission of the answer and for the private leg alike. |
| Call moved to it | Accepted. It waits through the private talk and gets the call back. | Accepted, when its own person asks. |

**How the Store finds a moved phone that waits.** Nothing is passed beside the
call and nothing is stored. `transitions/waiting_telephone.rs` asks the live
Session through `ConsultationOwner`, at admission, when the consulted person
answers, and again under the Store read that authorizes the switch and the return.
The service answers from the published line (`canonical_consultation/live.rs`), and
answers `authority-busy` while two lines carry the name, which passes. The Store
then checks by itself that the line belongs to this Session and conversation, that
it is the party that waits, and that its route account, endpoint, device and member
are current.

**How it is held.** The plan and the switch take the line as one more telephone of
the scene (`SipAudienceLeg::Installed`), with the receiver revision and the codec
that Core reports for it. Core's own publication keeps the private pair and the
telephone apart, as it does for everybody outside the pair. The line's two lock-free
audio routes stay as they are and are valid again after the return.

**As the one who asks.** The private route of the pair names the line
(`SipCutPeer::Installed`) and is sealed before the switch like that of every other
phone. While the pair talks, packets of the line are answered by that route alone; its
public routes come back with the return. The end of the line ends the private routes.

**What is recorded.** The consultation's record names the telephone as
`installed-sip` with its Session, call and generation. The Session owns its stream
revision, so none is written to the journal. After a restart no line is live, and
the record alone never brings a telephone back.

**Handing the call on.** The call of a moved phone cannot be handed to the consulted
person. The request is refused `forbidden` at admission, because the Store looks for
a moved phone only for a consultation, and the private talk goes on.

**When the server itself would call or start the consultant.** It does neither, while
the call has a moved phone. This is a limit of today: a consultant on a telephone that
the server calls, and an assistant that the server hosts, cannot be consulted then.
`require_answerable` in `canonical_consultation/live.rs` ends the consultation
`native-consultation-not-applied` before anything rings or starts, and the call goes on.
A talk with both kinds of telephone, or with a hosted assistant, is not proven.

### Dependency on the phone audio fix

This part builds on draft PR 23 (branch `claude/project-thread-54zfd5`, read at
e795623a8). Without it, `canonical_consultation.rs` takes the private seal only
when both private members are on devices. With a phone in the pair the lock-free
private route is never installed. Every phone packet then asks the Store, and
audio stops while the Writer or SQL is held (OPS-001).

With the fix:

- The seal is always taken, once the preparation has started and before the
  Core cut.
- It reads the facts of each private pair of a phone and a device on one
  snapshot. The cut then installs the pair without SQL and without the Writer.
- The pair is checked again against the held read, in both directions.

**What it covers, and what this design adds.** The fix covers a phone in the
private pair, for the two kinds the Store already knows (`SipCutPeer::Initial`
and `Established`). A phone that began the call is one of these, so it gets the
lock-free route as soon as `register` accepts it. A phone that moved in is the
third kind, `SipCutPeer::Installed`. Its facts come from the live line, and the
same seal prepares it.

**A phone on hold is not in the private pair,** so it has no private route. It
must hear the hold treatment, and its own packets must be refused from memory,
without asking the Store. At the return it must get its public lock-free routes
back in the same cut. PR 23 does not change the return, so this needs its own test.

Until that fix is merged, this work does not edit:

- connect-service: `canonical_consultation.rs`, `canonical_media.rs`,
  `canonical_media/consultation.rs`,
  `canonical_media/established_native/private_rtp.rs`
- connect-store: `peer_authority.rs`, `sip_established.rs`,
  `sip_established/private_audio.rs`, `peer_authority/connection_media.rs`, and
  the files it changes under `peer_authority/connection_media/`, which include
  `consultation.rs`, `consultation_origin.rs` and
  `established/private_consultation.rs`

### Who holds the phone

The consultation never owns the phone. It names it and checks it.

| | Began on a phone | Moved to a phone |
| --- | --- | --- |
| Holds the SIP call | The initial call's worker (`initial_telephone.rs`) | The Session's live line (`owner_telephone/line.rs`) |
| How the Store finds it | Its signed journal slot, through `sip::issued_by_owner` | The installed origin, which the service takes from the Session's own publication |
| Counts as current while | The slot is retained: accepted, answered, connected, not cancelled or retired, same generation | The line is present, attached at the same generation, and its three vetoes hold |

The live line is enough proof that a moved phone is on the call, on two
conditions:

- **Its source.** The Store is given the phone from the Session's own committed
  publication, and only while `Line::active()` holds: the Session still has the
  attachment active at the same generation. While the journal's answer to the
  move is in doubt, the phone is not on the call. A request may name a connection, but no field of a request can
  supply the phone, its call or its generation.
- **Its time.** Presence, generation and vetoes are checked again inside the
  final cut, and not only before it. That includes a new move of the same person
  that commits between the seal and the cut. If any of them changed, the cut is
  refused and the call stays as it was.

After the cut, private audio stops because of the line's own end event. No
packet depends on a later lookup.

Right after a move the old device can still be closing, so one person can have
two lines. The lookup matches the connection and the generation. If two
candidates remain, it refuses and never takes the first.

One lookup replaces `native_slot`. It returns the same names for a device, a
phone that began the call, and a phone that moved in: connection, runtime
connection, participant, identity, epoch, endpoint and generation. Admission,
`current_parent` and `register` all use it, so they cannot disagree again. The
consultation's origin carries the installed phone's names and vetoes. It does
not keep the phone, its media or its permission alive.

### How each person is heard

- **Phone in the private pair.** The phone and the consulted person hear each
  other. The retained party hears the hold treatment. The seal pins the phone's
  exact call, generation, member epoch and route account. Each direction is
  checked separately: the route account must be allowed to receive, and both
  sides must allow the other as a recipient.
- **Phone on hold.** It hears the hold treatment and none of the private audio.
  Nothing it says reaches the private pair.
- **Afterwards.** The return restores the same phone, on the same SIP call and
  at the same generation, and does not dial again. A phone that was replaced or
  lost its route account during the talk gets no return edge, and the return
  says that it left. The consulted person gets no return edge.
- **When the talk ends by itself** (`consultant-fenced`). The cut that restores
  the original call also installs the public routes of a phone on hold.
  Otherwise that phone would stay silent.

The consulted person joins on their own device. Calling the consulted person's
phone is a separate path (`SIP candidate`) and does not change here.

### What ends it

The existing rows in `orchestration/connect.yaml` decide this. No row is added.

| Event | Row | Result |
| --- | --- | --- |
| Someone returns to the call | `ORCH-RETURN/*` | The original programmes come back |
| The phone in the private pair hangs up | `ORCH-CONSULT/agent-fenced` | The consultation ends. The consulted leg is discarded. The retained party is told they are alone. |
| The consulted person leaves | `ORCH-CONSULT/consultant-fenced` | The consultation ends and the original call comes back |
| The phone on hold hangs up | `ORCH-CONSULT/remote-fenced` | The private talk goes on. The phone's place is fenced. A later return reports that it left. |
| Any phone leaves before the cut | `connection-ended-*` and `party-fenced-*` | The preparation is discarded and the original programmes never changed |

**Gap found by reading.** No Rust code names the three fence rows. Today the
service records `primary-ended`, `remote-ended` or `consultant-ended` only
while it waits for the first private audio. What the server does when someone
leaves later was not traced. The implementation must start with a test for each
row, for devices as well as phones. If the device cases fail too, that is a
separate fault and will be reported before any code is written for it.

### What happens on revocation

- **Route account, endpoint, device or membership of the phone is revoked.**
  The phone is no longer current. Before the cut, the consultation is refused.
  After it, the phone's packets stop at once through the local fence, its holder
  hangs up, and the matching row above applies. The private audio never moves to
  someone else.
- **The phone loses only its listen or talk permission.** Only that direction
  stops. The call stays up.
- **The consulted person or their credential is revoked.** Their packets stop,
  and `consultant-fenced` applies.
- **The credential that started the consultation ends.** The private talk goes
  on, as `private-sip-primary-store.md` says. A return needs a current one.

### Final check and hang-up during the commit

Just before the Core cut that changes who hears whom, the code checks the
command's authority, both private members, the phone's fresh read and the
unchanged Session revision. The phone's presence, generation and vetoes are
checked again inside the cut.

If the phone hangs up between the lookup and the cut, the cut is refused. The
operation settles as `failed`, by row `ORCH-OPERATION/not-applied`. It is not
`cancelled`, because nobody asked to cancel it. This holds only when Core refused
before it changed anything. If Core answers `EffectPossible`, the operation
settles as `unknown`, also when the phone hung up at that moment. If the outcome of the cut is not
known, the existing `consult.unknown` row applies: the original cut is
reconciled and never repeated. The phone is not called again.

### Commits

1. A phone that began the call as the primary. This restores documented
   behaviour and needs no contract change.
2. A moved phone as one of the private pair. This also restores documented
   behaviour: `docs/developer/private-sip-primary-store.md` describes private
   pairs for "initial and committed SIP" calls. A completed move to a phone is
   a committed SIP call.
3. A moved phone on hold, with its contract sentence, in a commit that can be
   reverted alone. Built. The text in `contracts/private-consultation.md` is
   still to be approved. Until then it describes the behaviour before this
   change. The proposal was: "A telephone that a completed move put on the call
   may be the retained party. It hears the hold treatment and none of the private
   audio, and the same telephone resumes when the consultation ends."

## Moving back to a device

Contract: `contracts/device-replacement.md`. A move from telephone to native
keeps the member, epoch, Session and retained connection, and raises the
generation. "Until commit, the telephone remains the speaking route."

Steps:

1. `controller()` in `canonical_transitions/replacement.rs` resolves the source
   either as a native entry or as an installed phone. `RuntimeController.source`
   gets the same two kinds.
2. The membership capture reads the source's participant and epoch from either
   kind. The retained party stays native.
3. `NativeMove::capture`, `current_member` and `reserve` accept the installed
   phone as the source. For it, "current" means that the line is present and
   its attachment is active at the original generation.
4. The new device prepares in private, as in a native move. The phone keeps
   speaking.
5. After the commit, `Line::end` hangs up the old phone. Cleanup is settled
   only when the adapter confirms that the SIP leg is gone.

Moving from one phone to another, or moving while a consultation is open, stays
refused.

**Final check.** The commit's existing guard runs last, inside the cut: the
deadline, the controller's credential, the pair of members and the new endpoint.
For a phone source it also checks the line's presence, its generation and its
vetoes, which include the route account's credential.

**The phone hangs up between the lookup and the commit.** The source is gone, so
the commit is refused, the operation settles as `failed` by the same row as
above, and the prepared device is discarded. The new device does not inherit the ended place in the call. If the commit already happened, the
hang-up is the expected end of the old leg and changes nothing.

**The commit is in doubt.** Neither side is ended on a guess. After a restart at
most one of the two may speak, and nobody is called again.

**Open gap: a call that began on a phone.** This design moves back only a phone
that moved in. The contract does not exclude the other kind: the paragraph on a
telephone-to-native move in `contracts/device-replacement.md` (line 1024) makes
no difference between them. Until that case is designed, the move is refused,
and a test expects the refusal.

## Every place that needs the installed kind

Done with tones:

- connect-store: `transitions/telephone_signals.rs` and
  `telephone_signals/installed.rs`, `peer_authority/native_streams.rs`
- connect-service: `canonical_sip_signal.rs`, `canonical_native_dtmf.rs`,
  `canonical_native_dtmf/gateways.rs`, `session_runtime/publications.rs`

Tones from the installed line also use
`canonical_media/owner_telephone/line.rs`, `session_runtime/replace/settlement.rs`,
`canonical_received_dtmf.rs` and the Store's `transitions/received_dtmf.rs`.

Consultation, found by reading. Files marked * wait for the audio fix:

- connect-service: `canonical_consultation.rs`*,
  `canonical_media/consultation.rs`*, `canonical_consultation_return.rs`,
  `canonical_media/telephone.rs`, `canonical_media/sources.rs`,
  `canonical_media/reconciliation/scene.rs`, `canonical_media/streams.rs`,
  `canonical_media/streams/source_preflight.rs`, `canonical_media/roles.rs`
- connect-store: `transitions/authority.rs` (`add_connection`,
  `retained_ready`), `connection_control/private_consultation.rs`,
  `private_consultation/session.rs` (`native_slot`, `register`), and under
  `peer_authority/connection_media/`: `consultation.rs`*,
  `consultation_origin.rs`*, `consultation_sip.rs`,
  `consultation_sip/origins.rs`, `returns.rs`, `roles.rs`. Any of these that
  the audio fix also changes waits as well.

Moving back, found by reading:

- connect-service: `canonical_transitions/replacement.rs`,
  `canonical_media/owner_move.rs`, `canonical_media/owner_retirement.rs`,
  `canonical_media/sip_installed/retained.rs`, `canonical_replacement.rs`
- connect-store: `runtime_membership/controller.rs` and the `RuntimeController`
  type

## Tests

Must pass at the end, both in `gate6_canonical_runtime`:

- `production_moved_sip_received_private_audience_and_return_keep_actual_lifetime`
- `production_telephone_source_returns_to_signed_native_generation_three_without_redial`

Also planned:

- The consultation and the moving-back case in `telephone_after_move.rs`. Both
  are ignored today and must be enabled by the commit that fixes them.
- For each kind of phone, audio continues both ways while the Writer and SQL
  are held. One case has the phone in the private pair, one has it resuming
  after hold.
- For each kind of phone on hold, no private audio reaches it and nothing it
  says reaches the private pair.
- For each kind of phone, one case for every row under "What ends it" and every
  point under "What happens on revocation".
- `production_initial_sip_primary_private_consultation_routes_only_its_registered_pair`,
  which is the test for a call that began on a phone.
- For each control: a phone that is not yet published, has ended, belongs to
  another member or another Session, has a revoked route account, or whose
  member was removed. Each is refused with no effect.
- A phone that only the request names is refused.
- For each control, a lost presence, a newer generation or a veto that appears
  between the last check and the cut refuses the cut. The call stays as it was.
- For each control, a hang-up before the cut settles the operation as `failed`.
- **Owed, not written yet:** a newer generation of the phone that appears between
  the last check and the cut. Nothing outside the server can cause it on
  purpose, so this test is written together with the code, for each control.
- Moving back a call that began on a phone is refused.
- `agent-fenced` and `consultant-fenced` after the first private audio, on
  devices first. These come before any product code.
- Tones across a private talk, in both directions, and queued at its start and
  at its end.
- A refused cut settles as `failed`, and `EffectPossible` settles as `unknown`,
  also when the phone hangs up at that moment.
- Two lines for one person, a second move between the seal and the cut, and a
  return after the phone was replaced or lost its route account.
- A phone on hold is heard again after the consulted person leaves.
- Moving back with a disputed commit, followed by a restart.

## Answers from the review

Both validators approved the approach. The adversarial validator's conditions
are part of the sections above. A moved phone as the primary waits for PR 23
and gets a contract sentence of its own: "A telephone that a completed move put
on the call may be the primary. The pair is bound to that exact call and
generation; another line of the same person never joins it."

1. The live line is enough proof, on the two conditions under "Who holds the
   phone".
2. A moved phone may be one of the two people who talk in private.
3. Moving back a call that began on a phone is an open gap, listed under
   "Moving back to a device".
