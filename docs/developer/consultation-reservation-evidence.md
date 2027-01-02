# Consultation reservation evidence

The [master index](connect-contract-master.html) tracks each v3 rule separately.
At `d4abcc9dc` both [YAML-268](validation/rules.html#YAML-268) scenarios passed
on Ubuntu ARM64. Two independent reviewers checked the three decisions in each
log against the [receipt](connect-consultation-server-proof.json). The receipt
establishes execution. The table below describes the assertions in each case.

## Departure during reservation

[Private consultation](../../contracts/private-consultation.md#when-the-remote-leaves)
requires abandonment if the remote leaves during reservation. The
[presence contract](../../contracts/connect-events.md#participant-connected-presence)
requires a verified departure. Missing audio alone is insufficient.

The [server suite](../../crates/connect-server/tests/behaviour_consultation_reservation.rs)
uses the existing signed QUIC fixture and the installed consultation writer.
[Both scenarios](../../crates/connect-server/tests/behaviour/reservation_loss.rs)
pause the [real append](../../crates/connect-store/src/transitions/consultation_owner.rs#L218)
after the Session decides. They close the retained caller's physical client,
require the original to become abandoned before releasing the writer, and match
the exact decision sequence and original record.

| Selector in `behaviour_consultation_reservation` | Required ordered ORCH-CONSULT decisions | Journal observation |
| --- | --- | --- |
| `reservation_loss::remote_loss_abandons_a_reservation_before_commit` | [session.consult-durable](../../orchestration/connect.yaml#L8213) → [anyone-gone-reserving](../../orchestration/connect.yaml#L10628) → [late-reservation](../../orchestration/connect.yaml#L8267) | The same record fails with `private-leg-ended` from `native-consultation`. |
| `reservation_loss::remote_loss_abandons_a_reservation_before_rollback` | [session.consult-durable](../../orchestration/connect.yaml#L8213) → [anyone-gone-reserving](../../orchestration/connect.yaml#L10628) → [reservation-absent](../../orchestration/connect.yaml#L8293) | The append fails. The [failed-write observer](../../crates/connect-store/src/transitions/consultation_owner.rs#L203) requires positive absence before the Session can free the reservation. |

The [native worker](../../crates/connect-service/src/canonical_native/worker.rs#L249)
requires adapter absence and the exact negotiation's retirement fact before
[projecting a closed physical peer](../../crates/connect-service/src/canonical_media/lifetime.rs#L204)
into the Session. The [attachment owner](../../crates/connect-service/src/session_runtime/attachments.rs#L489)
checks the registration and generation again. A live peer or a different
incarnation cannot supply this observation. The registry, retirement notice and
durable settlement retain their original commit ordering. The
[Session](../../crates/connect-session-runtime/src/session/consultation.rs#L532)
determines the lost party and the [service](../../crates/connect-service/src/canonical_consultation/live.rs#L262)
carries out the selected row. No test supplies a party-loss report.

## Two public server paths remain unproven

The current [admission](../../crates/connect-store/src/transitions/mod.rs#L305)
holds the [owner and Conversation writer scopes](../../crates/connect-store/src/transitions/admission.rs#L30)
and the Store connection through [publication and the synchronous reservation answer](../../crates/connect-store/src/runtime_membership/topology/attempts/control.rs#L1556).
The test pause preserves those locks. A second command waiting for them can
run after the reservation answer. It cannot supply a decision during the pause.

* [ORCH-CONSULT/cancel-reserving](../../orchestration/connect.yaml#L8373)
  requires current authorization and an exact original. A public cancellation
  needs a visible original and [mutation custody](../../crates/connect-store/src/transitions/admission.rs#L128).
  The [service receives cancellation](../../crates/connect-service/src/canonical_consultation/live.rs#L500)
  only after [the cancellation is recorded](../../crates/connect-store/src/transitions/consultation_owner.rs#L185).
  The [runtime guard test](../../crates/connect-session-runtime/src/session/consultation/tests.rs#L387)
  exercises the model directly. An observed `cancel-preparing` cannot qualify this row.
* [ORCH-CONSULT/withdrawn-reserving](../../orchestration/connect.yaml#L8535)
  requires a newer member epoch. [Directory reconciliation](../../crates/connect-service/src/session_runtime/membership_journal/host.rs#L716)
  [fences membership after durable binding loss](../../crates/connect-service/src/session_runtime/membership_journal/withdrawal.rs#L174).
  A public removal cannot commit past the held reservation. Closing the invited
  person's unused device does not advance that epoch. The [direct Session test](../../crates/connect-service/src/canonical_consultation/live.rs#L550)
  exercises epoch loss but does not demonstrate public dispatch.

Both rules stay open for server qualification. A new independent event source
would need evidence that it can meet these guards before the reservation answer.
Changing authorization, injecting a report, or reclassifying a preparing trace
would invalidate this evidence.


## Runtime guard coverage and server applicability

Six focused runtime cases passed at `5c3e194c2` on Linux ARM64, with zero
ignored. The test names predate some master numbers. Use the chart IDs and
the assertions when reviewing the links. None of these direct Rust calls
establishes a signed server path.

| Master row | Rust evidence | Server requirement |
| --- | --- | --- |
| [YAML-067](validation/rules.html#YAML-067) | [Ephemeral admission](../../crates/connect-session-runtime/src/session/consultation/tests.rs#L301) | The library permits an unrecorded consultation. [Gate 6](../connect-gate-6-implementation.html#L116) and [the admission contract](../../contracts/connect-operations.md#L74) require durable admission. Both [service](../../crates/connect-service/src/canonical_consultation/live.rs#L415) and [Store](../../crates/connect-store/src/transitions/handoff_control/chart.rs#L90) request the durable variant. |
| [YAML-187](validation/rules.html#YAML-187) | [Cancel during reservation](../../crates/connect-session-runtime/src/session/consultation/tests.rs#L387) | An authorized cancellation would need to reach the owner before the answer. The current command waits for the same writer. |
| [YAML-193](validation/rules.html#YAML-193) | [Withdrawal during reservation](../../crates/connect-session-runtime/src/session/consultation/tests.rs#L420) | A newer membership epoch must arrive before the answer. A physical departure alone selects another row. |
| [YAML-204](validation/rules.html#YAML-204) and [205](validation/rules.html#YAML-205) | [Guard checks](../../crates/connect-session-runtime/src/session/consultation/tests.rs#L920) and [issued cut](../../crates/connect-session-runtime/src/session/consultation/tests.rs#L841) | Require an applied switch, revocation of the same successor and the actual presence of the remote at [publication](../../crates/connect-service/src/session_runtime/attachments.rs#L300). Preserve the incumbent until the switch is confirmed. Never grant the revoked successor permission from a historical receipt. |
| [YAML-281](validation/rules.html#YAML-281) | [Move still running when the hold ends](../../crates/connect-session-runtime/src/session/consultation/tests.rs#L574) | Observe a real device move, confirmed agent departure and a reachable remote. [Presence](../../contracts/connect-events.md#participant-connected-presence) must reflect the resulting participant set. |

The original focused run log has SHA-256
`0254d8867295da752bbd4d598faa8b7dd2082bc067ccb477208d3ffe711b2dc2`.
Reproduce after dependency preparation in the Linux ARM64 checkout.

```sh
cargo test --offline --locked -p connect-session-runtime --lib -- \
  session::consultation::tests::yaml_67_ session::consultation::tests::yaml_185_ \
  session::consultation::tests::yaml_193_ session::consultation::tests::yaml_280_ \
  session::consultation::tests::yaml_204_ session::consultation::tests::linked_physical_ \
  --test-threads=1
```

## Confirmed agent departure during a move

The [signed pending move test](../../crates/connect-server/tests/behaviour_move_settled.rs)
passed at `c84ccf99c` on Ubuntu ARM64. The agent had a confirmed private consultation and a
pending device move. The actual return restored the caller with the agent. After the agent’s
QUIC connection closed, the Session selected [YAML-281](validation/rules.html#YAML-281).
The move failed, the return completed and the authorized snapshot showed only the caller.
The [receipt](connect-consultation-server-proof.json) records the seven decisions in order.
The two reviewers checked the same original, exact test and 42 source digests. This trace
does not measure continuous audio during the switch. The evidence for 067, 187, 193, 204
and 205 remains separate.

## Credential loss after a linked handoff

Both [signed cases](../../crates/connect-server/tests/behaviour_handoff_revocation.rs)
passed on Linux ARM64 at `3600d2600`. Each allowed the real physical switch,
held its report, then withdrew the enrolled incoming credential. Both admissions and
the final decision in each trace belong to that consultation. The caller-gone case
selected [YAML-204](validation/rules.html#YAML-204) after the remote fence.
The caller-present case selected [YAML-205](validation/rules.html#YAML-205).
An ordinary disconnect cannot substitute for permission loss. A later withdrawal
of an old signer cannot revoke an already renewed physical lease.

The tests checked the signed replay of the original operation. The caller-present
test checked the absence of the three audio markers during a bounded receive window.
It did not verify receipt of a separate remote-alone notification. Both traces
are pinned in the [execution receipt](connect-consultation-server-proof.json).
The server gaps still awaiting evidence are 067, 187 and 193.

## Why the signed service selects different rows

[The admission check](../../scripts/check-consultation-admission.py) compares the
typed callers, chart and master with the recorded signed sequence. The signed
path enters reservation through YAML-181 and requires YAML-182 before private
preparation. Direct YAML-067 bypasses durable admission. The checker keeps that
library case separate. Recheck on the Linux guest with
`python3 -B scripts/check-consultation-admission.py`.

The [commit path](../../crates/connect-store/src/runtime_membership/topology/attempts/control.rs#L1547)
calls the Session decision, commits or rolls back, publishes the control and
reports success before the authorized request returns. The
[retained guard](../../crates/connect-service/src/credential_binding.rs#L229)
preserves the same authority across this work. Another signed cancel or a
newer membership epoch cannot acquire that writer between admission and the
reservation reply. A disconnect has its own rule. Releasing the writer early
would require fencing invitation, replay and worker execution until settlement.
YAML-187 and YAML-193 remain library cases without signed qualification.
