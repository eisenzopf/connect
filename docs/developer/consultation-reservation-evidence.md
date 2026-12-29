# Consultation reservation evidence

The [master index](connect-contract-master.html) tracks each v3 rule separately.
The scenarios below are verification targets. They do not confer a Linux pass or
an independent review.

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
into the Session. The [attachment owner](../../crates/connect-service/src/session_runtime/attachments.rs#L424)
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
  requires a newer member epoch. [Directory reconciliation](../../crates/connect-service/src/session_runtime/membership_journal/host.rs#L719)
  [fences membership after durable binding loss](../../crates/connect-service/src/session_runtime/membership_journal/withdrawal.rs#L174).
  A public removal cannot commit past the held reservation. Closing the invited
  person's unused device does not advance that epoch. The [direct Session test](../../crates/connect-service/src/canonical_consultation/live.rs#L549)
  exercises epoch loss but does not demonstrate public dispatch.

Both rules stay open for server qualification. A new independent event source
would need evidence that it can meet these guards before the reservation answer.
Changing authorization, injecting a report, or reclassifying a preparing trace
would invalidate this evidence.
