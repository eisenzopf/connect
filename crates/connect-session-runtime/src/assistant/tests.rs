//! One test per rule of the assistant module, each with its counter-case.
use super::*;
use crate::binding::{
    CredentialId, DeviceId, IdentityId, KeyId, PreparationId, ResourceId, Resources, SubjectKind,
};
use crate::ids::TenantId;

pub(super) fn tenant() -> TenantId {
    TenantId::new("tenant").unwrap()
}

pub(super) fn binding(credential: &str, until: u64) -> Binding {
    Binding {
        tenant: tenant(),
        identity: IdentityId::new("owner").unwrap(),
        credential: CredentialId::new(credential).unwrap(),
        key: KeyId::new(credential).unwrap(),
        device: DeviceId::new(credential).unwrap(),
        source_expires_at: until,
        resources: Resources::new([ResourceId::new("listener").unwrap()]).unwrap(),
        preparation: PreparationId::new(format!("prep-{credential}")).unwrap(),
    }
}

pub(super) fn credential(id: &str) -> Subject {
    Subject {
        tenant: tenant(),
        kind: SubjectKind::Credential(CredentialId::new(id).unwrap()),
    }
}

pub(super) fn key(operation: &str) -> Key {
    Key {
        tenant: "tenant".into(),
        owner: "owner".into(),
        operation: operation.into(),
    }
}

pub(super) fn request(operation: &str, timing: Timing) -> Request {
    Request {
        key: key(operation),
        credential: "cred".into(),
        endpoint: "endpoint".into(),
        destination: Destination {
            conversation: "conv".into(),
            session: "sess".into(),
            connection: "conn".into(),
            generation: 1,
        },
        timing,
        expires_at: 10_000,
    }
}

fn admitted(a: &mut Assistants, operation: &str, timing: Timing) -> String {
    let delivery = format!("actx_{operation}");
    let Admit::New(intents) = a
        .admit(
            request(operation, timing),
            delivery.clone(),
            binding("cred", 50_000),
            0,
        )
        .unwrap()
    else {
        panic!("new")
    };
    assert!(matches!(
        &intents[..],
        [Intent::Accept {
            command: SESSION_COMMAND,
            ..
        }]
    ));
    a.accepted(&delivery).unwrap();
    delivery
}

fn finish(intents: &[Intent]) -> &Receipt {
    match intents.last() {
        Some(Intent::Finish { receipt, .. }) => receipt,
        other => panic!("expected a finish, got {other:?}"),
    }
}

fn live(a: &mut Assistants, d: &str) {
    a.begin_create(d).unwrap();
    a.committed(d, EffectKind::Create).unwrap();
    a.created(d, "ref-1").unwrap();
    a.begin_export(d).unwrap();
    a.committed(d, EffectKind::Export).unwrap();
    a.delivered(d).unwrap();
}

#[test]
fn success_runs_create_export_end_and_finishes_once_with_the_whole_receipt() {
    let mut a = Assistants::new();
    let d = admitted(&mut a, "op", Timing::AfterCreation);
    let begin = a.begin_create(&d).unwrap();
    assert!(matches!(
        &begin[..],
        [Intent::BeginEffect { kind: EffectKind::Create, effect, .. }]
            if effect.id == format!("create_{d}") && effect.provider == PROVIDER
    ));
    let send = a.committed(&d, EffectKind::Create).unwrap();
    assert_eq!(send.kind, EffectKind::Create);
    let settle = a.created(&d, "ref-1").unwrap();
    assert!(
        matches!(&settle[..], [Intent::SettleEffect { confirmed: true, provider_ref: Some(r), .. }] if r == "ref-1")
    );
    a.begin_export(&d).unwrap();
    a.committed(&d, EffectKind::Export).unwrap();
    assert_eq!(a.delivered(&d).unwrap().len(), 1);
    assert_eq!(a.phase(&d), Some(Phase::Live));
    a.begin_end(&d).unwrap();
    a.committed(&d, EffectKind::End).unwrap();
    let out = a.closed(&d).unwrap();
    let receipt = finish(&out);
    assert_eq!(receipt.state, ReceiptState::Delivered);
    assert_eq!(receipt.failure_code(), None);
    assert_eq!(receipt.provider_ref.as_deref(), Some("ref-1"));
    assert_eq!(receipt.phase, ReceiptPhase::PostCreation);
    let l = receipt.lifecycle;
    assert!(l.creation_admitted && l.creation_confirmed && l.export_admitted);
    assert!(l.delivery_confirmed && l.cleanup_admitted && l.closed && !l.cleanup_uncertain);
    // Counter: nothing finishes twice and nothing begins after the finish.
    assert_eq!(a.closed(&d), Err(Refusal::OutOfOrder));
    assert_eq!(a.begin_end(&d), Err(Refusal::OutOfOrder));
}

#[test]
fn nothing_is_sent_before_its_effect_commits() {
    let mut a = Assistants::new();
    let d = admitted(&mut a, "op", Timing::AfterCreation);
    // Counter: a send permission without a begun effect is refused.
    assert_eq!(
        a.committed(&d, EffectKind::Create),
        Err(Refusal::OutOfOrder)
    );
    a.begin_create(&d).unwrap();
    // The answer cannot arrive before the send was permitted.
    assert_eq!(a.created(&d, "ref"), Err(Refusal::OutOfOrder));
    a.committed(&d, EffectKind::Create).unwrap();
    // Counter: one commit permits one send.
    assert_eq!(
        a.committed(&d, EffectKind::Create),
        Err(Refusal::OutOfOrder)
    );
}

#[test]
fn a_create_cannot_begin_before_the_accept_commits() {
    let mut a = Assistants::new();
    let d = "actx_x".to_owned();
    a.admit(
        request("x", Timing::AfterCreation),
        d.clone(),
        binding("cred", 50_000),
        0,
    )
    .unwrap();
    assert_eq!(a.begin_create(&d), Err(Refusal::OutOfOrder));
    a.accepted(&d).unwrap();
    assert!(a.begin_create(&d).is_ok());
}

#[test]
fn effects_follow_their_order_and_initialization_has_no_export() {
    let mut a = Assistants::new();
    let d = admitted(&mut a, "op", Timing::AfterCreation);
    assert_eq!(a.begin_export(&d), Err(Refusal::OutOfOrder));
    assert_eq!(
        a.begin_end(&d),
        Err(Refusal::OutOfOrder),
        "nothing to end yet"
    );
    let i = admitted(&mut a, "init", Timing::Initialization);
    a.begin_create(&i).unwrap();
    a.committed(&i, EffectKind::Create).unwrap();
    a.created(&i, "ref-i").unwrap();
    assert_eq!(a.begin_export(&i), Err(Refusal::OutOfOrder));
    assert!(
        a.delivered(&i).unwrap().is_empty(),
        "no export effect to settle"
    );
    a.begin_end(&i).unwrap();
    a.committed(&i, EffectKind::End).unwrap();
    let out = a.closed(&i).unwrap();
    let r = finish(&out);
    assert_eq!(r.phase, ReceiptPhase::Initialization);
    assert!(r.lifecycle.export_admitted && r.lifecycle.delivery_confirmed);
}

#[test]
fn an_unanswered_create_finishes_uncertain_and_is_never_resubmitted() {
    let mut a = Assistants::new();
    let d = admitted(&mut a, "op", Timing::AfterCreation);
    a.begin_create(&d).unwrap();
    a.committed(&d, EffectKind::Create).unwrap();
    let out = a.create_unknown(&d).unwrap();
    // No settle: the attempt stays Submitting for restart recovery.
    assert_eq!(out.len(), 1);
    let r = finish(&out);
    assert_eq!(r.state, ReceiptState::Uncertain);
    assert_eq!(r.problem, Some(Problem::Unknown));
    assert!(r.lifecycle.creation_admitted && !r.lifecycle.creation_confirmed);
    assert_eq!(r.failure_code(), Some("provider-outcome-unknown"));
    // Counter: no second create and no end without a reference.
    assert_eq!(a.begin_create(&d), Err(Refusal::OutOfOrder));
    assert_eq!(a.begin_end(&d), Err(Refusal::OutOfOrder));
}

#[test]
fn a_rejected_create_settles_failed_and_finishes_without_an_end() {
    let mut a = Assistants::new();
    let d = admitted(&mut a, "op", Timing::AfterCreation);
    a.begin_create(&d).unwrap();
    a.committed(&d, EffectKind::Create).unwrap();
    let out = a.create_rejected(&d).unwrap();
    assert!(matches!(
        &out[0],
        Intent::SettleEffect {
            confirmed: false,
            ..
        }
    ));
    let r = finish(&out);
    assert_eq!(
        (r.state, r.problem),
        (ReceiptState::Failed, Some(Problem::Rejected))
    );
    // Counter: nothing was created, so the receipt is not closed.
    assert!(!r.lifecycle.closed && !r.lifecycle.cleanup_admitted);
}

#[test]
fn a_lost_export_answer_is_reported_and_never_exported_again() {
    let mut a = Assistants::new();
    let d = admitted(&mut a, "op", Timing::AfterCreation);
    a.begin_create(&d).unwrap();
    a.committed(&d, EffectKind::Create).unwrap();
    a.created(&d, "ref").unwrap();
    a.begin_export(&d).unwrap();
    a.committed(&d, EffectKind::Export).unwrap();
    assert!(
        a.not_delivered(&d, Problem::Unknown).unwrap().is_empty(),
        "stays Submitting"
    );
    // Counter: the export cannot begin again.
    assert_eq!(a.begin_export(&d), Err(Refusal::OutOfOrder));
    a.begin_end(&d).unwrap();
    a.committed(&d, EffectKind::End).unwrap();
    let out = a.closed(&d).unwrap();
    let r = finish(&out);
    assert_ne!(r.state, ReceiptState::Delivered);
    assert_eq!(r.problem, Some(Problem::Unknown));
    assert!(r.lifecycle.export_admitted && !r.lifecycle.delivery_confirmed);
}

#[test]
fn a_provider_reference_is_captured_once() {
    let mut a = Assistants::new();
    let d = admitted(&mut a, "op", Timing::AfterCreation);
    a.begin_create(&d).unwrap();
    a.committed(&d, EffectKind::Create).unwrap();
    assert_eq!(a.created(&d, "bad ref"), Err(Refusal::InvalidReference));
    a.created(&d, "ref").unwrap();
    assert_eq!(a.created(&d, "other"), Err(Refusal::OutOfOrder));
    assert_eq!(a.provider_ref(&d), Some("ref"));
}

#[test]
fn the_same_operation_answers_its_delivery_and_another_binding_conflicts() {
    let mut a = Assistants::new();
    let d = admitted(&mut a, "op", Timing::AfterCreation);
    assert_eq!(
        a.admit(
            request("op", Timing::AfterCreation),
            "actx_other".into(),
            binding("cred", 50_000),
            0
        ),
        Ok(Admit::Live {
            delivery: d.clone()
        })
    );
    let mut moved = request("op", Timing::AfterCreation);
    moved.destination.generation = 2;
    assert_eq!(
        a.admit(moved, "actx_other".into(), binding("cred", 50_000), 0),
        Err(Refusal::Conflict)
    );
    assert_eq!(
        a.admit(
            request("op", Timing::Initialization),
            "actx_other".into(),
            binding("cred", 50_000),
            0
        ),
        Err(Refusal::Conflict)
    );
    assert_ne!(
        request("op", Timing::AfterCreation).canonical(),
        request("op", Timing::Initialization).canonical()
    );
}

#[test]
fn a_cancel_is_acknowledged_pending_and_the_finish_carries_the_outcome() {
    let mut a = Assistants::new();
    let d = admitted(&mut a, "op", Timing::AfterCreation);
    let (ack, out) = a.cancel(&d).unwrap();
    assert_eq!(ack, CancelAck::Pending);
    assert_eq!(finish(&out).state, ReceiptState::Failed);
    // In flight: pending only, no finish until the effect answers.
    let e = admitted(&mut a, "op2", Timing::AfterCreation);
    a.begin_create(&e).unwrap();
    a.committed(&e, EffectKind::Create).unwrap();
    let (ack, out) = a.cancel(&e).unwrap();
    assert_eq!((ack, out.len()), (CancelAck::Pending, 0));
    a.created(&e, "ref").unwrap();
    // Counter: a cancelled session never exports, but still ends.
    assert_eq!(a.begin_export(&e), Err(Refusal::OutOfOrder));
    a.begin_end(&e).unwrap();
    a.committed(&e, EffectKind::End).unwrap();
    assert!(finish(&a.closed(&e).unwrap()).lifecycle.closed);
}

#[test]
fn a_deadline_before_any_effect_expires_and_during_one_times_it_out() {
    let mut a = Assistants::new();
    let d = admitted(&mut a, "op", Timing::AfterCreation);
    let e = admitted(&mut a, "op2", Timing::AfterCreation);
    a.begin_create(&e).unwrap();
    a.committed(&e, EffectKind::Create).unwrap();
    assert_eq!(a.next_deadline(), Some(10_000));
    // Counter: nothing is due before the deadline.
    assert_eq!(a.expire(9_999), Expired::default());
    let done = a.expire(10_000);
    assert_eq!(
        done.intents,
        vec![Intent::Expire {
            operation: key("op"),
            delivery: d.clone()
        }]
    );
    assert_eq!(done.timed_out, vec![e.clone()]);
    assert_eq!(a.begin_create(&d), Err(Refusal::OutOfOrder));
    let r = finish(&a.create_unknown(&e).unwrap()).clone();
    assert_eq!(r.problem, Some(Problem::Unknown));
}

#[test]
fn a_revocation_reaches_exactly_its_sessions_once() {
    let mut a = Assistants::new();
    let d = "actx_a".to_owned();
    a.admit(
        request("a", Timing::AfterCreation),
        d.clone(),
        binding("child", 50_000),
        0,
    )
    .unwrap();
    a.accepted(&d).unwrap();
    live(&mut a, &d);
    let other = admitted(&mut a, "b", Timing::AfterCreation);
    assert_eq!(a.revoke(credential("child"), 60_000, 1), vec![d.clone()]);
    assert!(a.fenced(&d) && !a.fenced(&other));
    // Counter: a second revocation of the same subject stops nothing.
    assert!(a.revoke(credential("child"), 60_000, 2).is_empty());
    // A fenced session may only end; its receipt keeps the delivery.
    assert_eq!(
        a.admit_update(&d, key("u"), "actx_u".into()),
        Err(Refusal::OutOfOrder)
    );
    a.begin_end(&d).unwrap();
    a.committed(&d, EffectKind::End).unwrap();
    assert_eq!(
        finish(&a.closed(&d).unwrap()).state,
        ReceiptState::Delivered
    );
    // A revoked credential cannot start a new session.
    assert_eq!(
        a.admit(
            request("c", Timing::AfterCreation),
            "actx_c".into(),
            binding("child", 50_000),
            3
        ),
        Err(Refusal::Forbidden)
    );
}

#[test]
fn a_source_lease_fences_at_its_deadline() {
    let mut a = Assistants::new();
    let d = "actx_a".to_owned();
    a.admit(
        request("a", Timing::AfterCreation),
        d.clone(),
        binding("cred", 500),
        0,
    )
    .unwrap();
    assert_eq!(a.next_deadline(), Some(500));
    assert!(a.expire(499).stopped.is_empty());
    assert_eq!(a.expire(500).stopped, vec![d.clone()]);
}

#[test]
fn updates_run_one_at_a_time_on_a_live_instance_with_their_own_effect() {
    let mut a = Assistants::new();
    let d = admitted(&mut a, "op", Timing::AfterCreation);
    // Counter: no update before the instance is live.
    assert_eq!(
        a.admit_update(&d, key("u1"), "actx_u1".into()),
        Err(Refusal::OutOfOrder)
    );
    live(&mut a, &d);
    let Admit::New(out) = a.admit_update(&d, key("u1"), "actx_u1".into()).unwrap() else {
        panic!()
    };
    assert!(matches!(
        &out[..],
        [Intent::Accept {
            command: UPDATE_COMMAND,
            ..
        }]
    ));
    // The same update key answers its delivery; a second update waits.
    assert_eq!(
        a.admit_update(&d, key("u1"), "actx_x".into()),
        Ok(Admit::Live {
            delivery: "actx_u1".into()
        })
    );
    assert_eq!(
        a.admit_update(&d, key("u2"), "actx_u2".into()),
        Err(Refusal::OutOfOrder)
    );
    // The instance's own key cannot be an update.
    assert_eq!(
        a.admit_update(&d, key("op"), "actx_y".into()),
        Err(Refusal::Conflict)
    );
    // Counter: the instance cannot end while an update is in flight.
    assert_eq!(a.begin_end(&d), Err(Refusal::OutOfOrder));
    let begin = a.update_accepted("actx_u1").unwrap();
    assert!(
        matches!(&begin[..], [Intent::BeginEffect { kind: EffectKind::Update(1), effect, .. }] if effect.id == format!("update_1_{d}"))
    );
    assert_eq!(
        a.update_answered("actx_u1", Ok(())),
        Err(Refusal::OutOfOrder)
    );
    a.committed("actx_u1", EffectKind::Update(1)).unwrap();
    let out = a.update_answered("actx_u1", Ok(())).unwrap();
    let r = finish(&out);
    assert_eq!(
        (r.state, r.phase),
        (ReceiptState::Delivered, ReceiptPhase::Update)
    );
    assert_eq!(r.parent.as_deref(), Some(d.as_str()));
    // An unknown update answer is reported, never resent.
    a.admit_update(&d, key("u2"), "actx_u2".into()).unwrap();
    a.update_accepted("actx_u2").unwrap();
    a.committed("actx_u2", EffectKind::Update(2)).unwrap();
    let out = a.update_answered("actx_u2", Err(Problem::Unknown)).unwrap();
    assert_eq!(out.len(), 1, "no settle for an unknown answer");
    assert_eq!(finish(&out).state, ReceiptState::Uncertain);
    assert!(a.begin_end(&d).is_ok());
}

#[test]
fn an_end_with_a_lost_answer_leaves_cleanup_uncertain() {
    let mut a = Assistants::new();
    let d = admitted(&mut a, "op", Timing::AfterCreation);
    live(&mut a, &d);
    a.begin_end(&d).unwrap();
    a.committed(&d, EffectKind::End).unwrap();
    let r = finish(&a.end_unknown(&d).unwrap()).clone();
    assert!(r.lifecycle.cleanup_uncertain && !r.lifecycle.closed);
    assert_eq!(r.state, ReceiptState::Delivered);
}

#[test]
fn remove_forgets_a_session_and_its_updates() {
    let mut a = Assistants::new();
    let d = admitted(&mut a, "op", Timing::AfterCreation);
    live(&mut a, &d);
    a.admit_update(&d, key("u"), "actx_u".into()).unwrap();
    a.remove(&d);
    assert!(a.is_empty() && a.update("actx_u").is_none() && a.next_deadline().is_none());
    assert!(matches!(
        a.admit(
            request("op", Timing::AfterCreation),
            "actx_new".into(),
            binding("cred", 50_000),
            0
        ),
        Ok(Admit::New(_))
    ));
}

#[test]
fn observation_memory_covers_only_a_live_delivered_instance_and_its_applied_updates() {
    let mut a = Assistants::new();
    let d = admitted(&mut a, "op", Timing::AfterCreation);
    // Counter: nothing before delivery, and nothing for an unknown session.
    assert_eq!(a.memory(&d), None);
    assert_eq!(a.memory("actx_none"), None);
    live(&mut a, &d);
    assert_eq!(a.memory(&d), Some(vec![d.clone()]));
    a.admit_update(&d, key("u1"), "actx_u1".into()).unwrap();
    // An accepted update that was not begun does not taint the memory.
    assert_eq!(a.memory(&d), Some(vec![d.clone()]));
    a.update_accepted("actx_u1").unwrap();
    a.committed("actx_u1", EffectKind::Update(1)).unwrap();
    // Counter: an update in flight may have changed it.
    assert_eq!(a.memory(&d), None);
    a.update_answered("actx_u1", Ok(())).unwrap();
    assert_eq!(a.memory(&d), Some(vec![d.clone(), "actx_u1".to_owned()]));
    a.admit_update(&d, key("u2"), "actx_u2".into()).unwrap();
    a.update_accepted("actx_u2").unwrap();
    a.committed("actx_u2", EffectKind::Update(2)).unwrap();
    a.update_answered("actx_u2", Err(Problem::Unknown)).unwrap();
    // Counter: an unknown update answer blocks the memory from then on.
    assert_eq!(a.memory(&d), None);
    // A refused export blocks it too; a begun end closes it.
    let mut c = Assistants::new();
    let g = admitted(&mut c, "op", Timing::AfterCreation);
    live(&mut c, &g);
    c.admit_update(&g, key("u1"), "actx_u1".into()).unwrap();
    c.update_accepted("actx_u1").unwrap();
    c.committed("actx_u1", EffectKind::Update(1)).unwrap();
    c.update_answered("actx_u1", Err(Problem::Rejected))
        .unwrap();
    assert_eq!(c.memory(&g), None);
    let mut e2 = Assistants::new();
    let h = admitted(&mut e2, "op", Timing::AfterCreation);
    live(&mut e2, &h);
    e2.begin_end(&h).unwrap();
    assert_eq!(e2.memory(&h), None);
    // A fence closes it too.
    let mut b = Assistants::new();
    let e = admitted(&mut b, "op", Timing::AfterCreation);
    live(&mut b, &e);
    b.revoke(credential("cred"), 60_000, 1);
    assert_eq!(b.memory(&e), None);
}

/// Ported from the dropped `native_assistant_context_updates` rules: an
/// instance holds at most 16 updates (ordinal 1..=16), and no update binds
/// once the instance's end was begun.
#[test]
fn updates_stop_at_sixteen_and_after_an_end_is_begun() {
    let mut a = Assistants::new();
    let d = admitted(&mut a, "op", Timing::AfterCreation);
    live(&mut a, &d);
    for n in 1..=16u16 {
        let u = format!("actx_u{n}");
        a.admit_update(&d, key(&format!("u{n}")), u.clone())
            .unwrap();
        a.update_accepted(&u).unwrap();
        a.committed(&u, EffectKind::Update(n)).unwrap();
        a.update_answered(&u, Ok(())).unwrap();
    }
    // Counter: the seventeenth is refused.
    assert_eq!(
        a.admit_update(&d, key("u17"), "actx_u17".into()),
        Err(Refusal::Capacity)
    );
    let mut b = Assistants::new();
    let e = admitted(&mut b, "op", Timing::AfterCreation);
    live(&mut b, &e);
    b.begin_end(&e).unwrap();
    // Counter: an update after the end was begun is refused.
    assert_eq!(
        b.admit_update(&e, key("late"), "actx_late".into()),
        Err(Refusal::OutOfOrder)
    );
}

/// The public receipt contract: an ended-before-acknowledgement or
/// unanswered export is uncertain; a refused or truncated one failed.
#[test]
fn an_unconfirmed_export_is_uncertain_and_a_refused_one_failed() {
    for (problem, state) in [
        (Problem::Incomplete, ReceiptState::Uncertain),
        (Problem::Unknown, ReceiptState::Uncertain),
        (Problem::Truncated, ReceiptState::Failed),
        (Problem::Rejected, ReceiptState::Failed),
    ] {
        let mut a = Assistants::new();
        let d = admitted(&mut a, "op", Timing::AfterCreation);
        a.begin_create(&d).unwrap();
        a.committed(&d, EffectKind::Create).unwrap();
        a.created(&d, "ref-1").unwrap();
        a.begin_export(&d).unwrap();
        a.committed(&d, EffectKind::Export).unwrap();
        a.not_delivered(&d, problem).unwrap();
        let r = finish(&a.closed(&d).unwrap()).clone();
        assert_eq!((r.state, r.problem), (state, Some(problem)), "{problem:?}");
    }
}

/// An update's receipt names its own problem: truncated failed; ended
/// first (incomplete) or unanswered is uncertain, and only an unanswered
/// export stays unsettled.
#[test]
fn an_update_answer_keeps_its_problem() {
    for (problem, state, settled) in [
        (Problem::Truncated, ReceiptState::Failed, true),
        (Problem::Incomplete, ReceiptState::Uncertain, true),
        (Problem::Unknown, ReceiptState::Uncertain, false),
    ] {
        let mut a = Assistants::new();
        let d = admitted(&mut a, "op", Timing::AfterCreation);
        live(&mut a, &d);
        a.admit_update(&d, key("u1"), "actx_u1".into()).unwrap();
        a.update_accepted("actx_u1").unwrap();
        a.committed("actx_u1", EffectKind::Update(1)).unwrap();
        let out = a.update_answered("actx_u1", Err(problem)).unwrap();
        assert_eq!(
            matches!(
                out.first(),
                Some(Intent::SettleEffect {
                    confirmed: false,
                    ..
                })
            ),
            settled,
            "{problem:?}"
        );
        let r = finish(&out);
        assert_eq!((r.state, r.problem), (state, Some(problem)), "{problem:?}");
    }
}
