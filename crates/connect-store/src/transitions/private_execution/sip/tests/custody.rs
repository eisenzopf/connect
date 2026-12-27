//! A call lost in a restart, on its own signed chain. The runtime "boot"
//! dialled it; every decision here is taken by a later one.
use super::*;

const LATER: &str = "later";
/// Every fixture step is recorded at second 10. The dial has no ring limit, so
/// it counts today's 180 s and twice 32 s.
const RINGING_OVER: i64 = 10 + 180 + 32 + 32;

fn apply_at(state: &mut State, action: Action, at: i64) -> Result<Data> {
    let b = state.call_basis(None, "record", &action)?;
    let old = state.sip.children.get("record");
    let d = Data {
        origin: b.origin.clone(),
        at,
        revision: old.map_or(1, |v| v.revision + 1),
        previous: old.map_or([0; 32], |v| v.seal),
        action,
        progress: None,
        notice: None,
    };
    let (child, progress, notice) = state.sip_step(&b, &d)?;
    let d = Data {
        progress,
        notice,
        ..d
    };
    let seal = d.sign(&Signer::new_from_slice(&[2; 32]).unwrap())?;
    // What the journal holds is what a later start reads.
    let body = serde_json::to_vec(&Signed { sip: d, seal }).unwrap();
    let signed: Signed = serde_json::from_slice(&body).unwrap();
    let copy: Signed = serde_json::from_slice(&body).unwrap();
    signed.sip.fact(body)?;
    state.sip.publish(signed.sip, child, seal);
    Ok(copy.sip)
}

struct Ask {
    operation: &'static str,
    revision: i64,
    text: &'static str,
    without_ring_limit: bool,
    outcome: &'static str,
    runtime: &'static str,
}

fn ask(state: &State) -> Ask {
    Ask {
        operation: "release-1",
        revision: state.sip.children["record"].revision,
        text: "The trunk console shows no call",
        without_ring_limit: true,
        outcome: "unresolved",
        runtime: LATER,
    }
}

fn release(state: &State, ask: &Ask) -> super::super::custody::Release {
    let child = &state.sip.children["record"];
    let mut intent = json!({"action":"reconcile","target_operation_id":child.start.operation,
        "outcome":ask.outcome,
        "release":{"expected_revision":ask.revision,"attestation":ask.text}});
    if ask.without_ring_limit {
        intent["release"]["without_ring_limit"] = json!(true);
    }
    let (digest, intent) = crate::transitions::digest(&intent).unwrap();
    serde_json::from_value(json!({
        "decision":{"record":format!("opr_{}", ask.operation),"command":"operation.reconcile",
            "operation":ask.operation,"digest":digest,"intent":intent,
            "result":{"target_operation_id":child.start.operation,"state_at_decision":child.state,
                "disposition":"custody_released","evidence_id":"obs_1"}},
        "credential":"caller_key","evidence":"obs_1","runtime":ask.runtime
    }))
    .unwrap()
}

fn action(state: &State, ask: &Ask) -> Action {
    Action::Release(Box::new(release(state, ask)))
}

fn released(state: &mut State, ask: &Ask) -> Result<Data> {
    let action = action(state, ask);
    apply_at(state, action, RINGING_OVER)
}

fn lost_dial() -> State {
    let mut s = submitted();
    apply(&mut s, Action::Fence).unwrap();
    s
}

fn lost_connected_call() -> State {
    let mut s = submitted();
    let answer = json!({"kind":"answered","runtime_connection_id":"core","call_id":"call",
        "codec":"g.711-mu"});
    let ready = json!({"connection_id":"connection","membership_epoch":1,
        "participant_id":"phone","device_id":"device","endpoint_id":"ep","generation":1,
        "stream_revision":1,"codec":"g.711-mu"});
    for action in [
        Action::Observe {
            codec: "g.711-mu".into(),
            observation: answer.to_string(),
            topology: Some(2),
        },
        Action::Accept("answer_record".into()),
        Action::Ready(ready.to_string()),
    ] {
        apply(&mut s, action).unwrap();
    }
    s
}

fn connection(state: &State) -> ConnectionState {
    let mut seen = None;
    state
        .visit_sip(None, |row, _, _, _| {
            assert!(seen.replace(row).is_none());
        })
        .unwrap();
    seen.unwrap()
}

/// The provider releases that keep the Session, and the occupied slots.
fn holds(state: &State) -> (usize, usize) {
    (state.sip.releases().count(), 1 - state.sip.retired)
}

#[test]
fn a_release_returns_the_slot_and_the_session_hold_and_keeps_the_outcome() {
    for (mut s, outcome) in [
        (lost_dial(), OperationState::Unknown),
        (lost_connected_call(), OperationState::Completed),
    ] {
        s.sip.check_restart(LATER).unwrap();
        assert_eq!(holds(&s), (1, 1));
        let ask = ask(&s);
        released(&mut s, &ask).unwrap();
        assert_eq!(holds(&s), (0, 0));
        s.sip.check_restart(LATER).unwrap();
        s.sip.check_restart("one-more").unwrap();
        let child = &s.sip.children["record"];
        assert_eq!(child.state, outcome);
        assert!(child.retired.is_none() && child.closure.is_none());
        // Something was sent, and that stays true.
        assert!(s.sip.spent("record"));
        assert!(child.view("cleanup").is_none());
        let (target, decision, ..) = &s.sip.decisions["opr_release-1"];
        assert_eq!(target, "record");
        assert_eq!(decision.result["disposition"], "custody_released");
        assert_eq!(decision.result["state_at_decision"], json!(outcome));
    }
}

#[test]
fn the_others_see_a_connected_phone_leave_once_and_never_the_text() {
    let mut s = lost_connected_call();
    let before = connection(&s);
    assert_eq!(before.state, "ready");
    let wanted = ask(&s);
    let data = released(&mut s, &wanted).unwrap();
    let after = connection(&s);
    assert_eq!(after.state, "retired");
    assert_eq!(after.revision, before.revision + 1);
    let notice = data.notice.unwrap();
    assert_eq!(notice.audience.len(), 2);
    assert_eq!(notice.connection.state, "retired");
    assert_eq!(notice.connection.revision, after.revision);
    let shown = serde_json::to_string(&notice).unwrap();
    assert!(!shown.contains(wanted.text));
    // A dial nobody answered was never announced, so its end is not either.
    let mut s = lost_dial();
    let wanted = ask(&s);
    assert!(released(&mut s, &wanted).unwrap().notice.is_none());
}

#[test]
fn after_a_release_only_a_cancel_is_accepted_and_nothing_returns_twice() {
    let mut s = lost_dial();
    let first = ask(&s);
    released(&mut s, &first).unwrap();
    let absent = json!({"kind":"owned-runtime-absent","generation":1,"call_id":"call",
        "runtime_connection_id":"core"});
    let second = Ask {
        operation: "release-2",
        ..ask(&s)
    };
    for refused in [
        Action::Retire(absent.to_string()),
        Action::Fence,
        Action::Signal("again".into()),
        action(&s, &ask(&s)),
        action(&s, &second),
    ] {
        assert!(apply_at(&mut s, refused, RINGING_OVER).is_err());
    }
    let revision = connection(&s).revision;
    let child = &s.sip.children["record"];
    let (state, disposition) = child.cancel_state();
    assert_eq!(
        (state, disposition),
        (OperationState::Unknown, "reconciliation_required")
    );
    let wire = json!({"action":"cancel","target_operation_id":child.start.operation});
    let (digest, intent) = crate::transitions::digest(&wire).unwrap();
    let cancel = native_control::Decision {
        record: "opr_cancel".into(),
        command: "operation.cancel".into(),
        operation: "cancel-1".into(),
        digest,
        intent,
        result: json!({"target_operation_id":child.start.operation,"state_at_decision":state,
            "disposition":disposition,"evidence_id":null}),
    };
    apply_at(&mut s, Action::Cancel(cancel), RINGING_OVER).unwrap();
    assert_eq!(holds(&s), (0, 0));
    assert_eq!(connection(&s).revision, revision);
}

#[test]
fn a_refused_release_changes_nothing() {
    type Change = fn(&mut Ask);
    let wrong: [Change; 8] = [
        |a| a.revision += 1,
        |a| a.revision -= 1,
        |a| a.without_ring_limit = false,
        |a| a.runtime = "boot",
        |a| a.runtime = "",
        |a| a.text = "two\nlines",
        |a| a.text = "",
        |a| a.outcome = "completed",
    ];
    for lost in [lost_dial, lost_connected_call] {
        for change in wrong {
            let mut s = lost();
            let mut wanted = ask(&s);
            change(&mut wanted);
            assert!(released(&mut s, &wanted).is_err());
            assert_eq!(holds(&s), (1, 1));
        }
        let mut s = lost();
        let early = action(&s, &ask(&s));
        assert!(apply_at(&mut s, early, RINGING_OVER - 1).is_err());
        assert_eq!(holds(&s), (1, 1));
    }
}

#[test]
fn a_dial_in_progress_or_never_sent_cannot_be_released() {
    let mut dialling = submitted();
    let wanted = ask(&dialling);
    assert!(released(&mut dialling, &wanted).is_err());
    let mut unsent = State::default();
    apply(&mut unsent, Action::Prepare(Box::new(invitation()))).unwrap();
    apply(&mut unsent, Action::Allocate("attempt".into())).unwrap();
    let wanted = ask(&unsent);
    assert!(released(&mut unsent, &wanted).is_err());
    dialling.sip.check_restart(LATER).unwrap();
    unsent.sip.check_restart(LATER).unwrap();
}

#[test]
fn a_receipt_that_claims_more_than_a_release_is_refused() {
    let mut s = lost_dial();
    let honest = serde_json::to_value(release(&s, &ask(&s))).unwrap();
    let read = |value| Action::Release(Box::new(serde_json::from_value(value).unwrap()));
    for (path, value) in [
        ("/decision/result/disposition", json!("already_terminal")),
        ("/decision/result/state_at_decision", json!("failed")),
        ("/decision/result/evidence_id", json!("obs_2")),
        ("/decision/command", json!("operation.cancel")),
        ("/decision/digest", json!("other")),
        ("/evidence", json!("")),
        ("/credential", json!("")),
    ] {
        let mut forged = honest.clone();
        *forged.pointer_mut(path).unwrap() = value;
        let refused = apply_at(&mut s, read(forged), RINGING_OVER);
        assert!(refused.is_err(), "{path}");
    }
    apply_at(&mut s, read(honest), RINGING_OVER).unwrap();
}

#[test]
fn a_ring_limit_is_kept_and_an_older_dial_reads_the_same() {
    let old = serde_json::to_value(invitation()).unwrap();
    assert!(
        old.get("ring_limit").is_none(),
        "old signatures still match"
    );
    let mut start = invitation();
    start.ring_limit = Some(20);
    let mut s = State::default();
    for step in [
        Action::Prepare(Box::new(start)),
        Action::Allocate("attempt".into()),
        Action::Allocated("core".into(), "call".into()),
        Action::Signal("eff".into()),
        Action::Fence,
    ] {
        apply(&mut s, step).unwrap();
    }
    let known = Ask {
        without_ring_limit: false,
        ..ask(&s)
    };
    let early = action(&s, &known);
    assert!(apply_at(&mut s, early, 10 + 20 + 63).is_err());
    let due = action(&s, &known);
    apply_at(&mut s, due, 10 + 20 + 64).unwrap();
}

/// A dial with a limit of 60 s from a trunk that the operator switched on. It
/// names the copy that made it.
fn unanswered_dial(ring_limit: Option<u32>) -> State {
    let mut s = State::default();
    let mut start = invitation();
    start.ring_limit = ring_limit;
    start.copy = Some("this-copy".into());
    start.policy.release_unanswered = true;
    (start.digest, start.intent) = crate::transitions::digest(
        &json!({"parent":start.source.parent,"target":"phone","policy":start.policy}),
    )
    .unwrap();
    start.public.as_mut().unwrap().origin.hash = start.digest.clone();
    apply(&mut s, Action::Prepare(Box::new(start))).unwrap();
    apply(&mut s, Action::Allocate("attempt".into())).unwrap();
    apply(&mut s, Action::Allocated("core".into(), "call".into())).unwrap();
    apply(&mut s, Action::Signal("eff".into())).unwrap();
    s
}

fn freed(change: impl FnOnce(&mut Value)) -> Action {
    let mut decision = json!({"evidence":"local_absence","runtime":LATER,"copy":"this-copy",
        "ring_limit":60});
    change(&mut decision);
    Action::Free(serde_json::from_value(decision).unwrap())
}

#[test]
fn the_servers_own_release_is_decided_again_whenever_it_is_read() {
    const OVER: i64 = 10 + 60 + 32 + 32;
    let mut s = unanswered_dial(Some(60));
    apply(&mut s, Action::Fence).unwrap();
    assert!(s.sip.unsettled.contains("record"));
    for (field, wrong) in [
        ("evidence", json!("obs_1")),
        ("runtime", json!("boot")),
        ("copy", json!("other-copy")),
        ("copy", json!("")),
        ("ring_limit", json!(30)),
    ] {
        let forged = freed(|decision| decision[field] = wrong);
        assert!(apply_at(&mut s, forged, OVER).is_err(), "{field}");
    }
    assert!(apply_at(&mut s, freed(|_| {}), OVER - 1).is_err());
    assert_eq!(holds(&s), (1, 1));
    apply_at(&mut s, freed(|_| {}), OVER).unwrap();
    assert_eq!(holds(&s), (0, 0));
    assert!(s.sip.unsettled.is_empty());
    let child = &s.sip.children["record"];
    assert_eq!(child.state, OperationState::Unknown);
    assert!(s.sip.spent("record"));
    // No person asked, so no answer to a request is kept.
    assert!(s.sip.decisions.is_empty());
    assert!(apply_at(&mut s, freed(|_| {}), OVER + 1).is_err());
}

#[test]
fn a_recorded_answer_or_a_running_dial_is_never_released_by_the_server() {
    // Not lost yet: the outcome is still open.
    let mut s = unanswered_dial(Some(60));
    assert!(apply_at(&mut s, freed(|_| {}), i64::MAX).is_err());
    let answer = json!({"kind":"answered","runtime_connection_id":"core","call_id":"call",
        "codec":"g.711-mu"});
    let observe = Action::Observe {
        codec: "g.711-mu".into(),
        observation: answer.to_string(),
        topology: Some(2),
    };
    apply(&mut s, observe).unwrap();
    apply(&mut s, Action::Fence).unwrap();
    assert!(apply_at(&mut s, freed(|_| {}), i64::MAX).is_err());
    assert_eq!(holds(&s), (1, 1));
    // Nobody knows how long a dial without a limit may ring.
    let mut s = unanswered_dial(None);
    apply(&mut s, Action::Fence).unwrap();
    assert!(apply_at(&mut s, freed(|_| {}), i64::MAX).is_err());
}

#[test]
fn a_dial_that_could_not_be_freed_does_not_hide_the_dials_of_other_tenants() {
    const OVER: i64 = 10 + 60 + 32 + 32;
    let mut s = unanswered_dial(Some(60));
    apply(&mut s, Action::Fence).unwrap();
    let mut other = (*s.sip.children["record"]).clone();
    other.tenant = "other-tenant".into();
    s.sip.children.insert("zz-other".into(), Arc::new(other));
    s.sip.unsettled.insert("zz-other".into());
    let due = |tried: &[&str]| {
        let tried = tried.iter().map(|id| id.to_string()).collect();
        s.sip
            .due_unanswered(None, "this-copy", LATER, OVER, &tried)
            .into_iter()
            .map(|(id, ..)| id)
            .collect::<Vec<_>>()
    };
    // One append takes the dials of one tenant.
    assert_eq!(due(&[]), ["record"]);
    // Whatever became of those, the next look reaches the other tenant.
    assert_eq!(due(&["record"]), ["zz-other"]);
    assert!(due(&["record", "zz-other"]).is_empty());
}
