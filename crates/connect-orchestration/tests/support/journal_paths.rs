//! Public normalized selectors, including failed, stale and ambiguous outcomes.
//! Use runtime groups, never the historical interpreter with superseded rows.
use super::*;
use connect_orchestration::{Decision, Effect};

fn decide(state: &State, name: &str, fail: &str) -> Decision {
    let (mut args, mut facts) = inputs(&chart(), name, 1, 1);
    // Time-sensitive moves must be observed before the original deadline.
    facts.insert("prepareDeadline".into(), Value::U64(2));
    if !fail.is_empty() {
        let slot = args.get_mut(fail).or_else(|| facts.get_mut(fail)).unwrap();
        *slot = match slot {
            Value::Bool(_) => Value::Bool(false),
            Value::Token(_) => Value::Token("wrong".into()),
            Value::U64(_) => Value::U64(2),
            _ => panic!("unexpected operand {fail}"),
        };
    }
    production_model()
        .decide_runtime(state, event(name), &args, &facts)
        .unwrap()
}

fn blocked(state: &State, name: &str, fail: &str, outcome: Outcome) {
    let d = decide(state, name, fail);
    assert_eq!(d.outcome, outcome, "{name} {fail}");
    assert_eq!(d.state, *state, "{name} {fail}");
    assert!(d.effects.is_empty(), "{name} {fail}");
}

fn scoped(region: &str, value: &str) -> State {
    production_model()
        .state_with([(region.into(), value.into())].into())
        .unwrap()
}

#[test]
fn solo_is_an_accepted_intent_and_activation_requires_each_participant() {
    let absent = production_model().initial_state();
    let solo = "session.invite:solo";
    for (field, guard) in [
        ("currentAuthority", "currentAuthority"),
        ("revision", "currentRevision"),
        ("reservedCapacity", "finiteCapacity"),
        ("soloIssuerOnly", "soloIssuerOnly"),
    ] {
        blocked(&absent, solo, field, Outcome::GuardRejected(guard));
    }
    blocked(&absent, "session.invite", "", Outcome::OutOfState);
    blocked(&absent, "session.open:solo", "", Outcome::OutOfState);
    assert!(
        connect_orchestration::typed::connection_selection::Event::from_id(event(
            "session.open:solo"
        ))
        .is_none()
    );
    let accepted = decide(&absent, solo, "");
    assert_eq!(accepted.outcome, Outcome::Transition("ORCH-INVITE/solo"));
    assert_eq!(accepted.effects, [Effect::JournalAcceptSoloIntent]);
    assert_eq!(
        accepted.state.get("Session.engagement"),
        Some("negotiating")
    );
    blocked(&accepted.state, solo, "", Outcome::OutOfState);
    blocked(
        &accepted.state,
        "session.invite:addressed",
        "hasInvitees",
        Outcome::GuardRejected("hasInvitees"),
    );
    let issue = decide(&accepted.state, "session.invite:addressed", "");
    assert_eq!(issue.effects, [Effect::JournalReserveInvitation]);
    assert_eq!(issue.state, accepted.state);
    for ready in ["public-connection-ready", "native-flow-observed"] {
        blocked(
            &accepted.state,
            ready,
            "allAcceptedReady",
            Outcome::GuardRejected("eligiblePublicConnections"),
        );
        let start = decide(&accepted.state, ready, "");
        assert_eq!(start.effects, [Effect::JournalStartSessionIfAbsent]);
        assert_eq!(start.state, accepted.state);
    }
    blocked(
        &accepted.state,
        "session.start-committed",
        "appliedWitness",
        Outcome::GuardRejected("appliedWitness"),
    );
    let active = decide(&accepted.state, "session.start-committed", "");
    assert_eq!(active.state.get("Session.engagement"), Some("active"));
}

#[test]
fn only_a_durable_admission_can_dispatch_shutdown_and_only_a_full_join_can_close() {
    let open = scoped("Conversation.lifecycle", "open");
    for old in ["conversation.close", "idle-expiry"] {
        blocked(&open, old, "", Outcome::OutOfState);
    }
    for empty in ["conversation.close:empty", "idle-expiry:empty"] {
        blocked(
            &open,
            empty,
            "ownedSetEmpty",
            Outcome::GuardRejected("ownedSetEmpty"),
        );
        let local = decide(&open, empty, "");
        assert_eq!(
            local.effects,
            [Effect::AuthorityCloseScope, Effect::JournalClose]
        );
        assert_eq!(local.state.get("Conversation.lifecycle"), Some("closing"));
    }
    let owned = "conversation.close:owned";
    blocked(
        &open,
        owned,
        "ownedSetNonempty",
        Outcome::GuardRejected("ownedSetNonempty"),
    );
    let admission = decide(&open, owned, "");
    assert_eq!(admission.effects, [Effect::JournalReserveClose]);
    blocked(
        &admission.state,
        "close.admitted",
        "appliedWitness",
        Outcome::GuardRejected("appliedWitness"),
    );
    blocked(
        &admission.state,
        "close.admission-refused",
        "definitelyNotApplied",
        Outcome::GuardRejected("notApplied"),
    );
    let refusal = decide(&admission.state, "close.admission-refused", "");
    assert_eq!(refusal.state, open);
    assert!(refusal.effects.is_empty());
    let joining = decide(&admission.state, "close.admitted", "");
    assert_eq!(
        joining.effects,
        [Effect::AuthorityCloseScope, Effect::WorkerEndOwnedSessions]
    );
    blocked(&joining.state, "close.admitted", "", Outcome::OutOfState);
    blocked(
        &joining.state,
        "close.admission-refused",
        "",
        Outcome::OutOfState,
    );
    for state in [&admission.state, &joining.state] {
        blocked(
            state,
            "conversation.closed-and-joined",
            "",
            Outcome::OutOfState,
        );
    }
    for (field, guard) in [
        ("custody", "correlated"),
        ("appliedWitness", "appliedWitness"),
        ("ownedSetJoined", "ownedSetJoined"),
    ] {
        blocked(
            &joining.state,
            "close.children-joined",
            field,
            Outcome::GuardRejected(guard),
        );
    }
    let finalizing = decide(&joining.state, "close.children-joined", "");
    assert_eq!(finalizing.effects, [Effect::JournalClose]);
    let closed = decide(&finalizing.state, "conversation.closed-and-joined", "");
    assert_eq!(closed.state.get("Conversation.lifecycle"), Some("closed"));
    blocked(
        &closed.state,
        "close.children-joined",
        "",
        Outcome::OutOfState,
    );
}

#[test]
fn unresolved_controls_reconcile_without_reissuing_or_committing_an_outcome() {
    for (region, current, unknown, applied, refused, success, failure) in [
        (
            "Stream.program",
            "changing",
            "stream.program-unresolved",
            "stream.program-applied",
            "stream.program-refused",
            "stable",
            "stable",
        ),
        (
            "Connection.transport",
            "renegotiating",
            "parameter-batch.unresolved",
            "parameter-batch.applied",
            "parameter-batch.refused",
            "usable",
            "usable",
        ),
        (
            "Operation.effect",
            "pending",
            "quality.unresolved",
            "quality.applied",
            "quality.refused",
            "applied",
            "failed",
        ),
    ] {
        let state = scoped(region, current);
        blocked(
            &state,
            unknown,
            "possibleSubmission",
            Outcome::GuardRejected("possibleSubmission"),
        );
        let pending = decide(&state, unknown, "");
        assert_eq!(pending.effects, [Effect::ExecutorReconcileOriginalEffect]);
        assert_eq!(pending.state, state);
        for name in [unknown, applied, refused] {
            blocked(
                &state,
                name,
                "custody",
                Outcome::GuardRejected("correlated"),
            );
        }
        blocked(
            &state,
            applied,
            "appliedWitness",
            Outcome::GuardRejected("appliedWitness"),
        );
        if applied != "stream.program-applied" {
            blocked(
                &state,
                applied,
                "binding",
                Outcome::GuardRejected("currentBinding"),
            );
        }
        blocked(
            &state,
            refused,
            "definitelyNotApplied",
            Outcome::GuardRejected("notApplied"),
        );
        assert_eq!(decide(&state, applied, "").state.get(region), Some(success));
        assert_eq!(decide(&state, refused, "").state.get(region), Some(failure));
    }
}

#[test]
fn return_refusal_preserves_the_private_leg_and_stale_cuts_cannot_publish() {
    let private = scoped("Session.consultation", "private");
    let restoring = decide(&private, "session.consult.return", "");
    assert_eq!(restoring.effects, [Effect::CoreRestoreExactGraph]);
    let pending = decide(&restoring.state, "return.unknown", "");
    assert_eq!(pending.state, restoring.state);
    assert_eq!(pending.effects, [Effect::ExecutorReconcileOriginalCut]);
    blocked(
        &pending.state,
        "session.consult.return",
        "",
        Outcome::OutOfState,
    );
    blocked(
        &pending.state,
        "return.refused:parties-present",
        "definitelyNotApplied",
        Outcome::GuardRejected("notApplied"),
    );
    let denied = decide(&pending.state, "return.refused:parties-present", "");
    assert_eq!(denied.state, private);
    assert_eq!(denied.effects, [Effect::JournalSettleOriginal]);
    let restored = decide(&pending.state, "return.applied:with-agent", "");
    assert_eq!(
        restored.effects,
        [
            Effect::AdapterJoinPrivateCandidate,
            Effect::JournalRecordReturn
        ]
    );
    assert_eq!(restored.state.get("Session.consultation"), Some("public"));

    let cut = production_model()
        .state_with(
            [
                ("Connection.selection".into(), "publishPending".into()),
                ("Operation.notice".into(), "reserved".into()),
            ]
            .into(),
        )
        .unwrap();
    for name in [
        "physical-publication",
        "physical-publication:no-drain",
        "physical-publication:revoked",
    ] {
        for (input, guard) in [
            ("custody", "correlated"),
            ("binding", "currentBinding"),
            ("appliedWitness", "appliedWitness"),
        ] {
            blocked(&cut, name, input, Outcome::GuardRejected(guard));
        }
        let done = decide(&cut, name, "");
        assert!(matches!(done.outcome, Outcome::Transition(_)));
        blocked(&done.state, name, "", Outcome::OutOfState);
    }
}

#[test]
fn durable_linked_handoff_retains_the_private_leg_until_a_proven_cut() {
    let private = production_model()
        .state_with(
            [
                ("Session.engagement".into(), "active".into()),
                ("Session.consultation".into(), "private".into()),
                ("Connection.transport".into(), "usable".into()),
            ]
            .into(),
        )
        .unwrap();
    let begin = "session.handoff:linked-heard";
    for field in [
        "transferScope",
        "privateScope",
        "currentAuthority",
        "privateAudioHeard",
    ] {
        blocked(&private, begin, field, Outcome::GuardRejected(field));
    }
    let reserved = decide(&private, begin, "");
    assert_eq!(reserved.effects, [Effect::JournalReserveMoveAndOutbox]);
    let candidate = decide(&reserved.state, "move.reserved", "");
    assert_eq!(candidate.effects, [Effect::AdapterPreparePrivateCandidate]);
    let declined = decide(&candidate.state, "move.preparation-refused", "");
    assert_eq!(
        declined.state.get("Connection.selection"),
        Some("incumbent")
    );
    let release = decide(
        &declined.state,
        "consult.handoff-unpublished:parties-present",
        "",
    );
    assert_eq!(release.state, private);
    blocked(
        &candidate.state,
        "move.publish-request",
        "binding",
        Outcome::GuardRejected("currentBinding"),
    );
    let issued = decide(&candidate.state, "move.publish-request", "");
    assert_eq!(issued.effects, [Effect::CoreCompareAndPublishOriginal]);
    let lost = decide(&issued.state, "move.publish-unknown", "");
    assert_eq!(lost.effects, [Effect::ExecutorReconcileOriginalCut]);
    blocked(&lost.state, "move.publish-request", "", Outcome::OutOfState);
    let confirmed = decide(&lost.state, "physical-publication:no-drain", "");
    assert_eq!(
        confirmed.state.get("Connection.selection"),
        Some("successor")
    );
    blocked(
        &confirmed.state,
        "consult.handoff-published",
        "custody",
        Outcome::GuardRejected("correlated"),
    );
    let settled = decide(&confirmed.state, "consult.handoff-published", "");
    assert_eq!(settled.state.get("Session.consultation"), Some("public"));
    blocked(
        &settled.state,
        "consult.handoff-published",
        "",
        Outcome::OutOfState,
    );
}
