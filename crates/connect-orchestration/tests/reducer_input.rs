#![allow(clippy::unwrap_used)] // Panics are deliberate assertions in these tests.
//! Boundary and revocation counterexamples at the normalized reducer entry.
use connect_orchestration::{
    production_model, Effect, EventId, Outcome, ReduceError, State, Value, Values,
};

fn token(s: &str) -> Value {
    Value::Token(s.into())
}

#[test]
fn unknown_events_regions_and_region_values_are_rejected_by_name() {
    let model = production_model();
    let bad_event = "conversation.invented";
    assert_eq!(
        model.decide(
            &model.initial_state(),
            bad_event,
            &Values::new(),
            &Values::new()
        ),
        Err(ReduceError::UnknownEvent(bad_event.into()))
    );
    assert_eq!(
        model.state_with([("Session.invented".into(), "active".into())].into()),
        Err(ReduceError::UnknownRegion("Session.invented".into()))
    );
    assert_eq!(
        model.state_with([("Session.engagement".into(), "invented".into())].into()),
        Err(ReduceError::UnknownState {
            region: "Session.engagement",
            state: "invented".into()
        })
    );
}

#[test]
fn payload_shape_and_utf8_token_bounds_are_checked_before_state_matching() {
    let model = production_model();
    let initial = model.initial_state();
    let event = EventId::ConversationCreated;
    let mut args = Values::from([
        ("custody".into(), token("original")),
        ("appliedWitness".into(), Value::Bool(true)),
    ]);
    let empty = Values::new();
    for length in [0, 65] {
        args.insert("custody".into(), token(&"é".repeat(length)));
        assert_eq!(
            model.decide_typed(&initial, event, &args, &empty),
            Err(ReduceError::InvalidArgument {
                event: event.id(),
                field: "custody"
            })
        );
    }
    args.insert("custody".into(), token(&"é".repeat(64)));
    assert_eq!(
        model
            .decide_typed(&initial, event, &args, &empty)
            .unwrap()
            .outcome,
        Outcome::OutOfState
    );
    args.insert("unknown".into(), Value::Bool(true));
    assert_eq!(
        model.decide_typed(&initial, event, &args, &empty),
        Err(ReduceError::PayloadFields { event: event.id() })
    );
    args.remove("custody");
    assert_eq!(
        model.decide_typed(&initial, event, &args, &empty),
        Err(ReduceError::PayloadFields { event: event.id() })
    );
}

fn readiness_input() -> Values {
    Values::from([
        ("custody".into(), token("original")),
        ("binding".into(), token("candidate-4")),
        (
            "readyTracks".into(),
            Value::TokenSet(vec!["camera@4".into(), "mic@4".into()]),
        ),
        ("now".into(), Value::U64(19)),
    ])
}

fn prepared_state() -> State {
    production_model()
        .state_with(
            [
                ("Connection.selection".into(), "preparing".into()),
                ("Connection.transport".into(), "negotiated".into()),
                ("Operation.notice".into(), "reserved".into()),
                ("Session.engagement".into(), "active".into()),
            ]
            .into(),
        )
        .unwrap()
}

#[test]
fn tracks_require_unique_bounded_nonempty_tokens() {
    let model = production_model();
    let state = prepared_state();
    let mut args = readiness_input();
    for bad_tracks in [
        vec![],
        vec!["".into()],
        vec!["mic@4".into(), "mic@4".into()],
        vec!["x".repeat(129)],
        (0..17).map(|n| format!("t{n}")).collect(),
    ] {
        args.insert("readyTracks".into(), Value::TokenSet(bad_tracks));
        assert_eq!(
            model.decide_typed(&state, EventId::DecoderReady, &args, &Values::new()),
            Err(ReduceError::InvalidArgument {
                event: "decoder-ready",
                field: "readyTracks"
            })
        );
    }
}

#[test]
fn readiness_acquired_before_publication_cannot_override_an_intervening_authority_change() {
    let model = production_model();
    let state = prepared_state();
    let mut args = readiness_input();
    let mut facts = Values::from([
        ("custody".into(), token("original")),
        ("binding".into(), token("candidate-4")),
        (
            "requiredTracks".into(),
            Value::TokenSet(vec!["mic@4".into(), "camera@4".into()]),
        ),
        ("readinessDeadline".into(), Value::U64(20)),
        ("targetAuthorized".into(), Value::Bool(true)),
    ]);
    let ready = model
        .decide_typed(&state, EventId::DecoderReady, &args, &facts)
        .unwrap();
    assert_eq!(
        ready.outcome,
        Outcome::Transition("ORCH-CONNECTION-CONFIRM/private-ready")
    );
    assert!(ready.effects.is_empty());
    assert_eq!(ready.state.get("Connection.transport"), Some("usable"));
    args.insert("revision".into(), Value::U64(3));
    facts.extend([
        ("revision".into(), Value::U64(3)),
        ("prepareDeadline".into(), Value::U64(21)),
        ("allowedOverlap".into(), Value::Bool(true)),
        ("currentAuthority".into(), Value::Bool(false)),
    ]);
    let publish = EventId::MovePublishRequest;
    let denied = model
        .decide_typed(&ready.state, publish, &args, &facts)
        .unwrap();
    assert_eq!(denied.outcome, Outcome::GuardRejected("currentAuthority"));
    assert_eq!(denied.state, ready.state);
    assert!(denied.effects.is_empty());

    facts.insert("currentAuthority".into(), Value::Bool(true));
    facts.insert("allowedOverlap".into(), Value::Bool(false));
    let denied_overlap = model
        .decide_typed(&ready.state, publish, &args, &facts)
        .unwrap();
    assert_eq!(
        denied_overlap.outcome,
        Outcome::GuardRejected("allowedOverlap")
    );
    assert_eq!(denied_overlap.state, ready.state);
    assert!(denied_overlap.effects.is_empty());

    facts.insert("allowedOverlap".into(), Value::Bool(true));
    let accepted = model
        .decide_typed(&ready.state, publish, &args, &facts)
        .unwrap();
    assert_eq!(accepted.effects, [Effect::CoreCompareAndPublishOriginal]);
    assert_eq!(
        accepted.state.get("Connection.selection"),
        Some("publishPending")
    );
}
