#![allow(clippy::unwrap_used)]
use connect_session_runtime::{
    connection::{ControlEffect, ControlFacts, ControlIntent},
    RuntimeModel,
};

fn current() -> ControlFacts {
    ControlFacts {
        current_authority: true,
        current_binding: true,
        compatible: true,
        signal_scope: true,
        expected_revision: Some(7),
        stream_revision: 7,
    }
}

#[test]
fn internal_reconciliation_requires_the_current_explicit_selection_and_live_binding() {
    let model =
        RuntimeModel::from_yaml(include_bytes!("../../../orchestration/connect.yaml")).unwrap();
    let original = "selector-15";
    let start = |facts| model.reconcile_subscription(facts, original, Some(original));
    let turn = start(current()).unwrap();
    assert_eq!(turn.effect(), ControlEffect::ReplaceProgram);
    turn.applied(true, true, true).unwrap();
    assert!(start(current())
        .unwrap()
        .applied(false, true, true)
        .is_err());
    assert!(start(current())
        .unwrap()
        .applied(true, false, true)
        .is_err());
    for (plan, observed) in [
        ("", Some("")),
        (original, None),
        (original, Some("selector-16")),
    ] {
        assert!(model
            .reconcile_subscription(current(), plan, observed)
            .is_err());
    }
    for facts in [
        ControlFacts {
            current_authority: false,
            ..current()
        },
        ControlFacts {
            compatible: false,
            ..current()
        },
        ControlFacts {
            current_binding: false,
            ..current()
        },
        ControlFacts {
            expected_revision: Some(6),
            ..current()
        },
        ControlFacts {
            expected_revision: None,
            ..current()
        },
        ControlFacts {
            stream_revision: 0,
            expected_revision: Some(0),
            ..current()
        },
    ] {
        assert!(start(facts).is_err());
    }
    assert!(RuntimeModel::from_yaml(include_bytes!(
        "../../../orchestration/history/v3-preparation.yaml"
    ))
    .is_err());
}

#[test]
fn exact_installed_v3_rows_admit_only_the_declared_effect_and_correlated_result() {
    use ControlEffect::*;
    use ControlIntent::*;
    let model =
        RuntimeModel::from_yaml(include_bytes!("../../../orchestration/connect.yaml")).unwrap();
    for (intent, effect) in [
        (Subscribe, ReplaceProgram),
        (Unsubscribe, ReplaceProgram),
        (Hold, ReplaceProgram),
        (Resume, ReplaceProgram),
        (Mute, ReplaceProgram),
        (Unmute, ReplaceProgram),
        (Quality, PublishQuality),
        (Advertise, RecordCapabilityCatalog),
        (Codecs, PrepareParameters),
        (End, FenceAndJoin),
    ] {
        let turn = || model.control(intent, current()).unwrap();
        assert_eq!(turn().effect(), effect);
        assert!(turn().applied(false, true, true).is_err());
        assert!(turn().applied(true, false, true).is_err());
        turn().applied(true, true, true).unwrap();
        let implicit = ControlFacts {
            expected_revision: None,
            ..current()
        };
        assert_eq!(model.control(intent, implicit).is_ok(), intent == End);
        for denied in [
            ControlFacts {
                current_authority: false,
                ..current()
            },
            ControlFacts {
                current_binding: false,
                ..current()
            },
            ControlFacts {
                expected_revision: Some(6),
                ..current()
            },
        ] {
            assert!(model.control(intent, denied).is_err());
        }
    }
}

#[test]
fn a_codec_commit_needs_the_matching_binding_and_quality_needs_signal_scope() {
    let model = RuntimeModel::compiled();
    let incompatible = ControlFacts {
        compatible: false,
        ..current()
    };
    for intent in [
        ControlIntent::Subscribe,
        ControlIntent::Mute,
        ControlIntent::Codecs,
    ] {
        assert!(model.control(intent, incompatible).is_err());
    }
    let revoked = ControlFacts {
        signal_scope: false,
        ..current()
    };
    assert!(model.control(ControlIntent::Quality, revoked).is_err());
    let quality = model.control(ControlIntent::Quality, current()).unwrap();
    assert!(quality.applied(true, true, false).is_err());
    let change = model.control(ControlIntent::Codecs, current()).unwrap();
    assert!(change.applied(true, true, false).is_err());
    let catalog = model.control(ControlIntent::Advertise, revoked).unwrap();
    assert!(catalog.applied(true, true, false).is_err());
}

#[test]
fn control_precommit_requires_the_correct_correlated_outcome() {
    use ControlIntent::*;
    let model = RuntimeModel::compiled();
    for intent in [
        Subscribe,
        Unsubscribe,
        Hold,
        Resume,
        Mute,
        Unmute,
        Quality,
        Codecs,
    ] {
        let turn = || model.control(intent, current()).unwrap();
        assert!(turn().applied(true, true, false).is_err());
        assert!(turn().refused(false, true).is_err());
        assert!(turn().refused(true, false).is_err());
        assert!(turn().unresolved(false, true).is_err());
        assert!(turn().unresolved(true, false).is_err());
        turn().refused(true, true).unwrap();
        turn().unresolved(true, true).unwrap();
    }
    let reconcile = || {
        model
            .reconcile_subscription(current(), "s", Some("s"))
            .unwrap()
    };
    reconcile().refused(true, true).unwrap();
    reconcile().unresolved(true, true).unwrap();
}
