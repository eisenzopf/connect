//! The child half of the crash-boundary test in `transitions::tests`.
//! A real installed Session runs one consultation, one durable step at a time.
use super::*;
use crate::crash_boundary::{boundary, note, stage, submitted};

#[test]
#[ignore = "subprocess fixture, run by the crash-boundary parent test"]
fn crash_worker() {
    // A person is consulted, so no provider has to report first.
    let mut f = Fixture::with_identity_kinds(
        vec!["audio".into(), "video".into()],
        [IdentityKind::Ai, IdentityKind::Human, IdentityKind::System],
    );
    consultation_reads::grant_consultation_scopes(&mut f, false);
    let mut sources = (0..3)
        .map(|i| consultation_reads::ready(&f, i))
        .collect::<Vec<_>>();
    let mut state = json!({
        "path": f.store.path(), "key": f.keys[0], "admin": f.admin,
        "keys": f.keys, "participants": f.pids, "conversation": f.cid,
    });
    note(&state);
    let origin = boundary(&f.store, "admit", || {
        let (command, origin) = consultation_reads::admit_consultation(&f, &sources, None);
        state["command"] = serde_json::to_value(command).unwrap();
        state["record"] = json!(origin.record_id());
        note(&state);
        origin
    });
    f.retire_offer(&sources[2]);
    sources[2] = consultation_audiences::candidate(&f, &origin);
    let lease = boundary(&f.store, "effect-prepare", || {
        prepare(&f, &sources, &origin)
    });
    if stage().starts_with("cleanup-decision:") {
        boundary(&f.store, "cleanup-decision", || {
            assert!(f
                .store
                .settle_native_consultation_preparation(&lease.preparation())
                .unwrap());
        });
        panic!("cleanup crash boundary was not reached");
    }
    let attempt = boundary(&f.store, "effect-submit", || begin(&f, lease));
    submitted();
    let seen = observed(&plan(&sources, &origin));
    let metadata = crate::native_stream_projection::unchanged_audience_metadata_for_test(&seen);
    let receipt = attempt.applied(seen, metadata).unwrap();
    boundary(&f.store, "effect-observe", || {
        f.store
            .record_native_consultation_applied(&receipt)
            .unwrap();
    });
    boundary(&f.store, "advance-ready", || {
        f.store
            .record_native_consultation_decoded(&receipt)
            .unwrap();
    });
    if stage().starts_with("reconcile-local:") {
        // A late cancel leaves the outcome uncertain. The original receipt
        // is then the only proof that can still complete the movement.
        f.store
            .execute_operation_action(
                &f.keys[0],
                OperationAction::Cancel {
                    operation_id: "late-cancel".into(),
                    target_operation_id: "native-consultation".into(),
                    reason: None,
                },
            )
            .unwrap();
        assert_eq!(status(&f).state, OperationState::Unknown);
        boundary(&f.store, "reconcile-local", || {
            f.store
                .complete_native_consultation(&receipt)
                .unwrap()
                .unwrap()
        });
    }
    boundary(&f.store, "local-commit", || {
        f.store
            .complete_native_consultation(&receipt)
            .unwrap()
            .unwrap()
    });
    panic!("selected crash boundary was not reached");
}
