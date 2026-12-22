//! Captured-answer consent is separate from public presence and media readiness.
use super::*;

fn public_state(f: &Fixture) -> Vec<String> {
    // Public Session state is owned by the Rust Session projection.
    f.runtime_public_state()
}

#[test]
fn private_answer_accepts_only_original_connection_without_public_presence_or_codec_changes() {
    let (f, parent, _, _, initial) = prepared();
    let signal = signaling(&f, &initial);
    let public = public_state(&f);
    let receipts = f.count("operation_control_receipts");
    let operations = f.count("operations");
    let capture = signal.capture_answer(signal.sip_call_id(), "PCMU").unwrap();
    for _ in 0..2 {
        let accepted = f
            .store
            .record_private_initial_telephone_answer(&capture)
            .unwrap();
        assert!(accepted.problem.is_none());
        let media = accepted.media.unwrap();
        assert_eq!(media.connection_id(), initial.connection_id());
        assert_eq!(media.codec(), "g.711-mu");
        assert!(
            f.store.try_initial_telephone_media_read(media).is_err(),
            "consent is not private media readiness"
        );
    }
    assert_eq!(public_state(&f), public);
    assert_eq!(f.count("operation_control_receipts"), receipts);
    assert_eq!(f.count("operations"), operations);
    let child = proof(&f.store, parent.record_id());
    assert_eq!(child.actions.len(), 5);
    assert!(child.accepted && child.connected.is_none() && child.notices.is_empty());
    assert_eq!(child.start.record, initial.record_id());
    assert_eq!(child.start.source.endpoint_id, initial.source().endpoint_id);
    assert_eq!(child.state, State::Preparing);
    assert_eq!(
        child.answer.unwrap(),
        json!({"kind":"answered","runtime_connection_id":signal.runtime_connection_id(),"call_id":signal.sip_call_id(),"codec":"g.711-mu"})
    );
    let slot = crate::transitions::private_execution::sip::issued_by_owner(
        &f.store.require_runtime_owner().unwrap(),
        initial.connection_id(),
        f.store.runtime_epoch(),
    )
    .unwrap()
    .unwrap();
    assert_eq!(slot.state, "preparing");
    assert!(!slot.retained && slot.runtime.is_none());
}

#[test]
fn private_answer_public_replay_never_returns_private_consent_as_public_media() {
    let (f, _, _, _, initial) = prepared();
    let signal = signaling(&f, &initial);
    let capture = signal.capture_answer(signal.sip_call_id(), "PCMA").unwrap();
    assert!(f
        .store
        .record_private_initial_telephone_answer(&capture)
        .unwrap()
        .media
        .is_some());
    for _ in 0..2 {
        let result = f.store.record_initial_telephone_answer(&capture).unwrap();
        assert!(result.media.is_none());
        assert_eq!(result.problem.as_deref(), Some("private-context-required"));
    }
    assert!(f
        .store
        .record_private_initial_telephone_answer(&capture)
        .unwrap()
        .media
        .is_some());
}

#[test]
fn private_answer_withdrawal_preserves_actual_fact_without_acceptance_or_ready_publication() {
    for fault in 0..8 {
        let (f, parent, policy, _, initial) = prepared();
        let signal = signaling(&f, &initial);
        let capture = signal.capture_answer(signal.sip_call_id(), "PCMU").unwrap();
        match fault {
            0 => faults::revoke(&f, &f.keys[0]),
            1 => faults::revoke(&f, &policy.endpoint_credential_id),
            2 => faults::clear_operations(&f, &policy.route_credential_id),
            3 => faults::clear_operations(&f, &policy.endpoint_credential_id),
            4 => faults::endpoint(&f, &policy),
            5 => faults::remove(&f, 2),
            6 => faults::cancel(&f, &parent),
            _ => faults::remove(&f, 1),
        }
        // The withdrawal itself may remove an appearance. The private
        // answer must leave the resulting public state unchanged.
        let public = || {
            f._session_host
                .as_ref()
                .unwrap()
                .published_state_for_test("session")
        };
        let before = public();
        let result = f
            .store
            .record_private_initial_telephone_answer(&capture)
            .unwrap();
        assert!(
            result.media.is_none() && result.problem.is_some(),
            "fault {fault}"
        );
        assert_eq!(public(), before, "fault {fault}");
        let child = proof(&f.store, parent.record_id());
        assert_eq!(child.actions.len(), 5);
        assert_eq!(child.effect_state, Some(json!("confirmed")));
        assert!(!child.accepted && child.notices.is_empty() && child.connected.is_none());
        assert_eq!(child.answer.unwrap()["codec"], "g.711-mu");
    }
}

#[test]
fn private_answer_accepted_replay_rechecks_current_authority_without_erasing_consent() {
    for fault in 0..5 {
        let (f, parent, policy, _, initial) = prepared();
        let signal = signaling(&f, &initial);
        let capture = signal.capture_answer(signal.sip_call_id(), "PCMU").unwrap();
        assert!(f
            .store
            .record_private_initial_telephone_answer(&capture)
            .unwrap()
            .media
            .is_some());
        let consent = proof(&f.store, parent.record_id());
        match fault {
            0 => faults::revoke(&f, &policy.endpoint_credential_id),
            1 => faults::revoke(&f, &policy.route_credential_id),
            2 => faults::revoke(&f, &f.keys[0]),
            3 => faults::endpoint(&f, &policy),
            _ => faults::cancel(&f, &parent),
        }
        assert!(
            f.store
                .record_private_initial_telephone_answer(&capture)
                .is_err(),
            "fault {fault}"
        );
        let replay = proof(&f.store, parent.record_id());
        assert_eq!(consent.last_sequence, replay.last_sequence);
        assert!(replay.accepted && replay.connected.is_none());
        assert!(f
            .store
            .record_initial_telephone_answer(&capture)
            .unwrap()
            .media
            .is_none());
    }
}

#[test]
fn private_answer_conflicting_observation_and_public_fallback_cannot_rebind_consent() {
    let (f, _, _, _, initial) = prepared();
    let signal = signaling(&f, &initial);
    assert!(signal.capture_answer("wrong-call", "PCMU").is_err());
    let capture = signal.capture_answer(signal.sip_call_id(), "PCMU").unwrap();
    assert!(f
        .store
        .record_private_initial_telephone_answer(&capture)
        .unwrap()
        .media
        .is_some());
    let changed = signal.capture_answer(signal.sip_call_id(), "PCMA").unwrap();
    assert_eq!(
        f.store
            .record_private_initial_telephone_answer(&changed)
            .unwrap_err()
            .code,
        "conflict"
    );
    let saved = proof(&f.store, initial.source().parent.record_id());
    assert!(saved.accepted);
    assert_eq!(saved.answer.unwrap()["codec"], "g.711-mu");
    assert_eq!(saved.actions.len(), 5);

    let (f, _, _, _, initial) = prepared();
    let signal = signaling(&f, &initial);
    let capture = signal.capture_answer(signal.sip_call_id(), "PCMU").unwrap();
    assert!(f
        .store
        .record_initial_telephone_answer(&capture)
        .unwrap()
        .media
        .is_none());
    assert!(f
        .store
        .record_private_initial_telephone_answer(&capture)
        .unwrap()
        .media
        .is_none());
    let saved = proof(&f.store, initial.source().parent.record_id());
    assert!(!saved.accepted && saved.connected.is_none());
    assert_eq!(saved.actions.len(), 5);
}

#[test]
fn private_answer_sql_requires_exact_original_consent_and_keeps_it_immutable() {
    let (f, parent, policy, _, initial) = prepared();
    let signal = signaling(&f, &initial);
    let capture = signal.capture_answer(signal.sip_call_id(), "PCMU").unwrap();
    let id = parent.record_id();
    let observed = json!({"kind":"answered","runtime_connection_id":signal.runtime_connection_id(),"call_id":signal.sip_call_id(),"codec":"g.711-mu"});
    let valid = |v: &serde_json::Value, accepted| {
        permits(
            &f.store,
            id,
            ChildAction::Answer {
                accepted,
                codec: "g.711-mu".into(),
                observation: v.to_string(),
            },
        )
    };
    for accepted in [false, true] {
        assert!(valid(&observed, accepted));
        for key in ["kind", "runtime_connection_id", "call_id", "codec"] {
            let mut bad = observed.clone();
            bad[key] = json!("other");
            assert!(!valid(&bad, accepted), "{key}");
        }
    }
    let start = proof(&f.store, id).start;
    assert_eq!(start.policy, policy);
    let admit = |s| permits(&f.store, id, ChildAction::Prepare(Box::new(s)));
    assert!(admit((*start).clone()));
    for fault in 0..5 {
        let mut v = (*start).clone();
        match fault {
            0 => v.source.endpoint_id = "wrong-endpoint".into(),
            1 => {
                v.source.parent = InitialTelephoneParent::Consultation {
                    record_id: initial.record_id().into(),
                    connection_id: initial.connection_id().into(),
                }
            }
            2 => v.policy.endpoint_credential_id = "other".into(),
            3 => v.source.audience.clear(),
            _ => v.source.target.membership_epoch += 1,
        }
        assert!(!admit(v), "fault {fault}");
    }
    assert!(f
        .store
        .record_initial_telephone_answer(&capture)
        .unwrap()
        .media
        .is_none());
    assert!(f
        .store
        .record_private_initial_telephone_answer(&capture)
        .unwrap()
        .media
        .is_none());
    assert!(!valid(&observed, true));
    assert!(!permits(
        &f.store,
        id,
        ChildAction::Accept(initial.record_id().into())
    ));
    let child = proof(&f.store, id);
    assert!(!child.accepted && child.answer.is_some());
    assert_eq!(child.actions.len(), 5);
}

#[test]
fn private_answer_backup_preserves_consent_detects_its_tampering_and_fences_old_runtime() {
    let (f, parent, policy, reservation, initial) = prepared();
    let signal = signaling(&f, &initial);
    let capture = signal.capture_answer(signal.sip_call_id(), "PCMU").unwrap();
    assert!(f
        .store
        .record_private_initial_telephone_answer(&capture)
        .unwrap()
        .media
        .is_some());
    let backup = f._dir.path().join("private-consent-backup.sqlite3");
    let expected = f.store.backup(&backup).unwrap();
    assert_eq!(expected.schema, crate::SCHEMA_VERSION);
    assert_eq!(Store::inspect_snapshot(&backup).unwrap(), expected);
    let tampered = f._dir.path().join("private-consent-tampered.sqlite3");
    use sha2::{Digest, Sha256};
    let before = proof(&f.store, parent.record_id());
    assert_eq!(f.store.backup(&tampered).unwrap(), expected);
    let c = rusqlite::Connection::open(&tampered).unwrap();
    let bytes: Vec<u8> = c
        .query_row(
            "SELECT body FROM durable_journal_facts WHERE seq=?1",
            [before.last_sequence],
            |r| r.get(0),
        )
        .unwrap();
    let mut event: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    let accepted = &mut event["sip"]["action"]["answer"]["accepted"];
    assert_eq!(*accepted, true);
    *accepted = json!(false);
    let body = serde_json::to_vec(&event).unwrap();
    // Simulate offline damage, even with the public body digest repaired.
    // Only the original signer could issue a different private consent.
    let digest = Sha256::digest(&body).to_vec();
    assert_eq!(
        c.execute(
            "UPDATE durable_journal_facts SET body=?2,digest=?3 WHERE seq=?1",
            params![before.last_sequence, body, digest]
        )
        .unwrap(),
        1
    );
    drop(c);
    assert_ne!(
        Store::inspect_snapshot(&tampered).unwrap().digest,
        expected.digest
    );
    assert!(open_backup(&f, &tampered).is_err());
    let restored = open_backup(&f, &backup).unwrap();
    assert_ne!(restored.runtime_epoch(), f.store.runtime_epoch());
    let child = proof(&restored, parent.record_id());
    assert_eq!(child.start.record, initial.record_id());
    assert_eq!(child.start.policy, policy);
    assert_eq!(&child.start.source, initial.source());
    assert_eq!(child.answer, before.answer);
    assert!(child.accepted && child.connected.is_none());
    assert!(restored
        .record_private_initial_telephone_answer(&capture)
        .is_err());
    assert!(restored
        .validate_sip_consultation_reservation(&reservation)
        .is_err());
    assert_eq!(
        proof(&restored, parent.record_id()).last_sequence,
        child.last_sequence
    );
}
