//! Current authority, bounded native challenge attempts and durable restart proof.
#![allow(clippy::unwrap_used)]
use connect_protocol::{contacts::OwnershipState, Operation, Outcome};
use connect_store::{Scope, Store};
fn start(store: &Store, owner: &str, peer: &str, id: &str) -> connect_protocol::contacts::Pairing {
    match store
        .execute(
            owner,
            &Operation::ContactPairingStart {
                request_id: id.into(),
                peer_identity_id: peer.into(),
                expires_at: chrono::Utc::now().timestamp() + 600,
            },
        )
        .unwrap()
    {
        Outcome::ContactPairing(p) => p,
        _ => panic!("pair"),
    }
}
#[test]
fn native_pairing_is_one_use_durable_revocable_and_never_sms_enrollment() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state.sqlite3");
    let store = Store::initialize_owned_for_test(&path, Default::default()).unwrap();
    let owner = store.create_identity("owner").unwrap();
    let peer = store.create_identity("peer").unwrap();
    let other = store.create_identity("other").unwrap();
    let expiry = chrono::Utc::now().timestamp() + 3600;
    let owner_key = store
        .issue(&owner.id, Scope::messaging(vec![peer.id.clone()]), expiry)
        .unwrap();
    let peer_key = store
        .issue(&peer.id, Scope::messaging(vec![owner.id.clone()]), expiry)
        .unwrap();
    let other_key = store.issue(&other.id, Scope::operator(), expiry).unwrap();
    let p = start(&store, &owner_key.id, &peer.id, "start");
    let complete = Operation::ContactPairingComplete {
        request_id: "complete".into(),
        pairing_id: p.id.clone(),
        challenge: p.challenge.clone().unwrap(),
    };
    assert!(store.execute(&other_key.id, &complete).is_err());
    assert!(
        matches!(store.execute(&peer_key.id,&complete).unwrap(),Outcome::ContactPairing(p) if p.state==OwnershipState::VerifiedNative)
    );
    drop(store);
    let store = Store::open_owned_for_test(&path, Default::default()).unwrap();
    assert!(
        matches!(store.execute(&peer_key.id,&complete).unwrap(),Outcome::ContactPairing(p) if p.state==OwnershipState::VerifiedNative)
    );
    let mut repeated = complete.clone();
    if let Operation::ContactPairingComplete { request_id, .. } = &mut repeated {
        *request_id = "reuse".into();
    }
    assert_eq!(
        store.execute(&peer_key.id, &repeated).unwrap_err().code,
        "pairing-used"
    );
    assert!(
        matches!(store.execute(&owner_key.id,&Operation::ContactState{peer_identity_id:peer.id.clone()}).unwrap(),Outcome::Contact(s) if s.ownership==OwnershipState::VerifiedNative && !s.sms_consent)
    );
    store
        .execute(
            &owner_key.id,
            &Operation::ContactPairingRevoke {
                request_id: "revoke".into(),
                pairing_id: p.id,
            },
        )
        .unwrap();
    assert!(
        store.execute(&peer_key.id, &complete).is_err(),
        "replay rechecks current pairing revocation"
    );
    let p = start(&store, &owner_key.id, &peer.id, "start2");
    let authority = store.authenticate(&other_key.token).unwrap();
    store.revoke(&authority, &owner_key.id).unwrap();
    assert!(store
        .execute(
            &peer_key.id,
            &Operation::ContactPairingComplete {
                request_id: "revoked-owner".into(),
                pairing_id: p.id,
                challenge: p.challenge.unwrap()
            }
        )
        .is_err());
}
#[test]
fn unknown_expired_and_exhausted_challenges_do_not_verify() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state.sqlite3");
    let store = Store::initialize_owned_for_test(&path, Default::default()).unwrap();
    let a = store.create_identity("a").unwrap();
    let b = store.create_identity("b").unwrap();
    let expiry = chrono::Utc::now().timestamp() + 3600;
    let ak = store
        .issue(&a.id, Scope::messaging(vec![b.id.clone()]), expiry)
        .unwrap();
    let bk = store
        .issue(&b.id, Scope::messaging(vec![a.id.clone()]), expiry)
        .unwrap();
    assert!(
        matches!(store.execute(&ak.id,&Operation::ContactState{peer_identity_id:b.id.clone()}).unwrap(),Outcome::Contact(s) if s.ownership==OwnershipState::Unknown && !s.sms_consent)
    );
    let p = start(&store, &ak.id, &b.id, "attempts");
    for i in 0..5 {
        let outcome = store
            .execute(
                &bk.id,
                &Operation::ContactPairingComplete {
                    request_id: format!("wrong-{i}"),
                    pairing_id: p.id.clone(),
                    challenge: "wrong".into(),
                },
            )
            .unwrap();
        assert!(
            matches!(outcome,Outcome::ContactPairing(p) if p.state==if i==4{OwnershipState::AttemptsExceeded}else{OwnershipState::Pending})
        );
    }
    assert!(store
        .execute(
            &bk.id,
            &Operation::ContactPairingComplete {
                request_id: "right-too-late".into(),
                pairing_id: p.id,
                challenge: p.challenge.unwrap()
            }
        )
        .is_err());
    // Exercise the actual deadline without changing the signed challenge.
    let expires_at = chrono::Utc::now().timestamp() + 2;
    let Outcome::ContactPairing(p) = store
        .execute(
            &ak.id,
            &Operation::ContactPairingStart {
                request_id: "expires".into(),
                peer_identity_id: b.id.clone(),
                expires_at,
            },
        )
        .unwrap()
    else {
        panic!("pairing")
    };
    let deadline = std::time::UNIX_EPOCH + std::time::Duration::from_secs(expires_at as u64);
    if let Ok(wait) = deadline.duration_since(std::time::SystemTime::now()) {
        std::thread::sleep(wait);
    }
    assert!(
        matches!(store.execute(&bk.id,&Operation::ContactPairingComplete{request_id:"expired".into(),pairing_id:p.id,challenge:p.challenge.unwrap()}).unwrap(),Outcome::ContactPairing(p) if p.state==OwnershipState::Expired)
    );
    assert!(store
        .execute(
            &ak.id,
            &Operation::ContactPairingStart {
                request_id: "bad-expiry".into(),
                peer_identity_id: b.id,
                expires_at: expiry
            }
        )
        .is_err());
}

#[test]
fn replacement_peer_credential_requires_new_pairing_before_proving_ownership() {
    let dir = tempfile::tempdir().unwrap();
    let store =
        Store::initialize_owned_for_test(&dir.path().join("state.sqlite3"), Default::default())
            .unwrap();
    let owner = store.create_identity("owner").unwrap();
    let peer = store.create_identity("peer").unwrap();
    let operator = store.create_identity("operator").unwrap();
    let expiry = chrono::Utc::now().timestamp() + 3600;
    let owner_key = store
        .issue(&owner.id, Scope::messaging(vec![peer.id.clone()]), expiry)
        .unwrap();
    let peer_key = store
        .issue(&peer.id, Scope::messaging(vec![owner.id.clone()]), expiry)
        .unwrap();
    let replacement = store
        .issue(&peer.id, Scope::messaging(vec![owner.id.clone()]), expiry)
        .unwrap();
    let operator_key = store
        .issue(&operator.id, Scope::operator(), expiry)
        .unwrap();
    let p = start(&store, &owner_key.id, &peer.id, "bound-start");
    let complete = Operation::ContactPairingComplete {
        request_id: "bound-complete".into(),
        pairing_id: p.id,
        challenge: p.challenge.unwrap(),
    };
    let verified = store.execute(&peer_key.id, &complete).unwrap();
    assert_eq!(store.execute(&peer_key.id, &complete).unwrap(), verified);
    assert_eq!(
        store.execute(&replacement.id, &complete).unwrap_err().code,
        "forbidden"
    );
    let operator_actor = store.authenticate(&operator_key.token).unwrap();
    store.revoke(&operator_actor, &peer_key.id).unwrap();
    assert!(store.execute(&replacement.id, &complete).is_err());
    assert!(
        matches!(store.execute(&owner_key.id,&Operation::ContactState{peer_identity_id:peer.id.clone()}).unwrap(),Outcome::Contact(s) if s.ownership==OwnershipState::Revoked && !s.sms_consent)
    );
    let new_pairing = start(&store, &owner_key.id, &peer.id, "replacement-start");
    let new_complete = Operation::ContactPairingComplete {
        request_id: "replacement-complete".into(),
        pairing_id: new_pairing.id,
        challenge: new_pairing.challenge.unwrap(),
    };
    assert!(
        matches!(store.execute(&replacement.id,&new_complete).unwrap(),Outcome::ContactPairing(p) if p.state==OwnershipState::VerifiedNative && p.challenge.is_none())
    );
    assert!(
        matches!(store.execute(&owner_key.id,&Operation::ContactState{peer_identity_id:peer.id}).unwrap(),Outcome::Contact(s) if s.ownership==OwnershipState::VerifiedNative && !s.sms_consent)
    );
}

#[test]
fn pairing_retry_survives_restart_without_raw_challenge_or_legacy_writes() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("state.db");
    let store = Store::initialize_owned_for_test(&path, Default::default()).unwrap();
    let a = store.create_identity("a").unwrap();
    let b = store.create_identity("b").unwrap();
    let until = chrono::Utc::now().timestamp() + 3600;
    let ak = store.issue(&a.id, Scope::operator(), until).unwrap();
    let other = store.issue(&a.id, Scope::operator(), until).unwrap();
    let bk = store.issue(&b.id, Scope::operator(), until).unwrap();
    let db =
        rusqlite::Connection::open_with_flags(&path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .unwrap();
    let counts = || {
        db.query_row(
            "SELECT (SELECT count(*) FROM durable_journal_facts),
        (SELECT count(*) FROM durable_journal_deliveries),
        (SELECT count(*) FROM contact_pairings),
        (SELECT count(*) FROM operations),
        (SELECT count(*) FROM operation_control_receipts)",
            [],
            |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, i64>(1)?,
                    r.get::<_, i64>(2)?,
                    r.get::<_, i64>(3)?,
                    r.get::<_, i64>(4)?,
                ))
            },
        )
        .unwrap()
    };
    let before = counts();
    let request = Operation::ContactPairingStart {
        request_id: "one".into(),
        peer_identity_id: b.id.clone(),
        expires_at: until - 3100,
    };
    let first = store.execute(&ak.id, &request).unwrap();
    let Outcome::ContactPairing(p) = &first else {
        panic!("missing pairing")
    };
    let challenge = p.challenge.as_ref().unwrap();
    let after = counts();
    assert_eq!(after, (before.0 + 1, before.1, 0, before.3, before.4));
    assert!(store.execute(&other.id, &request).is_err());
    let mut changed = request.clone();
    if let Operation::ContactPairingStart { expires_at, .. } = &mut changed {
        *expires_at -= 1;
    }
    assert_eq!(
        store.execute(&ak.id, &changed).unwrap_err().code,
        "conflict"
    );
    let status = store
        .execute(
            &ak.id,
            &Operation::RequestStatus {
                request_id: "one".into(),
            },
        )
        .unwrap();
    assert!(!serde_json::to_string(&status).unwrap().contains(challenge));
    assert_eq!(counts(), after);
    drop(store);
    let store = Store::open_owned_for_test(&path, Default::default()).unwrap();
    assert_eq!(store.execute(&ak.id, &request).unwrap(), first);
    let before = counts();
    let finish = Operation::ContactPairingComplete {
        request_id: "finish".into(),
        pairing_id: p.id.clone(),
        challenge: challenge.clone(),
    };
    let done = store.execute(&bk.id, &finish).unwrap();
    assert_eq!(store.execute(&bk.id, &finish).unwrap(), done);
    assert!(store.execute(&ak.id, &request).is_err());
    assert_eq!(counts(), (before.0 + 1, before.1, 0, before.3, before.4));
    let leaked:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM durable_journal_facts WHERE instr(body,CAST(?1 AS BLOB))>0)",[challenge],|row|row.get(0)).unwrap();
    assert!(!leaked);
}

#[test]
fn pending_ceiling_and_latest_pairing_survive_out_of_order_completion() {
    let dir = tempfile::tempdir().unwrap();
    let store =
        Store::initialize_owned_for_test(&dir.path().join("state.db"), Default::default()).unwrap();
    let a = store.create_identity("a").unwrap();
    let b = store.create_identity("b").unwrap();
    let until = chrono::Utc::now().timestamp() + 3600;
    let ak = store.issue(&a.id, Scope::operator(), until).unwrap();
    let bk = store.issue(&b.id, Scope::operator(), until).unwrap();
    let first = start(&store, &ak.id, &b.id, "first");
    let mut latest = first.id.clone();
    for i in 1..32 {
        latest = start(&store, &ak.id, &b.id, &format!("pair-{i}")).id;
    }
    let overflow = Operation::ContactPairingStart {
        request_id: "overflow".into(),
        peer_identity_id: b.id.clone(),
        expires_at: until - 3100,
    };
    assert_eq!(
        store.execute(&ak.id, &overflow).unwrap_err().code,
        "capacity-exceeded"
    );
    store
        .execute(
            &bk.id,
            &Operation::ContactPairingComplete {
                request_id: "complete".into(),
                pairing_id: first.id,
                challenge: first.challenge.unwrap(),
            },
        )
        .unwrap();
    assert!(
        matches!(store.execute(&ak.id,&Operation::ContactState{peer_identity_id:b.id.clone()}).unwrap(),
        Outcome::Contact(c) if c.ownership==OwnershipState::Pending && c.pairing_id.as_deref()==Some(latest.as_str()))
    );
    assert_eq!(
        store.execute(&ak.id, &overflow).unwrap_err().code,
        "capacity-exceeded"
    );
    start(&store, &ak.id, &b.id, "released");
}

#[test]
fn failed_pairing_append_cannot_spend_an_attempt_or_publish_a_receipt() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state.db");
    let store = Store::initialize_owned_for_test(&path, Default::default()).unwrap();
    let owner = store.create_identity("issuer").unwrap();
    let peer = store.create_identity("peer").unwrap();
    let until = chrono::Utc::now().timestamp() + 3600;
    let ak = store.issue(&owner.id, Scope::operator(), until).unwrap();
    let bk = store.issue(&peer.id, Scope::operator(), until).unwrap();
    let pending = start(&store, &ak.id, &peer.id, "issue");
    let attempt = |n, challenge| Operation::ContactPairingComplete {
        request_id: format!("attempt-{n}"),
        pairing_id: pending.id.clone(),
        challenge,
    };
    let bad = |n| attempt(n, "wrong".into());
    let db = rusqlite::Connection::open(&path).unwrap();
    db.execute_batch("CREATE TRIGGER fail_pairing BEFORE INSERT ON durable_journal_facts
                      WHEN NEW.subject_kind=49 BEGIN SELECT RAISE(ABORT,'isolated pairing failure'); END;").unwrap();
    assert_eq!(
        store.execute(&bk.id, &bad(1)).unwrap_err().code,
        "storage-unavailable"
    );
    db.execute_batch("DROP TRIGGER fail_pairing").unwrap();
    assert!(matches!(
        store.execute(&bk.id, &Operation::RequestStatus { request_id:"attempt-1".into() }).unwrap(),
        Outcome::RequestStatus { state, outcome: None } if state == "not_found"
    ));
    for i in 1..=4 {
        let result = store.execute(&bk.id, &bad(i)).unwrap();
        assert!(
            matches!(&result, Outcome::ContactPairing(p) if p.state == OwnershipState::Pending)
        );
        assert_eq!(store.execute(&bk.id, &bad(i)).unwrap(), result);
    }
    let result = store
        .execute(&bk.id, &attempt(5, pending.challenge.unwrap()))
        .unwrap();
    assert!(
        matches!(result, Outcome::ContactPairing(p) if p.state == OwnershipState::VerifiedNative)
    );
}

#[test]
fn replay_after_four_misses_keeps_exactly_one_presentation_and_no_reset() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("pairing-restart.db");
    let store = Store::initialize_owned_for_test(&path, Default::default()).unwrap();
    let owner = store.create_identity("owner").unwrap();
    let peer = store.create_identity("peer").unwrap();
    let until = chrono::Utc::now().timestamp() + 3600;
    let ak = store.issue(&owner.id, Scope::operator(), until).unwrap();
    let bk = store.issue(&peer.id, Scope::operator(), until).unwrap();
    let request = Operation::ContactPairingStart {
        request_id: "start".into(),
        peer_identity_id: peer.id.clone(),
        expires_at: until - 3100,
    };
    let original = store.execute(&ak.id, &request).unwrap();
    let Outcome::ContactPairing(pairing) = &original else {
        panic!("pending challenge");
    };
    let attempt = |n, challenge| Operation::ContactPairingComplete {
        request_id: format!("presentation-{n}"),
        pairing_id: pairing.id.clone(),
        challenge,
    };
    let miss = |n| attempt(n, "wrong".into());
    for i in 1..=4 {
        assert!(matches!(store.execute(&bk.id, &miss(i)).unwrap(),
            Outcome::ContactPairing(p) if p.state == OwnershipState::Pending && p.challenge.is_none()));
    }
    drop(store);
    let store = Store::open_owned_for_test(&path, Default::default()).unwrap();
    // Retrying either original must preserve both the challenge and attempt history.
    assert_eq!(store.execute(&ak.id, &request).unwrap(), original);
    assert!(matches!(store.execute(&bk.id, &miss(4)).unwrap(),
        Outcome::ContactPairing(p) if p.state == OwnershipState::Pending && p.challenge.is_none()));
    let exhausted = store.execute(&bk.id, &miss(5)).unwrap();
    assert!(matches!(&exhausted, Outcome::ContactPairing(p)
        if p.state == OwnershipState::AttemptsExceeded && p.challenge.is_none()));
    drop(store);
    let store = Store::open_owned_for_test(&path, Default::default()).unwrap();
    assert_eq!(store.execute(&bk.id, &miss(5)).unwrap(), exhausted);
    assert_eq!(
        store.execute(&ak.id, &request).unwrap_err().code,
        "pairing-used"
    );
    let correct = attempt(6, pairing.challenge.clone().unwrap());
    assert_eq!(
        store.execute(&bk.id, &correct).unwrap_err().code,
        "pairing-used"
    );
    let revoke = Operation::ContactPairingRevoke {
        request_id: "revoke".into(),
        pairing_id: pairing.id.clone(),
    };
    assert!(matches!(store.execute(&ak.id, &revoke).unwrap(),
        Outcome::ContactPairing(p) if p.state == OwnershipState::Revoked && p.challenge.is_none()));
    assert_eq!(
        store.execute(&bk.id, &miss(5)).unwrap_err().code,
        "forbidden"
    );
}
