//! Controlled trusted-observer boundary, not a physical SIP/Core qualification.
use super::*;
use crate::{
    InitialTelephoneMediaOrigin, InitialTelephoneReadyObservation,
    PrivateInitialTelephoneRuntimeObservation,
};
use connect_protocol::transitions::OperationState;
mod scheduling;
mod source;

struct Captured {
    value: InitialTelephoneReadyObservation,
    changed: bool,
    calls: std::sync::atomic::AtomicUsize,
}
impl PrivateInitialTelephoneRuntimeObservation for Captured {
    fn observe_private(&self) -> Result<InitialTelephoneReadyObservation> {
        let mut value = self.value.clone();
        if self.changed && self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst) > 0 {
            value.stream_revision += 1;
        }
        Ok(value)
    }
}
impl crate::InitialTelephoneRuntimeObservation for Captured {
    fn observe(&self) -> Result<InitialTelephoneReadyObservation> {
        Ok(self.value.clone())
    }
}
fn consent() -> (
    Fixture,
    NativeConsultationOrigin,
    InitialTelephonePolicy,
    InitialTelephoneOrigin,
    Arc<InitialTelephoneMediaOrigin>,
    Captured,
    Arc<InitialTelephoneSignaling>,
) {
    let (f, parent, policy, _, initial) = prepared();
    let signal = signaling(&f, &initial);
    let capture = signal.capture_answer(signal.sip_call_id(), "PCMU").unwrap();
    let media = f
        .store
        .record_private_initial_telephone_answer(&capture)
        .unwrap()
        .media
        .unwrap();
    let observed = Captured {
        value: InitialTelephoneReadyObservation {
            runtime_connection_id: signal.runtime_connection_id().into(),
            call_id: signal.sip_call_id().into(),
            participant_id: initial.source().target.participant_id.clone(),
            membership_epoch: initial.source().target.membership_epoch,
            generation: 1,
            stream_revision: 2,
            participant_revision: 2,
            streams: vec!["telephone-audio".into()],
        },
        changed: false,
        calls: Default::default(),
    };
    (f, parent, policy, initial, media, observed, signal)
}
fn public_state(f: &Fixture) -> Vec<String> {
    // Public Session state is owned by the Rust Session projection.
    f.runtime_public_state()
}

#[test]
fn mounted_quarantine_requires_unclaimed_parent_and_exact_answer_without_sql() {
    use crate::transitions::private_execution::sip;
    let (f, parent, policy, _, media, ready, _) = consent();
    let answer = crate::provisioning::canonical_json(&json!({
        "kind":"answered", "runtime_connection_id":media.runtime_connection_id(),
        "call_id":media.sip_call_id(), "codec":media.codec(),
    }))
    .unwrap();
    let check = |connected| {
        let mut c = f.store.connection().unwrap();
        thread_local! { static SQL: std::cell::Cell<u32> = const { std::cell::Cell::new(0) }; }
        c.trace(Some(|_| SQL.set(SQL.get() + 1)));
        SQL.set(0);
        let runtime = f.store.runtime_epoch();
        assert_eq!(
            sip::private_answer(&c, &media, &policy, &answer, runtime, true).unwrap(),
            Some(connected)
        );
        assert!(sip::private_answer(&c, &media, &policy, "{}", runtime, true).is_err());
        assert!(sip::private_answer(&c, &media, &policy, &answer, "earlier", true).is_err());
        let mut sibling = policy.clone();
        sibling.endpoint_credential_id.push_str("_other");
        assert!(sip::private_answer(&c, &media, &sibling, &answer, runtime, true).is_err());
        let live = sip::private_call(&c, &media, &policy, &answer, runtime);
        if connected {
            assert!(live.unwrap());
        } else {
            assert!(live.is_err());
        }
        c.trace(None);
        assert_eq!(SQL.get(), 0, "mounted answer consulted SQLite");
    };
    check(false);
    f.store
        .record_private_initial_telephone_connected(media.clone(), &ready)
        .unwrap();
    check(true);
    f.store
        .execute_operation_action(
            &f.keys[0],
            connect_protocol::transitions::OperationAction::Cancel {
                operation_id: "cancel-quarantine".into(),
                target_operation_id: parent.request().operation_id.clone(),
                reason: None,
            },
        )
        .unwrap();
    let c = f.store.connection().unwrap();
    assert!(
        sip::private_answer(&c, &media, &policy, &answer, f.store.runtime_epoch(), true).is_err()
    );
}

#[test]
fn private_admission_uses_own_observed_codec_without_public_codec_or_media_authority() {
    let (f, _, _, _, media, _, _) = consent();
    let before = public_state(&f);
    let read = f
        .store
        .try_private_initial_telephone_admission_read(media.clone())
        .unwrap();
    assert!(read.current() && read.is_private_admission() && !read.is_connected());
    assert_eq!(read.accepted_capabilities(), &json!({"audio":["g.711-mu"]}));
    drop(read);
    assert_eq!(public_state(&f), before);
    assert!(f
        .store
        .try_initial_telephone_media_read(media.clone())
        .is_err());
    assert!(f
        .store
        .try_initial_telephone_signal_read(
            media,
            crate::InitialTelephoneSignalDirection::FromTelephone
        )
        .is_err());
}

#[test]
fn private_ready_preserves_root_and_public_presence_and_emits_only_to_original_private_members() {
    let (f, parent, _, initial, media, observed, _) = consent();
    let before = public_state(&f);
    let cache = f.store.session_ready_origins.lock().unwrap().len();
    assert!(f
        .store
        .record_initial_telephone_connected(media.clone(), &observed)
        .is_err());
    for _ in 0..2 {
        let record = f
            .store
            .record_private_initial_telephone_connected(media.clone(), &observed)
            .unwrap();
        assert_eq!(record.state, OperationState::Completed);
        let read = f
            .store
            .try_private_initial_telephone_admission_read(media.clone())
            .unwrap();
        assert!(read.is_connected() && read.is_private_admission());
    }
    assert_eq!(public_state(&f), before);
    assert_eq!(f.store.session_ready_origins.lock().unwrap().len(), cache);
    assert!(f
        .store
        .try_initial_telephone_media_read(media.clone())
        .is_err());
    let root = roots::row(&f.store.connection().unwrap(), parent.record_id(), false)
        .unwrap()
        .unwrap();
    assert_eq!(root.record.state, OperationState::Accepted);
    assert!(root.worker.is_none());
    let child = proof(&f.store, parent.record_id());
    assert_eq!(child.actions.len(), 6);
    assert!(matches!(child.actions.last(), Some(ChildAction::Ready(_))));
    assert_eq!(child.notices.len(), 1);
    let notice = &child.notices[0];
    assert_eq!(notice.connection.connection_id, initial.connection_id());
    assert_eq!(notice.connection.state, "ready");
    let mut audience = notice
        .audience
        .iter()
        .map(|(_, id, pid, epoch)| (id, pid, epoch))
        .collect::<Vec<_>>();
    let mut expected = initial
        .source()
        .audience
        .iter()
        .map(|m| (&m.identity_id, &m.participant_id, &m.membership_epoch))
        .collect::<Vec<_>>();
    audience.sort();
    expected.sort();
    assert_eq!(audience, expected);
    let details = child.connected.unwrap();
    assert_eq!(details["private_audio"], true);
    assert_eq!(
        details["private_consultation_record_id"],
        parent.record_id()
    );
}

#[test]
fn private_admission_interval_fences_original_execution_and_independent_route_then_releases() {
    let (f, _, policy, _, media, _, _) = consent();
    let read = f
        .store
        .try_private_initial_telephone_admission_read(media)
        .unwrap();
    let identities = [
        f.keys[0].as_str(),
        f.keys[1].as_str(),
        f.keys[2].as_str(),
        policy.route_credential_id.as_str(),
    ]
    .map(|key| f.store.revalidate(key).unwrap().identity_id);
    for identity in &identities {
        assert!(f
            .store
            .try_acquire_authority(&[
                AuthorityScope::identity(identity, AuthorityMode::Write).unwrap()
            ])
            .is_err());
    }
    drop(read);
    for identity in &identities {
        drop(
            f.store
                .try_acquire_authority(&[
                    AuthorityScope::identity(identity, AuthorityMode::Write).unwrap()
                ])
                .unwrap(),
        );
    }
}

#[test]
fn private_admission_rechecks_original_authority_and_cannot_outlive_root_claim() {
    for fault in 0..9 {
        let (f, parent, policy, initial, media, observed, _) = consent();
        match fault {
            0 => faults::revoke(&f, &f.keys[0]),
            1 => faults::revoke(&f, &policy.endpoint_credential_id),
            2 => faults::revoke(&f, &policy.route_credential_id),
            3 => faults::endpoint(&f, &policy),
            4 => faults::remove(&f, 1),
            5 => faults::cancel(&f, &parent),
            6 => faults::claim(&f, &parent),
            7 => faults::cancel_operation(&f, initial.operation_id()),
            _ => {
                let member = f.remove_member(2);
                f.change_member(
                    &f.admin,
                    "return-phone-new-epoch".into(),
                    connect_protocol::membership::MembershipAction::Add {
                        identity_id: member.identity_id,
                        kind: member.kind,
                        role: "participant".into(),
                    },
                );
            }
        }
        assert!(
            f.store
                .try_private_initial_telephone_admission_read(media.clone())
                .is_err(),
            "fault {fault}"
        );
        assert!(
            f.store
                .record_private_initial_telephone_connected(media, &observed)
                .is_err(),
            "fault {fault}"
        );
        let child = proof(&f.store, parent.record_id());
        assert!(
            child.connected.is_none() && child.notices.is_empty(),
            "fault {fault}"
        );
    }
}

#[test]
fn private_ready_rejects_wrong_physical_capture_and_rolls_back_changed_observation() {
    let (f, _, _, initial, media, mut observed, _) = consent();
    let original = observed.value.clone();
    for fault in 0..7 {
        observed.value = original.clone();
        match fault {
            0 => observed.value.runtime_connection_id = "other-core".into(),
            1 => observed.value.call_id = "other-call".into(),
            2 => observed.value.membership_epoch += 1,
            3 => observed.value.generation += 1,
            4 => observed.value.stream_revision = 1,
            5 => observed.value.streams = vec!["other-audio".into()],
            _ => observed.value.participant_revision = 0,
        }
        assert!(
            f.store
                .record_private_initial_telephone_connected(media.clone(), &observed)
                .is_err(),
            "fault {fault}"
        );
    }
    observed.value = original;
    observed.changed = true;
    let before = f.count("journal");
    assert!(f
        .store
        .record_private_initial_telephone_connected(media.clone(), &observed)
        .is_err());
    assert_eq!(f.count("journal"), before);
    let child = proof(&f.store, initial.source().parent.record_id());
    assert_eq!(child.state, OperationState::Preparing);
    assert!(child.accepted && child.connected.is_none() && child.notices.is_empty());
    assert!(!f
        .store
        .try_private_initial_telephone_admission_read(media)
        .unwrap()
        .is_connected());
}

#[test]
fn private_ready_sql_refuses_public_shape_or_wrong_original_quarantine_binding() {
    let (f, parent, _, initial, _, observed, _) = consent();
    let v = observed.value;
    let details = json!({"connection_id":initial.connection_id(),"participant_id":v.participant_id,"membership_epoch":v.membership_epoch,"generation":v.generation,"endpoint_id":initial.source().endpoint_id,"device_id":initial.source().device_id,"stream_revision":2,"participant_revision":2,"streams":v.streams,"codec":"g.711-mu","private_audio":true,"private_consultation_record_id":parent.record_id(),"runtime_connection_id":v.runtime_connection_id,"call_id":v.call_id});
    let valid = |v: &serde_json::Value| {
        permits(
            &f.store,
            parent.record_id(),
            ChildAction::Ready(v.to_string()),
        )
    };
    assert!(valid(&details));
    for fault in 0..6 {
        let mut bad = details.clone();
        match fault {
            0 => {
                bad.as_object_mut().unwrap().remove("private_audio");
            }
            1 => bad["private_consultation_record_id"] = json!(initial.record_id()),
            2 => bad["runtime_connection_id"] = json!("other-core"),
            3 => bad["stream_revision"] = json!(1),
            4 => bad["codec"] = json!("opus"),
            _ => bad["membership_epoch"] = json!(999),
        }
        assert!(!valid(&bad), "fault {fault}");
    }
    let child = proof(&f.store, parent.record_id());
    assert!(child.connected.is_none() && child.notices.is_empty());
}

#[test]
fn private_ready_cleanup_records_original_absence_after_revocation_and_cannot_reopen() {
    let (f, _, policy, _, media, observed, signal) = consent();
    f.store
        .record_private_initial_telephone_connected(media.clone(), &observed)
        .unwrap();
    faults::revoke(&f, &policy.endpoint_credential_id);
    assert!(f
        .store
        .try_private_initial_telephone_admission_read(media.clone())
        .is_err());
    f.store
        .settle_initial_telephone_cleanup(&signal, &ControlledAbsent(true))
        .unwrap();
    assert!(f
        .store
        .try_private_initial_telephone_admission_read(media)
        .is_err());
}

#[test]
fn private_admission_expiry_requires_cleanup_instead_of_continuing_execution_authority() {
    let (f, parent, mut policy) = fixture();
    policy.timeout_seconds = 3;
    let reservation = f
        .store
        .reserve_sip_consultation_leg(&parent, policy)
        .unwrap();
    let initial = f
        .store
        .prepare_private_initial_telephone(&reservation)
        .unwrap();
    let signal = signaling(&f, &initial);
    let capture = signal.capture_answer(signal.sip_call_id(), "PCMU").unwrap();
    let media = f
        .store
        .record_private_initial_telephone_answer(&capture)
        .unwrap()
        .media
        .unwrap();
    let read = f
        .store
        .try_private_initial_telephone_admission_read(media.clone())
        .unwrap();
    assert!(read.expires_at() <= initial.expires_at());
    drop(read);
    let until = (initial.expires_at() - crate::now() + 1).max(1) as u64;
    std::thread::sleep(std::time::Duration::from_secs(until));
    assert!(f
        .store
        .try_private_initial_telephone_admission_read(media)
        .is_err());
    f.store
        .settle_initial_telephone_cleanup(&signal, &ControlledAbsent(true))
        .unwrap();
}

#[test]
fn private_ready_is_not_public_reconnect_coverage_when_public_connections_are_lost() {
    let (f, _, _, initial, media, observed, _) = consent();
    f.store
        .record_private_initial_telephone_connected(media, &observed)
        .unwrap();
    f.engage_session();
    let slots = f
        .offers
        .lock()
        .unwrap()
        .iter()
        .map(|lease| lease.connection_id().to_owned())
        .collect::<Vec<_>>();
    assert_eq!(slots.len(), 3);
    assert!(!slots.iter().any(|id| id == initial.connection_id()));
    for id in slots {
        f.retire_connection(&id);
    }
    f._session_host
        .as_ref()
        .unwrap()
        .public_loss_for_test("session");
    assert!(proof(&f.store, initial.source().parent.record_id())
        .connected
        .is_some());
    let (_, pending) = f.store.session_reconnect_page("").unwrap();
    assert!(
        pending.contains(&(f.cid.clone(), "session".into())),
        "a quarantined private candidate cannot keep a lost public bridge connected"
    );
}

#[test]
fn private_ready_backup_preserves_quarantine_capture_but_refuses_old_runtime_readiness() {
    let (f, _, _, initial, media, observed, _) = consent();
    f.store
        .record_private_initial_telephone_connected(media.clone(), &observed)
        .unwrap();
    let backup = f._dir.path().join("private-ready-backup.sqlite3");
    let snapshot = f.store.backup(&backup).unwrap();
    assert_eq!(Store::inspect_snapshot(&backup).unwrap(), snapshot);
    let restored = open_backup(&f, &backup).unwrap();
    assert_ne!(restored.runtime_epoch(), f.store.runtime_epoch());
    assert!(restored
        .try_private_initial_telephone_admission_read(media.clone())
        .is_err());
    assert!(restored
        .record_private_initial_telephone_connected(media, &observed)
        .is_err());
    let child = proof(&restored, initial.source().parent.record_id());
    let details = child.connected.unwrap();
    assert_eq!(details["private_audio"], true);
    assert_eq!(details["stream_revision"], 2);
    assert_eq!(
        details["runtime_connection_id"],
        observed.value.runtime_connection_id
    );
    assert_eq!(child.start.record, initial.record_id());
    assert!(child.accepted);
}
