//! Controlled Store writer boundaries; no physical signaling IO is claimed.
use super::*;
use connect_durable::session_journal::SUBJECT_SIGNAL;
use connect_protocol::native_dtmf::{SourceObservation, SubmissionDisposition as D};
use connect_protocol::transitions::{OperationAction, OperationState};
use std::{collections::BTreeSet, sync::Arc};
pub(super) struct Signals {
    pub(super) f: Fixture,
    request: PeerAuthorityRequest,
    source: Arc<crate::NativeMediaOrigin>,
    targets: Vec<Arc<crate::NativeMediaOrigin>>,
    pub(super) lease: crate::NativeStreamLease,
    registrations: Vec<crate::SessionOfferLease>,
    roster: Option<crate::RuntimeRoster>,
}
pub(super) fn fixture(receive: bool, count: usize) -> Signals {
    registered_fixture(receive, count, false)
}
fn registered_fixture(receive: bool, count: usize, late_listener: bool) -> Signals {
    // The installed signal owner requires observed Session registrations on
    // both sides. Keep the leases alive through the last delivery or recovery.
    let (f, mut request, registrations, roster) = match count {
        1 => {
            let (f, request, leases, roster) = signal_fixture::signal_pair_roster();
            (f, request, Vec::from(leases), Some(roster))
        }
        2 => {
            let (f, request, leases) = if late_listener {
                signal_fixture::signal_trio_late_listener()
            } else {
                signal_fixture::signal_trio()
            };
            (
                Arc::try_unwrap(f).ok().unwrap(),
                request,
                Vec::from(leases),
                None,
            )
        }
        _ => panic!("unexpected recipient count"),
    };
    let source = registrations[0].origin().clone();
    let targets = registrations[1..]
        .iter()
        .map(|r| r.origin().clone())
        .collect();
    if !receive {
        for key in &f.keys[1..=count] {
            f.drop_operation(key, "dtmf.receive");
        }
    }
    request.command = PeerCommand::NativeStream(Intent {
        command: Command::Dtmf,
        operation_id: "signal-recipients".into(),
        conversation_id: source.conversation_id().into(),
        session_id: source.session_id().into(),
        connection_id: source.connection_id().into(),
        expected_revision: None,
        by_participant: None,
        payload: json!({"digits":"12#","duration_ms":100,"method":"info","source":"sip-info","observation_id":"untrusted-payload"}),
    });
    let proof = admit(&f, &request).unwrap();
    let lease = f.store.prepare_session_signal(&f.keys[0], &proof).unwrap();
    drop(proof);
    Signals {
        f,
        request,
        source,
        targets,
        lease,
        registrations,
        roster,
    }
}

// Signal evidence is one sealed fact per transition with no public delivery.
// Decode the original payload to count actual frozen recipient bindings.
fn facts(s: &Signals) -> Vec<serde_json::Value> {
    signal_facts(&s.f.store)
}
pub(super) fn signal_facts(store: &Store) -> Vec<serde_json::Value> {
    let c = store.connection().unwrap();
    let mut q = c
        .prepare("SELECT body FROM durable_journal_facts WHERE subject_kind=?1 ORDER BY seq")
        .unwrap();
    q.query_map([SUBJECT_SIGNAL], |r| r.get::<_, Vec<u8>>(0))
        .unwrap()
        .map(|row| {
            let body = row.unwrap();
            serde_json::from_slice(&body[..body.len() - 32]).unwrap()
        })
        .collect()
}
fn evidence(s: &Signals, variant: &str) -> usize {
    facts(s)
        .into_iter()
        .filter(|fact| fact.get(variant).is_some())
        .count()
}
fn frozen_targets(s: &Signals) -> usize {
    facts(s)
        .into_iter()
        .filter_map(|fact| fact["Open"]["targets"].as_object().map(|v| v.len()))
        .sum()
}

fn observed(s: &Signals) -> SourceObservation {
    SourceObservation {
        envelope_id: "actual-verified-frame".into(),
        received_at: chrono::Utc::now(),
        stream_revision: s.lease.expected_revision(),
        credential_revision: s.source.credential_epoch() + 1,
        signing_key_id: s.request.key_id.clone(),
        signing_algorithm: s.request.algorithm.clone(),
    }
}
fn recipients(s: &Signals) -> Vec<crate::NativeDtmfRecipient> {
    s.targets
        .iter()
        .enumerate()
        .map(|(i, origin)| crate::NativeDtmfRecipient {
            origin: origin.clone(),
            registration_id: format!("actual-registration-{i}"),
        })
        .collect()
}
pub(super) fn freeze(s: &Signals) -> crate::NativeDtmfBatch {
    let proof = admit(&s.f, &s.request).unwrap();
    s.f.store
        .prepare_native_dtmf_with_peer(
            &s.lease,
            s.source.clone(),
            recipients(s),
            &proof,
            observed(s),
        )
        .unwrap()
}
fn reserve(s: &Signals, b: &crate::NativeDtmfBatch, index: usize) {
    let read = s.f.store.try_native_dtmf_read(&b.targets()[index]).unwrap();
    s.f.store
        .try_start_native_dtmf_write(&read, &format!("signed-output-{index}"))
        .unwrap();
}
fn get(s: &Signals) -> connect_protocol::transitions::OperationRecord {
    s.f.store
        .execute_operation_action(
            &s.f.keys[0],
            OperationAction::Get {
                operation_id: "signal-recipients".into(),
            },
        )
        .unwrap()
}
#[test]
fn dtmf_freezes_actual_observation_and_recipient_without_payload_provenance_or_an_idle_reader() {
    let s = fixture(true, 1);
    let b = freeze(&s);
    assert_eq!(b.observation().envelope_id, "actual-verified-frame");
    assert_eq!(
        b.targets()[0].origin().connection_id(),
        s.targets[0].connection_id()
    );
    assert_eq!(evidence(&s, "Open"), 1);
    assert_eq!(frozen_targets(&s), 1);
    let original = b.record().unwrap();
    // A retry has receipt authority only. It may read the same admission
    // but cannot freeze another recipient list or create new work.
    let proof = admit(&s.f, &s.request).unwrap();
    assert_eq!(
        s.f.store
            .prepare_native_dtmf_with_peer(
                &s.lease,
                s.source.clone(),
                recipients(&s),
                &proof,
                observed(&s)
            )
            .unwrap_err()
            .code,
        "forbidden"
    );
    assert_eq!(
        s.f.store
            .session_signal_record(&s.f.keys[0], &proof)
            .unwrap()
            .unwrap(),
        original
    );
    assert_eq!(evidence(&s, "Open"), 1);
    assert_eq!(frozen_targets(&s), 1);
    drop(proof);
    let actor = s.f.store.revalidate(&s.f.keys[0]).unwrap();
    let scopes = [
        crate::AuthorityScope::identity(&actor.identity_id, crate::AuthorityMode::Write).unwrap(),
    ];
    // Queued batch contains only metadata; it cannot hold this writer out.
    assert!(s.f.store.try_acquire_authority(&scopes).is_ok());
    assert!(!format!("{b:?}").contains("actual-verified-frame"));
}
#[test]
fn dtmf_recipient_requires_separate_named_receive_permission_before_freezing_any_work() {
    let s = fixture(false, 1);
    let proof = admit(&s.f, &s.request).unwrap();
    let before = facts(&s).len();
    assert_eq!(
        s.f.store
            .prepare_native_dtmf_with_peer(
                &s.lease,
                s.source.clone(),
                recipients(&s),
                &proof,
                observed(&s)
            )
            .unwrap_err()
            .code,
        "forbidden"
    );
    assert_eq!(evidence(&s, "Open"), 0);
    assert_eq!(frozen_targets(&s), 0);
    assert_eq!(facts(&s).len(), before);
}
#[test]
fn dtmf_reserves_one_actual_output_frame_and_records_immutable_local_submission_once() {
    let s = fixture(true, 1);
    let b = freeze(&s);
    let t = &b.targets()[0];
    assert!(s
        .f
        .store
        .try_record_native_dtmf_outcome(t, D::LocalSubmitted)
        .is_err());
    assert!(s
        .f
        .store
        .try_record_native_dtmf_outcome(t, D::OutcomeUnknown)
        .is_err());
    let read = s.f.store.try_native_dtmf_read(t).unwrap();
    s.f.store
        .try_start_native_dtmf_write(&read, "actual-signed-output")
        .unwrap();
    s.f.store
        .try_start_native_dtmf_write(&read, "actual-signed-output")
        .unwrap();
    assert_eq!(
        s.f.store
            .try_start_native_dtmf_write(&read, "replacement-output")
            .unwrap_err()
            .code,
        "conflict"
    );
    drop(read);
    let before = facts(&s).len();
    s.f.store
        .try_record_native_dtmf_outcome(t, D::LocalSubmitted)
        .unwrap();
    s.f.store
        .try_record_native_dtmf_outcome(t, D::LocalSubmitted)
        .unwrap();
    assert_eq!(facts(&s).len(), before + 1);
    assert_eq!(
        s.f.store
            .try_record_native_dtmf_outcome(t, D::OutcomeUnknown)
            .unwrap_err()
            .code,
        "conflict"
    );
    assert!(s.f.store.try_native_dtmf_read(t).is_err());
    // The last immutable outcome publishes the terminal receipt itself.
    let done = get(&s);
    assert_eq!(done.state, OperationState::Completed);
    assert_eq!(s.f.store.finish_native_dtmf(&b).unwrap(), done);
    assert_eq!(facts(&s).len(), before + 1);
    let result = done.result.as_ref().unwrap();
    assert_eq!(result["local_submission_only"], true);
    assert_eq!(result["local_work_complete"], true);
    assert_eq!(result["source_observation_id"], "actual-verified-frame");
    assert_eq!(result["signal_source"], "uctp-native");
    assert_eq!(result["recipients"][0]["frame_id"], "actual-signed-output");
    assert_eq!(s.f.store.finish_native_dtmf(&b).unwrap(), done);
    let proof = admit(&s.f, &s.request).unwrap();
    assert_eq!(
        s.f.store
            .session_signal_record(&s.f.keys[0], &proof)
            .unwrap()
            .unwrap(),
        done
    );
    // A metadata handle is not an IO grant. The execution boundary must
    // return no work and leave all original delivery evidence intact.
    assert!(s
        .f
        .store
        .begin_native_stream_with_peer(&s.f.keys[0], &proof)
        .unwrap()
        .is_none());
    assert_eq!(get(&s), done);
    for part in ["Open", "Start", "Outcome"] {
        assert_eq!(evidence(&s, part), 1, "{part}");
    }
}
#[test]
fn dtmf_current_source_and_recipient_signal_rights_are_rechecked_after_queueing() {
    for actor in [0, 1] {
        let s = fixture(true, 1);
        let b = freeze(&s);
        let admin = s.f.store.revalidate(&s.f.admin).unwrap();
        s.f.store.revoke(&admin, &s.f.keys[actor]).unwrap();
        assert!(s.f.store.try_native_dtmf_read(&b.targets()[0]).is_err());
        s.f.store
            .try_record_native_dtmf_outcome(&b.targets()[0], D::NotStarted)
            .unwrap();
        assert_eq!(
            s.f.store.finish_native_dtmf(&b).unwrap().state,
            OperationState::Failed
        );
    }
}
#[test]
fn dtmf_captured_fact_survives_revocation_and_retirement_without_reviving_io() {
    let s = fixture(true, 1);
    let b = freeze(&s);
    reserve(&s, &b, 0);
    let admin = s.f.store.revalidate(&s.f.admin).unwrap();
    s.f.store.revoke(&admin, &s.f.keys[1]).unwrap();
    s.registrations[1].retire();
    assert_eq!(s.targets[0].session_offer_live(), Some(false));
    assert!(s.f.store.try_native_dtmf_read(&b.targets()[0]).is_err());
    s.f.store
        .try_record_native_dtmf_outcome(&b.targets()[0], D::LocalSubmitted)
        .unwrap();
    assert_eq!(
        s.f.store.finish_native_dtmf(&b).unwrap().state,
        OperationState::Completed
    );
    assert_eq!(s.targets[0].session_offer_live(), Some(false));
}
#[test]
fn dtmf_unknown_local_outcome_preserves_identity_and_frees_only_stopped_control_work() {
    let s = fixture(true, 1);
    let b = freeze(&s);
    reserve(&s, &b, 0);
    s.f.store
        .try_record_native_dtmf_outcome(&b.targets()[0], D::OutcomeUnknown)
        .unwrap();
    let done = s.f.store.finish_native_dtmf(&b).unwrap();
    assert_eq!(done.state, OperationState::Unknown);
    assert_eq!(
        done.problem.as_ref().unwrap()["signal"]["local_work_complete"],
        true
    );
    let proof = admit(&s.f, &s.request).unwrap();
    assert_eq!(
        s.f.store
            .session_signal_record(&s.f.keys[0], &proof)
            .unwrap()
            .unwrap(),
        done
    );
    // A metadata handle is not an IO grant. The execution boundary must
    // return no work and leave all original delivery evidence intact.
    assert!(s
        .f
        .store
        .begin_native_stream_with_peer(&s.f.keys[0], &proof)
        .unwrap()
        .is_none());
    assert_eq!(get(&s), done);
    for part in ["Open", "Start", "Outcome"] {
        assert_eq!(evidence(&s, part), 1, "{part}");
    }
    drop(proof);
    let mut next = s.request.clone();
    let PeerCommand::NativeStream(w) = &mut next.command else {
        panic!()
    };
    w.operation_id = "next-desired-signal".into();
    let proof = admit(&s.f, &next).unwrap();
    let next =
        s.f.store
            .prepare_session_signal(&s.f.keys[0], &proof)
            .unwrap();
    let mut obs = observed(&s);
    obs.envelope_id = "next-signed-frame".into();
    let resumed =
        s.f.store
            .prepare_native_dtmf_with_peer(&next, s.source.clone(), recipients(&s), &proof, obs)
            .unwrap();
    assert_eq!(resumed.record().unwrap().state, OperationState::Preparing);
    assert_ne!(resumed.record().unwrap().record_id, done.record_id);
}
#[test]
fn dtmf_partial_known_submission_and_cancelled_no_effect_have_truthful_distinct_outcomes() {
    let s = fixture(true, 2);
    let b = freeze(&s);
    reserve(&s, &b, 0);
    s.f.store
        .try_record_native_dtmf_outcome(&b.targets()[0], D::LocalSubmitted)
        .unwrap();
    s.f.store
        .try_record_native_dtmf_outcome(&b.targets()[1], D::NotStarted)
        .unwrap();
    let done = s.f.store.finish_native_dtmf(&b).unwrap();
    assert_eq!(done.state, OperationState::Failed);
    assert_eq!(done.problem.as_ref().unwrap()["code"], "partial-submission");
    assert_eq!(
        done.problem.as_ref().unwrap()["signal"]["recipients"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    let s = fixture(true, 1);
    let b = freeze(&s);
    s.f.store
        .execute_operation_action(
            &s.f.keys[0],
            OperationAction::Cancel {
                operation_id: "cancel-signal".into(),
                target_operation_id: "signal-recipients".into(),
                reason: None,
            },
        )
        .unwrap();
    assert!(s.f.store.try_native_dtmf_read(&b.targets()[0]).is_err());
    s.f.store
        .try_record_native_dtmf_outcome(&b.targets()[0], D::NotStarted)
        .unwrap();
    assert_eq!(
        s.f.store.finish_native_dtmf(&b).unwrap().state,
        OperationState::Cancelled
    );
}
#[test]
fn dtmf_outcome_storage_failure_rolls_back_its_fact_and_original_token_recovers_without_io() {
    let s = fixture(true, 1);
    let b = freeze(&s);
    reserve(&s, &b, 0);
    let c = s.f.store.connection().unwrap();
    c.execute_batch(&format!(
        "CREATE TRIGGER controlled_signal_failure BEFORE INSERT ON durable_journal_facts
         WHEN NEW.subject_kind={SUBJECT_SIGNAL}
         BEGIN SELECT RAISE(ABORT,'controlled signal recording failure'); END;"
    ))
    .unwrap();
    drop(c);
    let before = facts(&s).len();
    assert!(s
        .f
        .store
        .try_record_native_dtmf_outcome(&b.targets()[0], D::LocalSubmitted)
        .is_err());
    assert_eq!(facts(&s).len(), before);
    assert_eq!(evidence(&s, "Start"), 1);
    assert_eq!(evidence(&s, "Outcome"), 0);
    assert_eq!(b.record().unwrap().state, OperationState::Preparing);
    let c = s.f.store.connection().unwrap();
    c.execute_batch("DROP TRIGGER controlled_signal_failure")
        .unwrap();
    drop(c);
    s.f.store
        .try_record_native_dtmf_outcome(&b.targets()[0], D::LocalSubmitted)
        .unwrap();
    assert_eq!(
        s.f.store.finish_native_dtmf(&b).unwrap().state,
        OperationState::Completed
    );
}
#[test]
fn dtmf_source_and_sealed_recipient_binding_reject_changed_observation_and_late_targets() {
    let s = fixture(true, 1);
    let proof = admit(&s.f, &s.request).unwrap();
    for field in ["key", "algorithm", "stream", "credential", "time"] {
        let mut obs = observed(&s);
        match field {
            "key" => obs.signing_key_id = "another-key".into(),
            "algorithm" => obs.signing_algorithm = "ES256".into(),
            "stream" => obs.stream_revision = 2,
            "credential" => obs.credential_revision = 0,
            _ => obs.received_at += chrono::Duration::seconds(60),
        }
        assert!(s
            .f
            .store
            .prepare_native_dtmf_with_peer(&s.lease, s.source.clone(), recipients(&s), &proof, obs)
            .is_err());
        assert_eq!(evidence(&s, "Open"), 0);
    }
    drop(proof);
    let b = freeze(&s);
    // The immutable source and target set are one sealed admission.
    // Corrupt only a detached backup and verify recovery rejects each edit.
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("changed-signal.sqlite3");
    s.f.store.backup(&path).unwrap();
    let c = rusqlite::Connection::open(&path).unwrap();
    let ids = s.f.signal_writer.as_ref().unwrap().ids();
    let recover = || crate::session_signal::Index::recover(&c, ids, 1);
    assert!(recover().is_ok());
    for field in ["observation", "outcome", "late-recipient"] {
        c.execute_batch("SAVEPOINT changed").unwrap();
        super::received_dtmf::alter_open(&c, |open| {
            let id = s.targets[0].offer_record_id();
            match field {
                "observation" => open["observation"]["Signed"]["envelope_id"] = json!("different"),
                "outcome" => open["targets"][id]["disposition"] = json!("local_submitted"),
                _ => open["targets"]["late-registration"] = open["targets"][id].clone(),
            }
        });
        assert!(recover().is_err(), "accepted changed {field}");
        c.execute_batch("ROLLBACK TO changed; RELEASE changed")
            .unwrap();
        assert!(recover().is_ok());
    }
    assert!(s
        .f
        .store
        .fail_native_stream_without_effect(s.lease, Error::forbidden())
        .is_err());
    drop(b);
}
#[test]
fn dtmf_successor_recovers_reserved_frames_as_unknown_and_unstarted_recipients_without_replay() {
    let s = fixture(true, 2);
    let b = freeze(&s);
    reserve(&s, &b, 0);
    let path = s.f.store.path.clone();
    let credential = s.f.keys[0].clone();
    let epoch = s.f.store.runtime_epoch().to_owned();
    drop(s.registrations);
    drop(s.f.signal_writer);
    drop(s.f.store);
    let successor = Store::open_owned_for_test(&path, Limits::default()).unwrap();
    let _writer = signal_writer(&successor);
    assert_ne!(successor.runtime_epoch(), epoch);
    let _owner = signal_fixture::restore(&successor, &s.f.signal_history);
    assert_eq!(successor.recover_native_dtmf(1).unwrap(), 1);
    assert_eq!(successor.recover_native_dtmf(1).unwrap(), 0);
    let status = successor
        .execute_operation_action(
            &credential,
            OperationAction::Get {
                operation_id: "signal-recipients".into(),
            },
        )
        .unwrap();
    assert_eq!(status.state, OperationState::Unknown);
    let outcomes = status.problem.as_ref().unwrap()["signal"]["recipients"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r["disposition"].as_str().unwrap().to_owned())
        .collect::<BTreeSet<_>>();
    assert_eq!(
        outcomes,
        BTreeSet::from(["not_started".into(), "outcome_unknown".into()])
    );
    assert!(successor
        .try_record_native_dtmf_outcome(&b.targets()[0], D::LocalSubmitted)
        .is_err());
    let proof = successor
        .admit_peer_authority(&s.request, &AuthorityWait::new(Duration::from_secs(1)))
        .unwrap();
    assert_eq!(
        successor
            .session_signal_record(&credential, &proof)
            .unwrap()
            .unwrap(),
        status
    );
    assert!(successor
        .prepare_session_signal(&credential, &proof)
        .is_err());
    assert!(successor
        .validate_native_stream_attempt(&credential, &proof, &s.lease)
        .is_err());
}
#[test]
fn dtmf_freeze_capacity_failure_leaves_no_half_source_or_recipient_set() {
    let mut s = fixture(true, 1);
    let before = s.f.store.limits.operation_receipts;
    s.f.store.limits.operation_receipts = 0;
    let proof = admit(&s.f, &s.request).unwrap();
    assert_eq!(
        s.f.store
            .prepare_native_dtmf_with_peer(
                &s.lease,
                s.source.clone(),
                recipients(&s),
                &proof,
                observed(&s)
            )
            .unwrap_err()
            .code,
        "capacity-exceeded"
    );
    assert_eq!(evidence(&s, "Open"), 0);
    assert_eq!(frozen_targets(&s), 0);
    drop(proof);
    s.f.store.limits.operation_receipts = before;
    freeze(&s);
}

#[test]
fn dtmf_queued_target_cannot_borrow_removed_signal_scope_key_device_endpoint_or_member_epoch() {
    for loss in [
        "source-scope",
        "target-scope",
        "source-audience",
        "target-audience",
        "key",
        "device",
        "endpoint",
        "member",
        "rejoin",
    ] {
        let mut s = fixture(true, 1);
        let b = freeze(&s);
        match loss {
            "source-audience" | "target-audience" => {
                // Remove only this Session appearance. Both room memberships
                // and the original credentials remain active.
                let actor = usize::from(loss == "target-audience");
                let mut roster = s.roster.take().expect("original Session roster");
                let original = roster
                    .members
                    .iter_mut()
                    .find(|r| r.member.participant_id == s.f.pids[actor])
                    .unwrap();
                original.state = "removed".into();
                roster.session.revision += 1;
                roster.session.topology_revision += 1;
                s.f.store.publish_runtime_roster(roster).unwrap();
            }
            "source-scope" => s.f.drop_operation(&s.f.keys[0], "dtmf.send"),
            "target-scope" => s.f.drop_operation(&s.f.keys[1], "dtmf.receive"),
            "member" | "rejoin" => {
                let member = s.f.remove_member(1);
                if loss == "rejoin" {
                    s.f.readmit_member(member);
                }
            }
            _ => {
                let operation_id = format!("withdraw-{loss}");
                let command = match loss {
                    "key" => ProvisioningCommand::RevokeSigningKey {
                        operation_id,
                        key_id: "native-key-1".into(),
                        expected_revision: 0,
                    },
                    "device" => ProvisioningCommand::RevokeDevice {
                        operation_id,
                        device_id: "device-1".into(),
                        expected_revision: 0,
                    },
                    "endpoint" => ProvisioningCommand::RevokeEndpoint {
                        operation_id,
                        endpoint_id: s.f.endpoints[1].clone(),
                        expected_revision: 1,
                    },
                    _ => unreachable!(),
                };
                s.f.store.execute_provisioning(&s.f.admin, command).unwrap();
            }
        }
        assert!(
            s.f.store.try_native_dtmf_read(&b.targets()[0]).is_err(),
            "{loss}"
        );
        assert_eq!(evidence(&s, "Start"), 0);
    }
}
#[test]
fn dtmf_actual_signal_read_holds_both_current_identity_intervals_and_refuses_a_queued_writer() {
    let s = fixture(true, 1);
    let b = freeze(&s);
    let source = s.f.store.revalidate(&s.f.keys[0]).unwrap().identity_id;
    let target = s.f.store.revalidate(&s.f.keys[1]).unwrap().identity_id;
    let scopes = [source, target]
        .map(|id| crate::AuthorityScope::identity(&id, crate::AuthorityMode::Write).unwrap());
    let read = s.f.store.try_native_dtmf_read(&b.targets()[0]).unwrap();
    for scope in &scopes {
        assert!(s
            .f
            .store
            .try_acquire_authority(std::slice::from_ref(scope))
            .is_err());
    }
    drop(read);
    let writer = s.f.store.try_acquire_authority(&scopes).unwrap();
    assert!(s.f.store.try_native_dtmf_read(&b.targets()[0]).is_err());
    drop(writer);
    assert!(s.f.store.try_native_dtmf_read(&b.targets()[0]).is_ok());
}
#[test]
fn dtmf_reserved_outcome_and_final_state_can_finish_at_the_exact_shared_journal_capacity() {
    let mut s = fixture(true, 1);
    let b = freeze(&s);
    // The signal owner budgets one operation receipt and no delivery rows.
    // Settlement of the original must still succeed at both limits.
    s.f.store.limits.operation_receipts = 1;
    s.f.store.limits.journal_events = s.f.count("journal");
    let mut next = s.request.clone();
    let PeerCommand::NativeStream(wire) = &mut next.command else {
        unreachable!()
    };
    wire.operation_id = "over-capacity".into();
    let proof = admit(&s.f, &next).unwrap();
    let lease =
        s.f.store
            .prepare_session_signal(&s.f.keys[0], &proof)
            .unwrap();
    let mut obs = observed(&s);
    obs.envelope_id = "second-frame".into();
    assert_eq!(
        s.f.store
            .prepare_native_dtmf_with_peer(&lease, s.source.clone(), recipients(&s), &proof, obs,)
            .unwrap_err()
            .code,
        "capacity-exceeded"
    );
    drop(proof);
    assert_eq!(evidence(&s, "Open"), 1);
    s.f.store
        .try_record_native_dtmf_outcome(&b.targets()[0], D::NotStarted)
        .unwrap();
    let done = s.f.store.finish_native_dtmf(&b).unwrap();
    assert_eq!(done.state, OperationState::Failed);
    assert_eq!(done.problem.unwrap()["signal"]["local_work_complete"], true);
}
#[derive(Clone, Copy)]
enum Interrupt {
    Deadline,
    Cancellation,
    Retirement,
}

fn blocked_frame(interrupt: Interrupt) {
    use crate::session_signal::SignalReservation;
    use event_listener::Listener;
    use std::time::Instant;

    let s = fixture(true, 1);
    let batch = freeze(&s);
    let target = &batch.targets()[0];
    let store = &s.f.store;
    let scopes = [0, 1].map(|i| {
        let identity = store.revalidate(&s.f.keys[i]).unwrap().identity_id;
        crate::AuthorityScope::identity(&identity, crate::AuthorityMode::Write).unwrap()
    });
    let read = store.try_native_dtmf_read(target).unwrap();
    let external = rusqlite::Connection::open(store.path()).unwrap();
    external.execute_batch("BEGIN IMMEDIATE").unwrap();
    // The retired Store SQL path refused synchronously in under 200 ms.
    // The ordered writer now shares the real 200 ms frame lease with IO.
    // Keep SQLite blocked past that deadline. A late job cannot issue Start.
    let deadline = Instant::now() + SignalReservation::FRAME_LEASE;
    let ticket = SignalReservation::new(deadline, || true);
    let queued = ticket.queued_for_test();
    let pending = ticket.clone();
    std::thread::scope(|scope| {
        let (tx, rx) = std::sync::mpsc::sync_channel(1);
        scope.spawn(move || {
            let result = store.try_start_native_dtmf_write_waiting(
                &read,
                "original-output-frame",
                &mut crate::NativeRecoveryWait::default(),
                pending,
            );
            drop(read);
            tx.send(result).unwrap();
        });
        // The route ceiling is a test watchdog. It must never take the
        // writer's five-second busy timeout to release either identity.
        queued.wait_timeout(Duration::from_secs(2)).unwrap();
        match interrupt {
            Interrupt::Deadline => (),
            Interrupt::Cancellation => ticket.withdraw(),
            Interrupt::Retirement => {
                s.registrations[1].retire();
                external.execute_batch("ROLLBACK").unwrap();
            }
        }
        let result = rx.recv_timeout(Duration::from_secs(2)).unwrap();
        assert_eq!(result.unwrap_err().code, "forbidden");
        if matches!(interrupt, Interrupt::Deadline) {
            assert!(Instant::now() >= deadline);
        } else {
            // Cancellation and retirement must be the reason for refusal.
            assert!(Instant::now() < deadline);
        }
        assert!(store.try_acquire_authority(&scopes).is_ok());
        if !matches!(interrupt, Interrupt::Retirement) {
            external.execute_batch("ROLLBACK").unwrap();
        }
    });
    // The original remains recordable. Its outcome is a writer barrier for
    // the late reservation. No Start may survive, even after writer recovery.
    store
        .try_record_native_dtmf_outcome(target, D::NotStarted)
        .unwrap();
    store
        .try_record_native_dtmf_outcome(target, D::NotStarted)
        .unwrap();
    assert_eq!(evidence(&s, "Open"), 1);
    assert_eq!(evidence(&s, "Start"), 0);
    assert_eq!(evidence(&s, "Outcome"), 1);
    assert_eq!(
        store.finish_native_dtmf(&batch).unwrap().state,
        OperationState::Failed
    );
    assert!(store.try_native_dtmf_read(target).is_err());
}

#[test]
fn dtmf_storage_contention_refuses_before_a_frame_is_reserved_and_preserves_original_work() {
    blocked_frame(Interrupt::Deadline);
}

#[test]
fn dtmf_cancellation_releases_both_authorities_while_the_writer_is_blocked() {
    blocked_frame(Interrupt::Cancellation);
}

#[test]
fn dtmf_final_guard_refuses_a_recipient_retired_while_waiting_for_the_writer() {
    blocked_frame(Interrupt::Retirement);
}

#[test]
fn dtmf_recipient_selection_uses_held_named_grants_without_freezing_or_retaining_readers() {
    for receive in [false, true] {
        let s = fixture(receive, 1);
        let proof = admit(&s.f, &s.request).unwrap();
        let selected = s
            .f
            .store
            .select_native_dtmf_recipients_with_peer(&s.lease, &s.source, recipients(&s), &proof)
            .unwrap();
        assert_eq!(selected.len(), usize::from(receive));
        assert_eq!(evidence(&s, "Open"), 0);
        drop(proof);
        assert!(s
            .f
            .store
            .try_acquire_authority(&[crate::AuthorityScope::identity(
                &s.f.store.revalidate(&s.f.keys[1]).unwrap().identity_id,
                crate::AuthorityMode::Write
            )
            .unwrap()])
            .is_ok());
    }
}

#[test]
fn dtmf_signal_only_source_and_receiver_keep_pair_ceilings_without_media_grants() {
    signal_only_pair(false);
}

/// The consent itself names key presses only, so the renewal must accept it.
#[test]
fn dtmf_flows_between_two_connections_renewed_with_key_press_permission_only() {
    signal_only_pair(true);
}

/// Renews the sign-in of one connection through the original refresh.
fn renewed(
    s: &Signals,
    binding: &mut PeerAuthorityRequest,
    actor: usize,
    origin: &Arc<crate::NativeMediaOrigin>,
    scope: crate::Scope,
) -> (String, Arc<crate::NativeMediaOrigin>) {
    let next = super::credential_refresh::bind_scoped_successor(&s.f, binding, actor, scope);
    let (proof, plan) =
        s.f.store
            .admit_native_credential_refresh(
                binding,
                std::slice::from_ref(origin),
                &AuthorityWait::new(Duration::from_secs(1)),
            )
            .unwrap();
    let attempt =
        s.f.store
            .prepare_native_credential_refresh(&plan, &proof, &format!("signal-rotation-{actor}"))
            .unwrap();
    s.f.store
        .begin_native_credential_refresh(&attempt, &plan, &proof)
        .unwrap();
    let completed = attempt
        .applied(std::collections::BTreeMap::from([(
            origin.offer_record_id().into(),
            2,
        )]))
        .unwrap();
    s.f.store
        .record_native_credential_refresh_applied(&completed)
        .unwrap();
    drop(proof);
    let refreshed = plan.targets()[0].next().clone();
    (next, refreshed)
}

/// A key that waits while its recipient renews the sign-in belongs to the old
/// sign-in: it ends unsent, and the next key reaches the renewed connection.
#[test]
fn a_key_that_waits_through_a_renewal_ends_unsent_and_the_next_key_arrives() {
    let mut s = registered_fixture(true, 1, true);
    let waiting = freeze(&s);
    assert!(s
        .f
        .store
        .try_native_dtmf_read(&waiting.targets()[0])
        .is_ok());
    let mut binding = s.f.enrolled_request(1, "renewed-recipient");
    let scope = s.f.store.revalidate(&s.f.keys[1]).unwrap().scope;
    let (next, refreshed) = renewed(&s, &mut binding, 1, &s.targets[0], scope);
    assert!(s
        .f
        .store
        .try_native_dtmf_read(&waiting.targets()[0])
        .is_err());
    assert_eq!(evidence(&s, "Start"), 0);
    s.f.store
        .try_record_native_dtmf_outcome(&waiting.targets()[0], D::NotStarted)
        .unwrap();
    assert_eq!(
        s.f.store.finish_native_dtmf(&waiting).unwrap().state,
        OperationState::Failed
    );

    s.f.keys[1] = next;
    s.targets[0] = refreshed;
    let PeerCommand::NativeStream(wire) = &mut s.request.command else {
        unreachable!()
    };
    wire.operation_id = "key-after-renewal".into();
    let proof = admit(&s.f, &s.request).unwrap();
    s.lease =
        s.f.store
            .prepare_session_signal(&s.f.keys[0], &proof)
            .unwrap();
    drop(proof);
    let fresh = freeze(&s);
    assert!(s.f.store.try_native_dtmf_read(&fresh.targets()[0]).is_ok());
}

fn signal_only_pair(consented: bool) {
    let mut s = registered_fixture(true, 2, true);
    let source_id = s.f.store.revalidate(&s.f.keys[0]).unwrap().identity_id;
    let target_id = s.f.store.revalidate(&s.f.keys[1]).unwrap().identity_id;
    let late_id = s.f.store.revalidate(&s.f.keys[2]).unwrap().identity_id;
    // Both original offers cover the pair. The later listener has a real
    // receive grant but was never in either original Connection audience.
    for actor in 0..=1 {
        let origin = if actor == 0 {
            &s.source
        } else {
            &s.targets[actor - 1]
        };
        let mut binding = s.f.enrolled_request(actor, "signal-only");
        let mut scope = s.f.store.revalidate(&s.f.keys[actor]).unwrap().scope;
        scope.recipients = if actor == 0 {
            vec![source_id.clone(), target_id.clone()]
        } else {
            vec![source_id.clone()]
        };
        if consented {
            let direction = ["dtmf.send", "dtmf.receive"][actor];
            scope.operations = vec!["connect:control".into(), direction.into()];
        }
        let (next, refreshed) = renewed(&s, &mut binding, actor, origin, scope);
        let permission = if actor == 0 {
            s.source = refreshed;
            s.request.credentials = vec![next.clone()];
            "dtmf.send"
        } else {
            s.targets[actor - 1] = refreshed;
            "dtmf.receive"
        };
        s.f.keys[actor] = next;
        s.f.set_operations(
            &s.f.keys[actor],
            &["connect:control".into(), permission.into()],
        );
        let active = s.f.store.revalidate(&s.f.keys[actor]).unwrap();
        assert!(active.permits(permission));
        assert!(!active.permits("connection.offer"));
        assert!(!active.permits_recipient(&late_id));
    }
    s.f.set_operations(
        &s.f.keys[2],
        &["connect:control".into(), "dtmf.receive".into()],
    );
    let late = s.f.store.revalidate(&s.f.keys[2]).unwrap();
    assert!(late.permits("dtmf.receive") && late.permits_recipient(&source_id));
    {
        let proof = admit(&s.f, &s.request).unwrap();
        s.lease =
            s.f.store
                .prepare_session_signal(&s.f.keys[0], &proof)
                .unwrap();
    }
    assert!(s.f.store.try_native_media_read(&s.source, None).is_err());
    assert!(s
        .f
        .store
        .try_native_media_read(&s.targets[0], Some(&s.source))
        .is_err());
    let proof = admit(&s.f, &s.request).unwrap();
    // Bypassing selection cannot force the out-of-scope listener into the
    // frozen audience, even though it holds a current named receive grant.
    assert_eq!(
        s.f.store
            .prepare_native_dtmf_with_peer(
                &s.lease,
                s.source.clone(),
                recipients(&s),
                &proof,
                observed(&s)
            )
            .unwrap_err()
            .code,
        "forbidden"
    );
    assert_eq!(evidence(&s, "Open"), 0);
    let selected =
        s.f.store
            .select_native_dtmf_recipients_with_peer(&s.lease, &s.source, recipients(&s), &proof)
            .unwrap();
    assert_eq!(
        selected.len(),
        1,
        "signal exceeded its current recipient ceiling"
    );
    assert!(Arc::ptr_eq(&selected[0].origin, &s.targets[0]));
    let b = s
        .f
        .store
        .prepare_native_dtmf_with_peer(&s.lease, s.source.clone(), selected, &proof, observed(&s))
        .unwrap();
    drop(proof);
    let read = s.f.store.try_native_dtmf_read(&b.targets()[0]).unwrap();
    assert!(read.current());
    s.f.store
        .try_start_native_dtmf_write(&read, "signal-only-actual-frame")
        .unwrap();
    drop(read);
    s.f.drop_operation(&s.f.keys[1], "dtmf.receive");
    assert!(s.f.store.try_native_dtmf_read(&b.targets()[0]).is_err());
}

#[test]
fn dtmf_original_outcome_waits_for_delivery_read_then_records_after_revocation_without_another_frame(
) {
    let s = fixture(true, 1);
    let batch = freeze(&s);
    let target = &batch.targets()[0];
    let read = s.f.store.try_native_dtmf_read(target).unwrap();
    s.f.store
        .try_start_native_dtmf_write(&read, "original-held-frame")
        .unwrap();
    let before = facts(&s).len();
    assert_eq!(
        s.f.store
            .try_record_native_dtmf_outcome(target, D::LocalSubmitted)
            .unwrap_err()
            .code,
        "authority-busy"
    );
    assert_eq!(facts(&s).len(), before);
    assert_eq!(evidence(&s, "Start"), 1);
    assert_eq!(evidence(&s, "Outcome"), 0);
    drop(read);
    let admin = s.f.store.revalidate(&s.f.admin).unwrap();
    s.f.store.revoke(&admin, &s.f.keys[1]).unwrap();
    assert!(s.f.store.try_native_dtmf_read(target).is_err());
    let before_record = facts(&s).len();
    s.f.store
        .try_record_native_dtmf_outcome(target, D::LocalSubmitted)
        .unwrap();
    assert_eq!(facts(&s).len(), before_record + 1);
    s.f.store
        .try_record_native_dtmf_outcome(target, D::LocalSubmitted)
        .unwrap();
    assert_eq!(facts(&s).len(), before_record + 1);
    let done = s.f.store.finish_native_dtmf(&batch).unwrap();
    assert_eq!(done.state, OperationState::Completed);
    assert_eq!(
        done.result.as_ref().unwrap()["recipients"][0]["frame_id"],
        "original-held-frame"
    );
    assert_eq!(s.f.store.finish_native_dtmf(&batch).unwrap(), done);
    assert_eq!(frozen_targets(&s), 1);
}
