use super::incoming_custody::{another_room, incoming_import};
use super::*;
use connect_protocol::incoming_contacts::*;
pub(crate) mod installed;
const RESOURCE: &str = "12345678-1234-1234-1234-123456789015";
fn setup() -> (Fixture, Arc<ProviderSessionVoiceWorker>, IncomingContact) {
    let f = Fixture::incoming();
    let w = f.worker();
    let a = incoming_policy(&f, &w, "first");
    let _b = another_room(&f, &w, "second");
    assert!(incoming_import(&f, &w, &a, RESOURCE, "in-progress")
        .calls
        .is_empty());
    let contact = f
        .store
        .incoming_contacts(&f.keys[0], None, 32)
        .unwrap()
        .contacts
        .remove(0);
    (f, w, contact)
}
fn selection(contact: &IncomingContact, index: usize, operation: &str) -> IncomingContactSelection {
    IncomingContactSelection {
        operation_id: operation.into(),
        contact_id: contact.id.clone(),
        candidate_id: contact.candidates[index].id.clone(),
        expected_revision: 0,
    }
}
fn ticket(
    f: &Fixture,
    w: &Arc<ProviderSessionVoiceWorker>,
    s: IncomingContactSelection,
) -> ProviderIncomingVoiceResolution {
    let ProviderIncomingVoiceResolutionPreparation::Query(q) = f
        .store
        .prepare_incoming_voice_resolution(w, &f.keys[0], s, &manifest())
        .unwrap()
    else {
        panic!("new selection must read its original resource")
    };
    q
}
fn capture(
    q: ProviderIncomingVoiceResolution,
    state: &str,
) -> ProviderIncomingVoiceResolutionCapture {
    let at = q.query().unwrap().since;
    q.capture(vec![incoming_receipt(at, RESOURCE, state)])
        .unwrap()
}
fn counts(f: &Fixture) -> (u64, u64, u64, u64, u64) {
    (
        f.issued(),
        f.count("journal"),
        f.count("operations"),
        f.count("durable_journal_deliveries"),
        f.imported(),
    )
}
#[test]
fn explicit_selection_imports_one_original_observed_session_and_returns_owned_origin() {
    let (f, w, contact) = setup();
    let s = selection(&contact, 1, "select-original");
    let before = f.issued();
    let q = ticket(&f, &w, s.clone());
    let query = q.query().unwrap();
    assert_eq!(query.scan_until - query.scanned_until, 999);
    assert_eq!(f.issued(), before);
    let result = f
        .store
        .record_incoming_voice_resolution(&capture(q, "in-progress"))
        .unwrap();
    assert_eq!(result.contact.state, IncomingContactState::Resolved);
    let o = result.origin.unwrap();
    assert_eq!(o.conversation_id(), contact.candidates[1].conversation_id);
    assert_eq!(o.direction(), ProviderCallDirection::Inbound);
    assert_eq!(f.issued(), before + 1);
    let decision = result.contact.decision.as_ref().unwrap();
    assert_eq!(decision.operation_id, s.operation_id);
    assert_eq!(decision.actor_identity_id, f._ids[0]);
    assert_eq!(decision.actor_credential_id, f.keys[0]);
    assert_eq!(decision.session_id.as_deref(), Some(o.session_id()));
    let dispatch = f.begin(&w, &o, ProviderSessionVoiceAction::Status);
    assert_eq!(dispatch.existing_resource().unwrap().0, RESOURCE);
    assert_eq!(
        f.store
            .begin_provider_session_voice(&w, &o, ProviderSessionVoiceAction::Start, &manifest())
            .unwrap_err()
            .code,
        "unsupported-connector-operation"
    );
    assert_eq!(
        f.store
            .session_view(&f.keys[0], o.conversation_id(), o.session_id())
            .unwrap()
            .state,
        "invited"
    );
    let before = counts(&f);
    let ProviderIncomingVoiceResolutionPreparation::Completed(replayed) = f
        .store
        .prepare_incoming_voice_resolution(&w, &f.keys[0], s, &manifest())
        .unwrap()
    else {
        panic!("replay must not require provider IO")
    };
    assert_eq!(replayed, result.contact);
    assert_eq!(counts(&f), before);
}
#[test]
fn a_restored_copy_refuses_to_pick_up_a_waiting_call_until_the_takeover() {
    let (f, w, contact) = setup();
    let first = incoming_policy(&f, &w, "first");
    let path = f._dir.path().join("copy.sqlite3");
    f.store.backup(&path).unwrap();
    let pick_up = || {
        let store = Store::open_owned_for_test(&path, Limits::default()).unwrap();
        let _host = store.session_host_for_test();
        let store = Arc::new(store);
        let worker = store.acquire_provider_session_voice_worker().unwrap();
        store.recover_provider_session_voice(&worker).unwrap();
        store
            .configure_provider_voice_ingress(&worker, first.clone())
            .unwrap();
        let index = usize::from(contact.candidates[0].conversation_id != first.conversation_id);
        let asked = store
            .prepare_incoming_voice_resolution(
                &worker,
                &f.keys[0],
                selection(&contact, index, "pick-up"),
                &manifest(),
            )
            .map(|_| ());
        let kept = store.incoming_contact(&f.keys[0], &contact.id).unwrap();
        assert_eq!(kept, contact, "nothing is stored and nobody is invited");
        asked
    };
    assert_eq!(pick_up().unwrap_err().code, "authority-unavailable");
    let owner = InstallationOwnership::acquire(&path).unwrap();
    assert!(Store::take_over_provider_account(&owner, &path).unwrap());
    drop(owner);
    pick_up().unwrap();
}
#[test]
fn fresh_read_requires_the_original_resource_and_immutable_binding() {
    let (f, w, contact) = setup();
    let before = counts(&f);
    let s = selection(&contact, 0, "proof-required");
    assert_eq!(
        ticket(&f, &w, s.clone()).capture(vec![]).unwrap_err().code,
        "provider-unavailable"
    );
    for field in ["caller", "created_at"] {
        let q = ticket(&f, &w, s.clone());
        let mut r = incoming_receipt(q.query().unwrap().since, RESOURCE, "in-progress");
        if field == "caller" {
            r.call.caller = "+15555550999".into();
        } else {
            r.call.created_at += 1;
        }
        assert_eq!(q.capture(vec![r]).unwrap_err().code, "conflict");
    }
    let q = ticket(&f, &w, s);
    let at = q.query().unwrap().since;
    assert_eq!(
        q.capture(vec![
            incoming_receipt(at, RESOURCE, "in-progress"),
            incoming_receipt(at, RESOURCE, "ended")
        ])
        .unwrap_err()
        .code,
        "provider-unavailable"
    );
    assert_eq!(counts(&f), before);
}
#[test]
fn current_authority_is_rechecked_after_provider_io_and_before_replay() {
    let (f, w, contact) = setup();
    let s = selection(&contact, 0, "current-authority");
    assert!(f
        .store
        .prepare_incoming_voice_resolution(&w, &f.keys[1], s.clone(), &manifest())
        .is_err());
    let mut forged = s.clone();
    forged.candidate_id = "not-an-original-candidate".into();
    assert!(f
        .store
        .prepare_incoming_voice_resolution(&w, &f.keys[0], forged, &manifest())
        .is_err());
    let captured = capture(ticket(&f, &w, s.clone()), "in-progress");
    let before = counts(&f);
    f.revoke(1);
    assert!(f.store.record_incoming_voice_resolution(&captured).is_err());
    assert_eq!(counts(&f), before);
    assert!(f
        .store
        .prepare_incoming_voice_resolution(&w, &f.keys[0], s, &manifest())
        .is_err());
}
#[test]
fn completed_replay_preserves_attribution_for_another_current_owner_credential() {
    let (f, w, contact) = setup();
    let s = selection(&contact, 0, "attributed-replay");
    let result = f
        .store
        .record_incoming_voice_resolution(&capture(ticket(&f, &w, s.clone()), "in-progress"))
        .unwrap();
    let key = f
        .store
        .issue(&f._ids[0], Scope::operator(), crate::now() + 600)
        .unwrap()
        .id;
    let ProviderIncomingVoiceResolutionPreparation::Completed(replayed) = f
        .store
        .prepare_incoming_voice_resolution(&w, &key, s.clone(), &manifest())
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(replayed, result.contact);
    assert_eq!(replayed.decision.unwrap().actor_credential_id, f.keys[0]);
    f.revoke(1);
    assert!(f
        .store
        .prepare_incoming_voice_resolution(&w, &key, s, &manifest())
        .is_err());
}
#[test]
fn competing_decisions_commit_one_session_and_one_attributed_delivery() {
    let (f, w, contact) = setup();
    let captures = [
        capture(
            ticket(&f, &w, selection(&contact, 0, "choose-first")),
            "in-progress",
        ),
        capture(
            ticket(&f, &w, selection(&contact, 1, "choose-second")),
            "in-progress",
        ),
    ];
    let before = f.issued();
    let results = std::thread::scope(|scope| {
        let handles: Vec<_> = captures
            .iter()
            .map(|capture| scope.spawn(|| f.store.record_incoming_voice_resolution(capture)))
            .collect();
        handles
            .into_iter()
            .map(|h| h.join().unwrap())
            .collect::<Vec<_>>()
    });
    assert_eq!(results.iter().filter(|r| r.is_ok()).count(), 1);
    assert_eq!(
        results
            .iter()
            .filter(|r| r.as_ref().is_err_and(|e| e.code == "conflict"))
            .count(),
        1
    );
    assert_eq!(f.issued(), before + 1);
    assert_eq!(f.resolved(), 1);
    assert_eq!(f.count("incoming_contact_audit"), 0);
    assert_eq!(f.imported(), 1);
}
#[test]
fn delivery_storage_failure_rolls_back_session_and_decision_then_retries_once() {
    let (f, w, contact) = setup();
    let s = selection(&contact, 0, "rollback-selection");
    let captured = capture(ticket(&f, &w, s), "in-progress");
    let before = counts(&f);
    f.store.connection().unwrap().execute_batch("CREATE TRIGGER fail_incoming_selection BEFORE INSERT ON durable_journal_facts WHEN NEW.subject_kind=48 AND NEW.revision=2 BEGIN SELECT RAISE(ABORT,'fixture rollback'); END;").unwrap();
    assert!(f.store.record_incoming_voice_resolution(&captured).is_err());
    // The invitation is a separate checkpoint. No provider binding, private
    // decision, or public provider delivery may survive a failed append.
    let mut issued = before;
    issued.0 += 1;
    assert_eq!(counts(&f), issued);
    assert_eq!(
        f.store.incoming_contact(&f.keys[0], &contact.id).unwrap(),
        contact
    );
    f.store
        .connection()
        .unwrap()
        .execute_batch("DROP TRIGGER fail_incoming_selection;")
        .unwrap();
    let result = f.store.record_incoming_voice_resolution(&captured).unwrap();
    assert!(result.origin.is_some());
    let before = counts(&f);
    let replay = f.store.record_incoming_voice_resolution(&captured).unwrap();
    assert!(replay.origin.is_none());
    assert_eq!(replay.contact, result.contact);
    assert_eq!(counts(&f), before);
}
#[test]
fn a_call_that_ended_while_held_records_terminal_absence_without_end_submission() {
    let (f, w, contact) = setup();
    let result = f
        .store
        .record_incoming_voice_resolution(&capture(
            ticket(&f, &w, selection(&contact, 0, "ended-selection")),
            "ended",
        ))
        .unwrap();
    let origin = result.origin.unwrap();
    let view = f
        .store
        .provider_session_voice_view(&f.keys[0], origin.id())
        .unwrap();
    assert_eq!(view.state, ProviderCallState::Ended);
    assert!(view.closed_at.is_some());
    assert!(!view.remote_identity_verified);
    assert!(!view.local_media);
    assert!(f
        .store
        .begin_provider_session_voice(&w, &origin, ProviderSessionVoiceAction::End, &manifest())
        .unwrap()
        .is_none());
}
#[test]
fn retirement_keeps_ticket_custody_until_drop_and_refuses_selection() {
    let (f, w, contact) = setup();
    let captured = capture(
        ticket(&f, &w, selection(&contact, 0, "retired-selection")),
        "in-progress",
    );
    let before = counts(&f);
    w.retire();
    drop(w);
    assert!(f.store.acquire_provider_session_voice_worker().is_err());
    assert!(f.store.record_incoming_voice_resolution(&captured).is_err());
    assert_eq!(counts(&f), before);
    drop(captured);
    assert!(f.store.acquire_provider_session_voice_worker().is_ok());
}

#[test]
fn readmitted_membership_cannot_inherit_a_held_original_candidate_after_io() {
    use connect_protocol::membership::{MembershipAction, MembershipRequest};
    let (f, w, contact) = setup();
    let s = selection(&contact, 0, "epoch-choice");
    let captured = capture(ticket(&f, &w, s.clone()), "in-progress");
    let candidate = &contact.candidates[0];
    for (operation_id, change) in [
        (
            "remove-held-candidate",
            MembershipAction::Remove {
                participant_id: candidate.participant_id.clone(),
                reason: Some("new epoch".into()),
            },
        ),
        (
            "readmit-held-candidate",
            MembershipAction::Add {
                identity_id: f._ids[1].clone(),
                kind: connect_protocol::provisioning::IdentityKind::Human,
                role: "participant".into(),
            },
        ),
    ] {
        let revision = f
            .store
            .membership_snapshot(&f.keys[0], &candidate.conversation_id)
            .unwrap()
            .revision;
        f.store
            .execute(
                &f.keys[0],
                &Operation::Membership {
                    request: MembershipRequest {
                        operation_id: operation_id.into(),
                        conversation_id: candidate.conversation_id.clone(),
                        expected_revision: revision,
                        change,
                    },
                },
            )
            .unwrap();
    }
    let before = counts(&f);
    assert!(f.store.record_incoming_voice_resolution(&captured).is_err());
    assert_eq!(counts(&f), before);
    assert!(f
        .store
        .prepare_incoming_voice_resolution(&w, &f.keys[0], s, &manifest())
        .is_err());
}
#[test]
fn fresh_resolution_uses_the_same_aggregate_receipt_budget_as_discovery() {
    let (f, w, contact) = setup();
    let q = ticket(&f, &w, selection(&contact, 0, "bounded-proof"));
    let at = q.query().unwrap().since;
    let before = counts(&f);
    let receipts = (0..256)
        .map(|_| {
            let mut r = incoming_receipt(at, RESOURCE, "in-progress");
            r.call.control_url = Some(format!("https://fixture.vapi.ai/{}", "x".repeat(4000)));
            r.call.ended_reason = Some("x".repeat(256));
            r
        })
        .collect();
    assert_eq!(q.capture(receipts).unwrap_err().code, "capacity-exceeded");
    assert_eq!(counts(&f), before);
}

/// The Session in which this incoming call is taken, known before it is saved.
fn taken_in(f: &Fixture, ingress: &str) -> String {
    let key = [
        ingress,
        &f.policy.provider,
        &f.policy.route_reference,
        &f._ids[0],
        RESOURCE,
    ];
    format!("pinsession_{}", hex::encode(Sha256::digest(key.join("\0"))))
}
/// Each of the two people is being given another role, one after the other.
/// The call is saved only once neither is.
fn waits_for_both_roles<T>(f: &Fixture, cid: &str, sid: &str, save: impl Fn() -> Result<T>) -> T {
    let members = f.store.membership_snapshot(&f.keys[0], cid).unwrap();
    let person = |index: usize| {
        let mut all = members.participants.iter();
        let member = all.find(|p| p.identity_id == f._ids[index]).unwrap();
        member.participant_id.clone()
    };
    for index in [0, 1] {
        let role = f.store.change_provider_role(cid, sid, &person(index));
        let role = role.unwrap().unwrap();
        // Refused after its wait, the call is told when that role is saved,
        // and not before.
        let (refused, mut told) = crate::Store::contended_attempt(|| save().map(drop));
        assert_eq!(
            refused.unwrap_err().code,
            "authority-busy",
            "person {index}"
        );
        assert!(told.blocked(), "person {index}: nobody to wait for");
        assert_eq!(f.imported(), 0, "person {index}");
        let wait = |told: &mut crate::NativeRecoveryWait, ms| {
            let mut time = tokio::runtime::Builder::new_current_thread();
            let time = time.enable_time().build().unwrap();
            let within = std::time::Duration::from_millis(ms);
            let told = async { tokio::time::timeout(within, told.released()).await };
            time.block_on(told).is_ok()
        };
        assert!(!wait(&mut told, 50), "person {index}: told too early");
        drop(role);
        assert!(wait(&mut told, 1_000), "person {index}: never told");
    }
    // Somebody who is not in the call does not hold it up.
    let _third = f.store.change_provider_role(cid, sid, &person(2)).unwrap();
    let saved = save().unwrap();
    for index in [0, 1] {
        let refused = f.store.change_provider_role(cid, sid, &person(index));
        assert_eq!(refused.err().unwrap().code, "unsupported-feature");
    }
    saved
}
#[test]
fn an_incoming_call_is_saved_only_while_nobody_in_it_is_given_a_role() {
    let f = Fixture::incoming();
    let w = f.worker();
    let p = incoming_policy(&f, &w, "first");
    let scan = f
        .store
        .begin_provider_voice_scan(&w, &p, &manifest())
        .unwrap();
    let since = scan.query().unwrap().since;
    let captured = scan
        .capture(vec![incoming_receipt(since, RESOURCE, "in-progress")])
        .unwrap();
    let sid = taken_in(&f, "first");
    let saved = waits_for_both_roles(&f, &p.conversation_id, &sid, || {
        f.store.record_provider_voice_scan(&captured)
    });
    assert_eq!(saved.imported, 1);
    assert_eq!(saved.calls[0].session_id(), sid);
}
#[test]
fn a_picked_up_call_is_saved_only_while_nobody_in_it_is_given_a_role() {
    let (f, w, contact) = setup();
    let candidate = &contact.candidates[1];
    let first = candidate.conversation_id == f.request.conversation_id;
    let sid = taken_in(&f, if first { "first" } else { "second" });
    let captured = capture(
        ticket(&f, &w, selection(&contact, 1, "pick-up")),
        "in-progress",
    );
    let saved = waits_for_both_roles(&f, &candidate.conversation_id, &sid, || {
        f.store.record_incoming_voice_resolution(&captured)
    });
    assert_eq!(saved.origin.unwrap().session_id(), sid);
}
