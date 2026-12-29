//! Mounted voice custody. Every case owns a separate installation and worker.
use super::*;
use fixture::Mounted;
use std::sync::atomic::Ordering;

mod evidence;
mod fixture;
pub(crate) mod host;
mod preflight;
mod rounds;

#[test]
fn conflicting_scan_rolls_back_then_private_rejection_and_paging_survive_restart() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state.sqlite3");
    let f = Mounted::new(&path, 2);
    let ordinary = f.ordinary();
    let before = f.counts();
    let at = f.scan(1).query().unwrap().since;
    let scan = f.scan(0);
    let cursor = scan.query().unwrap().scanned_until;
    let original = incoming_receipt(at, RESOURCE, "in-progress");
    let mut crossed = incoming_receipt(at, RESOURCE, "in-progress");
    crossed.call.control_url = Some("https://fixture.vapi.ai/contradiction/control".into());
    let err = f
        .store
        .record_provider_voice_scan(&scan.capture(vec![original, crossed]).unwrap())
        .unwrap_err();
    assert_eq!(err.code, "conflict");
    assert_eq!(f.counts(), before);
    assert!(f.contacts().is_empty());
    assert_eq!(f.scan(0).query().unwrap().scanned_until, cursor);

    let imported = f
        .store
        .record_provider_voice_scan(&f.capture_scan(&[RESOURCE, "second-resource"]))
        .unwrap();
    assert!(imported.calls.is_empty());
    assert_eq!(imported.imported, 0);
    f.appended(&before, 2 + u64::from(imported.scanned_until != cursor), 0);
    let first = f.store.incoming_contacts(f.key(), None, 1).unwrap();
    let after = first.next.as_deref().unwrap();
    let second = f.store.incoming_contacts(f.key(), Some(after), 1).unwrap();
    assert_eq!(first.contacts.len(), 1);
    assert_eq!(second.contacts.len(), 1);
    assert_ne!(first.contacts[0].id, second.contacts[0].id);
    assert!(second.next.is_none());
    let held = &first.contacts[0];
    assert_eq!(held.state, IncomingContactState::Held);
    assert_eq!(held.reason, IncomingContactReason::AmbiguousRoute);
    assert_eq!(&f.store.incoming_contact(f.key(), &held.id).unwrap(), held);
    let before = f.counts();
    // The destination is also an administrator, but it does not own this
    // provider account. Neither the sealed cursor nor the contact grants it.
    let foreign = &f.routes[0].policy.endpoint_credential_id;
    assert!(f
        .store
        .incoming_contacts(foreign, None, 1)
        .unwrap()
        .contacts
        .is_empty());
    assert!(f.store.incoming_contacts(foreign, Some(after), 1).is_err());
    assert!(f.store.incoming_contact(foreign, &held.id).is_err());
    assert!(f
        .store
        .reject_incoming_contact(foreign, "foreign-reject", &held.id, 0, "foreign")
        .is_err());
    assert_eq!(f.counts(), before);
    let reject = |f: &Mounted, id: &str, reason: &str| {
        f.store
            .reject_incoming_contact(f.key(), "reject-original", id, 0, reason)
    };
    let decision = reject(&f, &held.id, "private-rejection").unwrap();
    assert_eq!(decision.state, IncomingContactState::Rejected);
    assert_eq!(
        decision.decision.as_ref().unwrap().actor_credential_id,
        f.key()
    );
    f.appended(&before, 1, 0);
    let committed = f.counts();
    assert_eq!(
        f.store.incoming_contact(f.key(), &held.id).unwrap(),
        decision
    );
    assert_eq!(reject(&f, &held.id, "private-rejection").unwrap(), decision);
    assert_eq!(
        reject(&f, &held.id, "changed").unwrap_err().code,
        "conflict"
    );
    assert_eq!(
        reject(&f, &second.contacts[0].id, "private-rejection")
            .unwrap_err()
            .code,
        "conflict"
    );
    assert_eq!(f.counts(), committed);
    assert_eq!(f.ordinary(), ordinary);
    f.sealed(2, "reject-original", false);
    let f = f.reopen(&path);
    let restored = f.counts();
    assert_eq!(
        f.scan(0).query().unwrap().scanned_until,
        imported.scanned_until
    );
    assert_eq!(
        f.store.incoming_contacts(f.key(), Some(after), 1).unwrap(),
        second
    );
    assert_eq!(reject(&f, &held.id, "private-rejection").unwrap(), decision);
    assert_eq!(f.counts(), restored);
    assert_eq!(f.ordinary(), ordinary);
}

#[test]
fn explicit_binding_seals_one_observation_and_replays_without_invitation_or_provider_io() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state.sqlite3");
    let f = Mounted::new(&path, 2);
    let ordinary = f.ordinary();
    let held = f.ambiguous();
    let choice = selection(&held, 1, "select-original");
    let attempts = f.host();
    let before = f.counts();
    let captured = f.resolution(&choice);
    let result = f.store.record_incoming_voice_resolution(&captured).unwrap();
    let origin = result.origin.unwrap();
    let contact = result.contact;
    assert_eq!(origin.direction(), ProviderCallDirection::Inbound);
    assert_eq!(origin.conversation_id(), held.candidates[1].conversation_id);
    assert_eq!(contact.state, IncomingContactState::Resolved);
    let decision = contact.decision.as_ref().unwrap();
    assert_eq!(decision.operation_id, choice.operation_id);
    assert_eq!(decision.actor_credential_id, f.key());
    assert_eq!(decision.session_id.as_deref(), Some(origin.session_id()));
    assert_eq!(
        decision.candidate_id.as_deref(),
        Some(choice.candidate_id.as_str())
    );
    f.appended(&before, 2, 2);
    let committed = f.counts();
    let retry = f.store.record_incoming_voice_resolution(&captured).unwrap();
    assert_eq!(retry.contact, contact);
    assert!(retry.origin.is_none());
    let crossed = selection(&held, 0, &choice.operation_id);
    assert_eq!(
        f.store
            .prepare_incoming_voice_resolution(&f.worker, f.key(), crossed, &manifest())
            .unwrap_err()
            .code,
        "conflict"
    );
    assert_eq!(attempts.load(Ordering::SeqCst), 1);
    assert_eq!(f.counts(), committed);
    assert_eq!(f.ordinary(), ordinary);
    f.sealed(1, &choice.operation_id, true);
    drop(captured);
    drop(origin);
    let f = f.reopen(&path);
    let restored = f.counts();
    let ProviderIncomingVoiceResolutionPreparation::Completed(replayed) = f
        .store
        .prepare_incoming_voice_resolution(&f.worker, f.key(), choice.clone(), &manifest())
        .unwrap()
    else {
        panic!("restored decision must not dispatch another provider query")
    };
    assert_eq!(replayed, contact);
    assert_eq!(f.contacts(), vec![contact]);
    assert_eq!(f.counts(), restored);
    assert_eq!(f.ordinary(), ordinary);
    f.revoke_phone();
    let withdrawn = f.counts();
    assert!(f
        .store
        .prepare_incoming_voice_resolution(&f.worker, f.key(), choice, &manifest())
        .is_err());
    assert_eq!(f.counts(), withdrawn);
}

#[test]
fn authority_withdrawn_after_fresh_read_prevents_admission_or_binding() {
    let dir = tempfile::tempdir().unwrap();
    let f = Mounted::new(&dir.path().join("state.sqlite3"), 2);
    let held = f.ambiguous();
    let capture = f.resolution(&selection(&held, 0, "stale-selection"));
    let attempts = f.host();
    f.revoke_phone();
    let before = f.counts();
    assert!(f.store.record_incoming_voice_resolution(&capture).is_err());
    assert_eq!(attempts.load(Ordering::SeqCst), 0);
    assert_eq!(f.contacts(), vec![held]);
    assert_eq!(f.counts(), before);
}

#[test]
fn automatic_binding_resumes_private_capture_without_advancing_cursor_before_admission() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state.sqlite3");
    let f = Mounted::new(&path, 1);
    let ordinary = f.ordinary();
    let cursor = f.scan(0).query().unwrap().scanned_until;
    let before = f.counts();
    assert_eq!(
        f.store
            .record_provider_voice_scan(&f.capture_scan(&[RESOURCE]))
            .unwrap_err()
            .code,
        "authority-busy"
    );
    f.appended(&before, 1, 0);
    assert_eq!(f.scan(0).query().unwrap().scanned_until, cursor);
    let held = f.contacts();
    assert_eq!(held.len(), 1);
    assert_eq!(held[0].state, IncomingContactState::Held);
    assert_eq!(held[0].reason, IncomingContactReason::Routed);
    let f = f.reopen(&path);
    assert_eq!(f.contacts(), held);
    assert_eq!(f.scan(0).query().unwrap().scanned_until, cursor);
    let attempts = f.host();
    let before = f.counts();
    let imported = f
        .store
        .record_provider_voice_scan(&f.capture_scan(&[RESOURCE]))
        .unwrap();
    assert_eq!(imported.imported, 1);
    assert_eq!(imported.calls.len(), 1);
    assert_eq!(
        imported.calls[0].direction(),
        ProviderCallDirection::Inbound
    );
    let contacts = f.contacts();
    assert_eq!(contacts.len(), 1);
    assert_eq!(contacts[0].id, held[0].id);
    assert_eq!(contacts[0].state, IncomingContactState::Resolved);
    let decision = contacts[0].decision.as_ref().unwrap();
    assert_eq!(
        decision.session_id.as_deref(),
        Some(imported.calls[0].session_id())
    );
    f.appended(&before, 2, 2);
    let committed = f.counts();
    let replay = f
        .store
        .record_provider_voice_scan(&f.capture_scan(&[RESOURCE]))
        .unwrap();
    assert_eq!(replay.imported, 0);
    assert_eq!(replay.calls.len(), 1);
    assert_eq!(replay.calls[0].id(), imported.calls[0].id());
    assert_eq!(f.contacts(), contacts);
    assert_eq!(attempts.load(Ordering::SeqCst), 1);
    f.appended(
        &committed,
        u64::from(replay.scanned_until != imported.scanned_until),
        0,
    );
    assert_eq!(f.ordinary(), ordinary);
    f.sealed(1, &decision.operation_id, true);
}
