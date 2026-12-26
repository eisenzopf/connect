//! Actual signed offer registrations and manager admission. Durable policy,
//! recovery and cancellation are exercised on the Service owner separately.
use super::*;
use signal_fixture::CodecPair;
use std::sync::Arc;

fn totals(f: &Fixture) -> (u64, u64, u64) {
    (
        f.count("operations"),
        f.count("operation_effects"),
        f.count("journal"),
    )
}

#[test]
fn session_codec_policy_and_targets_commit_once_with_separate_manager_and_peer_grants() {
    let pair = CodecPair::new();
    let f = &pair.f;
    let target = pair.first("policy-one");
    let store = &f.store;
    let before = totals(f);
    let read = store.read_runtime_codec(&target).unwrap();
    assert!(read.current());
    assert!(!read.media().permits_subscriptions());
    assert!(!read
        .credential_metadata()
        .actor
        .permits("connection.update"));
    assert_eq!(read.credential_metadata().actor.credential_id, f.keys[0]);
    assert_ne!(read.credential_metadata().actor.credential_id, pair.manager);
    let (prepared, mut slot) = store.prepare_runtime_codec(&target, &read).unwrap();
    assert_eq!(prepared.intent().operation_id, target.operation());
    assert_eq!(
        prepared.intent().payload["codec_preferences"],
        json!(["opus"])
    );
    assert_eq!(prepared.stream_revision(), 1);
    assert!(Arc::ptr_eq(prepared.origin(), pair.leases[0].origin()));
    drop(read);
    for _ in 0..2 {
        let fresh = store.read_runtime_codec(&target).unwrap();
        prepared.check_runtime_codec(store, &fresh).unwrap();
        assert_eq!(
            store
                .prepare_runtime_codec(&target, &fresh)
                .err()
                .unwrap()
                .code,
            "conflict"
        );
    }
    assert_eq!(
        totals(f),
        before,
        "slot ownership alone cannot manufacture a physical effect"
    );
    slot.no_effect();
}

#[test]
fn session_codec_latest_policy_supersedes_only_unstarted_work_and_replay_keeps_original_receipt() {
    let pair = CodecPair::new();
    let store = &pair.f.store;
    let old = pair.first("old-policy");
    assert!(store.read_runtime_codec(&old).unwrap().current());
    let before = totals(&pair.f);
    let new = pair.first("new-policy");
    assert!(!old.current());
    assert!(store.read_runtime_codec(&old).is_err());
    assert_ne!(old.operation(), new.operation());
    assert_ne!(old.control_digest().unwrap(), new.control_digest().unwrap());
    assert!(store.read_runtime_codec(&new).unwrap().current());
    assert_eq!(totals(&pair.f), before);
}

#[test]
fn session_codec_read_requires_current_manager_and_independent_actual_peer_not_idle_job_metadata() {
    for revoke_manager in [true, false] {
        let pair = CodecPair::new();
        let f = &pair.f;
        let job = pair.first("revoke-policy");
        assert!(f.store.read_runtime_codec(&job).unwrap().current());
        let id = if revoke_manager {
            &pair.manager
        } else {
            &f.keys[0]
        };
        let effects = f.count("operation_effects");
        let admin = f.store.revalidate(&f.admin).unwrap();
        f.store.revoke(&admin, id).unwrap();
        assert!(f.store.revalidate(id).is_err());
        assert!(f.store.read_runtime_codec(&job).is_err());
        assert_eq!(f.count("operation_effects"), effects);
        assert!(f
            .store
            .revalidate(if revoke_manager {
                &f.keys[0]
            } else {
                &pair.manager
            })
            .is_ok());
    }
}

#[test]
fn session_codec_postreservation_refusal_keeps_original_no_effect_custody_after_manager_revocation()
{
    let pair = CodecPair::new();
    let f = &pair.f;
    let job = pair.first("post-reservation");
    let source = f.store.read_runtime_codec(&job).unwrap();
    let (prepared, mut slot) = f.store.prepare_runtime_codec(&job, &source).unwrap();
    let until = prepared.expires_at();
    let original = prepared.intent().operation_id.clone();
    drop(source);
    let before = f.count("operation_effects");
    let admin = f.store.revalidate(&f.admin).unwrap();
    f.store.revoke(&admin, &pair.manager).unwrap();
    assert!(!job.current());
    assert!(f.store.read_runtime_codec(&job).is_err());
    slot.no_effect();
    drop(slot);
    assert_eq!(prepared.intent().operation_id, original);
    assert_eq!(prepared.expires_at(), until);
    assert_eq!(f.count("operation_effects"), before);
}

#[test]
fn session_codec_fresh_attempt_read_requires_exact_original_stream_and_selected_publisher_plan() {
    let pair = CodecPair::new();
    let f = &pair.f;
    let pair_jobs = pair.publish("exact-plan");
    let [target, foreign] = &pair_jobs[..] else {
        panic!("two registered peers")
    };
    let first = f.store.read_runtime_codec(target).unwrap();
    let (prepared, mut slot) = f.store.prepare_runtime_codec(target, &first).unwrap();
    drop(first);
    let exact = f.store.read_runtime_codec(target).unwrap();
    let crossed = f.store.read_runtime_codec(foreign).unwrap();
    prepared.check_runtime_codec(&f.store, &exact).unwrap();
    assert!(prepared.check_runtime_codec(&f.store, &crossed).is_err());
    assert!(f.store.prepare_runtime_codec(foreign, &exact).is_err());
    assert_ne!(
        target.control_digest().unwrap(),
        foreign.control_digest().unwrap()
    );
    assert!(exact.current() && crossed.current());
    slot.no_effect();
}

#[test]
fn session_codec_consuming_reservation_refuses_live_reader_alias_without_creating_an_attempt() {
    let pair = CodecPair::new();
    let f = &pair.f;
    let job = pair.first("reader-drain");
    let source = f.store.read_runtime_codec(&job).unwrap();
    let alias = source.media().clone();
    let original_until = alias.expires_at();
    let before = totals(f);
    // The same live reader may authorize the private control slot. No
    // second reservation, conversation writer or physical IO may steal it.
    let (prepared, mut slot) = f.store.prepare_runtime_codec(&job, &source).unwrap();
    drop(source);
    let writer = crate::AuthorityScope::conversation(&f.cid, crate::AuthorityMode::Write).unwrap();
    assert_eq!(
        f.store
            .try_acquire_authority(&[writer.clone()])
            .err()
            .unwrap()
            .code,
        "authority-busy"
    );
    assert!(alias.current());
    let read = f.store.read_runtime_codec(&job).unwrap();
    assert!(f.store.prepare_runtime_codec(&job, &read).is_err());
    assert_eq!(before, totals(f));
    assert!(prepared.expires_at() <= original_until);
    prepared.check_runtime_codec(&f.store, &read).unwrap();
    drop(read);
    drop(alias);
    slot.no_effect();
    drop(slot);
    assert!(f.store.try_acquire_authority(&[writer]).is_ok());
}

#[test]
fn session_codec_reservation_keeps_identity_readers_but_requires_original_conversation_drain() {
    use crate::{AuthorityMode, AuthorityScope};
    let pair = CodecPair::new();
    let f = &pair.f;
    let job = pair.first("mixed-footprint");
    let actor = f.store.revalidate(&f.keys[0]).unwrap();
    let identity = AuthorityScope::identity(&actor.identity_id, AuthorityMode::Read).unwrap();
    let unrelated = f.store.try_acquire_authority(&[identity.clone()]).unwrap();
    let writer = AuthorityScope::conversation(&f.cid, AuthorityMode::Write).unwrap();
    let held = f.store.try_acquire_authority(&[writer]).unwrap();
    let before = f.count("operation_effects");
    assert_eq!(
        f.store.read_runtime_codec(&job).err().unwrap().code,
        "authority-busy"
    );
    assert_eq!(f.count("operation_effects"), before);
    drop(held);
    let source = f.store.read_runtime_codec(&job).unwrap();
    let (prepared, mut slot) = f.store.prepare_runtime_codec(&job, &source).unwrap();
    assert!(f.store.authority_covers(&unrelated, &[identity]));
    assert!(prepared.expires_at() <= source.media().expires_at());
    assert_eq!(prepared.stream_revision(), source.stream_revision());
    slot.no_effect();
    assert_eq!(f.count("operation_effects"), before);
}

#[cfg(feature = "test-support")]
#[test]
fn subscription_video_withdrawal_changes_only_current_acceptance_under_exact_writer() {
    use crate::{AuthorityMode, AuthorityScope};
    let (f, _, leases) = signal_fixture::native_pair();
    let origin = leases[0].origin();
    let snapshot = || {
        let c = f.store.connection().unwrap();
        let member = crate::runtime_membership::adapters::require(
            &c,
            origin.session_id(),
            origin.participant_id(),
            origin.membership_epoch(),
        )
        .unwrap();
        let value = member.accepted.unwrap().as_ref().clone();
        drop(c);
        let peer = f.store.try_native_media_read(origin, None).unwrap();
        let target = peer.target();
        assert_eq!(target.accepted_capabilities, value);
        assert!(leases[0].current() && target.session_lifetime.current());
        let physical = (
            target.connection.clone(),
            target.endpoint_capabilities.clone(),
            target.runtime_connection_id.clone(),
            origin.offer_record_id().to_owned(),
            origin.generation(),
            origin.membership_epoch(),
        );
        (value, physical, target.session_lifetime.clone())
    };
    let (mut expected, physical, prior) = snapshot();
    assert!(expected["video"].as_array().is_some_and(|v| !v.is_empty()));
    let foreign = f
        .store
        .try_acquire_authority(&[
            AuthorityScope::conversation("unrelated", AuthorityMode::Write).unwrap(),
        ])
        .unwrap();
    assert_eq!(
        f.store
            .withdraw_native_session_video_for_test(
                &foreign,
                origin.session_id(),
                origin.connection_id()
            )
            .unwrap_err()
            .code,
        "forbidden"
    );
    drop(foreign);
    assert!(prior.current());
    let writer = f.controlled_conversation_writer(0);
    f.store
        .withdraw_native_session_video_for_test(
            &writer,
            origin.session_id(),
            origin.connection_id(),
        )
        .unwrap();
    drop(writer);
    expected.as_object_mut().unwrap().remove("video");
    assert!(
        !prior.current(),
        "prior acceptance must no longer authorize video"
    );
    let (narrowed, original, current) = snapshot();
    assert!(current.current());
    assert_eq!((narrowed, original), (expected, physical));
}

mod idle;
