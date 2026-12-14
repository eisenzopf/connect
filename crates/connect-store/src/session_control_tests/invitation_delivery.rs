use super::*;

#[cfg(feature = "test-support")]
#[path = "invitation_owner.rs"]
mod owner;

fn original(f: &Fixture) -> String {
    f.store
        .connection()
        .unwrap()
        .query_row(
            "SELECT record_id FROM operations WHERE owner_id=?1 AND operation_id='invite'",
            [&f.ids[0]],
            |r| r.get(0),
        )
        .unwrap()
}

#[cfg(feature = "test-support")]
#[test]
fn registration_and_post_registration_decisions_use_two_reads() {
    thread_local! {
        static READS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    }
    fn trace(sql: &str) {
        if sql.trim_start().to_ascii_uppercase().starts_with("SELECT ") {
            READS.set(READS.get() + 1);
        }
    }
    for count in [1, 3] {
        let f = Fixture::new();
        let mut invite = f.invite();
        let Action::Invite { participants, .. } = &mut invite.action else {
            panic!()
        };
        participants.truncate(count);
        f.apply(0, invite);
        let id = original(&f);
        f.store.connection().unwrap().trace(Some(trace));
        READS.set(0);
        let batch = f.store.session_invitation_batch(&id).unwrap().unwrap();
        let registered = batch.sources().to_vec();
        let offer = batch.offer();
        assert_eq!(registered.len(), count);
        assert_eq!(READS.get(), 1);
        let tasks = batch.resolve(&f.store).unwrap();
        let reads = READS.get();
        f.store.connection().unwrap().trace(None);
        eprintln!("targets={count}, delivery selects={reads}");
        assert_eq!(reads, 2);
        assert_eq!(tasks.len(), count);
        for ((source, decision), expected) in tasks.iter().zip(registered) {
            assert_eq!(source, &expected);
            assert!(decision.is_none());
            let index = f
                .ids
                .iter()
                .position(|id| id == source.target_identity_id())
                .unwrap();
            let read = f
                .store
                .try_session_invitation_read(source, &f.keys[index])
                .unwrap();
            let exact = read.metadata();
            assert_eq!(source.invitation_id(), exact.invitation_id);
            assert_eq!(source.target_participant_id(), exact.target_participant_id);
            assert_eq!(
                source.target_membership_epoch(),
                exact.target_membership_epoch
            );
            assert_eq!(offer.conversation_id, exact.conversation_id);
            assert_eq!(offer.session_id, exact.session_id);
            assert_eq!(offer.from_participant_id, exact.from_participant_id);
            assert_eq!(offer.medium, exact.medium);
            assert_eq!(offer.intent, exact.intent);
            assert_eq!(offer.capabilities_offer, exact.capabilities_offer);
        }
    }
}

#[test]
fn a_saved_batch_is_neither_a_delivery_grant_nor_portable_across_installations() {
    let f = Fixture::new();
    f.apply(0, f.invite());
    let id = original(&f);
    assert!(f
        .store
        .session_invitation_batch("unrelated")
        .unwrap()
        .is_none());
    let batch = || f.store.session_invitation_batch(&id).unwrap().unwrap();
    let held = batch();
    let backup = f.dir.path().join("invitation-batch.sqlite3");
    f.store.backup(&backup).unwrap();
    let restored = Store::open(&backup, Limits::default()).unwrap();
    assert!(held.resolve(&restored).is_err());
    let fresh = restored.session_invitation_batch(&id).unwrap().unwrap();
    assert_eq!(fresh.resolve(&restored).unwrap().len(), 3);

    let before_acceptance = batch();
    f.accept(1, 0);
    let resolved = before_acceptance.resolve(&f.store).unwrap();
    for (source, decision) in resolved {
        // A separate session.accept command is not a correlated device reply.
        assert!(decision.is_none());
        let index = f
            .ids
            .iter()
            .position(|id| id == source.target_identity_id())
            .unwrap();
        let read = f.store.try_session_invitation_read(&source, &f.keys[index]);
        assert_eq!(read.is_ok(), index != 1);
    }
}
