use super::*;
use connect_protocol::membership::{MemberView, MembershipAction, MembershipRequest};
mod control_replay;

fn member(f: &Fixture, index: usize) -> MemberView {
    f.store
        .membership_snapshot(&f.admin, &f.cid)
        .unwrap()
        .participants
        .into_iter()
        .find(|member| member.participant_id == f.pids[index])
        .unwrap()
}

pub(super) fn readmit(f: &Fixture, index: usize) {
    let before = member(f, index);
    for (operation, change) in [
        (
            "remove",
            MembershipAction::Remove {
                participant_id: before.participant_id.clone(),
                reason: None,
            },
        ),
        (
            "readmit",
            MembershipAction::Add {
                identity_id: before.identity_id.clone(),
                kind: before.kind.clone(),
                role: before.role.clone(),
            },
        ),
    ] {
        let expected_revision = f
            .store
            .membership_snapshot(&f.admin, &f.cid)
            .unwrap()
            .revision;
        f.store
            .execute_membership(
                &f.admin,
                MembershipRequest {
                    operation_id: format!("{operation}-{index}"),
                    conversation_id: f.cid.clone(),
                    expected_revision,
                    change,
                },
            )
            .unwrap();
    }
    let after = member(f, index);
    assert_eq!(before.participant_id, after.participant_id);
    assert_eq!(after.membership_epoch, before.membership_epoch + 1);
}

/// The Session owner's answer to a removal: it withdraws the old epoch of
/// each person and never adopts a later one by itself.
fn withdraw(f: &Fixture, mut roster: crate::RuntimeRoster, gone: &[usize]) {
    for index in gone {
        let old = roster
            .members
            .iter_mut()
            .find(|m| m.member.participant_id == f.pids[*index])
            .unwrap();
        old.member.active = false;
        old.state = "removed".into();
    }
    roster.conversation_revision = f
        .store
        .membership_snapshot(&f.admin, &f.cid)
        .unwrap()
        .revision;
    let step = gone.len() as u64;
    roster.session.revision += step;
    roster.session.topology_revision += step;
    f.store.publish_runtime_roster(roster).unwrap();
}

#[test]
fn initial_signed_offer_requires_the_original_actor_epoch_with_or_without_a_participant() {
    let f = Fixture::new();
    let _writer = issuer::writer(&f);
    f.store.load_runtime_memberships().unwrap();
    let mut request = f.native_request_for(1, 600, "epoch");
    let mut intent = f.request(1, "epoch").intent;
    let mut admit = |participant: Option<String>| {
        intent.by_participant = participant;
        request.command = crate::PeerCommand::NativeConnectionOffer(intent.clone());
        f.store.admit_session_offer_peer(
            &request,
            &crate::AuthorityWait::new(std::time::Duration::from_secs(1)),
        )
    };
    assert_eq!(
        admit(Some(f.pids[0].clone())).err().unwrap().code,
        "forbidden"
    );
    for by in [None, Some(f.pids[1].clone())] {
        let proof = admit(by).unwrap();
        assert_eq!(proof.native_member(), Some((f.pids[1].as_str(), 1)));
    }
    readmit(&f, 1);
    for by in [None, Some(f.pids[1].clone())] {
        assert_eq!(admit(by).err().unwrap().code, "forbidden");
    }
}

#[tokio::test]
async fn another_participants_role_change_before_activation_fences_the_original_offer() {
    use connect_protocol::{
        session_control::{Action, Request},
        Operation,
    };
    let f = Fixture::new();
    let (_db, _audience, _handle, _effect, lease) = original(&f).await;
    let candidate = lease.candidate().unwrap();
    let read = f.store.try_native_media_read(lease.origin(), None).unwrap();
    let revision = read.target().session.session.topology_revision;
    assert_eq!(read.target().connection.state, "preparing");
    assert!(lease.current() && candidate.current());
    drop(read);
    f.store
        .execute(
            &f.keys[0],
            &Operation::SessionControl {
                request: Request {
                    operation_id: "other-role".into(),
                    conversation_id: f.cid.clone(),
                    session_id: "session".into(),
                    by_participant: None,
                    expected_revision: Some(revision),
                    action: Action::Role {
                        participant_id: f.pids[2].clone(),
                        role: "observer".into(),
                    },
                },
            },
        )
        .unwrap();
    assert_ne!(lease.origin().participant_id(), f.pids[2]);
    assert!(
        !lease.current(),
        "pending offer survived a different role grant"
    );
    assert!(!candidate.current());
    assert!(f.store.try_native_media_read(lease.origin(), None).is_err());
    let wait = crate::AuthorityWait::new(std::time::Duration::from_secs(1));
    assert!(f
        .store
        .resume_session_offer(&f.keys[1], &lease, &wait)
        .is_err());
}

#[tokio::test]
async fn a_late_release_never_inherits_a_recipient_or_issuer_readmission() {
    let f = Fixture::new();
    let (db, audience, handle, effect, lease) = original(&f).await;
    let ids = db.ids().clone();
    let original_roster = || {
        let host = f._session_host.as_ref().unwrap();
        host.roster_before_removal(&f.keys[0], &f.cid, "session")
    };
    let [one_gone, two_gone] = [original_roster(), original_roster()];
    readmit(&f, 2);
    withdraw(&f, one_gone, &[2]);
    assert!(!lease.current());
    let cursors: Vec<_> = f.keys.iter().map(|key| cursor(&f, key)).collect();
    let guard = f.store.runtime_journal_unit().unwrap();
    let result = db
        .write(move |tx| issuer::settle(tx, &ids, &audience, &handle, effect, None).map(drop))
        .await
        .unwrap();
    drop(guard);
    // The device settlement and one append hold the terminal, the
    // retirement and its four deliveries.
    assert_eq!(result.cost.data_statements(), 2, "{:?}", result.cost);
    assert_eq!(result.cost.control_statements, 2);
    let addressed: Vec<u64> = {
        let c = f.store.connection().unwrap();
        let mut rows = c
            .prepare("SELECT membership_epoch FROM durable_journal_deliveries WHERE projection=2")
            .unwrap();
        let epochs = rows.query_map([], |row| row.get(0)).unwrap();
        epochs.map(Result::unwrap).collect()
    };
    assert_eq!(addressed, [1; 4]);
    assert!(observed(&f, &f.keys[2]).is_empty());
    assert_eq!(observed(&f, &f.keys[0]).len(), 1);
    assert!(events(&f, &f.keys[2], &cursors[2]).is_empty());
    for i in [0, 1, 3] {
        let visible = events(&f, &f.keys[i], &cursors[i]);
        assert_eq!(visible.len(), 1);
        assert!(
            matches!(&visible[0].data, JournalData::ConnectionRetired(value)
            if value.revision == 1 && value.generation == 2 && value.stream_revision.is_none())
        );
    }
    let actor = f.store.revalidate(&f.admin).unwrap();
    f.store.revoke(&actor, &f.keys[3]).unwrap();
    assert!(f
        .store
        .conversation_events(
            &f.keys[3],
            &f.cid,
            EventQuery {
                after: Some(cursors[3].clone()),
                ..Default::default()
            }
        )
        .is_err());
    readmit(&f, 1);
    withdraw(&f, two_gone, &[1, 2]);
    assert!(observed(&f, &f.keys[0]).is_empty());
    assert!(events(&f, &f.keys[0], &cursors[0]).is_empty());
    drop(db);
}
