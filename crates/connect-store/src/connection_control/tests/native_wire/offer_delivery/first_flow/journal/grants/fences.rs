//! The precommit barrier distinguishes a public observation from a real
//! authorization loss. Neither rollback nor an older writer may revive a grant.
use super::*;
use crate::media_authorization::established::Key;
use crate::runtime_membership::{ConnectionScope, Generation, Suspended};

fn generation(
    f: &Fixture,
    leases: &[crate::SessionOfferLease],
    epoch: u64,
) -> crate::Result<Generation> {
    let actor = f.store.revalidate(&f.keys[0])?;
    let guest = f.store.revalidate(&f.keys[1])?;
    let host = leases[0].origin();
    let guest_pid = leases[1].origin().participant_id().to_owned();
    f.store.require_runtime_owner()?.memberships.connection(
        &actor,
        ConnectionScope {
            tenant: "tnt_default",
            session: host.session_id(),
            conversation: host.conversation_id(),
            participant: host.participant_id(),
            epoch: host.membership_epoch(),
            subjects: &[guest.identity_id],
            epochs: Some(&[(guest_pid, epoch)]),
        },
    )
}

#[tokio::test]
async fn an_observation_cannot_hide_competing_authority_loss_or_revive_it_after_rollback() {
    let mut f = Fixture::new();
    let _watch = f.store.start_media_authorization_watcher().unwrap();
    let (_db, leases, request) = observed_roster(&mut f, false).await;
    let held = admit(&f, &request);
    let owner = f.store.require_runtime_owner().unwrap();
    let suspend = |relations: &[&str]| {
        let keys = relations
            .iter()
            .map(|r| Key::new(r, "session", None))
            .collect();
        let mut result = Suspended::new();
        owner.memberships.suspend(&keys, &mut result).unwrap();
        result
    };
    let observation = suspend(&["session-presence", "session-observation"]);
    assert!(held.current());
    let epoch = leases[1].origin().membership_epoch();
    let issued = generation(&f, &leases, epoch).unwrap();
    assert!(generation(&f, &leases, epoch + 1).is_err());
    let mixed = suspend(&["session-participant", "session-observation"]);
    assert!(!held.current() && !issued.current());
    let late = suspend(&["session-observation"]);
    for ticket in [observation, mixed] {
        owner
            .memberships
            .settle(&f.store.connection().unwrap(), ticket, true);
        assert!(generation(&f, &leases, epoch).is_err());
    }
    owner
        .memberships
        .settle(&f.store.connection().unwrap(), late, true);
    // The settled writer cannot restore the appearance. Its owner publishes
    // the roster again, which issues a new generation.
    assert_eq!(
        generation(&f, &leases, epoch).err().unwrap().code,
        "forbidden"
    );
    f.republish_session();
    assert!(generation(&f, &leases, epoch).unwrap().current());
    assert!(!issued.current() && !held.current());
}

#[tokio::test]
async fn losing_one_sender_role_retires_the_prior_grant_but_preserves_physical_presence() {
    use connect_protocol::{
        session_control::{Action, Request},
        Operation,
    };
    let mut f = Fixture::new();
    let _watch = f.store.start_media_authorization_watcher().unwrap();
    let (_db, leases, request) = observed_roster(&mut f, true).await;
    let guest = leases[1].origin();
    let epoch = guest.membership_epoch();
    let issued = generation(&f, &leases, epoch).unwrap();
    let route = f
        .store
        .try_install_native_established_media(leases[0].origin(), Some(guest), |_| Ok(()))
        .unwrap();
    assert!(route.admit().is_ok());
    let revision = f
        .store
        .try_native_media_read(guest, None)
        .unwrap()
        .target()
        .session
        .session
        .topology_revision;
    flow(&f, &leases[1]).unwrap();
    assert!(issued.current() && route.admit().is_ok());
    for (i, role) in ["observer", "speaker"].into_iter().enumerate() {
        f.store
            .execute(
                &f.keys[0],
                &Operation::SessionControl {
                    request: Request {
                        operation_id: format!("change-{role}"),
                        conversation_id: f.cid.clone(),
                        session_id: "session".into(),
                        by_participant: None,
                        expected_revision: Some(revision + i as u64),
                        action: Action::Role {
                            participant_id: f.pids[1].clone(),
                            role: role.into(),
                        },
                    },
                },
            )
            .unwrap();
        assert!(leases[1].current());
        assert!(!issued.current());
        assert!(!route.packet_epoch().current());
        let fresh = f
            .store
            .try_install_native_established_media(leases[0].origin(), Some(guest), |_| Ok(()))
            .unwrap();
        assert_eq!(fresh.admit().is_ok(), role == "speaker");
        assert!(admit(&f, &request).current());
    }
}

#[tokio::test]
async fn failed_projection_read_withdraws_every_preserved_control() {
    let mut f = Fixture::new();
    let _watch = f.store.start_media_authorization_watcher().unwrap();
    let (_db, leases, request) = observed_roster(&mut f, false).await;
    let held = admit(&f, &request);
    let route = f
        .store
        .try_install_native_established_media(leases[1].origin(), None, |_| Ok(()))
        .unwrap();
    assert!(route.admit().is_ok());
    let owner = f.store.require_runtime_owner().unwrap();
    let mut ticket = Suspended::new();
    owner
        .memberships
        .suspend(
            &[Key::new("session-observation", "session", None)].into(),
            &mut ticket,
        )
        .unwrap();
    assert!(held.current());
    owner
        .memberships
        .settle(&f.store.connection().unwrap(), ticket, false);
    assert!(!held.current());
    // The devices stay attached, but none may use media until the owner has
    // published its roster again.
    assert!(route.admit().is_err());
    for lease in &leases {
        assert!(f.store.try_native_media_read(lease.origin(), None).is_err());
    }
    f.republish_session();
    assert!(!held.current());
    assert!(f
        .store
        .try_native_media_read(leases[0].origin(), None)
        .is_ok());
}
