//! Signed Session signals are scheduling hints. A wait must neither retain
//! a Store grant nor let an unrelated device wake the original custodian.
use super::*;
use connect_protocol::{provisioning::ProvisioningCommand, session_control::Action};
use std::time::Duration;
use tokio::time::timeout;

#[derive(Debug, Clone, Copy)]
enum Change {
    Retirement,
    Member,
    OtherRole,
    Credential,
    Endpoint,
    SigningKey,
    Permission,
}

impl Change {
    fn apply(self, f: &Fixture, lease: &crate::SessionOfferLease) {
        match self {
            Self::Retirement => lease.retire(),
            // Session membership is owned by the runtime host.
            Self::Member => f.leave_session(1),
            Self::OtherRole => {
                let participant_id = f.pids[2].clone();
                let role = "observer".into();
                let action = Action::Role {
                    participant_id,
                    role,
                };
                f.session_control(0, "other-role", 3, action).unwrap();
            }
            Self::Endpoint => withdraw_endpoint(f, 1),
            Self::Credential => f.revoke_key(&f.keys[1]),
            Self::SigningKey => {
                f.store
                    .execute_provisioning(
                        &f.admin,
                        ProvisioningCommand::RevokeSigningKey {
                            operation_id: "revoke-pending-key".into(),
                            key_id: "native-key-1".into(),
                            expected_revision: 0,
                        },
                    )
                    .unwrap();
            }
            Self::Permission => f.set_operations(&f.keys[1], &["session_get".into()]),
        }
    }
}

/// The installation owner withdraws an endpoint through its real command.
fn withdraw_endpoint(f: &Fixture, n: usize) {
    crate::provisioning::endpoint_fixture::withdraw(&f.store, &f.admin, &f.endpoints[n]);
}

async fn sign(
    f: &Fixture,
    writer: &Arc<durable::Durable>,
) -> (
    crate::SessionOfferLease,
    durable::Accepted,
    durable::EffectKey,
) {
    f.store.bind_session_writer(writer).unwrap();
    f.store.load_runtime_memberships().unwrap();
    f.store.endpoint_directory().unwrap();
    let guest = f.store.revalidate(&f.keys[1]).unwrap().identity_id;
    let owner = f.durable_principal(&writer, 1).await;
    f.store
        .record_identity_durable_keys(&guest, owner.tenant().get(), owner.get())
        .unwrap();
    let request = f.native_request_for(1, 600, "signed");
    let proof = f.admit(&request);
    let plan = f.store.plan_session_offer(&f.keys[1], &proof).unwrap();
    let (handle, effect) = issue(writer, owner, &plan, false).await;
    let signal = writer.claim_offer(&handle, effect).unwrap();
    let lease = f.store.session_offer_lease(&plan, &proof, signal).unwrap();
    (lease, handle, effect)
}

async fn check(change: Change) {
    let f = Fixture::new();
    let writer = open(&f);
    let (lease, _, _) = sign(&f, &writer).await;
    let origin = lease.origin();
    let (_, armed) = origin.session_offer_lifetime().unwrap();
    let (_, unpolled) = origin.session_offer_lifetime().unwrap();
    tokio::pin!(armed);
    tokio::select! {biased;
        _=&mut armed=>panic!("premature wake"),
        _=tokio::task::yield_now()=>{},
    }
    withdraw_endpoint(&f, 0);
    assert!(lease.current());
    tokio::select! {biased;
        _=&mut armed=>panic!("foreign endpoint woke this offer"),
        _=tokio::task::yield_now()=>{},
    }
    change.apply(&f, &lease);
    assert!(!lease.current(), "{change:?}");
    let (_, late) = origin.session_offer_lifetime().unwrap();
    // Hold the normal Store lane throughout. No media registry is installed.
    let _held = f.store.connection().unwrap();
    timeout(Duration::from_secs(1), async {
        tokio::join!(armed, unpolled, late);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn the_admitted_session_withdrawal_is_latched() {
    check(Change::Member).await;
}
#[tokio::test]
async fn pending_offer_tracks_the_entire_admitted_session() {
    check(Change::OtherRole).await;
}
#[tokio::test]
async fn only_the_exact_credential_revocation_is_latched() {
    check(Change::Credential).await;
}
#[tokio::test]
async fn only_the_exact_endpoint_withdrawal_is_latched() {
    check(Change::Endpoint).await;
}
#[tokio::test]
async fn retirement_wakes_even_an_unpolled_or_late_listener() {
    check(Change::Retirement).await;
}

/// Somebody else's return or the first sound publishes the members again and
/// changes nobody's access. The offer still waiting for its client goes on.
async fn after_publications(change: Option<Change>) {
    let f = Fixture::new();
    let writer = open(&f);
    let (lease, _, _) = sign(&f, &writer).await;
    let (_, wake) = lease.origin().session_offer_lifetime().unwrap();
    tokio::pin!(wake);
    let host = f._session_host.as_ref().unwrap();
    for deadline in [Some(chrono::Utc::now().timestamp_millis() + 30_000), None] {
        let mut roster = host.roster_before_removal(&f.keys[0], &f.cid, "session");
        roster.reconnect_deadline = deadline;
        f.store.publish_runtime_roster(roster).unwrap();
        assert!(lease.current(), "{deadline:?}");
    }
    f.engage_session();
    assert_eq!(f.runtime_session().session.state, "active");
    assert!(lease.current());
    tokio::select! {biased;
        _=&mut wake=>panic!("nobody's access changed"),
        _=tokio::task::yield_now()=>{},
    }
    let Some(change) = change else { return };
    change.apply(&f, &lease);
    assert!(!lease.current(), "{change:?}");
    timeout(Duration::from_secs(1), wake).await.unwrap();
}
#[tokio::test]
async fn a_pending_offer_outlives_the_reconnect_grace_and_the_activation() {
    after_publications(None).await;
}
#[tokio::test]
async fn a_pending_offer_that_outlived_them_still_ends_with_every_change_of_access() {
    for change in [
        Change::Retirement,
        Change::Member,
        Change::OtherRole,
        Change::Credential,
        Change::Endpoint,
        Change::SigningKey,
        Change::Permission,
    ] {
        after_publications(Some(change)).await;
    }
}

/// An end or a leave that waits to be saved has stopped the sound already. An
/// offer still waiting for its client was prepared for the larger group and
/// ends with it. Whoever stays may offer anew at once, whoever goes may not.
#[tokio::test]
async fn a_pending_offer_ends_with_an_admitted_leave_or_end_before_it_is_saved() {
    for (who, goes) in [(None, true), (Some(1), true), (Some(0), false)] {
        let f = Fixture::new();
        let writer = open(&f);
        let (lease, _, _) = sign(&f, &writer).await;
        let (_, wake) = lease.origin().session_offer_lifetime().unwrap();
        let host = f._session_host.as_ref().unwrap();
        // It outlived a publication, so it no longer hangs on one roster.
        let mut roster = host.roster_before_removal(&f.keys[0], &f.cid, "session");
        roster.reconnect_deadline = Some(chrono::Utc::now().timestamp_millis() + 30_000);
        f.store.publish_runtime_roster(roster).unwrap();
        assert!(lease.current());
        let pid = who.map(|n: usize| f.pids[n].as_str());
        f.store.silence_runtime_roster("session", pid).unwrap();
        assert!(!lease.current(), "{who:?}");
        timeout(Duration::from_secs(1), wake).await.unwrap();
        // The next roster gives nothing back while the record waits.
        let roster = host.roster_before_removal(&f.keys[0], &f.cid, "session");
        f.store.publish_runtime_roster(roster).unwrap();
        assert!(!lease.current(), "{who:?}");
        let wait = crate::AuthorityWait::new(Duration::from_secs(1));
        let again = f.enrolled_request(1, "again");
        let again = f.store.admit_peer_authority(&again, &wait);
        let again = again.and_then(|proof| f.store.plan_session_offer(&f.keys[1], &proof));
        assert_eq!(again.is_err(), goes, "{who:?}");
    }
}

// An expired reconnect grace ends the Session unless an offer is still being
// negotiated. The Session owner takes the credentials of this lease as the
// proof (canonical_native::transport), and asks them again at expiry; see
// `only_a_current_unexpired_offer_defers_reconnect_expiry` in its own crate.
async fn pending_offer_until(change: Change) {
    let f = Fixture::new();
    let writer = open(&f);
    let (lease, _, _) = sign(&f, &writer).await;
    assert!(lease.expires_at() > crate::now());
    // An endpoint is part of the physical binding, which its own wake stops
    // (`only_the_exact_endpoint_withdrawal_is_latched`). Every other change
    // ends the credentials themselves.
    let current = || match change {
        Change::Endpoint => lease.current(),
        _ => lease.credentials().current(),
    };
    assert!(current(), "{change:?}");
    change.apply(&f, &lease);
    assert!(!current(), "{change:?}");
}
#[tokio::test]
async fn reconnect_current_pending_offer_preserves_session_after_grace_until_permission_is_revoked()
{
    pending_offer_until(Change::SigningKey).await;
}
#[tokio::test]
async fn reconnect_revoked_credential_ceiling_endpoint_and_stale_runtime_cannot_extend_grace() {
    for change in [Change::Credential, Change::Permission, Change::Endpoint] {
        pending_offer_until(change).await;
    }
}

#[tokio::test]
async fn pending_deadline_is_replaced_only_by_a_real_ready_activation() {
    let f = Fixture::new();
    let writer = open(&f);
    let (lease, handle, effect) = sign(&f, &writer).await;
    let (preparing, wake) = lease.origin().session_offer_lifetime().unwrap();
    assert_eq!(preparing, lease.expires_at());
    let result = writer
        .write_retained(move |tx| {
            tx.settle_effect(effect, durable::Settlement::Confirmed, None)?;
            tx.finish_kept(
                &handle,
                durable::Outcome::Succeeded(Some(
                    br#"{"streams":["audio"],"participant_revision":1,"stream_revision":1}"#,
                )),
            )
        })
        .await
        .unwrap()
        .value;
    let mut wrong = result.clone();
    wrong.operation_id.push(1);
    assert!(lease.publish_ready(&wrong).is_err());
    tokio::pin!(wake);
    tokio::select! {biased;
        _=&mut wake=>panic!("wrong original advanced the phase"),
        _=tokio::task::yield_now()=>{},
    }
    lease.publish_ready(&result).unwrap();
    timeout(Duration::from_secs(1), wake).await.unwrap();
    let (active, stay) = lease.origin().session_offer_lifetime().unwrap();
    assert!(active > preparing);
    assert_eq!(active, lease.credentials().deadline());
    tokio::select! {biased;
        _=stay=>panic!("the pending phase retained an obsolete wake"),
        _=tokio::task::yield_now()=>{},
    }
}

#[tokio::test]
async fn an_unobserved_other_device_preparation_cannot_revoke_a_pending_offer() {
    let f = Fixture::new();
    let writer = open(&f);
    let (lease, _, _) = sign(&f, &writer).await;
    let (_, wake) = lease.origin().session_offer_lifetime().unwrap();
    f.apply(0, f.request(0, "other-preparation")).unwrap();
    assert!(
        lease.current(),
        "a private preparation did not change the Session audience or publish an endpoint"
    );
    tokio::select! {biased;
        _=wake=>panic!("no observed endpoint or role changed"),
        _=tokio::task::yield_now()=>{},
    }
}
