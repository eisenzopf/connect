//! Signed Session signals are scheduling hints. A wait must neither retain
//! a Store grant nor let an unrelated device wake the original custodian.
use super::*;
use connect_protocol::session_control::Action;
use std::time::Duration;
use tokio::time::timeout;

#[derive(Debug, Clone, Copy)]
enum Change {
    Retirement,
    Member,
    OtherRole,
    Credential,
    Endpoint,
}

impl Change {
    fn apply(self, f: &Fixture, lease: &crate::SessionOfferLease) {
        let (sql, key) = match self {
            Self::Retirement => return lease.retire(),
            // Session membership is owned by the runtime host.
            Self::Member => return f.leave_session(1),
            Self::OtherRole => {
                let participant_id = f.pids[2].clone();
                let role = "observer".into();
                let action = Action::Role {
                    participant_id,
                    role,
                };
                f.session_control(0, "other-role", 3, action).unwrap();
                return;
            }
            Self::Endpoint => (
                "UPDATE endpoints SET verification_state='revoked' WHERE id=?1",
                &f.endpoints[1],
            ),
            Self::Credential => ("UPDATE credentials SET revoked=1 WHERE id=?1", &f.keys[1]),
        };
        let c = f.change_fixture();
        assert_eq!(c.execute(sql, [key]).unwrap(), 1);
    }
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
    let c = f.change_fixture();
    assert_eq!(
        c.execute(
            "UPDATE endpoints SET verification_state='revoked' WHERE id=?1",
            [&f.endpoints[0]]
        )
        .unwrap(),
        1
    );
    drop(c);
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
