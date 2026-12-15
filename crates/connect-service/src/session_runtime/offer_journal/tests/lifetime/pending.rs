//! Before RTC adoption an original source must stop supplying SDP when
//! its exact signing credential is withdrawn, even before ICE produces IO.
use super::*;
use crate::canonical_webrtc::pending::{current, withdrawn};
use tokio::time::{timeout, Duration, Instant};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unanswered_offer_loses_its_signer_even_across_first_poll() {
    let dir = tempfile::tempdir().unwrap();
    let world = TestStore::create(&dir.path().join("pending.sqlite"));
    let store = world.store.clone();
    let db = Arc::new(durable_open::open_for_store(&store, true).unwrap());
    store.bind_session_writer(&db).unwrap();
    crate::session_runtime::durable_keys::provision(&store, &db, &world.owner)
        .await
        .unwrap();
    let (prepared, proof, _, _) = planned(&world, &db).await;
    let admission = Admission::from_signed(&prepared, proof.expires_at()).unwrap();
    let Reservation::New(open) = admission.reserve(&db, store.clone()).await.unwrap().value else {
        panic!("new offer")
    };
    let _live = readiness::register_for(&open, prepared.session_tenant().unwrap());
    open.begin().wait().await.unwrap();
    let (handle, signal) = open.begun().unwrap();
    let lease = store
        .session_offer_lease(&prepared, &proof, db.claim_offer(handle, signal).unwrap())
        .unwrap();
    drop(proof);
    let origin = lease.origin();
    let deadline = Instant::now() + Duration::from_secs(20);
    assert!(current(origin, deadline));
    assert!(!current(origin, Instant::now()));
    let armed = withdrawn(origin);
    tokio::pin!(armed);
    let unpolled = withdrawn(origin);
    tokio::select! { biased;
        _=&mut armed=>panic!("unmodified offer was withdrawn"),
        _=tokio::task::yield_now()=>{},
    }
    let actor = store.revalidate(&world.key).unwrap();
    store.revoke(&actor, &world.key).unwrap();
    assert!(!lease.current());
    assert!(!current(origin, deadline));
    timeout(Duration::from_secs(1), async {
        tokio::join!(armed, unpolled, withdrawn(origin));
    })
    .await
    .expect("withdrawal must wake both early and late observers");
}
