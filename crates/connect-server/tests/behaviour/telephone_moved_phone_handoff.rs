//! A person moved their running call to a phone. The other person then hands
//! them to a third person. The phone stays on its one call.
//!
//! Connect does not do this yet: a handoff that keeps a phone to which the
//! call was moved is refused (docs/developer/native-handoff.md, "These are
//! refused"; docs/engineering/gate-6-follow-ups.md, "Handing on a person
//! whose call was moved to a phone"). This test says what the capability must
//! do and fails until it exists. It is a program of its own so that the
//! telephone program holds only what Connect does today. The change that
//! builds the capability moves it back into telephone/handoff.rs.
#![allow(clippy::unwrap_used)]

#[path = "replace_harness.rs"]
mod replace_harness;
#[path = "sip_harness.rs"]
mod sip_harness;
#[path = "telephone_handoff_support.rs"]
mod telephone_handoff_support;
#[path = "telephone_shared.rs"]
mod telephone_shared;
use replace_harness::*;
use sip_harness::*;
use telephone_handoff_support::*;
use telephone_shared::*;

use connect_protocol::transitions::OutgoingDisposition;
use rvoip_sip_core::prelude::Method;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_person_whose_call_moved_to_a_phone_is_handed_to_someone_else() {
    let mut host = Host::start("EdDSA").await;
    let route = configure_phone(&mut host, Phone::new(true).await).await;
    let identity = host
        .server()
        .store
        .create_identity("phone-handoff-taker")
        .unwrap()
        .id;
    let mut call = negotiate_call(&host).await;
    activate_call(&mut call).await;
    let participant = join_later(&host, &mut call, &identity).await;
    let (_, phone) = transfer_to_phone(&host, &call, &route, "move-before-handoff").await;

    let (mut taker, policy) = taker_connects(&host, &call, &identity).await;
    assert_eq!(
        phone_hears(&mut taker, &route.phone).await,
        0,
        "the phone hears a person who is only prepared"
    );
    assert!(
        phone_hears(&mut call.remote, &route.phone).await > 30,
        "the phone lost its agent beside the preparation"
    );

    let target = (participant.as_str(), policy);
    let observes = OutgoingDisposition::Observe;
    let operation = "hand-the-moved-phone-over";
    hand_over(&host, &call, &phone, target, observes, operation).await;

    assert!(
        phone_hears(&mut taker, &route.phone).await > 30,
        "the phone does not hear its new agent"
    );
    assert!(
        hears_phone(&route.phone, &mut taker).await > 30,
        "the new agent does not hear the phone"
    );
    assert_eq!(
        phone_hears(&mut call.remote, &route.phone).await,
        0,
        "the phone still hears its former agent"
    );
    assert_eq!(route.phone.calls(), 1, "the phone was called again");
    assert!(!route.phone.received(Method::Bye));
    let _ = taker.client.shutdown().await;
    close(call).await;
    host.finish().await;
}
