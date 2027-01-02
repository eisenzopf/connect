#![recursion_limit = "256"]
//! A connector that declares no secret: the account reference in the
//! installation's settings only names the account. The server never asks its
//! secret store for it, at start or when a message is sent.
#![cfg(unix)]
#![allow(clippy::unwrap_used)]
#[path = "support/contributed_host.rs"]
mod support;
use async_trait::async_trait;
use connect_connector_api::{Completion, Connector, DeliveryRequest, Descriptor, Failure};
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};
use support::{Installation, SECRET};

struct CalledOnly(AtomicUsize);
#[async_trait]
impl Connector for CalledOnly {
    fn name(&self) -> &'static str {
        "called-only"
    }
    fn descriptor(&self) -> Descriptor {
        Descriptor {
            conversational: true,
            ..Descriptor::one_way(self.name())
        }
    }
    async fn deliver(
        &self,
        _: &DeliveryRequest,
        permit: connect_connector_api::DispatchPermit,
    ) -> Result<Completion, Failure> {
        permit.admit_effect()?;
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(Completion {
            provider_id: "called-only-completion".into(),
            reply: Some("Answer of the called connector".into()),
        })
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_account_reference_of_a_connector_without_a_secret_is_never_looked_up() {
    let f = Installation::new("called-only").await;
    let before = connect_server::secrets::asked_for_test(SECRET);
    let connector = Arc::new(CalledOnly(AtomicUsize::new(0)));
    let server = f.start(vec![connector.clone()]).await.unwrap();
    assert_eq!(connect_server::secrets::asked_for_test(SECRET), before);
    f.say("called-first", "A question for the called connector")
        .await;
    f.delivery("called-only", "delivered").await;
    f.wait_for_body(&["Answer of the called connector"]).await;
    assert_eq!(connector.0.load(Ordering::SeqCst), 1);
    assert_eq!(connect_server::secrets::asked_for_test(SECRET), before);
    server.shutdown().await.unwrap();
    assert_eq!(connect_server::secrets::asked_for_test(SECRET), before);
    // The count does see a lookup: asking by hand moves it.
    let _ = connect_server::secrets::optional(SECRET);
    assert_eq!(connect_server::secrets::asked_for_test(SECRET), before + 1);
}
