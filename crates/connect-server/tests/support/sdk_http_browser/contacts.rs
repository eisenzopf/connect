//! Contacts: pair with a person, read the state, revoke.
use super::*;

#[tokio::test(flavor = "multi_thread")]
async fn browser_sdk_contacts_functions_match_http() {
    let stage = Stage::start().await;
    stage
        .group(
            "contacts",
            &[
                "Client.contacts.startPairing",
                "Client.contacts.completePairing",
                "Client.contacts.state",
                "Client.contacts.revokePairing",
            ],
            &["resolve"],
            json!({}),
        )
        .await;
    stage.close().await;
}
