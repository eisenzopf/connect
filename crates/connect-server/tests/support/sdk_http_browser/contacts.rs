//! Contacts: pair with a person, read the state, revoke.
use super::*;

#[tokio::test(flavor = "multi_thread")]
#[ignore = "Explicit installed Chrome via CONNECT_GATE6_CHROME; the browser package must be built"]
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
