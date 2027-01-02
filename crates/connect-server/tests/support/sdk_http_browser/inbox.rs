//! Inbox: one page of what arrived for the caller.
use super::*;

#[tokio::test(flavor = "multi_thread")]
#[ignore = "Explicit installed Chrome via CONNECT_GATE6_CHROME; the browser package must be built"]
async fn browser_sdk_inbox_functions_match_http() {
    let stage = Stage::start().await;
    stage
        .group("inbox", &["Client.inbox.read"], &["inbox"], json!({}))
        .await;
    stage.close().await;
}
