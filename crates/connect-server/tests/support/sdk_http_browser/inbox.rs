//! Inbox: one page of what arrived for the caller.
use super::*;

#[tokio::test(flavor = "multi_thread")]
async fn browser_sdk_inbox_functions_match_http() {
    let stage = Stage::start().await;
    stage
        .group("inbox", &["Client.inbox.read"], &["inbox"], json!({}))
        .await;
    stage.close().await;
}
