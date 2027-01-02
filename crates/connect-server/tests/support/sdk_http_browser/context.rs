//! Context: the recent view of a conversation and its deliveries.
use super::*;

#[tokio::test(flavor = "multi_thread")]
#[ignore = "Explicit installed Chrome via CONNECT_GATE6_CHROME; the browser package must be built"]
async fn browser_sdk_context_functions_match_http() {
    let stage = Stage::start().await;
    stage
        .group(
            "context",
            &[
                "Conversation.context.view",
                "Conversation.context.deliveries",
            ],
            &["context_view"],
            json!({}),
        )
        .await;
    stage.close().await;
}
