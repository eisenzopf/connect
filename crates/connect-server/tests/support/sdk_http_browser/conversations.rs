//! Conversations: one page of the signed `conversation.list` for one call.
use super::*;

#[tokio::test(flavor = "multi_thread")]
#[ignore = "Explicit installed Chrome via CONNECT_GATE6_CHROME; the browser package must be built"]
async fn browser_sdk_conversations_functions_match_http() {
    let stage = Stage::start().await;
    stage
        .group(
            "conversations",
            &[
                "Client.conversations.list",
            ],
            &["conversation.list"],
            // Rights of the owner's and the peer's signed connections beyond the
            // fixture's own; the narrow sign-in never gets them.
            json!({"control": ["conversation.list"]}),
        )
        .await;
    stage.close().await;
}
