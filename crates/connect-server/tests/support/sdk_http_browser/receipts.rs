//! Receipts: report a message as delivered, read and set the preferences.
use super::*;

#[tokio::test(flavor = "multi_thread")]
#[ignore = "Explicit installed Chrome via CONNECT_GATE6_CHROME; the browser package must be built"]
async fn browser_sdk_receipts_functions_match_http() {
    let stage = Stage::start().await;
    stage
        .group(
            "receipts",
            &[
                "Conversation.reportDelivered",
                "Conversation.receiptPreferences.set",
                "Conversation.receiptPreferences.get",
            ],
            &["history"],
            json!({}),
        )
        .await;
    stage.close().await;
}
