//! Availability: set your own, read a person's.
use super::*;

#[tokio::test(flavor = "multi_thread")]
#[ignore = "Explicit installed Chrome via CONNECT_GATE6_CHROME; the browser package must be built"]
async fn browser_sdk_availability_functions_match_http() {
    let stage = Stage::start().await;
    stage
        .group(
            "availability",
            &["Client.availability.set", "Client.availability.get"],
            &["availability_get", "availability_set"],
            json!({}),
        )
        .await;
    stage.close().await;
}
