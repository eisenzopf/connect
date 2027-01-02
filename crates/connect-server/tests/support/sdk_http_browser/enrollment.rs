//! Enrollment: the page claims a sign-in that the administrator approved.
use super::*;

#[tokio::test(flavor = "multi_thread")]
#[ignore = "Explicit installed Chrome via CONNECT_GATE6_CHROME; the browser package must be built"]
async fn browser_sdk_enrollment_functions_match_http() {
    let stage = Stage::start().await;
    stage
        .group("enrollment", &["Enrollment.claim"], &["history"], json!({}))
        .await;
    stage.close().await;
}
