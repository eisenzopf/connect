//! Directory: resolve, capabilities, binding, health, provider status, route, observations.
use super::*;

#[tokio::test(flavor = "multi_thread")]
#[ignore = "Explicit installed Chrome via CONNECT_GATE6_CHROME; the browser package must be built"]
async fn browser_sdk_directory_functions_match_http() {
    let stage = Stage::start().await;
    stage
        .group(
            "directory",
            &[
                "Client.resolve",
                "Client.capabilitiesOf",
                "Client.browserBinding",
                "Client.health",
                "Conversation.providerStatus",
                "Participant.route",
                "Session.observations",
            ],
            &["resolve", "session_get", "session.observation", "provider_status", "health", "availability_get", "send"],
            // Rights of the owner's and the peer's signed connections beyond the
            // fixture's own; the narrow sign-in never gets them.
            json!({"control": ["session.invite"]}),
        )
        .await;
    stage.close().await;
}
