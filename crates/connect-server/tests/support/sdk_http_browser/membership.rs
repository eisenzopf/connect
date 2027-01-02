//! Membership: who is in a Conversation, invitations and their answers,
//! leaving, and sharing earlier history with a person who joined later.
use super::*;

#[tokio::test(flavor = "multi_thread")]
#[ignore = "Explicit installed Chrome via CONNECT_GATE6_CHROME; the browser package must be built"]
async fn browser_sdk_membership_functions_match_http() {
    let stage = Stage::start().await;
    stage
        .group(
            "membership",
            &[
                "Conversation.membership.snapshot",
                "Conversation.membership.leave",
                "Conversation.membership.invite",
                "Client.membershipInvitations",
                "Conversation.membership.decline",
                "Conversation.membership.cancelInvitation",
                "Conversation.membership.join",
                "Conversation.membership.shareHistory",
                "Conversation.membership.revokeHistoryShare",
            ],
            // Reading who is in it, and the named rights of collaboration:
            // inviting and answering,
            // leaving, sharing history.
            &[
                "conversation.get",
                "conversation.participant.add",
                "conversation.participant.remove",
                "conversation.history.share",
            ],
            json!({}),
        )
        .await;
    stage.close().await;
}
