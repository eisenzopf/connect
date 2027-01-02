//! Invitations to a Conversation, joining, leaving and shared history, over
//! the application HTTP operations. One request for one call. Each change
//! names the Conversation revision it expects.
use super::*;
use connect_protocol::{
    membership::{
        ContentRef, InvitationPage, MembershipAction, MembershipOutcome, MembershipRequest,
        MembershipSnapshot,
    },
    Operation as ApplicationCommand, Outcome,
};

/// Whom to invite, as what, and until when the invitation stands.
#[derive(Clone, Debug)]
pub struct InviteMember {
    pub identity_id: IdentityId,
    pub kind: IdentityKind,
    pub role: String,
    pub expires_at: i64,
}
/// Earlier content to show to participants who joined later.
#[derive(Clone, Debug)]
pub struct ShareHistory {
    pub resources: Vec<ContentRef>,
    pub participants: Vec<ParticipantId>,
    pub provenance: String,
}
/// One page of the caller's own invitations to Conversations.
#[derive(Clone, Debug, Default)]
pub struct MembershipInvitations {
    pub after: Option<String>,
    pub limit: u32,
}

impl Conversation {
    async fn change_membership(
        &self,
        change: MembershipAction,
        expected_revision: ConversationRevision,
        options: MutationOptions,
    ) -> Result<MembershipOutcome> {
        let conversation_id = self.id().as_str().into();
        self.client()
            .application_change(
                options,
                |operation_id| ApplicationCommand::Membership {
                    request: MembershipRequest {
                        operation_id,
                        conversation_id,
                        expected_revision: expected_revision.get(),
                        change,
                    },
                },
                |outcome| match outcome {
                    Outcome::Membership(value) => Some(value),
                    _ => None,
                },
            )
            .await
    }
    pub async fn invite_member(
        &self,
        input: InviteMember,
        expected_revision: ConversationRevision,
        options: MutationOptions,
    ) -> Result<MembershipOutcome> {
        let change = MembershipAction::Invite {
            identity_id: input.identity_id.into(),
            kind: input.kind,
            role: input.role,
            expires_at: input.expires_at,
        };
        self.change_membership(change, expected_revision, options)
            .await
    }
    pub async fn join(
        &self,
        invitation_id: &str,
        expected_revision: ConversationRevision,
        options: MutationOptions,
    ) -> Result<MembershipOutcome> {
        let change = MembershipAction::Join {
            invitation_id: invitation_id.into(),
        };
        self.change_membership(change, expected_revision, options)
            .await
    }
    pub async fn decline_invitation(
        &self,
        invitation_id: &str,
        expected_revision: ConversationRevision,
        options: MutationOptions,
    ) -> Result<MembershipOutcome> {
        let change = MembershipAction::Decline {
            invitation_id: invitation_id.into(),
        };
        self.change_membership(change, expected_revision, options)
            .await
    }
    pub async fn cancel_member_invitation(
        &self,
        invitation_id: &str,
        expected_revision: ConversationRevision,
        options: MutationOptions,
    ) -> Result<MembershipOutcome> {
        let change = MembershipAction::CancelInvitation {
            invitation_id: invitation_id.into(),
        };
        self.change_membership(change, expected_revision, options)
            .await
    }
    pub async fn leave(
        &self,
        expected_revision: ConversationRevision,
        options: MutationOptions,
    ) -> Result<MembershipOutcome> {
        self.change_membership(MembershipAction::Leave {}, expected_revision, options)
            .await
    }
    pub async fn share_history(
        &self,
        input: ShareHistory,
        expected_revision: ConversationRevision,
        options: MutationOptions,
    ) -> Result<MembershipOutcome> {
        let change = MembershipAction::ShareHistory {
            resources: input.resources,
            participants: input.participants.into_iter().map(String::from).collect(),
            provenance: input.provenance,
        };
        self.change_membership(change, expected_revision, options)
            .await
    }
    pub async fn revoke_history_share(
        &self,
        sharing_id: &str,
        expected_revision: ConversationRevision,
        options: MutationOptions,
    ) -> Result<MembershipOutcome> {
        let change = MembershipAction::RevokeHistoryShare {
            sharing_id: sharing_id.into(),
        };
        self.change_membership(change, expected_revision, options)
            .await
    }
    pub async fn membership_snapshot(&self, options: RequestOptions) -> Result<MembershipSnapshot> {
        let operation = ApplicationCommand::MembershipSnapshot {
            conversation_id: self.id().as_str().into(),
        };
        self.client()
            .application_read(operation, options, |outcome| match outcome {
                Outcome::MembershipSnapshot(value) => Some(value),
                _ => None,
            })
            .await
    }
}
impl Client {
    /// The caller's invitations to Conversations, one page for one call.
    /// `Client::incoming_invitations` is another thing: live Session invitations.
    pub async fn membership_invitations(
        &self,
        input: MembershipInvitations,
        options: RequestOptions,
    ) -> Result<InvitationPage> {
        let operation = ApplicationCommand::MembershipInvitations {
            after: input.after,
            limit: input.limit,
        };
        self.application_read(operation, options, |outcome| match outcome {
            Outcome::MembershipInvitations(value) => Some(value),
            _ => None,
        })
        .await
    }
}
