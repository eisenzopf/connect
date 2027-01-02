//! Provider calls and phone legs of a Conversation, over the application
//! HTTP operations: their status, and the release of one that another copy
//! of the installation accepted. One request for one call.
use super::*;
use connect_protocol::{
    transitions::CopiedCallRelease, Call, Operation as ApplicationCommand, Outcome, SipLeg,
};

fn call(outcome: Outcome) -> Option<Call> {
    match outcome {
        Outcome::Call(value) => Some(value),
        _ => None,
    }
}
fn leg(outcome: Outcome) -> Option<SipLeg> {
    match outcome {
        Outcome::SipLeg(value) => Some(value),
        _ => None,
    }
}

impl Conversation {
    pub async fn call_status(&self, call_id: &str, options: RequestOptions) -> Result<Call> {
        let operation = ApplicationCommand::CallStatus {
            conversation_id: self.id().as_str().into(),
            call_id: call_id.into(),
        };
        self.client()
            .application_read(operation, options, call)
            .await
    }
    /// `Operation::release_lost_call` is another thing: the canonical reconcile.
    pub async fn release_call(
        &self,
        call_id: &str,
        release: CopiedCallRelease,
        options: MutationOptions,
    ) -> Result<Call> {
        let conversation_id = self.id().as_str().into();
        self.client()
            .application_change(
                options,
                |request_id| ApplicationCommand::CallRelease {
                    request_id,
                    conversation_id,
                    call_id: call_id.into(),
                    release,
                },
                call,
            )
            .await
    }
    pub async fn phone_leg_status(
        &self,
        sip_leg_id: &str,
        options: RequestOptions,
    ) -> Result<SipLeg> {
        let operation = ApplicationCommand::SipStatus {
            conversation_id: self.id().as_str().into(),
            sip_leg_id: sip_leg_id.into(),
        };
        self.client()
            .application_read(operation, options, leg)
            .await
    }
    pub async fn release_phone_leg(
        &self,
        sip_leg_id: &str,
        release: CopiedCallRelease,
        options: MutationOptions,
    ) -> Result<SipLeg> {
        let conversation_id = self.id().as_str().into();
        self.client()
            .application_change(
                options,
                |request_id| ApplicationCommand::SipRelease {
                    request_id,
                    conversation_id,
                    sip_leg_id: sip_leg_id.into(),
                    release,
                },
                leg,
            )
            .await
    }
}
