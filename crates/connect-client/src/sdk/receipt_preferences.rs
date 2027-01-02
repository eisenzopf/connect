//! Delivery reports and a participant's receipt preferences, over the
//! application HTTP operations. One request for one call.
use super::*;
use connect_protocol::{
    receipts::{ClientReceiptState, ReceiptAcknowledgement, ReceiptPreferences},
    Operation as ApplicationCommand, Outcome,
};

/// Whether the caller lets others see that a message was delivered or read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SetReceiptPreferences {
    pub delivery: bool,
    pub read: bool,
}

fn preferences(outcome: Outcome) -> Option<ReceiptPreferences> {
    match outcome {
        Outcome::ReceiptPreferences(value) => Some(value),
        _ => None,
    }
}

impl Conversation {
    /// Report that the caller's device received the message.
    pub async fn report_delivered(
        &self,
        message_id: MessageId,
        options: MutationOptions,
    ) -> Result<ReceiptAcknowledgement> {
        let conversation_id = self.id().as_str().into();
        self.client()
            .application_change(
                options,
                |request_id| ApplicationCommand::MessageReceipt {
                    request_id,
                    conversation_id,
                    message_id: message_id.into(),
                    state: ClientReceiptState::Delivered,
                },
                |outcome| match outcome {
                    Outcome::ReceiptAcknowledged(value) => Some(value),
                    _ => None,
                },
            )
            .await
    }
    pub async fn receipt_preferences(&self, options: RequestOptions) -> Result<ReceiptPreferences> {
        let operation = ApplicationCommand::ReceiptPreferencesGet {
            conversation_id: self.id().as_str().into(),
        };
        self.client()
            .application_read(operation, options, preferences)
            .await
    }
    pub async fn set_receipt_preferences(
        &self,
        input: SetReceiptPreferences,
        options: MutationOptions,
    ) -> Result<ReceiptPreferences> {
        let conversation_id = self.id().as_str().into();
        self.client()
            .application_change(
                options,
                |request_id| ApplicationCommand::ReceiptPreferencesSet {
                    request_id,
                    conversation_id,
                    delivery: input.delivery,
                    read: input.read,
                },
                preferences,
            )
            .await
    }
}
