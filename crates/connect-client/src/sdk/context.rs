//! What a Conversation's context held and delivered, over the application
//! HTTP operations. One request for one call; a page is one call.
use super::*;
use connect_protocol::{
    ContextDeliveryPage, ContextView, Operation as ApplicationCommand, Outcome,
};

/// One page of context deliveries, newest first, before an earlier cursor.
#[derive(Clone, Debug, Default)]
pub struct ContextDeliveries {
    pub before: Option<String>,
    pub limit: u32,
}

impl Conversation {
    pub async fn context_deliveries(
        &self,
        input: ContextDeliveries,
        options: RequestOptions,
    ) -> Result<ContextDeliveryPage> {
        let operation = ApplicationCommand::ContextDeliveries {
            conversation_id: self.id().as_str().into(),
            before: input.before,
            limit: input.limit,
        };
        self.client()
            .application_read(operation, options, |outcome| match outcome {
                Outcome::ContextDeliveries(value) => Some(value),
                _ => None,
            })
            .await
    }
    pub async fn context_view(&self, limit: u32, options: RequestOptions) -> Result<ContextView> {
        let operation = ApplicationCommand::ContextView {
            conversation_id: self.id().as_str().into(),
            limit,
        };
        self.client()
            .application_read(operation, options, |outcome| match outcome {
                Outcome::ContextView(value) => Some(value),
                _ => None,
            })
            .await
    }
}
