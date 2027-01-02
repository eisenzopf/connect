//! The caller's inbox over the application HTTP operations. One request for
//! one call: the server holds the wait, nothing here loops. Save the cursor
//! only after the returned events are handled.
use super::*;
use connect_protocol::{Operation as ApplicationCommand, Outcome};

/// The longest wait one read may ask the server to hold.
const MAX_WAIT_MS: u32 = 5_000;

#[derive(Clone, Debug, Default)]
pub struct ReadInbox {
    pub cursor: Option<String>,
    pub limit: u32,
    /// 0 to 5000, and below the timeout of the call's options.
    pub wait_ms: u32,
}
pub use crate::InboxPage;

impl Client {
    pub async fn read_inbox(&self, input: ReadInbox, options: RequestOptions) -> Result<InboxPage> {
        if input.wait_ms > MAX_WAIT_MS
            || std::time::Duration::from_millis(input.wait_ms.into()) >= options.timeout
        {
            return Err(application_calls::invalid_read());
        }
        let operation = ApplicationCommand::Inbox {
            cursor: input.cursor,
            limit: input.limit,
            wait_ms: input.wait_ms,
        };
        self.application_read(operation, options, |outcome| match outcome {
            Outcome::Inbox { events, cursor } => Some(InboxPage { events, cursor }),
            _ => None,
        })
        .await
    }
}
