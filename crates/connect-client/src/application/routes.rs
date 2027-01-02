//! One request to a named route of the application listener, answered with
//! the status and the raw body. The caller decodes; nothing is repeated.
use super::ApplicationClient;
use crate::Result;
use tokio_util::sync::CancellationToken;

impl ApplicationClient {
    pub(crate) async fn route(
        &self,
        method: reqwest::Method,
        path: &'static str,
        body: Vec<u8>,
        cancellation: CancellationToken,
    ) -> Result<(u16, Vec<u8>)> {
        self.transact_method(
            method,
            path,
            body,
            0,
            cancellation,
            65_536,
            |status, bytes| Ok((status.as_u16(), bytes.to_vec())),
        )
        .await
    }
}
