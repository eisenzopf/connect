//! Typed transport, uncertainty, authentication and application failures.
use connect_protocol::Error;
#[derive(Debug, thiserror::Error)]
pub enum ClientError {
    #[error("Client configuration or trust material is invalid")]
    Configuration,
    #[error("Native transport disconnected or failed TLS verification")]
    Transport,
    #[error("Native media queue is full; this datagram was not submitted")]
    MediaBackpressure,
    #[error("The remote media leg ended")]
    MediaEnded,
    #[error("Request deadline expired; acceptance is unknown; preserve the logical request ID")]
    Timeout,
    #[error("Operation cancelled; acceptance may be unknown; preserve the logical request ID")]
    Cancelled,
    #[error("Server rejected authentication or the required profile")]
    Authentication,
    #[error("Server response violates the negotiated contract")]
    Protocol,
    /// An authorized canonical Session end update without a completed
    /// Session. Inspect the exact state and record before reconciliation.
    #[error("Session end reported {:?}. Preserve the original operation ID.", .0.state)]
    SessionEnd(Box<crate::canonical::payloads::OperationUpdated>),
    #[error(transparent)]
    Application(#[from] Error),
}
pub type Result<T> = std::result::Result<T, ClientError>;
