//! Gate 6 public, owned SDK handles over the current signed canonical transport.
//!
//! This module is being implemented under G6-060. It never routes canonical
//! work through the retired generic operation facade. Persist original intent
//! and logical IDs before I/O; mutation awaiting returns an observable Operation.
//!
//! ```no_run
//! # async fn example(config: connect_client::canonical::CanonicalClientConfig,
//! # target: connect_client::sdk::IdentityId) -> connect_client::sdk::Result<()> {
//! use connect_client::sdk::{Client, ConversationPolicy, MutationOptions, RequestOptions};
//! use std::time::Duration;
//! let client=Client::connect(config,"tnt_default".parse()?).await?;
//! let wait=RequestOptions::new(Duration::from_secs(10))?;
//! // The application has durably saved this ID and complete original intent.
//! let operation=client.create_conversation(vec![target],ConversationPolicy::Persistent,
//!     MutationOptions {operation_id:"saved-create".parse()?,request:wait.clone(),extensions:None}).await?;
//! let saved=operation.reference_json(); // Persist before waiting for completion.
//! let room=operation.wait(wait.clone()).await?.value;
//! let current=room.refresh(wait.clone()).await?;
//! assert!(!current.closed);
//! // This is local reconstruction and a current-authorized read, never a replay.
//! let original=client.restore(saved,client.operation_kinds().conversation_create)?;
//! original.status(wait.clone()).await?;
//! client.close(wait).await?;
//! # Ok(()) }
//! ```
mod administration;
mod application_calls;
mod application_reads;
mod availability;
mod calls;
mod capabilities;
mod codec_reconciliation;
mod configuration;
mod connection_controls;
pub(crate) mod connection_updates;
mod connections;
mod consultations;
mod contacts;
mod context;
mod control;
mod conversation_commands;
mod conversation_list;
mod conversations;
mod data;
mod decisions;
mod directory;
mod error;
mod events;
mod files;
pub mod helper;
mod ids;
mod inbox;
mod invitations;
mod journal_recovery;
mod lifetime;
mod media;
mod memberships;
pub(crate) mod movements;
pub(crate) mod native_codec_negotiation;
pub(crate) mod native_negotiation;
mod operation;
mod operation_hints;
mod participants;
mod raw;
mod receipt_preferences;
mod receipts;
mod reconciliations;
mod records;
mod selections;
mod sessions;
mod snapshot;
mod streams;
mod task_access;
mod tasks;
pub(crate) mod video_feedback;
mod worker;
pub use crate::application::FileBytes;
pub use administration::{
    AdministrativeClient, ApproveEnrollment, DeleteRecord, GetIncomingContact,
    IssueScopedCredential, IssueUserDelegation, ListIncomingContacts, RedactRecord,
    RejectIncomingContact, ResolveIncomingContact, TrustedProvisioningCommand,
};
pub use availability::SetAvailability;
pub use capabilities::{features, Capabilities, CapabilitySnapshot, RuntimeRole, Transport};
pub use codec_reconciliation::{CodecReconciliationCounts, CodecReconciliationOutcome};
pub use configuration::ClientConfig;
pub use connect_protocol::conversations::ConversationPolicy;
pub use connect_protocol::provisioning::IdentityKind;
pub use connect_protocol::transitions::OperationState;
pub use connection_updates::{
    CodecObservation, ConnectionUpdate, ConnectionUpdateOutcome, ConnectionUpdateReceipt,
    GateAction, GateState, HoldDirection, StreamGateObservation,
};
pub use connections::{
    Connection, ConnectionSnapshot, Direction, NativeNegotiation, NegotiatedStream, OfferedStream,
};
pub use consultations::{
    ConsultInput, ConsultationResult, ConsultationReturnReceipt, Hold, TopologyChange,
};
pub use context::ContextDeliveries;
pub use conversation_commands::{
    CanonicalHistoryPage, ConversationCloseOptions, HistoryCursor, HistoryMessage,
    MessageHistoryQuery, ReceiptAcknowledgement,
};
pub use conversations::{
    Conversation, ConversationSnapshot, MessageAcceptance, ParticipantSnapshot,
};
pub use data::{DataAcceptance, DataAcceptanceBoundary, DataPayload, DataStats, ReceivedData};
pub use decisions::{CallCustody, CustodyRelease, DecisionReceipt, ReconcileOutcome};
pub use directory::{BrowserBindingScope, ProviderStatus, RouteParticipant, ServerHealth};
pub use error::{CanonicalProblem, Certainty, Error, ErrorKind, Result};
pub use events::{
    AudienceMember, Cursor, EventSnapshot, EventSource, EventStream, JournalEvent, SnapshotFact,
};
pub use files::BeginFile;
pub use ids::*;
pub use inbox::{InboxPage, ReadInbox};
pub use invitations::{IncomingInvitation, InvitationStream};
pub use media::MediaStats;
pub use memberships::{InviteMember, MembershipInvitations, ShareHistory};
pub use movements::{
    ConversationRolesNotApplied, HandoffCleanup, HandoffInput, HandoffResult, HandoffRole,
    HandoffRoleChange, HandoffRoleScope, MoveActivationState, MoveBindingObservation, MoveInput,
    MoveResult, MoveTarget, Outgoing, ReplacementVideo, ReplacementVideoStream,
};
pub use operation::{
    Completion, Operation, OperationKey, OperationKind, OperationKinds, OperationReference,
    OperationScope, OperationSnapshot,
};
pub use participants::Participant;
pub use raw::{RawCanonical, ValidatedEnvelope};
pub use receipt_preferences::SetReceiptPreferences;
pub use receipts::{DeliveryObservation, DeliveryState};
pub use reconciliations::{NativeReconciliation, NativeReconciliationPhase};
pub use records::{
    CanonicalRecord, CanonicalRecordSelector, RecordBytes, RecordingDelivery, RecordingReference,
};
pub use selections::{StreamSelectionReceipt, StreamSelector};
use serde_json::Value;
pub use sessions::{
    Medium, Session, SessionDecision, SessionMedium, SessionSnapshot, SessionUpdate,
};
use std::{sync::Arc, time::Duration};
pub use task_access::{IssueTaskAccess, RevokeTaskAccess};
pub use streams::{
    LocalMediaSubmission, MediaFormat, MediaOwnership, MediaPacket, RtpHeader, RtpPacket,
    SenderClockReport, SourceClock, Stream, StreamSnapshot,
};
pub use tokio_util::sync::CancellationToken;
pub use video_feedback::{epochs::VideoReceiveEpoch, NativeVideoFeedback, VideoKeyframeRequest};
#[cfg(feature = "test-support")]
pub use worker::ReconciliationAnswerProbe;
#[derive(Clone)]
pub struct RequestOptions {
    pub timeout: Duration,
    pub signal: CancellationToken,
}
impl RequestOptions {
    pub fn new(timeout: Duration) -> Result<Self> {
        let value = Self {
            timeout,
            signal: CancellationToken::new(),
        };
        value.validate()?;
        Ok(value)
    }
    fn validate(&self) -> Result<()> {
        if self.timeout.is_zero() || self.timeout > Duration::from_secs(60) {
            Err(Error::local(ErrorKind::Configuration))
        } else {
            Ok(())
        }
    }
}
#[derive(Clone)]
pub struct MutationOptions {
    pub operation_id: OperationId,
    pub request: RequestOptions,
    pub extensions: Option<std::collections::BTreeMap<String, Value>>,
}
#[derive(Clone)]
pub struct Client {
    shared: Arc<worker::Shared>,
    tenant_id: TenantId,
    native_video_feedback: bool,
    application: Option<Arc<application_reads::OwnedReads>>,
}
impl Client {
    pub async fn connect(
        config: crate::canonical::CanonicalClientConfig,
        tenant_id: TenantId,
    ) -> Result<Self> {
        let peer = crate::canonical::CanonicalClient::open(config)
            .await
            .map_err(|e| Error::transport(e, None))?;
        Self::from_authenticated_peer(peer, tenant_id)
    }
    /// Transfer ownership of a configured, already authenticated public peer.
    pub fn from_authenticated_peer(
        peer: crate::canonical::CanonicalClient,
        tenant_id: TenantId,
    ) -> Result<Self> {
        Ok(Self {
            shared: worker::Shared::start(peer)?,
            tenant_id,
            native_video_feedback: false,
            application: None,
        })
    }
    pub fn conversation_by_id(&self, id: ConversationId) -> Conversation {
        Conversation::new(self.clone(), id)
    }
    pub fn media_stats(&self) -> Result<MediaStats> {
        self.shared.media_stats()
    }
    pub fn operation_kinds(&self) -> OperationKinds {
        OperationKinds::new()
    }
    pub fn restore<T>(&self, saved: Value, kind: OperationKind<T>) -> Result<Operation<T>> {
        Operation::restore(self.clone(), saved, kind)
    }
    pub fn recover<T>(&self, reference: OperationReference<T>) -> Operation<T> {
        Operation::new(self.clone(), reference)
    }
    pub async fn close(&self, options: RequestOptions) -> Result<()> {
        options.validate()?;
        if let Some(application) = &self.application {
            let (application, native) = tokio::join!(
                application.close(options.clone()),
                self.shared.close(options)
            );
            application?;
            native
        } else {
            self.shared.close(options).await
        }
    }
    async fn request(
        &self,
        kind: &str,
        payload: Value,
        scope: crate::canonical::CommandScope,
        key: Option<&OperationKey>,
        options: RequestOptions,
    ) -> Result<crate::canonical::ReplyBatch> {
        let batch = self
            .shared
            .request(kind, payload, scope, key, options)
            .await?;
        check_batch(&batch, key)?;
        Ok(batch)
    }
}
/// The SDK kind and certainty of a terminal public problem: by reason first,
/// then status, the same in every SDK. Every SDK tests this against
/// `contracts/fixtures/problem-status-kinds.json`. A keyless request is a
/// read (raw requests refuse a keyless mutation), so it is read-only.
fn problem_error(problem: CanonicalProblem, key: Option<&OperationKey>) -> Error {
    Error {
        kind: match (problem.reason.as_str(), problem.code) {
            (_, 401 | 403) => ErrorKind::Authentication,
            ("resync_required", _) => ErrorKind::ResyncRequired,
            ("operation_gone", _) => ErrorKind::ReceiptUnavailable,
            (_, 409) => ErrorKind::Conflict,
            (_, 488 | 501) => ErrorKind::Unsupported,
            (_, 400 | 413) => ErrorKind::Validation,
            (_, 504) => ErrorKind::Deadline,
            _ => ErrorKind::Application,
        },
        certainty: match key {
            None => Certainty::ReadOnly,
            // The server cannot tell whether the effect happened.
            Some(_)
                if (problem.code >= 500 && problem.code != 501)
                    || problem.reason == "reconciliation_required" =>
            {
                Certainty::Uncertain
            }
            Some(_) => Certainty::Refused,
        },
        operation: key.cloned(),
        problem: Some(problem),
        observation: None,
    }
}

#[cfg(test)]
mod problem_vectors {
    use super::*;

    #[test]
    fn problem_statuses_map_to_the_shared_kind_and_certainty_table() {
        let table: serde_json::Value = serde_json::from_str(include_str!(
            "../../../contracts/fixtures/problem-status-kinds.json"
        ))
        .unwrap();
        let key = OperationKey {
            operation_id: "original".parse().unwrap(),
            command: "message.send".into(),
            scope: Default::default(),
        };
        let rows = table["rows"].as_array().unwrap();
        assert!(rows.len() >= 10);
        for row in rows {
            let problem = CanonicalProblem {
                code: row["code"].as_u64().unwrap(),
                category: row["category"].as_str().unwrap().into(),
                reason: row["reason"].as_str().unwrap().into(),
            };
            let keyed = helper::error_json(&problem_error(problem.clone(), Some(&key)));
            assert_eq!(keyed["kind"], row["kind"], "{row}");
            assert_eq!(keyed["certainty"], row["keyed"], "{row}");
            let read = helper::error_json(&problem_error(problem.clone(), None));
            assert_eq!(read["kind"], row["kind"], "{row}");
            assert_eq!(read["certainty"], row["unkeyed"], "{row}");
            // The low-level client keeps the server's reason, and the
            // administrative map decides the same way.
            let remote =
                crate::canonical::remote_problem(problem.code, &problem.category, &problem.reason);
            let admin = administration::application_error(remote, Some(&key));
            assert_eq!(
                admin.problem.as_ref().map(|p| &p.reason),
                Some(&problem.reason),
                "{row}"
            );
            let admin = helper::error_json(&admin);
            assert_eq!(admin["kind"], row["kind"], "{row}");
            assert_eq!(admin["certainty"], row["keyed"], "{row}");
        }
    }
}

fn check_batch(batch: &crate::canonical::ReplyBatch, key: Option<&OperationKey>) -> Result<()> {
    use crate::canonical::Payload;
    match batch.frames.last().map(|e| e.payload()) {
        Some(Payload::Ack(_)) => Ok(()),
        Some(Payload::Error(p)) => Err(problem_error(
            CanonicalProblem {
                code: p.code,
                category: p.category.clone(),
                reason: p.reason.clone(),
            },
            key,
        )),
        Some(Payload::IdentityStepUpRequest(_)) => Err(Error {
            kind: ErrorKind::Authentication,
            certainty: if key.is_some() {
                Certainty::Uncertain
            } else {
                Certainty::ReadOnly
            },
            operation: key.cloned(),
            problem: None,
            observation: None,
        }),
        _ => Err(Error::request(ErrorKind::Protocol, key, key.is_some())),
    }
}
