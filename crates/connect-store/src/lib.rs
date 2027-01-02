//! SQLite owns the durable journal, original operations, and recovery. An enrolled
//! native Session owns its live handoff state in Rust.
#[cfg(test)]
mod append_budget;
mod artifact_links;
#[cfg(test)]
mod crash_boundary;
mod identity_durable_keys;
pub use identity_durable_keys::IdentityDurableKeys;
mod artifacts;
mod availability;
mod connector_observations;
mod connector_registry;
mod contacts;
mod context;
mod copied_calls;
mod discovery;
mod endpoint_runtime;
mod participant_routes;
mod provider_account;
pub use discovery::{BrowserRoute, DiscoveryRuntime};
pub use endpoint_runtime::{
    AssistantEndpointHost, EndpointObservation, EndpointProfile, EndpointRuntime,
    ObservationSource, ENDPOINT_OBSERVATION_LEASE, ENDPOINT_OBSERVATION_LIMIT,
};
pub use participant_routes::SelectedEndpointBinding;
mod audience;
mod canonical_control;
mod conversation_control;
pub use conversation_control::{IdleAdmission, IdleDecision};
mod conversation_queries;
mod conversations;
mod cursor;
mod events;
mod external_effects;
pub use events::admission::ReadRefusal;
pub use events::{RuntimePublication, SessionObservationActivity, SessionObservationSource};
mod credential_issuance;
mod enrollment;
pub use enrollment::{EnrollmentCredentialBinding, OwnedEnrollment};
mod identity;
pub use credential_issuance::IssuedScopedCredential;
mod database;
mod ephemeral_journal;
pub use ephemeral_journal::EphemeralJournal;
mod installation_ownership;
mod media_authorization;
#[cfg(feature = "test-support")]
pub mod native_handoff_pilot_for_test;
pub use installation_ownership::{
    InstallationOwnership, NativeRecoveryWait, NativeWorkCursor, OfflineInstallation,
    ProviderWorkerOwnership, RuntimeRetirementSignal,
};
pub use media_authorization::OwnedWatcher as MediaAuthorizationWatcher;
#[cfg(any(test, feature = "test-support"))]
pub mod changed_rows;
mod media_end;
mod membership;
mod messages;
#[cfg(any(test, feature = "test-support"))]
pub mod native_prepared_begin_observation_for_test;
mod operational;
mod operations;
pub mod session_signal;
mod transitions;
pub use transitions::consultation_owner::{
    ConsultationCommand, ConsultationOwner, ConsultationRecord, ConsultationTurn,
};
pub use transitions::private_execution::sip::custody::refusal as lost_call_refusal;
pub use transitions::provider_sessions::{
    ProviderIncomingVoiceResolution, ProviderIncomingVoiceResolutionCapture,
    ProviderIncomingVoiceResolutionPreparation, ProviderIncomingVoiceResolutionResult,
    ProviderRoleChange, ProviderSessionVoiceAction, ProviderSessionVoiceCapture,
    ProviderSessionVoiceDispatch, ProviderSessionVoiceOrigin, ProviderSessionVoicePolicy,
    ProviderSessionVoiceView, ProviderSessionVoiceWorker, ProviderVoiceImport,
    ProviderVoiceIngressPolicy, ProviderVoiceReach, ProviderVoiceScan, ProviderVoiceScanCapture,
    PROVIDER_VOICE_LAG_MS, PROVIDER_VOICE_LOOK_BACK_MS, PROVIDER_VOICE_SAVE_SPAN_MS,
};
pub use transitions::{
    CleanupSettlement, ConsultationEndApplied, ConsultationEndAttempt, EvidenceSource,
    InitialTelephoneAnswerCapture, InitialTelephoneAnswerRecorded, InitialTelephoneAttempt,
    InitialTelephoneMediaOrigin, InitialTelephoneMediaRead, InitialTelephoneNativeRead,
    InitialTelephoneNativeSignalRead, InitialTelephoneOrigin, InitialTelephoneParent,
    InitialTelephonePolicy, InitialTelephoneRead, InitialTelephoneReadyObservation,
    InitialTelephoneRuntimeObservation, InitialTelephoneSignalDirection,
    InitialTelephoneSignalRead, InitialTelephoneSignaling, InitialTelephoneSource,
    InstalledAudienceRead, InstalledTelephone, InstalledTelephoneOrigin, NativeConsultationApplied,
    NativeConsultationAttempt, NativeConsultationLease, NativeConsultationOrigin,
    NativeConsultationPreparation, NativeConsultationReturnApplied,
    NativeConsultationReturnAttempt, NativeConsultationReturnLease, NativeConsultationReturnOrigin,
    NativeConsultationReturnPreparation, NativeConsultationTarget,
    NativeDataSubscriptionObservation, NativeDataSubscriptionScope, NativeDtmfBatch,
    NativeDtmfGatewayRead, NativeDtmfGatewayRecipient, NativeDtmfGatewayTarget, NativeDtmfRead,
    NativeDtmfRecipient, NativeDtmfTarget, NativeHandoffAdmission, NativeHandoffApplied,
    NativeHandoffAttempt, NativeHandoffContext, NativeHandoffLease, NativeHandoffOrigin,
    NativeIceRestart, NativeOfferLease, NativeOfferObservation, NativeOfferPreflightRefusal,
    NativeOfferPreflightRefusalPlan, NativeOfferRecoveryObservation, NativeOfferRuntimeObservation,
    NativeReadyObservation, NativeReplacementAllocated, NativeReplacementAllocationAttempt,
    NativeReplacementAllocationRead, NativeReplacementAllocationUncertain,
    NativeReplacementAudienceCapture, NativeReplacementCandidate,
    NativeReplacementCandidateRetirement, NativeReplacementCommitAdmission,
    NativeReplacementCommitAttempt, NativeReplacementCommitNotSubmitted,
    NativeReplacementCommitPreparation, NativeReplacementCommitUncertain,
    NativeReplacementCommitted, NativeReplacementContext, NativeReplacementMediaAttempt,
    NativeReplacementMediaCapture, NativeReplacementMediaOrigin, NativeReplacementMediaPhase,
    NativeReplacementMediaRead, NativeReplacementOrigin, NativeReplacementPreparationAttempt,
    NativeReplacementPreparationLease, NativeReplacementPrepared,
    NativeReplacementPublicVideoBridgeExpected, NativeReplacementPublicVideoBridgeGuard,
    NativeReplacementPublicVideoBridgeMetadata, NativeReplacementPublicVideoBridgeObservation,
    NativeReplacementPublicVideoBridgeStage, NativeReplacementPublicVideoClosedExpected,
    NativeReplacementPublicVideoClosedGuard, NativeReplacementPublicVideoClosedObservation,
    NativeReplacementPublicVideoExpected, NativeReplacementPublicVideoNativeBinding,
    NativeReplacementPublicVideoPublication, NativeReplacementPublicVideoReservation,
    NativeReplacementPublicVideoRuntimeGuard, NativeReplacementPublicVideoRuntimeMetadata,
    NativeReplacementPublicVideoRuntimeObservation, NativeReplacementPublicVideoStage,
    NativeReplacementSceneRead, NativeReplacementStartAttempt, NativeReplacementStartOrigin,
    NativeReplacementStartRead, NativeReplacementStartUncertain, NativeReplacementStarted,
    NativeReplacementUnpublishedRead, NativeStreamCommitted, NativeStreamLease,
    NativeStreamNoEffect, PrivateInitialTelephonePhase, PrivateInitialTelephoneRuntimeObservation,
    PublicVideoOperationSnapshot, ReceivedDtmfBatch, ReceivedDtmfPreparation, ReceivedDtmfRead,
    ReceivedDtmfTarget, ReplacementConfirmation, ReplacementPreparationRequest,
    RuntimeConsultationJoin, SipNativeSignalRead, SipSignalOrigin, SipSignalRead,
    TelephoneAudioResources, TelephoneConnectionRuntimeObservation, TelephoneConnectionSnapshot,
    TelephoneMediaOrigin, TelephoneMediaRead, TelephoneNativeMediaRead, TelephoneNativeSignalRead,
    TelephoneProgrammeCut, TelephoneProgrammeEpoch, TelephoneProgrammeLease,
    TelephoneProgrammePeer, TelephoneProgrammePreparation, TelephoneReplacementAllocated,
    TelephoneReplacementAttempt, TelephoneReplacementAudienceCapture,
    TelephoneReplacementCommitAttempt, TelephoneReplacementCommitPreparation,
    TelephoneReplacementCommitUncertain, TelephoneReplacementCommitted,
    TelephoneReplacementMediaOrigin, TelephoneReplacementMediaRead, TelephoneReplacementPhase,
    TelephoneReplacementPhaseAttempt, TelephoneReplacementPhaseCapture, TelephoneReplacementPolicy,
    TelephoneReplacementRead, TelephoneReplacementResourcesAttempt,
    TelephoneReplacementResourcesCapture, TelephoneReplacementSceneRead,
    TelephoneReplacementSubmitted, TelephoneReplacementUncertain, TelephoneReplacementWriteRead,
    TelephoneSignalDirection, TelephoneSignalRead, TransitionLease,
};
mod authority_admission;
mod authority_facts;
mod authority_fences;
mod authority_writer_boundary;
mod packet_observation;
pub use packet_observation::PacketObserverScope;
mod peer_authority;
mod protected_sdp;
pub use peer_authority::credential_witness::OperationDelivery;
mod peer_credentials;
#[cfg(feature = "test-support")]
pub use peer_authority::read_wait::PeerReadWaitProbe;
mod session_admission;
pub use session_admission::{
    RuntimeSessionAdmission, RuntimeSessionDirectory, RuntimeSessionIntervals,
    RuntimeSessionMember, RuntimeSessionProvisioning,
};
mod session_observation;
mod user_delegation;
pub use authority_fences::{
    AuthorityGuardSet, AuthorityMode, AuthorityScope, AuthorityWait, CancelAuthorityWait,
};
pub use peer_authority::{
    AnsweredOffer, ControlSlot, NativeSessionOwner, NativeSessionReservation, PreparedControl,
    RuntimeCandidate, RuntimeCodecTarget, SessionLifetime, SessionOfferLease,
};
pub use peer_authority::{
    AssistantContextFailure, AssistantProviderApplied, AssistantProviderAttempt,
    AssistantProviderClosed, AssistantProviderContext, AssistantProviderCreated,
    AssistantProviderEnd, AssistantProviderExport, AssistantProviderInitialization,
    AssistantProviderMediaRoute, AssistantProviderRead, AssistantProviderRejected,
    AssistantProviderTiming, AssistantProviderUpdate, AssistantProviderUpdateApplied,
    AssistantProviderUpdateExport, AssistantProviderUpdateRejected, AssistantProviderUpdateStatus,
    ConsultationMediaOrigin, EstablishedRtpFootprint, EstablishedRtpFormat, HandoffSilenceEpoch,
    NativeAssistantContextRead, NativeCommittedSuccessorProjection, NativeConnectionFlowFact,
    NativeConnectionFlowObservation, NativeConnectionLifetimeSnapshot,
    NativeConnectionLifetimeStamp, NativeConsultationRead, NativeConsultationSelection,
    NativeCredentialRefreshApplied, NativeCredentialRefreshAttempt, NativeCredentialRefreshPlan,
    NativeCredentialRefreshTarget, NativeDataProjection, NativeDataRead, NativeDataWriter,
    NativeEstablishedMedia, NativeEstablishedMediaFacts, NativeEstablishedReplacementPermit,
    NativeEstablishedRouteRequest, NativeHandoffRead, NativeHandoffSelection, NativeIceOrigin,
    NativeMediaOrigin, NativeMediaRead, NativeMediaSnapshot, NativeMediaSnapshotEpoch,
    NativeMediaSnapshotStamp, NativePrivateConsultationSeal, NativePrivateReplacement,
    NativeReconciliationRead, NativeReplacementActivation, NativeReplacementInstallationGuard,
    NativeReplacementInstallationObservation, NativeReplacementPacketProjection,
    NativeReplacementPreparationRead, NativeReplacementSelection, NativeReplacementSourceOrigin,
    NativeReplacementSourceRead, NativeReturnRead, NativeReturnSelection, NativeSessionCodecRead,
    NativeSignalRead, NativeStreamProjection, NativeVideoRestoreRead, OfferAudience,
    PeerAuthorityGuard, PeerAuthorityRequest, PeerCommand, PeerConnectionProjection,
    PeerConversationCommand, PeerDataCommand, PeerDeviceClaim, PeerOperationClaim,
    PeerReadReceiptCommand, PeerSessionProjection, PeerSubscriptionCommand, PeerSubscriptionRead,
    PeerSubscriptionSource, PendingOfferActivation, PreparedOffer, PublicAudienceClosed,
    SessionRoleMediaRead, SipAudienceOrigin, SipAudienceRead,
};
mod control_origin;
pub use control_origin::{ControlBinding, ControlOrigin};
pub use peer_authority::{
    MoveOrigin, RetainedOrigin, RuntimeConnectionCommand, RuntimeController,
    RuntimeControllerMembership, RuntimeCredentialWitness, RuntimeEndRecord, RuntimeOffer,
    RuntimeOperationGuard, RuntimeReplacement, RuntimeSessionWitness, RuntimeTarget,
};
pub use user_delegation::{IssuedUserDelegation, UserAuthorization};
mod private_provider;
mod provider_chat_context;
mod provider_context;
pub use private_provider::{
    PrivateProviderApplied, PrivateProviderAttempt, PrivateProviderContext, PrivateProviderCreated,
    PrivateProviderExport, PrivateProviderMediaRead, PrivateProviderMediaRoute,
    PrivateProviderRead,
};
mod provider_dispatch;
mod provider_reconciliation;
pub use provider_reconciliation::ProviderReconciliation;
mod incoming_contacts;
pub use incoming_contacts::SmsObservation;
mod provider_message_endpoints;
mod providers;
pub use provider_message_endpoints::ProviderMessageEndpoint;
mod endpoint_directory;
mod provisioning;
pub mod ringing;
mod runtime_membership;
pub use endpoint_directory::{EndpointDirectory, VerifiedEndpoint};
pub use runtime_membership::{
    AssistantGroup, AssistantJoin, CancelledConsultation, ConfirmedControl, ConfirmedHandoff,
    ConfirmedTopology, MovementPublication, Reading, RuntimeCodecPolicy, RuntimeInvitation,
    RuntimeRoster, RuntimeRosterMember, RuntimeTelephoneRole, SessionSources,
};
pub use session_control::ending::RuntimeSessionEnd;
#[cfg(feature = "test-support")]
pub mod provisioning_fixture;
pub use peer_credentials::{CredentialMetadata, PeerSigningKey};
mod recipient_receipts;
mod sms_eligibility;
pub use sms_eligibility::{
    control_kind as sms_control_kind, SmsGrant, SmsGrantSnapshot, SMS_LEASE_SECONDS,
};
mod assistant_lifecycle;
mod connection_control;
pub mod records;
mod recovery;
mod runtime_epoch;
mod runtime_sql_indexes;
mod session_control;
mod session_lifecycle;
mod session_media;
pub use session_media::{
    RuntimeConversationClose, RuntimeReplacementAdmission, RuntimeSessionMedia,
    RuntimeSessionStatus, RuntimeTelephoneFlow, RuntimeTelephoneRights,
};
mod session_participant_lifecycle;
mod session_reconnect;
pub use session_reconnect::Reconnect;
mod journal_append;
mod runtime_journal;
mod session_terminal_lifecycle;
#[cfg(test)]
pub(crate) use runtime_journal::{
    append_runtime_journal_in, conversation_id_in, register_runtime_journal_writer,
};
pub use runtime_journal::{runtime_transition_journal, RuntimeJournalEntry, RuntimeJournalUnit};
mod session_routes;
mod sessions;
mod sip_legs;
mod startup_authority;
mod tasks;
mod voice;
pub use providers::{event_digest as provider_event_digest, ProviderJob, Route};
pub use voice::{
    CapturedVoiceResult, InboundCall, VoiceAction, VoiceDispatch, VoiceIngress, VoiceJob,
    VoiceRoute,
};

use connect_protocol::{Error, Limits, Result};
use database::Database;
use rand::RngCore;
use rusqlite::{Connection, OpenFlags};
use sha2::{Digest, Sha256};
use std::{
    path::{Path, PathBuf},
    sync::Mutex,
    time::Duration,
};

pub use authority_writer_boundary::history_retention::RuntimeHistoryCursor;
pub use authority_writer_boundary::{OperationStateChange, StoreChange, StoreChangeSignal};
pub use connection_control::sip_consultation::SipConsultationReservation;
pub use identity::{Actor, IssuedCredential, RuntimeHttpCredential, Scope};
#[cfg(feature = "test-support")]
pub use recovery::schema_fixture::SchemaStep;
pub use recovery::{Snapshot, SnapshotBlob};
pub use sessions::{
    IncomingCallName, MediaBindingLifetime, MediaProjectionLifetime, RoutedInboundSession,
    RuntimeRoutedAdmission, VapiSessionRoute,
};
pub use sip_legs::{SipConnectionEnd, SipLegAction, SipLegJob};
pub use tasks::{
    IssuedTaskGrant, NativeTaskAuthority, RuntimeTaskSession, TaskCreateDefaults, TaskInvocation,
    TaskObservationBinding, VapiSessionContext,
};
mod cached_sql;
pub(crate) mod native_stream_projection;
mod release_wait;
mod wake;
pub use release_wait::{ReleaseScope, Scoped, StoreRelease, StoreReleaseWait};
pub const SCHEMA_VERSION: u32 = 165;
/// Why work that another copy of this state accepted is refused here.
pub(crate) const RESTORED_COPY: &str = "restored-copy";
/// After a takeover, how long a provider read that found a call of another copy
/// live allows one end of it.
const LIVE_READ: std::time::Duration = std::time::Duration::from_secs(10);
/// The provider read must start after the end was asked for.
pub(crate) fn proves_live(read: std::time::Instant, asked: std::time::Instant) -> bool {
    read >= asked && read.elapsed() < LIVE_READ
}
const STARTUP_BLOB_CLEANUP_LIMIT: usize = 100;
// Compiled operation/source SQL only; never a row, transaction or grant cache.
// One connection.offer runs ~190 statements; a cache smaller than one command's
// working set recompiles them (and every trigger program they fire) per call.
const OPERATION_SQL_CACHE_CAPACITY: usize = 256;

mod session_gateways;
pub use session_gateways::InitialTelephoneGateways;

#[cfg(feature = "test-support")]
mod packet_policy_probe;
#[cfg(feature = "test-support")]
mod saved_hold;

pub struct Store {
    #[cfg(feature = "test-support")]
    packet_probe: std::sync::Arc<packet_policy_probe::Probe>,
    #[cfg(feature = "test-support")]
    saved_hold: saved_hold::Hold,
    #[cfg(feature = "test-support")]
    peer_read_waits: std::sync::Arc<peer_authority::read_wait::Registry>,
    initial_telephone_gateways: Mutex<std::sync::Weak<InitialTelephoneGateways>>,
    session_ready_origins:
        Mutex<std::collections::BTreeMap<String, session_lifecycle::ReadyOrigin>>,
    // Original private SIP metadata only; never public readiness or an IO grant.
    private_initial_telephone_origins:
        Mutex<std::collections::BTreeMap<String, std::sync::Arc<InitialTelephoneMediaOrigin>>>,
    authority: std::sync::Arc<authority_fences::Manager>,
    media_authorization: std::sync::Arc<media_authorization::Registry>,
    runtime_ownership: installation_ownership::Binding,
    link_epoch: String,
    events: events::Runtime,
    transition_runtime: String,
    runtime_epoch: String,
    recover_foreign_runtime: bool,
    connectors: connector_registry::Registry,
    replacement_setup: transitions::native_replacements::setup_memory::SetupMemory,
    /// Written once when the database is created; read once per Store.
    installation_id: std::sync::OnceLock<String>,
    authority_projection: std::sync::OnceLock<()>,
    // An offline command or standalone connector has no canonical media
    // controller to own its writer. Keep that writer for this Store's life.
    connector_journal: std::sync::OnceLock<std::sync::Arc<connect_durable::Durable>>,
    record_context_projector:
        std::sync::OnceLock<std::sync::Arc<dyn records::RecordContextProjector>>,
    authority_writer_boundary: std::sync::Arc<authority_writer_boundary::State>,
    /// Notified whenever `connection` is unlocked.
    sql_released: std::sync::Arc<wake::Signal>,
    connection: Mutex<Connection>,
    // Bounded read-only observers; never command transactions or grants.
    packet_connections: packet_observation::Observers,
    session_readers: session_observation::Readers,
    snapshot_reader: events::SnapshotReader,
    native_data_reader: events::SnapshotReader,
    pub(crate) limits: Limits,
    path: PathBuf,
    blob_directory: PathBuf,
    uploads: artifacts::verification::Uploads,
    ephemeral: bool,
    ephemeral_writer: Option<ephemeral_journal::Claim>,
}
impl Store {
    pub(crate) fn media_authorization_registry(
        &self,
    ) -> &std::sync::Arc<media_authorization::Registry> {
        &self.media_authorization
    }
    /// The service runtime owns this separate worker and must shutdown/join it.
    /// Starting it does not enable routing before the writer boundary is proven.
    pub fn start_media_authorization_watcher(
        &self,
    ) -> connect_protocol::Result<MediaAuthorizationWatcher> {
        {
            let connection = self.connection()?;
            authority_writer_boundary::schema::validate(&connection)?;
            self.authority_writer_boundary.require_healthy()?;
        }
        let signal: std::sync::Arc<dyn RuntimeRetirementSignal> = self.media_authorization.clone();
        self.register_runtime_retirement(&signal)?;
        let watcher = self
            .media_authorization
            .start_watcher(std::time::Duration::from_millis(1))?;
        self.media_authorization.enable_after_writer_boundary()?;
        Ok(watcher)
    }
    #[cfg(feature = "test-support")]
    pub fn pause_media_authorization_watcher_for_test(
        &self,
    ) -> connect_protocol::Result<MediaAuthorizationWatcherPause> {
        self.media_authorization.pause_worker_for_test()
    }
    /// Create a new database. Refuses to reuse an existing path.
    pub fn initialize(path: &Path, limits: Limits) -> Result<Self> {
        limits.validate()?;
        if path.exists() {
            return Err(Error::new(
                "conflict",
                "State already exists; initialization preserves it",
            ));
        }
        recovery::create_private_file(path)?;
        let canonical_path = authority_fences::validate_path(path)?;
        let path = canonical_path.as_path();
        let runtime_ownership =
            installation_ownership::Binding::Owned(InstallationOwnership::for_store(path)?);
        Self::initialize_database(path, limits, runtime_ownership, Database::file(path))
    }

    /// Reserve the configured pathname for an ephemeral owner. SQLite uses a
    /// separate private in-memory URI. Durable initialization cannot race a
    /// runtime for the same pathname, because neither can replace it.
    pub fn acquire_ephemeral_ownership(
        database: &Path,
    ) -> Result<std::sync::Arc<InstallationOwnership>> {
        if std::fs::symlink_metadata(database)
            .is_err_and(|error| error.kind() == std::io::ErrorKind::NotFound)
        {
            database::publish_ephemeral_marker(database)?;
        }
        database::validate_ephemeral_marker(database)?;
        InstallationOwnership::acquire(database)
    }

    /// Initialize all current schema and authority state inside this server
    /// process. Another runtime cannot adopt this database on restart.
    pub fn initialize_ephemeral(
        database: &Path,
        limits: Limits,
        owner: &std::sync::Arc<InstallationOwnership>,
    ) -> Result<Self> {
        limits.validate()?;
        database::validate_ephemeral_marker(database)?;
        let path = authority_fences::validate_path(database)?;
        owner.check(&path)?;
        owner.claim_ephemeral_database()?;
        let binding = installation_ownership::Binding::Runtime(std::sync::Arc::downgrade(owner));
        Self::initialize_database(&path, limits, binding, Database::memory())
    }

    pub fn is_ephemeral(&self) -> bool {
        self.ephemeral
    }

    fn initialize_database(
        path: &Path,
        limits: Limits,
        runtime_ownership: installation_ownership::Binding,
        database: Database,
    ) -> Result<Self> {
        let database = database.bind_session_owner(runtime_ownership.permit(path)?.as_ref());
        let mut connection = database.writer()?;
        Self::configure(&connection, database.is_memory())?;
        let tx = connection.transaction().map_err(|_| Error::storage())?;
        membership::journal::parent_schema::require_empty(&tx)?;
        tx.execute_batch(include_str!("../migrations/001_identity.sql"))
            .map_err(|_| Error::storage())?;
        tx.execute_batch(&membership::journal::parent_schema::declarations(
            include_str!("../migrations/002_conversations.sql"),
        ))
        .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!("../migrations/003_providers.sql"))
            .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!("../migrations/004_voice.sql"))
            .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!("../migrations/005_inbound_voice.sql"))
            .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!("../migrations/006_voice_recovery.sql"))
            .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!(
            "../migrations/007_sessions_context_artifacts.sql"
        ))
        .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!("../migrations/008_artifact_expiry.sql"))
            .map_err(|_| Error::storage())?;
        tx.execute_batch(&membership::journal::parent_schema::declarations(
            include_str!("../migrations/009_sip_legs.sql"),
        ))
        .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!("../migrations/010_sms_eligibility.sql"))
            .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!("../migrations/011_tasks.sql"))
            .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!("../migrations/012_task_effect_authority.sql"))
            .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!("../migrations/013_task_sms_policy.sql"))
            .map_err(|_| Error::storage())?;
        tx.execute_batch(&membership::journal::parent_schema::declarations(
            include_str!("../migrations/014_media_end_authority.sql"),
        ))
        .map_err(|_| Error::storage())?;
        tx.execute(
            "INSERT INTO installation VALUES(1,?1,?2)",
            rusqlite::params![uuid::Uuid::new_v4().to_string(), random_secret()],
        )
        .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!("../migrations/015_native_media_authority.sql"))
            .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!("../migrations/016_vapi_session_setups.sql"))
            .map_err(|_| Error::storage())?;
        tx.execute_batch(&membership::journal::parent_schema::declarations(
            include_str!("../migrations/017_contacts.sql"),
        ))
        .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!("../migrations/018_connector_observations.sql"))
            .map_err(|_| Error::storage())?;
        tx.execute_batch(&membership::journal::parent_schema::declarations(
            include_str!("../migrations/019_gate6.sql"),
        ))
        .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!("../migrations/020_provisioning.sql"))
            .map_err(|_| Error::storage())?;
        tx.execute_batch(&membership::journal::parent_schema::declarations(
            include_str!("../migrations/021_membership_audiences.sql"),
        ))
        .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!("../migrations/022_typed_messages.sql"))
            .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!("../migrations/023_attachment_audiences.sql"))
            .map_err(|_| Error::storage())?;
        tx.execute_batch(&membership::journal::parent_schema::declarations(
            include_str!("../migrations/024_recipient_receipts.sql"),
        ))
        .map_err(|_| Error::storage())?;
        tx.execute_batch(&membership::journal::parent_schema::declarations(
            include_str!("../migrations/025_transition_ledger.sql"),
        ))
        .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!("../migrations/026_event_recovery.sql"))
            .map_err(|_| Error::storage())?;
        tx.execute_batch(&membership::journal::parent_schema::declarations(
            include_str!("../migrations/027_event_provenance.sql"),
        ))
        .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!("../migrations/028_peer_credentials.sql"))
            .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!("../migrations/029_authority_fences.sql"))
            .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!("../migrations/030_runtime_ownership.sql"))
            .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!("../migrations/031_provider_dispatch.sql"))
            .map_err(|_| Error::storage())?;
        tx.execute_batch(&membership::journal::parent_schema::declarations(
            include_str!("../migrations/032_control_receipts.sql"),
        ))
        .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!("../migrations/033_conversation_control.sql"))
            .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!("../migrations/034_membership_control.sql"))
            .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!("../migrations/035_session_control.sql"))
            .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!("../migrations/036_connection_offers.sql"))
            .map_err(|_| Error::storage())?;
        tx.execute_batch(&membership::journal::parent_schema::declarations(
            include_str!("../migrations/037_native_offer_operations.sql"),
        ))
        .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!(
            "../migrations/038_native_offer_rejections.sql"
        ))
        .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!(
            "../migrations/039_native_connection_lifetimes.sql"
        ))
        .map_err(|_| Error::storage())?;
        tx.execute_batch(&membership::journal::parent_schema::declarations(
            include_str!("../migrations/040_native_stream_operations.sql"),
        ))
        .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!("../migrations/041_native_connection_end.sql"))
            .map_err(|_| Error::storage())?;
        tx.execute_batch(&membership::journal::parent_schema::declarations(
            include_str!("../migrations/042_native_data_messages.sql"),
        ))
        .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!("../migrations/043_native_data_writes.sql"))
            .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!("../migrations/044_native_reconciliation.sql"))
            .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!("../migrations/045_native_codec_controls.sql"))
            .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!(
            "../migrations/046_native_consultation_attempts.sql"
        ))
        .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!("../migrations/047_transition_extensions.sql"))
            .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!("../migrations/048_private_native_legs.sql"))
            .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!("../migrations/049_private_native_content.sql"))
            .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!(
            "../migrations/050_native_private_lifetimes.sql"
        ))
        .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!(
            "../migrations/051_native_consultation_returns.sql"
        ))
        .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!(
            "../migrations/052_private_provider_contexts.sql"
        ))
        .map_err(|_| Error::storage())?;
        tx.execute_batch(&membership::journal::parent_schema::declarations(
            include_str!("../migrations/053_consultation_join.sql"),
        ))
        .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!("../migrations/054_native_handoffs.sql"))
            .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!("../migrations/055_native_replacements.sql"))
            .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!(
            "../migrations/056_native_replacement_media.sql"
        ))
        .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!(
            "../migrations/057_native_replacement_lifetimes.sql"
        ))
        .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!(
            "../migrations/058_native_replacement_audiences.sql"
        ))
        .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!(
            "../migrations/059_telephone_replacement_resources.sql"
        ))
        .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!(
            "../migrations/060_telephone_replacement_phases.sql"
        ))
        .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!(
            "../migrations/061_telephone_replacement_commits.sql"
        ))
        .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!(
            "../migrations/062_native_assistant_providers.sql"
        ))
        .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!(
            "../migrations/063_native_assistant_context_phases.sql"
        ))
        .map_err(|_| Error::storage())?;
        tx.execute_batch(&membership::journal::parent_schema::declarations(
            include_str!("../migrations/064_agent_observation_contracts.sql"),
        ))
        .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!("../migrations/065_initial_telephone.sql"))
            .map_err(|_| Error::storage())?;
        tx.execute_batch(&membership::journal::parent_schema::declarations(
            include_str!("../migrations/066_initial_telephone_answers.sql"),
        ))
        .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!("../migrations/067_provider_session_voice.sql"))
            .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!("../migrations/068_provider_voice_speaker.sql"))
            .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!("../migrations/069_provider_voice_ingress.sql"))
            .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!(
            "../migrations/070_provider_voice_quarantine_resolution.sql"
        ))
        .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!(
            "../migrations/071_provider_message_endpoints.sql"
        ))
        .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!("../migrations/072_incoming_contacts.sql"))
            .map_err(|_| Error::storage())?;
        tx.execute_batch(&membership::journal::parent_schema::declarations(
            include_str!("../migrations/073_incoming_contact_routing.sql"),
        ))
        .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!("../migrations/074_incoming_voice_routing.sql"))
            .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!("../migrations/075_records.sql"))
            .map_err(|_| Error::storage())?;
        tx.execute_batch(&membership::journal::parent_schema::declarations(
            include_str!("../migrations/076_session_record_intents.sql"),
        ))
        .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!("../migrations/077_record_view_format.sql"))
            .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!(
            "../migrations/078_record_mutation_authority.sql"
        ))
        .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!("../migrations/079_record_retention.sql"))
            .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!("../migrations/080_tenant_record_readers.sql"))
            .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!("../migrations/081_record_context_sources.sql"))
            .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!(
            "../migrations/082_native_capability_advertisements.sql"
        ))
        .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!("../migrations/083_native_dtmf_intents.sql"))
            .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!("../migrations/084_native_dtmf_recipients.sql"))
            .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!("../migrations/085_user_delegations.sql"))
            .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!(
            "../migrations/086_native_credential_epochs.sql"
        ))
        .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!(
            "../migrations/087_conversation_closure_facts.sql"
        ))
        .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!("../migrations/088_session_terminal_facts.sql"))
            .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!(
            "../migrations/089_session_invitation_sources.sql"
        ))
        .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!(
            "../migrations/090_session_invitation_decisions.sql"
        ))
        .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!(
            "../migrations/091_session_invitation_cancellations.sql"
        ))
        .map_err(|_| Error::storage())?;
        tx.execute_batch(&membership::journal::parent_schema::declarations(
            include_str!("../migrations/092_native_connection_flow_facts.sql"),
        ))
        .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!("../migrations/093_session_started_facts.sql"))
            .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!(
            "../migrations/094_session_participant_facts.sql"
        ))
        .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!("../migrations/095_session_terminal_hints.sql"))
            .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!(
            "../migrations/096_session_reconnect_grace.sql"
        ))
        .map_err(|_| Error::storage())?;
        tx.execute_batch(&membership::journal::parent_schema::declarations(
            include_str!("../migrations/097_record_ready_hints.sql"),
        ))
        .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!("../migrations/098_session_codec_jobs.sql"))
            .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!(
            "../migrations/099_session_gateway_targets.sql"
        ))
        .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!("../migrations/100_native_dtmf_gateways.sql"))
            .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!("../migrations/101_received_dtmf.sql"))
            .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!(
            "../migrations/102_established_dtmf_gateways.sql"
        ))
        .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!("../migrations/103_received_sip_origins.sql"))
            .map_err(|_| Error::storage())?;
        tx.execute_batch(&membership::journal::parent_schema::declarations(
            include_str!("../migrations/104_sip_consultation_reservations.sql"),
        ))
        .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!(
            "../migrations/105_initial_telephone_parents.sql"
        ))
        .map_err(|_| Error::storage())?;
        tx.execute_batch(&membership::journal::parent_schema::declarations(
            include_str!("../migrations/106_private_telephone_acceptance.sql"),
        ))
        .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!(
            "../migrations/107_private_telephone_readiness.sql"
        ))
        .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!("../migrations/108_private_sip_lifetime.sql"))
            .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!("../migrations/109_private_sip_return.sql"))
            .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!(
            "../migrations/110_provider_telephone_host_guards.sql"
        ))
        .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!("../migrations/111_native_webtransport.sql"))
            .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!(
            "../migrations/112_native_stream_snapshots.sql"
        ))
        .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!(
            "../migrations/113_contributed_message_endpoints.sql"
        ))
        .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!(
            "../migrations/114_native_candidate_adoption.sql"
        ))
        .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!("../migrations/115_client_enrollment.sql"))
            .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!("../migrations/116_webrtc_ice_custody.sql"))
            .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!(
            "../migrations/117_private_successor_return_binding.sql"
        ))
        .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!(
            "../migrations/118_coordinated_authority_writers.sql"
        ))
        .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!(
            "../migrations/119_native_control_bookkeeping.sql"
        ))
        .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!(
            "../migrations/120_new_session_call_namespaces.sql"
        ))
        .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!(
            "../migrations/121_failed_native_rejection_members.sql"
        ))
        .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!(
            "../migrations/122_positive_native_phase_ledger.sql"
        ))
        .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!(
            "../migrations/123_positive_native_preparation_begin.sql"
        ))
        .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!(
            "../migrations/124_positive_native_resource_capture.sql"
        ))
        .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!(
            "../migrations/125_candidate_only_native_activation.sql"
        ))
        .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!(
            "../migrations/126_positive_native_resource_begin.sql"
        ))
        .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!(
            "../migrations/127_positive_native_data_queued_capture.sql"
        ))
        .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!(
            "../migrations/128_immutable_replacement_intent.sql"
        ))
        .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!(
            "../migrations/129_positive_native_commit_capture.sql"
        ))
        .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!(
            "../migrations/130_scoped_native_handoff_mutation.sql"
        ))
        .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!("../migrations/131_captured_data_control.sql"))
            .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!(
            "../migrations/132_public_video_phase_ledger.sql"
        ))
        .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!(
            "../migrations/133_public_video_pre_cut_bridge.sql"
        ))
        .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!(
            "../migrations/134_telephone_route_publications.sql"
        ))
        .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!(
            "../migrations/135_runtime_history_retention.sql"
        ))
        .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!(
            "../migrations/136_retired_telephone_replacement_lineage.sql"
        ))
        .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!(
            "../migrations/137_replacement_setup_in_memory.sql"
        ))
        .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!(
            "../migrations/138_replacement_commit_in_memory.sql"
        ))
        .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!(
            "../migrations/139_journal_append_in_one_statement.sql"
        ))
        .map_err(|_| Error::storage())?;
        tx.execute_batch(&membership::journal::parent_schema::declarations(
            include_str!("../migrations/140_external_effects.sql"),
        ))
        .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!("../migrations/143_journal_append_alone.sql"))
            .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!("../migrations/146_identity_durable_keys.sql"))
            .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!("../migrations/147_conversation_key.sql"))
            .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!(
            "../migrations/148_connection_event_revision.sql"
        ))
        .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!("../migrations/149_pending_invitations.sql"))
            .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!("../migrations/150_appearance_projection.sql"))
            .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!("../migrations/151_lifecycle_order.sql"))
            .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!("../migrations/152_single_closure_fact.sql"))
            .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!("../migrations/153_assistant_ready_fact.sql"))
            .map_err(|_| Error::storage())?;
        tx.execute_batch(&membership::journal::parent_schema::declarations(
            include_str!("../migrations/154_conversation_creator.sql"),
        ))
        .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!("../migrations/155_runtime_session_owner.sql"))
            .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!(
            "../migrations/156_immutable_journal_decisions.sql"
        ))
        .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!("../migrations/157_signal_witnesses.sql"))
            .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!("../migrations/158_protected_ice.sql"))
            .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!("../migrations/159_assistant_device_ready.sql"))
            .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!(
            "../migrations/160_observed_stream_revisions.sql"
        ))
        .map_err(|_| Error::storage())?;
        peer_credentials::bindings::install(&tx)?;
        membership::journal::parent_schema::install(&tx)?;
        tx.execute_batch(include_str!("../migrations/164_installation_copy.sql"))
            .map_err(|_| Error::storage())?;
        tx.execute_batch(include_str!("../migrations/165_provider_account.sql"))
            .map_err(|_| Error::storage())?;
        provider_account::hold(&tx, path, 0)?;
        if database.is_memory() {
            records::retention::write_policy(&tx, &Default::default(), true)?;
        }
        runtime_sql_indexes::install(&tx)?;
        authority_writer_boundary::schema::install(&tx)?;
        tx.commit().map_err(|_| Error::storage())?;
        let store =
            Self::from_database(path, limits, runtime_ownership, database, connection, true)?;
        Ok(store)
    }
    /// Open initialized state without creating a new database or resetting data.
    pub fn open(path: &Path, limits: Limits) -> Result<Self> {
        Self::open_mode(path, limits, installation_ownership::Opening::Runtime)
    }
    /// Explicit operational repair opening. Fence stale worker handles without
    /// resuming work; protected cleanup can use its reserved terminal room even
    /// when ordinary recovery cannot append a nonterminal journal observation.
    pub fn open_for_recovery(path: &Path, limits: Limits) -> Result<Self> {
        Self::open_mode(path, limits, installation_ownership::Opening::Repair)
    }
    /// One-shot administration must not adopt a media runtime, fence another
    /// process's live connection observations or run startup recovery/cleanup.
    pub fn open_administration(path: &Path, limits: Limits) -> Result<Self> {
        Self::open_mode(
            path,
            limits,
            installation_ownership::Opening::Administration,
        )
    }
    /// A server owns the supplied runtime. Store handles borrow its lifetime;
    /// active SQL units retain a permit, while old Store Arcs cannot outlive it.
    pub fn open_with_ownership(
        path: &Path,
        limits: Limits,
        owner: &std::sync::Arc<InstallationOwnership>,
    ) -> Result<Self> {
        Self::open_mode(
            path,
            limits,
            installation_ownership::Opening::Borrowed(owner),
        )
    }
    fn open_mode(
        path: &Path,
        limits: Limits,
        opening: installation_ownership::Opening<'_>,
    ) -> Result<Self> {
        limits.validate()?;
        use installation_ownership::{Binding, Opening};
        let canonical_path = authority_fences::validate_path(path)?;
        let path = canonical_path.as_path();
        let maintenance = !matches!(opening, Opening::Administration);
        let recover = !matches!(opening, Opening::Repair | Opening::Administration);
        let runtime_ownership = match opening {
            Opening::Runtime => Binding::Owned(InstallationOwnership::for_store(path)?),
            Opening::Repair => Binding::Owned(InstallationOwnership::acquire(path)?),
            Opening::Administration => Binding::Administration,
            Opening::Borrowed(owner) => {
                owner.check(path)?;
                Binding::Runtime(std::sync::Arc::downgrade(owner))
            }
        };
        let database =
            Database::file(path).bind_session_owner(runtime_ownership.permit(path)?.as_ref());
        let connection = database.writer()?;
        let schema: u32 = connection
            .pragma_query_value(None, "user_version", |r| r.get(0))
            .map_err(|_| Error::storage())?;
        if schema != SCHEMA_VERSION {
            return Err(Error::new(
                "unsupported-schema",
                "Incompatible state. Preserve a verified backup with its matching binary, then explicitly initialize a new Gate 6 state path; no automatic v0.1 conversion is supported",
            ));
        }
        Self::configure(&connection, false)?;
        let store = Self::from_database(
            path,
            limits,
            runtime_ownership,
            database,
            connection,
            maintenance,
        )?;
        if maintenance {
            while store.fence_unobserved_connections(1000)? > 0 {}
        }
        if maintenance && recover {
            store.recover_unreserved_session_handoffs()?;
            while store.recover_transition_work(1000)? > 0 {}
        } else if maintenance {
            while store.fence_transition_workers(1000)? > 0 {}
        }
        if maintenance && recover {
            while store.recover_native_assistant_providers(1000)? > 0 {}
        }

        Ok(store)
    }
    fn from_database(
        path: &Path,
        limits: Limits,
        runtime_ownership: installation_ownership::Binding,
        database: Database,
        connection: Connection,
        maintenance: bool,
    ) -> Result<Self> {
        let ephemeral = database.is_memory();
        let blob_directory = if ephemeral {
            Self::blob_directory_for(path)
        } else {
            Self::create_blob_directory(path)?
        };
        let authority = Self::authority_manager(path, &connection, ephemeral)?;
        let media_authorization = authority.media_snapshot_registry()?;
        let runtime_epoch = runtime_ownership.epoch(path)?;
        let authority_writer_boundary = authority_writer_boundary::State::new(&media_authorization);
        journal_append::register(&connection)?;
        peer_authority::register_assistant_ready(&connection)?;
        transitions::handoff_model::register(&connection)?;
        let acquire_schema_owner = || match runtime_ownership.permit(path)? {
            Some(owner) => Ok(owner),
            None => InstallationOwnership::for_store(path),
        };
        membership::journal::parent_schema::validate(&connection)?;
        authority_writer_boundary::schema::validate_or_upgrade(&connection, acquire_schema_owner)?;
        runtime_sql_indexes::ensure(&connection, acquire_schema_owner)?;
        // TEMP triggers belong to the SQLite connection. Enroll every writable Store
        // handle before exposing it, including handles opened before any Session is live.
        authority_writer_boundary::install_session_owner_triggers(&connection)?;
        authority_writer_boundary::install_endpoint_triggers(&connection)?;
        authority_writer_boundary::install_store_change_triggers(&connection)?;
        runtime_membership::topology::install(&connection)?;
        if let Some(owner) = runtime_ownership.permit(path)? {
            runtime_membership::topology::restore(&connection, &owner)?;
        }
        connection.execute_batch(
            "CREATE TEMP TRIGGER connect_terminal_movement_guard BEFORE UPDATE ON main.operations
             WHEN OLD.command_type IN ('session.consult','session.consult.return','session.handoff')
                AND connect_topology_at_v1(OLD.record_id) IS NOT NULL
             BEGIN SELECT RAISE(ABORT,'published movement is immutable'); END;"
        ).map_err(|_| Error::storage())?;
        // The TEMP triggers above issue connection-local DDL before an SQL
        // Unit exists. Installing commit hooks earlier would report those
        // commits as an unidentified writer in every open installation.
        // Schema upgrades have their own owner. Register all row guards
        // and transaction hooks before exposing this connection.
        authority_writer_boundary.register(&connection)?;
        Ok(Self {
            #[cfg(feature = "test-support")]
            peer_read_waits: Default::default(),
            #[cfg(feature = "test-support")]
            packet_probe: Default::default(),
            #[cfg(feature = "test-support")]
            saved_hold: Default::default(),
            authority,
            media_authorization,
            runtime_ownership,
            link_epoch: uuid::Uuid::new_v4().to_string(),
            events: Default::default(),
            transition_runtime: transitions::runtime(path, &runtime_epoch)?,
            runtime_epoch,
            recover_foreign_runtime: maintenance,
            connectors: Default::default(),
            replacement_setup: Default::default(),
            installation_id: Default::default(),
            authority_projection: Default::default(),
            connector_journal: Default::default(),
            record_context_projector: Default::default(),
            session_ready_origins: Default::default(),
            private_initial_telephone_origins: Default::default(),
            initial_telephone_gateways: Default::default(),
            authority_writer_boundary,
            connection: Mutex::new(connection),
            sql_released: wake::Signal::new(),
            packet_connections: packet_observation::Observers::new(database.clone())?,
            session_readers: session_observation::Readers::open(&database)?,
            snapshot_reader: events::SnapshotReader::open(&database)?,
            native_data_reader: events::SnapshotReader::open_native_data(&database)?,
            limits,
            path: path.into(),
            blob_directory,
            ephemeral_writer: ephemeral_journal::Claim::new(&database),
            uploads: artifacts::verification::Uploads::new(database),
            ephemeral,
        })
    }
    fn configure(c: &Connection, ephemeral: bool) -> Result<()> {
        // The fixed operation-row query family plus current identity/source
        // statements exceeds rusqlite's default sixteen cached statements. Keep
        // a bounded compiled-SQL cache; results and grants are never cached.
        c.set_prepared_statement_cache_capacity(OPERATION_SQL_CACHE_CAPACITY);
        c.busy_timeout(Duration::from_secs(2))
            .map_err(|_| Error::storage())?;
        let pragmas = if ephemeral {
            // Memory journals preserve rollback with no journal files. The
            // maximum bounds database pages independently of application quotas.
            "PRAGMA foreign_keys=ON; PRAGMA journal_mode=MEMORY; PRAGMA max_page_count=131072;"
        } else {
            "PRAGMA foreign_keys=ON; PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL;"
        };
        c.execute_batch(pragmas).map_err(|_| Error::storage())
    }
    pub fn installation_id(&self) -> Result<String> {
        if let Some(id) = self.installation_id.get() {
            // The installation ID is immutable. A borrowed Store's right to
            // answer still expires when its runtime retires.
            let _owner = self.runtime_ownership.permit(&self.path)?;
            return Ok(id.clone());
        }
        let id: String = self
            .connection()?
            .query_row("SELECT id FROM installation WHERE singleton=1", [], |r| {
                r.get(0)
            })
            .map_err(|_| Error::storage())?;
        Ok(self.installation_id.get_or_init(|| id).clone())
    }
    pub fn integrity_check(&self) -> Result<()> {
        let result: String = self
            .connection()?
            .query_row("PRAGMA quick_check", [], |r| r.get(0))
            .map_err(|_| Error::storage())?;
        if result != "ok" {
            return Err(Error::storage());
        };
        Ok(())
    }
    pub fn path(&self) -> &Path {
        &self.path
    }
    pub fn limits(&self) -> &Limits {
        &self.limits
    }

    pub fn blob_directory_for(database: &Path) -> PathBuf {
        database.with_extension("blobs")
    }

    pub fn blob_directory(&self) -> &Path {
        &self.blob_directory
    }

    pub fn artifact_blob_names(database: &Path) -> Result<Vec<String>> {
        let connection = Connection::open_with_flags(database, OpenFlags::SQLITE_OPEN_READ_ONLY)
            .map_err(|_| Error::storage())?;
        Ok(artifacts::inventory(&connection, now())?
            .into_iter()
            .map(|blob| blob.name)
            .collect())
    }

    /// Remove orphaned blob files without holding the writer during directory
    /// scans or file I/O. Staging and snapshot pins protect candidates until
    /// their receipt commits and sealed snapshots finish copying.
    pub fn purge_orphan_artifact_blobs(&self, limit: usize) -> Result<usize> {
        if limit == 0 || self.is_ephemeral() {
            return Ok(0);
        }
        let registry = self.artifact_registry()?;
        let mut removed = 0;
        for entry in std::fs::read_dir(&self.blob_directory).map_err(|_| Error::storage())? {
            if removed == limit {
                break;
            }
            let entry = entry.map_err(|_| Error::storage())?;
            let Ok(name) = entry.file_name().into_string() else {
                continue;
            };
            let temporary = artifacts::valid_temporary_blob_name(&name);
            let Some(id) = (if temporary {
                name.get(1..)
                    .and_then(|s| s.split_once('.').map(|(id, _)| id))
            } else if artifacts::valid_blob_name(&name) {
                name.strip_suffix(".blob")
            } else {
                None
            }) else {
                continue;
            };
            let Some(_pin) = artifacts::verification::pin_cleanup(&self.path, id)? else {
                continue;
            };
            if temporary {
                removed += usize::from(artifacts::verification::reclaim_temporary(&entry)?);
                continue;
            }
            if registry.live(&name)?
                || self
                    .require_runtime_owner()?
                    .session_writer
                    .get()
                    .ok_or_else(Error::storage)?
                    .records
                    .vault
                    .live(&name)?
            {
                continue;
            }
            let file_type = match entry.file_type() {
                Ok(kind) => kind,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                Err(_) => return Err(Error::storage()),
            };
            if file_type.is_file() {
                match std::fs::remove_file(entry.path()) {
                    Ok(()) => removed += 1,
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => (),
                    Err(_) => return Err(Error::storage()),
                }
            }
        }
        Ok(removed)
    }

    fn create_blob_directory(database: &Path) -> Result<PathBuf> {
        let directory = Self::blob_directory_for(database);
        match std::fs::create_dir(&directory) {
            Ok(()) => {
                #[cfg(unix)]
                {
                    use std::os::unix::fs::PermissionsExt;
                    std::fs::set_permissions(&directory, std::fs::Permissions::from_mode(0o700))
                        .map_err(|_| Error::storage())?;
                }
            }
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
                if !std::fs::symlink_metadata(&directory)
                    .map_err(|_| Error::storage())?
                    .file_type()
                    .is_dir()
                {
                    return Err(Error::storage());
                }
            }
            Err(_) => return Err(Error::storage()),
        }
        Ok(directory)
    }
}
#[cfg(test)]
mod source_scan;
#[cfg(test)]
mod test_clock;

pub(crate) fn now() -> i64 {
    #[cfg(test)]
    if let Some(second) = test_clock::current() {
        return second;
    }
    chrono::Utc::now().timestamp()
}
pub(crate) fn random_secret() -> String {
    let mut bytes = [0u8; 32];
    rand::rngs::OsRng.fill_bytes(&mut bytes);
    hex::encode(bytes)
}
pub(crate) fn verifier(token: &str) -> String {
    hex::encode(Sha256::digest(token.as_bytes()))
}

/// Abrupt process termination exists only in explicitly featured test binaries.
#[cfg(feature = "test-support")]
pub fn fault_point(stage: &str, request_id: &str) {
    if std::env::var("CONNECT_TEST_FAULT_STAGE").as_deref() == Ok(stage)
        && std::env::var("CONNECT_TEST_FAULT_REQUEST").as_deref() == Ok(request_id)
    {
        std::process::exit(86);
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)] // Panics are deliberate assertions in these fixtures.
mod tests {
    use super::*;
    use connect_protocol::{Operation, Outcome};
    fn wait<T>(pending: impl std::future::Future<Output = T>) -> T {
        tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(pending)
    }

    fn send(store: &Store, key: &str, conversation: &str, request: &str) -> Result<Outcome> {
        store.execute(
            key,
            &Operation::Send {
                request_id: request.into(),
                conversation_id: conversation.into(),
                message: connect_protocol::messages::MessageDraft::text_all("x".repeat(16_384)),
            },
        )
    }

    fn history(store: &Store, key: &str, conversation: &str) -> usize {
        match store
            .execute(
                key,
                &Operation::History {
                    conversation_id: conversation.into(),
                    after: None,
                    limit: 10,
                },
            )
            .unwrap()
        {
            Outcome::History { messages, .. } => messages.len(),
            _ => panic!("history"),
        }
    }

    fn conversation(store: &Store) -> (String, String) {
        let app = store.create_identity("app").unwrap();
        let key = store.issue(&app.id, Scope::operator(), now() + 60).unwrap();
        let id = match store
            .execute(
                &key.id,
                &Operation::Create {
                    request_id: "create".into(),
                    request: connect_protocol::conversations::CreateRequest::persistent(vec![]),
                },
            )
            .unwrap()
        {
            Outcome::Conversation(c) => c.id,
            _ => panic!("create"),
        };
        (key.id, id)
    }

    /// The file cannot grow by one page for either connection that writes
    /// it: the Store's own, which records a send, and the journal writer's.
    /// A page limit is per connection, and a file keeps pages it has freed,
    /// so the Store's connection also uses up every free page first.
    fn fill(store: &Store) -> (i64, i64) {
        let writer = store.test_writer().unwrap();
        let writer_limit = wait(writer.write(|tx| tx.fault_file_is_full()))
            .unwrap()
            .value;
        let c = store.connection().unwrap();
        let limit: i64 = c
            .pragma_query_value(None, "max_page_count", |r| r.get(0))
            .unwrap();
        let pages: i64 = c
            .pragma_query_value(None, "page_count", |r| r.get(0))
            .unwrap();
        c.pragma_update(None, "max_page_count", pages).unwrap();
        let free: i64 = c
            .pragma_query_value(None, "freelist_count", |r| r.get(0))
            .unwrap();
        let made = c.execute_batch("CREATE TABLE fault_fill(b BLOB)");
        let mut filled = 0;
        while c
            .execute("INSERT INTO fault_fill VALUES(zeroblob(3000))", [])
            .is_ok()
        {
            filled += 1;
        }
        assert!(made.is_ok() == (free > 0) && filled <= 2 * free);
        (limit, writer_limit)
    }

    fn room(store: &Store, (limit, writer_limit): (i64, i64)) {
        let writer = store.test_writer().unwrap();
        wait(writer.write(move |tx| tx.fault_file_has_room(writer_limit))).unwrap();
        let c = store.connection().unwrap();
        c.pragma_update(None, "max_page_count", limit).unwrap();
        let _ = c.execute_batch("DROP TABLE IF EXISTS fault_fill");
    }

    fn assert_full_send_is_refused_then_accepted_with_room(
        store: &Store,
        key: &str,
        conversation: &str,
    ) {
        let limits = fill(store);
        assert_eq!(
            send(store, key, conversation, "full").unwrap_err().code,
            "storage-unavailable"
        );
        assert_eq!(history(store, key, conversation), 0);
        room(store, limits);
        assert!(matches!(
            send(store, key, conversation, "room").unwrap(),
            Outcome::Accepted { .. }
        ));
        assert_eq!(history(store, key, conversation), 1);
    }

    #[test]
    fn actual_sqlite_full_rolls_back_without_acceptance() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.sqlite3");
        let store = Store::initialize_owned_for_test(&path, Limits::default()).unwrap();
        let (key, conversation) = conversation(&store);
        let limits = fill(&store);
        assert_eq!(
            send(&store, &key, &conversation, "full").unwrap_err().code,
            "storage-unavailable"
        );
        assert_eq!(history(&store, &key, &conversation), 0);
        // Nothing is sent between lifting the limit and the restart.
        room(&store, limits);
        drop(store);
        // A restart finds no message of the refused send.
        let store = Store::open_owned_for_test(&path, Limits::default()).unwrap();
        assert_eq!(history(&store, &key, &conversation), 0);
        assert_full_send_is_refused_then_accepted_with_room(&store, &key, &conversation);
        drop(store);
        let store = Store::open_owned_for_test(&path, Limits::default()).unwrap();
        assert_eq!(history(&store, &key, &conversation), 1);
    }

    #[test]
    fn ephemeral_sqlite_full_rolls_back_without_acceptance() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("memory.sqlite3");
        let owner = Store::acquire_ephemeral_ownership(&path).unwrap();
        let store = Store::initialize_ephemeral(&path, Limits::default(), &owner).unwrap();
        let lease = store.claim_ephemeral_journal().unwrap();
        let uri = lease.uri().to_owned();
        let writer = connect_durable::Durable::open_ephemeral(
            &uri,
            connect_durable::Config {
                installation_id: [4; 16],
                id_secret: [3; 32],
                transition_journal: Some(
                    store
                        .session_capacity(crate::runtime_transition_journal())
                        .unwrap(),
                ),
                ..Default::default()
            },
            lease,
        )
        .unwrap();
        store
            .own_connector_journal(std::sync::Arc::new(writer))
            .unwrap();
        let (key, conversation) = conversation(&store);
        assert_full_send_is_refused_then_accepted_with_room(&store, &key, &conversation);
    }
}

mod telephone_media_snapshot;
pub use telephone_media_snapshot::{
    TelephoneMediaSnapshot, TelephoneMediaSnapshotEpoch, TelephoneMediaSnapshotLease,
    TelephoneMediaSnapshotStamp,
};

mod initial_telephone_snapshot;
pub use initial_telephone_snapshot::{
    InitialTelephoneMediaSnapshot, InitialTelephoneMediaSnapshotEpoch,
    InitialTelephoneMediaSnapshotLease, InitialTelephoneMediaSnapshotStamp,
    InitialTelephonePacketPhase,
};
mod sip_established;
pub use sip_established::{
    SipCutPeer, SipCutPermit, SipCutRequest, SipEstablishedMedia, SipEstablishedPacketEpoch,
    SipHandoffRequest, SipPrivateRequest,
};

mod replacement_preparation_snapshot;
pub use replacement_preparation_snapshot::{
    ReplacementPreparationEpoch, ReplacementPreparationLease, ReplacementPreparationSnapshot,
};

mod replacement_scene_snapshot;
pub use replacement_scene_snapshot::{
    NativeReplacementSceneSnapshot, NativeReplacementSceneSnapshotEpoch,
    NativeReplacementSceneSnapshotLease,
};

#[cfg(test)]
mod scoped_phase_timing;

#[cfg(feature = "test-support")]
pub use media_authorization::MediaAuthorizationWatcherPause;

/// Attribute the SQL of a Store method to a named phase in a pilot run.
#[cfg(feature = "test-support")]
pub(crate) use native_handoff_pilot_for_test::enter as sql_scope;

/// Without test support the phase label compiles away.
#[cfg(not(feature = "test-support"))]
#[inline(always)]
pub(crate) fn sql_scope(_phase: &'static str) {}
