#![recursion_limit = "256"]
// Native signal metadata requires deeper Send/Sync proofs across adapter types.
//! Shared authorization and durable application operations for every transport.
use async_trait::async_trait;
use connect_protocol::{
    Error, Operation, Outcome, Request, Response, Result, PROFILE, REQUEST_TYPE, REQUIRED_SCOPE,
    RESULT_TYPE,
};
use connect_store::Store;
use rvoip_uctp::{
    application::{ApplicationContext, ApplicationError, ApplicationHandler},
    envelope::UctpEnvelope,
    types::MessageType,
};
use std::sync::Arc;

mod authenticated_operations;
mod authentication;
mod back_reference;
mod credential_binding;
#[cfg(feature = "memory-diagnostics")]
mod heap_diagnostics;
mod idle_policy;
mod lock_release;
mod read_wait;
mod record_context;
#[doc(hidden)]
pub mod runtime_join;
mod runtime_retention;
mod store_commits;
#[cfg(feature = "fault-injection")]
pub use connect_durable::fault;
pub use credential_binding::{StoreCredentialBinding, StoreInvocationAuthority};
mod canonical;
mod canonical_assurance;
mod canonical_capability_delivery;
mod canonical_conversations;
mod canonical_delivery_wait;
mod canonical_enrollment;
mod canonical_http;
mod canonical_media;
#[cfg(feature = "test-support")]
use canonical_media::publication_fixture::RetirementPoint;
mod canonical_membership;
mod canonical_native;
mod canonical_native_capabilities;
mod canonical_native_data;
mod canonical_native_dtmf;
#[cfg(feature = "test-support")]
pub use canonical_native_dtmf::gate::{ToneGate, ToneStop};
mod canonical_native_lifecycle;
mod canonical_native_quality;
mod canonical_native_streams;
mod canonical_native_subscriptions;
mod canonical_operations;
mod canonical_preparation;
mod canonical_receipts;
mod canonical_received_dtmf;
mod canonical_receiver_video_release;
mod canonical_reconciliation_delivery;
mod canonical_recording;
mod canonical_records;
mod canonical_runtime;
mod canonical_session_codecs;
mod canonical_session_lifecycle;
mod canonical_sip_signal;
pub mod canonical_webrtc;
pub use canonical_runtime::CanonicalRuntimeSnapshot;
mod assistant_context;
mod assistant_observations;
pub use assistant_context::{
    AssistantAudioRoute, AssistantContextRead, AssistantProviderContextRead,
};
pub use assistant_observations::ProviderObservationSource;
mod canonical_consultation;
mod canonical_consultation_return;
mod canonical_handoff;
mod canonical_replacement;
mod initial_telephone;
pub mod invite_expiry;
mod telephone_replacement;
pub use initial_telephone::InitialTelephoneRoute;
pub use telephone_replacement::TelephoneReplacementRoute;
mod consultation_init;
pub use consultation_init::{ConsultationInitialization, ConsultationInitializer};
mod session_init;
pub use session_init::{HostedSessionJob, SessionInitialization, SessionInitializer};
mod canonical_invitations;
pub(crate) mod orchestration_owner;
#[allow(dead_code)]
mod session_runtime;
#[cfg(feature = "test-support")]
pub use canonical_media::registry_probe::RegistryProbe;
#[cfg(feature = "test-support")]
pub use canonical_media::switch_faults::{
    Arriving, CutHold, GiveBackHold, Sealing, SwitchFault, SwitchFaults,
};
#[cfg(feature = "test-support")]
pub use canonical_native_streams::selection_probe::SelectionReplyProbe;
#[cfg(feature = "test-support")]
pub use canonical_native_streams::update_probe::{UpdateProbe, UpdateStep};
#[cfg(feature = "test-support")]
pub use canonical_native_subscriptions::publisher_probe::PendingPublisherProbe;
pub use connect_orchestration::compiler::MODEL_YAML;
pub use connect_session_runtime::RuntimeModel;
pub use session_runtime::durable_keys::provision_identity_durable_keys_offline;
pub use session_runtime::durable_open::{
    durable_installation_for_backup, protected_sdp_for_backup,
};
#[cfg(feature = "test-support")]
pub use session_runtime::offer_journal::catalog_probe::CatalogAckProbe;
#[cfg(test)]
mod canonical_session_decisions;
mod canonical_sessions;
mod canonical_subscriptions;
mod canonical_transitions;
mod peer_authority;
#[cfg(feature = "test-support")]
pub mod session_update_pilot;
pub use peer_authority::StorePeerAuthority;
mod identity_access;
mod incoming_contacts;
mod membership;
mod messages;
mod native_media;
mod provisioning;
mod signing_keys;
pub use signing_keys::StoreKeyResolver;
mod session_bindings;
mod session_signal;
pub use authentication::StoreValidator;
pub use canonical::CanonicalHandler;
pub use identity_access::{IdentityAccess, IdentityAccessView, TaskCreateDefaults};
pub use native_media::{native_media_scope_policy, NATIVE_MEDIA_SCOPE};
pub use session_bindings::StoreSessionBindingResolver;
pub mod readiness;
pub mod resources;
pub mod tasks;
mod telephone_target;

/// Actual private preparation state for bounded isolated downstream controls.
/// This is metadata only and cannot authorize a packet or publish a route.
#[cfg(feature = "test-support")]
pub struct CanonicalReplacementAudioObservationForTest {
    /// Actual original model state; None means that exact model owner is gone.
    pub committed: Option<bool>,
    /// Actual original preparation cancellation, retained without renewal.
    pub cancelled: bool,
    /// None means the exact target Controller/Port/gate is gone or Port retired.
    pub audio: Option<
        rvoip_core::staged_streams::audio_subscriptions::AudioReplacementPreparationObservation,
    >,
}
/// Test-only original structural observation, with no strong resource/Root or grant.
#[cfg(feature = "test-support")]
pub struct CanonicalReplacementAudioObserverForTest {
    pub(crate) model: std::sync::Weak<
        rvoip_core::orchestrator::participant_control::DeviceReplacementPreparation,
    >,
    pub(crate) cancellation: tokio_util::sync::CancellationToken,
    pub(crate) audio:
        rvoip_core::staged_streams::audio_subscriptions::AudioReplacementPreparationObserver,
}
#[cfg(feature = "test-support")]
impl CanonicalReplacementAudioObserverForTest {
    /// Try-only copied actual metadata. No registry absence becomes retirement,
    /// and a lost model owner is never copied into a false committed bit.
    pub fn snapshot(&self) -> Result<CanonicalReplacementAudioObservationForTest> {
        let model = self.model.upgrade();
        let committed = model.as_ref().map(|model| model.is_committed());
        let audio = self
            .audio
            .observation_for_test()
            .map_err(|error| match error {
                rvoip_core::staged_streams::StreamControlError::MetadataBusy => {
                    Error::new("authority-busy", "Private preparation metadata busy")
                }
                _ => Error::forbidden(),
            })?;
        if committed != model.as_ref().map(|model| model.is_committed()) {
            return Err(Error::new(
                "authority-busy",
                "Publication changed during observation",
            ));
        }
        Ok(CanonicalReplacementAudioObservationForTest {
            committed,
            cancelled: self.cancellation.is_cancelled(),
            audio,
        })
    }
}

pub struct Service {
    control_owners: Arc<orchestration_owner::ControlOwners>,
    pub(crate) assurance_policy: std::sync::OnceLock<Arc<canonical_assurance::Policy>>,
    /// Process-local readiness; no credentials or message contents.
    pub readiness: Arc<readiness::OperationalReadiness>,
    pub store: Arc<Store>,
    pub(crate) canonical_runtime: back_reference::Late<Arc<canonical_runtime::Runtime>>,
    pub(crate) record_references:
        std::sync::OnceLock<Arc<rvoip_uctp::v2::recording::RecordReferenceRegistry>>,
    changed: Arc<canonical_subscriptions::JournalSignal>,
    commits: store_commits::StoreCommits,
    runtime: connect_store::DiscoveryRuntime,
    #[cfg(test)]
    wait_boundary: Option<(Arc<tokio::sync::Barrier>, Arc<tokio::sync::Barrier>)>,
    #[cfg(test)]
    blocking_boundary: Option<(Arc<std::sync::Barrier>, Arc<std::sync::Barrier>)>,
}
impl Service {
    pub fn new(store: Arc<Store>) -> Arc<Self> {
        Self::with_runtime(store, connect_store::DiscoveryRuntime::default())
    }
    /// Configure discovery from successfully constructed runtime listeners and adapters.
    pub fn with_runtime(store: Arc<Store>, runtime: connect_store::DiscoveryRuntime) -> Arc<Self> {
        Self::with_readiness(
            store,
            runtime,
            Arc::new(readiness::OperationalReadiness::default()),
        )
    }
    /// Share component observations with runtime workers; never persisted as authority.
    pub fn with_readiness(
        store: Arc<Store>,
        runtime: connect_store::DiscoveryRuntime,
        readiness: Arc<readiness::OperationalReadiness>,
    ) -> Arc<Self> {
        store.install_record_context_projector(Arc::new(record_context::CanonicalRecordContext));
        Arc::new(Self {
            control_owners: Arc::new(orchestration_owner::ControlOwners::default()),
            assurance_policy: std::sync::OnceLock::new(),
            runtime,
            store,
            canonical_runtime: Default::default(),
            record_references: std::sync::OnceLock::new(),
            changed: Default::default(),
            commits: Default::default(),
            readiness,
            #[cfg(test)]
            wait_boundary: None,
            #[cfg(test)]
            blocking_boundary: None,
        })
    }
    /// Standalone connector hosts and offline route configuration share
    /// the canonical writer and all Store reducers. Never start a second
    /// media controller to serve an adapter or an operator command.
    pub fn install_connector_journal(&self) -> Result<()> {
        Self::mount_connector_store(&self.store)
    }

    pub fn mount_connector_store(store: &Store) -> Result<()> {
        if store.has_session_journal() {
            return Ok(());
        }
        store.verify_durable_bindings()?;
        let writer = Arc::new(
            crate::session_runtime::durable_open::open_for_store(store, false)
                .map_err(|_| Error::storage())?,
        );
        store.own_connector_journal(writer)
    }
    /// Maximum simultaneous wire connections on the connector listener.
    #[doc(hidden)]
    pub const CONNECTOR_CONNECTION_LIMIT: usize = 1024;

    /// Restore one live journal and its command owners for a connector
    /// listener. The listener binds its wire adapter to this same Core.
    #[doc(hidden)]
    pub fn connector_host(
        store: Arc<Store>,
        discovery: connect_store::DiscoveryRuntime,
        readiness: Arc<readiness::OperationalReadiness>,
        profile: rvoip_core::Config,
    ) -> Result<(Arc<Self>, Arc<rvoip_core::Orchestrator>)> {
        store.verify_durable_bindings()?;
        let service = Self::with_readiness(store, discovery, readiness);
        let runtime = canonical_runtime::Runtime::with_transport(
            service.store.clone(),
            service.control_owners.clone(),
            RuntimeModel::compiled(),
            false,
            Some(profile),
        )?;
        let core = runtime.core.clone();
        service.publish_canonical_runtime(runtime)?;
        Ok((service, core))
    }

    /// Resolve a dynamically assigned local address before sharing the host.
    #[doc(hidden)]
    pub fn bind_browser_signaling_url(&mut self, url: String) {
        if let Some(browser) = &mut self.runtime.browser {
            browser.binding.signaling_url = url;
        }
    }

    /// Install the canonical Core/QUIC composition before accepting peers.
    pub fn install_canonical_runtime(&self) -> Result<()> {
        self.install_canonical_runtime_with_session_owner(false)
    }
    /// Take the native Session ownership policy once at startup. It applies to
    /// newly enrolled consultations and cannot move an in-flight operation.
    pub fn install_canonical_runtime_with_session_owner(
        &self,
        native_session_observe_owner: bool,
    ) -> Result<()> {
        self.install_canonical_runtime_with_model(
            RuntimeModel::compiled(),
            native_session_observe_owner,
        )
    }

    /// Install the chart validated at startup. All Sessions share one release.
    pub fn install_canonical_runtime_with_model(
        &self,
        model: RuntimeModel,
        native_session_observe_owner: bool,
    ) -> Result<()> {
        let runtime = self.restore_canonical_runtime(model, native_session_observe_owner)?;
        self.publish_canonical_runtime(runtime)
    }

    /// Resolve configured providers against the recovered credential, key and
    /// endpoint owners. The service is private until all host checks succeed.
    pub fn with_canonical_discovery<T, E>(
        store: Arc<Store>,
        model: RuntimeModel,
        native_session_observe_owner: bool,
        assurance: Vec<connect_protocol::user_delegation::UserAssuranceRule>,
        discover: impl FnOnce(&Store) -> std::result::Result<(connect_store::DiscoveryRuntime, T), E>,
    ) -> std::result::Result<(Arc<Self>, T), E>
    where
        E: From<Error>,
    {
        let mut service = Self::new(store);
        service.install_canonical_assurance(assurance)?;
        let runtime = service.restore_canonical_runtime(model, native_session_observe_owner)?;
        let (discovery, prepared) = discover(&service.store)?;
        Arc::get_mut(&mut service)
            .ok_or_else(Error::storage)?
            .runtime = discovery;
        service.publish_canonical_runtime(runtime)?;
        Ok((service, prepared))
    }

    fn restore_canonical_runtime(
        &self,
        model: RuntimeModel,
        native_session_observe_owner: bool,
    ) -> Result<Arc<canonical_runtime::Runtime>> {
        if self.canonical_runtime.get().is_some() || self.store.has_session_journal() {
            return Err(Error::new(
                "conflict",
                "Runtime journal is already installed",
            ));
        }
        canonical_runtime::Runtime::with_control_owners(
            self.store.clone(),
            self.control_owners.clone(),
            model,
            native_session_observe_owner,
        )
    }

    fn publish_canonical_runtime(&self, runtime: Arc<canonical_runtime::Runtime>) -> Result<()> {
        runtime
            .journal_changes
            .set(self.changed.clone())
            .map_err(|_| Error::storage())?;
        let signal: Arc<dyn connect_store::StoreChangeSignal> = self.changed.clone();
        self.store.register_store_changes(&signal)?;
        self.store
            .install_routed_assistant_hosts(&self.runtime.endpoints)?;
        self.canonical_runtime
            .set(runtime.clone())
            .map_err(|_| Error::new("conflict", "Canonical runtime is already installed"))?;
        if tokio::runtime::Handle::try_current().is_ok() {
            runtime.ensure_native_recovery_worker()?;
        }
        Ok(())
    }

    /// The immutable chart installed for live Session decisions.
    pub fn canonical_runtime_model(&self) -> Option<RuntimeModel> {
        self.canonical_runtime.get().map(|runtime| runtime.model)
    }
    /// Protected startup composition only. Registration creates no Endpoint,
    /// principal, route or Session grant. Public commands cannot call this hook.
    pub fn install_canonical_transport(
        &self,
        adapter: Arc<dyn rvoip_core::adapter::ConnectionAdapter>,
    ) -> Result<()> {
        let runtime = self.canonical_runtime.get().ok_or_else(Error::forbidden)?;
        let closed = runtime
            .host_configuration_closed
            .lock()
            .map_err(|_| Error::storage())?;
        let flags = adapter.lifecycle_capabilities();
        if *closed
            || runtime.stop.is_cancelled()
            || !flags.supports_fail_closed_inbound()
            || !flags.staged_outbound_activation
        {
            return Err(Error::forbidden());
        }
        runtime
            .core
            .register(adapter)
            .map_err(|_| Error::new("conflict", "Canonical transport registration refused"))
    }
    /// Whether a native adapter still holds the route of this runtime
    /// connection: the question the runtime itself asks before it gives a
    /// call back. An observation for diagnosis and for conformance tests
    /// only. It retains nothing and grants nothing. Product code must not
    /// decide anything from it and must not ask it again and again, and it
    /// stays out of every transport. `Some(false)` for a route that is gone
    /// or was never known, `None` without a runtime.
    pub fn canonical_native_connection_live(&self, connection: &str) -> Option<bool> {
        let id = rvoip_core::ids::ConnectionId::from_string(connection.to_owned());
        self.canonical_runtime
            .get()
            .map(|runtime| runtime.native_connection_live(&id))
    }
    pub fn canonical_runtime_snapshot(&self) -> Option<CanonicalRuntimeSnapshot> {
        self.canonical_runtime
            .get()
            .map(|runtime| runtime.snapshot())
    }

    /// Count exact physical aliases retained by the private audio registry.
    #[cfg(feature = "test-support")]
    pub fn private_audio_endpoints_for_test(&self) -> Result<usize> {
        self.canonical_runtime
            .get()
            .ok_or_else(Error::forbidden)?
            .media
            .private_audio_endpoints_for_test()
    }

    /// Where the live Session has this consultation, by its chart name, and
    /// who is in it: on hold, agent, consultant.
    #[cfg(feature = "test-support")]
    pub fn live_consultation_for_test(
        &self,
        session: &str,
        consultation: &str,
    ) -> Result<Option<(&'static str, [String; 3])>> {
        self.canonical_runtime
            .get()
            .ok_or_else(Error::forbidden)?
            .live_consultation_for_test(session, consultation)
    }

    /// Observe the installed private route epochs without acquiring authority
    /// or retaining their owners. Called only between fixture control steps.
    #[cfg(feature = "test-support")]
    pub fn private_audio_routes_for_test(&self, connection: &str) -> Result<serde_json::Value> {
        self.canonical_runtime
            .get()
            .ok_or_else(Error::forbidden)?
            .media
            .private_audio_routes_for_test(connection)
    }

    /// Bounded observations from this installed Core, for trusted server
    /// composition. The counter source retains no route or permission grant.
    pub fn canonical_runtime_media_diagnostics(
        &self,
    ) -> Option<Arc<rvoip_core::media_diagnostics::MediaDiagnostics>> {
        self.canonical_runtime
            .get()
            .map(|runtime| runtime.core.media_diagnostics())
    }
    /// Drop only eligible dedicated routing hints on this actual physical source.
    /// The counter proves loss; journal, native IO and authorization are untouched.
    #[cfg(feature = "test-support")]
    pub fn suppress_canonical_reconciliation_hints_for_test(
        &self,
        connection_id: &str,
    ) -> Result<Arc<std::sync::atomic::AtomicUsize>> {
        self.canonical_runtime
            .get()
            .ok_or_else(Error::forbidden)?
            .suppress_reconciliation_hints_for_test(connection_id)
    }
    /// The next `count` acceptances of a control are answered as if the
    /// writer had given their group back. Returns how many are still to come.
    #[cfg(feature = "test-support")]
    pub fn lose_control_groups_for_test(&self, count: Option<usize>) -> Result<usize> {
        let runtime = self.canonical_runtime.get().ok_or_else(Error::forbidden)?;
        if let Some(count) = count {
            runtime.lost_control_groups.arm(count);
        }
        Ok(runtime.lost_control_groups.left())
    }
    /// The same for a control's second save, the mark before dispatch.
    #[cfg(feature = "test-support")]
    pub fn lose_control_marks_for_test(&self, count: Option<usize>) -> Result<usize> {
        let runtime = self.canonical_runtime.get().ok_or_else(Error::forbidden)?;
        if let Some(count) = count {
            runtime.lost_control_marks.arm(count);
        }
        Ok(runtime.lost_control_marks.left())
    }
    /// The next device move is carried out and its outcome saved, and its
    /// owner is told, but the Session's published connections stay
    /// unsettled until the returned sender is used or dropped.
    #[cfg(feature = "test-support")]
    pub fn hold_move_settlement_for_test(&self) -> Result<std::sync::mpsc::Sender<()>> {
        let runtime = self.canonical_runtime.get().ok_or_else(Error::forbidden)?;
        let owner = runtime.session_owner.get().ok_or_else(Error::forbidden)?;
        Ok(owner.hold_next_move_settlement())
    }
    /// How many further handoff switches meet a busy Session model. Zero
    /// after a run proves that each one was really refused and retried.
    #[cfg(feature = "test-support")]
    pub fn busy_handoff_cuts_for_test(&self) -> Result<Arc<std::sync::atomic::AtomicUsize>> {
        Ok(self
            .canonical_runtime
            .get()
            .ok_or_else(Error::forbidden)?
            .busy_handoff_cuts
            .clone())
    }
    /// Stop every following tone here until the gate is released.
    #[cfg(feature = "test-support")]
    pub fn stop_tones_for_test(&self, stop: ToneStop) -> Result<Arc<ToneGate>> {
        let runtime = self.canonical_runtime.get().ok_or_else(Error::forbidden)?;
        let gate = ToneGate::new(stop);
        *runtime.tone_gate.lock().unwrap() = Some(gate.clone());
        Ok(gate)
    }
    /// Faults inside the next consultation, return or handoff switch.
    #[cfg(feature = "test-support")]
    pub fn switch_faults_for_test(&self) -> Result<Arc<SwitchFaults>> {
        let runtime = self.canonical_runtime.get().ok_or_else(Error::forbidden)?;
        Ok(runtime.media.switch_faults.clone())
    }
    /// How many further Connections meet a busy route map at their first
    /// registration. Zero after a run proves that each one was refused.
    #[cfg(feature = "test-support")]
    pub fn busy_first_media_routes_for_test(&self) -> Result<Arc<std::sync::atomic::AtomicUsize>> {
        Ok(self
            .canonical_runtime
            .get()
            .ok_or_else(Error::forbidden)?
            .media
            .busy_first_routes_for_test())
    }
    /// Keep the Core Session of this conversation held, for `hold`, while its
    /// next browser start takes the last reading before it is recorded ready.
    #[cfg(feature = "test-support")]
    pub fn hold_session_at_browser_start_for_test(
        &self,
        conversation: &str,
        hold: std::time::Duration,
    ) -> Result<()> {
        let runtime = self.canonical_runtime.get().ok_or_else(Error::forbidden)?;
        runtime.held_start.arm(conversation, hold);
        Ok(())
    }
    /// Whether that hold still waits for a browser start.
    #[cfg(feature = "test-support")]
    pub fn session_hold_at_browser_start_pending_for_test(&self) -> Result<bool> {
        let runtime = self.canonical_runtime.get().ok_or_else(Error::forbidden)?;
        Ok(runtime.held_start.armed())
    }
    /// Something else uses the Store, for `hold`, from the moment at which the
    /// next person answers a private consultation.
    #[cfg(feature = "test-support")]
    pub fn hold_store_at_next_answer_for_test(&self, hold: std::time::Duration) -> Result<()> {
        let runtime = self.canonical_runtime.get().ok_or_else(Error::forbidden)?;
        runtime.busy_answer.arm(hold);
        Ok(())
    }
    /// Whether that hold still waits for an answer.
    #[cfg(feature = "test-support")]
    pub fn store_hold_at_next_answer_pending_for_test(&self) -> Result<bool> {
        let runtime = self.canonical_runtime.get().ok_or_else(Error::forbidden)?;
        Ok(runtime.busy_answer.armed())
    }
    /// Actual Core metadata for isolated contention tests; grants no IO authority.
    #[cfg(feature = "test-support")]
    pub fn canonical_session_metadata_for_test(
        &self,
        session_id: &str,
    ) -> Result<
        Arc<
            rvoip_core::staged_streams::metadata_release::ReleaseRwLock<
                rvoip_core::session::Session,
            >,
        >,
    > {
        let runtime = self.canonical_runtime.get().ok_or_else(Error::forbidden)?;
        let session = runtime
            .core
            .session(&rvoip_core::ids::SessionId::from_string(session_id))
            .ok_or_else(Error::forbidden)?;
        Ok(session)
    }
    /// Be a Session change of one conversation for a set time, as a command
    /// that holds the conversation's Session state is. Reads of the
    /// conversation meet it; sound does not.
    #[cfg(feature = "test-support")]
    pub async fn hold_session_change_for_test(
        &self,
        conversation_id: &str,
        time: std::time::Duration,
    ) -> Result<()> {
        let runtime = self.canonical_runtime.get().ok_or_else(Error::forbidden)?;
        let writer = runtime
            .membership_writer()
            .map_err(|_| Error::forbidden())?;
        if writer
            .host
            .hold_change_for_test(conversation_id, time)
            .await
        {
            Ok(())
        } else {
            Err(Error::forbidden())
        }
    }

    /// How many sound packets of one native connection have reached the server
    /// so far, whether they were let in or refused. A packet is counted once,
    /// after the time of its arrival was taken.
    #[cfg(feature = "test-support")]
    pub fn native_packets_arrived_for_test(
        &self,
        session_id: &str,
        connection_id: &str,
    ) -> Result<u64> {
        let runtime = self.canonical_runtime.get().ok_or_else(Error::forbidden)?;
        let origins = runtime
            .media
            .scene_origins(session_id)
            .map_err(|_| Error::forbidden())?;
        let origin = origins
            .iter()
            .find(|origin| origin.connection_id() == connection_id)
            .ok_or_else(Error::forbidden)?;
        let id = rvoip_core::ids::ConnectionId::from_string(origin.runtime_connection_id());
        let counted = runtime
            .connection_native_adapter(&id)?
            .media_counters(&id)
            .ok_or_else(Error::forbidden)?
            .snapshot();
        Ok(counted.ingress_accepted + counted.ingress_rejected)
    }

    /// Be the other change that one connection in a call is in the middle of,
    /// such as a credential renewal, until the returned permit is dropped.
    #[cfg(feature = "test-support")]
    pub fn hold_media_transition_for_test(
        &self,
        session_id: &str,
        connection_id: &str,
    ) -> Result<tokio::sync::OwnedSemaphorePermit> {
        let runtime = self.canonical_runtime.get().ok_or_else(Error::forbidden)?;
        let origins = runtime
            .media
            .scene_origins(session_id)
            .map_err(|_| Error::forbidden())?;
        let origin = origins
            .iter()
            .find(|origin| origin.connection_id() == connection_id)
            .ok_or_else(Error::forbidden)?;
        runtime
            .core
            .hold_staged_member_transition_for_test(
                &rvoip_core::ids::SessionId::from_string(session_id),
                &rvoip_core::ids::ConnectionId::from_string(origin.runtime_connection_id()),
            )
            .map_err(|_| Error::new("authority-busy", "Another change is under way"))
    }
    /// Observe exact staged controller/ports/codec lifetime without retaining
    /// any strong media owner. The canonical server stays live in these tests.
    #[cfg(feature = "test-support")]
    pub fn canonical_staged_media_weak_owners_for_test(
        &self,
        session_id: &str,
        runtime_connection_id: &str,
    ) -> Result<
        Vec<(
            &'static str,
            std::sync::Weak<dyn std::any::Any + Send + Sync>,
        )>,
    > {
        use rvoip_core::orchestrator::participant_control::ParticipantControlError;
        use rvoip_core::staged_streams::StreamControlError;
        let runtime = self.canonical_runtime.get().ok_or_else(Error::forbidden)?;
        runtime
            .core
            .staged_media_weak_owners_for_test(
                &rvoip_core::ids::SessionId::from_string(session_id),
                &rvoip_core::ids::ConnectionId::from_string(runtime_connection_id),
            )
            .map_err(|error| match error {
                ParticipantControlError::Media(StreamControlError::MetadataBusy) => {
                    Error::new("authority-busy", "The original media metadata is busy")
                }
                _ => Error::forbidden(),
            })
    }

    /// Arm bounded numeric audio observations for precisely two existing
    /// physical controllers. The returned owner contains only weak identities.
    #[cfg(feature = "test-support")]
    pub fn canonical_paused_audio_diagnostic_for_test(
        &self,
        retained_runtime_id: &str,
        target_runtime_id: &str,
    ) -> Result<rvoip_core::staged_streams::audio_diagnostic::AudioDiagnostics> {
        use rvoip_core::ids::ConnectionId;
        use rvoip_core::staged_streams::{audio_diagnostic, StreamControlError};
        let runtime = self.canonical_runtime.get().ok_or_else(Error::forbidden)?;
        let retained =
            runtime.connection_media_controller(&ConnectionId::from_string(retained_runtime_id))?;
        let target =
            runtime.connection_media_controller(&ConnectionId::from_string(target_runtime_id))?;
        audio_diagnostic::arm(&[retained, target]).map_err(|error| match error {
            StreamControlError::MetadataBusy => {
                Error::new("authority-busy", "The diagnostic metadata is busy")
            }
            _ => Error::forbidden(),
        })
    }

    /// Hold live Session hints after their events commit. The guard grants no
    /// authority. Acquiring it again waits for the hints already being sent.
    #[cfg(feature = "test-support")]
    pub async fn hold_session_hints_for_test(&self) -> Result<tokio::sync::OwnedMutexGuard<()>> {
        let runtime = self.canonical_runtime.get().ok_or_else(Error::forbidden)?;
        let hints = runtime.membership_writer()?.delivery.hints.clone();
        Ok(hints.lock_owned().await)
    }

    /// The queue of committed invitation decisions takes nothing while `full`.
    #[cfg(feature = "test-support")]
    pub fn fill_decision_queue_for_test(&self, full: bool) -> Result<()> {
        let runtime = self.canonical_runtime.get().ok_or_else(Error::forbidden)?;
        let delivery = &runtime.membership_writer()?.delivery;
        delivery
            .decisions_full
            .store(full, std::sync::atomic::Ordering::SeqCst);
        Ok(())
    }

    /// Hold only the actual role coordinator for an isolated scheduler-delay
    /// fixture. This grants no authority and does not hold a packet IO fence.
    #[cfg(feature = "test-support")]
    pub async fn hold_canonical_roles_for_test(
        &self,
        session: &str,
    ) -> Result<Box<dyn std::any::Any + Send>> {
        let runtime = self.canonical_runtime.get().ok_or_else(Error::forbidden)?;
        Ok(Box::new(
            runtime.role_scopes.session(session)?.lock_owned().await,
        ))
    }
    /// Observe exact registry retirement only. This grants no resource authority.
    #[cfg(feature = "test-support")]
    pub fn canonical_replacement_preparation_registered_for_test(
        &self,
        record: &str,
    ) -> Result<bool> {
        let runtime = self.canonical_runtime.get().ok_or_else(Error::forbidden)?;
        let registered = runtime
            .replacements
            .lock()
            .map_err(|_| Error::storage())?
            .contains_key(record);
        Ok(registered)
    }

    #[cfg(feature = "test-support")]
    pub fn canonical_replacement_weak_owners_for_test(
        &self,
        record: &str,
    ) -> Result<Vec<std::sync::Weak<dyn std::any::Any + Send + Sync>>> {
        self.canonical_runtime
            .get()
            .ok_or_else(Error::forbidden)?
            .media
            .replacement_weak_owners_for_test(record)
    }

    /// Observe the exact pending continuation's fresh domain refusal without
    /// returning a grant or publishing any media. Test support only.
    #[cfg(feature = "test-support")]
    pub fn canonical_replacement_continuation_refusal_for_test(
        &self,
        record: &str,
    ) -> Result<String> {
        self.canonical_runtime
            .get()
            .ok_or_else(Error::forbidden)?
            .media
            .replacement_continuation_refusal_for_test(record)
    }

    /// Hold the actual scene coordinator from the caller's bounded test
    /// future. No task, application proof or grant is created by this hook.
    #[cfg(feature = "test-support")]
    pub async fn with_canonical_replacement_coordinator_for_test<F, P, T>(
        &self,
        sessions: &[&str],
        hold: F,
    ) -> Result<T>
    where
        F: FnOnce() -> P,
        P: std::future::Future<Output = T>,
    {
        let runtime = self.canonical_runtime.get().ok_or_else(Error::forbidden)?;
        let mut roles = Vec::new();
        for session in sessions.iter().collect::<std::collections::BTreeSet<_>>() {
            roles.push(runtime.role_scopes.session(session)?.lock_owned().await);
        }
        Ok(hold().await)
    }

    /// Pause one original worker after actual movement and release of its
    /// current media readers, before metadata capture. Test support only.
    #[cfg(feature = "test-support")]
    pub fn pause_canonical_replacement_projection_for_test(
        &self,
        record: &str,
    ) -> Result<crate::canonical_media::continuation_fixture::ReplacementProjectionPause> {
        self.canonical_runtime
            .get()
            .ok_or_else(Error::forbidden)?
            .media
            .pause_replacement_projection_for_test(record, false)
    }

    /// Keep the real packet epochs through a paused physical cut and
    /// deliberately lose the first acknowledgement of that record's finish.
    #[cfg(feature = "test-support")]
    pub fn pause_canonical_sip_cut_for_test(
        &self,
        operation: &str,
    ) -> Result<canonical_media_projection_fixture::ReplacementProjectionPause> {
        self.canonical_runtime
            .get()
            .ok_or_else(Error::forbidden)?
            .media
            .pause_replacement_projection_for_test(&format!("sip-cut:{operation}"), false)
    }

    /// Pause one move just before it looks at Core's participants, so that a
    /// test can hold them there.
    #[cfg(feature = "test-support")]
    pub fn pause_canonical_core_reservation_for_test(
        &self,
        operation: &str,
    ) -> Result<canonical_media_projection_fixture::ReplacementProjectionPause> {
        self.canonical_runtime
            .get()
            .ok_or_else(Error::forbidden)?
            .media
            .pause_replacement_projection_for_test(&format!("core-reservation:{operation}"), false)
    }

    /// Pause one physically selected SIP programme before ordinary packet
    /// enrollment, after the retained controllers' stream revisions settle.
    #[cfg(feature = "test-support")]
    pub fn pause_canonical_telephone_programme_enrollment_for_test(
        &self,
        operation_id: &str,
    ) -> Result<canonical_media_projection_fixture::ReplacementProjectionPause> {
        self.canonical_runtime
            .get()
            .ok_or_else(Error::forbidden)?
            .media
            .pause_replacement_projection_for_test(
                &format!("telephone-programme-enrollment:{operation_id}"),
                false,
            )
    }

    /// Pause one transfer after its phone leg is muted and before Core
    /// activates that leg against the rest of the call.
    #[cfg(feature = "test-support")]
    pub fn pause_canonical_telephone_muted_activation_for_test(
        &self,
        operation_id: &str,
    ) -> Result<canonical_media_projection_fixture::ReplacementProjectionPause> {
        self.canonical_runtime
            .get()
            .ok_or_else(Error::forbidden)?
            .media
            .pause_replacement_projection_for_test(
                &format!("telephone-muted-activation:{operation_id}"),
                false,
            )
    }

    /// Let Core finish its own hang-up of a transfer's phone before the
    /// transfer asks for the same hang-up. Nothing is paused: the transfer
    /// waits for the result of Core's cleanup and then goes on.
    #[cfg(feature = "test-support")]
    pub fn let_core_end_canonical_telephone_first_for_test(
        &self,
        operation_id: &str,
    ) -> Result<()> {
        self.canonical_runtime
            .get()
            .ok_or_else(Error::forbidden)?
            .media
            .pause_replacement_projection_for_test(
                &format!("telephone-core-ends-first:{operation_id}"),
                false,
            )
            .map(|_| ())
    }

    /// Pause one installed public video release before its original WSS send.
    /// The Core cut is already visible and its transient readers are gone.
    #[cfg(feature = "test-support")]
    pub fn pause_canonical_receiver_video_release_for_test(
        &self,
        record: &str,
    ) -> Result<canonical_media_projection_fixture::ReplacementProjectionPause> {
        self.canonical_runtime
            .get()
            .ok_or_else(Error::forbidden)?
            .media
            .pause_replacement_projection_for_test(
                &format!("receiver-video-release:{record}"),
                false,
            )
    }

    /// Pause the original signed rotation after its actual Core publications
    /// and before the first durable applied-write attempt.
    #[cfg(feature = "test-support")]
    pub fn pause_canonical_native_credential_refresh_projection_for_test(
        &self,
        connection_id: &str,
    ) -> Result<canonical_media_projection_fixture::ReplacementProjectionPause> {
        self.canonical_runtime
            .get()
            .ok_or_else(Error::forbidden)?
            .media
            .pause_replacement_projection_for_test(
                &format!("credential-refresh:{connection_id}"),
                false,
            )
    }

    /// Pause an exact refresh after staging but before its durable Begin.
    #[cfg(feature = "test-support")]
    pub fn pause_canonical_native_credential_refresh_begin_for_test(
        &self,
        connection_id: &str,
    ) -> Result<canonical_media_projection_fixture::ReplacementProjectionPause> {
        self.canonical_runtime
            .get()
            .ok_or_else(Error::forbidden)?
            .media
            .pause_replacement_projection_for_test(
                &format!("credential-refresh-begin:{connection_id}"),
                false,
            )
    }

    /// Pause an exact refresh just before one of its steps: `selection`,
    /// `ordinary`, `private` or `install`. With `-busy` behind the step, enter
    /// only after a lock in use refused it.
    #[cfg(feature = "test-support")]
    pub fn pause_canonical_native_credential_refresh_step_for_test(
        &self,
        connection_id: &str,
        step: &str,
    ) -> Result<canonical_media_projection_fixture::ReplacementProjectionPause> {
        self.canonical_runtime
            .get()
            .ok_or_else(Error::forbidden)?
            .media
            .pause_replacement_projection_for_test(
                &format!("credential-refresh-{step}:{connection_id}"),
                false,
            )
    }

    /// Own the live control metadata of one connection as another holder
    /// would, until the returned value drops.
    #[cfg(feature = "test-support")]
    pub fn hold_canonical_connection_metadata_for_test(
        &self,
        runtime_connection_id: &str,
    ) -> Result<impl Sized + Send> {
        let id = rvoip_core::ids::ConnectionId::from_string(runtime_connection_id);
        let controller = self
            .canonical_runtime
            .get()
            .ok_or_else(Error::forbidden)?
            .connection_native_adapter(&id)?
            .media_controller(&id)
            .map_err(|_| Error::forbidden())?;
        Ok(canonical_native_streams::selection_probe::hold_metadata(
            controller,
        ))
    }

    /// Enter only after the original attempted Applied write returns Busy.
    #[cfg(feature = "test-support")]
    pub fn pause_canonical_native_credential_refresh_applied_busy_for_test(
        &self,
        connection_id: &str,
    ) -> Result<canonical_media_projection_fixture::ReplacementProjectionPause> {
        self.canonical_runtime
            .get()
            .ok_or_else(Error::forbidden)?
            .media
            .pause_replacement_projection_for_test(
                &format!("credential-refresh-write-busy:{connection_id}"),
                false,
            )
    }

    /// Observe the exact old and new installed route epochs in Native→SIP,
    /// SIP→Native order. This exposes no packet authority or new admission.
    #[cfg(feature = "test-support")]
    pub fn canonical_sip_credential_epochs_for_test(
        &self,
        native_connection_id: &str,
        sip_runtime_connection_id: &str,
    ) -> Result<[(bool, bool); 2]> {
        self.canonical_runtime
            .get()
            .ok_or_else(Error::forbidden)?
            .media
            .staged_sip_credential_epochs_for_test(native_connection_id, sip_runtime_connection_id)
    }

    /// Observe only the actual installed old and successor packet epochs.
    #[cfg(feature = "test-support")]
    pub fn canonical_native_publisher_credential_epochs_for_test(
        &self,
        connection_id: &str,
    ) -> Result<(bool, bool)> {
        self.canonical_runtime
            .get()
            .ok_or_else(Error::forbidden)?
            .media
            .staged_publisher_credential_epochs_for_test(connection_id)
    }

    #[cfg(feature = "test-support")]
    pub fn pause_canonical_private_return_recording_for_test(
        &self,
        operation: &str,
    ) -> Result<canonical_media_projection_fixture::ReplacementProjectionPause> {
        self.canonical_runtime
            .get()
            .ok_or_else(Error::forbidden)?
            .media
            .pause_replacement_projection_for_test(&format!("private-return:{operation}"), false)
    }

    #[cfg(feature = "test-support")]
    pub fn pause_canonical_handoff_recording_for_test(
        &self,
        operation: &str,
    ) -> Result<canonical_media_projection_fixture::ReplacementProjectionPause> {
        self.canonical_runtime
            .get()
            .ok_or_else(Error::forbidden)?
            .media
            .pause_replacement_projection_for_test(&format!("handoff:{operation}"), false)
    }

    /// Pause after durable Capture and before the final ordinary projection.
    #[cfg(feature = "test-support")]
    pub fn pause_canonical_replacement_ordinary_promotion_for_test(
        &self,
        record: &str,
    ) -> Result<canonical_media_projection_fixture::ReplacementProjectionPause> {
        self.canonical_runtime
            .get()
            .ok_or_else(Error::forbidden)?
            .media
            .pause_replacement_projection_for_test(record, true)
    }

    #[cfg(feature = "test-support")]
    pub fn pause_canonical_route_enrollment_for_test(
        &self,
        record: &str,
        boundary: crate::canonical_media::route_enrollment_fixture::RouteEnrollmentBoundary,
    ) -> Result<crate::canonical_media::route_enrollment_fixture::RouteEnrollmentPause> {
        self.canonical_runtime
            .get()
            .ok_or_else(Error::forbidden)?
            .media
            .pause_route_enrollment_for_test(record, boundary)
    }

    /// Inject one adoption-preparation refusal for an exact original record.
    /// The returned flag becomes false only when the injection is consumed.
    /// Test-support only: this cannot grant permission or invoke movement.
    #[cfg(feature = "test-support")]
    pub fn refuse_canonical_replacement_adoption_once_for_test(
        &self,
        record: &str,
    ) -> Result<Arc<std::sync::atomic::AtomicBool>> {
        self.canonical_runtime
            .get()
            .ok_or_else(Error::forbidden)?
            .media
            .refuse_replacement_adoption_once_for_test(record)
    }
    /// Negative-only Data observer installation fault for one original record.
    #[cfg(feature = "test-support")]
    pub fn refuse_canonical_replacement_data_observer_once_for_test(
        &self,
        record: &str,
    ) -> Result<Arc<std::sync::atomic::AtomicBool>> {
        self.canonical_runtime
            .get()
            .ok_or_else(Error::forbidden)?
            .media
            .refuse_data_observer_once_for_test(record)
    }
    /// Retire one actual native controller at the final publication boundary.
    /// Negative-only test support; no wire caller can request this injection.
    #[cfg(feature = "test-support")]
    pub fn retire_canonical_replacement_at_publication_once_for_test(
        &self,
        record: &str,
        runtime_connection: &str,
    ) -> Result<Arc<std::sync::atomic::AtomicBool>> {
        self.arm_canonical_publication_retirement_for_test(
            record,
            runtime_connection,
            RetirementPoint::BeforeSeal,
        )
    }
    /// Stop the sealed target on the writer before the final lifecycle fence.
    #[cfg(feature = "test-support")]
    pub fn retire_canonical_replacement_before_append_once_for_test(
        &self,
        record: &str,
        runtime_connection: &str,
    ) -> Result<Arc<std::sync::atomic::AtomicBool>> {
        self.arm_canonical_publication_retirement_for_test(
            record,
            runtime_connection,
            RetirementPoint::BeforeAppend,
        )
    }
    /// Retire the actual controller after publication ordering, before SQL commit.
    #[cfg(feature = "test-support")]
    pub fn retire_canonical_replacement_during_publication_once_for_test(
        &self,
        record: &str,
        runtime_connection: &str,
    ) -> Result<Arc<std::sync::atomic::AtomicBool>> {
        self.arm_canonical_publication_retirement_for_test(
            record,
            runtime_connection,
            RetirementPoint::DuringAppend,
        )
    }
    #[cfg(feature = "test-support")]
    fn arm_canonical_publication_retirement_for_test(
        &self,
        record: &str,
        runtime_connection: &str,
        point: RetirementPoint,
    ) -> Result<Arc<std::sync::atomic::AtomicBool>> {
        let runtime = self.canonical_runtime.get().ok_or_else(Error::forbidden)?;
        let id = rvoip_core::ids::ConnectionId::from_string(runtime_connection);
        // The exact prepared candidate already has native resources, but need
        // not yet be an admitted Core connection. Read the actual adapters.
        let controller = runtime
            .native_adapters()
            .iter()
            .find_map(|native| native.media_controller(&id).ok())
            .ok_or_else(Error::forbidden)?;
        runtime
            .media
            .retire_replacement_publication_once_for_test(record, controller, point)
    }
    /// Inject one contended registry at the exact held replacement commit owner check.
    #[cfg(feature = "test-support")]
    pub fn arm_canonical_held_registry_probe_for_test(
        &self,
        operation: &str,
    ) -> Result<Arc<std::sync::atomic::AtomicUsize>> {
        self.canonical_runtime
            .get()
            .ok_or_else(Error::forbidden)?
            .media
            .arm_held_registry_probe_for_test(operation)
    }
    /// One bounded test-only real original video-state exclusion, scoped to
    /// this exact operation. Dropping its handle releases the original task.
    #[cfg(feature = "test-support")]
    pub fn arm_canonical_video_preparation_probe_for_test(
        &self,
        operation: &str,
    ) -> Result<canonical_media_projection_fixture::VideoPreparationProbe> {
        self.canonical_runtime
            .get()
            .ok_or_else(Error::forbidden)?
            .media
            .arm_video_preparation_probe_for_test(operation)
    }
    /// Pause one actual Attach/Signal invocation, scoped to the original signed
    /// operation. Test support only; dropping the handle releases its owner.
    #[cfg(feature = "test-support")]
    pub fn arm_canonical_preparation_custody_probe_for_test(
        &self,
        operation: &str,
        phase: canonical_media_projection_fixture::PreparationCustodyPhase,
    ) -> Result<canonical_media_projection_fixture::PreparationCustodyProbe> {
        self.canonical_runtime
            .get()
            .ok_or_else(Error::forbidden)?
            .media
            .arm_preparation_custody_probe_for_test(operation, phase)
    }
    /// Capture exact original private structural observation metadata once.
    /// This grants no IO and does not own or prolong the actual preparation.
    #[cfg(feature = "test-support")]
    pub fn canonical_replacement_audio_observer_for_test(
        &self,
        record: &str,
    ) -> Result<CanonicalReplacementAudioObserverForTest> {
        self.canonical_runtime
            .get()
            .ok_or_else(Error::forbidden)?
            .replacement_audio_observer_for_test(record)
    }
    /// Exclude the ACTUAL participant runtime model state for bounded host
    /// interleaving tests. This creates no policy grant or media readiness.
    #[cfg(feature = "test-support")]
    pub fn with_canonical_control_model_metadata_for_test<T>(
        &self,
        session: &str,
        hold: impl FnOnce() -> T,
    ) -> Result<T> {
        let runtime = self.canonical_runtime.get().ok_or_else(Error::forbidden)?;
        runtime
            .core
            .with_participant_model_state_exclusion_for_test(
                &rvoip_core::ids::SessionId::from_string(session),
                hold,
            )
            .map_err(|_| Error::forbidden())
    }
    /// Compare original replacement-start authority under registry exclusion.
    #[cfg(feature = "test-support")]
    pub fn arm_canonical_start_registry_probe_for_test(
        &self,
        operation: &str,
    ) -> Result<Arc<std::sync::atomic::AtomicUsize>> {
        self.canonical_runtime
            .get()
            .ok_or_else(Error::forbidden)?
            .media
            .arm_held_registry_probe_for_test(&format!("start:{operation}"))
    }
    /// Compare actual original initial-mute dispatch under target-registry exclusion.
    #[cfg(feature = "test-support")]
    pub fn arm_canonical_start_dispatch_probe_for_test(
        &self,
        operation: &str,
    ) -> Result<Arc<std::sync::atomic::AtomicUsize>> {
        self.canonical_runtime
            .get()
            .ok_or_else(Error::forbidden)?
            .media
            .arm_held_registry_probe_for_test(&format!("start-dispatch:{operation}"))
    }
    /// Hold both installed-route writers after verifying the original signed A/V pair.
    #[cfg(feature = "test-support")]
    pub fn with_native_registration_writers_for_test<T>(
        &self,
        ids: [&str; 2],
        sends: [u16; 2],
        receives: [u16; 2],
        hold: impl FnOnce() -> T,
    ) -> Result<T> {
        let [a, b] = ids.map(rvoip_core::ids::ConnectionId::from_string);
        let runtime = self.canonical_runtime.get().ok_or_else(Error::forbidden)?;
        runtime.media.with_native_registration_writers_for_test(
            &runtime.core,
            [&a, &b],
            sends,
            receives,
            hold,
        )
    }
    /// Keep the watcher of one called phone from looking, or let it look again.
    #[cfg(feature = "test-support")]
    pub fn hold_initial_sip_watcher_for_test(&self, id: &str, held: bool) -> Result<()> {
        self.canonical_runtime
            .get()
            .ok_or_else(Error::forbidden)?
            .media
            .hold_initial_sip_watcher_for_test(
                &rvoip_core::ids::ConnectionId::from_string(id),
                held,
            )
    }
    /// Whether the watcher of one called phone is in a turn. After a hold,
    /// "not looking" means no turn that began before the hold is left.
    #[cfg(feature = "test-support")]
    pub fn initial_sip_watcher_looking_for_test(
        &self,
        id: &str,
    ) -> Result<tokio::sync::watch::Receiver<bool>> {
        self.canonical_runtime
            .get()
            .ok_or_else(Error::forbidden)?
            .media
            .initial_sip_watcher_looking_for_test(&rvoip_core::ids::ConnectionId::from_string(id))
    }
    #[cfg(feature = "test-support")]
    pub fn initial_sip_watcher_turns_for_test(&self, id: &str) -> Result<u64> {
        self.canonical_runtime
            .get()
            .ok_or_else(Error::forbidden)?
            .media
            .initial_sip_watcher_turns_for_test(&rvoip_core::ids::ConnectionId::from_string(id))
    }
    #[cfg(feature = "test-support")]
    pub fn with_sip_route_registration_for_test(
        &self,
        id: &str,
        hold: impl FnOnce(),
    ) -> Result<()> {
        self.canonical_runtime
            .get()
            .ok_or_else(Error::forbidden)?
            .media
            .with_sip_route_registration_for_test(
                &rvoip_core::ids::ConnectionId::from_string(id),
                hold,
            )
    }
    /// Actual coordinator metadata only; this exposes no media or control grant.
    #[cfg(feature = "test-support")]
    pub fn with_canonical_media_registry_for_test(&self, hold: impl FnOnce()) -> Result<()> {
        self.canonical_runtime
            .get()
            .ok_or_else(Error::forbidden)?
            .media
            .with_registry_for_test(hold)
    }
    /// Probe the original preparation invocation without starting another effect.
    #[cfg(feature = "test-support")]
    pub fn arm_canonical_preparation_registry_probe_for_test(
        &self,
        operation: &str,
    ) -> Result<Arc<RegistryProbe>> {
        self.canonical_runtime
            .get()
            .ok_or_else(Error::forbidden)?
            .media
            .arm_preparation_registry_probe_for_test(operation)
    }
    /// Actual coordinator metadata only; this exposes no media or control grant.
    #[cfg(feature = "test-support")]
    pub fn with_canonical_media_activation_for_test(
        &self,
        connection_id: &str,
        hold: impl FnOnce(),
    ) -> Result<()> {
        self.canonical_runtime
            .get()
            .ok_or_else(Error::forbidden)?
            .media
            .with_activation_for_test(connection_id, hold)
    }
    /// Actual coordinator metadata only; this exposes no media or control grant.
    #[cfg(feature = "test-support")]
    pub fn canonical_session_role_for_test(
        &self,
        session_id: &str,
        participant_id: &str,
    ) -> Result<Option<rvoip_core::participant::ParticipantRole>> {
        self.canonical_runtime
            .get()
            .ok_or_else(Error::forbidden)?
            .core
            .participant_session_role(
                &rvoip_core::ids::SessionId::from_string(session_id),
                &rvoip_core::ids::ParticipantId::from_string(participant_id),
            )
            .map_err(|_| Error::forbidden())
    }
    /// Hold actual leaf binding metadata for isolated contention tests. The
    /// callback receives no binding, credential or authority object.
    #[cfg(feature = "test-support")]
    pub fn with_canonical_native_binding_for_test(
        &self,
        connection_id: &str,
        hold: impl FnOnce(),
    ) -> Result<()> {
        self.canonical_runtime
            .get()
            .ok_or_else(Error::forbidden)?
            .media
            .with_native_binding_for_test(connection_id, hold)
    }
    /// Hold Core's own metadata of one live Session, as any change of it does.
    #[cfg(feature = "test-support")]
    pub fn with_core_session_held_for_test(
        &self,
        session: &str,
        hold: impl FnOnce(),
    ) -> Result<()> {
        let session = self
            .canonical_runtime
            .get()
            .and_then(|runtime| {
                runtime
                    .core
                    .session(&rvoip_core::ids::SessionId::from_string(session))
            })
            .ok_or_else(Error::forbidden)?;
        let _held = session.write().map_err(|_| Error::storage())?;
        hold();
        Ok(())
    }
    /// Keep a listener busy, as a tone does that it takes long to receive.
    /// The place is given back when the answer is dropped.
    #[cfg(feature = "test-support")]
    pub fn busy_tone_listener_for_test(
        &self,
        session: &str,
        connection: &str,
    ) -> Result<impl Send> {
        let runtime = self.canonical_runtime.get().ok_or_else(Error::forbidden)?;
        let listeners = runtime
            .dtmf_listeners
            .candidates(session)
            .map_err(|_| Error::storage())?;
        let listener = listeners
            .iter()
            .find(|l| l.registration.current() && l.entry.origin.connection_id() == connection)
            .ok_or_else(Error::forbidden)?;
        match listener.order.place() {
            canonical_native_dtmf::order::Place::First(permit) => Ok(permit),
            _ => Err(Error::forbidden()),
        }
    }
    /// Call before closing any transport at server shutdown. Receivers that
    /// a finished device move still serves end here, as a shutdown.
    pub fn end_receiver_drains(&self) {
        if let Some(runtime) = self.canonical_runtime.get() {
            runtime.receiver_drains.shut_down();
        }
    }

    /// Drain the registered adapter's owned work after physical intake stops.
    /// Use one bounded deadline across worker groups and report any
    /// refused or unjoined retirement; physical closure alone is not completion.
    pub async fn drain_canonical_runtime(&self) -> Result<()> {
        self.control_owners.begin_shutdown();
        let mut incomplete = self.drain_session_initialization().await.is_err();
        incomplete |= self.drain_consultation_initialization().await.is_err();
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(3);
        if let Some(runtime) = self.canonical_runtime.get() {
            runtime.stop.cancel();
            // Stop publication and join the independently owned watcher before
            // reporting cleanup. This mutex is taken only during teardown.
            let watcher = runtime
                .media_authorization_watcher
                .lock()
                .unwrap_or_else(|poison| {
                    incomplete = true;
                    poison.into_inner()
                })
                .take();
            if let Some(mut watcher) = watcher {
                incomplete |= watcher.shutdown().is_err();
            }
            let worker = runtime
                .native_recovery_worker
                .lock()
                .unwrap_or_else(|poison| {
                    incomplete = true;
                    poison.into_inner()
                })
                .take();
            if let Some(mut worker) = worker {
                match tokio::time::timeout_at(deadline, &mut worker).await {
                    Ok(Ok(())) => (),
                    Ok(Err(_)) => incomplete = true,
                    Err(_) => {
                        incomplete = true;
                        worker.abort();
                        let _ = worker.await;
                    }
                }
            }
            let worker = {
                runtime
                    .session_lifecycle_worker
                    .lock()
                    .unwrap_or_else(|poison| {
                        incomplete = true;
                        poison.into_inner()
                    })
                    .take()
            };
            if let Some(mut worker) = worker {
                match tokio::time::timeout_at(deadline, &mut worker).await {
                    Ok(Ok(())) => (),
                    Ok(Err(_)) => incomplete = true,
                    Err(_) => {
                        incomplete = true;
                        worker.abort();
                        let _ = worker.await;
                    }
                }
            }
            let worker = {
                runtime
                    .session_reconnect_worker
                    .lock()
                    .unwrap_or_else(|poison| {
                        incomplete = true;
                        poison.into_inner()
                    })
                    .take()
            };
            if let Some(mut worker) = worker {
                match tokio::time::timeout_at(deadline, &mut worker).await {
                    Ok(Ok(())) => (),
                    Ok(Err(_)) => incomplete = true,
                    Err(_) => {
                        incomplete = true;
                        worker.abort();
                        let _ = worker.await;
                    }
                }
            }

            if tokio::time::timeout_at(deadline, runtime.core.drain_prepared_outbound_connections())
                .await
                .is_err()
            {
                incomplete = true;
                tracing::debug!(target: "connect_service::canonical_runtime_drain", stage = "prepared-core", "Original shutdown deadline expired");
            }
            let mut work = {
                std::mem::take(&mut *runtime.work.lock().unwrap_or_else(|poison| {
                    incomplete = true;
                    poison.into_inner()
                }))
            };
            let settled = tokio::time::timeout_at(deadline, async {
                let mut joined = true;
                while let Some(result) = work.join_next().await {
                    joined &= result.is_ok();
                }
                joined
            })
            .await;
            if !matches!(settled, Ok(true)) {
                incomplete = true;
                tracing::debug!(target: "connect_service::canonical_runtime_drain", stage = "native-workers", deadline_expired = settled.is_err(), retained_tasks = work.len(), "Original worker join remains incomplete");
                work.abort_all();
                while work.join_next().await.is_some() {}
            }
            if !runtime.drain_control_polls(deadline).await {
                incomplete = true;
                tracing::debug!(target: "connect_service::canonical_runtime_drain", stage = "control-polls", "Original control poll retirement remains incomplete");
            }
            // All operation futures are joined (or their original owners
            // reaped) before removing fatal cleanup payloads from this SAME
            // admitted container. Never drop a payload under its container lock.
            let failed_posts = runtime
                .consultation_jobs
                .lock()
                .unwrap_or_else(|poison| {
                    incomplete = true;
                    poison.into_inner()
                })
                .take_failed();
            if !failed_posts.is_empty() {
                incomplete = true;
            }
            for failed in failed_posts {
                failed.report_and_release();
            }
            let unsettled = runtime
                .consultation_jobs
                .lock()
                .unwrap_or_else(|poison| {
                    incomplete = true;
                    poison.into_inner()
                })
                .take_observed();
            if !unsettled.is_empty() {
                incomplete = true;
            }
            for actual in unsettled {
                actual.report_and_release();
            }
            let begins = runtime
                .consultation_jobs
                .lock()
                .unwrap_or_else(|poison| {
                    incomplete = true;
                    poison.into_inner()
                })
                .take_unconfirmed_begin();
            if !begins.is_empty() {
                incomplete = true;
            }
            for outcome in begins {
                outcome.report_and_release();
            }
            if runtime
                .retirement_failed
                .load(std::sync::atomic::Ordering::Acquire)
            {
                incomplete = true;
                tracing::debug!(target: "connect_service::canonical_runtime_drain", stage = "retirement-failed", "A retained original worker reported retirement failure");
            }
            let telephone = runtime
                .telephone
                .lock()
                .unwrap_or_else(|poison| {
                    incomplete = true;
                    poison.into_inner()
                })
                .clone();
            if let Some(telephone) = telephone {
                if !matches!(
                    tokio::time::timeout_at(deadline, telephone.adapter.drain()).await,
                    Ok(Ok(()))
                ) {
                    incomplete = true;
                    tracing::debug!(target:"connect_service::telephone_replacement", "Telephone adapter drain remains incomplete");
                }
            }
            if let Err(error) = runtime
                .core
                .drain_connection_lifecycle_tasks_until(deadline)
                .await
            {
                incomplete = true;
                tracing::debug!(target: "connect_service::canonical_runtime_drain", stage = "core-lifecycle", ?error, retained_tasks = runtime.core.connection_lifecycle_task_count(), "Original lifecycle drain remains incomplete");
            }
            // ConferenceTask keeps custody through cancelled or concurrent joins.
            // Shut down its scheduler only after every original guarded worker has joined.
            if runtime
                .core
                .drain_guarded_conference_workers_until(deadline)
                .await
                .is_ok()
            {
                incomplete |= !matches!(
                    tokio::time::timeout_at(deadline, runtime.guarded_media.join()).await,
                    Ok(Ok(()))
                );
            } else {
                incomplete = true;
            }
            let native_egress = runtime
                .native_egress
                .lock()
                .unwrap_or_else(|poison| {
                    incomplete = true;
                    poison.into_inner()
                })
                .take();
            if let Some(native_egress) = native_egress {
                incomplete |= native_egress.join().await.is_err();
            }
            if let Some(owner) = runtime.session_owner.get() {
                incomplete |= !owner.shutdown_until(deadline).await;
            }
            // The periodic owner has joined and original physical/query users
            // are drained. At most four read-only closes, no query, no held
            // registry/authority guard, no detached or cancellable child task.
            // This synchronous final poll uses the SAME original cutoff; late
            // completion is a failed drain, never a renewed cleanup budget.
            if tokio::time::Instant::now() >= deadline
                || !matches!(self.store.reap_idle_packet_observers(), Ok(true))
                || tokio::time::Instant::now() > deadline
            {
                incomplete = true;
                tracing::debug!(target: "connect_service::canonical_runtime_drain", stage = "packet-observers", "Original observer retirement remains incomplete");
            }
        }
        incomplete |= !self.control_owners.drain_effects_until(deadline).await;
        if incomplete {
            Err(Error::new(
                "shutdown-incomplete",
                "Canonical runtime did not fully retire its owned work",
            ))
        } else {
            Ok(())
        }
    }
    /// A completed Session end returns its SessionControl result. An
    /// unresolved end returns the original DurableOperation for observation.
    pub async fn execute(&self, credential_id: String, operation: Operation) -> Result<Outcome> {
        self.execute_with_expiry(credential_id, operation, None)
            .await
    }

    /// Register the wake hint before journal catch-up. Only a committed journal
    /// read proves delivery; wake hints may be coalesced or absent after restart.
    async fn execute_with_expiry(
        &self,
        credential_id: String,
        operation: Operation,
        expires: Option<i64>,
    ) -> Result<Outcome> {
        if matches!(operation, Operation::Close { .. }) && self.canonical_runtime.get().is_some() {
            return self
                .runtime_close_conversation(credential_id, operation, None, expires)
                .await;
        }
        if let Operation::SessionControl { request } = &operation {
            if expires.is_some_and(|t| chrono::Utc::now().timestamp() >= t) {
                return Err(Error::forbidden());
            }
            let record = self
                .session_until(credential_id, request.clone(), None, None, None, expires)
                .await?;
            return serde_json::from_value(record.result.ok_or_else(Error::storage)?)
                .map_err(|_| Error::storage());
        }
        if let Operation::Task { request } = operation {
            return self
                .execute_task(credential_id, *request)
                .await
                .map(|outcome| Outcome::Task(Box::new(outcome)));
        }
        let wake = self.changed.notified();
        tokio::pin!(wake);
        wake.as_mut().enable();
        let mut result = self.run(credential_id.clone(), operation.clone()).await;
        if let Ok(Outcome::Health {
            readiness,
            operational,
            ..
        }) = &mut result
        {
            *readiness = Some(self.readiness.snapshot());
            // Only the current Store administrator branch creates this field.
            if let Some(snapshot) = operational {
                snapshot.runtime = self
                    .canonical_runtime
                    .get()
                    .and_then(|runtime| runtime.operational_resources());
                snapshot.resource_pools = self.readiness.resource_pool_snapshot();
                crate::runtime_retention::observe(
                    self.canonical_runtime.get().map(Arc::as_ref),
                    &self.store,
                );
            }
        }
        if let (
            Operation::SessionObservations { query, .. },
            Ok(Outcome::SessionObservations(page)),
        ) = (&operation, &result)
        {
            if query.wait_ms > 0
                && page.observations.is_empty()
                && !page.resync_required
                && !page.has_more
            {
                let remaining = page
                    .expires_at
                    .saturating_sub(chrono::Utc::now().timestamp())
                    .max(0) as u64
                    * 1000;
                let mut retry = operation.clone();
                if let Operation::SessionObservations { query, .. } = &mut retry {
                    query.after = Some(page.cursor.clone());
                }
                #[cfg(test)]
                if let Some((reached, release)) = &self.wait_boundary {
                    reached.wait().await;
                    release.wait().await;
                }
                let _ = tokio::time::timeout(
                    std::time::Duration::from_millis(u64::from(query.wait_ms).min(remaining)),
                    wake,
                )
                .await;
                return self.run(credential_id, retry).await;
            }
        }
        if let (
            Operation::ConversationEvents { query, .. },
            Ok(Outcome::ConversationEvents(page)),
        ) = (&operation, &result)
        {
            if query.wait_ms > 0
                && page.events.is_empty()
                && page.snapshot.is_none()
                && !page.resync_required
                && !page.has_more
            {
                let remaining = page
                    .expires_at
                    .unwrap_or(0)
                    .saturating_sub(chrono::Utc::now().timestamp())
                    .max(0) as u64
                    * 1000;
                let mut retry = operation.clone();
                if let Operation::ConversationEvents { query, .. } = &mut retry {
                    query.lease = page.lease.clone();
                }
                #[cfg(test)]
                if let Some((reached, release)) = &self.wait_boundary {
                    reached.wait().await;
                    release.wait().await;
                }
                let _ = tokio::time::timeout(
                    std::time::Duration::from_millis(u64::from(query.wait_ms).min(remaining)),
                    wake,
                )
                .await;
                return self.run(credential_id, retry).await;
            }
        }
        if let Operation::Inbox {
            cursor: previous,
            wait_ms,
            ..
        } = &operation
        {
            if *wait_ms > 0
                && matches!(&result, Ok(Outcome::Inbox {events,cursor}) if events.is_empty() && cursor == previous)
            {
                #[cfg(test)]
                if let Some((reached, release)) = &self.wait_boundary {
                    reached.wait().await;
                    release.wait().await;
                }
                let _ = tokio::time::timeout(
                    std::time::Duration::from_millis(u64::from(*wait_ms)),
                    wake,
                )
                .await;
                return self.run(credential_id, operation).await;
            }
        } else if operation.request_id().is_some() && result.is_ok() {
            self.changed.notify_waiters();
        }
        result
    }
    /// Trusted adapter composition; provider payloads cannot select this handle.
    pub fn publish_session_observation(
        &self,
        source: &connect_store::SessionObservationSource,
        event: &str,
        data: connect_protocol::events::ObservationDraft,
    ) -> Result<String> {
        let id = self
            .store
            .publish_session_observation(source, event, data)?;
        self.changed.notify_waiters();
        Ok(id)
    }
    /// Wake subscribers after connector journal commits; journal reads remain authoritative.
    pub fn notify_changed(&self) {
        self.changed.notify_waiters();
    }
    async fn run(&self, credential_id: String, operation: Operation) -> Result<Outcome> {
        let store = self.store.clone();
        let runtime = self.runtime.clone();
        let kind = if matches!(&operation, Operation::Health {}) {
            runtime_retention::Kind::Health
        } else {
            runtime_retention::Kind::Application
        };
        Self::spawn_application_worker(kind, move || {
            store.execute_with_runtime(&credential_id, &operation, &runtime)
        })
        .await
        .map_err(|_| Error::storage())?
    }
}
impl Service {
    fn handle_body<'a>(
        &'a self,
        context: ApplicationContext,
        envelope: UctpEnvelope,
    ) -> crate::back_reference::Work<'a, std::result::Result<UctpEnvelope, ApplicationError>> {
        Box::pin(async move {
            let result = if envelope.v != rvoip_uctp::UCTP_ENVELOPE_VERSION
                || envelope.msg_type != MessageType::Unknown(REQUEST_TYPE.into())
            {
                Err(Error::new(
                    "invalid-request",
                    "Invalid application envelope",
                ))
            } else {
                match envelope.decode_payload::<Request>() {
                    Ok(request)
                        if request.profile == PROFILE
                            && connect_protocol::application_api::response_kind(
                                &request.operation,
                            )
                            .is_none() =>
                    {
                        Err(Error::new(
                            "unsupported-command",
                            "Use the canonical command API",
                        ))
                    }
                    Ok(request)
                        if request.profile == PROFILE
                            && (envelope.cid.is_none()
                                || envelope.cid.as_deref()
                                    == request.operation.conversation_id()) =>
                    {
                        let operation = request.operation;
                        let exchange_ref = diagnostic_ref(&envelope.id);
                        let logical_ref = operation.request_id().map(diagnostic_ref);
                        let credential_ref = diagnostic_ref(&context.principal.subject);
                        let execution =
                            self.execute_authenticated(context.principal, operation.clone());
                        let waiting = matches!(
                            operation,
                            Operation::Inbox { .. }
                                | Operation::ConversationEvents { .. }
                                | Operation::SessionObservations { .. }
                        ) || matches!(&operation, Operation::Task { request } if request.command.wait_ms().is_some());
                        let result = if waiting {
                            tokio::select! {
                                result = execution => result,
                                _ = context.closed.cancelled() => Err(Error::new("cancelled", "Physical peer closed; resume from the durable cursor")),
                            }
                        } else {
                            execution.await
                        };
                        #[cfg(feature = "test-support")]
                        if result.is_ok() {
                            if let Some(id) = operation.request_id() {
                                connect_store::fault_point("before-ack", id);
                            }
                        }
                        tracing::info!(target:"connect_server::operations",operation=operation.name(),exchange_ref,logical_ref,credential_ref,status=result.as_ref().err().map_or("ok",|e|e.code.as_str()),"application operation completed");
                        result
                    }
                    _ => Err(Error::new("invalid-request", "Invalid application request")),
                }
            };
            let mut response = UctpEnvelope::new(
                MessageType::Unknown(RESULT_TYPE.into()),
                serde_json::to_value(Response {
                    profile: PROFILE.into(),
                    result,
                })
                .map_err(|_| ApplicationError::new(500, "response-encoding"))?,
            );
            response.cid = envelope.cid;
            Ok(response)
        })
    }
}
#[async_trait]
impl ApplicationHandler for Service {
    fn profile(&self) -> &'static str {
        PROFILE
    }
    fn required_scope(&self) -> &'static str {
        REQUIRED_SCOPE
    }
    async fn handle(
        &self,
        context: ApplicationContext,
        envelope: UctpEnvelope,
    ) -> std::result::Result<UctpEnvelope, ApplicationError> {
        self.handle_body(context, envelope).await
    }
    async fn replay(
        &self,
        context: ApplicationContext,
        envelope: UctpEnvelope,
    ) -> std::result::Result<UctpEnvelope, ApplicationError> {
        // The store owns logical deduplication. Replaying reads is harmless;
        // mutations must atomically compare their recorded digest and receipt.
        self.handle(context, envelope).await
    }
}

fn diagnostic_ref(value: &str) -> String {
    use sha2::{Digest, Sha256};
    hex::encode(Sha256::digest(value.as_bytes()))[..16].to_owned()
}

#[cfg(test)]
#[allow(clippy::unwrap_used)] // Panics are deliberate assertions in these fixtures.
mod tests {
    use super::*;
    use connect_protocol::Limits;
    use connect_store::Scope;
    use rvoip_auth_core::BearerValidator;
    #[tokio::test]
    async fn inbox_wait_is_bounded_and_cancelled_with_physical_peer() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(
            Store::initialize(&dir.path().join("state.sqlite3"), Limits::default()).unwrap(),
        );
        let identity = store.create_identity("app").unwrap();
        let key = store
            .issue(
                &identity.id,
                Scope::operator(),
                chrono::Utc::now().timestamp() + 60,
            )
            .unwrap();
        let service = Service::new(store.clone());
        let empty = service.execute(
            key.id.clone(),
            Operation::Inbox {
                cursor: None,
                limit: 100,
                wait_ms: 20,
            },
        );
        assert!(
            matches!(tokio::time::timeout(std::time::Duration::from_secs(1),empty).await.unwrap().unwrap(),Outcome::Inbox {events,..} if events.is_empty())
        );
        let principal = StoreValidator::new(store)
            .validate_principal(&key.token)
            .await
            .unwrap();
        let (outbound, _) = tokio::sync::mpsc::channel(1);
        let closed = tokio_util::sync::CancellationToken::new();
        let context = ApplicationContext {
            principal,
            outbound,
            closed: closed.clone(),
        };
        let envelope = UctpEnvelope::new(
            MessageType::Unknown(REQUEST_TYPE.into()),
            serde_json::to_value(Request::new(Operation::Inbox {
                cursor: None,
                limit: 100,
                wait_ms: 5000,
            }))
            .unwrap(),
        );
        let handler = service.clone();
        let pending = tokio::spawn(async move { handler.handle(context, envelope).await.unwrap() });
        closed.cancel();
        let response = tokio::time::timeout(std::time::Duration::from_secs(1), pending)
            .await
            .unwrap()
            .unwrap();
        let response: Response = response.decode_payload().unwrap();
        assert_eq!(response.result.unwrap_err().code, "cancelled");
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn commit_between_catchup_and_wait_is_not_lost() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(
            Store::initialize(&dir.path().join("state.sqlite3"), Limits::default()).unwrap(),
        );
        let app = store.create_identity("app").unwrap();
        let agent = store.create_identity("agent").unwrap();
        let expiry = chrono::Utc::now().timestamp() + 60;
        let app_key = store
            .issue(&app.id, Scope::messaging(vec![agent.id.clone()]), expiry)
            .unwrap();
        let agent_key = store
            .issue(&agent.id, Scope::messaging(vec![app.id]), expiry)
            .unwrap();
        let _host = crate::session_runtime::durable_open::test_session_host(store.clone()).await;
        let conversation = match store
            .execute(
                &app_key.id,
                &Operation::Create {
                    request_id: "create".into(),
                    request: connect_protocol::conversations::CreateRequest::persistent(vec![
                        agent.id,
                    ]),
                },
            )
            .unwrap()
        {
            Outcome::Conversation(c) => c.id,
            _ => panic!("conversation"),
        };
        let cursor = match store
            .execute(
                &agent_key.id,
                &Operation::Inbox {
                    cursor: None,
                    limit: 100,
                    wait_ms: 0,
                },
            )
            .unwrap()
        {
            Outcome::Inbox { cursor, .. } => cursor,
            _ => panic!("inbox"),
        };
        let reached = Arc::new(tokio::sync::Barrier::new(2));
        let release = Arc::new(tokio::sync::Barrier::new(2));
        let service = Arc::new(Service {
            assurance_policy: std::sync::OnceLock::new(),
            store,
            control_owners: Default::default(),
            canonical_runtime: Default::default(),
            record_references: std::sync::OnceLock::new(),
            changed: Default::default(),
            commits: Default::default(),
            readiness: Arc::new(readiness::OperationalReadiness::default()),
            wait_boundary: Some((reached.clone(), release.clone())),
            blocking_boundary: None,
            runtime: Default::default(),
        });
        let waiter = service.clone();
        let waiting = tokio::spawn(async move {
            waiter
                .execute(
                    agent_key.id,
                    Operation::Inbox {
                        cursor,
                        limit: 100,
                        wait_ms: 5000,
                    },
                )
                .await
        });
        reached.wait().await; // journal catch-up definitively finished empty
        service
            .execute(
                app_key.id,
                Operation::Send {
                    request_id: "send".into(),
                    conversation_id: conversation,
                    message: connect_protocol::messages::MessageDraft::text_all("boundary message"),
                },
            )
            .await
            .unwrap();
        release.wait().await; // only now permit the reader to start waiting
        let result = tokio::time::timeout(std::time::Duration::from_secs(1), waiting)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(
            matches!(result,Outcome::Inbox {events,..} if events.len()==1 && events[0].message.as_ref().unwrap().body=="boundary message")
        );
    }
}

#[cfg(test)]
mod event_tests;

pub use canonical_records::http::CanonicalHttpRecordResponse;

#[cfg(feature = "test-support")]
pub mod canonical_media_projection_fixture {
    pub use crate::canonical_media::continuation_fixture::ReplacementProjectionPause;
    pub use crate::canonical_media::preparation_custody_fixture::{
        PreparationCustodyCountersForTest, PreparationCustodyObservation, PreparationCustodyPhase,
        PreparationCustodyProbe,
    };
    pub use crate::canonical_media::route_enrollment_fixture::{
        RouteEnrollmentBoundary, RouteEnrollmentMark, RouteEnrollmentPause,
    };
    pub use crate::canonical_media::video_preparation_fixture::VideoPreparationProbe;
}

#[cfg(feature = "test-support")]
impl Service {
    /// Read-only exact production reservation; cannot arm/release or grant IO.
    pub fn canonical_replacement_successor_observer_for_test(
        &self,
        record: &str,
    ) -> Result<rvoip_core::staged_streams::SuccessorIngressObserverForTest> {
        self.canonical_runtime
            .get()
            .ok_or_else(Error::forbidden)?
            .replacement_successor_observer_for_test(record)
    }
}
