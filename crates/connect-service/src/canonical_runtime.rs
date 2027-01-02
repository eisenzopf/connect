//! Disposable Core views use durable Session IDs and the dispatcher's real peer.
mod audience_metadata;

fn connection_limit(connector: bool) -> usize {
    if connector {
        crate::Service::CONNECTOR_CONNECTION_LIMIT
    } else {
        512
    }
}

#[test]
fn connector_ingress_limit_does_not_widen_native_media_capacity() {
    assert_eq!(connection_limit(true), 1024);
    assert_eq!(connection_limit(false), 512);
}
mod control_work;
pub(crate) use control_work::Work as ControlWork;
#[cfg(test)]
mod busy_metadata_wait_tests;
mod guarded_media;
mod listeners;
#[cfg(test)]
mod packet_observers;
pub(crate) mod role_scopes;
use crate::StoreInvocationAuthority;
pub(crate) use audience_metadata::{capture_audience_metadata, changed_gates};
use connect_protocol::{Error, Result};
use connect_store::PeerSessionProjection;
use rvoip_core::peer_admission::PeerAdmission;
use rvoip_core::{
    ids::{ConversationId, IdentityId, ParticipantId, SessionId, TenantId},
    orchestrator::peer_sessions::{PeerSessionAuthority, PeerSessionAuthorityLease},
    participant::{ParticipantKind, ParticipantRole},
    relationships::{IdentityBinding, Membership},
    session::SessionMedium,
    AuthenticatedPrincipal, Orchestrator, Transport,
};
use rvoip_uctp::v2::{
    auth_dispatch::AuthorizedEnvelope,
    native::{CanonicalNativeAdapter, NativePhysicalBinding},
    server::{NativeMediaExecutor, NativeTransportContext},
};
use std::sync::{Arc, Mutex, Weak};

/// Park a Core metadata observation refused `MetadataBusy` until the exact
/// refusing lock is released (its epoch was captured at the refusal, so a
/// release before this await is not lost), stop, cancellation or `until`.
/// Every lock behind these observations records its refusal. One that names no
/// lock has no event to wait for, so it ends this observation.
pub(crate) async fn busy_metadata_wait(
    refused: rvoip_core::staged_streams::metadata_release::Refused,
    until: tokio::time::Instant,
    stop: &tokio_util::sync::CancellationToken,
    cancel: &tokio_util::sync::CancellationToken,
) -> Result<()> {
    if refused.is_empty() {
        return Err(participant_observation_error(
            rvoip_core::orchestrator::participant_control::ParticipantControlError::Media(
                rvoip_core::staged_streams::StreamControlError::MetadataBusy,
            ),
        ));
    }
    tokio::select! { biased;
        _ = stop.cancelled() => Err(Error::forbidden()),
        _ = cancel.cancelled() => Err(Error::forbidden()),
        _ = tokio::time::sleep_until(until) => Err(Error::forbidden()),
        _ = refused.released() => Ok(()),
    }
}
pub(crate) fn participant_observation_busy(
    error: &rvoip_core::orchestrator::participant_control::ParticipantControlError,
) -> bool {
    matches!(
        error,
        rvoip_core::orchestrator::participant_control::ParticipantControlError::Media(
            rvoip_core::staged_streams::StreamControlError::MetadataBusy
        )
    )
}
/// Core refused one audience switch because a lock was held for a moment. It
/// finishes every check that can fail before its first effect, so nothing has
/// changed and the same plan may be tried again.
pub(crate) fn audience_switch_busy(
    error: &rvoip_core::orchestrator::participant_control::ParticipantControlError,
) -> bool {
    use rvoip_core::{
        orchestrator::participant_control::ParticipantControlError::Media,
        staged_streams::StreamControlError::{Backpressure, MetadataBusy},
    };
    matches!(error, Media(Backpressure | MetadataBusy))
}
pub(crate) fn participant_observation_error(
    error: rvoip_core::orchestrator::participant_control::ParticipantControlError,
) -> Error {
    if participant_observation_busy(&error) {
        Error::new(
            "authority-busy",
            "Participant model observation metadata is busy",
        )
    } else {
        Error::forbidden()
    }
}

/// Process-local counts. These observations confer no resource authority.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CanonicalRuntimeSnapshot {
    pub physical_peers: usize,
    pub peer_session_views: usize,
    pub live_sessions: usize,
    pub connections: usize,
    pub media_readers: usize,
    pub media_datagrams_accepted: u64,
    pub media_datagrams_rejected: u64,
    pub role_projections: usize,
    pub replacement_preparations: usize,
}
pub(crate) struct Runtime {
    pub(crate) model: crate::RuntimeModel,
    pub(crate) native_session_observe_owner: bool,
    #[cfg(feature = "test-support")]
    pub(crate) catalog_probe: crate::session_runtime::offer_journal::catalog_probe::Slot,
    /// Handoff switches that must first meet a really held Session model.
    #[cfg(feature = "test-support")]
    pub(crate) busy_handoff_cuts: Arc<std::sync::atomic::AtomicUsize>,
    #[cfg(feature = "test-support")]
    pub(crate) tone_gate:
        std::sync::Mutex<Option<Arc<crate::canonical_native_dtmf::gate::ToneGate>>>,
    #[cfg(feature = "test-support")]
    pub(crate) held_start: crate::canonical_webrtc::HeldStart,
    #[cfg(feature = "test-support")]
    pub(crate) busy_answer: crate::canonical_consultation::BusyAnswer,
    #[cfg(feature = "test-support")]
    pub(crate) lost_control_groups: crate::canonical_native_streams::control::LostGroups,
    #[cfg(feature = "test-support")]
    pub(crate) lost_control_marks: crate::canonical_native_streams::control::LostGroups,
    #[cfg(feature = "test-support")]
    pub(crate) selection_probe: crate::canonical_native_streams::selection_probe::Slot,
    #[cfg(feature = "test-support")]
    pub(crate) update_probe: crate::canonical_native_streams::update_probe::Slot,
    #[cfg(feature = "test-support")]
    pub(crate) publisher_probe: crate::canonical_native_subscriptions::publisher_probe::Slot,
    #[cfg(feature = "test-support")]
    pub(crate) offer_faults: crate::canonical_native::offer_fault::Slot,
    #[cfg(feature = "test-support")]
    pub(crate) session_update_pilot:
        std::sync::OnceLock<Arc<crate::session_update_pilot::SessionUpdatePilot>>,
    pub(crate) control_owners: Arc<crate::orchestration_owner::ControlOwners>,
    // Lifecycle custody only; media readers never take this mutex.
    pub(crate) media_authorization_watcher: Mutex<Option<connect_store::MediaAuthorizationWatcher>>,
    pub(crate) native_egress: Mutex<Option<NativeMediaExecutor>>,
    pub(crate) guarded_media: guarded_media::GuardedMediaExecutor,
    pub(crate) webrtc: std::sync::OnceLock<Arc<dyn crate::canonical_webrtc::Host>>,
    pub(crate) operation_delivery: Arc<crate::peer_authority::operation_delivery::Registry>,
    pub(crate) operation_interests: Arc<crate::canonical_session_lifecycle::interests::Interests>,
    pub(crate) routes: std::sync::OnceLock<Arc<rvoip_uctp::v2::reachability::ReachabilityRegistry>>,
    pub(crate) invitation_jobs: Mutex<std::collections::BTreeSet<String>>,
    pub(crate) switch_waits: crate::canonical_consultation::SwitchWaits,
    pub(crate) session_reconnect_worker: Mutex<Option<tokio::task::JoinHandle<()>>>,
    pub(crate) session_lifecycle_worker: Mutex<Option<tokio::task::JoinHandle<()>>>,
    pub(crate) journal_changes:
        std::sync::OnceLock<Arc<crate::canonical_subscriptions::JournalSignal>>,
    pub(crate) native_recovery_worker: Mutex<Option<tokio::task::JoinHandle<()>>>,
    /// The authenticated installation namespace used at attachment and terminal release.
    pub(crate) session_namespace: connect_session_runtime::TenantId,
    pub(crate) session_owner: std::sync::OnceLock<Arc<crate::session_runtime::SessionRuntime>>,
    /// The process's one connect-durable handle (boundary entry 8), opened
    /// and recovered while this runtime is built.
    pub(crate) endpoints: connect_store::EndpointDirectory,
    pub(crate) durable: Arc<connect_durable::Durable>,
    /// Capacity start-up recovery holds again before the owner admits.
    pub(crate) replace_rehold: Mutex<crate::session_runtime::replace_wiring::RecoveredCapacity>,
    pub(crate) membership_catalog: Arc<crate::session_runtime::membership_journal::Catalog>,
    pub(crate) end_holds: Arc<crate::session_runtime::ending::EndHolds>,
    /// Entry points of runtime-owned `connection.replace`.
    pub(crate) replacer:
        crate::back_reference::Late<Arc<crate::session_runtime::replace_wiring::ServiceReplacer>>,
    pub(crate) codec_book: crate::canonical_session_codecs::aggregate::Book,
    pub(crate) codec_origins: crate::canonical_session_codecs::origins::Index<
        crate::canonical_session_codecs::RequestOrigin,
    >,
    pub(crate) invitation_callers: Mutex<crate::canonical_invitations::Callers>,
    pub(crate) host_configuration_closed: Mutex<bool>,
    physical: Mutex<Vec<Weak<Physical>>>,
    capacity: usize,
    pub(crate) work: Mutex<ControlWork>,
    control_polls: Arc<control_work::Polls>,
    pub(crate) native_workers: crate::canonical_native::workers::Workers,
    pub(crate) credential_refresh_receipts: Mutex<
        std::collections::BTreeMap<
            String,
            Option<Arc<connect_store::NativeCredentialRefreshApplied>>,
        >,
    >,
    pub(crate) stop: tokio_util::sync::CancellationToken,
    pub(crate) retirement_failed: std::sync::atomic::AtomicBool,
    _retirement: Arc<dyn connect_store::RuntimeRetirementSignal>,
    pub(crate) core: Arc<Orchestrator>,
    // Retain both registered instances. Media negotiation selects the actual
    // physical/Core transport and never a detached test/channel adapter.
    quic_native: Arc<CanonicalNativeAdapter>,
    pub(crate) webtransport_native: Arc<CanonicalNativeAdapter>,
    pub(crate) capability_listeners:
        listeners::Listeners<crate::canonical_capability_delivery::Listener>,
    pub(crate) dtmf_listeners: listeners::Listeners<crate::canonical_native_dtmf::Listener>,
    pub(crate) tone_deliveries: crate::canonical_native_dtmf::order::Deliveries,
    pub(crate) telephone: Mutex<Option<Arc<crate::telephone_replacement::TelephoneRuntime>>>,
    pub(crate) initial_telephone_host:
        std::sync::OnceLock<crate::back_reference::BackRef<crate::initial_telephone::Host>>,
    pub(crate) media: Arc<crate::canonical_media::Policy>,
    pub(crate) role_scopes: role_scopes::RoleScopes,
    pub(crate) role_projections: std::sync::atomic::AtomicUsize,
    pub(crate) recordings: crate::canonical_recording::Recordings,
    pub(crate) consultation_returns: Mutex<
        std::collections::BTreeMap<String, crate::canonical_consultation_return::AppliedReturn>,
    >,
    pub(crate) handoffs:
        Mutex<std::collections::BTreeMap<String, crate::canonical_handoff::AppliedHandoff>>,
    pub(crate) replacements: Mutex<
        std::collections::BTreeMap<String, Arc<crate::canonical_replacement::PreparedReplacement>>,
    >,
    pub(crate) consultation_jobs: Mutex<crate::canonical_media::final_post::OperationJobs>,
    /// The installed Session owner alone can carry a pre-switch party loss.
    pub(crate) consultation_owner: std::sync::OnceLock<Arc<dyn connect_store::ConsultationOwner>>,
    /// Consultations that wait for a person to answer with their own device.
    pub(crate) private_invitations:
        Mutex<std::collections::BTreeMap<String, crate::canonical_consultation::Invitation>>,
    pub(crate) consultation_initializer:
        std::sync::OnceLock<Arc<dyn crate::ConsultationInitializer>>,
    pub(crate) session_initializers: Mutex<crate::session_init::Registry>,
    pub(crate) consultation_audiences:
        Mutex<std::collections::BTreeMap<String, crate::canonical_consultation::AppliedAudience>>,
    pub(crate) receiver_drains: crate::canonical_media::receiver_drains::ReceiverDrains,
}
struct Retirement {
    stop: tokio_util::sync::CancellationToken,
    owners: Weak<crate::orchestration_owner::ControlOwners>,
}
impl connect_store::RuntimeRetirementSignal for Retirement {
    fn retire(&self) {
        if let Some(owners) = self.owners.upgrade() {
            owners.begin_shutdown();
        }
        self.stop.cancel();
    }
}
/// Name the startup recovery step that refused. Both fields are fixed labels.
fn recovering<T>(step: &'static str, result: Result<T>) -> Result<T> {
    result.inspect_err(|error| {
        tracing::error!(step, code = %error.code, "Canonical startup recovery refused");
    })
}

impl Runtime {
    /// A stopped custodian gets one metadata-cleanup budget even when no caller
    /// invokes Service::drain_canonical_runtime (for example, server Drop).
    /// Metadata-only retries retain this cutoff instead of renewing it.
    pub(crate) fn check_custodian_stop_deadline(
        &self,
        cutoff: &mut Option<tokio::time::Instant>,
    ) -> Result<()> {
        if self.stop.is_cancelled() {
            let now = tokio::time::Instant::now();
            let deadline = cutoff.get_or_insert(now + std::time::Duration::from_secs(3));
            if now >= *deadline {
                return Err(Error::new(
                    "shutdown-incomplete",
                    "Stopped native retirement metadata remains unsettled",
                ));
            }
        }
        Ok(())
    }
    #[cfg(feature = "test-support")]
    pub(crate) fn suppress_reconciliation_hints_for_test(
        &self,
        connection: &str,
    ) -> Result<Arc<std::sync::atomic::AtomicUsize>> {
        let peers = self.physical.lock().map_err(|_| Error::storage())?;
        for peer in peers.iter().filter_map(Weak::upgrade) {
            if let Some(counter) = peer.reconciliations.suppress_for_test(connection)? {
                return Ok(counter);
            }
        }
        Err(Error::forbidden())
    }
    /// Select only a registered canonical transport. The caller supplies sealed
    /// physical context or Core ownership, never a transport from a wire payload.
    pub(crate) fn native_adapter(
        &self,
        transport: Transport,
    ) -> Result<Arc<CanonicalNativeAdapter>> {
        match transport {
            Transport::Quic => Ok(self.quic_native.clone()),
            Transport::WebTransport => Ok(self.webtransport_native.clone()),
            _ => Err(Error::forbidden()),
        }
    }
    pub(crate) fn connection_native_adapter(
        &self,
        id: &rvoip_core::ids::ConnectionId,
    ) -> Result<Arc<CanonicalNativeAdapter>> {
        let transport = self
            .core
            .connection_transport(id)
            .map_err(|_| Error::forbidden())?;
        self.native_adapter(transport)
    }
    pub(crate) fn native_adapters(&self) -> [Arc<CanonicalNativeAdapter>; 2] {
        [self.quic_native.clone(), self.webtransport_native.clone()]
    }
    pub(crate) fn connection_media_controller(
        &self,
        id: &rvoip_core::ids::ConnectionId,
    ) -> Result<Arc<rvoip_core::staged_streams::StreamController>> {
        use rvoip_core::adapter::ConnectionAdapter;
        if self
            .core
            .connection_transport(id)
            .map_err(|_| Error::forbidden())?
            == rvoip_core::Transport::WebRtc
        {
            self.webrtc
                .get()
                .and_then(|host| host.adapter().staged_controller(id))
                .ok_or_else(Error::forbidden)
        } else {
            self.connection_native_adapter(id)?
                .staged_controller(id)
                .ok_or_else(Error::forbidden)
        }
    }
    pub(crate) fn observe_native_audio_audience_commit(
        &self,
        id: &rvoip_core::ids::ConnectionId,
        commit: &rvoip_core::staged_streams::audience::AudioAudienceCommit,
    ) -> Result<()> {
        if self
            .core
            .connection_transport(id)
            .map_err(|_| Error::forbidden())?
            == rvoip_core::Transport::WebRtc
        {
            // RTC activation retains exact live resources without a native
            // counteroffer revision. Validate this actual controller's opaque
            // commit; no metadata scalar supplies authority or readiness.
            let controller = self.connection_media_controller(id)?;
            let (_, revision) = commit
                .revisions_for(&controller)
                .map_err(|_| Error::forbidden())?;
            if controller.revision() != revision {
                return Err(Error::forbidden());
            }
            Ok(())
        } else {
            self.connection_native_adapter(id)?
                .observe_audio_audience_commit(id, commit)
                .map_err(|_| Error::forbidden())
        }
    }
    pub(crate) fn media_adapters(&self) -> Vec<Arc<dyn rvoip_core::adapter::ConnectionAdapter>> {
        let mut adapters: Vec<Arc<dyn rvoip_core::adapter::ConnectionAdapter>> =
            vec![self.quic_native.clone(), self.webtransport_native.clone()];
        if let Some(host) = self.webrtc.get() {
            adapters.push(host.adapter());
        }
        adapters
    }
    pub(crate) fn native_connection_live(&self, id: &rvoip_core::ids::ConnectionId) -> bool {
        use rvoip_core::adapter::ConnectionAdapter;
        self.quic_native.is_connection_live(id)
            || self.webtransport_native.is_connection_live(id)
            || self
                .webrtc
                .get()
                .is_some_and(|host| host.adapter().is_connection_live(id))
    }
    #[cfg(test)]
    pub(crate) fn new(store: Arc<connect_store::Store>) -> Result<Arc<Self>> {
        Self::with_control_owners(
            store,
            Arc::new(crate::orchestration_owner::ControlOwners::default()),
            crate::RuntimeModel::compiled(),
            false,
        )
    }
    pub(crate) fn with_control_owners(
        store: Arc<connect_store::Store>,
        control_owners: Arc<crate::orchestration_owner::ControlOwners>,
        model: crate::RuntimeModel,
        native_session_observe_owner: bool,
    ) -> Result<Arc<Self>> {
        Self::with_transport(
            store,
            control_owners,
            model,
            native_session_observe_owner,
            None,
        )
    }

    /// A connector listener registers its own UCTP QUIC adapter. It must
    /// share the journal host's Core and never compete with a second QUIC
    /// adapter for the original transport.
    pub(crate) fn with_transport(
        store: Arc<connect_store::Store>,
        control_owners: Arc<crate::orchestration_owner::ControlOwners>,
        model: crate::RuntimeModel,
        native_session_observe_owner: bool,
        connector_profile: Option<rvoip_core::Config>,
    ) -> Result<Arc<Self>> {
        let limits = store.limits();
        // An installed connector supplies its own wire adapter. Its
        // listener budget is independent of the native media peer cap.
        let connector = connector_profile.is_some();
        if limits.participants > 256 || limits.connections > connection_limit(connector) {
            return Err(Error::new(
                "unsupported-media-profile",
                "Canonical media capacity exceeds the supported engine profile",
            ));
        }
        // Reject unsupported runtime journals before native recovery mutates
        // installation state or background workers begin accepting events.
        let (durable, membership_catalog) = crate::session_runtime::replace_wiring::open(&store)
            .inspect_err(|error| tracing::error!(?error, "Durable startup refused"))
            .map_err(|_| Error::storage())?;
        let guarded_media = guarded_media::GuardedMediaExecutor::start()?;
        let core = Orchestrator::new_with_guarded_media_executor(
            rvoip_core::Config {
                vcon_store: Arc::new(crate::canonical_records::Records::new(store.clone())),
                max_concurrent_setups: limits.connections,
                max_direct_subscribers: limits.connections,
                // The membership owner compares open Sessions with
                // `limits.sessions` before it saves an invitation. A second
                // bound here could only refuse what is already saved.
                max_external_sessions: usize::MAX,
                ..connector_profile.unwrap_or_default()
            },
            guarded_media.handle(),
        );
        let native_egress = NativeMediaExecutor::start().map_err(|_| Error::storage())?;
        let native = CanonicalNativeAdapter::new_with_owned_egress(
            Transport::Quic,
            core.media_diagnostics(),
            native_egress.handle(),
        )
        .map_err(|_| Error::storage())?;
        if !connector {
            core.register(native.clone())
                .map_err(|_| Error::storage())?;
        }
        let webtransport_native = CanonicalNativeAdapter::new_with_owned_egress(
            Transport::WebTransport,
            core.media_diagnostics(),
            native_egress.handle(),
        )
        .map_err(|_| Error::storage())?;
        core.register(webtransport_native.clone())
            .map_err(|_| Error::storage())?;
        // Recovery reads journal rows through the Session source view, which
        // requires the installed membership owner: load it first.
        recovering("memberships", store.load_runtime_memberships())?;
        let stop = tokio_util::sync::CancellationToken::new();
        let retirement: Arc<dyn connect_store::RuntimeRetirementSignal> = Arc::new(Retirement {
            stop: stop.clone(),
            owners: Arc::downgrade(&control_owners),
        });
        store.register_runtime_retirement(&retirement)?;
        let media_authorization_watcher = store.start_media_authorization_watcher()?;
        // Binding recovers both signed and telephone DTMF receipts from the
        // journal before publishing the runtime, including lost custody.
        recovering("session-writer", store.bind_session_writer(&durable))?;
        // A close-out journals to its room's current members, which only the
        // bound writer resolves. Every intake opens after the constructor.
        let recovered = recovering(
            "replace-closeouts",
            crate::session_runtime::replace_wiring::recover(
                &store,
                &durable,
                membership_catalog.decisions.clone(),
            )
            .inspect_err(|error| tracing::error!(?error, "Replace close-out recovery refused"))
            .map_err(|_| Error::storage()),
        )?;
        let capacity = crate::session_runtime::replace_wiring::recovered_capacity(recovered.rehold)
            .map_err(|_| Error::storage())?
            .with_lost(recovered.lost);
        // Prepared connections are visible, and journal commands can be
        // settled, only through the bound writer. Before it this recovery
        // finds no offer and cannot commit, so it must follow the binding.
        recovering(
            "native-offer-cleanup",
            store.recover_native_offer_cleanup(&crate::canonical_native::Recovery([
                native.clone(),
                webtransport_native.clone(),
            ])),
        )?;
        // A begun offer is settled above by its absent transport. What is left
        // expired before its effect, and no later pass would settle it.
        while recovering("native-offers", store.recover_native_offers(256))? == 256 {}
        for _ in 0..limits.connections.div_ceil(256) {
            if recovering("native-streams", store.recover_native_streams(256))? < 256 {
                break;
            }
        }
        loop {
            if recovering("native-data-writes", store.recover_native_data_writes(256))? < 256 {
                break;
            }
        }
        // Nothing of the old runtime may stay open unnoticed. No listener or
        // provider can reach this runtime before the constructor returns.
        for ((command, state), count) in recovering(
            "native-commands-unsettled",
            store.fence_unsettled_native_commands(),
        )? {
            tracing::warn!(
                check = "native-commands-unsettled",
                %command,
                %state,
                count,
                "Startup recovery fenced commands that nothing settled"
            );
        }
        let control_polls = Arc::new(control_work::Polls::default());
        let runtime = Arc::new(Self {
            model,
            endpoints: store.endpoint_directory()?,
            durable,
            replace_rehold: Mutex::new(capacity),
            codec_book: crate::canonical_session_codecs::aggregate::Book::restore(
                &membership_catalog.codecs,
            )?,
            membership_catalog,
            end_holds: crate::session_runtime::ending::EndHolds::new(recovered.unresolved_ends),
            replacer: Default::default(),
            native_session_observe_owner,
            #[cfg(feature = "test-support")]
            session_update_pilot: std::sync::OnceLock::new(),
            #[cfg(feature = "test-support")]
            catalog_probe: Default::default(),
            #[cfg(feature = "test-support")]
            busy_handoff_cuts: Default::default(),
            #[cfg(feature = "test-support")]
            tone_gate: Default::default(),
            #[cfg(feature = "test-support")]
            held_start: Default::default(),
            #[cfg(feature = "test-support")]
            busy_answer: Default::default(),
            #[cfg(feature = "test-support")]
            lost_control_groups: Default::default(),
            #[cfg(feature = "test-support")]
            lost_control_marks: Default::default(),
            #[cfg(feature = "test-support")]
            selection_probe: Default::default(),
            #[cfg(feature = "test-support")]
            update_probe: Default::default(),
            #[cfg(feature = "test-support")]
            publisher_probe: Default::default(),
            #[cfg(feature = "test-support")]
            offer_faults: Default::default(),
            control_owners,
            media_authorization_watcher: Mutex::new(Some(media_authorization_watcher)),
            native_egress: Mutex::new(Some(native_egress)),
            guarded_media,
            webrtc: Default::default(),
            operation_delivery: Default::default(),
            operation_interests: Default::default(),
            routes: Default::default(),
            invitation_jobs: Mutex::new(Default::default()),
            switch_waits: Default::default(),
            session_lifecycle_worker: Mutex::new(None),
            journal_changes: Default::default(),
            native_recovery_worker: Mutex::new(None),
            session_namespace: connect_session_runtime::TenantId::new(store.installation_id()?)
                .map_err(|_| Error::storage())?,
            session_owner: std::sync::OnceLock::new(),
            codec_origins: Default::default(),
            session_reconnect_worker: Mutex::new(None),
            invitation_callers: Mutex::new(Default::default()),
            host_configuration_closed: Mutex::new(false),
            work: Mutex::new(control_polls.work()),
            control_polls,
            native_workers: Default::default(),
            credential_refresh_receipts: Mutex::new(Default::default()),
            stop,
            retirement_failed: std::sync::atomic::AtomicBool::new(false),
            _retirement: retirement,
            core,
            quic_native: native,
            webtransport_native,
            capability_listeners: Default::default(),
            dtmf_listeners: Default::default(),
            tone_deliveries: Default::default(),
            telephone: Mutex::new(None),
            initial_telephone_host: std::sync::OnceLock::new(),
            media: crate::canonical_media::Policy::new(store.clone(), limits.connections),
            physical: Mutex::new(vec![]),
            capacity: limits.connections,
            role_scopes: role_scopes::RoleScopes::new(limits.connections),
            role_projections: std::sync::atomic::AtomicUsize::new(0),
            recordings: Default::default(),
            consultation_returns: Mutex::new(Default::default()),
            handoffs: Mutex::new(Default::default()),
            replacements: Mutex::new(Default::default()),
            consultation_jobs: Mutex::new(Default::default()),
            consultation_owner: Default::default(),
            private_invitations: Mutex::new(Default::default()),
            consultation_initializer: std::sync::OnceLock::new(),
            session_initializers: Mutex::new(Default::default()),
            consultation_audiences: Mutex::new(Default::default()),
            receiver_drains: Default::default(),
        });
        crate::session_runtime::publications::install(&runtime, &store)?;
        let live = crate::back_reference::BackRef::from(Arc::downgrade(&runtime));
        store.bind_session_admission(&runtime.durable, move |sid| {
            live.upgrade()
                .ok_or_else(Error::forbidden)?
                .require_open_session_turn(sid)
        })?;
        Ok(runtime)
    }
}
pub(crate) struct Physical {
    /// Correlation only. Authorization also checks the exact physical Arc.
    pub(crate) binding_id: u64,
    _packet_observers: connect_store::PacketObserverScope,
    pub(crate) browser_origin: Option<String>,
    pub(crate) lifecycle: rvoip_uctp::v2::native_lifecycle::NativeLifecycleMux,
    pub(crate) capabilities: Arc<crate::canonical_capability_delivery::Queue>,
    pub(crate) reconciliations: Arc<crate::canonical_reconciliation_delivery::Queue>,
    pub(crate) negotiated_receipts: crate::canonical_receiver_video_release::NegotiatedReceipt,
    pub(crate) video_releases: crate::canonical_receiver_video_release::Queue,
    pub(crate) dtmf: rvoip_uctp::v2::native_dtmf_egress::NativeDtmfMux,
    pub(crate) dtmf_listeners:
        Mutex<std::collections::BTreeMap<String, Arc<crate::canonical_native_dtmf::Listener>>>,
    pub(crate) lifetime: tokio_util::sync::CancellationToken,
    pub(crate) operation_reads: crate::canonical_session_lifecycle::interests::Readers,
    peer: Mutex<Option<Weak<PeerAdmission>>>,
    pub(crate) binding: Arc<NativePhysicalBinding>,
}
impl Physical {
    pub(crate) fn owns_route(&self, handle: &rvoip_uctp::v2::reachability::RouteHandle) -> bool {
        self.peer
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .as_ref()
            .and_then(Weak::upgrade)
            .is_some_and(|peer| handle.same_physical_admission(&peer))
    }

    pub(crate) fn new(
        context: NativeTransportContext,
        packet_observers: connect_store::PacketObserverScope,
    ) -> Arc<Self> {
        static NEXT_BINDING: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
        Arc::new(Self {
            binding_id: NEXT_BINDING.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
            _packet_observers: packet_observers,
            browser_origin: context.browser_origin().map(str::to_owned),
            lifetime: context.lifetime.clone(),
            binding: NativePhysicalBinding::new(context),
            operation_reads: Default::default(),
            peer: Mutex::new(None),
            lifecycle: Default::default(),
            capabilities: Default::default(),
            reconciliations: Default::default(),
            negotiated_receipts: Default::default(),
            video_releases: Default::default(),
            dtmf: Default::default(),
            dtmf_listeners: Mutex::new(Default::default()),
        })
    }
    pub(crate) fn validate(
        &self,
        a: &AuthorizedEnvelope,
        authority: &StoreInvocationAuthority,
    ) -> Result<()> {
        let proof = authority
            .peer_guard()
            .filter(|p| p.current())
            .ok_or_else(Error::forbidden)?;
        let peer = a.peer_admission().ok_or_else(Error::forbidden)?;
        peer.validate_binding(
            a.principal(),
            &IdentityId::from_string(proof.key.identity_id.clone()),
            &rvoip_core::ids::DeviceId::from_string(proof.key.device_id.clone()),
        )
        .map_err(|_| Error::forbidden())?;
        let mut bound = self.peer.lock().map_err(|_| Error::storage())?;
        if bound
            .as_ref()
            .is_some_and(|previous| !Weak::ptr_eq(previous, &Arc::downgrade(peer)))
        {
            return Err(Error::forbidden());
        }
        *bound = Some(Arc::downgrade(peer));
        if !matches!(
            self.binding.transport(),
            Transport::Quic | Transport::WebTransport | Transport::WebSocket
        ) {
            return Err(Error::forbidden());
        }
        // This admits the authenticated physical control transport only. Media
        // still requires its own registered adapter, current Endpoint and route.
        Ok(())
    }
}
struct Lease {
    value: PeerSessionAuthority,
    // The originating Store writer remains owned during Core's synchronous
    // calls. A facts-only Membership cannot manufacture another policy read.
    _held: StoreInvocationAuthority,
}
impl PeerSessionAuthorityLease for Lease {
    fn authority(&self) -> &PeerSessionAuthority {
        &self.value
    }
}
impl Runtime {
    pub(crate) fn physical(&self, context: NativeTransportContext) -> Result<Arc<Physical>> {
        // Cold SQLite opens and any prior close run before either registry lock.
        let packet_observers = self.media.store.retain_packet_observers_until(
            context.admission_deadline.into_std(),
            async {
                tokio::select! {
                    _ = context.lifetime.cancelled() => {},
                    _ = self.stop.cancelled() => {},
                }
            },
        )?;
        let mut closed = self
            .host_configuration_closed
            .lock()
            .map_err(|_| Error::storage())?;
        *closed = true;
        let mut physical = self.physical.lock().map_err(|_| Error::storage())?;
        physical.retain(|p| p.strong_count() > 0);
        if physical.len() >= self.capacity {
            return Err(Error::new(
                "capacity-exceeded",
                "Canonical physical capacity exhausted",
            ));
        }
        let owner = Physical::new(context, packet_observers);
        physical.push(Arc::downgrade(&owner));
        Ok(owner)
    }
    pub(crate) fn physical_for_peer(
        &self,
        peer: &Arc<PeerAdmission>,
    ) -> Result<Option<Arc<Physical>>> {
        let peers = self.physical.lock().map_err(|_| Error::storage())?;
        let mut matches = Vec::new();
        for p in peers.iter().filter_map(Weak::upgrade) {
            if p.peer
                .lock()
                .map_err(|_| Error::storage())?
                .as_ref()
                .is_some_and(|old| Weak::ptr_eq(old, &Arc::downgrade(peer)))
            {
                matches.push(p);
            }
        }
        if matches.len() > 1 {
            return Err(Error::forbidden());
        }
        Ok(matches.pop())
    }

    /// Diagnostic-only counts, sampled independently with try_lock. A map entry,
    /// live Weak target and unfinished task are deliberately different fields.
    pub(crate) fn retention_counts(&self) -> serde_json::Value {
        let physical = self
            .physical
            .try_lock()
            .ok()
            .map(|p| (p.len(), p.iter().filter(|p| p.strong_count() > 0).count()));
        let worker = |slot: &Mutex<Option<tokio::task::JoinHandle<()>>>| {
            slot.try_lock().ok().map(|slot| {
                (
                    usize::from(slot.is_some()),
                    usize::from(slot.as_ref().is_some_and(|job| !job.is_finished())),
                )
            })
        };
        let replacements = self.replacements.try_lock().ok().map(|entries| {
            (
                entries.len(),
                entries.values().filter(|r| r.handle.is_committed()).count(),
            )
        });
        let listeners = self.capability_listeners.counts();
        let dtmf = self.dtmf_listeners.counts();
        let codec = self.codec_origins.counts();
        serde_json::json!({
            "physical_weak_entries": physical.map(|(entries, _)| entries),
            "physical_weak_with_strong_owner": physical.map(|(_, live)| live),
            "control_joinset_entries": self.work.try_lock().ok().map(|jobs| jobs.len()),
            "retained_original_control_polls": self.control_polls.len(),
            "ordinary_native_worker_lanes": self.native_workers.retention_counts(),
            "session_worker_handle_entries_and_unfinished": {
                "reconnect": worker(&self.session_reconnect_worker),
                "lifecycle": worker(&self.session_lifecycle_worker),
                "native_recovery": worker(&self.native_recovery_worker)
            },
            "codec_origin_strong_entries": codec.map(|(_, live)| live),
            "codec_origin_weak_entries": codec.map(|(slots, _)| slots),
            "replacement_strong_entries": replacements.map(|(entries, _)| entries),
            "replacement_committed_entries": replacements.map(|(_, committed)| committed),
            "invitation_job_entries": self.invitation_jobs.try_lock().ok().map(|m| m.len()),
            "consultation_job_entries": self.consultation_jobs.try_lock().ok().map(|m| m.len()),
            "consultation_audience_receipts": self.consultation_audiences.try_lock().ok().map(|m| m.len()),
            "handoff_receipts": self.handoffs.try_lock().ok().map(|m| m.len()),
            "consultation_return_receipts": self.consultation_returns.try_lock().ok().map(|m| m.len()),
            "credential_refresh_receipts": self.credential_refresh_receipts.try_lock().ok().map(|m| m.len()),
            "capability_weak_entries_and_with_strong_owner": listeners,
            "dtmf_weak_entries_and_with_strong_owner": dtmf,
            "role_projections": self.role_projections.load(std::sync::atomic::Ordering::Relaxed),
            "retirement_failed": self.retirement_failed.load(std::sync::atomic::Ordering::Acquire),
            "media_policy": self.media.retention_counts(),
            "packet_observer_claims": self.media.store.packet_observer_claim_diagnostics(),
            "unobserved": ["Core orphan controllers/ports outside the service registry", "codec heap capacities", "allocator retained pages"]
        })
    }
    /// Nonblocking process observations. Counts are owners/JoinSet entries,
    /// not authoritative Session state or proof that cleanup has finished.
    pub(crate) fn operational_resources(&self) -> Option<connect_protocol::RuntimeResources> {
        let physical = self.physical.try_lock().ok()?;
        let work = self.work.try_lock().ok()?;
        Some(connect_protocol::RuntimeResources {
            physical_owners: physical
                .iter()
                .filter(|owner| owner.strong_count() > 0)
                .count()
                .min(u32::MAX as usize) as u32,
            physical_capacity: self.capacity as u32,
            owned_tasks: work
                .len()
                .saturating_add(self.control_polls.len()?)
                .min(u32::MAX as usize) as u32,
        })
    }
    pub(crate) fn snapshot(&self) -> CanonicalRuntimeSnapshot {
        let media = self
            .physical
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .iter()
            .filter_map(Weak::upgrade)
            .filter_map(|p| p.binding.media())
            .map(|m| m.snapshot())
            .collect::<Vec<_>>();
        let peers = self
            .physical
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .iter()
            .filter_map(Weak::upgrade)
            .filter_map(|p| {
                let guard = p.peer.lock().ok()?;
                guard.as_ref()?.upgrade()
            })
            .map(|p| p.snapshot())
            .filter(|p| !p.closed)
            .collect::<Vec<_>>();
        CanonicalRuntimeSnapshot {
            replacement_preparations: self
                .replacements
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .values()
                .filter(|p| !p.handle.is_committed() && !p.handle.cancellation().is_cancelled())
                .count(),
            role_projections: self
                .role_projections
                .load(std::sync::atomic::Ordering::Relaxed),
            media_readers: media.iter().filter(|m| m.reader_running).count(),
            media_datagrams_accepted: media
                .iter()
                .fold(0u64, |n, m| n.saturating_add(m.ingress_accepted)),
            media_datagrams_rejected: media
                .iter()
                .fold(0u64, |n, m| n.saturating_add(m.ingress_rejected)),
            physical_peers: peers.len(),
            peer_session_views: peers.iter().map(|p| p.sessions).sum(),
            connections: peers.iter().map(|p| p.connections).sum(),
            live_sessions: self.core.externally_projected_session_ids().len(),
        }
    }
    /// The caller retains the existing current command fence throughout this
    /// synchronous projection. Empty checked containers claim no physical peer,
    /// Participant presence, Connection, negotiated codec or media readiness.
    fn project_session_container_base(
        &self,
        projection: &PeerSessionProjection,
        tenant: &str,
    ) -> Result<()> {
        if self.stop.is_cancelled()
            || crate::canonical_sessions::terminal(&projection.session.state)
            || self.session_fenced(&projection.session.id)?
            || !projection.present
            // Asked after the fence, which an end drops only once it is
            // saved. Core forgets a Session some time after its end, and a
            // command that waited until then must not bring it back.
            || !self.media.store.session_is_open(&projection.session.id)?
        {
            return Err(Error::forbidden());
        }
        let sid = SessionId::from_string(projection.session.id.clone());
        // This is a heterogeneous runtime container, not negotiated media or
        // Participant admission. Each future Connection must pass current
        // durable capability policy before it can publish/receive anything.
        self.core
            .project_external_session(
                ConversationId::from_string(projection.session.conversation_id.clone()),
                sid.clone(),
                TenantId::from_string(tenant.to_owned()),
                SessionMedium::Mixed,
                [],
            )
            .map_err(|_| Error::storage())?;
        Ok(())
    }
    fn enable_missing_participant_control(&self, sid: &SessionId) -> Result<()> {
        self.core
            .enable_staged_participant_control(
                sid,
                self.media.clone(),
                self.media.clone(),
                rvoip_core::orchestrator::participant_control::ParticipantLimits {
                    participants: self.media.store.limits().participants,
                    connections: self.capacity,
                    // Preserve the approved 48 kHz Opus profile through
                    // mixing. Telephone codecs resample at their boundary;
                    // inheriting the 8 kHz default loses wideband content.
                    mix_rate_hz: 48_000,
                    ..Default::default()
                },
            )
            .map_err(|_| Error::storage())?;
        Ok(())
    }
    pub(crate) fn project_session_container(
        &self,
        projection: &PeerSessionProjection,
        tenant: &str,
    ) -> Result<()> {
        self.project_session_container_base(projection, tenant)?;
        let sid = SessionId::from_string(projection.session.id.clone());
        // Presence is enough: never acquire the live model merely to decide
        // whether it exists. Busy/poison are not permission to initialize.
        if !self
            .core
            .try_participant_control_enabled(&sid)
            .map_err(participant_observation_error)?
        {
            self.enable_missing_participant_control(&sid)?;
        }
        Ok(())
    }
    /// Retry only this scalar observation, retaining the caller's SAME resource
    /// and operation owner. No activation, admission or durable begin is repeated.
    pub(crate) async fn participant_revision_until(
        &self,
        sid: &SessionId,
        until: tokio::time::Instant,
        cancel: &tokio_util::sync::CancellationToken,
    ) -> Result<u64> {
        loop {
            if self.stop.is_cancelled()
                || cancel.is_cancelled()
                || tokio::time::Instant::now() >= until
            {
                return Err(Error::forbidden());
            }
            let (result, refused) = rvoip_core::staged_streams::metadata_release::recording(|| {
                self.core.try_participant_revision(sid)
            });
            match result {
                Ok(revision) => return Ok(revision),
                Err(error) if participant_observation_busy(&error) => {}
                Err(error) => return Err(participant_observation_error(error)),
            }
            busy_metadata_wait(refused, until, &self.stop, cancel).await?;
        }
    }
    /// Async setup splits the one-time container projection from an existence
    /// wait; the same current authority/peer is attached only AFTER it resolves.
    pub(crate) async fn attach_until(
        &self,
        projection: &PeerSessionProjection,
        principal: &AuthenticatedPrincipal,
        peer: Arc<PeerAdmission>,
        held: StoreInvocationAuthority,
        until: tokio::time::Instant,
        cancel: &tokio_util::sync::CancellationToken,
    ) -> Result<()> {
        let sid = SessionId::from_string(projection.session.id.clone());
        if crate::canonical_sessions::terminal(&projection.session.state) || !projection.present {
            self.core.release_peer_session_view(&peer, &sid);
            return Ok(());
        }
        let member = current_member(principal, projection)?;
        let lease = Lease {
            value: PeerSessionAuthority {
                actor: member,
                invitees: vec![],
                may_create: false,
                may_attach: true,
            },
            _held: held,
        };
        self.project_session_container_base(
            projection,
            principal.tenant.as_deref().ok_or_else(Error::forbidden)?,
        )?;
        loop {
            if self.stop.is_cancelled()
                || cancel.is_cancelled()
                || tokio::time::Instant::now() >= until
            {
                return Err(Error::forbidden());
            }
            let (result, refused) = rvoip_core::staged_streams::metadata_release::recording(|| {
                self.core.try_participant_control_enabled(&sid)
            });
            match result {
                Ok(true) => break,
                Ok(false) => {
                    self.enable_missing_participant_control(&sid)?;
                    break;
                }
                Err(error) if participant_observation_busy(&error) => {}
                Err(error) => return Err(participant_observation_error(error)),
            }
            busy_metadata_wait(refused, until, &self.stop, cancel).await?;
        }
        self.core
            .attach_peer_session(peer, principal, &sid, &lease)
            .map_err(|_| Error::forbidden())
    }
    pub(crate) fn attach(
        &self,
        projection: &PeerSessionProjection,
        principal: &AuthenticatedPrincipal,
        peer: Arc<rvoip_core::peer_admission::PeerAdmission>,
        held: StoreInvocationAuthority,
    ) -> Result<()> {
        let sid = SessionId::from_string(projection.session.id.clone());
        if crate::canonical_sessions::terminal(&projection.session.state) || !projection.present {
            self.core.release_peer_session_view(&peer, &sid);
            return Ok(());
        }
        let member = current_member(principal, projection)?;
        let lease = Lease {
            value: PeerSessionAuthority {
                actor: member,
                invitees: vec![],
                may_create: false,
                may_attach: true,
            },
            _held: held,
        };
        self.project_session_container(
            projection,
            principal.tenant.as_deref().ok_or_else(Error::forbidden)?,
        )?;
        self.core
            .attach_peer_session(peer, principal, &sid, &lease)
            .map_err(|_| Error::forbidden())
    }
}

pub(crate) fn current_member(
    principal: &AuthenticatedPrincipal,
    projection: &PeerSessionProjection,
) -> Result<Membership> {
    let binding = IdentityBinding::from_authenticated(
        principal,
        IdentityId::from_string(projection.actor.identity_id.clone()),
        chrono::Utc::now(),
    )
    .map_err(|_| Error::forbidden())?;
    Membership::from_current(
        binding,
        ConversationId::from_string(projection.actor.conversation_id.clone()),
        ParticipantId::from_string(projection.actor.participant_id.clone()),
        match projection.actor.kind {
            connect_protocol::provisioning::IdentityKind::Human => ParticipantKind::Human,
            connect_protocol::provisioning::IdentityKind::Ai => ParticipantKind::Ai,
            connect_protocol::provisioning::IdentityKind::System => ParticipantKind::System,
            connect_protocol::provisioning::IdentityKind::External => ParticipantKind::External,
        },
        participant_role(&projection.actor.role),
        projection.actor.membership_epoch,
        projection.conversation_revision,
        projection.actor.active,
    )
    .map_err(|_| Error::forbidden())
}

/// The public observer role is receive-only in the native coordinator.
pub(crate) fn participant_role(value: &str) -> ParticipantRole {
    if value == "observer" {
        ParticipantRole::Observer
    } else {
        ParticipantRole::Custom(value.into())
    }
}

impl Drop for Runtime {
    fn drop(&mut self) {
        // Last Runtime owner cannot discard retained fatal payloads inside the
        // admitted container. Move them out before ordinary watcher/Core Drop.
        let (failed, observed, begins) = {
            let jobs = self
                .consultation_jobs
                .get_mut()
                .unwrap_or_else(|p| p.into_inner());
            (
                jobs.take_failed(),
                jobs.take_observed(),
                jobs.take_unconfirmed_begin(),
            )
        };
        if !failed.is_empty() || !observed.is_empty() || !begins.is_empty() {
            self.retirement_failed
                .store(true, std::sync::atomic::Ordering::Release);
            self.stop.cancel();
        }
        for payload in failed {
            payload.report_and_release();
        }
        for actual in observed {
            actual.report_and_release();
        }
        for outcome in begins {
            outcome.report_and_release();
        }
        self.stop.cancel();
        if let Some(mut watcher) = self
            .media_authorization_watcher
            .get_mut()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
        {
            let _ = watcher.shutdown();
        }
        if let Ok(worker) = self.native_recovery_worker.get_mut() {
            if let Some(worker) = worker.take() {
                worker.abort();
            }
        }
        if let Ok(worker) = self.session_reconnect_worker.get_mut() {
            if let Some(worker) = worker.take() {
                worker.abort();
            }
        }
        if let Ok(worker) = self.session_lifecycle_worker.get_mut() {
            if let Some(worker) = worker.take() {
                worker.abort();
            }
        }
    }
}

pub(crate) fn endpoint_transport(
    transport: Transport,
) -> Result<connect_protocol::provisioning::EndpointTransport> {
    match transport {
        Transport::Quic => Ok(connect_protocol::provisioning::EndpointTransport::Quic),
        Transport::WebTransport => {
            Ok(connect_protocol::provisioning::EndpointTransport::Webtransport)
        }
        _ => Err(Error::forbidden()),
    }
}
pub(crate) fn core_transport(
    transport: &connect_protocol::provisioning::EndpointTransport,
) -> Result<Transport> {
    match transport {
        connect_protocol::provisioning::EndpointTransport::Webrtc => Ok(Transport::WebRtc),
        connect_protocol::provisioning::EndpointTransport::Quic => Ok(Transport::Quic),
        connect_protocol::provisioning::EndpointTransport::Webtransport => {
            Ok(Transport::WebTransport)
        }
        _ => Err(Error::forbidden()),
    }
}
