//! Native engine policy derives every grant from current fenced Store state.
#[cfg(feature = "test-support")]
pub(crate) mod continuation_fixture;
pub(crate) mod credential_refresh;
pub(crate) mod data;
pub(crate) mod data_writes;
mod directory;
mod native_roster;
mod telephone;
mod telephone_directory;
pub(crate) use telephone_directory::Registration as TelephoneRegistration;
mod established_native;
pub(crate) use established_native::NativeQuicCut;
pub(crate) mod handoff;
pub(crate) mod ice;
mod lifetime;
pub(crate) use lifetime::PhysicalRetirement;
mod native_snapshots;
mod packet_metadata;
mod packets;
mod published;
pub(crate) mod route_enrollment;
use published::Published;
mod owner_allocation;
pub(crate) mod owner_move;
mod owner_projection;
mod owner_revocation;
mod owner_source;
mod owner_start;
pub(crate) mod owner_telephone;
mod owner_webrtc;
pub(crate) mod preparation;
#[cfg(feature = "test-support")]
pub(crate) mod preparation_custody_fixture;
pub(crate) mod public_continuation;
#[cfg(feature = "test-support")]
pub(crate) mod publication_fixture;
pub(crate) mod receiver_drains;
pub(crate) mod reconciliation;
#[cfg(any(test, feature = "test-support"))]
pub(crate) mod registry_probe;
pub(crate) mod replacement;
pub(crate) use owner_webrtc::ReadyReceipt;
mod owner_adoption;
mod owner_audio;
mod owner_continuation;
mod owner_custody;
mod owner_cut;
mod owner_execution;
mod owner_final_current;
mod owner_kept;
mod owner_members;
mod owner_observation;
mod owner_others;
mod owner_packets;
mod owner_program;
mod owner_ready;
mod owner_retirement;
mod owner_routes;
mod owner_start_control;
mod owner_targets;
mod owner_turn;
pub(crate) mod owner_video;
#[cfg(feature = "test-support")]
pub(crate) mod route_enrollment_fixture;
pub(crate) mod sip_installed;
pub(crate) mod source_binding_witness;
mod sources;
#[cfg(feature = "test-support")]
pub mod switch_faults;
#[cfg(feature = "test-support")]
pub(crate) mod video_preparation_fixture;
pub(crate) mod weak_identity;
pub(crate) mod webrtc;
use crate::{canonical_runtime::current_member, StoreInvocationAuthority};
use connect_store::{NativeMediaOrigin, NativeMediaRead, PeerConnectionProjection, Store};
use rvoip_core::{
    ids::{ConnectionId, DeviceId, EndpointId, IdentityId, SessionId},
    relationships::{ConnectionBinding, EndpointBinding, IdentityBinding, SessionAppearance},
    staged_streams::{
        ControlResult, MediaActivation, MediaAuthorityLease, MediaControl, MediaControlIntent,
        MediaOwner, MediaPolicy, MediaPurpose, MediaScope, MediaSource, PreparedMediaObservation,
        StreamControlError,
    },
    stream_lifecycle::{EndpointMediaCapabilities, MediaCapability, MediaFormat, Medium},
    AuthenticatedPrincipal, Transport,
};
use rvoip_uctp::v2::{
    auth_dispatch::AuthorizedEnvelope,
    native_negotiation::{NativeMediaProfile, NativeOfferPlan},
    Scope,
};
use std::{
    any::Any,
    collections::{BTreeMap, BTreeSet},
    sync::{atomic::AtomicBool, Arc, Mutex, Weak},
    time::Duration,
};

fn adoption_pending(
    id: &ConnectionId,
    prepared: &ConnectionBinding,
    committed: bool,
    cancelled: bool,
) -> bool {
    prepared.connection() == id && committed && !cancelled
}

mod final_control;
pub(crate) mod final_post;
mod final_resources;
pub(crate) use final_resources::{
    FinalPhysicalWitness, FinalResourceBank, FinalResourceOwner, FinalResourceWitness,
    FinalTurnResources,
};

pub(crate) type PrivateRouteEntries = [Option<Arc<Connection>>; 3];

pub(crate) struct Connection {
    domain: crate::back_reference::BackRef<Policy>,
    pub origin: Arc<NativeMediaOrigin>,
    /// Original negotiated input to owner-driven media changes. Current
    /// lifetime, credential and exact registry generation are checked at use.
    pub(crate) original_view: Arc<PeerConnectionProjection>,
    pub principal: AuthenticatedPrincipal,
    pub profile: Arc<NativeMediaProfile>,
    pub plan: NativeOfferPlan,
    // Peer support established by the initial offer and actual later commits.
    // Declarations alone never remove rights from an existing usable binding.
    pub(crate) enrollment: route_enrollment::EnrollmentGeneration,
    snapshots: Published<native_snapshots::Routes>,
    established_quic: Option<established_native::NativeQuicBindings>,
    private_audio_retired: Arc<AtomicBool>,
    /// Set for good once this person's renewed sign-in has taken over here.
    renewed: Arc<AtomicBool>,
    pub(crate) physical_retirement: Arc<PhysicalRetirement>,
    lifetime: Published<Option<connect_store::NativeConnectionLifetimeSnapshot>>,
    negotiated_remote: Published<EndpointMediaCapabilities>,
    activation: Published<Option<Arc<crate::canonical_replacement::Activation>>>,
    binding: Published<Option<ConnectionBinding>>,
    preparation: Published<
        Option<Arc<rvoip_core::staged_streams::endpoint_preparation::AudioEndpointPreparation>>,
    >,
    /// The Session owner's published routes (RT-6 step 5). Media checks
    /// read it without the owner; an attachment it does not know is unfenced.
    pub(crate) owner_view: std::sync::OnceLock<Arc<connect_session_runtime::RouteView>>,
    /// The exact live attachment installed by this physical activation.
    routes: Arc<owner_program::Routes>,
    owner_attachment: std::sync::OnceLock<Arc<crate::session_runtime::NativeAttachment>>,
}
pub(crate) struct Policy {
    pub store: Arc<Store>,
    entries: Published<native_roster::Roster<Arc<Connection>>>,
    // A SIP predecessor has no entry whose capacity the new native can inherit.
    takeback_slots: std::sync::atomic::AtomicUsize,
    credential_rtp: Published<BTreeMap<ConnectionId, Arc<credential_refresh::RtpCredentialOwner>>>,
    private_rtp: established_native::private_rtp::Groups,
    staged_targets: owner_targets::Targets,
    replacement_targets: Published<
        BTreeMap<
            ConnectionId,
            crate::back_reference::BackRef<crate::canonical_replacement::TargetPolicy>,
        >,
    >,
    telephone_targets: telephone_directory::Registry<crate::telephone_replacement::media::Policy>,
    initial_targets: telephone_directory::Registry<crate::initial_telephone::policy::Leg>,
    capacity: usize,
    /// Wakes what would otherwise read current state on a timer.
    commits: crate::store_commits::StoreCommits,
    /// RT-6 shadow projection of registered attachments into the Session owner.
    pub(crate) session_owner:
        std::sync::OnceLock<crate::back_reference::BackRef<crate::session_runtime::SessionRuntime>>,
    #[cfg(feature = "test-support")]
    pub(crate) switch_faults: Arc<switch_faults::SwitchFaults>,
    #[cfg(feature = "test-support")]
    busy_first_routes: Arc<std::sync::atomic::AtomicUsize>,
    #[cfg(feature = "test-support")]
    route_enrollment_pauses: Mutex<
        BTreeMap<
            (String, route_enrollment_fixture::RouteEnrollmentBoundary),
            Arc<route_enrollment_fixture::State>,
        >,
    >,
    #[cfg(feature = "test-support")]
    route_enrollment_observations: Mutex<BTreeMap<String, Arc<route_enrollment_fixture::State>>>,
    #[cfg(feature = "test-support")]
    video_preparation_probes: Mutex<BTreeMap<String, Weak<video_preparation_fixture::Probe>>>,
    #[cfg(feature = "test-support")]
    preparation_custody_probes: Mutex<BTreeMap<String, Weak<preparation_custody_fixture::Probe>>>,
    #[cfg(feature = "test-support")]
    replacement_projection_pauses: Mutex<BTreeMap<String, Arc<continuation_fixture::Pause>>>,
    #[cfg(feature = "test-support")]
    held_registry_probes: Mutex<BTreeMap<String, Arc<std::sync::atomic::AtomicUsize>>>,
    #[cfg(feature = "test-support")]
    preparation_registry_probes: Mutex<BTreeMap<String, Arc<registry_probe::RegistryProbe>>>,
    #[cfg(feature = "test-support")]
    replacement_adoption_refusals: Mutex<BTreeMap<String, Arc<std::sync::atomic::AtomicBool>>>,
    #[cfg(feature = "test-support")]
    replacement_data_observer_refusals: Mutex<BTreeMap<String, Arc<std::sync::atomic::AtomicBool>>>,
    #[cfg(feature = "test-support")]
    replacement_publication_retirements: Mutex<BTreeMap<String, publication_fixture::Retirement>>,
}
/// One bounded original native invocation, never retained by a packet port.
// The protocol dispatcher owns the actual signature/physical exchange proof.
#[derive(Clone)]
pub(crate) struct Invocation {
    pub policy: Arc<Policy>,
    pub connection: Arc<Connection>,
    pub authorized: Arc<AuthorizedEnvelope>,
    // Fresh activation proof after the unique signed resource exchange releases
    // its original reader. Never installed in packet ports or idle workers.
    pub resumed: Option<Arc<connect_store::PeerAuthorityGuard>>,
    // The original owned source readers freeze authorization through this
    // bounded invocation. Engine callbacks must never reacquire SQL or grants.
    pub read: Arc<NativeMediaRead>,
    pub participant_revision: u64,
}
fn denied<T>(_: T) -> StreamControlError {
    StreamControlError::Authority
}
/// A busy metadata registry cannot prove source retirement or withdrawn rights.
/// Refuse this poll without converting transient contention into revocation.
#[track_caller]
fn metadata_contention<T>(error: std::sync::TryLockError<T>) -> StreamControlError {
    match error {
        std::sync::TryLockError::WouldBlock => {
            tracing::debug!(target: "connect_service::packet_refusal",
                caller = %std::panic::Location::caller(), "Current media metadata mutex busy");
            StreamControlError::NotReady
        }
        std::sync::TryLockError::Poisoned(_) => StreamControlError::Authority,
    }
}
/// Only transient Store contention is retryable at a packet boundary.
#[track_caller]
pub(crate) fn packet_authority_error(error: connect_protocol::Error) -> StreamControlError {
    tracing::debug!(target: "connect_service::packet_refusal",
        caller = %std::panic::Location::caller(), code = %error.code, detail = %error.message,
        "Current media Store authority refused");
    if error.code == "authority-busy" {
        StreamControlError::NotReady
    } else {
        StreamControlError::Authority
    }
}
fn codec_name(format: &MediaFormat) -> &str {
    match format {
        MediaFormat::Encoded { name, .. } => match name.as_str() {
            "pcmu" => "g.711-mu",
            "pcma" => "g.711-a",
            other => other,
        },
        MediaFormat::ReliableOrdered(rvoip_core::capability::DataProtocol::Text) => "text",
        MediaFormat::ReliableOrdered(rvoip_core::capability::DataProtocol::Json) => "json",
        MediaFormat::ReliableOrdered(rvoip_core::capability::DataProtocol::Binary) => "binary",
    }
}
fn kind(medium: Medium) -> &'static str {
    match medium {
        Medium::Audio => "audio",
        Medium::Video => "video",
        Medium::Screen => "screen",
        Medium::Data => "data",
    }
}
pub(crate) fn allows(
    view: &PeerConnectionProjection,
    medium: Medium,
    format: &MediaFormat,
) -> bool {
    view.endpoint_capabilities.iter().any(|v| v == kind(medium))
        && session_allows(view, medium, format)
}
fn session_allows(view: &PeerConnectionProjection, medium: Medium, format: &MediaFormat) -> bool {
    session_capabilities_allow(
        &view.session.session,
        &view.accepted_capabilities,
        medium,
        format,
    )
}
pub(crate) fn session_capabilities_allow(
    session: &connect_protocol::session_control::SessionView,
    accepted: &serde_json::Value,
    medium: Medium,
    format: &MediaFormat,
) -> bool {
    let kind = kind(medium);
    // Canonical Session data capability names the delivery class. Native
    // text/json/binary formats remain explicit in the negotiated endpoints.
    let codec = if medium == Medium::Data {
        "reliable-ordered"
    } else {
        codec_name(format)
    };
    let equivalent = |name: &str| {
        name.eq_ignore_ascii_case(codec)
            || (codec == "g.711-mu" && name.eq_ignore_ascii_case("pcmu"))
            || (codec == "g.711-a" && name.eq_ignore_ascii_case("pcma"))
    };
    let contains = |value: &serde_json::Value| {
        value
            .as_array()
            .is_some_and(|v| v.iter().any(|v| v.as_str().is_some_and(equivalent)))
    };
    session.media.iter().any(|v| v == kind)
        && contains(&accepted[kind])
        && session
            .capabilities_offer
            .as_ref()
            .is_some_and(|v| contains(&v[kind]))
}
pub(crate) fn filtered(
    view: &PeerConnectionProjection,
    capabilities: &EndpointMediaCapabilities,
) -> EndpointMediaCapabilities {
    let filter = |caps: &[MediaCapability]| {
        caps.iter()
            .filter_map(|cap| {
                let formats = cap
                    .formats
                    .iter()
                    .filter(|f| allows(view, cap.medium, f))
                    .cloned()
                    .collect::<Vec<_>>();
                (!formats.is_empty()).then_some(MediaCapability {
                    medium: cap.medium,
                    formats,
                })
            })
            .collect()
    };
    EndpointMediaCapabilities {
        send: filter(&capabilities.send),
        receive: filter(&capabilities.receive),
        max_streams: capabilities.max_streams,
        renegotiation: capabilities.renegotiation,
    }
}
/// Select codecs only after applying the current Session acceptance and verified
/// endpoint profile. Otherwise a disallowed preferred codec can hide an allowed
/// fallback, even though the final policy correctly refuses that preferred codec.
pub(crate) fn offer_plan(
    view: &PeerConnectionProjection,
    base: &NativeMediaProfile,
    principal: &AuthenticatedPrincipal,
) -> ControlResult<(Arc<NativeMediaProfile>, NativeOfferPlan)> {
    use rvoip_core::capability::AssuranceLevel;
    let assurance = |field: &str, default: AssuranceLevel| {
        base.capabilities()
            .get(field)
            .map(|value| serde_json::from_value(value.clone()).map_err(denied))
            .unwrap_or(Ok(default))
    };
    let profile = Arc::new(
        NativeMediaProfile::new(
            filtered(view, base.engine_capabilities()),
            assurance("identity_assurance_offered", AssuranceLevel::Anonymous)?,
            assurance("identity_assurance_required", AssuranceLevel::Anonymous)?,
        )
        .map(|profile| {
            // Filtering codecs must retain the host's explicit wire profile.
            // Negotiation still requires the peer's offer and confirmation.
            if base.capabilities()["video_feedback"]
                == rvoip_uctp::substrate::VIDEO_FEEDBACK_PROFILE
            {
                profile.with_video_feedback()
            } else {
                profile
            }
        })
        .and_then(|profile| profile.with_codec_preferences(&view.session.session.codec_preferences))
        .map_err(|error|{tracing::debug!(target:"connect_service::canonical_native",?error,"Current native profile refused");denied(error)})?,
    );
    let offer = serde_json::from_value(view.offer.clone()).map_err(denied)?;
    let plan = NativeOfferPlan::parse(&offer, &profile, principal).map_err(|error|{tracing::debug!(target:"connect_service::canonical_native",?error,"Current native offer plan refused");denied(error)})?;
    Ok((profile, plan))
}
impl Connection {
    /// Historical confirmed formats for existing packet IO. Current Store
    /// ceilings and the broker declaration still authorize future choices.
    pub(crate) fn remember_bindings(
        &self,
        bindings: &[rvoip_core::stream_lifecycle::ReadyMediaBinding],
    ) {
        use rvoip_core::stream_lifecycle::StreamDirection;
        let mut known = self
            .negotiated_remote
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        for binding in bindings {
            let stream = &binding.negotiated;
            let add = |set: &mut Vec<MediaCapability>| {
                if let Some(cap) = set.iter_mut().find(|c| c.medium == stream.requested.medium) {
                    if !cap.formats.contains(&stream.format) {
                        cap.formats.push(stream.format.clone());
                    }
                } else {
                    set.push(MediaCapability {
                        medium: stream.requested.medium,
                        formats: vec![stream.format.clone()],
                    });
                }
            };
            if matches!(
                stream.requested.direction,
                StreamDirection::Send | StreamDirection::Both
            ) {
                add(&mut known.receive);
            }
            if matches!(
                stream.requested.direction,
                StreamDirection::Receive | StreamDirection::Both
            ) {
                add(&mut known.send);
            }
        }
    }
    pub(crate) fn activation(
        &self,
    ) -> ControlResult<Option<Arc<crate::canonical_replacement::Activation>>> {
        // Immutable metadata publication is independent of control-side writes.
        Ok(self.activation.snapshot().map_err(denied)?.as_ref().clone())
    }

    pub fn set_activation(
        &self,
        value: Arc<crate::canonical_replacement::Activation>,
    ) -> ControlResult<()> {
        let mut activation = self.activation.lock().map_err(denied)?;
        if activation
            .as_ref()
            .is_some_and(|a| a.confirmed_generation().is_some())
        {
            return Err(StreamControlError::Authority);
        }
        *activation = Some(value);
        Ok(())
    }
    pub(crate) fn owner(
        &self,
        view: &PeerConnectionProjection,
        principal: &AuthenticatedPrincipal,
        route: bool,
    ) -> ControlResult<MediaOwner> {
        self.owner_with_remote(view, principal, route, None)
    }
    fn owner_with_remote(
        &self,
        view: &PeerConnectionProjection,
        principal: &AuthenticatedPrincipal,
        route: bool,
        negotiation: Option<&EndpointMediaCapabilities>,
    ) -> ControlResult<MediaOwner> {
        if !rvoip_core::staged_streams::reliable_data::same_credential(&self.principal, principal)
            || view.runtime_connection_id != self.origin.runtime_connection_id()
            || view.connection.generation != self.origin.generation()
        {
            return Err(StreamControlError::Authority);
        }
        let member = current_member(principal, &view.session).map_err(denied)?;
        let binding = IdentityBinding::from_authenticated(
            principal,
            IdentityId::from_string(view.session.actor.identity_id.clone()),
            chrono::Utc::now(),
        )
        .map_err(denied)?;
        let mut endpoint = EndpointBinding::provision(
            binding.clone(),
            EndpointId::from_string(view.connection.endpoint_id.clone()),
            DeviceId::from_string(view.device_id.clone()),
            crate::canonical_runtime::core_transport(&view.endpoint_transport).map_err(denied)?,
            view.endpoint_address.clone(),
        )
        .map_err(denied)?;
        // This label records the trusted resolver. The real verified endpoint,
        // Device/key and lifetime were just checked under the retained Store fence.
        endpoint
            .verify(&binding, "connect-store".into(), chrono::Utc::now())
            .map_err(denied)?;
        let presence = SessionAppearance::admit(
            &member,
            SessionId::from_string(view.connection.session_id.clone()),
            Some(crate::canonical_runtime::participant_role(
                &view.presence_role,
            )),
        )
        .map_err(denied)?;
        let saved = self.binding.snapshot().map_err(denied)?;
        let connection = if let Some(binding) = saved.as_ref() {
            binding.clone()
        } else {
            // Initial binding publication is a state change. Established media
            // never enters this writer; later generations adopt their actual
            // Core binding before publication.
            if view.connection.generation != 1 {
                return Err(StreamControlError::Authority);
            }
            let mut saved = self.binding.try_lock().map_err(metadata_contention)?;
            if let Some(binding) = saved.as_ref() {
                binding.clone()
            } else {
                let binding = ConnectionBinding::prepare(
                    &member,
                    &presence,
                    &endpoint,
                    ConnectionId::from_string(view.runtime_connection_id.clone()),
                )
                .map_err(denied)?;
                *saved = Some(binding.clone());
                binding
            }
        };
        connection
            .require_current(&member, &presence)
            .map_err(denied)?;
        if connection.endpoint() != endpoint.endpoint()
            || connection.device() != endpoint.device()
            || connection.generation() != view.connection.generation
        {
            return Err(StreamControlError::Authority);
        }
        let local = filtered(view, self.profile.engine_capabilities());
        let remote = match negotiation {
            Some(remote) => filtered(view, remote),
            None => {
                let remote = self.negotiated_remote.snapshot().map_err(denied)?;
                filtered(view, &remote)
            }
        };
        // Current accepted capabilities authorize media kinds independently
        // of the initial selection. Actual ports and the exact held command
        // still gate every stream; adding a kind requires real negotiation.
        let intersection = |local: &[MediaCapability], remote: &[MediaCapability]| {
            local
                .iter()
                .filter(|cap| {
                    remote.iter().any(|peer| {
                        peer.medium == cap.medium
                            && cap
                                .formats
                                .iter()
                                .any(|format| peer.formats.contains(format))
                    })
                })
                .map(|cap| cap.medium)
                .collect::<BTreeSet<_>>()
        };
        let send_media = intersection(&local.send, &remote.receive);
        let receive_media = intersection(&local.receive, &remote.send);
        Ok(MediaOwner {
            actor: member.clone(),
            member,
            presence,
            endpoint,
            connection,
            may_control: true,
            send_media,
            receive_media,
            local,
            remote,
            may_route_source: route,
        })
    }
}
impl Policy {
    pub(crate) fn commits(&self) -> crate::store_commits::CommitWaiter {
        self.commits.waiter(&self.store)
    }
    #[cfg(feature = "test-support")]
    pub(crate) fn private_audio_endpoints_for_test(&self) -> connect_protocol::Result<usize> {
        Ok(self.private_rtp.snapshot().len())
    }

    /// One exact pre-Core negative injection; it cannot grant or run media.
    #[cfg(feature = "test-support")]
    pub(crate) fn refuse_replacement_adoption_once_for_test(
        &self,
        record: &str,
    ) -> connect_protocol::Result<Arc<std::sync::atomic::AtomicBool>> {
        let mut refusals = self
            .replacement_adoption_refusals
            .lock()
            .map_err(|_| connect_protocol::Error::storage())?;
        if refusals.contains_key(record) {
            return Err(connect_protocol::Error::forbidden());
        }
        let armed = Arc::new(std::sync::atomic::AtomicBool::new(true));
        refusals.insert(record.into(), armed.clone());
        Ok(armed)
    }
    /// Make the exact pending Data writer fail its real scope validation.
    #[cfg(feature = "test-support")]
    pub(crate) fn refuse_data_observer_once_for_test(
        &self,
        record: &str,
    ) -> connect_protocol::Result<Arc<std::sync::atomic::AtomicBool>> {
        let mut refusals = self
            .replacement_data_observer_refusals
            .lock()
            .map_err(|_| connect_protocol::Error::storage())?;
        if refusals.contains_key(record) {
            return Err(connect_protocol::Error::forbidden());
        }
        let armed = Arc::new(std::sync::atomic::AtomicBool::new(true));
        refusals.insert(record.into(), armed.clone());
        Ok(armed)
    }
    #[cfg(feature = "test-support")]
    pub(crate) fn arm_held_registry_probe_for_test(
        &self,
        operation: &str,
    ) -> connect_protocol::Result<Arc<std::sync::atomic::AtomicUsize>> {
        let mut probes = self
            .held_registry_probes
            .lock()
            .map_err(|_| connect_protocol::Error::storage())?;
        if probes.contains_key(operation) {
            return Err(connect_protocol::Error::forbidden());
        }
        // 0=armed, 1=entered, 2=legacy refusal and held-owner success, 3=failed comparison.
        let state = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        probes.insert(operation.into(), state.clone());
        Ok(state)
    }
    #[cfg(feature = "test-support")]
    pub(crate) fn probe_held_registry_for_test(
        &self,
        operation: &str,
        probe: impl FnOnce() -> (bool, ControlResult<MediaOwner>),
    ) -> Option<ControlResult<MediaOwner>> {
        use std::sync::atomic::Ordering;
        // A contended test probe is an explicit pre-effect metadata refusal,
        // never an unarmed None and never a consumed/failed comparison.
        let mut probes = match self.held_registry_probes.try_lock() {
            Ok(probes) => probes,
            Err(std::sync::TryLockError::WouldBlock) => {
                return Some(Err(StreamControlError::MetadataBusy))
            }
            Err(std::sync::TryLockError::Poisoned(_)) => {
                return Some(Err(StreamControlError::Authority))
            }
        };
        if !probes.contains_key(operation) {
            return None;
        }
        let _registry = match self.entries.try_lock() {
            Ok(registry) => registry,
            Err(std::sync::TryLockError::WouldBlock) => {
                return Some(Err(StreamControlError::MetadataBusy))
            }
            Err(std::sync::TryLockError::Poisoned(_)) => {
                return Some(Err(StreamControlError::Authority))
            }
        };
        let state = probes
            .remove(operation)
            .expect("same armed probe under guard");
        drop(probes);
        state.store(1, Ordering::Release);
        let (legacy_refused, current) = probe();
        state.store(
            if legacy_refused && current.is_ok() {
                2
            } else {
                3
            },
            Ordering::Release,
        );
        Some(current)
    }
    /// Exercise the original initial-mute dispatch while all packet target
    /// registries are genuinely excluded. The once-only gate itself is not
    /// replayed; only its original synchronous policy admission is entered.
    #[cfg(feature = "test-support")]
    pub(crate) fn probe_start_dispatch_for_test(
        &self,
        operation: &str,
        connection: &ConnectionId,
        probe: impl FnOnce() -> (bool, bool, ControlResult<MediaControl>),
    ) -> Option<ControlResult<MediaControl>> {
        use std::sync::atomic::Ordering;
        let state = self
            .held_registry_probes
            .lock()
            .ok()?
            .remove(&format!("start-dispatch:{operation}"))?;
        state.store(1, Ordering::Release);
        let _initial = self
            .initial_targets
            .lock()
            .expect("original initial registry");
        let _telephone = self
            .telephone_targets
            .lock()
            .expect("original telephone registry");
        let _replacement = self
            .replacement_targets
            .lock()
            .expect("original replacement registry");
        let original_lookups_busy = self.initial_targets.try_lock().is_err()
            && self.telephone_targets.try_lock().is_err()
            && self.replacement_targets.try_lock().is_err();
        let published_lookups_current = self.initial_target(connection).is_ok()
            && self.telephone_target(connection).is_ok()
            && self
                .replacement_target(connection)
                .is_ok_and(|target| target.is_some());
        let (foreign_refused, expired_refused, current) = probe();
        eprintln!("original start dispatch: lookups_busy={original_lookups_busy} foreign_refused={foreign_refused} expired_refused={expired_refused} held_ok={}", current.is_ok());
        state.store(
            if original_lookups_busy
                && published_lookups_current
                && foreign_refused
                && expired_refused
                && current.is_ok()
            {
                2
            } else {
                3
            },
            Ordering::Release,
        );
        Some(current)
    }
    /// Exercise actual post-publication attachment with this original registry
    /// excluded. No mock grant, media packet or replacement attempt is created.
    #[cfg(feature = "test-support")]
    pub(crate) fn probe_lifecycle_registry_for_test(
        &self,
        operation: &str,
        id: &ConnectionId,
        activate: impl FnOnce() -> connect_protocol::Result<()>,
    ) -> Option<connect_protocol::Result<()>> {
        use std::sync::atomic::Ordering;
        let state = self
            .held_registry_probes
            .lock()
            .ok()?
            .remove(&format!("lifecycle:{operation}"))?;
        state.store(1, Ordering::Release);
        let Ok(registry) = self.entries.lock() else {
            return Some(Err(connect_protocol::Error::forbidden()));
        };
        let original_installed = registry.contains_key(id);
        let writer_busy_and_readable = self.entries.try_lock().is_err() && self.entry(id).is_ok();
        let result = activate();
        state.store(
            if original_installed && writer_busy_and_readable && result.is_ok() {
                2
            } else {
                3
            },
            Ordering::Release,
        );
        Some(result)
    }
    #[cfg(feature = "test-support")]
    pub(crate) fn with_registry_for_test(
        &self,
        hold: impl FnOnce(),
    ) -> connect_protocol::Result<()> {
        let _entries = self
            .entries
            .lock()
            .map_err(|_| connect_protocol::Error::storage())?;
        hold();
        Ok(())
    }
    #[cfg(feature = "test-support")]
    pub(crate) fn with_activation_for_test(
        &self,
        connection_id: &str,
        hold: impl FnOnce(),
    ) -> connect_protocol::Result<()> {
        let entry = self
            .entries
            .lock()
            .map_err(|_| connect_protocol::Error::storage())?
            .public(connection_id)
            .find(|e| e.origin.connection_id() == connection_id)
            .cloned()
            .ok_or_else(connect_protocol::Error::forbidden)?;
        let _activation = entry
            .activation
            .lock()
            .map_err(|_| connect_protocol::Error::storage())?;
        hold();
        Ok(())
    }
    #[cfg(feature = "test-support")]
    pub(crate) fn with_native_binding_for_test(
        &self,
        connection_id: &str,
        hold: impl FnOnce(),
    ) -> connect_protocol::Result<()> {
        let entry = self
            .entries
            .lock()
            .map_err(|_| connect_protocol::Error::storage())?
            .public(connection_id)
            .find(|e| e.origin.connection_id() == connection_id)
            .cloned()
            .ok_or_else(connect_protocol::Error::forbidden)?;
        let _binding = entry
            .binding
            .lock()
            .map_err(|_| connect_protocol::Error::storage())?;
        hold();
        Ok(())
    }
    pub(crate) fn register_replacement_target(
        &self,
        target: &Arc<crate::canonical_replacement::TargetPolicy>,
    ) -> ControlResult<()> {
        if !std::ptr::eq(self, Arc::as_ptr(&target.base))
            || self
                .entries
                .try_lock()
                .map_err(denied)?
                .contains_key(target.pending.binding().connection())
        {
            return Err(StreamControlError::Authority);
        }
        let mut targets = self.replacement_targets.try_lock().map_err(denied)?;
        targets.retain(|_, t| t.strong_count() > 0);
        if targets.len() >= self.capacity
            || targets.contains_key(target.pending.binding().connection())
        {
            return Err(StreamControlError::Authority);
        }
        targets.insert(
            target.pending.binding().connection().clone(),
            Arc::downgrade(target).into(),
        );
        Ok(())
    }
    fn replacement_target(
        &self,
        id: &ConnectionId,
    ) -> ControlResult<Option<Arc<crate::canonical_replacement::TargetPolicy>>> {
        Ok(self
            .replacement_targets
            .snapshot()
            .map_err(denied)?
            .get(id)
            .and_then(crate::back_reference::BackRef::upgrade)
            // Dispatch state only; the ordinary path still takes fresh Store
            // and actual resource admission. This flag never grants media.
            .filter(|target| {
                !target
                    .public_continuation
                    .get()
                    .is_some_and(|continuation| continuation.ordinary())
            }))
    }
    pub fn new(store: Arc<Store>, capacity: usize) -> Arc<Self> {
        Arc::new(Self {
            store,
            entries: native_roster::new(),
            takeback_slots: Default::default(),
            credential_rtp: Published::default(),
            private_rtp: established_native::private_rtp::Groups::new(capacity),
            staged_targets: Default::default(),
            replacement_targets: Published::new(BTreeMap::new()),
            telephone_targets: telephone_directory::new(),
            initial_targets: telephone_directory::new(),
            capacity,
            commits: Default::default(),
            session_owner: std::sync::OnceLock::new(),
            #[cfg(feature = "test-support")]
            switch_faults: Default::default(),
            #[cfg(feature = "test-support")]
            busy_first_routes: Default::default(),
            #[cfg(feature = "test-support")]
            route_enrollment_pauses: Default::default(),
            #[cfg(feature = "test-support")]
            route_enrollment_observations: Default::default(),
            #[cfg(feature = "test-support")]
            replacement_projection_pauses: Default::default(),
            #[cfg(feature = "test-support")]
            replacement_adoption_refusals: Default::default(),
            #[cfg(feature = "test-support")]
            held_registry_probes: Default::default(),
            #[cfg(feature = "test-support")]
            video_preparation_probes: Default::default(),
            #[cfg(feature = "test-support")]
            preparation_custody_probes: Default::default(),
            #[cfg(feature = "test-support")]
            preparation_registry_probes: Default::default(),
            #[cfg(feature = "test-support")]
            replacement_data_observer_refusals: Default::default(),
            #[cfg(feature = "test-support")]
            replacement_publication_retirements: Default::default(),
        })
    }
    pub fn register(
        self: &Arc<Self>,
        origin: Arc<NativeMediaOrigin>,
        principal: AuthenticatedPrincipal,
        base: &NativeMediaProfile,
        read: &NativeMediaRead,
    ) -> ControlResult<Arc<Connection>> {
        if read.target().runtime_connection_id != origin.runtime_connection_id()
            || read.target().connection.connection_id != origin.connection_id()
            || read.target().connection.participant_id != origin.participant_id()
            || read.target().connection.membership_epoch != origin.membership_epoch()
            || read.target().connection.generation != origin.generation()
        {
            return Err(StreamControlError::Authority);
        }
        let (profile, plan) = offer_plan(read.target(), base, &principal)?;
        if !read.current() {
            return Err(StreamControlError::Authority);
        }
        let id = ConnectionId::from_string(origin.runtime_connection_id().to_owned());
        let mut entries = self.entries.lock().map_err(denied)?;
        if let Some(previous) = entries.get(&id) {
            // A successful registration transfers access to the retirement
            // token. Only this exact attempt may observe its previous entry.
            if !Arc::ptr_eq(&previous.origin, &origin) {
                return Err(StreamControlError::Authority);
            }
            if !rvoip_core::staged_streams::reliable_data::same_credential(
                &previous.principal,
                &principal,
            ) || previous.plan.selected() != plan.selected()
                || previous.plan.rejected() != plan.rejected()
            {
                return Err(StreamControlError::Authority);
            }
            return Ok(previous.clone());
        }
        if entries.len() >= self.available_native_capacity() {
            return Err(rvoip_core::stream_lifecycle::MediaTransitionError::Capacity.into());
        }
        let negotiated_remote = Published::new(plan.remote_capabilities().clone());
        let connection = Arc::new(Connection {
            original_view: Arc::new(read.target().clone()),
            domain: Arc::downgrade(self).into(),
            origin,
            principal,
            profile,
            plan,
            enrollment: Default::default(),
            snapshots: Default::default(),
            private_audio_retired: Default::default(),
            physical_retirement: Default::default(),
            established_quic: established_native::NativeQuicBindings::for_view(read.target(), true),
            lifetime: Default::default(),
            negotiated_remote,
            activation: Published::new(None),
            binding: Published::new(None),
            preparation: Published::new(None),
            owner_view: Default::default(),
            routes: Default::default(),
            owner_attachment: Default::default(),
            renewed: Default::default(),
        });
        // Really hold this Connection's own route map through its first
        // registration, which then reports the contention itself.
        #[cfg(feature = "test-support")]
        let held = self
            .busy_first_routes
            .fetch_update(
                std::sync::atomic::Ordering::AcqRel,
                std::sync::atomic::Ordering::Acquire,
                |left| left.checked_sub(1),
            )
            .ok()
            .map(|_| connection.snapshots.lock());
        let prepared = connection.prepare_snapshot_route(&self.store, None);
        #[cfg(feature = "test-support")]
        drop(held);
        prepared.map_err(packet_authority_error)?;
        entries.insert(id, connection.clone());
        drop(entries);
        self.project_attach(&connection, read.target());
        Ok(connection)
    }

    fn project_attach(&self, connection: &Connection, view: &PeerConnectionProjection) {
        let role = &view.presence_role;
        let topology_revision = view.session.session.topology_revision;
        let Some(owner) = self
            .session_owner
            .get()
            .and_then(crate::back_reference::BackRef::upgrade)
        else {
            return;
        };
        let origin = &connection.origin;
        let (Some(key), Ok(id), Ok(participant)) = (
            crate::session_runtime::session_key(
                connection.principal.tenant.as_deref(),
                origin.session_id(),
            ),
            connect_session_runtime::ConnectionId::new(origin.runtime_connection_id()),
            connect_session_runtime::ParticipantId::new(origin.participant_id()),
        ) else {
            return;
        };
        match owner.project_bound_attachment(
            crate::session_runtime::Attachment {
                key,
                connection: id.clone(),
                participant,
                membership_epoch: origin.membership_epoch(),
                public: origin.connection_id(),
                conversation: origin.conversation_id(),
                topology_revision,
                identity: &connection.principal.subject,
                role,
            },
            Some(&connection.owner_attachment),
        ) {
            Ok((slot, _)) => {
                // Removal can win between registry publication and this
                // owner turn. Undo only this exact physical admission.
                let runtime_id = ConnectionId::from_string(origin.runtime_connection_id());
                if !self.entries.snapshot().is_ok_and(|all| {
                    all.get(&runtime_id)
                        .is_some_and(|live| std::ptr::eq(live.as_ref(), connection))
                }) {
                    self.project_detach(connection);
                    return;
                }
                if !owner.project_origin(
                    &id,
                    slot,
                    origin.conversation_id(),
                    view.session.conversation_k,
                    &view.session.initiator_identity,
                    origin.membership_epoch(),
                ) {
                    tracing::warn!(target: "connect_service::session_runtime",
                        "Session authorization projection unavailable");
                }
                if let Ok(view) = owner.route_view(slot) {
                    let _ = connection.owner_view.set(view);
                }
                // A device that is still taking over is named once it did.
                if view.private_consultation.is_none()
                    && view.offer.get("replacement_preparation").is_none()
                {
                    if let Some(writer) = owner.membership.get() {
                        writer.delivery.attached(origin);
                    }
                }
            }
            Err(crate::session_runtime::ProjectError::Refused(error)) => {
                tracing::warn!(target: "connect_service::session_runtime", ?error,
                    "Attachment projection refused by the Session gate");
            }
            Err(error) => {
                tracing::debug!(target: "connect_service::session_runtime", ?error,
                    "Attachment projection refused");
            }
        }
    }
    /// Called after the sealed public observation commits, never for a
    /// private preparation. A late callback cannot join a replacement slot.
    pub(crate) fn project_public_flow(
        &self,
        connection: &Connection,
        expires: i64,
        fact: connect_store::NativeConnectionFlowFact,
    ) -> bool {
        let Some(owner) = self
            .session_owner
            .get()
            .and_then(crate::back_reference::BackRef::upgrade)
        else {
            return false;
        };
        let origin = &connection.origin;
        let (Some(bound), Ok(id), Ok(participant)) = (
            connection.owner_attachment.get(),
            connect_session_runtime::ConnectionId::new(origin.runtime_connection_id()),
            connect_session_runtime::ParticipantId::new(origin.participant_id()),
        ) else {
            return false;
        };
        let (slot, generation) = bound.snapshot();
        // Only the physical binding identifies the predecessor. Prepared
        // metadata alone cannot prove that a replacement happened.
        let replaces = connection.binding.snapshot().ok().and_then(|slot| {
            slot.as_ref()
                .as_ref()?
                .replaces()
                .map(|old| old.as_str().to_owned())
        });
        let projected = matches!(
            owner.turn(slot, |s| {
                let result = if s.conversation() != Some(origin.conversation_id())
                    || expires <= chrono::Utc::now().timestamp()
                {
                    false
                } else if s.has_membership_owner() {
                    s.attachment(&id).is_some_and(|a| {
                        a.participant == participant
                            && a.membership_epoch == origin.membership_epoch()
                    }) && s.member_public_flow(&id, generation).is_ok()
                        && owner.membership.get().is_some_and(|writer| {
                            writer.delivery.observed(
                                origin,
                                bound.registered,
                                connection
                                    .original_view
                                    .endpoint_transport
                                    .event_substrate(),
                                replaces,
                                expires,
                                fact,
                            );
                            true
                        })
                } else {
                    s.public_flow(&id, &participant, origin.membership_epoch(), generation)
                        .is_ok()
                };
                (result, vec![])
            }),
            Ok(true)
        );
        if !projected {
            tracing::debug!(target:"connect_service::session_runtime","Stale public readiness projection refused");
        }
        projected
    }
    /// The finished record names every Connection that carried audio, private
    /// ones too. Called once their private audience was applied and recorded.
    pub(crate) fn keep_private_lineage<'a>(&self, receivers: impl IntoIterator<Item = &'a String>) {
        let Some(owner) = self
            .session_owner
            .get()
            .and_then(crate::back_reference::BackRef::upgrade)
        else {
            return;
        };
        let Some(writer) = owner.membership.get() else {
            return;
        };
        for id in receivers {
            let id = ConnectionId::from_string(id.clone());
            if let Ok(entry) = self.entry(&id) {
                if entry.original_view.private_consultation.is_some() {
                    writer.delivery.consulted(&entry.origin);
                }
            } else if let Ok(Some(call)) = self.initial_target(&id) {
                let origin = call.signal.origin();
                if origin.source().is_private_candidate() {
                    writer.delivery.consulted_phone(origin);
                }
            }
        }
    }
    fn project_detach(&self, connection: &Connection) {
        let Some(owner) = self
            .session_owner
            .get()
            .and_then(crate::back_reference::BackRef::upgrade)
        else {
            return;
        };
        let (Some(bound), Ok(id)) = (
            connection.owner_attachment.get(),
            connect_session_runtime::ConnectionId::new(connection.origin.runtime_connection_id()),
        ) else {
            return;
        };
        if owner.disconnect_native(&id, bound).is_ok() {
            if let Some(writer) = owner.membership.get() {
                writer
                    .delivery
                    .disconnected(connection.origin.session_id(), &id, bound.registered);
            }
        }
    }
    pub(crate) fn origin(&self, id: &ConnectionId) -> Option<Arc<NativeMediaOrigin>> {
        self.entries
            .snapshot()
            .ok()?
            .get(id)
            .map(|e| e.origin.clone())
    }
    /// Resource-bearing entries and Weak target registries, never permissions.
    /// Each try_lock releases before another registry or serialization is entered.
    pub(crate) fn retention_counts(&self) -> serde_json::Value {
        let entries = self.entries.try_lock().ok().map(|entries| entries.len());
        let replacement = self.replacement_targets.try_lock().ok().map(|entries| {
            (
                entries.len(),
                entries.values().filter(|p| p.strong_count() > 0).count(),
            )
        });
        let telephone = self
            .telephone_targets
            .try_lock()
            .ok()
            .map(|entries| entries.counts());
        let initial = self
            .initial_targets
            .try_lock()
            .ok()
            .map(|entries| entries.counts());
        serde_json::json!({"connection_strong_entries": entries,
            "replacement_weak_entries_and_with_strong_owner": replacement,
            "telephone_weak_entries_and_with_strong_owner": telephone,
            "initial_weak_entries_and_with_strong_owner": initial})
    }
    pub(crate) fn remove(&self, id: &ConnectionId) {
        self.remove_selected(id, |_| true);
    }

    fn remove_incarnation(&self, id: &ConnectionId, expected: &Arc<Connection>) {
        self.remove_selected(id, |live| native_roster::same_incarnation(live, expected));
    }

    pub(crate) fn remove_physical(&self, id: &ConnectionId, token: &Arc<PhysicalRetirement>) {
        self.remove_selected(id, |live| {
            live.is_some_and(|e| Arc::ptr_eq(&e.physical_retirement, token))
        });
    }

    fn remove_selected(
        &self,
        id: &ConnectionId,
        expected: impl FnOnce(Option<&Arc<Connection>>) -> bool,
    ) {
        if let Some(entry) = self.take_selected(id, expected) {
            self.project_detach(&entry);
        }
    }

    fn take_selected(
        &self,
        id: &ConnectionId,
        expected: impl FnOnce(Option<&Arc<Connection>>) -> bool,
    ) -> Option<Arc<Connection>> {
        let mut entries = self.entries.lock().unwrap_or_else(|p| p.into_inner());
        if !expected(entries.get(id)) {
            return None;
        }
        if let Some(binding) = entries
            .get(id)
            .and_then(|entry| entry.established_quic.as_ref())
        {
            binding.retire();
        }
        let removed = entries.remove(id);
        drop(entries);
        self.remove_private_rtp_member(id);
        if let Some(connection) = &removed {
            connection.origin.retire_runtime_successor();
            connection.physical_retirement.detach();
            connection.physical_retirement.changed.notify_waiters();
        }
        removed
    }
    pub(crate) fn assistant_source(
        &self,
        public_id: &str,
        generation: u64,
    ) -> connect_protocol::Result<Arc<Connection>> {
        let entries = self
            .entries
            .snapshot()
            .map_err(|_| connect_protocol::Error::storage())?;
        let mut candidates = entries.public(public_id).filter(|entry| {
            entry.origin.connection_id() == public_id && entry.origin.generation() == generation
        });
        let source = candidates.next().cloned().ok_or_else(|| {
            connect_protocol::Error::new("not-ready", "Assistant native source is not registered")
        })?;
        if candidates.next().is_some() {
            return Err(connect_protocol::Error::forbidden());
        }
        Ok(source)
    }
    pub(crate) fn entry(&self, id: &ConnectionId) -> ControlResult<Arc<Connection>> {
        self.entries
            .snapshot()
            .map_err(denied)?
            .get(id)
            .cloned()
            .ok_or(StreamControlError::Authority)
    }
    /// A known replacement can be journaled before its ordinary media policy
    /// is adopted. Defer metadata preparation for that exact committed target;
    /// the caller retains its original attempt, authorization and deadline.
    /// This lookup never lends provisional packet or control authority.
    fn stream_entry(&self, id: &ConnectionId) -> ControlResult<Arc<Connection>> {
        // Adoption takes these registries in the same order. Keep both views
        // stable so removal of the provisional entry cannot hide an adoption.
        let entries = self.entries.try_lock().map_err(metadata_contention)?;
        if let Some(entry) = entries.get(id) {
            return Ok(entry.clone());
        }
        let targets = self
            .replacement_targets
            .try_lock()
            .map_err(metadata_contention)?;
        let adopting = targets
            .get(id)
            .and_then(crate::back_reference::BackRef::upgrade)
            .is_some_and(|target| {
                target.root.upgrade().is_some_and(|root| {
                    adoption_pending(
                        id,
                        target.pending.binding(),
                        root.handle.is_committed(),
                        root.handle.cancellation().is_cancelled(),
                    )
                })
            });
        if adopting {
            Err(StreamControlError::NotReady)
        } else {
            Err(StreamControlError::Authority)
        }
    }
    fn scope(&self, scope: &MediaScope<'_>, entry: &Connection) -> ControlResult<()> {
        if !entry
            .domain
            .upgrade()
            .is_some_and(|policy| std::ptr::eq(self, Arc::as_ptr(&policy)))
            || scope.conversation.as_str() != entry.origin.conversation_id()
            || scope.session.as_str() != entry.origin.session_id()
            || scope.connection.as_str() != entry.origin.runtime_connection_id()
            || !rvoip_core::staged_streams::reliable_data::same_credential(
                scope.principal,
                &entry.principal,
            )
        {
            return Err(StreamControlError::Authority);
        }
        Ok(())
    }
    fn held_read(
        &self,
        i: &Invocation,
        source: Option<&NativeMediaOrigin>,
    ) -> ControlResult<Arc<NativeMediaRead>> {
        let a = &i.authorized;
        let proof = i.resumed.as_deref().or_else(|| {
            a.authority::<StoreInvocationAuthority>()
                .and_then(|a| a.peer_guard())
        });
        if !i
            .connection
            .domain
            .upgrade()
            .is_some_and(|policy| std::ptr::eq(self, Arc::as_ptr(&policy)))
            || !std::ptr::eq(self, Arc::as_ptr(&i.policy))
            || a.envelope().kind() != "connection.offer"
            || a.envelope().scope(Scope::Conversation)
                != Some(i.connection.origin.conversation_id())
            || a.envelope().scope(Scope::Session) != Some(i.connection.origin.session_id())
            || a.envelope().scope(Scope::Connection) != Some(i.connection.origin.connection_id())
        {
            return Err(StreamControlError::Authority);
        }
        let granted = match proof {
            Some(proof) => proof.current(),
            None => i.read.session_activation_for(&i.connection.origin),
        };
        if source.is_some() || !granted || !i.read.current() {
            return Err(StreamControlError::Authority);
        }
        // Original source authorization is held by these exact readers. A
        // logical cancellation is rechecked outside engine fences before
        // admission and by the final durable commit; every packet still takes
        // a fresh attempt/source read. This view grants no idle publication.
        let read = i.read.clone();
        Ok(read)
    }
}
type ContinuationPublications =
    [Option<rvoip_core::orchestrator::participant_control::CurrentReplacementPublication>; 2];
struct Fresh {
    owner: MediaOwner,
    _read: Arc<NativeMediaRead>,
    weak: std::sync::Weak<dyn Any + Send + Sync>,
    // Active IO only. Queued packets can retain only the weak reference above.
    _source: Option<Arc<NativeMediaRead>>,
    // Exact target/source slots retain actual IO publications in that order.
    // The ordinary path needs no continuation heap allocation.
    _continuations: ContinuationPublications,
}
impl Fresh {
    fn new(owner: MediaOwner, read: NativeMediaRead, source: Option<Arc<NativeMediaRead>>) -> Self {
        let read = Arc::new(read);
        // Keep one weak anchor while any IO for this original packet is live.
        // A short-lived child must not hide an older, still-owned source read.
        let anchor = source.as_ref().unwrap_or(&read);
        let erased: Arc<dyn Any + Send + Sync> = anchor.clone();
        Self {
            owner,
            _read: read,
            weak: Arc::downgrade(&erased),
            _source: source,
            _continuations: [None, None],
        }
    }
    fn with_continuations(mut self, current: ContinuationPublications) -> Self {
        self._continuations = current;
        self
    }
}
// Queue metadata only. The Fresh lease still retains the actual IO fences.
struct PacketEpoch(connect_store::NativeMediaSnapshotEpoch);
impl rvoip_core::staged_streams::PacketEpoch for PacketEpoch {
    fn current(&self) -> bool {
        self.0.current()
    }
}
impl MediaAuthorityLease for Fresh {
    fn authority(&self) -> &MediaOwner {
        &self.owner
    }
    fn expires_at(&self) -> Option<chrono::DateTime<chrono::Utc>> {
        Some(
            chrono::DateTime::from_timestamp(self._read.expires_at(), 0)
                .unwrap_or(chrono::DateTime::<chrono::Utc>::MIN_UTC),
        )
    }
    fn packet_epoch(&self) -> Option<Arc<dyn rvoip_core::staged_streams::PacketEpoch>> {
        self._read.packet_epoch().map(|epoch| {
            Arc::new(PacketEpoch(epoch)) as Arc<dyn rvoip_core::staged_streams::PacketEpoch>
        })
    }
    fn packet_context(&self) -> Option<&(dyn Any + Send + Sync)> {
        Some(&self.weak)
    }
}
struct Held {
    invocation: Arc<Invocation>,
    owner: MediaOwner,
}
impl Held {
    fn base(&self) -> ControlResult<MediaOwner> {
        let i = &self.invocation;
        let read = i.policy.held_read(i, None)?;
        i.connection
            .owner(read.target(), i.authorized.principal(), false)
            .map_err(|error| {tracing::debug!(target:"connect_service::canonical_native",?error,"Held native owner refused");error})
    }
}
impl MediaAuthorityLease for Held {
    fn authority(&self) -> &MediaOwner {
        &self.owner
    }
    fn control_owner(&self) -> ControlResult<Box<MediaOwner>> {
        let owner = self.base()?;
        match self
            .invocation
            .connection
            .activation()?
            .filter(|a| a.confirmed_generation().is_some())
        {
            Some(activation) => Ok(Box::new(activation.current(owner).map_err(|error| {tracing::debug!(target:"connect_service::canonical_native",?error,"Held native activation refused");error})?)),
            None => Ok(Box::new(owner)),
        }
    }
    fn control_prepared(
        &self,
        prepared: &Arc<PreparedMediaObservation>,
    ) -> ControlResult<Box<MediaOwner>> {
        let owner = self.base()?;

        let activation = self
            .invocation
            .connection
            .activation()?
            .ok_or(StreamControlError::NotReady)?;
        Ok(Box::new(activation.prepare(prepared, owner).map_err(|error| {tracing::debug!(target:"connect_service::canonical_native",?error,"Held native resource preparation refused");error})?))
    }
}
impl MediaPolicy for Policy {
    fn needs_private_start_rtp(
        &self,
        plan: &rvoip_core::staged_streams::audience::AudioAudiencePlan,
        held: &(dyn Any + Send + Sync),
    ) -> ControlResult<bool> {
        let Some(invocation) = held.downcast_ref::<consultation::AudienceInvocation>() else {
            return Ok(false);
        };
        if !std::ptr::eq(self, Arc::as_ptr(&invocation.policy))
            || !invocation.plan.same_intent(plan)
            || !invocation.read.current()
            || invocation.cancel.is_cancelled()
        {
            return Err(StreamControlError::Authority);
        }
        #[cfg(feature = "test-support")]
        self.switch_faults.inside()?;
        Ok(matches!(
            invocation.read,
            consultation::AudienceRead::Consult(..)
        ))
    }

    fn needs_private_restore_rtp(&self, held: &(dyn Any + Send + Sync)) -> ControlResult<bool> {
        #[cfg(feature = "test-support")]
        self.switch_faults.inside()?;
        self.needs_restored_rtp(held)
    }

    fn stage_private_audio_restore(
        &self,
        plan: &rvoip_core::staged_streams::audience::AudioAudiencePlan,
        edges: &[rvoip_core::staged_streams::SelectedRtpEdge],
        publishers: &[rvoip_core::staged_streams::SelectedRtpPort],
        held: &(dyn Any + Send + Sync),
    ) -> ControlResult<Option<Box<dyn rvoip_core::staged_streams::PrivateAudioPublication>>> {
        self.stage_restored_rtp(plan, edges, publishers, held)
    }

    fn stage_private_audio_publication(
        &self,
        plan: &rvoip_core::staged_streams::audience::AudioAudiencePlan,
        edges: &[rvoip_core::staged_streams::SelectedRtpEdge],
        held: &(dyn Any + Send + Sync),
    ) -> ControlResult<Option<Box<dyn rvoip_core::staged_streams::PrivateAudioPublication>>> {
        self.stage_private_rtp(plan, edges, held)
    }

    fn current_established_rtp_packet(
        &self,
        scope: &MediaScope<'_>,
        transport: Transport,
        binding: &rvoip_core::stream_lifecycle::ReadyMediaBinding,
    ) -> Option<ControlResult<Arc<dyn MediaAuthorityLease + Sync>>> {
        // The established fast path returns before packet_current. Trace
        // the actual policy invocation while the joint fixture is armed.
        #[cfg(feature = "test-support")]
        let _probe = self.store.observe_packet_policy_for_test();
        // Before every other answer: a published private consultation.
        if let Some(refusal) = self.outside_private_group(scope) {
            return Some(Err(refusal));
        }
        let ordinary = || self.current_sip_rtp_packet(scope, transport, binding);
        // This unchanged SIP receiver remains on its original adapter. Consult
        // the newly selected publisher's exact programme at the same Core cut.
        if let (Transport::Sip, MediaPurpose::Receive { source }) = (transport, &scope.purpose) {
            match self.staged_targets.active(&source.connection) {
                Ok(Some(staged)) => {
                    if let Some(admit) = staged
                        .routes()
                        .retained_sip(scope, transport, binding, &ordinary)
                    {
                        return Some(admit);
                    }
                }
                Err(error) => return Some(Err(error)),
                Ok(None) => {
                    if let Ok(entry) = self.entry(&source.connection) {
                        if let Some(admit) = entry
                            .routes
                            .retained_sip(scope, transport, binding, &ordinary)
                        {
                            return Some(admit);
                        }
                    }
                }
            }
        }
        match self.staged_targets.active(scope.connection) {
            Ok(Some(staged)) => {
                // A moved phone in a private pair keeps its public programme
                // for the return. Until then only the pair's route decides.
                if matches!(staged, owner_targets::Active::Telephone(_)) {
                    if let Some(private) =
                        self.current_private_rtp_packet(scope, transport, binding)
                    {
                        return Some(private);
                    }
                }
                return staged.routes().admit(scope, transport, binding);
            }
            Err(error) => return Some(Err(error)),
            Ok(None) => {}
        }
        if let Ok(target) = self.entry(scope.connection) {
            if let Some(result) =
                target
                    .routes
                    .admit_installed(scope, transport, binding, &ordinary, || {
                        self.current_native_quic_packet(scope, transport, binding, Some(&target))
                            .unwrap_or(Err(StreamControlError::Authority))
                    })
            {
                return Some(result);
            }
        }
        if let (
            Transport::Quic | Transport::WebTransport | Transport::WebRtc,
            MediaPurpose::Receive { source },
        ) = (transport, &scope.purpose)
        {
            let carried = match self.staged_targets.active(&source.connection) {
                Ok(Some(staged)) => staged
                    .routes()
                    .admit_other(scope, source, transport, binding),
                Ok(None) => self
                    .entry(&source.connection)
                    .ok()
                    .and_then(|entry| entry.routes.admit_other(scope, source, transport, binding)),
                Err(error) => return Some(Err(error)),
            };
            if carried.is_some() {
                return carried;
            }
        }
        self.current_private_rtp_packet(scope, transport, binding)
            .or_else(|| {
                if transport == Transport::Sip {
                    return self.current_sip_rtp_packet(scope, transport, binding);
                }
                self.current_native_quic_packet(scope, transport, binding, None)
                    .or_else(|| self.current_sip_rtp_packet(scope, transport, binding))
            })
    }
    fn current_original_old_video_restore(
        &self,
        scope: &MediaScope<'_>,
        original: &rvoip_core::staged_streams::old_video_freeze::OldVideoRestoreScope,
        held: &(dyn Any + Send + Sync),
    ) -> ControlResult<MediaControl> {
        if let Some(i) = held.downcast_ref::<owner_video::cleanup::Restore>() {
            return i.control(self, scope, original);
        }
        let invocation = held
            .downcast_ref::<crate::canonical_replacement::discard::RestoreInvocation>()
            .ok_or(StreamControlError::Authority)?;
        if !invocation.belongs_to(self) {
            return Err(StreamControlError::Authority);
        }
        invocation.control(scope, original)
    }
    fn current_public_video_reservation(
        &self,
        scope: &MediaScope<'_>,
        original: &rvoip_core::staged_streams::public_video_reservation::PublicVideoReservationPreparation,
        held: &(dyn Any + Send + Sync),
    ) -> ControlResult<Box<dyn MediaAuthorityLease>> {
        if let Some(invocation) = held.downcast_ref::<owner_continuation::Invocation>() {
            return invocation.reserve_video(self, scope, original);
        }
        let invocation = held
            .downcast_ref::<crate::canonical_replacement::continuation::Invocation>()
            .ok_or(StreamControlError::Authority)?;
        if !std::ptr::eq(self, Arc::as_ptr(&invocation.policy.base)) {
            return Err(StreamControlError::Authority);
        }
        invocation.public_video_reservation(scope, original)
    }
    fn current_public_video_warm(
        &self,
        scope: &MediaScope<'_>,
        warm: &rvoip_core::staged_streams::direct_subscriptions::PostCutPublicVideoScope,
        held: Option<&(dyn Any + Send + Sync)>,
    ) -> ControlResult<Box<dyn MediaAuthorityLease>> {
        self.inside_or_outside(scope)?;
        if let Some(staged) = self.staged_targets.get(scope.connection)? {
            return staged.bind_warm(scope, warm, held);
        }
        if let Some(held) = held {
            let invocation = held
                .downcast_ref::<crate::canonical_replacement::continuation::Invocation>()
                .ok_or(StreamControlError::Authority)?;
            if !std::ptr::eq(self, Arc::as_ptr(&invocation.policy.base)) {
                return Err(StreamControlError::Authority);
            }
            return invocation.public_video_warm(scope, warm);
        }
        // No held invocation means actual fresh packet admission. The existing
        // state-change snapshot supplies current authority without inline SQL.
        self.replacement_target(scope.connection)?
            .ok_or(StreamControlError::Authority)?
            .public_video_warm(scope, warm)
    }
    fn current_pre_cut_public_video_bridge(
        &self,
        scope: &MediaScope<'_>,
        bridge: &rvoip_core::staged_streams::direct_subscriptions::PreCutPublicVideoBridgeScope,
        held: Option<&(dyn Any + Send + Sync)>,
    ) -> ControlResult<Box<dyn MediaAuthorityLease>> {
        self.inside_or_outside(scope)?;
        if let Some(staged) = self.staged_targets.get(scope.connection)? {
            return staged.bind_bridge(scope, bridge, held);
        }
        if let Some(held) = held {
            let invocation = held
                .downcast_ref::<crate::canonical_replacement::continuation::Invocation>()
                .ok_or(StreamControlError::Authority)?;
            if !std::ptr::eq(self, Arc::as_ptr(&invocation.policy.base)) {
                return Err(StreamControlError::Authority);
            }
            return invocation.pre_cut_public_video_bridge(scope, bridge);
        }
        self.replacement_target(scope.connection)?
            .ok_or(StreamControlError::Authority)?
            .pre_cut_public_video_bridge(scope, bridge)
    }
    fn current_transport_update(
        &self,
        scope: &MediaScope<'_>,
        expected: u64,
        held: &(dyn Any + Send + Sync),
    ) -> ControlResult<Box<dyn MediaAuthorityLease>> {
        held.downcast_ref::<ice::Invocation>()
            .ok_or(StreamControlError::Authority)?
            .current(self, scope, expected)
    }
    fn current_device_replacement_signal(
        &self,
        scope: &rvoip_core::orchestrator::participant_control::DeviceReplacementSignalScope<'_>,
        held: Option<&(dyn Any + Send + Sync)>,
    ) -> ControlResult<Box<dyn MediaAuthorityLease>> {
        if let Some(i) = held.and_then(|h| h.downcast_ref::<owner_telephone::scene::Scene>()) {
            return i.signal(self, scope);
        }
        if let Some(i) = held.and_then(|h| h.downcast_ref::<owner_continuation::Invocation>()) {
            return i.signal(self, scope);
        }
        if let Some(i) = held.and_then(|h| {
            h.downcast_ref::<crate::telephone_replacement::continuation::Invocation>()
        }) {
            if !std::ptr::eq(self, Arc::as_ptr(&i.runtime.media)) {
                return Err(StreamControlError::Authority);
            }
            return i.signal(scope);
        }
        let i = held
            .and_then(|h| {
                h.downcast_ref::<crate::canonical_replacement::continuation::Invocation>()
            })
            .ok_or(StreamControlError::Authority)?;
        if !std::ptr::eq(self, Arc::as_ptr(&i.policy.base)) {
            return Err(StreamControlError::Authority);
        }
        i.signal(scope)
    }

    fn current_audio_preparation(
        &self,
        scope: &MediaScope<'_>,
        purpose: &rvoip_core::staged_streams::local_audio::LocalAudioPurpose,
    ) -> ControlResult<Box<dyn MediaAuthorityLease>> {
        if let Some(staged) = self.staged_targets.active(scope.connection)? {
            return staged.lease(scope, Some(purpose), false);
        }
        if let Some(target) = self.telephone_target(scope.connection)? {
            return target.current_audio_preparation(scope, purpose);
        }
        if let Some(target) = self.replacement_target(scope.connection)? {
            return target.current_audio_preparation(scope, purpose);
        }
        self.preparation_authority(scope, purpose, false)
    }
    fn current_local_audio(
        &self,
        scope: &MediaScope<'_>,
        purpose: &rvoip_core::staged_streams::local_audio::LocalAudioPurpose,
    ) -> ControlResult<Box<dyn MediaAuthorityLease>> {
        if let Some(staged) = self.staged_targets.active(scope.connection)? {
            return staged.lease(scope, Some(purpose), true);
        }
        if let Some(target) = self.telephone_target(scope.connection)? {
            return target.current_local_audio(scope, purpose);
        }
        if let Some(target) = self.replacement_target(scope.connection)? {
            return target.current_local_audio(scope, purpose);
        }
        self.preparation_authority(scope, purpose, true)
    }

    fn current_data(
        &self,
        scope: &MediaScope<'_>,
        data: &rvoip_core::staged_streams::reliable_data::StagedData,
        held: Option<&(dyn Any + Send + Sync)>,
    ) -> ControlResult<Box<dyn MediaAuthorityLease>> {
        self.inside_or_outside(scope)?;
        self.data_authority(scope, data, held)
    }
    fn current(&self, scope: &MediaScope<'_>) -> ControlResult<Box<dyn MediaAuthorityLease>> {
        self.inside_or_outside(scope)?;
        self.packet_current(scope, None, false)
    }
    fn current_original_ingress(
        &self,
        scope: &MediaScope<'_>,
    ) -> ControlResult<Box<dyn MediaAuthorityLease>> {
        if !matches!(scope.purpose, MediaPurpose::Publish) {
            return Err(StreamControlError::Authority);
        }
        self.packet_current_inner(scope, None, true, true)
    }
    fn current_queued(
        &self,
        scope: &MediaScope<'_>,
    ) -> ControlResult<Box<dyn MediaAuthorityLease>> {
        if !matches!(
            scope.purpose,
            MediaPurpose::Publish | MediaPurpose::Receive { .. }
        ) {
            return Err(StreamControlError::Authority);
        }
        self.inside_or_outside(scope)?;
        self.packet_current(scope, None, true)
    }
    fn current_packet(
        &self,
        scope: &MediaScope<'_>,
        context: &(dyn Any + Send + Sync),
    ) -> ControlResult<Box<dyn MediaAuthorityLease>> {
        if !matches!(
            scope.purpose,
            MediaPurpose::Publish | MediaPurpose::Receive { .. }
        ) {
            return Err(StreamControlError::Authority);
        }
        self.inside_or_outside(scope)?;
        let read = context
            .downcast_ref::<std::sync::Weak<dyn Any + Send + Sync>>()
            .and_then(std::sync::Weak::upgrade)
            .and_then(|read| read.downcast::<NativeMediaRead>().ok())
            .ok_or(StreamControlError::Authority)?;
        self.packet_current(scope, Some(read), true)
    }
    fn current_participant_receive(
        &self,
        scope: &MediaScope<'_>,
        source: &rvoip_core::staged_streams::MediaParticipantSource,
    ) -> ControlResult<Box<dyn MediaAuthorityLease>> {
        if self.apart(scope.connection, &source.connection) {
            return Err(StreamControlError::Authority);
        }
        if let Some(target) = self.initial_target(scope.connection)? {
            return target.current_participant_receive(scope, source);
        }
        self.fresh_participant_receive(scope, source)
    }
    fn current_control(
        &self,
        scope: &MediaScope<'_>,
        intent: &MediaControlIntent<'_>,
        held: &(dyn Any + Send + Sync),
    ) -> ControlResult<MediaControl> {
        if let Some(i) = held.downcast_ref::<owner_continuation::Invocation>() {
            return i.media_control(self, scope, intent);
        }
        if let Some(cut) = held.downcast_ref::<owner_telephone::commit::Commit>() {
            return cut.media(self, scope, intent);
        }
        if let Some(scene) = held.downcast_ref::<owner_telephone::scene::Scene>() {
            return scene.media(self, scope, intent);
        }
        if let Some(audio) = held.downcast_ref::<Arc<owner_telephone::audio::Audio>>() {
            return audio.resources(self, scope, intent);
        }
        if let Some(start) = held.downcast_ref::<owner_start_control::Invocation>() {
            return start.control(self, scope, intent);
        }
        #[cfg(feature = "test-support")]
        if let Some(result) = crate::canonical_replacement::probe_held_start_control_for_test(
            self, scope, intent, held,
        ) {
            return result;
        }
        // Startup owns its exact target policy too. Do not consult unrelated
        // packet-routing registries before its unchanged current authority.
        if let Some(result) =
            crate::canonical_replacement::held_start_control(self, scope, intent, held)
        {
            return result;
        }
        // A held replacement already owns exact scene entries and current
        // Store custody. Unrelated packet-registry contention is not a changed
        // command grant; dispatch the sealed invocation before packet routing.
        if let Some(i) =
            held.downcast_ref::<crate::canonical_replacement::continuation::Invocation>()
        {
            if !std::ptr::eq(self, Arc::as_ptr(&i.policy.base)) {
                return Err(StreamControlError::Authority);
            }
            return i.media_control(scope, intent);
        }
        if let Some(target) = self.initial_target(scope.connection)? {
            return target.current_control(scope, intent, held);
        }
        if let Some(target) = self.telephone_target(scope.connection)? {
            return target.current_control(scope, intent, held);
        }
        if let Some(target) = self.replacement_target(scope.connection)? {
            return target.current_control(scope, intent, held);
        }

        if let Some(i) = held.downcast_ref::<webrtc::RtcInvocation>() {
            return i.media_control(self, scope, intent);
        }
        if let Some(i) = held.downcast_ref::<credential_refresh::Invocation>() {
            return i.control(self, scope, intent);
        }
        if let Some(i) =
            held.downcast_ref::<crate::telephone_replacement::continuation::Invocation>()
        {
            if !std::ptr::eq(self, Arc::as_ptr(&i.runtime.media)) {
                return Err(StreamControlError::Authority);
            }
            return i.media_control(scope, intent);
        }
        if let Some(i) = held.downcast_ref::<handoff::HandoffInvocation>() {
            return self.consultation_control(scope, intent, &i.audience());
        }
        if let Some(i) = held.downcast_ref::<consultation::AudienceInvocation>() {
            return self.consultation_control(scope, intent, i);
        }
        if let Some(i) = held.downcast_ref::<Arc<rvoip_uctp::v2::native_subscriptions::NativeSubscriptionInvocation>>() {
            return self.reconciliation_control(scope, intent, i.clone());
        }
        if let Some(i)=held.downcast_ref::<Arc<rvoip_uctp::v2::native_session_codecs::NativeSessionCodecInvocation>>() {return self.codec_control(scope,intent,i.clone());}
        if let Some(i) = held.downcast_ref::<streams::StreamInvocation>() {
            return self.stream_control(scope, intent, i).map_err(|error|{tracing::debug!(target:"connect_service::canonical_native_streams",?error,"Native stream control policy refused");error});
        }
        let i = Arc::new(
            held.downcast_ref::<Invocation>()
                .ok_or(StreamControlError::Authority)?
                .clone(),
        );

        self.scope(scope, &i.connection)?;

        match intent {
            MediaControlIntent::Initialize => (),
            MediaControlIntent::Gate {
                expected,
                streams,
                action,
            } if (i.read.target().private_consultation.is_some()
                || i.read.target().handoff_preparation)
                && *expected == 1
                && *action == rvoip_core::stream_lifecycle::StreamGateAction::Mute
                && **streams
                    == i.connection
                        .plan
                        .selected()
                        .iter()
                        .filter(|s| {
                            s.requested.direction
                                != rvoip_core::stream_lifecycle::StreamDirection::Send
                        })
                        .map(|s| s.requested.logical_id.clone())
                        .collect::<BTreeSet<_>>() =>
            {
                ()
            }
            MediaControlIntent::PreparePrivateAudio {
                operation,
                expected,
            } if (i.read.target().private_consultation.is_some()
                || i.read.target().handoff_preparation)
                && *operation == i.connection.origin.offer_record_id()
                && *expected == 2 =>
            {
                ()
            }
            MediaControlIntent::Change {
                expected,
                desired,
                replace,
            } if *expected == i.authorized.envelope().expected_revision().unwrap_or(0)
                && desired
                    .iter()
                    .eq(i.connection.plan.selected().iter().map(|s| &s.requested))
                && replace.is_empty() =>
            {
                ()
            }
            _ => return Err(StreamControlError::Authority),
        }

        let read = self.held_read(&i, None)?;

        let owner = i.connection.owner(read.target(), scope.principal, false)?;

        MediaControl::new(
            Box::new(Held {
                invocation: i.clone(),
                owner,
            }),
            i.authorized.invocation_cancellation(),
            tokio::time::Instant::now() + Duration::from_secs(30),
        )
    }
}
pub(crate) fn source_matches(
    source: &MediaSource,
    entry: &Connection,
    view: &PeerConnectionProjection,
) -> ControlResult<()> {
    if !matches!(view.connection.state.as_str(), "ready" | "active") {
        return Err(StreamControlError::NotReady);
    }
    let owner = entry.owner(view, &entry.principal, false)?;
    let ready = entry
        .activation()?
        .ok_or(StreamControlError::NotReady)?
        .current(owner)?;
    source_descriptor_matches(source, entry, view, &ready)
}

/// Compare the exact negotiated source only after the caller proves the
/// current activation from its own authority.
fn source_descriptor_matches(
    source: &MediaSource,
    entry: &Connection,
    view: &PeerConnectionProjection,
    ready: &MediaOwner,
) -> ControlResult<()> {
    if ready.connection.generation() != source.connection_generation {
        return Err(StreamControlError::Authority);
    }

    if source.conversation.as_str() != entry.origin.conversation_id()
        || source.session.as_str() != entry.origin.session_id()
        || source.connection.as_str() != entry.origin.runtime_connection_id()
        || source.participant.as_str() != view.connection.participant_id
        || source.membership_epoch != view.connection.membership_epoch
        || source.connection_generation != view.connection.generation
        || !entry.plan.selected().iter().any(|s| {
            s.requested.logical_id == source.logical_id
                && allows(view, s.requested.medium, &s.format)
        })
    {
        return Err(StreamControlError::Authority);
    }
    Ok(())
}

pub(crate) mod consultation;
mod participants;
mod roles;
pub(crate) mod streams;
#[cfg(test)]
pub(crate) mod test_owner;
#[cfg(test)]
mod tests;
