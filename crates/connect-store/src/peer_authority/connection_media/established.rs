//! Bind signed ordinary Native, WebRTC and WebTransport RTP routes to process-owned epochs.
use super::*;
pub(crate) mod handoff_cut;
mod negotiated;
mod private_consultation;
mod private_replacement;
mod private_return;
mod replacement_cut;
mod session;
mod sip_peer;
use crate::media_authorization::established::{Key, Route};
use connect_protocol::provisioning::EndpointTransport;
use negotiated::NegotiatedRtp;
pub(super) use private_consultation::PreparedPrivateAudio;
pub(crate) use private_consultation::{attach_physical_bindings, same_origin};
pub use private_consultation::{NativePrivateConsultationSeal, PublicAudienceClosed};
pub(crate) use replacement_cut::CutRoutes;
pub use replacement_cut::{NativeEstablishedReplacementPermit, NativeEstablishedRouteRequest};
pub(crate) use sip_peer::EstablishedSipPeer;
use std::{collections::BTreeSet, time::Instant};

/// One installed native route. Retaining packet epochs never pins the SQL,
/// authority scopes or process lock that originally admitted this route.
pub struct NativeEstablishedMedia<T> {
    route: Arc<Route>,
    seal: Arc<Seal>,
    payload: T,
    expires_at: i64,
    source_may_publish: bool,
}
impl<T> NativeEstablishedMedia<T> {
    fn new(route: Arc<Route>, seal: Arc<Seal>, payload: T, expires_at: i64) -> Self {
        // A unary RTP route admits the target's ingress. A selected receive
        // edge carries its source's media, even when the target is an Observer.
        let publisher = seal
            .captured
            .source
            .as_ref()
            .unwrap_or(&seal.captured.target);
        let source_may_publish =
            connect_protocol::session_control::role_permits_rtp_source(&publisher.role);
        Self {
            route,
            seal,
            payload,
            expires_at,
            source_may_publish,
        }
    }

    /// A negotiated selection can stay installed for an Observer. Only the
    /// control plane uses its binding to wire listeners and track later changes.
    pub fn selected_binding(&self) -> Result<&T> {
        if self.seal.session_current() && self.route.epoch.current() {
            Ok(&self.payload)
        } else {
            Err(Error::forbidden())
        }
    }
    /// Admit media using the source permission captured under the same
    /// Session-participant fence that revokes old grants before role commit.
    pub fn admit(&self) -> Result<&T> {
        if !self.source_may_publish {
            return Err(Error::forbidden());
        }
        self.selected_binding()
    }
    /// The binding of a route that is paused while a change of its Session is
    /// saved. It names the route a packet waits for and admits nothing.
    pub fn paused_binding(&self) -> Option<&T> {
        (self.source_may_publish && !self.is_terminal()).then_some(&self.payload)
    }
    /// Distinguish definitive stop from an exact write awaiting reconciliation.
    pub fn is_terminal(&self) -> bool {
        self.seal.session_terminal() || self.route.epoch.is_terminal()
    }
    pub fn packet_epoch(&self) -> NativeMediaSnapshotEpoch {
        NativeMediaSnapshotEpoch {
            route: self.route.epoch.clone(),
            sessions: [
                self.seal.captured.target.session.clone(),
                self.seal
                    .captured
                    .source
                    .as_ref()
                    .map(|rights| rights.session.clone())
                    .unwrap_or_default(),
            ],
            source: None,
            source_may_publish: self.source_may_publish,
        }
    }
    pub fn expires_at(&self) -> i64 {
        self.expires_at
    }
    /// Retire the exact public binding before the physical route is closed or
    /// replaced. Previously queued holders observe the same final stop.
    pub fn retire(&self) {
        self.route.epoch.revoke();
    }
}

/// Immutable control-time facts without the scoped Read owner that validated them.
pub struct NativeEstablishedMediaFacts<'a> {
    target: &'a PeerConnectionProjection,
    source: Option<&'a PeerConnectionProjection>,
    expires_at: i64,
    may_subscribe: bool,
}
impl NativeEstablishedMediaFacts<'_> {
    pub fn target(&self) -> &PeerConnectionProjection {
        self.target
    }
    pub fn source(&self) -> Option<&PeerConnectionProjection> {
        self.source
    }
    pub fn expires_at(&self) -> i64 {
        self.expires_at
    }
    pub fn permits_subscriptions(&self) -> bool {
        self.may_subscribe
    }
}

/// Canonical authorization key for a negotiated RTP format on one physical Port.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct EstablishedRtpFormat {
    medium: String,
    codec: String,
}
impl EstablishedRtpFormat {
    pub fn new(medium: &str, codec: &str) -> Result<Self> {
        if !matches!(medium, "audio" | "video" | "screen") || codec.is_empty() || codec.len() > 64 {
            return Err(Error::forbidden());
        }
        Ok(Self {
            medium: medium.to_owned(),
            codec: normalize_codec(codec),
        })
    }

    /// Every RTP format one participant may use in a Session: its medium is
    /// enabled, and both the Session offer and this answer name the codec.
    pub(crate) fn enabled(
        media: &[String],
        offered: &serde_json::Value,
        accepted: &serde_json::Value,
    ) -> BTreeSet<Self> {
        let codecs = |capabilities: &serde_json::Value, medium: &str| {
            capabilities[medium]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|codec| codec.as_str())
                .map(normalize_codec)
                .collect::<BTreeSet<_>>()
        };
        let mut enabled = BTreeSet::new();
        for medium in media {
            if !matches!(medium.as_str(), "audio" | "video" | "screen") {
                continue;
            }
            let accepted = codecs(accepted, medium);
            enabled.extend(
                codecs(offered, medium)
                    .into_iter()
                    .filter(|codec| accepted.contains(codec))
                    .map(|codec| Self {
                        medium: medium.clone(),
                        codec,
                    }),
            );
        }
        enabled
    }
}

/// Desired immutable media permissions, derived from actual selected Ports.
/// A receive route names both negotiated sides, which can differ for decoded
/// audio that the system encodes again for the receiver.
#[derive(Clone, Debug, Default, Eq, Ord, PartialEq, PartialOrd)]
pub struct EstablishedRtpFootprint {
    pub target: BTreeSet<EstablishedRtpFormat>,
    pub source: Option<BTreeSet<EstablishedRtpFormat>>,
}

fn normalize_codec(codec: &str) -> String {
    match codec.to_ascii_lowercase().as_str() {
        "pcmu" => "g.711-mu".to_owned(),
        "pcma" => "g.711-a".to_owned(),
        codec => codec.to_owned(),
    }
}

#[derive(Clone, PartialEq)]
struct Rights {
    session: SessionLifetime,
    role: String,
    endpoint_transport: EndpointTransport,
    endpoint_address: String,
    media: NegotiatedRtp,
    offer: serde_json::Value,
}
impl Rights {
    /// Hold only the formats one route uses in its one direction.
    fn select(&mut self, receives: bool, formats: &BTreeSet<EstablishedRtpFormat>) -> Result<()> {
        self.media.select(receives, formats, &self.session)?;
        self.session = self.session.selected(formats)?;
        Ok(())
    }
    fn covered_by(&self, current: &Self) -> bool {
        self.session == current.session
            && self.role == current.role
            && self.endpoint_transport == current.endpoint_transport
            && self.endpoint_address == current.endpoint_address
            && self.media.covered_by(&current.media, &current.session)
            && self.offer == current.offer
    }
    fn capture(view: &PeerConnectionProjection) -> Result<Self> {
        if view.private_consultation.is_some() {
            return Err(Error::forbidden());
        }
        Self::capture_selected(view)
    }

    fn capture_selected(view: &PeerConnectionProjection) -> Result<Self> {
        if !owns_rtp_transport(&view.endpoint_transport)
            || !matches!(view.connection.state.as_str(), "ready" | "active")
            || view.handoff_preparation
            || view.publication_suspended
        {
            return Err(Error::forbidden());
        }
        Ok(Self {
            session: view.session_lifetime.clone(),
            role: view.presence_role.clone(),
            endpoint_transport: view.endpoint_transport.clone(),
            endpoint_address: view.endpoint_address.clone(),
            media: NegotiatedRtp::of(view),
            offer: view.offer.clone(),
        })
    }
}

fn owns_rtp_transport(transport: &EndpointTransport) -> bool {
    matches!(
        transport,
        EndpointTransport::Quic | EndpointTransport::Webrtc | EndpointTransport::Webtransport
    )
}

// The installed RTP grant uses the endpoint, enabled Session media, Session
// offer and participant acceptance. Reliable Data has separate authority.
fn session_media_formats(view: &PeerConnectionProjection) -> BTreeSet<EstablishedRtpFormat> {
    let session = &view.session.session;
    let Some(offered) = &session.capabilities_offer else {
        return BTreeSet::new();
    };
    let mut enabled =
        EstablishedRtpFormat::enabled(&session.media, offered, &view.accepted_capabilities);
    enabled.retain(|format| view.endpoint_capabilities.contains(&format.medium));
    enabled
}

/// Bind a frozen owner's publication to the same RTP ceiling withdrawals as
/// the physical epoch. Format-only edits need not revise stream metadata.
pub(super) fn attach_session_owner_format_keys(
    origin: &NativeMediaOrigin,
    view: &PeerConnectionProjection,
    pcmu_only: bool,
    keys: &mut BTreeSet<Key>,
) -> Result<()> {
    let mut formats = session_media_formats(view);
    if pcmu_only {
        let pcmu = EstablishedRtpFormat::new("audio", "pcmu")?;
        if !formats.contains(&pcmu) {
            return Err(Error::new(
                "unsupported-owner-profile",
                "PCMU is outside the current Session media ceiling",
            ));
        }
        formats = BTreeSet::from([pcmu]);
    }
    for format in &formats {
        attach_format_keys(origin, format, keys);
    }
    Ok(())
}

fn attach_format_keys(
    origin: &NativeMediaOrigin,
    format: &EstablishedRtpFormat,
    keys: &mut BTreeSet<Key>,
) {
    let EstablishedRtpFormat { medium, codec } = format;
    let session = origin.session_id();
    keys.extend([
        Key::rtp("endpoint", &origin.endpoint_id, None, medium, None),
        Key::rtp("session", session, None, medium, None),
        Key::rtp("session", session, None, medium, Some(codec)),
        Key::rtp(
            "session-participant",
            session,
            Some(origin.participant_id()),
            medium,
            Some(codec),
        ),
    ]);
}

fn ordinary_origin(store: &Store, c: &Connection, origin: &NativeMediaOrigin) -> Result<()> {
    if let Some(active) = origin.session_active() {
        current_owner(store, origin)?;
        let (view, _, _) = active.facts()?;
        return Rights::capture(&view).map(|_| ());
    }
    if origin.attempt.current(c, store)?.is_some()
        || handoff_lifetime::current(store, c, origin)?.is_some()
        || crate::connection_control::private_consultation::private_partner(
            c,
            origin.connection_id(),
        )?
        .is_some()
    {
        return Err(Error::forbidden());
    }
    let alive: bool = crate::authority_facts::one(
        c,
        "SELECT EXISTS(SELECT 1 FROM current_native_lifetimes life
                        JOIN current_native_connections route ON route.id=life.connection_id
                        WHERE life.operation_record_id=?1 AND life.connection_id=?2
                          AND life.generation=?3 AND life.runtime_epoch=?4 AND life.retired=0
                          AND route.generation=life.generation
                          AND route.observed_runtime_id=life.runtime_epoch
                          AND route.state IN ('ready','active'))",
        params![
            origin.offer_record_id(),
            origin.connection_id(),
            origin.generation(),
            store.runtime_epoch()
        ],
        |r| r.get(0),
    )?;
    if !alive {
        return Err(Error::forbidden());
    }
    Ok(())
}

fn attach_keys(
    c: &Connection,
    origin: &NativeMediaOrigin,
    view: &PeerConnectionProjection,
    keys: &mut BTreeSet<Key>,
) -> Result<()> {
    attach_origin_keys(c, origin, view, keys)?;
    attach_recipient_key(origin, &subscription_actor(c, origin)?, keys);
    Ok(())
}

fn attach_recipient_key(
    origin: &NativeMediaOrigin,
    actor: &crate::Actor,
    keys: &mut BTreeSet<Key>,
) {
    if !actor.permits_recipient("*") {
        keys.insert(Key::new("session-audience", origin.session_id(), None));
    }
}

fn anchor_keys(
    origin: &NativeMediaOrigin,
    view: &PeerConnectionProjection,
    keys: &mut BTreeSet<Key>,
) {
    for (relation, id) in [
        ("identity", view.session.actor.identity_id.as_str()),
        ("signing-key", origin.binding.key_id.as_str()),
        ("device", origin.binding.device.id.as_str()),
        ("endpoint", origin.endpoint_id.as_str()),
        ("conversation", origin.conversation_id()),
        ("participant", origin.participant_id()),
        ("session", origin.session_id()),
        ("connection", origin.connection_id()),
        ("offer", origin.offer_record_id()),
    ] {
        keys.insert(Key::new(relation, id, None));
    }
    keys.insert(Key::new(
        "credential-epoch",
        origin.offer_record_id(),
        Some(&origin.credential_epoch.to_string()),
    ));
    keys.insert(Key::new(
        "session-participant",
        origin.session_id(),
        Some(origin.participant_id()),
    ));
}

pub(super) fn attach_origin_keys(
    c: &Connection,
    origin: &NativeMediaOrigin,
    view: &PeerConnectionProjection,
    keys: &mut BTreeSet<Key>,
) -> Result<()> {
    anchor_keys(origin, view, keys);
    if let Some(active) = origin.session_active() {
        keys.extend(active.keys().cloned());
        return Ok(());
    }
    for id in &origin.binding.credentials {
        attach_credential_keys(c, id, keys)?;
    }
    Ok(())
}

/// A credential also depends on whoever delegated it and on its enrollment.
pub(crate) fn attach_credential_keys(
    c: &Connection,
    id: &str,
    keys: &mut BTreeSet<Key>,
) -> Result<()> {
    keys.insert(Key::new("credential", id, None));
    let delegation = crate::user_delegation::parent(c, id)?;
    if let Some((issuer, identity)) = delegation {
        keys.insert(Key::new("credential", &issuer, None));
        keys.insert(Key::new("identity", &identity, None));
    }
    let enrollment = crate::enrollment::credential_binding(c, id)?
        .map(|binding| (binding.enrollment_id, binding.completion_record_id));
    if let Some((enrollment, record)) = enrollment {
        keys.insert(Key::new("enrollment", &enrollment, None));
        keys.insert(Key::new("offer", &record, None));
    }
    Ok(())
}

#[derive(Clone)]
struct Capture {
    target: Rights,
    source: Option<Rights>,
    may_subscribe: bool,
    expires_at: i64,
}
struct CheckedFacts {
    captured: Capture,
    target: PeerConnectionProjection,
    source: Option<PeerConnectionProjection>,
    scopes: Vec<AuthorityScope>,
    keys: BTreeSet<Key>,
    may_subscribe: bool,
}

impl Capture {
    fn checked(
        store: &Store,
        c: &Connection,
        target: &NativeMediaOrigin,
        source: Option<&NativeMediaOrigin>,
        owner: &Arc<InstallationOwnership>,
    ) -> Result<CheckedFacts> {
        ordinary_origin(store, c, target)?;
        let may_subscribe = subscription_permission(c, target)?;
        if let Some(source) = source {
            ordinary_origin(store, c, source)?;
            if !may_subscribe {
                return Err(Error::forbidden());
            }
        }
        let (target_view, source_view, scopes, expires_at) =
            views_for_with_runtime(store, c, target, source, ReadPurpose::Media, Some(owner))?;
        let mut keys = BTreeSet::new();
        attach_keys(c, target, &target_view, &mut keys)?;
        if let Some((source, view)) = source.zip(source_view.as_ref()) {
            attach_keys(c, source, view, &mut keys)?;
        }
        Ok(CheckedFacts {
            captured: Self {
                target: Rights::capture(&target_view)?,
                source: source_view.as_ref().map(Rights::capture).transpose()?,
                may_subscribe,
                expires_at,
            },
            target: target_view,
            source: source_view,
            scopes,
            keys,
            may_subscribe,
        })
    }
}

#[derive(Clone)]
pub(super) struct Seal {
    captured: Capture,
    target: NativeMediaOrigin,
    source: Option<NativeMediaOrigin>,
    keys: BTreeSet<Key>,
    replacement: Option<Arc<replacement_cut::ReplacementRoute>>,
    private: Option<Arc<NativePrivateConsultationSeal>>,
    private_replacement: Option<Arc<private_replacement::PrivateReplacement>>,
    private_return: Option<Arc<private_return::PrivateReturn>>,
    handoff: Option<Arc<handoff_cut::HandoffSeal>>,
}
impl Seal {
    fn checked(
        store: &Store,
        c: &Connection,
        target: &NativeMediaOrigin,
        source: Option<&NativeMediaOrigin>,
        read: &NativeMediaRead,
    ) -> Result<Arc<Self>> {
        if Self::session_pair(target, source) {
            return Self::session(store, target, source, read);
        }
        let handoff = handoff_cut::HandoffSeal::settled(store, c, target, &read.owner)?;
        let facts = match &handoff {
            Some(handoff) => handoff.checked_route(store, c, target, source, &read.owner)?,
            None => Capture::checked(store, c, target, source, &read.owner)?,
        };
        Self::from_facts(store, target, source, read, handoff, facts)
    }

    fn from_facts(
        store: &Store,
        target: &NativeMediaOrigin,
        source: Option<&NativeMediaOrigin>,
        read: &NativeMediaRead,
        handoff: Option<Arc<handoff_cut::HandoffSeal>>,
        facts: CheckedFacts,
    ) -> Result<Arc<Self>> {
        let CheckedFacts {
            captured,
            scopes,
            keys,
            ..
        } = facts;
        let held_rights = |view: &PeerConnectionProjection| {
            if handoff.is_some() {
                Rights::capture(&handoff_cut::HandoffSeal::public_projection(view))
            } else {
                Rights::capture(view)
            }
        };
        if !store.authority_covers(read.interval(), &scopes)
            || captured.target != held_rights(read.target())?
            || captured.source != read.source().map(held_rights).transpose()?
            || captured.expires_at < read.expires_at()
        {
            return Err(Error::forbidden());
        }
        Ok(Arc::new(Self {
            captured,
            target: target.clone(),
            source: source.cloned(),
            keys,
            replacement: None,
            private: None,
            private_replacement: None,
            private_return: None,
            handoff,
        }))
    }
    fn selected(&self, footprint: &EstablishedRtpFootprint) -> Result<Arc<Self>> {
        let mut selected = self.clone();
        // A unary route admits what its own person sends. A receive route
        // carries the source's media to the target.
        let receives = selected.captured.source.is_some();
        selected
            .captured
            .target
            .select(receives, &footprint.target)?;
        match (&mut selected.captured.source, &footprint.source) {
            (Some(rights), Some(formats)) => rights.select(false, formats)?,
            (None, None) => {}
            _ => return Err(Error::forbidden()),
        }
        Ok(Arc::new(selected))
    }

    fn index_keys(&self) -> BTreeSet<Key> {
        let mut keys = self.keys.clone();
        let sides = std::iter::once((&self.target, &self.captured.target))
            .chain(self.source.as_ref().zip(self.captured.source.as_ref()));
        for (origin, rights) in sides {
            for format in rights.media.formats() {
                attach_format_keys(origin, format, &mut keys);
            }
        }
        keys
    }

    fn names(&self, target: &NativeMediaOrigin, source: Option<&NativeMediaOrigin>) -> bool {
        Arc::ptr_eq(&self.target.metadata, &target.metadata)
            && match (source, self.source.as_ref()) {
                (None, None) => true,
                (Some(source), Some(sealed)) => Arc::ptr_eq(&source.metadata, &sealed.metadata),
                _ => false,
            }
    }
    fn checked_facts(
        &self,
        store: &Store,
        c: &Connection,
        owner: &Arc<InstallationOwnership>,
    ) -> Result<CheckedFacts> {
        if let Some(replacement) = &self.replacement {
            replacement_cut::check_route(
                store,
                c,
                &replacement.activation,
                replacement.inherited.as_ref(),
                &self.target,
                self.source.as_ref(),
                owner,
            )
        } else if let Some(returned) = &self.private_return {
            returned.checked_route(store, c, &self.target, self.source.as_ref(), owner)
        } else if let Some(private) = &self.private_replacement {
            private.checked_route(store, c, &self.target, self.source.as_ref(), owner)
        } else if let Some(handoff) = &self.handoff {
            handoff.checked_route(store, c, &self.target, self.source.as_ref(), owner)
        } else if let Some(private) = &self.private {
            private.checked_route(store, c, &self.target, self.source.as_ref(), owner)
        } else if Self::session_pair(&self.target, self.source.as_ref()) {
            Capture::session(&self.target, self.source.as_ref(), owner)
        } else {
            Capture::checked(store, c, &self.target, self.source.as_ref(), owner)
        }
    }

    fn recheck(
        &self,
        store: &Store,
        c: &Connection,
        owner: &Arc<InstallationOwnership>,
    ) -> Result<()> {
        let CheckedFacts {
            captured: current,
            keys: current_keys,
            ..
        } = self.checked_facts(store, c, owner)?;
        if current_keys.is_subset(&self.keys)
            && (!self.captured.may_subscribe || current.may_subscribe)
            && self.captured.target.covered_by(&current.target)
            && match (&self.captured.source, &current.source) {
                (None, None) => true,
                (Some(original), Some(current)) => original.covered_by(current),
                _ => false,
            }
            && current.expires_at >= self.captured.expires_at
        {
            return Ok(());
        }
        Err(Error::forbidden())
    }
}

impl Store {
    /// Prepare the exact selected route of one authenticated credential
    /// rotation. This unpublished binding retains no Writer or SQL custody.
    /// The host must select it only under the actual Core credential revision.
    pub fn stage_native_credential_selected_rtp<T: Send + Sync + 'static>(
        &self,
        plan: &NativeCredentialRefreshPlan,
        attempt: &NativeCredentialRefreshAttempt,
        proof: &PeerAuthorityGuard,
        target: &Arc<NativeMediaOrigin>,
        source: Option<&Arc<NativeMediaOrigin>>,
        footprint: &EstablishedRtpFootprint,
        install: impl FnOnce(&NativeEstablishedMediaFacts<'_>) -> Result<T>,
    ) -> Result<Option<NativeEstablishedMedia<T>>> {
        self.stage_credential_rtp(
            plan,
            attempt,
            proof,
            target,
            source,
            footprint,
            None,
            &[],
            install,
        )
    }

    /// Preserve the selected incumbent's specialized private or public
    /// continuation geometry when replacing only its credential.
    pub fn stage_native_credential_selected_rtp_from<T, U>(
        &self,
        incumbent: &NativeEstablishedMedia<U>,
        plan: &NativeCredentialRefreshPlan,
        attempt: &NativeCredentialRefreshAttempt,
        proof: &PeerAuthorityGuard,
        target: &Arc<NativeMediaOrigin>,
        source: Option<&Arc<NativeMediaOrigin>>,
        dependencies: &[Arc<NativeMediaOrigin>],
        footprint: &EstablishedRtpFootprint,
        install: impl FnOnce(&NativeEstablishedMediaFacts<'_>) -> Result<T>,
    ) -> Result<Option<NativeEstablishedMedia<T>>>
    where
        T: Send + Sync + 'static,
    {
        incumbent.selected_binding()?;
        self.stage_credential_rtp(
            plan,
            attempt,
            proof,
            target,
            source,
            footprint,
            Some(&incumbent.seal),
            dependencies,
            install,
        )
    }

    fn stage_credential_rtp<T: Send + Sync + 'static>(
        &self,
        plan: &NativeCredentialRefreshPlan,
        attempt: &NativeCredentialRefreshAttempt,
        proof: &PeerAuthorityGuard,
        target: &Arc<NativeMediaOrigin>,
        source: Option<&Arc<NativeMediaOrigin>>,
        footprint: &EstablishedRtpFootprint,
        incumbent: Option<&Seal>,
        dependencies: &[Arc<NativeMediaOrigin>],
        install: impl FnOnce(&NativeEstablishedMediaFacts<'_>) -> Result<T>,
    ) -> Result<Option<NativeEstablishedMedia<T>>> {
        let owner = self.require_runtime_owner()?;
        // Ordinary Session edges are authorized entirely by the prepared
        // rotation and the two live Session grants. Specialized incumbents
        // retain their own continuation checks below.
        let session = incumbent.is_none() && Seal::session_pair(target, source.map(Arc::as_ref));
        let c = (!session).then(|| self.try_connection()).transpose()?;
        attempt.validate_credential_stage(self, c.as_deref(), plan, proof)?;
        let target = attempt.rtp_origin(plan, target)?;
        let source = source
            .map(|origin| attempt.rtp_origin(plan, origin))
            .transpose()?;
        let private_dependency_rotates = incumbent.is_some_and(|seal| {
            (seal.private.is_some() || seal.private_replacement.is_some())
                && dependencies.iter().any(|origin| {
                    plan.targets()
                        .iter()
                        .any(|target| Arc::ptr_eq(target.next(), origin))
                })
        });
        if target.rtp_credential_projection.is_none()
            && source
                .as_ref()
                .is_none_or(|origin| origin.rtp_credential_projection.is_none())
            && !private_dependency_rotates
        {
            return Err(Error::forbidden());
        }
        if let Some(incumbent) = incumbent {
            if !target.is_same_rtp_incarnation(&incumbent.target)
                || !match (source.as_ref(), incumbent.source.as_ref()) {
                    (Some(source), Some(old)) => source.is_same_rtp_incarnation(old),
                    (None, None) => true,
                    _ => false,
                }
            {
                return Err(Error::forbidden());
            }
            incumbent.selected(footprint)?;
        }
        let actor = |origin: &NativeMediaOrigin| match c.as_deref() {
            Some(c) => subscription_actor(c, origin),
            None => origin
                .session_active()
                .filter(|active| active.current())
                .map(|active| active.actor().clone())
                .ok_or_else(Error::forbidden),
        };
        let target_actor = actor(&target)?;
        if target.rtp_credential_projection.is_some()
            && (!target_actor.permits("connection.offer")
                || (source.is_some() && !target_actor.permits("stream.subscribe")))
        {
            return Ok(None);
        }
        if let Some(source) = &source {
            let source_actor = actor(source)?;
            if (target.rtp_credential_projection.is_some()
                && !target_actor.permits_recipient(&source_actor.identity_id))
                || (source.rtp_credential_projection.is_some()
                    && (!source_actor.permits("connection.offer")
                        || !source_actor.permits_recipient(&target_actor.identity_id)))
            {
                return Ok(None);
            }
        }
        let (mut seal, facts) = if let Some(incumbent) = incumbent {
            let mut seal = incumbent.clone();
            seal.target = target;
            seal.source = source;
            let c = c.as_deref().ok_or_else(Error::forbidden)?;
            seal.refresh_private_dependencies(self, c, plan, attempt, dependencies)?;
            let facts = seal.checked_facts(self, c, &owner)?;
            (seal, facts)
        } else {
            let (handoff, facts) = if let Some(c) = c.as_deref() {
                let handoff = handoff_cut::HandoffSeal::settled(self, c, &target, &owner)?;
                let facts = match &handoff {
                    Some(handoff) => {
                        handoff.checked_route(self, c, &target, source.as_ref(), &owner)?
                    }
                    None => Capture::checked(self, c, &target, source.as_ref(), &owner)?,
                };
                (handoff, facts)
            } else {
                // A projected successor can only be staged here. Ordinary
                // current-pair reads reject it until Core confirms rotation.
                (None, Capture::session(&target, source.as_ref(), &owner)?)
            };
            let seal = Seal {
                captured: facts.captured.clone(),
                target,
                source,
                keys: BTreeSet::new(),
                replacement: None,
                private: None,
                private_replacement: None,
                private_return: None,
                handoff,
            };
            (seal, facts)
        };
        seal.captured = facts.captured;
        seal.keys = facts.keys;
        let seal = seal.selected(footprint)?;
        let expires_at = seal.captured.expires_at;
        let payload = install(&NativeEstablishedMediaFacts {
            target: &facts.target,
            source: facts.source.as_ref(),
            expires_at,
            may_subscribe: facts.may_subscribe,
        })?;
        if !plan.current() || !proof.current() {
            return Err(Error::forbidden());
        }
        let route = self.build_established_route(seal.clone(), &owner)?;
        if session && !seal.session_current() {
            route.epoch.revoke();
            return Err(Error::forbidden());
        }
        drop(c);
        Ok(Some(NativeEstablishedMedia::new(
            route, seal, payload, expires_at,
        )))
    }

    /// Capture an ordinary signed source Read for a control-side selected Port
    /// installation. Private or pending routes retain only their held phase
    /// permission and cannot be materialized by the ordinary installer.
    pub fn try_native_media_read_for_selected_rtp(
        &self,
        target: &NativeMediaOrigin,
        source: Option<&NativeMediaOrigin>,
    ) -> Result<NativeMediaRead> {
        let mut read = self.try_native_media_read(target, source)?;
        if Seal::session_pair(target, source) {
            return self.seal_session_selection(target, source, read);
        }
        let c = self.try_connection()?;
        self.seal_native_establishment(&c, target, source, &mut read)?;
        Ok(read)
    }

    /// Control-plane publication only. `install` receives exact immutable facts.
    /// A caller builds new resources on a new epoch after a relevant change.
    #[cfg(test)]
    pub fn try_install_native_established_media<T: Send + Sync + 'static>(
        &self,
        target: &NativeMediaOrigin,
        source: Option<&NativeMediaOrigin>,
        install: impl FnOnce(&NativeEstablishedMediaFacts<'_>) -> Result<T>,
    ) -> Result<NativeEstablishedMedia<T>> {
        let read = self.try_native_media_read(target, source)?;
        let seal = Seal::ordinary(self, target, source, &read)?;
        self.publish_native_established(&read, seal, install)
    }

    pub fn try_install_native_selected_rtp<T: Send + Sync + 'static>(
        &self,
        target: &NativeMediaOrigin,
        source: Option<&NativeMediaOrigin>,
        footprint: &EstablishedRtpFootprint,
        install: impl FnOnce(&NativeEstablishedMediaFacts<'_>) -> Result<T>,
    ) -> Result<NativeEstablishedMedia<T>> {
        let read = self.try_native_media_read(target, source)?;
        let seal = Seal::ordinary(self, target, source, &read)?.selected(footprint)?;
        self.publish_native_established(&read, seal, install)
    }

    /// Publish from the exact original signed preflight. Only that capture can
    /// supply the uncapped ordinary media expiry. This performs no SQL or file
    /// admission, and an ordinary temporary Read cannot become a stable grant.
    #[cfg(test)]
    pub fn try_install_native_established_media_with_read<T: Send + Sync + 'static>(
        &self,
        target: &NativeMediaOrigin,
        source: Option<&NativeMediaOrigin>,
        read: &NativeMediaRead,
        install: impl FnOnce(&NativeEstablishedMediaFacts<'_>) -> Result<T>,
    ) -> Result<NativeEstablishedMedia<T>> {
        let seal = read
            .established
            .as_ref()
            .filter(|seal| seal.names(target, source))
            .ok_or_else(Error::forbidden)?;
        self.publish_native_established(read, seal.clone(), install)
    }

    /// Create an exact selected-format grant from this pair's original scoped
    /// preflight. The media binding itself never reenters Store.
    pub fn try_install_native_selected_rtp_with_read<T: Send + Sync + 'static>(
        &self,
        target: &NativeMediaOrigin,
        source: Option<&NativeMediaOrigin>,
        read: &NativeMediaRead,
        footprint: &EstablishedRtpFootprint,
        install: impl FnOnce(&NativeEstablishedMediaFacts<'_>) -> Result<T>,
    ) -> Result<NativeEstablishedMedia<T>> {
        let seal = read
            .established
            .as_ref()
            .filter(|seal| seal.names(target, source))
            .ok_or_else(Error::forbidden)?
            .selected(footprint)?;
        self.publish_native_established(read, seal, install)
    }

    pub(super) fn seal_native_establishment(
        &self,
        c: &Connection,
        target: &NativeMediaOrigin,
        source: Option<&NativeMediaOrigin>,
        read: &mut NativeMediaRead,
    ) -> Result<()> {
        match Seal::checked(self, c, target, source, read) {
            Ok(seal) => read.established = Some(seal),
            // Existing preparation, private and non-QUIC reads retain their
            // original temporary custody without obtaining this publication.
            Err(error) if error.code == "forbidden" => {}
            Err(error) => return Err(error),
        }
        Ok(())
    }

    fn publish_native_established<T: Send + Sync + 'static>(
        &self,
        read: &NativeMediaRead,
        seal: Arc<Seal>,
        install: impl FnOnce(&NativeEstablishedMediaFacts<'_>) -> Result<T>,
    ) -> Result<NativeEstablishedMedia<T>> {
        if !read.current()
            || read._live.is_some()
            || read._source_live.is_some()
            || !self.authority.owns(read.interval())
        {
            return Err(Error::forbidden());
        }
        let expires_at = seal.captured.expires_at;
        let public_target;
        let public_source;
        let (target, source) = if seal.handoff.is_some() {
            public_target = handoff_cut::HandoffSeal::public_projection(read.target());
            public_source = read
                .source()
                .map(handoff_cut::HandoffSeal::public_projection);
            (&public_target, public_source.as_ref())
        } else {
            (read.target(), read.source())
        };
        let payload = install(&NativeEstablishedMediaFacts {
            target,
            source,
            expires_at,
            may_subscribe: read.may_subscribe,
        })?;
        if !read.current() {
            return Err(Error::forbidden());
        }
        let route = self.build_established_route(seal.clone(), &read.owner)?;
        Ok(NativeEstablishedMedia::new(
            route, seal, payload, expires_at,
        ))
    }
    fn build_established_route(
        &self,
        seal: Arc<Seal>,
        owner: &Arc<InstallationOwnership>,
    ) -> Result<Arc<Route>> {
        let expiry = chrono::DateTime::from_timestamp(seal.captured.expires_at, 0)
            .ok_or_else(Error::forbidden)?;
        let remaining = (expiry - chrono::Utc::now())
            .to_std()
            .map_err(|_| Error::forbidden())?;
        let until = Instant::now()
            .checked_add(remaining)
            .ok_or_else(Error::forbidden)?;
        let registry = self.media_authorization_registry();
        let recheck = seal.clone();
        let route = Route::new(
            registry.established_epoch(until, owner.media_retirement_flag())?,
            move |store, c, owner| recheck.recheck(store, c, owner),
        );
        registry.established.insert(seal.index_keys(), &route)?;
        Ok(route)
    }
}
