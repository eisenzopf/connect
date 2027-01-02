//! Installed ordinary SIP packet authority. SQL, file custody and identity
//! projection belong to installation or a precise committed authority change.
use crate::{
    media_authorization::{
        established::{Key, Route},
        Epoch,
    },
    peer_authority::{EstablishedSipPeer, SessionLifetime},
    runtime_membership::RoleGrant,
    Actor, AuthorityGuardSet, AuthorityScope, EstablishedRtpFormat, InitialTelephoneMediaOrigin,
    InitialTelephoneMediaRead, InstallationOwnership, NativeMediaOrigin, NativeMediaRead,
    NativeReplacementActivation, Store, TelephoneMediaOrigin, TelephoneMediaRead,
};
use connect_protocol::{Error, Result};
use rusqlite::Connection;
use std::{collections::BTreeSet, sync::Arc, time::Instant};

mod credential_refresh;
mod handoff_audio;
mod private_audio;
pub use handoff_audio::SipHandoffRequest;
pub(crate) use private_audio::PreparedSipPair;
pub use private_audio::SipPrivateRequest;

pub struct SipEstablishedMedia<T> {
    route: Arc<Route>,
    roles: Roles,
    payload: T,
    expires_at: i64,
}

#[derive(Clone)]
pub struct SipEstablishedPacketEpoch(Epoch, Roles);

/// The live Session roles of the phone and its signed peer. They are the
/// same grants a public native route carries.
#[derive(Clone)]
struct Roles {
    phone: RoleGrant,
    peer: SessionLifetime,
}

impl Roles {
    fn capture(checked: &Checked) -> Self {
        Self {
            phone: checked.phone.grant.clone(),
            peer: checked
                .peer
                .as_ref()
                .map(|peer| peer.view.session_lifetime.clone())
                .unwrap_or_default(),
        }
    }
    fn current(&self) -> bool {
        self.phone.current() && self.peer.current()
    }
    fn terminal(&self) -> bool {
        self.phone.terminal() || self.peer.terminal()
    }
}

#[derive(Clone)]
pub enum SipCutPeer {
    Initial(Arc<InitialTelephoneMediaOrigin>),
    Established(Arc<TelephoneMediaOrigin>),
    /// A move by the running Session. The live line is its only custody.
    Installed(Arc<crate::InstalledTelephoneOrigin>),
}

impl SipCutPeer {
    pub fn runtime_connection_id(&self) -> &str {
        match self {
            Self::Initial(origin) => origin.runtime_connection_id(),
            Self::Established(origin) => &origin.snapshot().runtime_connection_id,
            Self::Installed(origin) => &origin.facts().runtime_connection_id,
        }
    }

    pub fn connection_id(&self) -> &str {
        match self {
            Self::Initial(origin) => origin.connection_id(),
            Self::Established(origin) => &origin.snapshot().connection_id,
            Self::Installed(origin) => &origin.facts().connection_id,
        }
    }

    pub fn generation(&self) -> u64 {
        match self {
            Self::Initial(_) => 1,
            Self::Established(origin) => origin.snapshot().generation,
            Self::Installed(origin) => origin.facts().generation,
        }
    }

    fn audio(&self) -> Result<EstablishedRtpFormat> {
        let codec = match self {
            Self::Initial(origin) => origin.codec(),
            Self::Established(origin) => &origin.snapshot().media.codec,
            Self::Installed(origin) => &origin.facts().codec,
        };
        EstablishedRtpFormat::new("audio", codec)
    }

    fn same_origin(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Initial(expected), Self::Initial(actual)) => Arc::ptr_eq(expected, actual),
            (Self::Established(expected), Self::Established(actual)) => {
                Arc::ptr_eq(expected, actual)
            }
            (Self::Installed(expected), Self::Installed(actual)) => expected.same_line(actual),
            _ => false,
        }
    }

    fn facts(
        &self,
        store: &Store,
        c: &Connection,
        peer: Option<&EstablishedSipPeer>,
    ) -> Result<PhoneFacts> {
        match self {
            Self::Initial(origin) => store.initial_sip_established_facts(c, origin, peer),
            Self::Established(origin) => store.replacement_sip_established_facts(c, origin, peer),
            Self::Installed(origin) => origin.established_facts(store, c, peer),
        }
    }
}

#[derive(Clone)]
pub struct SipCutRequest {
    pub phone: SipCutPeer,
    pub native_audio: EstablishedRtpFormat,
}

pub struct SipCutPermit {
    binding: SipEstablishedMedia<()>,
    checked: Arc<Checked>,
}

impl SipCutPermit {
    pub fn native(&self) -> &crate::PeerConnectionProjection {
        &self.checked.peer.as_ref().expect("cut Native peer").view
    }

    pub fn native_may_receive(&self) -> bool {
        self.checked
            .peer
            .as_ref()
            .is_some_and(|peer| peer.may_subscribe)
    }

    pub fn phone_may_receive(&self) -> bool {
        self.checked.phone.may_receive
    }

    pub fn phone_member(&self) -> &connect_protocol::membership::MemberView {
        &self.checked.phone.member
    }

    pub fn phone_role(&self) -> &str {
        &self.checked.phone.role
    }

    pub fn into_binding<T>(self, payload: T) -> SipEstablishedMedia<T> {
        SipEstablishedMedia {
            route: self.binding.route,
            roles: self.binding.roles,
            payload,
            expires_at: self.binding.expires_at,
        }
    }
}

pub(crate) struct SipCutSeal {
    request: SipCutRequest,
    activation: Arc<NativeReplacementActivation>,
    owner: std::sync::Weak<InstallationOwnership>,
    checked: Arc<Checked>,
}

impl SipCutSeal {
    pub(crate) fn scopes_for(
        store: &Store,
        c: &Connection,
        request: &SipCutRequest,
    ) -> Result<Vec<AuthorityScope>> {
        Ok(request.phone.facts(store, c, None)?.scopes)
    }

    pub(crate) fn capture(
        store: &Store,
        c: &Connection,
        owner: &Arc<InstallationOwnership>,
        held: &AuthorityGuardSet,
        activation: Arc<NativeReplacementActivation>,
        request: &SipCutRequest,
    ) -> Result<Self> {
        let checked = Self::current(store, c, owner, &activation, request)?;
        if !store.authority_covers(held, &checked.phone.scopes)
            || checked
                .peer
                .as_ref()
                .is_none_or(|peer| !store.authority_covers(held, &peer.scopes))
        {
            return Err(Error::forbidden());
        }
        Ok(Self {
            request: request.clone(),
            activation,
            owner: Arc::downgrade(owner),
            checked: Arc::new(checked),
        })
    }

    fn current(
        store: &Store,
        c: &Connection,
        owner: &Arc<InstallationOwnership>,
        activation: &NativeReplacementActivation,
        request: &SipCutRequest,
    ) -> Result<Checked> {
        let native = activation.origin();
        store.require_sip_native_pair_context(c, request.phone.connection_id(), native, None)?;
        let peer = store.established_sip_peer_at_cut(
            c,
            native,
            owner,
            &request.native_audio,
            Some(activation),
        )?;
        let phone = request.phone.facts(store, c, Some(&peer))?;
        Ok(Checked {
            phone,
            peer: Some(peer),
        })
    }

    pub(crate) fn request(&self) -> &SipCutRequest {
        &self.request
    }

    pub(crate) fn matches(
        &self,
        actual: &SipCutRequest,
        activation: &Arc<NativeReplacementActivation>,
    ) -> bool {
        Arc::ptr_eq(&self.activation, activation)
            && self.request.phone.same_origin(&actual.phone)
            && self.request.native_audio == actual.native_audio
    }

    pub(crate) fn permits(&self, target: &str, source: &str) -> bool {
        let native = self.activation.origin().runtime_connection_id();
        let phone = self.request.phone.runtime_connection_id();
        if target == phone && source == native {
            self.checked.phone.may_receive
        } else if target == native && source == phone {
            self.checked
                .peer
                .as_ref()
                .is_some_and(|peer| peer.may_subscribe)
        } else {
            false
        }
    }

    pub(crate) fn stage(&self, store: &Store) -> Result<SipCutPermit> {
        let owner = self
            .owner
            .upgrade()
            .filter(|owner| owner.current())
            .ok_or_else(Error::forbidden)?;
        let activation = self.activation.clone();
        let request = self.request.clone();
        let binding = store.publish_sip_checked(
            &owner,
            self.checked.clone(),
            (),
            move |store, c, owner| Self::current(store, c, owner, &activation, &request),
        )?;
        Ok(SipCutPermit {
            binding,
            checked: self.checked.clone(),
        })
    }
}

impl SipEstablishedPacketEpoch {
    pub fn current(&self) -> bool {
        self.0.current() && self.1.current()
    }
}

impl<T> SipEstablishedMedia<T> {
    pub fn admit(&self) -> Result<&T> {
        if self.route.epoch.current() && self.roles.current() {
            return Ok(&self.payload);
        }
        Err(Error::forbidden())
    }

    pub fn is_terminal(&self) -> bool {
        self.route.epoch.is_terminal() || self.roles.terminal()
    }

    pub fn packet_epoch(&self) -> SipEstablishedPacketEpoch {
        SipEstablishedPacketEpoch(self.route.epoch.clone(), self.roles.clone())
    }

    pub fn expires_at(&self) -> i64 {
        self.expires_at
    }

    pub fn retire(&self) {
        self.route.epoch.revoke();
    }
}

pub(crate) struct PhoneFacts {
    pub(crate) role: String,
    pub(crate) grant: RoleGrant,
    pub(crate) member: connect_protocol::membership::MemberView,
    pub(crate) expires_at: i64,
    pub(crate) may_receive: bool,
    pub(crate) keys: BTreeSet<Key>,
    pub(crate) scopes: Vec<AuthorityScope>,
}

impl PhoneFacts {
    pub(crate) fn capture_keys(
        c: &Connection,
        record: &str,
        connection: &str,
        conversation: &str,
        session: &str,
        participant: &str,
        identity: &str,
        endpoint: &str,
        device: &str,
        codec: &str,
        actors: &[&Actor],
    ) -> Result<BTreeSet<Key>> {
        let codec = match codec.to_ascii_lowercase().as_str() {
            "pcmu" => "g.711-mu".into(),
            "pcma" => "g.711-a".into(),
            codec => codec.to_owned(),
        };
        let mut keys = BTreeSet::from([
            Key::new("sip-record", record, None),
            Key::new("sip-endpoint", endpoint, None),
            Key::new("sip-connection", connection, None),
            Key::new("connection", connection, None),
            Key::new("conversation", conversation, None),
            Key::new("session", session, None),
            Key::new("participant", participant, None),
            Key::new("identity", identity, None),
            Key::new("endpoint", endpoint, None),
            Key::new("device", device, None),
            Key::new("session-participant", session, Some(participant)),
            Key::rtp("endpoint", endpoint, None, "audio", None),
            Key::rtp("session", session, None, "audio", None),
            Key::rtp("session", session, None, "audio", Some(&codec)),
            Key::rtp(
                "session-participant",
                session,
                Some(participant),
                "audio",
                Some(&codec),
            ),
        ]);
        for actor in actors {
            keys.insert(Key::new("identity", &actor.identity_id, None));
            keys.insert(Key::new("credential", &actor.credential_id, None));
            if !actor.permits_recipient("*") {
                keys.insert(Key::new("session-audience", session, None));
            }
            let delegation = crate::user_delegation::parent(c, &actor.credential_id)?;
            if let Some((issuer, identity)) = delegation {
                keys.insert(Key::new("credential", &issuer, None));
                keys.insert(Key::new("identity", &identity, None));
            }
        }
        Ok(keys)
    }
}

struct Checked {
    phone: PhoneFacts,
    peer: Option<EstablishedSipPeer>,
}

impl Checked {
    fn keys(&self) -> BTreeSet<Key> {
        let mut keys = self.phone.keys.clone();
        if let Some(peer) = &self.peer {
            keys.extend(peer.keys.iter().cloned());
        }
        keys
    }

    fn covers(&self, next: &Self) -> bool {
        self.phone.role == next.phone.role
            && self.phone.grant.same(&next.phone.grant)
            && self.phone.member == next.phone.member
            && (!self.phone.may_receive || next.phone.may_receive)
            && self.phone.expires_at <= next.phone.expires_at
            && next.phone.keys.is_subset(&self.phone.keys)
            && match (&self.peer, &next.peer) {
                (None, None) => true,
                (Some(old), Some(next)) => old.covers(next),
                _ => false,
            }
    }

    fn matches_native(&self, read: Option<&NativeMediaRead>) -> bool {
        match (self.peer.as_ref(), read) {
            (None, None) => true,
            (Some(peer), Some(read)) => peer.matches_read(read),
            _ => false,
        }
    }
}

type PeerRequest<'a> = (&'a Arc<NativeMediaOrigin>, &'a EstablishedRtpFormat);

impl Store {
    /// Stage a selected SIP pair from the same bounded signed Native Stream
    /// authority. No new file admission is permitted behind the original
    /// readers. The published epoch is bounded by the two actors and key.
    pub fn try_stage_native_stream_sip_pair(
        &self,
        native: &Arc<NativeMediaOrigin>,
        request: &SipCutRequest,
        original: &NativeMediaRead,
    ) -> Result<SipCutPermit> {
        let owner = self.require_runtime_owner()?;
        let c = self.try_connection()?;
        let native = native.clone();
        let request = request.clone();
        let capture = move |store: &Store, c: &Connection, owner: &Arc<InstallationOwnership>| {
            store.require_sip_native_pair_context(
                c,
                request.phone.connection_id(),
                &native,
                None,
            )?;
            let peer = store.established_sip_peer(c, &native, owner, &request.native_audio)?;
            let phone = request.phone.facts(store, c, Some(&peer))?;
            Ok(Checked {
                phone,
                peer: Some(peer),
            })
        };
        let checked = Arc::new(capture(self, &c, &owner)?);
        if !checked.matches_native(Some(original))
            || !self.authority_covers(original.interval(), &checked.phone.scopes)
            || checked
                .peer
                .as_ref()
                .is_none_or(|peer| !self.authority_covers(original.interval(), &peer.scopes))
        {
            return Err(Error::forbidden());
        }
        let binding = self.publish_sip_checked(&owner, checked.clone(), (), capture)?;
        Ok(SipCutPermit { binding, checked })
    }

    pub fn try_install_initial_sip_established<T: Send + Sync + 'static>(
        &self,
        origin: Arc<InitialTelephoneMediaOrigin>,
        peer: Option<PeerRequest<'_>>,
        install: impl FnOnce(&InitialTelephoneMediaRead, Option<&NativeMediaRead>) -> Result<T>,
    ) -> Result<SipEstablishedMedia<T>> {
        let owner = self.require_runtime_owner()?;
        let peer = peer.map(|(origin, format)| (origin.clone(), format.clone()));
        let capture_origin = origin.clone();
        let capture_peer = peer.clone();
        let capture = move |store: &Store, c: &Connection, owner: &Arc<InstallationOwnership>| {
            let peer = capture_peer
                .as_ref()
                .map(|(native, format)| {
                    store.require_sip_native_pair_context(
                        c,
                        capture_origin.connection_id(),
                        native,
                        None,
                    )?;
                    store.established_sip_peer(c, native, owner, format)
                })
                .transpose()?;
            let phone = store.initial_sip_established_facts(c, &capture_origin, peer.as_ref())?;
            Ok(Checked { phone, peer })
        };
        let (unary, pair) = match peer {
            Some((peer, _)) => (
                None,
                Some(self.try_initial_telephone_native_read(origin, peer)?),
            ),
            None => (Some(self.try_initial_telephone_media_read(origin)?), None),
        };
        let (phone, native) = match (&unary, &pair) {
            (Some(phone), None) => (phone, None),
            (None, Some(pair)) => (pair.phone(), Some(pair.native())),
            _ => unreachable!(),
        };
        self.install_sip_established(&owner, phone.interval(), capture, |checked| {
            if !phone.current()
                || !phone.is_connected()
                || phone.role() != checked.phone.role
                || phone.member() != &checked.phone.member
                || phone.may_receive() != checked.phone.may_receive
                || !checked.matches_native(native)
            {
                return Err(Error::forbidden());
            }
            install(phone, native)
        })
    }

    pub fn try_install_replacement_sip_established<T: Send + Sync + 'static>(
        &self,
        origin: Arc<TelephoneMediaOrigin>,
        peer: Option<PeerRequest<'_>>,
        install: impl FnOnce(&TelephoneMediaRead, Option<&NativeMediaRead>) -> Result<T>,
    ) -> Result<SipEstablishedMedia<T>> {
        let owner = self.require_runtime_owner()?;
        let peer = peer.map(|(origin, format)| (origin.clone(), format.clone()));
        let capture_origin = origin.clone();
        let capture_peer = peer.clone();
        let capture = move |store: &Store, c: &Connection, owner: &Arc<InstallationOwnership>| {
            let peer = capture_peer
                .as_ref()
                .map(|(native, format)| {
                    store.require_sip_native_pair_context(
                        c,
                        &capture_origin.snapshot().connection_id,
                        native,
                        None,
                    )?;
                    store.established_sip_peer(c, native, owner, format)
                })
                .transpose()?;
            let phone =
                store.replacement_sip_established_facts(c, &capture_origin, peer.as_ref())?;
            Ok(Checked { phone, peer })
        };
        let (unary, pair) = match peer {
            Some((peer, _)) => (
                None,
                Some(self.try_telephone_native_media_read(origin, peer)?),
            ),
            None => (Some(self.try_telephone_media_read(origin)?), None),
        };
        let (phone, native) = match (&unary, &pair) {
            (Some(phone), None) => (phone, None),
            (None, Some(pair)) => (pair.telephone(), Some(pair.native())),
            _ => unreachable!(),
        };
        self.install_sip_established(&owner, phone.interval(), capture, |checked| {
            if !phone.current()
                || phone.role() != checked.phone.role
                || phone.member() != &checked.phone.member
                || phone.route_actor().permits("stream.subscribe") != checked.phone.may_receive
                || !checked.matches_native(native)
            {
                return Err(Error::forbidden());
            }
            install(phone, native)
        })
    }

    fn install_sip_established<T>(
        &self,
        owner: &Arc<InstallationOwnership>,
        interval: &AuthorityGuardSet,
        capture: impl Fn(&Store, &Connection, &Arc<InstallationOwnership>) -> Result<Checked>
            + Send
            + Sync
            + 'static,
        install: impl FnOnce(&Checked) -> Result<T>,
    ) -> Result<SipEstablishedMedia<T>> {
        let c = self.try_connection()?;
        let captured = Arc::new(capture(self, &c, owner)?);
        if !self.authority_covers(interval, &captured.phone.scopes)
            || captured
                .peer
                .as_ref()
                .is_some_and(|peer| !self.authority_covers(interval, &peer.scopes))
        {
            return Err(Error::forbidden());
        }
        let payload = install(&captured)?;
        self.publish_sip_checked(owner, captured, payload, capture)
    }

    fn publish_sip_checked<T>(
        &self,
        owner: &Arc<InstallationOwnership>,
        captured: Arc<Checked>,
        payload: T,
        capture: impl Fn(&Store, &Connection, &Arc<InstallationOwnership>) -> Result<Checked>
            + Send
            + Sync
            + 'static,
    ) -> Result<SipEstablishedMedia<T>> {
        let expires_at = captured.phone.expires_at.min(
            captured
                .peer
                .as_ref()
                .map_or(i64::MAX, |peer| peer.expires_at),
        );
        let expiry =
            chrono::DateTime::from_timestamp(expires_at, 0).ok_or_else(Error::forbidden)?;
        let remaining = (expiry - chrono::Utc::now())
            .to_std()
            .map_err(|_| Error::forbidden())?;
        let until = Instant::now()
            .checked_add(remaining)
            .ok_or_else(Error::forbidden)?;
        let registry = self.media_authorization_registry();
        let epoch = registry.established_epoch(until, owner.media_retirement_flag())?;
        let keys = captured.keys();
        let roles = Roles::capture(&captured);
        let route = Route::new(epoch, move |store, c, owner| {
            if captured.covers(&capture(store, c, owner)?) {
                return Ok(());
            }
            Err(Error::forbidden())
        });
        registry.established.insert(keys, &route)?;
        Ok(SipEstablishedMedia {
            route,
            roles,
            payload,
            expires_at,
        })
    }
}
