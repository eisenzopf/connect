//! Installed ordinary SIP packet authority. SQL, file custody and identity
//! projection belong to installation or a precise committed authority change.
use crate::{
    media_authorization::{
        established::{Key, Route},
        Epoch,
    },
    peer_authority::EstablishedSipPeer,
    Actor, AuthorityGuardSet, AuthorityScope, EstablishedRtpFormat, InitialTelephoneMediaOrigin,
    InitialTelephoneMediaRead, InstallationOwnership, NativeMediaOrigin, NativeMediaRead, Store,
    TelephoneMediaOrigin, TelephoneMediaRead,
};
use connect_protocol::{Error, Result};
use rusqlite::{Connection, OptionalExtension};
use std::{collections::BTreeSet, sync::Arc, time::Instant};

pub struct SipEstablishedMedia<T> {
    route: Arc<Route>,
    payload: T,
    expires_at: i64,
}

#[derive(Clone)]
pub struct SipEstablishedPacketEpoch(Epoch);

impl SipEstablishedPacketEpoch {
    pub fn current(&self) -> bool {
        self.0.current()
    }
}

impl<T> SipEstablishedMedia<T> {
    pub fn admit(&self) -> Result<&T> {
        if self.route.epoch.current() {
            return Ok(&self.payload);
        }
        Err(Error::forbidden())
    }

    pub fn is_terminal(&self) -> bool {
        self.route.epoch.is_terminal()
    }

    pub fn packet_epoch(&self) -> SipEstablishedPacketEpoch {
        SipEstablishedPacketEpoch(self.route.epoch.clone())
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
            let delegation: Option<(String, String)> = c
                .query_row(
                    "SELECT issuer_credential_id,user_identity_id FROM user_delegations WHERE credential_id=?1",
                    [&actor.credential_id],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .optional()
                .map_err(|_| Error::storage())?;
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
        let captured = capture(self, &c, owner)?;
        if !self.authority_covers(interval, &captured.phone.scopes)
            || captured
                .peer
                .as_ref()
                .is_some_and(|peer| !self.authority_covers(interval, &peer.scopes))
        {
            return Err(Error::forbidden());
        }
        let payload = install(&captured)?;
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
        let route = Route::new(epoch, move |store, c, owner| {
            if captured.covers(&capture(store, c, owner)?) {
                return Ok(());
            }
            Err(Error::forbidden())
        });
        registry.established.insert(keys, &route)?;
        Ok(SipEstablishedMedia {
            route,
            payload,
            expires_at,
        })
    }
}
