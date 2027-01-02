//! Actual SIP incarnations and independent signal readers. No RTP grant.
use super::*;
use crate::{AuthorityGuardSet, AuthorityScope, NativeMediaOrigin, NativeSignalRead};
use connect_protocol::membership::MemberView;

pub use installed::{InstalledAudienceRead, InstalledTelephone, InstalledTelephoneOrigin};
use installed::{InstalledNativeSignalRead, InstalledSignalRead};

#[derive(Clone)]
pub enum SipSignalOrigin {
    Initial(Arc<InitialTelephoneMediaOrigin>),
    Established(Arc<TelephoneMediaOrigin>),
    /// A call moved to a telephone by the running Session itself.
    Installed(Arc<InstalledTelephoneOrigin>),
}
pub enum SipSignalRead {
    Initial(InitialTelephoneSignalRead),
    Established(TelephoneSignalRead),
    Installed(InstalledSignalRead),
}
pub enum SipNativeSignalRead {
    Initial(InitialTelephoneNativeSignalRead),
    Established(TelephoneNativeSignalRead),
    Installed(InstalledNativeSignalRead),
}
macro_rules! redacted {($($t:ty),*)=>{$(impl std::fmt::Debug for $t {fn fmt(&self,f:&mut std::fmt::Formatter<'_>)->std::fmt::Result {f.write_str(concat!(stringify!($t),"(redacted)"))}})*};}
mod installed;
redacted!(SipSignalOrigin, SipSignalRead, SipNativeSignalRead);
fn initial_direction(direction: TelephoneSignalDirection) -> InitialTelephoneSignalDirection {
    match direction {
        TelephoneSignalDirection::FromTelephone => InitialTelephoneSignalDirection::FromTelephone,
        TelephoneSignalDirection::ToTelephone => InitialTelephoneSignalDirection::ToTelephone,
    }
}
fn direction(direction: InitialTelephoneSignalDirection) -> TelephoneSignalDirection {
    match direction {
        InitialTelephoneSignalDirection::FromTelephone => TelephoneSignalDirection::FromTelephone,
        InitialTelephoneSignalDirection::ToTelephone => TelephoneSignalDirection::ToTelephone,
    }
}
impl SipSignalOrigin {
    pub fn initial(&self) -> Option<&Arc<InitialTelephoneMediaOrigin>> {
        match self {
            Self::Initial(o) => Some(o),
            _ => None,
        }
    }
    pub fn established(&self) -> Option<&Arc<TelephoneMediaOrigin>> {
        match self {
            Self::Established(o) => Some(o),
            _ => None,
        }
    }
    pub fn kind(&self) -> &'static str {
        match self {
            Self::Initial(_) => "sip-initial",
            Self::Established(_) | Self::Installed(_) => "sip-established",
        }
    }
    pub fn record_id(&self) -> &str {
        match self {
            Self::Initial(o) => o.record_id(),
            Self::Established(o) => o.record_id(),
            Self::Installed(o) => &o.facts().record_id,
        }
    }
    pub fn connection_id(&self) -> &str {
        match self {
            Self::Initial(o) => o.connection_id(),
            Self::Established(o) => &o.snapshot().connection_id,
            Self::Installed(o) => &o.facts().connection_id,
        }
    }
    pub fn runtime_connection_id(&self) -> &str {
        match self {
            Self::Initial(o) => o.runtime_connection_id(),
            Self::Established(o) => &o.snapshot().runtime_connection_id,
            Self::Installed(o) => &o.facts().runtime_connection_id,
        }
    }
    pub fn sip_call_id(&self) -> &str {
        match self {
            Self::Initial(o) => o.sip_call_id(),
            Self::Established(o) => &o.snapshot().media.call_id,
            Self::Installed(o) => &o.facts().sip_call_id,
        }
    }
    pub fn conversation_id(&self) -> &str {
        match self {
            Self::Initial(o) => &o.source().conversation_id,
            Self::Established(o) => &o.snapshot().conversation_id,
            Self::Installed(o) => &o.facts().conversation_id,
        }
    }
    pub fn session_id(&self) -> &str {
        match self {
            Self::Initial(o) => &o.source().session_id,
            Self::Established(o) => &o.snapshot().session_id,
            Self::Installed(o) => &o.facts().session_id,
        }
    }
    pub fn participant_id(&self) -> &str {
        match self {
            Self::Initial(o) => &o.source().target.participant_id,
            Self::Established(o) => &o.snapshot().participant_id,
            Self::Installed(o) => &o.facts().participant_id,
        }
    }
    pub fn identity_id(&self) -> &str {
        match self {
            Self::Initial(o) => &o.source().target.identity_id,
            Self::Established(o) => &o.snapshot().identity_id,
            Self::Installed(o) => &o.facts().identity_id,
        }
    }
    pub(crate) fn gateway_table(&self) -> &'static str {
        match self {
            Self::Initial(_) => "native_dtmf_gateways",
            Self::Established(_) | Self::Installed(_) => "native_dtmf_established_gateways",
        }
    }
    pub(crate) fn scopes(&self, store: &Store, c: &Connection) -> Result<Vec<AuthorityScope>> {
        match self {
            Self::Initial(o) => store.initial_telephone_signal_scopes(c, o),
            Self::Established(o) => store.telephone_established_scopes(c, o),
            Self::Installed(o) => o.scopes(c),
        }
    }
    pub(crate) fn pair_scopes(
        &self,
        store: &Store,
        c: &Connection,
        native: &Arc<NativeMediaOrigin>,
    ) -> Result<Vec<AuthorityScope>> {
        match self {
            Self::Initial(o) => store.initial_telephone_native_signal_scopes(c, o, native),
            Self::Established(o) => store.telephone_native_signal_scopes(c, o, native),
            Self::Installed(o) => o.pair_scopes(store, c, native),
        }
    }
    pub(crate) fn read_in(
        &self,
        store: &Store,
        c: &Connection,
        direction: TelephoneSignalDirection,
        interval: Arc<AuthorityGuardSet>,
        until: i64,
    ) -> Result<SipSignalRead> {
        match self {
            Self::Initial(o) if o.source().is_private_candidate() => store
                .private_initial_telephone_signal_in(
                    c,
                    o.clone(),
                    initial_direction(direction),
                    interval,
                    until,
                )
                .map(SipSignalRead::Initial),
            Self::Initial(o) => store
                .initial_telephone_signal_in(
                    c,
                    o.clone(),
                    initial_direction(direction),
                    interval,
                    until,
                )
                .map(SipSignalRead::Initial),
            Self::Established(o) => store
                .telephone_signal_in(c, o.clone(), direction, interval, until)
                .map(SipSignalRead::Established),
            Self::Installed(o) => o
                .read_in(store, c, direction, interval, until)
                .map(SipSignalRead::Installed),
        }
    }
    pub(crate) fn pair_in(
        &self,
        store: &Store,
        c: &Connection,
        native: Arc<NativeMediaOrigin>,
        direction: TelephoneSignalDirection,
        interval: Arc<AuthorityGuardSet>,
        until: i64,
    ) -> Result<SipNativeSignalRead> {
        match self {
            Self::Initial(o) => store
                .initial_telephone_native_signal_in(
                    c,
                    o.clone(),
                    native,
                    initial_direction(direction),
                    interval,
                    until,
                )
                .map(SipNativeSignalRead::Initial),
            Self::Established(o) => store
                .telephone_native_signal_in(c, o.clone(), native, direction, interval, until)
                .map(SipNativeSignalRead::Established),
            Self::Installed(o) => o
                .pair_in(store, c, native, direction, interval, until)
                .map(SipNativeSignalRead::Installed),
        }
    }
}
fn initial_snapshot(read: &InitialTelephoneSignalRead) -> serde_json::Value {
    let o = read.origin();
    let s = o.source();
    serde_json::json!({"connection_id":o.connection_id(),"runtime_connection_id":o.runtime_connection_id(),"sip_call_id":o.sip_call_id(),"participant_id":read.member().participant_id,"membership_epoch":read.member().membership_epoch,"generation":1,"identity_id":read.member().identity_id,"endpoint_id":s.endpoint_id,"endpoint_revision":s.endpoint_revision,"device_id":s.device_id,"endpoint_credential_id":read.endpoint_actor().credential_id,"route_credential_id":read.route_actor().credential_id,"route_owner_id":s.route_owner_id})
}
fn established_snapshot(read: &TelephoneSignalRead) -> serde_json::Value {
    let s = read.snapshot();
    serde_json::json!({"connection_id":s.connection_id,"runtime_connection_id":s.runtime_connection_id,"sip_call_id":s.media.call_id,"participant_id":read.member().participant_id,"membership_epoch":read.member().membership_epoch,"generation":s.generation,"identity_id":read.member().identity_id,"endpoint_id":s.endpoint_id,"device_id":s.device_id,"route_credential_id":read.route_actor().credential_id,"route_owner_id":s.route_owner_id})
}
impl SipSignalRead {
    pub fn current(&self) -> bool {
        match self {
            Self::Initial(r) => r.current(),
            Self::Established(r) => r.current(),
            Self::Installed(r) => r.current(),
        }
    }
    pub fn expires_at(&self) -> i64 {
        match self {
            Self::Initial(r) => r.expires_at(),
            Self::Established(r) => r.expires_at(),
            Self::Installed(r) => r.expires_at(),
        }
    }
    pub fn member(&self) -> &MemberView {
        match self {
            Self::Initial(r) => r.member(),
            Self::Established(r) => r.member(),
            Self::Installed(r) => r.member(),
        }
    }
    pub(crate) fn permission_actor(&self) -> &Actor {
        match self {
            Self::Initial(r) => r.endpoint_actor(),
            Self::Established(r) => r.route_actor(),
            Self::Installed(r) => r.route_actor(),
        }
    }
    pub(crate) fn route_actor(&self) -> &Actor {
        match self {
            Self::Initial(r) => r.route_actor(),
            Self::Established(r) => r.route_actor(),
            Self::Installed(r) => r.route_actor(),
        }
    }
    pub(crate) fn snapshot(&self) -> serde_json::Value {
        match self {
            Self::Initial(r) => initial_snapshot(r),
            Self::Established(r) => established_snapshot(r),
            Self::Installed(r) => r.snapshot(),
        }
    }
}
impl SipNativeSignalRead {
    pub fn current(&self) -> bool {
        match self {
            Self::Initial(r) => r.current(),
            Self::Established(r) => r.current(),
            Self::Installed(r) => r.current(),
        }
    }
    pub fn expires_at(&self) -> i64 {
        match self {
            Self::Initial(r) => r.expires_at(),
            Self::Established(r) => r.expires_at(),
            Self::Installed(r) => r.expires_at(),
        }
    }
    pub fn member(&self) -> &MemberView {
        match self {
            Self::Initial(r) => r.phone().member(),
            Self::Established(r) => r.phone().member(),
            Self::Installed(r) => r.phone().member(),
        }
    }
    pub fn native(&self) -> &NativeSignalRead {
        match self {
            Self::Initial(r) => r.native(),
            Self::Established(r) => r.native(),
            Self::Installed(r) => r.native(),
        }
    }
    pub(crate) fn interval(&self) -> &Arc<AuthorityGuardSet> {
        match self {
            Self::Initial(r) => r.interval(),
            Self::Established(r) => r.interval(),
            Self::Installed(r) => r.interval(),
        }
    }
    pub(crate) fn snapshot(&self) -> serde_json::Value {
        match self {
            Self::Initial(r) => initial_snapshot(r.phone()),
            Self::Established(r) => established_snapshot(r.phone()),
            Self::Installed(r) => r.phone().snapshot(),
        }
    }
    pub(crate) fn matches(
        &self,
        origin: &SipSignalOrigin,
        wanted: TelephoneSignalDirection,
    ) -> bool {
        match (self, origin) {
            (Self::Initial(r), SipSignalOrigin::Initial(o)) => {
                direction(r.phone().direction()) == wanted
                    && r.phone().origin().record_id() == o.record_id()
            }
            (Self::Established(r), SipSignalOrigin::Established(o)) => {
                r.phone().direction() == wanted && r.phone().origin().record_id() == o.record_id()
            }
            (Self::Installed(r), SipSignalOrigin::Installed(o)) => {
                r.phone().direction() == wanted && Arc::ptr_eq(r.phone().origin(), o)
            }
            _ => false,
        }
    }
}
impl Store {
    /// A key goes the way the sound goes. After a handoff that kept this phone,
    /// its record decides: an agent who stays to listen gets the keys of the
    /// phone and sends none, and the device prepared to take over does both.
    /// Before one, `invited` says whether the device's owner may hear the phone.
    /// Two who talk in private need no such invitation: the consultation named
    /// both of them, and it lets no other device through.
    pub(crate) fn require_sip_native_signal(
        &self,
        c: &Connection,
        phone: &str,
        native: &NativeMediaOrigin,
        view: &crate::PeerConnectionProjection,
        direction: TelephoneSignalDirection,
        invited: bool,
    ) -> Result<()> {
        let private = view.private_consultation.as_deref();
        let allowed = match crate::peer_authority::handed_phone_pair(self, c, native, phone)? {
            Some(handed) => match direction {
                TelephoneSignalDirection::FromTelephone => handed.device_hears,
                TelephoneSignalDirection::ToTelephone => handed.phone_hears,
            },
            None => {
                let alone = self.require_unhanded_pair_context(c, phone, native, private)?;
                (invited || alone) && !view.handoff_preparation
            }
        };
        if allowed {
            Ok(())
        } else {
            Err(Error::forbidden())
        }
    }

    /// The signal pair must keep both physical private floors. A Participant
    /// match never lends the registered consultant's authority to a sibling.
    pub(crate) fn require_sip_native_pair_context(
        &self,
        c: &Connection,
        phone: &str,
        native: &NativeMediaOrigin,
        private_record: Option<&str>,
    ) -> Result<()> {
        // The handoff that kept this phone decides who it talks with. The
        // private invitation of the person who took over is spent by then.
        if crate::peer_authority::handed_phone_pair(self, c, native, phone)?.is_some() {
            return Ok(());
        }
        self.require_unhanded_pair_context(c, phone, native, private_record)
            .map(drop)
    }

    // The caller has already resolved handoff direction under this authority
    // interval. A second lookup must never replace that direction with a
    // generic successful pair check. Returns whether these two, and nobody
    // else, are the pair of one private consultation.
    fn require_unhanded_pair_context(
        &self,
        c: &Connection,
        phone: &str,
        native: &NativeMediaOrigin,
        private_record: Option<&str>,
    ) -> Result<bool> {
        use crate::connection_control::private_consultation::replacement_lineage::open_floor;
        use crate::transitions::private_execution::links::media::registration;
        let phone_floor = open_floor(c, phone)?;
        let native_floor = open_floor(c, native.connection_id())?;
        if phone_floor.is_none() && native_floor.is_none() {
            return if private_record.is_none() {
                Ok(false)
            } else {
                Err(Error::forbidden())
            };
        }
        let phone_floor = phone_floor.ok_or_else(Error::forbidden)?;
        let native_floor = native_floor.ok_or_else(Error::forbidden)?;
        if phone_floor.partner != native.connection_id()
            || native_floor.partner != phone
            || native_floor.record != phone_floor.record
            || phone_floor.candidate == native_floor.candidate
        {
            return Err(Error::forbidden());
        }
        // Match both original roles under the same reciprocal floor. Readers
        // separately validate the complete current purpose context and interval;
        // this metadata match cannot authorize signal or media IO on its own.
        if let Some(saved) = registration(c, &native_floor.record, self.runtime_epoch())? {
            let leg = saved.candidate;
            let exact = if native_floor.candidate {
                leg.offer.is_some()
                    && leg.sip_policy.is_none()
                    && leg.connection == native.connection_id()
                    && leg.primary == phone
                    && private_record == Some(native_floor.record.as_str())
            } else {
                leg.sip_policy.is_some()
                    && leg.offer.is_none()
                    && leg.connection == phone
                    && leg.primary == native.connection_id()
                    && private_record.is_none()
            };
            return exact.then_some(true).ok_or_else(Error::forbidden);
        }
        let binding: Option<(String, String, String, String)> = c.query_row(
            "SELECT b.operation_record_id,b.candidate_kind,b.connection_id,b.primary_connection_id
             FROM consultation_candidate_bindings b
             JOIN native_private_content_floors p ON p.operation_record_id=b.operation_record_id AND p.connection_id=?1 AND p.partner_connection_id=?2
             JOIN native_private_content_floors n ON n.operation_record_id=b.operation_record_id AND n.connection_id=?2 AND n.partner_connection_id=?1
             WHERE b.runtime_epoch=?3",
            params![phone,native.connection_id(),self.runtime_epoch()],
            |r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?)),
        ).optional().map_err(|_|Error::storage())?;
        let Some((record, kind, candidate, primary)) = binding else {
            return Err(Error::forbidden());
        };
        let exact = match kind.as_str() {
            "native" => {
                candidate == native.connection_id()
                    && primary == phone
                    && private_record == Some(record.as_str())
            }
            "sip" => {
                candidate == phone && primary == native.connection_id() && private_record.is_none()
            }
            _ => false,
        };
        if exact {
            Ok(true)
        } else {
            Err(Error::forbidden())
        }
    }
    pub fn try_sip_signal_read(
        &self,
        origin: &SipSignalOrigin,
        direction: TelephoneSignalDirection,
    ) -> Result<SipSignalRead> {
        self.try_sip_signal_read_waiting(
            origin,
            direction,
            &mut crate::NativeRecoveryWait::default(),
        )
    }

    pub(crate) fn try_sip_signal_read_waiting(
        &self,
        origin: &SipSignalOrigin,
        direction: TelephoneSignalDirection,
        wake: &mut crate::NativeRecoveryWait,
    ) -> Result<SipSignalRead> {
        let c = wake.signal_sql(self)?;
        let scopes = origin.scopes(self, &c)?;
        let interval = wake.signal_authority(self, &scopes)?;
        origin.read_in(self, &c, direction, interval, crate::now() + 30)
    }
    pub fn try_sip_native_signal_read(
        &self,
        origin: &SipSignalOrigin,
        native: Arc<NativeMediaOrigin>,
        direction: TelephoneSignalDirection,
    ) -> Result<SipNativeSignalRead> {
        self.try_sip_native_signal_read_waiting(
            origin,
            native,
            direction,
            &mut crate::NativeRecoveryWait::default(),
        )
    }

    pub(crate) fn try_sip_native_signal_read_waiting(
        &self,
        origin: &SipSignalOrigin,
        native: Arc<NativeMediaOrigin>,
        direction: TelephoneSignalDirection,
        wake: &mut crate::NativeRecoveryWait,
    ) -> Result<SipNativeSignalRead> {
        let c = wake.signal_sql(self)?;
        let scopes = origin.pair_scopes(self, &c, &native)?;
        let interval = wake.signal_authority(self, &scopes)?;
        origin.pair_in(self, &c, native, direction, interval, crate::now() + 30)
    }
}
