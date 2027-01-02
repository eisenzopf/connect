//! Native source custody with actual initial or established SIP incarnations.
use super::*;
use crate::{SipNativeSignalRead, SipSignalOrigin, TelephoneSignalDirection::ToTelephone};

pub struct NativeDtmfGatewayRecipient {
    pub origin: SipSignalOrigin,
    pub registration_id: String,
}
#[derive(Clone)]
pub struct NativeDtmfGatewayTarget {
    pub(super) source: Arc<Source>,
    pub(super) origin: SipSignalOrigin,
    pub(super) registration: String,
    pub(super) snapshot: serde_json::Value,
}
impl NativeDtmfGatewayTarget {
    pub fn origin(&self) -> &SipSignalOrigin {
        &self.origin
    }
    pub fn registration_id(&self) -> &str {
        &self.registration
    }
    pub fn intent(&self) -> &Intent {
        &self.source.wire
    }
    pub fn observation(&self) -> &SourceObservation {
        &self.source.observation
    }
}
pub struct NativeDtmfGatewayRead {
    pair: SipNativeSignalRead,
    target: NativeDtmfGatewayTarget,
    expires: i64,
    _readers: Arc<crate::session_signal::Readers>,
}
impl NativeDtmfGatewayRead {
    pub fn phone_member(&self) -> &connect_protocol::membership::MemberView {
        self.pair.member()
    }
    pub fn current(&self) -> bool {
        self.target.source.receipt.permits_io()
            && self.pair.current()
            && crate::now() < self.expires
    }
    pub fn expires_at(&self) -> i64 {
        self.expires
    }
}
macro_rules! gateway_redacted { ($($t:ty),*) => { $(impl std::fmt::Debug for $t {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { f.write_str(concat!(stringify!($t), "(redacted)")) }
})* }; }
gateway_redacted!(
    NativeDtmfGatewayRecipient,
    NativeDtmfGatewayTarget,
    NativeDtmfGatewayRead
);

fn current(
    c: &Connection,
    store: &Store,
    target: &NativeDtmfGatewayTarget,
    read: &SipNativeSignalRead,
) -> Result<()> {
    target
        .source
        .receipt
        .require_target(store, target.origin.record_id())?;
    let scopes = target.origin.pair_scopes(store, c, &target.source.origin)?;
    if crate::now() >= target.source.expires
        || !read.current()
        || !read.matches(&target.origin, ToTelephone)
        || read.snapshot() != target.snapshot
        || !store.authority_covers(read.interval(), &scopes)
    {
        return Err(Error::forbidden());
    }
    Ok(())
}
impl Store {
    pub fn select_native_dtmf_gateways_with_peer(
        &self,
        lease: &NativeStreamLease,
        source: Arc<NativeMediaOrigin>,
        candidates: Vec<NativeDtmfGatewayRecipient>,
        proof: &PeerAuthorityGuard,
    ) -> Result<Vec<NativeDtmfGatewayRecipient>> {
        self.validate_native_dtmf_source_with_peer(&source, proof, lease, Self::try_connection)?;
        if candidates.len() > self.limits().connections.min(512) {
            return Err(Error::forbidden());
        }
        let c = self.try_connection()?;
        let mut selected = Vec::new();
        for target in candidates {
            let scopes = target.origin.pair_scopes(self, &c, &source)?;
            if !self.authority_covers(Store::peer_scopes(proof), &scopes) {
                return Err(Error::forbidden());
            }
            match target.origin.pair_in(
                self,
                &c,
                source.clone(),
                ToTelephone,
                Store::peer_scopes(proof).clone(),
                lease.expires_at(),
            ) {
                Ok(read) if read.current() => selected.push(target),
                Ok(_) => return Err(Error::forbidden()),
                Err(e)
                    if matches!(
                        e.code.as_str(),
                        "forbidden" | "not-recipient" | "unauthorized"
                    ) =>
                {
                    ()
                }
                Err(e) => return Err(e),
            }
        }
        Ok(selected)
    }
    pub(super) fn freeze_native_dtmf_gateways(
        &self,
        c: &Connection,
        source: &Arc<NativeMediaOrigin>,
        targets: Vec<NativeDtmfGatewayRecipient>,
        proof: &PeerAuthorityGuard,
        seen: &mut BTreeSet<String>,
        registrations: &mut BTreeSet<String>,
    ) -> Result<Vec<(NativeDtmfGatewayRecipient, serde_json::Value)>> {
        let mut frozen = Vec::with_capacity(targets.len());
        for target in targets {
            id(&target.registration_id)?;
            if !seen.insert(target.origin.record_id().into())
                || !registrations.insert(target.registration_id.clone())
            {
                return Err(conflict());
            }
            let read = target.origin.pair_in(
                self,
                c,
                source.clone(),
                ToTelephone,
                Store::peer_scopes(proof).clone(),
                crate::now() + 30,
            )?;
            if !read.current() {
                return Err(Error::forbidden());
            }
            frozen.push((target, read.snapshot()));
        }
        Ok(frozen)
    }
    pub fn try_native_dtmf_gateway_read(
        &self,
        target: &NativeDtmfGatewayTarget,
    ) -> Result<Arc<NativeDtmfGatewayRead>> {
        self.try_native_dtmf_gateway_read_waiting(target, &mut crate::NativeRecoveryWait::default())
    }

    pub fn try_native_dtmf_gateway_read_waiting(
        &self,
        target: &NativeDtmfGatewayTarget,
        wake: &mut crate::NativeRecoveryWait,
    ) -> Result<Arc<NativeDtmfGatewayRead>> {
        let c = wake.signal_sql(self)?;
        let scopes = target.origin.pair_scopes(self, &c, &target.source.origin)?;
        let interval = wake.signal_authority(self, &scopes)?;
        let pair = target.origin.pair_in(
            self,
            &c,
            target.source.origin.clone(),
            ToTelephone,
            interval,
            crate::now() + 30,
        )?;
        current(&c, self, target, &pair)?;
        let expires = pair.expires_at().min(target.source.expires);
        Ok(Arc::new(NativeDtmfGatewayRead {
            _readers: target.source.receipt.reader(target.origin.record_id())?,
            pair,
            target: target.clone(),
            expires,
        }))
    }
    /// Reserve the original local schedule ID before its first possible write.
    /// Per-packet/INFO retries may reacquire only this same attempt, never a new
    /// sequence. Current complete signal readers remain held through each IO.
    pub fn try_start_native_dtmf_gateway_write(
        &self,
        read: &Arc<NativeDtmfGatewayRead>,
        attempt: &str,
    ) -> Result<()> {
        self.try_start_native_dtmf_gateway_write_waiting(
            read,
            attempt,
            &mut crate::NativeRecoveryWait::default(),
            crate::session_signal::SignalReservation::direct(),
        )
    }

    pub fn try_start_native_dtmf_gateway_write_waiting(
        &self,
        read: &Arc<NativeDtmfGatewayRead>,
        attempt: &str,
        wake: &mut crate::NativeRecoveryWait,
        reservation: Arc<crate::session_signal::SignalReservation>,
    ) -> Result<()> {
        id(attempt)?;
        if !read.current() {
            return Err(Error::forbidden());
        }
        let c = wake.signal_sql(self)?;
        current(&c, self, &read.target, &read.pair)?;
        drop(c);
        let target = &read.target;
        let channel = match target.intent().payload["method"].as_str() {
            Some("info") => "sip-info",
            Some("rfc4733") => "sip-rfc4733",
            _ => return Err(Error::forbidden()),
        };
        // The blocking caller retains the actual reader through commit.
        // A withdrawn job must never keep either authority interval alive.
        #[cfg(feature = "test-support")]
        self.probe_gateway_reservation_for_test(
            &target.intent().operation_id,
            read,
            attempt,
            &reservation,
        )?;
        let held = Arc::downgrade(read);
        target.source.receipt.start(
            self,
            target.origin.record_id(),
            attempt,
            channel,
            reservation,
            move || held.upgrade().is_some_and(|r| r.current()),
        )?;
        if !read.current() {
            return Err(Error::forbidden());
        }
        Ok(())
    }
    pub fn try_record_native_dtmf_gateway_outcome(
        &self,
        target: &NativeDtmfGatewayTarget,
        disposition: Disposition,
    ) -> Result<()> {
        self.try_record_native_dtmf_gateway_outcome_waiting(
            target,
            disposition,
            &mut crate::NativeRecoveryWait::default(),
        )
    }

    pub fn try_record_native_dtmf_gateway_outcome_waiting(
        &self,
        target: &NativeDtmfGatewayTarget,
        disposition: Disposition,
        wake: &mut crate::NativeRecoveryWait,
    ) -> Result<()> {
        target
            .source
            .receipt
            .outcome(self, target.origin.record_id(), disposition, wake)
    }
}
