//! One original signal, frozen recipients and append-only local writer facts.
use super::*;
mod gateways;
mod signed;
use crate::session_signal::{Origin, Receipt, Recipient};
use crate::{NativeMediaOrigin, NativeSignalRead};
use connect_protocol::native_dtmf::{SourceObservation, SubmissionDisposition as Disposition};
pub use gateways::{NativeDtmfGatewayRead, NativeDtmfGatewayRecipient, NativeDtmfGatewayTarget};
use std::{collections::BTreeSet, sync::Arc};

/// Actual host registration metadata. It contains no signal permission.
pub struct NativeDtmfRecipient {
    pub origin: Arc<NativeMediaOrigin>,
    pub registration_id: String,
}
struct Source {
    receipt: Arc<Receipt>,
    origin: Arc<NativeMediaOrigin>,
    wire: Intent,
    observation: SourceObservation,
    expires: i64,
}
pub struct NativeDtmfTarget {
    source: Arc<Source>,
    origin: Arc<NativeMediaOrigin>,
    registration: String,
    snapshot: serde_json::Value,
}
pub struct NativeDtmfBatch {
    source: Arc<Source>,
    targets: Vec<NativeDtmfTarget>,
    gateways: Vec<NativeDtmfGatewayTarget>,
}
impl NativeDtmfBatch {
    pub fn record(&self) -> Result<OperationRecord> {
        self.source.receipt.record()
    }
    pub fn targets(&self) -> &[NativeDtmfTarget] {
        &self.targets
    }
    pub fn gateway_targets(&self) -> &[NativeDtmfGatewayTarget] {
        &self.gateways
    }
    pub fn observation(&self) -> &SourceObservation {
        &self.source.observation
    }
    pub fn intent(&self) -> &Intent {
        &self.source.wire
    }
}
impl NativeDtmfTarget {
    pub fn origin(&self) -> &Arc<NativeMediaOrigin> {
        &self.origin
    }
    pub fn registration_id(&self) -> &str {
        &self.registration
    }
    pub fn observation(&self) -> &SourceObservation {
        &self.source.observation
    }
    pub fn intent(&self) -> &Intent {
        &self.source.wire
    }
}
pub struct NativeDtmfRead {
    media: NativeSignalRead,
    source: Arc<Source>,
    target: Arc<NativeMediaOrigin>,
    registration: String,
    snapshot: serde_json::Value,
    expires: i64,
    _readers: Arc<crate::session_signal::Readers>,
}
impl NativeDtmfRead {
    pub fn media(&self) -> &NativeSignalRead {
        &self.media
    }
    pub fn current(&self) -> bool {
        self.source.receipt.permits_io() && self.media.current() && crate::now() < self.expires
    }
    pub fn expires_at(&self) -> i64 {
        self.expires
    }
}
macro_rules! redacted {
    ($($t:ty),*) => { $(impl std::fmt::Debug for $t {
        fn fmt(&self,f:&mut std::fmt::Formatter<'_>)->std::fmt::Result { f.write_str(concat!(stringify!($t),"(redacted)")) }
    })* }
}
redacted!(
    NativeDtmfRecipient,
    NativeDtmfBatch,
    NativeDtmfTarget,
    NativeDtmfRead
);

pub(super) fn recipient_scopes(
    c: &Connection,
    actor: &Actor,
    record: &str,
) -> Result<Vec<AuthorityScope>> {
    let mut q=c.prepare("SELECT DISTINCT json_extract(target_json,'$.identity_id') FROM native_dtmf_deliveries WHERE operation_record_id=?1 ORDER BY 1").map_err(|_|Error::storage())?;
    let ids = q
        .query_map([record], |r| r.get::<_, String>(0))
        .map_err(|_| Error::storage())?
        .collect::<rusqlite::Result<Vec<_>>>()
        .map_err(|_| Error::storage())?;
    let mut scopes = ids
        .iter()
        .map(|id| {
            if !actor.permits_recipient(id) {
                return Err(Error::forbidden());
            }
            AuthorityScope::identity(id, crate::AuthorityMode::Read)
        })
        .collect::<Result<Vec<_>>>()?;
    let mut q = c.prepare("SELECT DISTINCT json_extract(target_json,'$.route_owner_id') FROM native_dtmf_deliveries WHERE operation_record_id=?1 AND target_kind IN ('sip-initial','sip-established')").map_err(|_|Error::storage())?;
    let routes = q
        .query_map([record], |r| r.get::<_, String>(0))
        .map_err(|_| Error::storage())?
        .collect::<rusqlite::Result<Vec<_>>>()
        .map_err(|_| Error::storage())?;
    for route in routes {
        scopes.push(AuthorityScope::identity(
            &route,
            crate::AuthorityMode::Read,
        )?);
    }
    AuthorityScope::merged(&scopes)
}

fn current(
    c: &Connection,
    store: &Store,
    source: &Source,
    target: &NativeMediaOrigin,
    registration: &str,
    snapshot: &serde_json::Value,
) -> Result<()> {
    source
        .receipt
        .require_target(store, target.offer_record_id())?;
    if registration.is_empty() || store.native_dtmf_origin_snapshot(c, target)? != *snapshot {
        return Err(Error::forbidden());
    }
    Ok(())
}
impl Store {
    /// Select only currently permitted original recipients using the existing
    /// invocation interval. This returns metadata, never a queued IO grant.
    pub fn select_native_dtmf_recipients_with_peer(
        &self,
        lease: &NativeStreamLease,
        source: &NativeMediaOrigin,
        candidates: Vec<NativeDtmfRecipient>,
        proof: &PeerAuthorityGuard,
    ) -> Result<Vec<NativeDtmfRecipient>> {
        let credential = proof
            .request
            .credentials
            .last()
            .ok_or_else(Error::forbidden)?;
        let projected = self.validate_native_stream_attempt(credential, proof, lease)?;
        if intent(proof)?.command != Command::Dtmf
            || projected.parent_record_id != source.offer_record_id()
            || candidates.len() > self.limits().connections.min(512)
        {
            return Err(Error::forbidden());
        }
        self.validate_native_dtmf_source_with_peer(source, proof, lease, Self::try_connection)?;
        let c = self.try_connection()?;
        let mut selected = Vec::new();
        for target in candidates {
            match self.native_dtmf_pair_at(&c, source, &target.origin) {
                Ok((scopes, expires))
                    if expires > crate::now()
                        && self.authority_covers(Store::peer_scopes(proof), &scopes) =>
                {
                    selected.push(target)
                }
                Ok(_) => return Err(Error::forbidden()),
                Err(error) if matches!(error.code.as_str(), "forbidden" | "not-recipient") => (),
                Err(error) => return Err(error),
            }
        }
        Ok(selected)
    }
    /// Trusted accepted-observation boundary. Freeze exact original source and
    /// intended registrations under this invocation's existing complete readers.
    /// A successful freeze never reconstructs another batch from the same lease.
    pub fn prepare_native_dtmf_with_peer(
        &self,
        lease: &NativeStreamLease,
        source: Arc<NativeMediaOrigin>,
        recipients: Vec<NativeDtmfRecipient>,
        proof: &PeerAuthorityGuard,
        observation: SourceObservation,
    ) -> Result<NativeDtmfBatch> {
        self.prepare_native_mixed_dtmf_with_peer(
            lease,
            source,
            recipients,
            Vec::new(),
            proof,
            observation,
        )
    }
    /// Freeze one source and the complete native/SIP intended set atomically.
    pub fn prepare_native_mixed_dtmf_with_peer(
        &self,
        lease: &NativeStreamLease,
        source: Arc<NativeMediaOrigin>,
        recipients: Vec<NativeDtmfRecipient>,
        gateways: Vec<NativeDtmfGatewayRecipient>,
        proof: &PeerAuthorityGuard,
        observation: SourceObservation,
    ) -> Result<NativeDtmfBatch> {
        observation.validate()?;
        let credential = proof
            .request
            .credentials
            .last()
            .ok_or_else(Error::forbidden)?;
        let projected = self.validate_native_stream_attempt(credential, proof, lease)?;
        let wire = intent(proof)?.clone();
        if wire.command != Command::Dtmf
            || projected.parent_record_id != source.offer_record_id()
            || observation.stream_revision != lease.expected_revision
            || observation.credential_revision != source.credential_epoch() + 1
            || observation.signing_key_id != proof.request.key_id
            || observation.signing_algorithm != proof.request.algorithm
            || recipients.len() + gateways.len() == 0
            || recipients.len().saturating_add(gateways.len()) > self.limits().connections.min(512)
        {
            return Err(Error::forbidden());
        }
        self.validate_native_dtmf_source_with_peer(&source, proof, lease, Self::connection)?;
        // Nothing of this tone is recorded yet and its caller has a worker of
        // its own. The append below waits for this same connection as well.
        let tx = self.connection()?;
        if observation.received_at.timestamp() > crate::now()
            || observation.received_at.timestamp() >= lease.expires_at()
            || observation.received_at.timestamp() < lease.expires_at().saturating_sub(40)
        {
            return Err(Error::forbidden());
        }
        let mut seen = BTreeSet::new();
        let mut registrations = BTreeSet::new();
        let mut frozen = Vec::with_capacity(recipients.len());
        for target in recipients {
            id(&target.registration_id)?;
            if !seen.insert(target.origin.offer_record_id().to_owned())
                || !registrations.insert(target.registration_id.clone())
            {
                return Err(conflict());
            }
            let (scopes, expires) = self.native_dtmf_pair_at(&tx, &source, &target.origin)?;
            if expires <= crate::now() || !self.authority_covers(Store::peer_scopes(proof), &scopes)
            {
                return Err(Error::forbidden());
            }
            let snapshot = self.native_dtmf_origin_snapshot(&tx, &target.origin)?;
            frozen.push((target, snapshot));
        }
        let gateway_frozen = self.freeze_native_dtmf_gateways(
            &tx,
            &source,
            gateways,
            proof,
            &mut seen,
            &mut registrations,
        )?;
        drop(tx);
        let mut audience = std::collections::BTreeMap::new();
        for (target, snapshot) in &frozen {
            audience.insert(
                target.origin.offer_record_id().to_owned(),
                Recipient::capture(snapshot, "native", Some(&target.registration_id))?,
            );
        }
        for (target, snapshot) in &gateway_frozen {
            audience.insert(
                target.origin.record_id().to_owned(),
                Recipient::capture(
                    snapshot,
                    target.origin.kind(),
                    Some(&target.registration_id),
                )?,
            );
        }
        let receipt = self.open_signal(
            lease,
            &source,
            proof,
            Origin::Signed(observation.clone()),
            audience,
        )?;
        let source = Arc::new(Source {
            receipt,
            origin: source,
            wire,
            observation,
            expires: lease.expires_at(),
        });
        let targets = frozen
            .into_iter()
            .map(|(t, snapshot)| NativeDtmfTarget {
                source: source.clone(),
                origin: t.origin,
                registration: t.registration_id,
                snapshot,
            })
            .collect();
        let gateways = gateway_frozen
            .into_iter()
            .map(|(t, snapshot)| NativeDtmfGatewayTarget {
                source: source.clone(),
                origin: t.origin,
                registration: t.registration_id,
                snapshot,
            })
            .collect();
        Ok(NativeDtmfBatch {
            source,
            targets,
            gateways,
        })
    }
    /// Fresh independent named signal admission. No initial invocation is held.
    pub fn try_native_dtmf_read(&self, target: &NativeDtmfTarget) -> Result<Arc<NativeDtmfRead>> {
        self.try_native_dtmf_read_waiting(target, &mut crate::NativeRecoveryWait::default())
    }

    pub fn try_native_dtmf_read_waiting(
        &self,
        target: &NativeDtmfTarget,
        wake: &mut crate::NativeRecoveryWait,
    ) -> Result<Arc<NativeDtmfRead>> {
        let media = self.try_native_signal_read(&target.origin, &target.source.origin, wake)?;
        let c = wake.signal_sql(self)?;
        let (scopes, expires) =
            self.native_dtmf_pair_at(&c, &target.source.origin, &target.origin)?;
        if !self.authority_covers(media.interval(), &scopes) || !media.current() {
            return Err(Error::forbidden());
        }
        current(
            &c,
            self,
            &target.source,
            &target.origin,
            &target.registration,
            &target.snapshot,
        )?;
        Ok(Arc::new(NativeDtmfRead {
            _readers: target
                .source
                .receipt
                .reader(target.origin.offer_record_id())?,
            media,
            source: target.source.clone(),
            target: target.origin.clone(),
            registration: target.registration.clone(),
            snapshot: target.snapshot.clone(),
            expires: expires.min(target.source.expires),
        }))
    }
    /// Call after engine metadata preparation, before possible IO, under the
    /// same actual signal readers. Repeated acquisition is for the same frame.
    pub fn try_start_native_dtmf_write(
        &self,
        read: &Arc<NativeDtmfRead>,
        frame: &str,
    ) -> Result<()> {
        self.try_start_native_dtmf_write_waiting(
            read,
            frame,
            &mut crate::NativeRecoveryWait::default(),
            crate::session_signal::SignalReservation::direct(),
        )
    }

    pub fn try_start_native_dtmf_write_waiting(
        &self,
        read: &Arc<NativeDtmfRead>,
        frame: &str,
        wake: &mut crate::NativeRecoveryWait,
        reservation: Arc<crate::session_signal::SignalReservation>,
    ) -> Result<()> {
        id(frame)?;
        if !read.current() {
            return Err(Error::forbidden());
        }
        let c = wake.signal_sql(self)?;
        current(
            &c,
            self,
            &read.source,
            &read.target,
            &read.registration,
            &read.snapshot,
        )?;
        drop(c);
        // The blocking caller retains the actual reader through commit.
        // A withdrawn job must never keep either authority interval alive.
        let held = Arc::downgrade(read);
        read.source.receipt.start(
            self,
            read.target.offer_record_id(),
            frame,
            "native",
            reservation,
            move || held.upgrade().is_some_and(|r| r.current()),
        )?;
        if !read.current() {
            return Err(Error::forbidden());
        }
        Ok(())
    }
    /// Trusted actual local outcome. Captured facts survive rights loss and
    /// retirement; they never authorize another write or change an old fact.
    pub fn try_record_native_dtmf_outcome(
        &self,
        target: &NativeDtmfTarget,
        disposition: Disposition,
    ) -> Result<()> {
        self.try_record_native_dtmf_outcome_waiting(
            target,
            disposition,
            &mut crate::NativeRecoveryWait::default(),
        )
    }

    pub fn try_record_native_dtmf_outcome_waiting(
        &self,
        target: &NativeDtmfTarget,
        disposition: Disposition,
        wake: &mut crate::NativeRecoveryWait,
    ) -> Result<()> {
        target
            .source
            .receipt
            .outcome(self, target.origin.offer_record_id(), disposition, wake)
    }
    /// Call only after all owned recipient jobs stopped and their local facts
    /// were durably recorded. This needs no renewed IO permission and performs no IO.
    pub fn finish_native_dtmf(&self, batch: &NativeDtmfBatch) -> Result<OperationRecord> {
        self.finish_native_dtmf_waiting(batch, &mut crate::NativeRecoveryWait::default())
    }

    pub fn finish_native_dtmf_waiting(
        &self,
        batch: &NativeDtmfBatch,
        _wake: &mut crate::NativeRecoveryWait,
    ) -> Result<OperationRecord> {
        batch.source.receipt.finished()
    }
    pub fn recover_native_dtmf(&self, limit: u32) -> Result<u32> {
        self.signals()?.recovered(false, limit)
    }
}
