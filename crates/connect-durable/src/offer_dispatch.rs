//! Immutable original attached to the operation handle, never a second row.
//! A transaction can use its own tentative handles. No other job can use
//! them before group commit, even if SQLite later recycles a rolled-back key.
use crate::{
    AcceptIntent, Accepted, Command, Durable, EffectKey, Error, OperationSource, PrincipalKey,
    Result, Tx,
};
use sha2::{Digest, Sha256};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};

impl Tx<'_> {
    pub(crate) fn issue(&mut self) -> Arc<AtomicBool> {
        self.issuance
            .get_or_insert_with(|| Arc::new(AtomicBool::new(false)))
            .clone()
    }

    pub(crate) fn require_issuance(&mut self, handle: &Accepted) -> Result<()> {
        if handle.issuance.load(Ordering::Acquire)
            || self
                .issuance
                .as_ref()
                .is_some_and(|this| Arc::ptr_eq(this, &handle.issuance))
        {
            Ok(())
        } else {
            self.poison(Error::Conflict("uncommitted operation attempt"))
        }
    }
}

pub fn offer_audience_digest(request: &[u8; 32], subjects: &[String]) -> [u8; 32] {
    let mut digest = Sha256::new();
    digest.update(b"connect:connection.offer:audience:v1\0");
    digest.update(request);
    for identity in subjects {
        digest.update((identity.len() as u64).to_be_bytes());
        digest.update(identity.as_bytes());
    }
    digest.finalize().into()
}

#[derive(Clone, Debug)]
pub(crate) struct Original(Arc<DeviceAcceptance>);
/// Signed metadata shared only with the accepted device attempt. Offers
/// and controls use the same commit fence but disjoint dispatch rights.
#[derive(Debug)]
pub struct DeviceAcceptance {
    pub command: Command,
    pub owner: PrincipalKey,
    pub source: OperationSource,
    pub digest: [u8; 32],
    pub journal: i64,
    pub expires_at: i64,
    claimed: AtomicBool,
    closed: AtomicBool,
    /// Its successful completion is being committed, or was committed. Set
    /// before COMMIT, so no reader can find the completion without it.
    completing: AtomicBool,
    result: std::sync::Mutex<Option<Box<CommittedOffer>>>,
    confirmed: AtomicBool,
}

impl Accepted {
    pub fn control(&self) -> Option<&DeviceAcceptance> {
        let original = &self.device.as_ref()?.0;
        (original.command != Command::ConnectionOffer).then_some(original)
    }
}

impl DeviceAcceptance {
    pub(crate) fn requires_publication(&self) -> bool {
        matches!(
            self.command,
            Command::StreamSubscribe
                | Command::StreamUnsubscribe
                | Command::StreamReconcile
                | Command::SessionEnd
        )
    }

    pub(crate) fn dispatched(&self) -> bool {
        self.claimed.load(Ordering::Acquire) && !self.closed.load(Ordering::Acquire)
    }

    pub(crate) fn claim(&self) -> bool {
        !self.closed.load(Ordering::Acquire)
            && !self.claimed.swap(true, Ordering::AcqRel)
            && !self.closed.load(Ordering::Acquire)
    }
}

impl Original {
    pub(crate) fn capture(
        input: AcceptIntent<'_>,
        source: Option<&OperationSource>,
    ) -> Option<Self> {
        let source = source?;
        source.device_subject(input.command)?;
        Some(Self(Arc::new(DeviceAcceptance {
            command: input.command,
            owner: input.owner,
            source: source.clone(),
            digest: *input.digest,
            journal: input.journal?,
            expires_at: input.expires_at?,
            claimed: AtomicBool::new(false),
            closed: AtomicBool::new(false),
            completing: AtomicBool::new(false),
            result: Default::default(),
            confirmed: AtomicBool::new(false),
        })))
    }
}

/// One successful begin of the original device signal. Its immutable IDs
/// remain meaningful even when another installation uses the same counters.
pub struct OfferDispatch<'a> {
    original: &'a Arc<DeviceAcceptance>,
    handle: &'a Accepted,
    writer: &'a Durable,
}

impl Durable {
    /// Match the database selected at startup without exposing its VFS name.
    pub fn journals_to(&self, expected: &std::path::Path) -> bool {
        self.journal_database.as_deref() == Some(expected)
    }

    pub fn claim_offer<'a>(
        &'a self,
        handle: &'a Accepted,
        signal: EffectKey,
    ) -> Result<OfferDispatch<'a>> {
        let original = &handle
            .device
            .as_ref()
            .filter(|item| item.0.command == Command::ConnectionOffer)
            .ok_or(Error::Invalid("not a scoped offer"))?
            .0;
        if handle.writer != self.writer
            || !handle.committing
            || handle.device_signal != Some(signal)
            || !handle.issuance.load(Ordering::Acquire)
            || !original.claim()
        {
            return Err(Error::Conflict("device signal is not dispatchable"));
        }
        Ok(OfferDispatch {
            original,
            handle,
            writer: self,
        })
    }
}

/// The writer fills this one-use receipt only after both terminal writes
/// committed in one job. Never authorize activation from a mutable row alone.
pub struct OfferPublication(Arc<DeviceAcceptance>);
#[derive(Debug)]
struct CommittedOffer {
    row: crate::OperationRecord,
    ready_sequence: Option<i64>,
}
impl OfferPublication {
    /// Whether another reader may already know that this offer completed.
    pub fn completing(&self) -> bool {
        self.0.completing.load(Ordering::Acquire)
    }

    pub fn consume(&self, observed: &crate::OperationRecord) -> bool {
        self.consume_with_ready(observed).is_ok()
    }

    /// Consume the one-use publication and carry its exact addressed Ready
    /// sequence, if any. Neither an accepted record nor an unrelated replay
    /// supplies this proof.
    pub fn consume_with_ready(&self, observed: &crate::OperationRecord) -> Result<Option<i64>> {
        let mut guard = self.0.result.lock().map_err(|_| Error::Storage)?;
        if guard.as_ref().is_none_or(|entry| &entry.row != observed) {
            return Err(Error::Conflict("unconfirmed offer publication"));
        }
        Ok(guard.take().ok_or(Error::Storage)?.ready_sequence)
    }
}

impl OfferDispatch<'_> {
    pub fn publication(&self) -> OfferPublication {
        OfferPublication(self.original.clone())
    }

    pub fn op(&self) -> crate::OpKey {
        self.handle.op()
    }
    pub fn open(&self) -> bool {
        !self.original.closed.load(Ordering::Acquire)
    }
    pub fn source(&self) -> &OperationSource {
        &self.original.source
    }
    pub fn owner(&self) -> PrincipalKey {
        self.original.owner
    }
    pub fn journal(&self) -> i64 {
        self.original.journal
    }
    pub fn expires_at(&self) -> i64 {
        self.original.expires_at
    }
    pub fn operation_id(&self) -> &[u8] {
        &self.handle.operation_id
    }
    pub fn digest(&self) -> &[u8; 32] {
        &self.original.digest
    }
    pub fn record_id(&self) -> String {
        self.writer.ids().encode(self.handle.op())
    }
    pub fn issued_by(&self, writer: &Durable) -> bool {
        std::ptr::eq(self.writer, writer)
    }
}

/// The writer associates just the current device signal with a weak
/// reference to its dispatch rights. No retained operation or outcome.
#[derive(Default)]
pub(crate) struct Signals(
    std::collections::HashMap<crate::OpKey, (EffectKey, std::sync::Weak<DeviceAcceptance>)>,
);
pub(crate) enum Change {
    Begin(crate::OpKey, EffectKey, Original),
    End(crate::OpKey, EffectKey, bool),
}
impl Signals {
    /// Nothing issued by a fenced writer can authorize another dispatch.
    pub(crate) fn fence(&mut self) {
        for (_, (_, weak)) in self.0.drain() {
            if let Some(facts) = weak.upgrade() {
                facts.closed.store(true, Ordering::Release);
            }
        }
    }

    fn closing(
        &self,
        changes: &[Change],
        finished: &[crate::OperationRecord],
    ) -> Vec<crate::OpKey> {
        if self.0.is_empty() {
            return Vec::new();
        }
        changes
            .iter()
            .filter_map(|change| match change {
                Change::End(op, key, _) if self.0.get(op).is_some_and(|e| e.0 == *key) => Some(*op),
                _ => None,
            })
            // The operation key is unique within this writer. Any terminal
            // row closes its dispatch, even if its publication already took
            // the matching effect settlement out of the change list.
            .chain(finished.iter().map(|row| row.op))
            .collect()
    }
    /// Existing dispatch rights are fenced before COMMIT. Only a failed
    /// transaction restores its own fences.
    pub(crate) fn suspend(
        &self,
        changes: &[Change],
        finished: &[crate::OperationRecord],
        undo: &mut Vec<Original>,
    ) {
        let completed = |op| {
            finished.iter().any(|row| {
                row.op == op
                    && row.command == Command::ConnectionOffer
                    && row.state == crate::OperationState::Succeeded
            })
        };
        for op in self.closing(changes, finished) {
            if let Some(facts) = self.0.get(&op).and_then(|(_, weak)| weak.upgrade()) {
                if !facts.closed.swap(true, Ordering::AcqRel) {
                    facts.completing.store(completed(op), Ordering::Release);
                    undo.push(Original(facts));
                }
            }
        }
    }
    pub(crate) fn rollback(undo: Vec<Original>) {
        for item in undo {
            item.0.completing.store(false, Ordering::Release);
            item.0.closed.store(false, Ordering::Release);
        }
    }
    /// Include begin and settlement in the same transaction or group.
    pub(crate) fn publish(
        &mut self,
        changes: &[Change],
        finished: &[crate::OperationRecord],
        moves: &crate::movement_ledger::Ledger,
    ) {
        for change in changes {
            if let Change::Begin(op, key, original) = change {
                if let Some((_, prior)) = self.0.insert(*op, (*key, Arc::downgrade(&original.0))) {
                    if let Some(old) = prior.upgrade() {
                        old.closed.store(true, Ordering::Release);
                    }
                }
            }
        }
        // Only the exact first device signal can confirm this admission.
        // The map is private to the worker. At the end of this job every
        // matched signal is removed, including settlements without a result.
        for change in changes {
            if let Change::End(op, key, true) = change {
                if let Some((id, weak)) = self.0.get(op) {
                    if id == key {
                        if let Some(facts) = weak.upgrade() {
                            facts.confirmed.store(true, Ordering::Relaxed);
                        }
                    }
                }
            }
        }
        for row in finished {
            if row.command != Command::ConnectionOffer
                || row.state != crate::OperationState::Succeeded
            {
                continue;
            }
            if let Some(facts) = self.0.get(&row.op).and_then(|(_, weak)| weak.upgrade()) {
                if facts.confirmed.load(Ordering::Relaxed) && facts.claimed.load(Ordering::Acquire)
                {
                    *facts.result.lock().unwrap_or_else(|e| e.into_inner()) =
                        Some(Box::new(CommittedOffer {
                            row: row.clone(),
                            ready_sequence: moves.ready_sequence(row),
                        }));
                }
            }
        }
        for op in self.closing(changes, finished) {
            if let Some(facts) = self.0.remove(&op).and_then(|(_, weak)| weak.upgrade()) {
                facts.closed.store(true, Ordering::Release);
            }
        }
    }
}
