//! Private signal receipts. Only the in-flight adapter owns the tone and the
//! registration. A recovered receipt has neither, and cannot authorize IO.
mod cancel;
mod evidence;
mod read;
mod restore;
use crate::{transitions::native_streams::witness, Store};
use connect_durable::{
    session_journal::{Entry, Fact, Phase, SUBJECT_SIGNAL},
    IdCodec,
};
use connect_protocol::{
    native_dtmf::{SourceObservation, SubmissionDisposition as Disposition},
    transitions::{OperationRecord, OperationState},
    Error, Result,
};
pub(crate) use evidence::entry as private_journal_entry;
pub use evidence::{replay, SignalReservation};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::{Arc, Mutex},
};

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Source {
    pub record: String,
    pub operation: String,
    pub tenant: String,
    pub owner: String,
    pub route_owner: Option<String>,
    pub binding: Option<Recipient>,
    pub conversation: String,
    pub session: String,
    pub connection: String,
    pub participant: String,
    pub epoch: u64,
    pub parent: String,
    pub expected: Option<u64>,
    pub expires: i64,
    pub observation: Origin,
    pub targets: BTreeMap<String, Recipient>,
}

#[derive(Serialize, Deserialize)]
pub(crate) enum Origin {
    Signed(SourceObservation),
    Telephone(witness::Observation),
    Refused,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Recipient {
    #[serde(rename = "identity_id")]
    identity: String,
    kind: String,
    registration_tag: Option<String>,
    credential_tag: Option<String>,
    credential_epoch: Option<u64>,
    route_tag: Option<String>,
    call_tag: Option<String>,
    #[serde(rename = "route_owner_id")]
    route_owner: Option<String>,
    #[serde(rename = "connection_id")]
    connection: String,
    #[serde(rename = "participant_id")]
    participant: String,
    #[serde(rename = "membership_epoch")]
    epoch: u64,
    generation: u64,
}

impl Recipient {
    pub(crate) fn capture(v: &Value, kind: &str, registration: Option<&str>) -> Result<Self> {
        // Opaque random physical handles are correlation evidence only.
        // Never use this function on a signal, payload or RTP identifier.
        fn tag(v: &str) -> String {
            use sha2::{Digest, Sha256};
            hex::encode(
                Sha256::new()
                    .chain_update(b"signal-binding-v1")
                    .chain_update(v.as_bytes())
                    .finalize(),
            )
        }
        let name = |key: &str| {
            v[key]
                .as_str()
                .map(str::to_owned)
                .ok_or_else(Error::forbidden)
        };
        Ok(Self {
            identity: name("identity_id")?,
            kind: kind.into(),
            registration_tag: registration.map(tag),
            credential_tag: v["credential_id"].as_str().map(tag),
            credential_epoch: v["credential_epoch"].as_u64(),
            route_tag: v["route_credential_id"].as_str().map(tag),
            call_tag: v["sip_call_id"].as_str().map(tag),
            route_owner: v["route_owner_id"].as_str().map(str::to_owned),
            connection: name("connection_id")?,
            participant: name("participant_id")?,
            epoch: v["membership_epoch"]
                .as_u64()
                .ok_or_else(Error::forbidden)?,
            generation: v["generation"].as_u64().ok_or_else(Error::forbidden)?,
        })
    }
}

/// Shared only by readers of this receipt's one attempt for this recipient.
/// Each physical reader drops its authority guards before this last field.
#[derive(Default)]
pub(crate) struct Readers(event_listener::Event);

impl Drop for Readers {
    fn drop(&mut self) {
        self.0.notify(usize::MAX);
    }
}

#[derive(Default)]
struct Status {
    readers: std::sync::Weak<Readers>,
    attempt: Option<(i64, String)>,
    outcome: Option<Disposition>,
    captured: Option<Disposition>,
    awaiting_slot: bool,
}

#[derive(Default)]
struct State {
    targets: BTreeMap<String, Status>,
    revision: u64,
    updated: i64,
    done: bool,
    interrupted: bool,
}

impl State {
    // The public record and the wake hint must report the same committed state.
    fn status(&self, cancelled: bool) -> OperationState {
        if !self.done {
            return OperationState::Preparing;
        }
        if self.interrupted {
            return OperationState::Interrupted;
        }
        let mut submitted = 0;
        for target in self.targets.values() {
            match target.outcome {
                Some(Disposition::OutcomeUnknown) => return OperationState::Unknown,
                Some(Disposition::LocalSubmitted) => submitted += 1,
                _ => (),
            }
        }
        if submitted > 0 && submitted == self.targets.len() {
            OperationState::Completed
        } else if submitted == 0 && cancelled {
            OperationState::Cancelled
        } else {
            OperationState::Failed
        }
    }

    fn outcome_phase(
        &self,
        target: &str,
        disposition: Disposition,
        original_seq: i64,
    ) -> Result<(Phase, bool)> {
        let t = self.targets.get(target).ok_or_else(Error::forbidden)?;
        if self.done
            || t.outcome.is_some()
            || t.captured.is_some_and(|d| d != disposition)
            || (t.attempt.is_none() && disposition != Disposition::NotStarted)
        {
            return Err(conflict());
        }
        // A complete recipient report may still contain unresolved attempts.
        // Keep their journal open even when the last sibling is definitive.
        let complete = self
            .targets
            .iter()
            .all(|(k, v)| k == target || v.outcome.is_some());
        let terminal = complete
            && disposition != Disposition::OutcomeUnknown
            && self
                .targets
                .values()
                .all(|t| t.outcome != Some(Disposition::OutcomeUnknown));
        let phase = match &t.attempt {
            Some((seq, _)) if disposition == Disposition::OutcomeUnknown => Phase::Unknown {
                original_seq,
                attempt_seq: *seq,
            },
            Some((seq, _)) => Phase::Settlement {
                original_seq,
                attempt_seq: *seq,
                terminal,
            },
            None if terminal => Phase::Final { original_seq },
            None => Phase::Observation { original_seq },
        };
        Ok((phase, complete))
    }
}

pub(crate) struct Receipt {
    source: Source,
    address: evidence::Address,
    digest: [u8; 32],
    original: i64,
    created: i64,
    state: Mutex<State>,
    cancelled: std::sync::atomic::AtomicBool,
}

type Key = (String, String);
#[derive(Default)]
pub(crate) struct Index {
    // A bounded negative lookup before acquiring any metadata connection.
    // A hit only routes the request; the actor and full key are still checked.
    operations: std::sync::RwLock<HashSet<String>>,
    entries: Mutex<HashMap<Key, Arc<Receipt>>>,
    reserved: Mutex<HashSet<Key>>,
    recovered: Mutex<[u32; 2]>,
    decisions: Mutex<cancel::Decisions>,
    unrecorded: Mutex<std::collections::BTreeSet<(Key, String)>>,
    unqueued: Mutex<std::collections::VecDeque<(Key, String)>>,
    recovery: std::sync::OnceLock<restore::Recovery>,
    #[cfg(any(test, feature = "test-support"))]
    lose_receipt: std::sync::atomic::AtomicBool,
}

fn conflict() -> Error {
    Error::new("conflict", "An original signal already exists")
}

impl Store {
    /// The next signal is recorded, but its writer's answer never arrives.
    #[cfg(any(test, feature = "test-support"))]
    pub fn lose_next_signal_receipt_for_test(&self) -> Result<()> {
        self.signals()?
            .lose_receipt
            .store(true, std::sync::atomic::Ordering::Release);
        Ok(())
    }
    /// Flush the original worker's captured outcomes on writer restoration.
    /// No registrations or payloads are retained and no signal is reissued.
    pub fn signal_writer_restored(&self) -> Result<usize> {
        let index = self.signals()?;
        let keys = index
            .unrecorded
            .lock()
            .map_err(|_| Error::storage())?
            .iter()
            .cloned()
            .collect::<Vec<_>>();
        // Keep one failed disposition from starving any other receipt
        // released by the same commit. Failed outcomes stay in the pending
        // set with their own exact target and transaction marker.
        let mut first_error = None;
        for (key, target) in &keys {
            if let Err(error) = self.resume_signal_capture(&index, key, target, None) {
                first_error.get_or_insert(error);
            }
        }
        if let Some(error) = first_error {
            return Err(error);
        }
        Ok(keys.len())
    }

    pub(crate) fn signals(&self) -> Result<Arc<Index>> {
        self.require_runtime_owner()?
            .session_writer
            .get()
            .map(|s| s.signals.clone())
            .ok_or_else(Error::storage)
    }

    pub(crate) fn signal_index(&self) -> Result<Option<Arc<Index>>> {
        Ok(self
            .runtime_ownership
            .permit(&self.path)?
            .as_ref()
            .and_then(|o| o.session_writer.get())
            .map(|s| s.signals.clone()))
    }
}

struct Reservation<'a>(&'a Index, Key);
impl Drop for Reservation<'_> {
    fn drop(&mut self) {
        self.0
            .reserved
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(&self.1);
    }
}

impl Index {
    fn reserve(&self, store: &Store, key: &Key) -> Result<Reservation<'_>> {
        let mut reserved = self.reserved.lock().map_err(|_| Error::storage())?;
        let entries = self.entries.lock().map_err(|_| Error::storage())?;
        let decisions = self.decisions.lock().map_err(|_| Error::storage())?;
        if entries.contains_key(key) || decisions.contains_key(key) || reserved.contains(key) {
            return Err(conflict());
        }
        if (entries.len() + decisions.len() + reserved.len()) as u64
            >= store.limits().operation_receipts
        {
            return Err(Error::new(
                "capacity-exceeded",
                "Signal receipt capacity reached",
            ));
        }
        reserved.insert(key.clone());
        Ok(Reservation(self, key.clone()))
    }

    pub(crate) fn recovered(&self, telephone: bool, limit: u32) -> Result<u32> {
        if !(1..=256).contains(&limit) {
            return Err(Error::new("invalid-request", "Invalid recovery batch"));
        }
        let mut counts = self.recovered.lock().map_err(|_| Error::storage())?;
        let count = &mut counts[usize::from(telephone)];
        let n = (*count).min(limit);
        *count -= n;
        Ok(n)
    }
    pub(crate) fn find(
        &self,
        tenant: &str,
        owner: &str,
        operation: &str,
    ) -> Result<Option<Arc<Receipt>>> {
        Ok(self
            .find_actor(owner, operation)?
            .filter(|r| r.source.tenant == tenant))
    }

    fn find_actor(&self, owner: &str, operation: &str) -> Result<Option<Arc<Receipt>>> {
        Ok(self
            .entries
            .lock()
            .map_err(|_| Error::storage())?
            .get(&(owner.into(), operation.into()))
            .cloned())
    }

    pub(crate) fn admit(&self, store: &Store, source: Source, hash: &str) -> Result<Arc<Receipt>> {
        let owner = store.require_runtime_owner()?;
        if !std::ptr::eq(self, store.signals()?.as_ref()) || crate::now() >= source.expires {
            return Err(Error::forbidden());
        }
        let d = owner
            .session_directories
            .live(&source.conversation)?
            .filter(|d| d.current() && d.tenant == source.tenant && !d.closed)
            .ok_or_else(Error::forbidden)?;
        let m = d.resolve(&source.owner)?;
        if m.member.identity_id != source.owner
            || m.member.participant_id != source.participant
            || m.member.membership_epoch != source.epoch
            || !m.member.active
        {
            return Err(Error::forbidden());
        }
        let address = evidence::Address::new(d.tenant_k, m.principal_k, d.conversation_k, &source);
        let mut digest = [0u8; 32];
        hex::decode_to_slice(hash, &mut digest).map_err(|_| Error::storage())?;
        let key = source.key();
        let _reservation = self.reserve(store, &key)?;
        // The writer enforces the shared mutation namespace. No global map
        // lock or SQLite transaction is held while waiting for the commit.
        let phase = if matches!(source.observation, Origin::Refused) {
            Phase::Immediate {
                mutation_id: source.operation.clone(),
                digest,
            }
        } else {
            Phase::Admission {
                mutation_id: source.operation.clone(),
                digest,
            }
        };
        let created = crate::now();
        let expires = source.expires;
        let original = address.append(
            store,
            phase,
            created,
            1,
            &evidence::Change::Open(&source),
            move || owner.current() && d.current() && crate::now() < expires,
        )?;
        #[cfg(any(test, feature = "test-support"))]
        if self
            .lose_receipt
            .swap(false, std::sync::atomic::Ordering::AcqRel)
        {
            return Err(Error::storage());
        }
        let receipt = Arc::new(Receipt::new(source, address, digest, original, created));
        let mut entries = self.entries.lock().map_err(|_| Error::storage())?;
        if entries.contains_key(&key) {
            return Err(Error::storage());
        }
        self.operations
            .write()
            .map_err(|_| Error::storage())?
            .insert(receipt.source.operation.clone());
        entries.insert(key, receipt.clone());
        drop(entries);
        drop(_reservation);
        if matches!(receipt.source.observation, Origin::Refused) {
            receipt.announce(store, OperationState::Failed, 1);
        }
        Ok(receipt)
    }
}

impl Source {
    fn key(&self) -> Key {
        (self.owner.clone(), self.operation.clone())
    }
}

impl Receipt {
    fn announce(&self, store: &Store, status: OperationState, revision: u64) {
        store.announce_runtime_operation(
            &self.source.owner,
            &self.source.operation,
            &self.source.record,
            status.as_str(),
            revision,
            false,
        );
    }

    fn new(
        source: Source,
        address: evidence::Address,
        digest: [u8; 32],
        original: i64,
        created: i64,
    ) -> Self {
        let state = State {
            targets: source
                .targets
                .keys()
                .map(|k| (k.clone(), Status::default()))
                .collect(),
            revision: 1,
            updated: created,
            interrupted: false,
            done: matches!(source.observation, Origin::Refused),
        };
        Self {
            source,
            address,
            digest,
            original,
            created,
            state: Mutex::new(state),
            cancelled: Default::default(),
        }
    }
    fn lock(&self) -> Result<std::sync::MutexGuard<'_, State>> {
        self.state.lock().map_err(|_| Error::storage())
    }

    pub(crate) fn telephone_replay(
        &self,
        parent: &str,
        input: &mut connect_protocol::received_dtmf::SourceObservation,
        read: &crate::SipSignalRead,
    ) -> Result<()> {
        let Origin::Telephone(prior) = &self.source.observation else {
            return Err(conflict());
        };
        if self.source.parent != parent {
            return Err(conflict());
        }
        if !read.current()
            || self.source.owner != read.member().identity_id
            || self.source.participant != read.member().participant_id
            || self.source.epoch != read.member().membership_epoch
            || self.source.targets.values().any(|t| {
                !read.permission_actor().permits_recipient(&t.identity)
                    || !read.route_actor().permits_recipient(&t.identity)
            })
        {
            return Err(Error::forbidden());
        }
        input.received_at = prior.received_at;
        Ok(())
    }

    pub(crate) fn require_digest(&self, digest: &str) -> Result<()> {
        if hex::encode(self.digest) != digest {
            return Err(conflict());
        }
        Ok(())
    }
    pub(crate) fn require_target(&self, store: &Store, target: &str) -> Result<()> {
        let s = &self.source;
        let matching = store
            .signals()?
            .find(&s.tenant, &s.owner, &s.operation)?
            .is_some_and(|r| std::ptr::eq(self, r.as_ref()));
        let state = self.lock()?;
        if !matching
            || !self.permits_io()
            || state.done
            || crate::now() >= s.expires
            || !state
                .targets
                .get(target)
                .is_some_and(|t| t.outcome.is_none() && t.captured.is_none())
        {
            return Err(Error::forbidden());
        }
        Ok(())
    }

    pub(crate) fn reader(&self, target: &str) -> Result<Arc<Readers>> {
        // Pair authorization ran before registration. Recheck the receipt
        // under the same lock that publishes a capture or cancellation.
        let mut state = self.lock()?;
        if state.done || !self.permits_io() || crate::now() >= self.source.expires {
            return Err(Error::forbidden());
        }
        let t = state.targets.get_mut(target).ok_or_else(Error::forbidden)?;
        if t.outcome.is_some() || t.captured.is_some() {
            return Err(Error::forbidden());
        }
        if let Some(reads) = t.readers.upgrade() {
            return Ok(reads);
        }
        let reads = Arc::new(Readers::default());
        t.readers = Arc::downgrade(&reads);
        Ok(reads)
    }

    pub(crate) fn start(
        &self,
        store: &Store,
        target: &str,
        frame: &str,
        channel: &str,
        reservation: Arc<SignalReservation>,
        current: impl Fn() -> bool + Send + 'static,
    ) -> Result<()> {
        self.require_target(store, target)?;
        let mut state = self.lock()?;
        let t = state.targets.get(target).ok_or_else(Error::forbidden)?;
        if state.done || !self.permits_io() || t.outcome.is_some() || t.captured.is_some() {
            return Err(conflict());
        }
        if let Some((_, existing)) = &t.attempt {
            return if existing == frame {
                Ok(())
            } else {
                Err(conflict())
            };
        }
        let now = crate::now();
        let owner = store.require_runtime_owner()?;
        let expires = self.source.expires;
        let mut submission = evidence::Submission {
            reservation: Some(reservation),
            ..Default::default()
        };
        let seq = self.address.append_in(
            store,
            Phase::Attempt {
                original_seq: self.original,
            },
            now,
            state.revision + 1,
            &evidence::Change::Start {
                target,
                frame,
                channel,
            },
            move || owner.current() && crate::now() < expires && current(),
            &mut submission,
        )?;
        state
            .targets
            .get_mut(target)
            .ok_or_else(Error::storage)?
            .attempt = Some((seq, frame.into()));
        state.revision += 1;
        state.updated = now;
        Ok(())
    }

    pub(crate) fn outcome(
        &self,
        store: &Store,
        target: &str,
        disposition: Disposition,
        wake: &mut crate::NativeRecoveryWait,
    ) -> Result<()> {
        self.outcome_in(store, target, disposition, wake, None)
    }

    fn outcome_in(
        &self,
        store: &Store,
        target: &str,
        disposition: Disposition,
        wake: &mut crate::NativeRecoveryWait,
        slot: Option<connect_durable::worker::WriteSlot>,
    ) -> Result<()> {
        let s = &self.source;
        if !store
            .signals()?
            .find(&s.tenant, &s.owner, &s.operation)?
            .is_some_and(|r| std::ptr::eq(self, r.as_ref()))
        {
            return Err(Error::forbidden());
        }
        let mut state = self.lock()?;
        let t = state.targets.get(target).ok_or_else(Error::forbidden)?;
        if let Some(known) = t.outcome {
            return if known == disposition {
                Ok(())
            } else {
                Err(conflict())
            };
        }
        if let Some(readers) = t.readers.upgrade() {
            // This temporary strong reference prevents the last-drop event
            // until the listener is armed, even if the IO owner just stopped.
            wake.signal_held(readers.0.listen());
            return Err(Error::new("authority-busy", "Signal frame still in use"));
        }
        let (phase, complete) = state.outcome_phase(target, disposition, self.original)?;
        if t.awaiting_slot != slot.is_some() {
            // A delayed observer cannot jump the FIFO or schedule another
            // job while a captured receipt already owns a pending position.
            return Err(Error::storage());
        }
        let now = crate::now();
        let revision = state.revision + 1;
        let status = state.targets.get_mut(target).ok_or_else(Error::storage)?;
        status.awaiting_slot = false;
        status.readers = Default::default();
        status.captured = Some(disposition);
        let index = store.signals()?;
        let key = (s.key(), target.to_owned());
        let recovery = index
            .recovery
            .get()
            .map(|hook| (hook, hook.progress.generation()));
        let mut submission = evidence::Submission {
            slot,
            ..Default::default()
        };
        if let Err(error) = self.address.append_in(
            store,
            phase,
            now,
            revision,
            &evidence::Change::Outcome {
                target,
                disposition,
            },
            || true,
            &mut submission,
        ) {
            // Keep every captured disposition, including an unissued sibling
            // and a local write with an uncertain outcome. An ambiguous
            // commit fences this writer and requires journal recovery.
            if submission.full && recovery.is_some() {
                status.awaiting_slot = true;
                index
                    .unrecorded
                    .lock()
                    .map_err(|_| Error::storage())?
                    .remove(&key);
                index
                    .unqueued
                    .lock()
                    .map_err(|_| Error::storage())?
                    .push_back(key);
            } else {
                index
                    .unrecorded
                    .lock()
                    .map_err(|_| Error::storage())?
                    .insert(key);
            }
            if let Some((hook, before)) = recovery {
                if submission.full {
                    (hook.space)();
                } else {
                    (hook.arm)(before);
                }
                #[cfg(feature = "test-support")]
                if let Some(held) = hook.held.get() {
                    held();
                }
            }
            return Err(error);
        }
        index
            .unrecorded
            .lock()
            .map_err(|_| Error::storage())?
            .remove(&key);
        state
            .targets
            .get_mut(target)
            .ok_or_else(Error::storage)?
            .outcome = Some(disposition);
        state.revision += 1;
        state.updated = now;
        state.done = complete;
        if complete {
            let revision = state.revision;
            let status = state.status(!self.permits_io());
            drop(state);
            self.announce(store, status, revision);
        }
        Ok(())
    }

    pub(crate) fn finished(&self) -> Result<OperationRecord> {
        if !self.lock()?.done {
            return Err(conflict());
        }
        self.record()
    }
}
