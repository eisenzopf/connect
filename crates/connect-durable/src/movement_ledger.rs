//! Connection replacement is a single-writer aggregate. The same reducer checks
//! recovery and live jobs. Only the worker can see provisional state.
use crate::{
    check::{self, now_ms},
    keys::Keys,
    originals::Name,
    session_journal::{Delivery, Entry, Fact, Phase, SUBJECT_MOVEMENT},
    worker::{Tally, Undo},
    Accept, AcceptIntent, Accepted, Command, EffectKey, EffectRecord, EffectState, Error,
    FailureCode, OpKey, OperationAuthority, OperationRecord, OperationSource, OperationState,
    PrincipalKey, Provider, Reads, ReplacementAuthority, ReplacementTransport, Result, Status, Tx,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{collections::HashMap, sync::Arc};

pub mod device;
mod evidence;
mod fold;
mod history;
mod receipt;
mod resident;
pub(crate) use resident::Committed;
pub use resident::SessionLookup;
mod retention;
pub(crate) use history::published;
pub(crate) use receipt::standalone;
mod setup;
use setup::SetupState;
pub use setup::{Setup, Step, Ticket};
mod telephone;
mod write;

/// The Session opening owner rejects collisions before admitting the opening.
pub fn session_address(tenant: i64, conversation: i64, id: &str) -> i64 {
    let digest = Sha256::new()
        .chain_update(b"connect/session-address/v1")
        .chain_update(tenant.to_be_bytes())
        .chain_update(conversation.to_be_bytes())
        .chain_update(id.as_bytes())
        .finalize();
    let mut prefix = [0; 8];
    prefix.copy_from_slice(&digest[..8]);
    (i64::from_be_bytes(prefix) & i64::MAX).max(1)
}

/// Frozen owner-only delivery. The Store rechecks the current audience.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Projection {
    pub event_id: String,
    pub kind: String,
    pub participant: String,
    pub recipient: String,
    pub conversation_id: String,
    pub data_json: String,
    pub epoch: u64,
    pub revision: u64,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
enum Change {
    Receipt(receipt::Event),
    Device(device::Event),
    Admit {
        owner_epoch: u64,
        reserve: u16,
        expires_at: Option<i64>,
        conversation: String,
        session: String,
        expected_revision: Option<u64>,
        authority: Box<ReplacementAuthority>,
    },
    Retry {
        owner_epoch: u64,
        reserve: u16,
        expires_at: Option<i64>,
    },
    Setup(Box<Setup>),
    Prepared,
    /// The preparation never reached the media core, so it changed nothing.
    Unstarted,
    CancelledStart,
    Issue {
        effect: i64,
    },
    Dial {
        effect: i64,
        call_id: String,
    },
    DialAnswer {
        state: EffectState,
    },
    Unpublished {
        effect: i64,
    },
    Finish {
        state: OperationState,
        code: Option<FailureCode>,
        payload: Option<Vec<u8>>,
        /// Only a physically applied SIP cut whose successor could not be
        /// certified. Never part of the operation result or frozen delivery.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        withdrawn_cut: Option<i64>,
        projection: Box<Projection>,
    },
}

/// Return only the frozen projection. The private result is never event data.
pub fn projection(body: &[u8]) -> Result<Option<Projection>> {
    Ok(match decode(body)? {
        Change::Finish { projection, .. } => Some(*projection),
        _ => None,
    })
}

/// Read only after the movement fold has authenticated the exact effect
/// and paired dial answer. Neither a dial nor an ordinary Unknown is a cut.
pub fn applied_cut(fact: &Fact) -> Result<bool> {
    Ok(applied_cut_receipt(fact)?.is_some())
}

/// A verified terminal settlement already carries the successor observation.
/// Reading its payload here also works after the operation replay window has
/// expired. An applied, withdrawn telephone cut never supplies a successor.
pub struct AppliedCut {
    pub payload: Option<Vec<u8>>,
}

pub fn applied_cut_receipt(fact: &Fact) -> Result<Option<AppliedCut>> {
    if fact.subject_kind != SUBJECT_MOVEMENT {
        return Ok(None);
    }
    Ok(match fact.phase {
        Phase::Settlement { terminal: true, .. } => match decode(&fact.body)? {
            Change::Finish {
                state: OperationState::Succeeded,
                payload,
                ..
            } => Some(AppliedCut { payload }),
            _ => None,
        },
        Phase::Unknown { .. } => match decode(&fact.body)? {
            Change::Finish {
                state: OperationState::Unknown,
                withdrawn_cut: Some(_),
                ..
            } => Some(AppliedCut { payload: None }),
            _ => None,
        },
        _ => None,
    })
}

/// The verified history may contain both the close of a prior process's
/// interrupted work and a fresh admission on the same original. Only the
/// latter needs a live Session and current issuer at this journal position.
pub fn is_admission(entry: &Entry) -> Result<bool> {
    let bad = Error::Invalid("invalid movement phase");
    if entry.fact.subject_kind != SUBJECT_MOVEMENT {
        return Err(bad);
    }
    match &entry.fact.phase {
        Phase::Admission { .. } | Phase::Attempt { .. } => Ok(true),
        Phase::Observation { .. } => match decode(&entry.fact.body)? {
            Change::Retry { .. } => Ok(true),
            Change::Finish {
                state: OperationState::Failed,
                code: Some(FailureCode::Interrupted),
                ..
            } => Ok(false),
            _ => Err(bad),
        },
        Phase::Settlement { .. } | Phase::Unknown { .. } | Phase::Final { .. } => Ok(false),
        _ => Err(bad),
    }
}

fn decode(bytes: &[u8]) -> Result<Change> {
    evidence::projection(bytes)
}

#[derive(Clone)]
struct Original {
    /// A private receipt has no audience and can have multiple unresolved
    /// effects. An installed native operation has its own lifecycle.
    receipt: Option<receipt::Effects>,
    device: Option<device::State>,
    row: OperationRecord,
    seq: i64,
    active: Option<EffectKey>,
    setup: Option<SetupState>,
    last: i64,
}

#[derive(Default)]
pub(crate) struct Ledger {
    pub(crate) directory: crate::membership::Directory,
    pub(crate) invitations: crate::session_invitees::Book,
    pub(crate) devices: Arc<device::Names>,
    pub(crate) ids: Option<crate::IdCodec>,
    names: HashMap<Name, OpKey>,
    by_key: std::collections::BTreeMap<OpKey, Arc<Original>>,
    pub(crate) retention: retention::Retention,
    attempts: HashMap<EffectKey, (i64, EffectRecord)>,
}

pub(crate) struct Prior {
    publication: Option<device::Publication>,
    op: OpKey,
    before: Option<Arc<Original>>,
    effect: Option<(EffectKey, Option<(i64, EffectRecord)>)>,
}

impl Ledger {
    pub(crate) fn undo_expiry(&mut self, op: OpKey, old: Option<Vec<u8>>) {
        self.retention.expired.remove(&op);
        if let Some(o) = self.by_key.get_mut(&op) {
            Arc::make_mut(o).row.outcome = old;
        }
    }

    pub(crate) fn undo(&mut self, prior: Prior) {
        if let Some(old) = prior.before {
            self.by_key.insert(prior.op, old);
        } else if let Some(current) = self.by_key.remove(&prior.op) {
            self.names.remove(&name(&current.row));
            if current.device.is_some() && current.row.command == Command::ConnectionOffer {
                if let Some(connection) = current
                    .row
                    .source
                    .as_deref()
                    .and_then(|s| s.connection_id.as_deref())
                {
                    self.devices.undo(connection);
                }
            }
        }
        if let Some((key, old)) = prior.effect {
            if let Some(e) = old {
                self.attempts.insert(key, e);
            } else {
                self.attempts.remove(&key);
            }
        }
    }
    pub(crate) fn require_current(&self, handle: &Accepted) -> Result<()> {
        let current = self.by_key.get(&handle.op()).ok_or(Error::NotFound)?;
        if current.device_signal() != handle.device_signal
            || handle.committing != current.active.is_some()
            || current.row.revision != handle.revision
            || current.row.owner_epoch != handle.epoch as u64
            || current.row.operation_id != handle.operation_id
            || !current.row.state.is_open()
        {
            return Err(Error::Conflict("superseded movement attempt"));
        }
        Ok(())
    }
    fn original(&self, key: OpKey) -> Option<&Original> {
        if self.retention.expired.contains(&key) {
            return None;
        }
        self.by_key.get(&key).map(Arc::as_ref)
    }
    pub(crate) fn record(&self, key: OpKey) -> Option<&OperationRecord> {
        self.original(key)
            .map(|r| &r.row)
            .or_else(|| self.invitations.record(key))
    }
    pub(crate) fn lookup(&self, name: Name) -> Option<&OperationRecord> {
        self.names
            .get(&name)
            .and_then(|op| self.record(*op))
            .or_else(|| self.invitations.lookup(name))
    }
    pub(crate) fn effect(&self, key: EffectKey) -> Option<&EffectRecord> {
        self.attempts.get(&key).map(|(_, e)| e)
    }
    pub(crate) fn unfinished(&self) -> impl Iterator<Item = OperationRecord> + '_ {
        self.by_key
            .values()
            .filter(|r| r.row.state.is_open() || r.row.state == OperationState::Unknown)
            .map(|r| r.row.clone())
    }
    pub(crate) fn telephone_dials(&self) -> impl Iterator<Item = EffectRecord> + '_ {
        self.attempts
            .values()
            .filter(|(_, e)| e.provider == Provider::SipReplace && e.state != EffectState::Failed)
            .map(|(_, e)| e.clone())
    }
    pub(crate) fn unfinished_effects(&self) -> impl Iterator<Item = EffectRecord> + '_ {
        self.attempts
            .values()
            .filter(|(_, e)| matches!(e.state, EffectState::Submitting | EffectState::Unknown))
            .map(|(_, e)| e.clone())
    }
}
fn name(row: &OperationRecord) -> Name {
    Name::new(row.owner.tenant, row.owner.key, &row.operation_id)
}
struct Completion {
    row: OperationRecord,
    projection: Option<Projection>,
    withdrawn_cut: Option<EffectKey>,
}

#[derive(Default)]
pub(crate) struct Batch {
    private_bytes: usize,
    page_bytes: usize,
    page_deliveries: usize,
    device: device::Staging,
    pub(crate) facts: Vec<Fact>,
    completed: std::collections::BTreeMap<OpKey, Completion>,
    settlements: HashMap<EffectKey, EffectState>,
}

impl Batch {
    pub(crate) fn can_fit(&self, fact: &Fact) -> bool {
        self.facts.len() < crate::session_journal::MAX_FACTS
            && self.page_bytes.saturating_add(fact.append_bytes())
                <= crate::session_journal::MAX_BATCH_BYTES
            && self.page_deliveries.saturating_add(fact.deliveries.len())
                <= crate::session_journal::MAX_DELIVERIES
    }
    pub(crate) fn push(&mut self, fact: Fact) {
        self.page_bytes += fact.append_bytes();
        self.page_deliveries += fact.deliveries.len();
        self.facts.push(fact);
    }
    pub(crate) fn take_page(&mut self) -> Vec<Fact> {
        self.page_bytes = 0;
        self.page_deliveries = 0;
        self.private_bytes = 0;
        std::mem::take(&mut self.facts)
    }
    pub(crate) fn finishing(&self) -> bool {
        !self.completed.is_empty() || self.device.pending()
    }
}
