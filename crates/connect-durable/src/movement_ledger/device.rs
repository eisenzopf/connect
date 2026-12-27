//! Journal-backed signed Session offers and controls. The operation and
//! connection use distinct fact sequences so a single recipient may see
//! both events from the same commit. Only physical evidence may settle an
//! attempt. An unissued interruption retains its original mutation.
use super::*;
use crate::session_journal::SUBJECT_DEVICE;

mod apply;
mod lifetimes;
mod recovery;
mod streams;
pub use lifetimes::{RetiredOffer, RetiredPage};
pub use recovery::PriorLifetime;
pub use streams::EndedStream;

/// The exact public disposition recorded for owner delivery.
pub fn failure(code: FailureCode) -> &'static str {
    use crate::FailureCode as C;
    match code {
        C::Interrupted => "interrupted",
        C::Expired => "expired",
        C::Forbidden => "forbidden",
        C::Refused => "refused",
        C::Conflict => "conflict",
        C::Invalid => "invalid-request",
        C::Unavailable => "unavailable",
        C::ProviderFailed => "provider-failed",
        C::Timeout => "timeout",
        C::SelectionNotFound => "not-found",
        C::SelectionIncompatible => "incompatible-capabilities",
    }
}
mod validate;
mod write;

const BAD: Error = Error::Invalid("inconsistent device journal evidence");

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Recipient {
    pub identity: String,
    pub principal: PrincipalKey,
    pub participant: String,
    pub epoch: u64,
}

/// Only enough scope to request a fresh read permission. This carries
/// neither the prior outcome nor a capability to invoke the device.
pub struct Expired {
    pub op: OpKey,
    pub command: Command,
    pub digest: [u8; 32],
    pub accepted_revision: u64,
    pub source: Arc<OperationSource>,
}

pub struct Scope<'a> {
    pub request_digest: &'a [u8; 32],
    pub subjects: &'a [String],
    pub recipients: Option<&'a [Recipient]>,
    /// Registered offers freeze the public endpoint and device together.
    pub target: Option<(&'a str, &'a str)>,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Retirement {
    Append,
    Replay,
}

impl Ledger {
    /// Called only when publishing a successful offer after COMMIT. The
    /// device fold checked the issuer's exact addressed Ready event, including
    /// its endpoint, device, participant epoch and source operation.
    pub(crate) fn ready_sequence(&self, row: &OperationRecord) -> Option<i64> {
        let original = self.by_key.get(&row.op)?;
        let device = original.device.as_ref()?;
        (row.command == Command::ConnectionOffer
            && row.state == OperationState::Succeeded
            && original.row == *row
            && device.public == Some((1, 1))
            && device.live_registration())
        .then_some(original.last)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Projection {
    pub event_id: String,
    pub kind: String,
    pub participant: String,
    pub recipient: String,
    pub conversation_id: String,
    pub data_json: String,
    pub source_json: String,
    pub epoch: u64,
    pub revision: u64,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Address {
    principal: i64,
    participant: String,
    epoch: u64,
}

/// Principal IDs here belong only to the tenant on the enclosing fact.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Seed {
    command: Command,
    request: [u8; 32],
    conversation: String,
    session: String,
    connection: String,
    revision: Option<u64>,
    participant: String,
    epoch: u64,
    issuer: String,
    subscription: Option<i64>,
    subjects: Vec<String>,
    delivery: Option<Vec<Address>>,
    target: Option<(String, String)>,
    reserve: Option<u16>,
}

#[derive(Clone)]
pub(super) struct State {
    seed: Arc<Seed>,
    generation: Option<u64>,
    public: Option<(u64, u64)>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) enum Event {
    Accept {
        seed: Option<Box<Seed>>,
        expires: i64,
        epoch: u64,
        owner: i64,
        event: Box<Projection>,
    },
    Result {
        state: OperationState,
        code: Option<FailureCode>,
        payload: Option<Vec<u8>>,
        generation: Option<u64>,
        owner: i64,
        event: Box<Projection>,
    },
    Public {
        generation: u64,
        revision: u64,
        events: Vec<(i64, Projection)>,
        /// Only a confirmed release of a successful offer names them. A
        /// release recorded without them says that they were not observed.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        streams: Vec<EndedStream>,
    },
}

impl Seed {
    pub(super) fn recipients_belong_to(&self, owns: impl Fn(i64) -> bool) -> bool {
        self.delivery.iter().flatten().all(|a| owns(a.principal))
    }
}

pub fn projection(body: &[u8], recipient_k: i64) -> Result<Option<Projection>> {
    Ok(match decode(body)? {
        Change::Device(Event::Accept { owner, event, .. } | Event::Result { owner, event, .. })
            if owner == recipient_k =>
        {
            Some(*event)
        }
        Change::Device(Event::Public { events, .. }) => events
            .into_iter()
            .find_map(|(k, p)| (k == recipient_k).then_some(p)),
        Change::Issue { .. } | Change::Device(_) => None,
        _ => return Err(BAD),
    })
}

#[derive(Default)]
pub(super) struct Staging {
    admissions: std::collections::BTreeMap<OpKey, (Fact, Option<Box<Seed>>, u64, i64)>,
    registrations: HashMap<OpKey, u64>,
    retiring: Option<(OpKey, u64, u64, Vec<EndedStream>)>,
    owner: HashMap<OpKey, Projection>,
    events: HashMap<OpKey, Vec<Projection>>,
}

impl Seed {
    fn source(&self) -> Result<OperationSource> {
        let a = crate::OfferAuthority {
            actor_participant_id: self.participant.clone(),
            actor_epoch: self.epoch,
            initiator_identity: self.issuer.clone(),
        };
        let authority = match (self.command, self.subscription) {
            (Command::ConnectionOffer, None) => OperationAuthority::Offer(a),
            (Command::ConnectionUpdate, None) => OperationAuthority::Update(a),
            (Command::ConnectionEnd, None) => OperationAuthority::End(a),
            (Command::StreamSubscribe, None) => OperationAuthority::Subscribe(a),
            (Command::StreamUnsubscribe, None) => OperationAuthority::Unsubscribe(a),
            (Command::CapabilityAdvertise, None) => OperationAuthority::Advertise(a),
            (Command::StreamReconcile, Some(key)) if key > 0 => OperationAuthority::Reconcile {
                actor: a,
                subscription: OpKey(key),
            },
            _ => return Err(BAD),
        };
        let value = OperationSource {
            conversation_id: self.conversation.clone(),
            session_id: self.session.clone(),
            connection_id: Some(self.connection.clone()),
            expected_revision: self.revision,
            authority: Some(authority),
        };
        value.bound_bytes(self.command)?;
        Ok(value)
    }
}

/// The conversation catalog calls this after verifying the entry against
/// the installation-wide operation index. Reacceptance is a new admission
/// decision, even though it retains the original operation identity.
pub fn is_admission(entry: &Entry) -> Result<bool> {
    if entry.fact.subject_kind != SUBJECT_DEVICE {
        return Err(BAD);
    }
    match &entry.fact.phase {
        Phase::Admission { .. } | Phase::Attempt { .. } => Ok(true),
        Phase::Observation { .. } => Ok(matches!(
            decode(&entry.fact.body)?,
            Change::Device(Event::Accept { seed: None, .. })
        )),
        Phase::Settlement { .. } | Phase::Unknown { .. } | Phase::Final { .. } => Ok(false),
        _ => Err(BAD),
    }
}

/// A reserved name is an admission veto only. Its value stays empty until
/// a committed release of the original successful offer. A proven rollback
/// removes a new claim and never publishes a pending retirement.
#[derive(Default)]
pub(crate) struct Names(
    std::sync::RwLock<HashMap<String, Option<OpKey>>>,
    std::sync::RwLock<HashMap<String, Admission>>,
    lifetimes::Index,
);

/// A validated fact is staged on its own undo step. Only recovery and the
/// successful outer COMMIT publish it to off-worker readers.
pub(super) enum Publication {
    Acceptance(Admission),
    Lifetime(lifetimes::Observation),
}

/// One immutable acceptance per original and admitted revision. Reaccepting
/// after a proven interruption never changes an older event's audience.
pub(super) struct Admission {
    owner: PrincipalKey,
    conversation: i64,
    original: i64,
    event: Arc<Projection>,
}
impl Admission {
    fn new(row: &OperationRecord, original: i64, event: Projection) -> Result<Self> {
        Ok(Self {
            owner: row.owner,
            conversation: row.journal.ok_or(BAD)?,
            original,
            event: Arc::new(event),
        })
    }
}
impl Names {
    pub(super) fn publish(&self, value: Publication) {
        match value {
            Publication::Acceptance(value) => {
                self.1
                    .write()
                    .unwrap_or_else(|e| e.into_inner())
                    .insert(value.event.event_id.clone(), value);
            }
            Publication::Lifetime(value) => {
                if let Some((name, op)) = value.release() {
                    let mut names = self.0.write().unwrap_or_else(|e| e.into_inner());
                    if let Some(slot) = names.get_mut(name) {
                        *slot = Some(op);
                    }
                }
                self.2.publish(value);
            }
        }
    }
    pub(crate) fn committed(&self, undo: &mut [crate::worker::Undo]) {
        for step in undo {
            if let crate::worker::Undo::Move(prior) = step {
                if let Some(value) = prior.publication.take() {
                    self.publish(value);
                }
            }
        }
    }
    pub(crate) fn accepted(
        &self,
        owner: PrincipalKey,
        conversation: i64,
        id: &str,
        original: Option<i64>,
    ) -> Result<Option<Arc<Projection>>> {
        let admissions = self.1.read().map_err(|_| Error::Storage)?;
        Ok(admissions
            .get(id)
            .filter(|entry| {
                entry.owner == owner
                    && entry.conversation == conversation
                    && original.is_none_or(|seq| seq == entry.original)
            })
            .map(|entry| entry.event.clone()))
    }
}
impl Names {
    pub(crate) fn contains(&self, id: &str) -> Result<bool> {
        Ok(self.0.read().map_err(|_| Error::Storage)?.contains_key(id))
    }
    pub(crate) fn released(&self, id: &str, op: OpKey) -> Result<bool> {
        Ok(self.0.read().map_err(|_| Error::Storage)?.get(id) == Some(&Some(op)))
    }
    fn reserve(&self, id: &str) -> Result<()> {
        let mut names = self.0.write().map_err(|_| Error::Storage)?;
        let std::collections::hash_map::Entry::Vacant(slot) = names.entry(id.to_owned()) else {
            return Err(Error::Conflict("public connection name already in use"));
        };
        slot.insert(None);
        Ok(())
    }
    pub(super) fn undo(&self, id: &str) {
        self.0
            .write()
            .unwrap_or_else(|poison| poison.into_inner())
            .remove(id);
    }
}
