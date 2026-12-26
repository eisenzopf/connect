//! Only the current generation grants access to private bytes. Journal
//! entries contain references. Snapshots omit retired generations.
use super::*;
use crate::artifacts::verification::{self, Cleanup};
use connect_durable::{
    session_journal::{Delivery, Entry, Fact, Phase, SUBJECT_RECORD_OBJECT},
    Durable,
};
use connect_protocol::{
    events::{EventSource, JournalData, JournalEvent, RecordAvailability},
    membership::{ContentKind, MemberView},
};
use sha2::Sha256;
use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    io::Read,
    path::PathBuf,
    sync::RwLock,
};
mod bootstrap;
mod read_index;
mod write;
pub(crate) use read_index::*;
pub(crate) use write::*;
fn err<T>(_: T) -> Error {
    Error::storage()
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Object {
    name: String,
    sha256: String,
    body: usize,
    manifest: usize,
    pub(crate) due: Option<i64>,
    pub(crate) expires: Option<i64>,
    pub(crate) availability: Availability,
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum Availability {
    Denied,
    UntilDeleted,
    Until(i64),
}
impl Availability {
    pub(crate) fn remaining(&self, now: i64) -> Result<Option<i64>> {
        match self {
            Self::UntilDeleted => Ok(None),
            Self::Until(deadline) if *deadline > now => Ok(Some(*deadline)),
            _ => Err(Error::forbidden()),
        }
    }
}
impl Object {
    fn validate(&self) -> Result<()> {
        if !crate::artifacts::valid_blob_name(&self.name)
            || !(1..=16 * 1024 * 1024).contains(&self.body)
            || !(1..=1024 * 1024).contains(&self.manifest)
            || self.sha256.len() != 64
            || !self.sha256.bytes().all(|b| b.is_ascii_hexdigit())
        {
            return Err(Error::storage());
        }
        Ok(())
    }
    pub(crate) fn blob(&self) -> crate::SnapshotBlob {
        crate::SnapshotBlob {
            name: self.name.clone(),
            sha256: self.sha256.clone(),
            size: (self.body + self.manifest) as u64,
        }
    }
}
pub(crate) struct Staged {
    pub(crate) object: Object,
    bytes: Option<Arc<RecordBytes>>,
    _pin: Option<Cleanup>,
}
pub(super) fn stage_bytes(store: &Store, bytes: RecordBytes) -> Result<Staged> {
    bytes.validate()?;
    let (due, expires) = retention::deadlines(Some(&bytes))?;
    let name = format!("{}.blob", uuid::Uuid::new_v4());
    let sha256 = hex::encode(
        Sha256::new()
            .chain_update(&bytes.body)
            .chain_update(&bytes.manifest)
            .finalize(),
    );
    let availability = readiness::manifest_policy(&bytes.manifest).unwrap_or(Availability::Denied);
    let object = Object {
        name,
        sha256,
        body: bytes.body.len(),
        manifest: bytes.manifest.len(),
        due,
        expires,
        availability,
    };
    let (bytes, _pin) = if store.is_ephemeral() {
        (Some(Arc::new(bytes)), None)
    } else {
        (
            None,
            Some(verification::stage_record(
                store,
                &object.name,
                &bytes.body,
                &bytes.manifest,
            )?),
        )
    };
    Ok(Staged {
        object,
        bytes,
        _pin,
    })
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Job {
    pub(crate) operation: String,
    pub(crate) expected: RecordHandle,
    pub(crate) cutoff: i64,
    pub(crate) decision: retention::Decision,
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Recipient {
    identity: String,
    principal: i64,
    participant: String,
    epoch: u64,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Created {
    owner: String,
    handle: RecordHandle,
    object: Object,
    epochs: Option<Vec<RecordSourceEpoch>>,
    recipients: Vec<Recipient>,
    session_revision: u64,
}
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
enum Action {
    Create(Created),
    Select(Job),
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Change {
    tenant: i64,
    actor: i64,
    conversation: i64,
    at: i64,
    scope: RecordScope,
    id: String,
    action: Action,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Envelope {
    change: Change,
    seal: [u8; 32],
}
impl Change {
    fn seal(&self, w: &Durable) -> Result<[u8; 32]> {
        Ok(w.ids().close_witness(
            &w.installation_id(),
            &serde_json::to_vec(&("record-object/v1", self)).map_err(err)?,
        ))
    }
    fn fact(&self, body: Vec<u8>) -> Result<Fact> {
        self.scope.validate()?;
        if selected_uuid(&location(&self.id)).as_deref() != Some(&self.id) {
            return Err(Error::storage());
        }
        let (op, revision, mut deliveries) = match &self.action {
            Action::Create(d) => {
                d.object.validate()?;
                if d.handle.revision != 1
                    || d.handle.location != location(&self.id)
                    || d.owner.is_empty()
                    || d.epochs.is_none() && !d.recipients.is_empty()
                    || d.epochs.as_ref().is_some_and(|g| g.len() > 4096)
                {
                    return Err(Error::storage());
                }
                (
                    "create",
                    1,
                    d.recipients
                        .iter()
                        .map(|m| Delivery {
                            recipient_k: m.principal,
                            membership_epoch: Some(m.epoch as i64),
                            projection: 1,
                        })
                        .collect::<Vec<_>>(),
                )
            }
            Action::Select(job) => {
                job.decision.validate()?;
                if !valid_id(&job.operation) || job.expected.location != location(&self.id) {
                    return Err(Error::storage());
                }
                (job.operation.as_str(), job.expected.revision, vec![])
            }
        };
        deliveries.sort_unstable_by_key(|d| d.recipient_k);
        let digest: [u8; 32] = Sha256::digest(serde_json::to_vec(&self).map_err(err)?).into();
        let address = Sha256::digest(serde_json::to_vec(&(&self.id, op)).map_err(err)?);
        Ok(Fact {
            tenant_k: self.tenant,
            conversation_k: Some(self.conversation),
            session_k: None,
            actor_k: self.actor,
            subject_kind: SUBJECT_RECORD_OBJECT,
            subject_k: connect_durable::movement_ledger::session_address(
                self.tenant,
                self.conversation,
                &self.id,
            ),
            occurred_ms: self.at,
            revision: Some(revision as i64),
            phase: Phase::Immediate {
                mutation_id: format!("object_{}", hex::encode(address)),
                digest,
            },
            deliveries,
            body,
        })
    }
}
fn decode(e: &Entry) -> Result<Envelope> {
    let v: Envelope = serde_json::from_slice(&e.fact.body).map_err(err)?;
    if v.change.fact(e.fact.body.clone())? != e.fact {
        return Err(Error::storage());
    }
    Ok(v)
}
impl Store {
    pub fn check_record_object_entry(e: &Entry) -> Result<()> {
        decode(e).map(|_| ())
    }
}
#[derive(Clone)]
pub(crate) struct Current {
    pub(crate) scope: RecordScope,
    pub(crate) owner: String,
    pub(crate) handle: RecordHandle,
    pub(crate) epochs: Option<Arc<Vec<RecordSourceEpoch>>>,
    pub(crate) object: Option<Object>,
    bytes: Option<Arc<RecordBytes>>,
}
impl Current {
    pub(in crate::records) fn issuer(&self, c: &Connection) -> Result<String> {
        if !self.owner.is_empty() {
            return Ok(self.owner.clone());
        }
        // Private bootstrap bytes carry no public record grant. Resolve the
        // original Session issuer only for addressing a private mutation.
        crate::audience::source_owner(
            c,
            &self.scope.conversation_id,
            ContentKind::Session,
            &self.scope.session_id,
        )?
        .ok_or_else(Error::forbidden)
    }
    pub(crate) fn groups(&self, pid: &str, epoch: u64) -> BTreeSet<String> {
        self.epochs
            .iter()
            .flat_map(|list| list.iter())
            .filter(|a| a.participant_id == pid && a.membership_epoch == epoch)
            .map(|a| a.source_group.clone())
            .collect()
    }
    pub(crate) fn size(&self) -> usize {
        self.object.as_ref().map_or(0, |o| o.body + o.manifest)
    }
}
#[derive(Clone)]
struct Notice {
    scope: RecordScope,
    id: String,
    recipients: Vec<Recipient>,
    at: i64,
    revision: u64,
}
#[derive(Default)]
struct State {
    pending: BTreeMap<String, RecordIntent>,
    current: BTreeMap<String, Current>,
    sessions: HashMap<(String, String), String>,
    by_room: HashMap<String, BTreeSet<String>>,
    counts: HashMap<(String, String), usize>,
    live: BTreeSet<String>,
    ready: BTreeMap<i64, Arc<Notice>>,
    notices: HashMap<String, Arc<Notice>>,
    prior_ready: HashMap<String, Vec<(String, String, u64)>>,
    deadlines: BTreeSet<(i64, String)>,
    jobs: HashMap<String, Job>,
    by_op: HashMap<String, String>,
    selections: BTreeSet<(i64, String)>,
}
pub(crate) struct Vault {
    root: PathBuf,
    state: RwLock<State>,
}
pub(crate) fn installed(c: &Connection) -> Option<Arc<Vault>> {
    let vault = crate::authority_facts::active_owner(c)?
        .session_writer
        .get()?
        .records
        .vault
        .clone();
    crate::authority_facts::used_process_state();
    Some(vault)
}

#[cfg(test)]
impl Vault {
    pub(super) fn count_for_test(&self, conversation: &str) -> u64 {
        let state = self.state.read().unwrap();
        state
            .current
            .values()
            .filter(|r| r.scope.conversation_id == conversation)
            .count() as u64
    }
}

/// Populate the ordinary prefix in the same index used by cold replay.
/// The boundary admission and the reserved terminal write use the writer.
#[cfg(test)]
pub(super) fn fill_ordinary_prefix(store: &Store, room: &super::fixture::Room) -> Result<()> {
    let c = store.connection()?;
    let (tenant, actor, conversation) = principal(&c, &room.scope, &room.owner)?;
    let vault = installed(&c).ok_or_else(Error::storage)?;
    for sequence in 1..MAX_RECORDS {
        let id = uuid::Uuid::new_v4().to_string();
        let bytes = RecordBytes {
            uuid: id.clone(),
            body: format!("{{\"uuid\":\"{id}\"}}").into_bytes(),
            manifest: b"{}".to_vec(),
        };
        let handle = bytes.handle(1);
        let staged = stage_bytes(store, bytes)?;
        vault.apply(
            sequence as i64,
            Change {
                tenant,
                actor,
                conversation,
                scope: room.scope.clone(),
                id,
                at: 100_000,
                action: Action::Create(Created {
                    owner: room.owner.clone(),
                    handle,
                    object: staged.object,
                    epochs: None,
                    recipients: vec![],
                    session_revision: 1,
                }),
            },
            staged.bytes,
        )?;
    }
    Ok(())
}
#[cfg(test)]
mod tests;
