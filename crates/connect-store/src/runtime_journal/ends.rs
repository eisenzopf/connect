//! Frozen audiences for historical Session-end receipts. The current
//! membership and the credential generation are checked separately at
//! every disclosure. Only activation folds persisted admissions.
use super::*;
use crate::{Actor, RuntimeEndRecord, Store};
use std::{
    collections::HashMap,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, RwLock,
    },
};

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Accepted {
    #[serde(default)]
    runtime_operation: bool,
    command_type: String,
    operation_id: String,
    record_id: String,
    session_id: String,
    accepted_revision: u64,
    session_subjects: Vec<String>,
    state: String,
    code: Option<String>,
}

struct Receipt {
    owner: String,
    conversation: String,
    participant: String,
    epoch: u64,
    admission: Accepted,
}

impl Receipt {
    fn decode(entry: &RuntimeJournalEntry, persisted: bool) -> Result<Self> {
        let a: Accepted = serde_json::from_str(entry.data_json()).map_err(|_| Error::storage())?;
        let (participant, epoch) = entry.membership.clone().ok_or_else(Error::storage)?;
        if a.runtime_operation != persisted
            || entry.connection_source.is_some()
            || entry.conversation_id.is_empty()
            || a.command_type != "session.end"
            || a.state != "accepted"
            || a.code.is_some()
            || a.accepted_revision == 0
            || a.accepted_revision != entry.resource_revision
            || epoch == 0
            || participant.is_empty()
            || a.operation_id.is_empty()
            || a.session_id.is_empty()
            || a.record_id.is_empty()
            || entry.kind != "operation_accepted"
            || entry.id != format!("rt-{}-{}-0", a.record_id, a.accepted_revision)
            || a.session_subjects.len() > 256
            || a.session_subjects.binary_search(&entry.recipient).is_err()
            || a.session_subjects
                .iter()
                .any(|id| id.is_empty() || id.len() > 256)
            || !a.session_subjects.windows(2).all(|ids| ids[0] < ids[1])
        {
            return Err(Error::storage());
        }
        Ok(Self {
            owner: entry.recipient.clone(),
            conversation: entry.conversation_id.clone(),
            participant,
            epoch,
            admission: a,
        })
    }
    fn permits(&self, actor: &Actor, record: &RuntimeEndRecord) -> bool {
        let a = &self.admission;
        actor.permits("session.end")
            && self.owner == actor.identity_id
            && self.owner == record.owner
            && self.conversation == record.conversation
            && self.participant == record.participant
            && self.epoch == record.epoch
            && a.operation_id == record.operation
            && a.record_id == record.record
            && a.accepted_revision == record.accepted_revision
            && a.session_id == record.session
            && a.session_subjects
                .iter()
                .all(|id| actor.permits_recipient(id))
    }
}

pub(crate) struct Receipts {
    by_record: RwLock<HashMap<(String, u64), Receipt>>,
    available: AtomicU64,
}
type Key = (String, u64);
struct Pending {
    table: Arc<Receipts>,
    receipt: Option<(Key, Receipt)>,
}
impl Drop for Pending {
    fn drop(&mut self) {
        if self.receipt.is_some() {
            self.table.available.fetch_add(1, Ordering::Release);
        }
    }
}
impl Pending {
    fn publish(mut self) {
        if let Some((key, receipt)) = self.receipt.take() {
            let mut records = self
                .table
                .by_record
                .write()
                .unwrap_or_else(|e| e.into_inner());
            records.insert(key, receipt);
        }
    }
}

impl Receipts {
    pub(crate) fn restore(c: &Connection, limit: u64) -> Result<Arc<Self>> {
        let mut by_record = HashMap::new();
        let mut q=c.prepare("SELECT id,recipient,conversation_id,recipient_participant_id,recipient_epoch,resource_revision,data_json
            FROM journal WHERE kind='operation_accepted' AND operation_record_id IS NULL
            AND json_extract(data_json,'$.command_type')='session.end'
            AND json_extract(data_json,'$.runtime_operation')=1").map_err(|_|Error::storage())?;
        let mut rows = q.query([]).map_err(|_| Error::storage())?;
        while let Some(row) = rows.next().map_err(|_| Error::storage())? {
            let read = || -> rusqlite::Result<RuntimeJournalEntry> {
                Ok(RuntimeJournalEntry::operation(
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    "operation_accepted".into(),
                    row.get(6)?,
                    row.get(5)?,
                    Some((row.get(3)?, row.get(4)?)),
                ))
            };
            let entry = read().map_err(|_| Error::storage())?;
            let r = Receipt::decode(&entry, true)?;
            let key = (r.admission.record_id.clone(), r.admission.accepted_revision);
            if by_record.len() as u64 >= limit || by_record.insert(key, r).is_some() {
                return Err(Error::storage());
            }
        }
        Ok(Arc::new(Self {
            available: AtomicU64::new(limit - by_record.len() as u64),
            by_record: RwLock::new(by_record),
        }))
    }
    pub(crate) fn authorize(&self, actor: &Actor, record: &RuntimeEndRecord) -> Result<()> {
        if !self
            .by_record
            .read()
            .map_err(|_| Error::storage())?
            .get(&(record.record.clone(), record.accepted_revision))
            .is_some_and(|r| r.permits(actor, record))
        {
            return Err(Error::forbidden());
        }
        Ok(())
    }
    fn stage(self: &Arc<Self>, receipt: Receipt) -> connect_durable::Result<Pending> {
        let key = (
            receipt.admission.record_id.clone(),
            receipt.admission.accepted_revision,
        );
        self.available
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |n| n.checked_sub(1))
            .map_err(|_| connect_durable::Error::Busy)?;
        Ok(Pending {
            table: self.clone(),
            receipt: Some((key, receipt)),
        })
    }
}

impl Store {
    // Only end admission has a frozen Session audience. Other operation
    // types pay no additional decoding or lookup cost on append.
    pub fn append_runtime_end(
        &self,
        tx: &mut connect_durable::Tx<'_>,
        entry: RuntimeJournalEntry,
    ) -> connect_durable::Result<()> {
        use connect_durable::Error as Failure;
        let owner = self.require_runtime_owner().map_err(|_| Failure::Storage)?;
        let table = &owner
            .session_writer
            .get()
            .ok_or(Failure::Storage)?
            .end_receipts;
        let pending = table.stage(Receipt::decode(&entry, false).map_err(|_| Failure::Storage)?)?;
        tx.append_transition_journal(&[entry])?;
        tx.publish_end_audience(move || pending.publish())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn entry() -> RuntimeJournalEntry {
        RuntimeJournalEntry::operation("rt-record-3-0".into(),"owner".into(),"room".into(),
            "operation_accepted".into(),serde_json::json!({
              "command_type":"session.end","operation_id":"end","record_id":"record","session_id":"call",
              "accepted_revision":3,"session_subjects":["owner","peer"],"state":"accepted","code":null
            }).to_string(),3,Some(("pid".into(),7)))
    }

    #[test]
    fn end_audience_stays_private_until_commit_and_rollback_restores_the_permit() {
        let receipts = Arc::new(Receipts {
            by_record: Default::default(),
            available: AtomicU64::new(1),
        });
        let a = entry();
        let record = RuntimeEndRecord {
            record: "record".into(),
            operation: "end".into(),
            tenant: "tenant".into(),
            keys: (1, 2),
            participant: "pid".into(),
            epoch: 7,
            owner: "owner".into(),
            conversation: "room".into(),
            session: "call".into(),
            accepted_revision: 3,
            digest: [0; 32],
        };
        let mut actor = Actor {
            identity_id: "owner".into(),
            credential_id: "credential".into(),
            scope: crate::Scope {
                operations: vec!["session.end".into()],
                recipients: vec!["peer".into()],
            },
            expires_at: i64::MAX,
        };
        let stage = || receipts.stage(Receipt::decode(&a, false).unwrap());
        let pending = stage().unwrap();
        assert!(stage().is_err());
        assert!(receipts.authorize(&actor, &record).is_err());
        drop(pending);
        assert!(receipts.authorize(&actor, &record).is_err());
        stage().unwrap().publish();
        receipts.authorize(&actor, &record).unwrap();
        actor.scope.recipients.clear();
        assert!(receipts.authorize(&actor, &record).is_err());
        actor.scope = crate::Scope::operator();
        let mut crossed = record;
        crossed.epoch += 1;
        assert!(receipts.authorize(&actor, &crossed).is_err());
    }

    #[test]
    fn end_recovery_refuses_missing_duplicated_or_crossed_audiences() {
        let mut event = entry();
        assert!(Receipt::decode(&event, true).is_err());
        let mut data: serde_json::Value = serde_json::from_str(event.data_json()).unwrap();
        data["runtime_operation"] = true.into();
        event.data_json = data.to_string();
        assert!(Receipt::decode(&event, true).is_ok());
        assert!(Receipt::decode(&event, false).is_err());
        for ids in [
            vec![],
            vec!["peer"],
            vec!["owner", "owner"],
            vec!["peer", "owner"],
        ] {
            data["session_subjects"] = serde_json::json!(ids);
            event.data_json = data.to_string();
            assert!(Receipt::decode(&event, true).is_err());
        }
        data["session_subjects"] = serde_json::json!(["owner", "peer"]);
        event.data_json = data.to_string();
        event.membership = None;
        assert!(Receipt::decode(&event, true).is_err());
        event.membership = Some(("pid".into(), 7));
        event.resource_revision += 1;
        assert!(Receipt::decode(&event, true).is_err());
    }
}
