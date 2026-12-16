//! A sender can queue once and still observe independent outcomes for many
//! physical target generations. Reservations are private. Only a disposition
//! addresses the original sender, and recovery can only report uncertainty.
use super::*;
use connect_durable::session_journal::SUBJECT_NATIVE_DATA_WRITE;
use connect_protocol::native_data::{
    WriteDisposition as Disposition, WriteObservation, WriteProvenance as Provenance,
};
use std::collections::BTreeSet;

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Target {
    pub record: String,
    pub connection: String,
    pub core: String,
    pub participant: String,
    pub epoch: u64,
    pub generation: u64,
}

type Key = (String, String);

#[derive(Default)]
pub(super) struct Book {
    pub(super) by_message: HashMap<String, String>,
    slots: HashMap<Key, SignedWrite>,
    counts: HashMap<String, usize>,
    pending: BTreeSet<Key>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SignedWrite {
    write: Write,
    seal: [u8; 32],
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Write {
    record: String,
    attempt: String,
    runtime: String,
    tenant: i64,
    actor: i64,
    room: i64,
    epoch: u64,
    target: Target,
    at: i64,
    previous: Option<[u8; 32]>,
    result: Option<(Disposition, Provenance)>,
}

impl Write {
    fn key(&self) -> Key {
        (self.record.clone(), self.target.record.clone())
    }
    fn sign(&self, signer: &Seal) -> Result<[u8; 32]> {
        let mut mac = signer.clone();
        mac.update(&serde_json::to_vec(&("native_data_write/v1", self)).map_err(err)?);
        Ok(mac.finalize().into_bytes().into())
    }
    fn id(&self) -> Result<String> {
        let bytes = serde_json::to_vec(&self.key()).map_err(err)?;
        Ok(format!(
            "native_write_{}_{}",
            hex::encode(Sha256::digest(bytes)),
            if self.result.is_some() {
                "result"
            } else {
                "reservation"
            }
        ))
    }
    fn fact(&self, body: Vec<u8>) -> Result<Fact> {
        if self.record.is_empty()
            || self.attempt.is_empty()
            || self.target.record.is_empty()
            || self.target.connection.is_empty()
            || self.target.core.is_empty()
            || self.target.epoch == 0
            || self.target.generation == 0
            || self.epoch == 0
            || self.at <= 0
            || self.runtime.is_empty()
            || self.tenant <= 0
            || self.actor <= 0
            || self.room <= 0
            || !matches!(
                (self.previous, self.result),
                (None, None)
                    | (
                        None,
                        Some((Disposition::NotStarted, Provenance::LocalWriter))
                    )
                    | (Some(_), Some((_, Provenance::LocalWriter)))
                    | (
                        Some(_),
                        Some((Disposition::SubmissionUnknown, Provenance::RuntimeRecovery))
                    )
            )
        {
            return Err(Error::storage());
        }
        Ok(Fact {
            tenant_k: self.tenant,
            actor_k: self.actor,
            conversation_k: Some(self.room),
            session_k: None,
            subject_kind: SUBJECT_NATIVE_DATA_WRITE,
            subject_k: connect_durable::movement_ledger::session_address(
                self.tenant,
                self.actor,
                &self.record,
            ),
            revision: Some(if self.previous.is_some() { 2 } else { 1 }),
            occurred_ms: self.at.checked_mul(1000).ok_or_else(Error::storage)?,
            phase: Phase::Immediate {
                mutation_id: self.id()?,
                digest: Sha256::digest(&body).into(),
            },
            body,
            deliveries: if self.result.is_none() {
                Vec::new()
            } else {
                vec![Delivery {
                    recipient_k: self.actor,
                    membership_epoch: Some(self.epoch.try_into().map_err(err)?),
                    projection: 1,
                }]
            },
        })
    }
}

fn decode_write(entry: &Entry) -> Result<SignedWrite> {
    let signed: SignedWrite = serde_json::from_slice(&entry.fact.body).map_err(err)?;
    if signed.write.fact(entry.fact.body.clone())? != entry.fact {
        return Err(Error::storage());
    }
    Ok(signed)
}
impl Store {
    pub fn check_native_data_write(entry: &Entry) -> Result<()> {
        decode_write(entry).map(drop)
    }
}

impl Book {
    pub(super) fn held(&self) -> u64 {
        self.pending.len() as u64
    }
    fn check(&self, cmd: &Command, w: &Write) -> Result<()> {
        let prior = self.slots.get(&w.key());
        let data = cmd.base.data().ok_or_else(Error::forbidden)?;
        let started = cmd.dispatch.as_ref().ok_or_else(Error::forbidden)?;
        if cmd.record.record_id != w.record
            || cmd.scope != (w.tenant, w.actor, w.room)
            || started.attempt != w.attempt
            || started.runtime != w.runtime
            || cmd.base.epoch != w.epoch
            || prior.map(|p| p.seal) != w.previous
            || prior.is_some_and(|p| p.write.result.is_some() || p.write.target != w.target)
            || !data.members.iter().any(|m| {
                m.participant_id == w.target.participant && m.membership_epoch == w.target.epoch
            })
            || (w.result.is_none()
                && (cmd.record.cancel_requested
                    || w.at >= cmd.base.expires
                    || !matches!(
                        cmd.record.state,
                        OperationState::Preparing | OperationState::Completed
                    )))
        {
            return Err(Error::forbidden());
        }
        if prior.is_none() && self.counts.get(&w.record).copied().unwrap_or(0) >= 512 {
            return Err(Error::new(
                "capacity-exceeded",
                "Native data writer journal capacity exhausted",
            ));
        }
        Ok(())
    }
    fn apply(&mut self, signed: SignedWrite) {
        let key = signed.write.key();
        if signed.write.previous.is_none() {
            *self.counts.entry(key.0.clone()).or_default() += 1;
        }
        if signed.write.result.is_some() {
            self.pending.remove(&key);
        } else {
            self.pending.insert(key.clone());
        }
        self.slots.insert(key, signed);
    }
}

impl Index {
    pub(crate) fn replay_write(&mut self, entry: &Entry) -> Result<()> {
        let signed = decode_write(entry)?;
        if signed.seal != signed.write.sign(&self.signer)? {
            return Err(Error::storage());
        }
        let state = self.entries.get_mut().map_err(err)?;
        let cmd = state
            .records
            .get(&signed.write.record)
            .ok_or_else(Error::storage)?;
        state.writes.check(cmd, &signed.write)?;
        state.writes.apply(signed);
        Ok(())
    }
}

fn commit(
    store: &Store,
    tx: rusqlite::Transaction<'_>,
    owner: &InstallationOwnership,
    index: &Index,
    write: Write,
    current: impl FnOnce() -> bool,
) -> Result<()> {
    let writer = owner
        .session_writer
        .get()
        .and_then(|w| w.durable.upgrade())
        .ok_or_else(Error::storage)?;
    let signed = SignedWrite {
        seal: write.sign(&index.signer)?,
        write,
    };
    let w = &signed.write;
    let fact = w.fact(serde_json::to_vec(&signed).map_err(err)?)?;
    let tx = MovementTransaction::new(tx);
    let promises = owner.facts().session_budget().transfer_native(
        (u64::from(w.previous.is_some()), 0),
        (u64::from(w.result.is_none()), 0),
    )?;
    if w.result.is_none() && !crate::tasks::budget::journal(&tx, store.limits.journal_events, 0)? {
        return Err(Error::new(
            "capacity-exceeded",
            "Native data writer journal capacity exhausted",
        ));
    }
    let debit = store.reserve_journal_deliveries(&tx, fact.deliveries.len())?;
    writer.append_application(&tx, &fact).map_err(err)?;
    let mut state = index.entries.write().map_err(err)?;
    let cmd = state.records.get(&w.record).ok_or_else(Error::storage)?;
    state.writes.check(cmd, w)?;
    if !owner.current() || !current() || (w.result.is_none() && crate::now() >= cmd.base.expires) {
        return Err(Error::forbidden());
    }
    tx.commit().map_err(err)?;
    debit.committed();
    promises.committed();
    state.writes.apply(signed);
    Ok(())
}

pub(crate) fn publication(
    c: &Connection,
    store: &Store,
    actor: &Actor,
    wire: &connect_protocol::native_streams::Intent,
    message: &str,
    source: &crate::NativeStreamProjection,
) -> Result<Option<i64>> {
    Ok(read(c,|state|{
        let cmd=state.records.get(state.writes.by_message.get(message)?)?;
        let a=&cmd.base;
        let dispatch=cmd.dispatch.as_ref()?;
        (a.issuer==actor.identity_id && a.operation==wire.operation_id && a.session==wire.session_id
            && a.conversation==wire.conversation_id && a.connection==wire.connection_id
            && a.generation==source.connection.connection.generation
            && a.data()?.revision==source.stream_revision
            && matches!(&a.source,Source::Stream{parent,core,..} if parent==&source.parent_record_id && core==&source.connection.runtime_connection_id)
            && dispatch.runtime==store.runtime_epoch()
            && matches!(cmd.record.effects.first().map(|e|e.state),Some(EffectState::Submitting|EffectState::Confirmed|EffectState::Unknown))
            && matches!(cmd.record.state,OperationState::Preparing|OperationState::Committing|OperationState::Completed|OperationState::Unknown)
            && !cmd.record.cancel_requested && a.expires>crate::now()).then_some(a.expires)
    })?.flatten())
}

pub(crate) fn observe(
    store: &Store,
    tx: rusqlite::Transaction<'_>,
    owner: &InstallationOwnership,
    target: Target,
    conversation: &str,
    session: &str,
    operation: &str,
    message: &str,
    source: &str,
    disposition: Option<Disposition>,
    current: impl FnOnce() -> bool,
) -> Result<()> {
    let index = commands(owner).ok_or_else(Error::storage)?;
    let write =
        {
            let state = index.entries.read().map_err(err)?;
            let record = state
                .writes
                .by_message
                .get(message)
                .ok_or_else(Error::forbidden)?;
            let cmd = state.records.get(record).ok_or_else(Error::storage)?;
            let a = &cmd.base;
            let data = a.data().ok_or_else(Error::forbidden)?;
            let started = cmd.dispatch.as_ref().ok_or_else(Error::forbidden)?;
            if a.operation != operation
                || a.session != session
                || a.conversation != conversation
                || data.message != message
                || !matches!(&a.source,Source::Stream{core,..} if core==source)
                || started.runtime != store.runtime_epoch()
                || !matches!(
                    cmd.record.state,
                    OperationState::Preparing | OperationState::Completed | OperationState::Unknown
                )
                || !matches!(
                    cmd.record.effects.first().map(|e| e.state),
                    Some(EffectState::Submitting | EffectState::Confirmed | EffectState::Unknown)
                )
            {
                return Err(Error::forbidden());
            }
            if !data.members.iter().any(|m| {
                m.participant_id == target.participant && m.membership_epoch == target.epoch
            }) {
                return if disposition == Some(Disposition::NotStarted) && owner.current() {
                    Ok(())
                } else {
                    Err(Error::forbidden())
                };
            }
            let prior = state
                .writes
                .slots
                .get(&(record.clone(), target.record.clone()));
            if let Some(previous) = prior {
                if previous.write.target != target {
                    return Err(Error::forbidden());
                }
                if let Some((outcome, _)) = previous.write.result {
                    return if disposition == Some(outcome) && owner.current() {
                        Ok(())
                    } else if disposition.is_some() {
                        Err(conflict())
                    } else {
                        Err(Error::forbidden())
                    };
                }
                if disposition.is_none() {
                    return if !cmd.record.cancel_requested
                        && crate::now() < a.expires
                        && cmd.record.state != OperationState::Unknown
                        && owner.current()
                        && current()
                    {
                        Ok(())
                    } else {
                        Err(Error::forbidden())
                    };
                }
            } else if disposition.is_some_and(|d| d != Disposition::NotStarted) {
                return Err(Error::forbidden());
            }
            Write {
                record: record.clone(),
                attempt: started.attempt.clone(),
                runtime: started.runtime.clone(),
                epoch: a.epoch,
                tenant: cmd.scope.0,
                actor: cmd.scope.1,
                room: cmd.scope.2,
                target,
                at: crate::now(),
                previous: prior.map(|p| p.seal),
                result: disposition.map(|d| (d, Provenance::LocalWriter)),
            }
        };
    commit(store, tx, owner, index, write, current)
}

pub(crate) fn recover(store: &Store, owner: &InstallationOwnership, limit: u32) -> Result<u32> {
    let index = commands(owner).ok_or_else(Error::storage)?;
    let pending = {
        let state = index.entries.read().map_err(err)?;
        state
            .writes
            .pending
            .iter()
            .filter_map(|key| state.writes.slots.get(key))
            .filter(|s| s.write.runtime != store.runtime_epoch())
            .take(limit as usize)
            .map(|s| Write {
                previous: Some(s.seal),
                result: Some((Disposition::SubmissionUnknown, Provenance::RuntimeRecovery)),
                at: crate::now(),
                ..s.write.clone()
            })
            .collect::<Vec<_>>()
    };
    let count = pending.len();
    for write in pending {
        let mut c = store.connection()?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(err)?;
        commit(store, tx, owner, index, write, || true)?;
    }
    Ok(count as u32)
}

pub(crate) fn event(
    c: &Connection,
    actor: &Actor,
    member: &connect_protocol::membership::MemberView,
    body: &[u8],
) -> Result<Option<connect_protocol::events::JournalEvent>> {
    use connect_protocol::events::{EventSource, JournalData, JournalEvent};
    let signed: SignedWrite = serde_json::from_slice(body).map_err(err)?;
    let w = &signed.write;
    let (disposition, provenance) = w.result.ok_or_else(Error::storage)?;
    let owner = crate::authority_facts::active_owner(c).ok_or_else(Error::storage)?;
    let index = commands(&owner).ok_or_else(Error::storage)?;
    let cmd = {
        let state = index.entries.read().map_err(err)?;
        if state.writes.slots.get(&w.key()).map(|s| s.seal) != Some(signed.seal)
            || signed.seal != w.sign(&index.signer)?
        {
            return Err(Error::storage());
        }
        state
            .records
            .get(&w.record)
            .cloned()
            .ok_or_else(Error::storage)?
    };
    let a = &cmd.base;
    if !actor.permits("operation.get")
        || !actor.permits("history")
        || !member.active
        || !actor.permits("send")
        || a.issuer != actor.identity_id
        || a.issuer != member.identity_id
        || member.conversation_id != a.conversation
        || member.participant_id != a.participant
        || member.membership_epoch != w.epoch
    {
        return Ok(None);
    }
    let record = match crate::transitions::snapshot_record(c, actor, &w.record) {
        Ok(value) => value,
        Err(e) if matches!(e.code.as_str(), "forbidden" | "gone") => return Ok(None),
        Err(e) => return Err(e),
    };
    let value = WriteObservation {
        message_id: a.data().ok_or_else(Error::storage)?.message.clone(),
        source_connection_id: a.connection.clone(),
        target_connection_id: w.target.connection.clone(),
        participant_id: w.target.participant.clone(),
        membership_epoch: w.target.epoch,
        generation: w.target.generation,
        disposition,
        provenance,
        observed_at: w.at,
    };
    Ok(Some(JournalEvent {
        event_id: w.id()?,
        cursor: String::new(),
        conversation_id: a.conversation.clone(),
        session_id: record.session_id,
        connection_id: Some(w.target.connection.clone()),
        participant_id: Some(w.target.participant.clone()),
        operation_id: Some(record.operation_id),
        kind: "native_data_write".into(),
        revision: 1,
        source: EventSource {
            kind: if provenance == Provenance::LocalWriter {
                "connect-native-writer"
            } else {
                "connect-native-recovery"
            }
            .into(),
            correlation_id: w.target.connection.clone(),
        },
        observed_at: w.at,
        audience: vec![connect_protocol::messages::MessageRecipient {
            participant_id: a.participant.clone(),
            membership_epoch: a.epoch,
        }],
        data: JournalData::NativeDataWrite(value),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    fn signed(index: &Index, write: Write, seq: i64) -> Entry {
        let s = SignedWrite {
            seal: write.sign(&index.signer).unwrap(),
            write,
        };
        Entry {
            seq,
            fact: s.write.fact(serde_json::to_vec(&s).unwrap()).unwrap(),
        }
    }
    #[test]
    fn target_observation_recovery_requires_a_reservation_and_cannot_infer_success() {
        use super::super::tests::{begin, data_admission, fresh, replay, step};
        let mut index = fresh();
        replay(&mut index, data_admission());
        let dispatch = step(&index, begin(), None);
        replay(&mut index, dispatch);
        let reservation = Write {
            record: "native-root".into(),
            attempt: "attempt".into(),
            runtime: "runtime".into(),
            tenant: 1,
            actor: 2,
            room: 3,
            epoch: 4,
            target: Target {
                record: "listener-offer".into(),
                connection: "listener".into(),
                core: "listener-core".into(),
                participant: "recipient".into(),
                epoch: 8,
                generation: 1,
            },
            at: 102,
            previous: None,
            result: None,
        };
        let mut stale = reservation.clone();
        stale.target.epoch = 9;
        let stale = signed(&index, stale, 3);
        assert!(index.replay_write(&stale).is_err());
        let prepare = signed(&index, reservation.clone(), 3);
        assert!(prepare.fact.deliveries.is_empty());
        let mut recovery = Write {
            at: 105,
            previous: Some(reservation.sign(&index.signer).unwrap()),
            result: Some((Disposition::SubmissionUnknown, Provenance::RuntimeRecovery)),
            ..reservation
        };
        let unknown = signed(&index, recovery.clone(), 4);
        assert!(index.replay_write(&unknown).is_err());
        index.replay_write(&prepare).unwrap();
        assert_eq!(index.entries.read().unwrap().writes.held(), 1);
        let mut crossed = recovery.clone();
        crossed.target.generation += 1;
        let crossed = signed(&index, crossed, 4);
        assert!(index.replay_write(&crossed).is_err());
        recovery.result = Some((Disposition::LocalWritten, Provenance::RuntimeRecovery));
        assert!(recovery.fact(vec![]).is_err());
        index.replay_write(&unknown).unwrap();
        assert_eq!(index.entries.read().unwrap().writes.held(), 0);
        assert_eq!(unknown.fact.deliveries.len(), 1);
        assert_eq!(unknown.fact.deliveries[0].recipient_k, 2);
        assert!(index.replay_write(&unknown).is_err());
        recovery.result = Some((Disposition::LocalWritten, Provenance::LocalWriter));
        let late = signed(&index, recovery, 5);
        assert!(index.replay_write(&late).is_err());
    }
}
