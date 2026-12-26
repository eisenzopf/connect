//! Publication, replay and admission share one immutable terminal decision.
//! The original lease remains historical. It cannot be recovered, fenced,
//! edited or spent a second time after this record has been published.
use super::*;
use crate::{InstallationOwnership, OperationStateChange};
use connect_protocol::transitions::OperationRecord;
use rusqlite::{functions::FunctionFlags, Connection};
use std::sync::{RwLockWriteGuard, Weak};

#[derive(Default)]
pub(super) struct Index(OnceLock<Published>);

type Records = HashMap<String, Arc<Decision>>;
type Retired = HashMap<String, HashSet<u64>>;

struct Published {
    records: RwLock<Records>,
    // Packet authorization must never wait for a different session's COMMIT.
    // This lock only covers insertion of confirmed generations after COMMIT.
    retired: RwLock<Retired>,
}

fn retire(retired: &mut Retired, decision: &Decision) {
    for (connection, generation) in &decision.progress.retirements {
        retired
            .entry(connection.clone())
            .or_default()
            .insert(*generation);
    }
}

/// The exact outgoing attachment loses authority at publication. Later
/// generations and the retained partner keep independent authority.
pub(crate) fn withdrawn(
    owner: &InstallationOwnership,
    connection: &str,
    generation: u64,
) -> Result<bool> {
    let rows = index(owner)?
        .retired
        .read()
        .map_err(|_| Error::forbidden())?;
    Ok(rows
        .get(connection)
        .is_some_and(|set| set.contains(&generation)))
}

pub(crate) struct Decision {
    progress: Progress,
    at: i64,
    result: Option<String>,
}

impl Decision {
    pub(crate) fn admitted_first(&self, session: &str, id: &str) -> bool {
        self.progress.command == "session.handoff"
            && self.progress.session == session
            && self.progress.state == OperationState::Completed
            && self
                .progress
                .result
                .as_ref()
                .is_some_and(|result| result["admitted_connection_ids"][0] == id)
    }

    pub(crate) fn has_result(&self) -> bool {
        self.result.is_some()
    }

    #[cfg(test)]
    pub(crate) fn recorded_for_test(&self) -> (OperationState, serde_json::Value) {
        let result = self.progress.result.clone().unwrap_or_default();
        (self.progress.state, result)
    }

    fn decode(body: &[u8], ms: i64) -> Result<Self> {
        let progress: Progress = serde_json::from_slice(body).map_err(|_| Error::storage())?;
        if let Some((cause, prior)) = &progress.cancelled_by {
            if progress.command != "session.consult"
                || progress.state != OperationState::Cancelled
                || progress.preparing
                || progress.result.is_some()
                || !progress.retirements.is_empty()
                || !matches!(
                    prior,
                    OperationState::Preparing
                        | OperationState::Unknown
                        | OperationState::Interrupted
                )
                || progress.previous.checked_add(1) != Some(progress.revision)
                || progress.revision >= 9_007_199_254_740_991
                || cause.is_empty()
                || cause == &progress.record
                || progress.epoch == 0
                || ms < 0
            {
                return Err(Error::storage());
            }
            return Ok(Self {
                progress,
                result: None,
                at: ms.div_euclid(1000),
            });
        }
        let outcome = progress.result.as_ref().ok_or_else(Error::storage)?;
        if ms < 0
            || !outcome.is_object()
            || progress.epoch == 0
            || progress.state != OperationState::Completed
            || !matches!(
                progress.command.as_str(),
                "session.consult" | "session.handoff" | "session.consult.return"
            )
            || progress
                .previous
                .checked_add(if progress.preparing { 2 } else { 1 })
                != Some(progress.revision)
            || progress.revision >= 9_007_199_254_740_991
        {
            return Err(Error::storage());
        }
        if progress.command == "session.handoff" {
            let ids = outcome["retired_connection_ids"]
                .as_array()
                .ok_or_else(Error::storage)?;
            let mut distinct = HashSet::new();
            if ids.len() != progress.retirements.len()
                || progress
                    .retirements
                    .iter()
                    .zip(ids)
                    .any(|((id, generation), expected)| {
                        id.is_empty()
                            || *generation == 0
                            || !distinct.insert(id)
                            || expected.as_str() != Some(id.as_str())
                    })
            {
                return Err(Error::storage());
            }
        } else if !progress.retirements.is_empty() {
            return Err(Error::storage());
        }
        let result = crate::provisioning::canonical_json(outcome)?;
        Ok(Self {
            progress,
            result: Some(result),
            at: ms.div_euclid(1000),
        })
    }

    fn prior(&self) -> OperationState {
        if let Some((_, state)) = &self.progress.cancelled_by {
            *state
        } else if self.progress.preparing {
            OperationState::Preparing
        } else {
            OperationState::Unknown
        }
    }

    fn cancels_parent_of(&self, returned: &Self) -> bool {
        let p = &returned.progress;
        self.progress
            .cancelled_by
            .as_ref()
            .is_some_and(|(id, _)| id == &p.record)
            && p.command == "session.consult.return"
            && p.state == OperationState::Completed
            && p.conversation == self.progress.conversation
            && p.session == self.progress.session
            && self.at == returned.at
            && p.result
                .as_ref()
                .and_then(|v| v["consultation_record_id"].as_str())
                == Some(self.progress.record.as_str())
    }

    pub(crate) fn apply(&self, r: &mut OperationRecord, owner: &str, digest: &str) -> Result<()> {
        let p = &self.progress;
        if p.record != r.record_id
            || p.operation != r.operation_id
            || p.command != r.command_type
            || r.conversation_id.as_ref() != Some(&p.conversation)
            || r.session_id.as_ref() != Some(&p.session)
            || p.issuer != owner
            || p.original_digest != digest
            || p.previous != r.revision
            || r.state != self.prior()
        {
            return Err(Error::storage());
        }
        r.state = p.state;
        r.revision = p.revision;
        r.result = p.result.clone();
        r.updated_at = self.at;
        Ok(())
    }

    pub(crate) fn events(&self, r: &mut OperationRecord) {
        for state in [OperationState::Committing, self.progress.state] {
            if state == OperationState::Committing && !self.progress.preparing {
                continue;
            }
            if r.causal_event_ids.len() < 100 {
                r.causal_event_ids.push(progress_name(&r.record_id, state));
            } else {
                r.events_omitted += 1;
            }
        }
    }
}

fn index(owner: &InstallationOwnership) -> Result<&Published> {
    owner.memberships.2 .1 .0.get().ok_or_else(Error::storage)
}

pub(crate) fn settled(c: &Connection, record: &str) -> Result<Option<Arc<Decision>>> {
    let Some(owner) = crate::authority_facts::active_owner(c) else {
        return Ok(None);
    };
    if !owner.current() {
        return Err(Error::forbidden());
    }
    let rows = index(&owner)?
        .records
        .read()
        .map_err(|_| Error::storage())?;
    Ok(rows.get(record).cloned())
}

/// Whether the Session owner recorded this operation as completed.
pub(super) fn completed(owner: &InstallationOwnership, record: &str) -> Result<bool> {
    let rows = index(owner)?.records.read().map_err(|_| Error::storage())?;
    Ok(rows
        .get(record)
        .is_some_and(|d| d.progress.state == OperationState::Completed))
}

/// Before worker recovery, establish exactly which historical leases have
/// a terminal receipt. The service also replays the complete Session group
/// under its YAML model before allowing any Session control or delivery.
pub(crate) fn restore(c: &Connection, owner: &InstallationOwnership) -> Result<()> {
    // Includes private executions in the same receiver revision order.
    super::attempts::restore(c, owner)?;
    let slot = &owner.memberships.2 .1 .0;
    if slot.get().is_some() {
        return Ok(());
    }
    let exists: bool = c.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='durable_journal_facts')",
        [], |r| r.get(0),
    ).map_err(|_| Error::storage())?;
    let mut closed = Records::new();
    let mut retired = Retired::new();
    if exists {
        let mut stmt = c.prepare(
            "SELECT f.body,f.occurred_ms,f.digest,f.mutation_id,f.revision,
                    o.digest,o.revision+connect_attempt_steps_v1(o.record_id)+COALESCE(connect_private_execution_v1(o.record_id,'steps'),0),o.command_type,o.operation_id,o.session_id,o.conversation_id,
                    o.owner_id,CASE WHEN o.state='accepted' AND connect_attempt_steps_v1(o.record_id)>0
                                    THEN 'preparing' ELSE o.state END,m.participant_id,m.membership_epoch,
                    root.subject_kind,root.tenant_k=f.tenant_k
                        AND (root.actor_k=f.actor_k OR json_extract(CAST(f.body AS TEXT),'$.state')='cancelled')
                        AND root.conversation_k=f.conversation_k AND root.session_k=f.session_k
                        AND root.occurred_ms=f.occurred_ms,
                    f.seq,
                    EXISTS(SELECT 1 FROM durable_journal_deliveries d WHERE d.seq=f.seq
                         AND d.recipient_k=f.actor_k AND d.membership_epoch=m.membership_epoch AND d.projection=1),
                    CASE WHEN root.subject_kind=17 THEN json_extract(CAST(root.body AS TEXT),'$.record') END,
                    EXISTS(SELECT 1 FROM issued_native_returns r
                        WHERE r.operation_record_id=json_extract(CAST(f.body AS TEXT),'$.cancelled_by[0]')
                        AND r.consultation_record_id=o.record_id),
                    f.tenant_k,f.actor_k
             FROM durable_journal_facts f
             LEFT JOIN handoff_operations o ON o.record_id=json_extract(CAST(f.body AS TEXT),'$.record')
             LEFT JOIN handoff_members m ON m.operation_record_id=o.record_id AND m.identity_id=o.owner_id
             LEFT JOIN durable_journal_facts root ON root.seq=f.seq-
                CASE json_extract(CAST(f.body AS TEXT),'$.preparing') WHEN 1 THEN 2 ELSE 1 END
             WHERE f.subject_kind=?1 AND json_extract(CAST(f.body AS TEXT),'$.state') IN ('completed','cancelled')
             ORDER BY f.seq"
        ).map_err(|_| Error::storage())?;
        let mut rows = stmt
            .query([SUBJECT_TOPOLOGY_PROGRESS])
            .map_err(|_| Error::storage())?;
        let mut people = crate::identity::History::default();
        while let Some(r) = rows.next().map_err(|_| Error::storage())? {
            let body: Vec<u8> = r.get(0).map_err(|_| Error::storage())?;
            let decision = Decision::decode(&body, r.get(1).map_err(|_| Error::storage())?)?;
            let p = &decision.progress;
            // Identities issued by the mounted owner have no SQL parent here.
            // Their principal comes from the signed issuance before this fact.
            let seq = r.get(17).map_err(|_| Error::storage())?;
            let keys = people.before(c, seq)?.identities.get(&p.issuer)?.keys;
            let exact = || -> rusqlite::Result<bool> {
                Ok(r.get::<_, Vec<u8>>(2)? == Sha256::digest(&body).to_vec()
                    && r.get::<_, String>(3)? == progress_name(&p.record, p.state)
                    && r.get::<_, u64>(4)? == p.revision
                    && r.get::<_, String>(5)? == p.original_digest
                    && r.get::<_, u64>(6)? == p.previous
                    && r.get::<_, String>(7)? == p.command
                    && r.get::<_, String>(8)? == p.operation
                    && r.get::<_, String>(9)? == p.session
                    && r.get::<_, String>(10)? == p.conversation
                    && r.get::<_, String>(11)? == p.issuer
                    && r.get::<_, String>(12)? == decision.prior().as_str()
                    && r.get::<_, String>(13)? == p.participant
                    && r.get::<_, u64>(14)? == p.epoch
                    && r.get::<_, bool>(16)?
                    && keys == Some((r.get(21)?, r.get(22)?))
                    && r.get::<_, bool>(18)?
                    && match &p.cancelled_by {
                        None => r.get::<_, i64>(15)? == 7,
                        Some((returned, _)) => {
                            r.get::<_, i64>(15)? == SUBJECT_TOPOLOGY_PROGRESS
                                && r.get::<_, String>(19)? == *returned
                                && r.get::<_, bool>(20)?
                                && closed
                                    .get(returned)
                                    .is_some_and(|done| decision.cancels_parent_of(done))
                        }
                    })
            };
            if !exact().map_err(|_| Error::storage())? || closed.contains_key(&p.record) {
                return Err(Error::storage());
            }
            retire(&mut retired, &decision);
            closed.insert(p.record.clone(), Arc::new(decision));
        }
    }
    for id in closed.keys() {
        super::attempts::control::completed(owner, id);
    }
    let released = closed.len() as u64;
    if slot
        .set(Published {
            records: RwLock::new(closed),
            retired: RwLock::new(retired),
        })
        .is_ok()
    {
        owner.facts().session_budget().restore_finished(released);
    }
    Ok(())
}

pub(super) struct Pending {
    owner: Arc<InstallationOwnership>,
    pub(super) decision: Arc<Decision>,
    parent: Option<Arc<Decision>>,
}
impl Pending {
    pub(super) fn new(
        store: &Store,
        owner: Arc<InstallationOwnership>,
        record: &OperationRecord,
        fact: &Fact,
        cancellation: Option<&Fact>,
    ) -> Result<Self> {
        let decision = Arc::new(Decision::decode(&fact.body, fact.occurred_ms)?);
        let p = &decision.progress;
        if p.record != record.record_id || p.previous != record.revision {
            return Err(Error::storage());
        }
        if !p.retirements.is_empty() {
            store
                .authority_writer_boundary
                .stage_departure(&p.session, &p.retirements)?;
        }
        let parent = cancellation
            .map(|f| Decision::decode(&f.body, f.occurred_ms).map(Arc::new))
            .transpose()?;
        if let Some(original) = &parent {
            if !original.cancels_parent_of(&decision) {
                return Err(Error::storage());
            }
            Self::stage_notice(store, &original.progress)?;
        }
        Self::stage_notice(store, p)?;
        Ok(Self {
            owner,
            decision,
            parent,
        })
    }

    pub(super) fn released(&self) -> u64 {
        1 + u64::from(self.parent.is_some())
    }

    fn stage_notice(store: &Store, p: &Progress) -> Result<()> {
        store
            .authority_writer_boundary
            .movement_notice(OperationStateChange {
                owner_id: p.issuer.clone(),
                operation_id: p.operation.clone(),
                record_id: p.record.clone(),
                state: p.state.as_str().into(),
                revision: p.revision,
                conversation_id: Some(p.conversation.clone()),
                session_id: Some(p.session.clone()),
                progress: true,
            })
    }

    pub(super) fn lock(&self) -> Result<Publishing<'_>> {
        let published = index(&self.owner)?;
        let map = published.records.write().map_err(|_| Error::storage())?;
        if !self.owner.current()
            || map.contains_key(&self.decision.progress.record)
            || self
                .parent
                .as_ref()
                .is_some_and(|p| map.contains_key(&p.progress.record))
        {
            return Err(Error::forbidden());
        }
        Ok(Publishing {
            pending: self,
            map,
            retired: &published.retired,
        })
    }
}

pub(super) struct Publishing<'a> {
    pending: &'a Pending,
    map: RwLockWriteGuard<'a, Records>,
    retired: &'a RwLock<Retired>,
}
impl Publishing<'_> {
    pub(super) fn publish(mut self) {
        let d = &self.pending.decision;
        if !d.progress.retirements.is_empty() {
            retire(
                &mut self.retired.write().unwrap_or_else(|p| p.into_inner()),
                d,
            );
        }
        if let Some(p) = &self.pending.parent {
            super::attempts::control::completed(&self.pending.owner, &p.progress.record);
            self.map.insert(p.progress.record.clone(), p.clone());
            self.pending.owner.facts().session_budget().finish_one();
        }
        super::attempts::control::completed(&self.pending.owner, &d.progress.record);
        self.map.insert(d.progress.record.clone(), d.clone());
        self.pending.owner.facts().session_budget().finish_one();
    }
}

fn unavailable() -> rusqlite::Error {
    rusqlite::Error::UserFunctionError(Box::new(std::io::Error::other(
        "movement owner unavailable",
    )))
}

/// Existing physical resource predicates need the committed disposition
/// of an original, never the historical worker's stale lease.
pub(crate) fn register(c: &Connection, owner: &Weak<InstallationOwnership>) -> Result<()> {
    crate::transitions::private_execution::register(c, owner)?;
    super::attempts::register(c, owner)?;
    for name in [
        "connect_topology_at_v1",
        "connect_topology_result_v1",
        "connect_topology_state_v1",
    ] {
        let owner = owner.clone();
        c.create_scalar_function(name, 1, FunctionFlags::SQLITE_UTF8, move |ctx| {
            use rusqlite::types::Value;
            let Some(id) = ctx.get::<Option<String>>(0)? else {
                return Ok(Value::Null);
            };
            let Some(owner) = owner.upgrade() else {
                return Ok(Value::Null);
            };
            let rows = index(&owner)
                .map_err(|_| unavailable())?
                .records
                .read()
                .map_err(|_| unavailable())?;
            Ok(match rows.get(&id) {
                None => Value::Null,
                Some(d) if name == "connect_topology_at_v1" => Value::Integer(d.at),
                Some(d) if name == "connect_topology_state_v1" => {
                    Value::Text(d.progress.state.as_str().into())
                }
                Some(d) => d.result.clone().map_or(Value::Null, Value::Text),
            })
        })
        .map_err(|_| Error::storage())?;
    }
    Ok(())
}

pub(crate) fn install(db: &Connection) -> Result<()> {
    crate::transitions::private_execution::install(db)?;
    super::attempts::install(db)?;
    db.execute_batch(
        "CREATE TEMP VIEW confirmed_private_lifetimes AS
            SELECT n.operation_record_id,n.runtime_epoch,n.selection_json,l.audience_json,
                connect_topology_at_v1(n.operation_record_id) AS established_at,
                (SELECT o.updated_at FROM issued_native_returns r
                 JOIN private_execution_operations o ON o.record_id=r.operation_record_id
                 JOIN issued_consultation_effects e ON e.id=r.effect_id AND e.state='confirmed'
                 WHERE r.consultation_record_id=n.operation_record_id
                   AND r.applied_json IS NOT NULL LIMIT 1) AS restored_at
            FROM issued_native_consultations n
            JOIN consultation_candidate_bindings l ON l.operation_record_id=n.operation_record_id
            WHERE connect_topology_state_v1(n.operation_record_id)='completed'",
    )
    .map_err(|_| Error::storage())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn snapshot(preparing: bool) -> (Progress, OperationRecord) {
        let progress = Progress {
            record: "record".into(),
            operation: "original".into(),
            command: "session.handoff".into(),
            session: "s".into(),
            conversation: "room".into(),
            issuer: "issuer".into(),
            participant: "participant".into(),
            epoch: 2,
            state: OperationState::Completed,
            cancelled_by: None,
            retirements: vec![("outgoing".into(), 7)],
            original_digest: "digest".into(),
            previous: 8,
            preparing,
            result: Some(serde_json::json!({"retired_connection_ids": ["outgoing"]})),
            revision: if preparing { 10 } else { 9 },
        };
        let row = OperationRecord {
            operation_id: progress.operation.clone(),
            record_id: progress.record.clone(),
            command_type: progress.command.clone(),
            conversation_id: Some(progress.conversation.clone()),
            session_id: Some(progress.session.clone()),
            connection_id: None,
            expected_revision: Some(2),
            subscription_record_id: None,
            state: if preparing {
                OperationState::Preparing
            } else {
                OperationState::Unknown
            },
            revision: progress.previous,
            expires_at: None,
            created_at: 1,
            updated_at: 2,
            cancel_requested: false,
            result: None,
            problem: None,
            effects: vec![],
            causal_event_ids: vec![],
            events_omitted: 0,
        };
        (progress, row)
    }

    fn decode(p: &Progress) -> Result<Decision> {
        Decision::decode(&serde_jcs::to_vec(p).unwrap(), 5000)
    }

    #[test]
    fn private_predecessor_requires_the_first_admitted_connection_in_this_session() {
        let (mut progress, _) = snapshot(true);
        assert!(!decode(&progress).unwrap().admitted_first("s", "incoming"));
        progress.result.as_mut().unwrap()["admitted_connection_ids"] =
            serde_json::json!(["incoming", "other"]);
        let decision = decode(&progress).unwrap();
        assert!(decision.admitted_first("s", "incoming"));
        assert!(!decision.admitted_first("another", "incoming"));
        assert!(!decision.admitted_first("s", "other"));
    }

    #[test]
    fn published_outcome_requires_the_original_issuer_digest_revision_and_state() {
        for preparing in [false, true] {
            let (p, mut r) = snapshot(preparing);
            let d = decode(&p).unwrap();
            assert!(d.apply(&mut r, "other", "digest").is_err());
            assert!(d.apply(&mut r, "issuer", "other").is_err());
            let mut drift = r.clone();
            drift.revision += 1;
            assert!(d.apply(&mut drift, "issuer", "digest").is_err());
            let mut drift = r.clone();
            drift.command_type = "session.consult".into();
            assert!(d.apply(&mut drift, "issuer", "digest").is_err());
            d.apply(&mut r, "issuer", "digest").unwrap();
            d.events(&mut r);
            assert_eq!(r.state, OperationState::Completed);
            assert_eq!(r.updated_at, 5);
            assert_eq!(r.revision, p.revision);
            assert_eq!(r.causal_event_ids.len(), if preparing { 2 } else { 1 });
            assert_eq!(
                r.causal_event_ids.last().unwrap(),
                &progress_name("record", OperationState::Completed)
            );
            assert!(d.apply(&mut r, "issuer", "digest").is_err());
        }
    }

    #[test]
    fn confirmed_return_only_cancels_its_own_unfinished_parent() {
        let (mut child, _) = snapshot(true);
        child.command = "session.consult.return".into();
        child.record = "return".into();
        child.retirements.clear();
        child.result = Some(serde_json::json!({"consultation_record_id":"record"}));
        let returned = decode(&child).unwrap();
        for prior in [
            OperationState::Unknown,
            OperationState::Preparing,
            OperationState::Interrupted,
        ] {
            let (mut parent, mut row) = snapshot(false);
            parent.retirements.clear();
            parent.command = "session.consult".into();
            parent.state = OperationState::Cancelled;
            parent.cancelled_by = Some(("return".into(), prior));
            parent.result = None;
            row.command_type.clone_from(&parent.command);
            row.state = prior;
            let closed = decode(&parent).unwrap();
            assert!(closed.cancels_parent_of(&returned));
            closed.apply(&mut row, "issuer", "digest").unwrap();
            closed.events(&mut row);
            assert_eq!(row.state, OperationState::Cancelled);
            assert_eq!(
                row.causal_event_ids,
                vec![progress_name("record", OperationState::Cancelled)]
            );
            assert!(row.result.is_none());
            parent.cancelled_by = Some(("other-return".into(), prior));
            assert!(!decode(&parent).unwrap().cancels_parent_of(&returned));
            parent.cancelled_by = Some(("return".into(), OperationState::Completed));
            assert!(decode(&parent).is_err());
        }
    }

    #[test]
    fn departure_replay_retires_only_the_confirmed_generation() {
        let (mut p, _) = snapshot(true);
        let mut withdrawn = Retired::new();
        retire(&mut withdrawn, &decode(&p).unwrap());
        assert_eq!(withdrawn.len(), 1);
        assert_eq!(withdrawn["outgoing"], HashSet::from([7]));
        p.retirements[0].0 = "retained".into();
        assert!(decode(&p).is_err());
        p.retirements[0] = ("outgoing".into(), 0);
        assert!(decode(&p).is_err());
        p.retirements.clear();
        assert!(decode(&p).is_err());
    }
}
