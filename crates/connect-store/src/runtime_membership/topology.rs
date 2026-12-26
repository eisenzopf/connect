//! Bridge for the final receipt of an already-authorized physical transition.
//! Callers have confirmed an effect under the original operation custody.
//! There is no transition command parser or Session update statement here.
use super::*;
pub(crate) mod attempts;
mod completed;
pub(crate) use completed::{install, register, restore, settled, withdrawn};
use connect_durable::session_journal::{Delivery, Phase, SUBJECT_TOPOLOGY_PROGRESS};
use connect_durable::{session_journal::Fact, Durable};
use connect_protocol::session_control::SessionView;
use connect_protocol::transitions::OperationState;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ConfirmedControl {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cancellation: Option<CancelledConsultation>,
    pub action: String,
    pub operation: String,
    pub participant: String,
    pub epoch: u64,
    pub previous: u64,
    pub preparing: bool,
    pub original_digest: String,
    pub result: serde_json::Value,
}

/// A separately authorized, confirmed return may close an applied
/// consultation before its engagement was publicly committed. Retain the
/// original issuer and audience even when a different controller returns it.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct CancelledConsultation {
    principal: i64,
    progress: Progress,
}

impl CancelledConsultation {
    fn capture(
        tx: &rusqlite::Connection,
        operation: &connect_protocol::transitions::OperationRecord,
        result: &serde_json::Value,
    ) -> Result<Option<Self>> {
        use rusqlite::OptionalExtension;
        if operation.command_type != "session.consult.return" {
            return Ok(None);
        }
        let parent = result["consultation_record_id"]
            .as_str()
            .ok_or_else(Error::storage)?;
        // A finished parent keeps its result, `unknown` included.
        if completed::settled(tx, parent)?.is_some()
            || attempts::control::finished_unknown(tx, parent)?
        {
            return Ok(None);
        }
        let (id, digest, owner, previous, state, participant, epoch, principal) = tx.query_row(
            "SELECT o.operation_id,o.digest,o.owner_id,o.revision+COALESCE(connect_private_execution_v1(o.record_id,'steps'),0),o.state,
                    m.participant_id,m.membership_epoch,i.durable_principal_k
             FROM issued_native_returns r
             JOIN private_execution_operations o ON o.record_id=r.consultation_record_id AND o.command_type='session.consult'
             JOIN handoff_members m ON m.operation_record_id=o.record_id AND m.identity_id=o.owner_id
             JOIN identities i ON i.id=o.owner_id
             WHERE r.operation_record_id=?1 AND r.consultation_record_id=?2
               AND o.session_id=?3 AND o.conversation_id=?4",
            rusqlite::params![operation.record_id, parent, operation.session_id, operation.conversation_id],
            |r| Ok((
                r.get(0)?, r.get(1)?, r.get(2)?, r.get::<_,u64>(3)?, r.get::<_,String>(4)?,
                r.get(5)?, r.get(6)?, r.get(7)?,
            )),
        ).optional().map_err(|_| Error::storage())?.ok_or_else(Error::storage)?;
        let prior = match state.as_str() {
            "preparing" => OperationState::Preparing,
            "unknown" => OperationState::Unknown,
            "interrupted" => OperationState::Interrupted,
            _ => return Ok(None),
        };
        Ok(Some(Self {
            principal,
            progress: Progress {
                record: parent.into(),
                operation: id,
                command: "session.consult".into(),
                session: operation.session_id.clone().ok_or_else(Error::storage)?,
                conversation: operation
                    .conversation_id
                    .clone()
                    .ok_or_else(Error::storage)?,
                issuer: owner,
                participant,
                epoch,
                state: OperationState::Cancelled,
                retirements: Vec::new(),
                original_digest: digest,
                previous,
                preparing: false,
                cancelled_by: Some((operation.record_id.clone(), prior)),
                result: None,
                revision: previous.checked_add(1).ok_or_else(Error::storage)?,
            },
        }))
    }
}

/// A signed-in reader only sees the state at this revision. The public
/// operation still authorizes the entire original audience on each read.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct Progress {
    pub record: String,
    pub operation: String,
    pub command: String,
    pub session: String,
    pub conversation: String,
    pub issuer: String,
    pub participant: String,
    pub epoch: u64,
    pub state: OperationState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cancelled_by: Option<(String, OperationState)>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub retirements: Vec<(String, u64)>,
    pub original_digest: String,
    pub previous: u64,
    pub preparing: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub result: Option<serde_json::Value>,
    pub revision: u64,
}

pub(crate) fn progress_name(record: &str, state: OperationState) -> String {
    format!(
        "topology_progress_{}_{}",
        hex::encode(Sha256::digest(record.as_bytes())),
        state.as_str()
    )
}

impl ConfirmedTopology {
    /// Build progress from the same immutable original on write and replay.
    /// A captured outcome recovered from unknown has no new committing edge.
    pub fn progress(&self, session: &Fact) -> Result<Vec<Fact>> {
        let Some(control) = &self.control else {
            return Ok(Vec::new());
        };
        let mut result = Vec::with_capacity(2);
        let mut revision = control.previous;
        for state in [OperationState::Committing, OperationState::Completed] {
            if state == OperationState::Committing && !control.preparing {
                continue;
            }
            revision = revision
                .checked_add(1)
                .filter(|r| *r < 9_007_199_254_740_991)
                .ok_or_else(Error::storage)?;
            let body = serde_jcs::to_vec(&Progress {
                record: self.record.clone(),
                operation: control.operation.clone(),
                command: control.action.clone(),
                session: self.session.clone(),
                conversation: self.conversation.clone(),
                issuer: self.issuer.clone(),
                participant: control.participant.clone(),
                epoch: control.epoch,
                state,
                cancelled_by: None,
                retirements: self
                    .handoff
                    .as_ref()
                    .map_or_else(Vec::new, |h| h.retirements.clone()),
                original_digest: control.original_digest.clone(),
                previous: control.previous,
                preparing: control.preparing,
                result: (state == OperationState::Completed).then(|| control.result.clone()),
                revision,
            })
            .map_err(|_| Error::storage())?;
            result.push(Fact {
                tenant_k: session.tenant_k,
                conversation_k: session.conversation_k,
                session_k: session.session_k,
                subject_kind: SUBJECT_TOPOLOGY_PROGRESS,
                subject_k: session.subject_k,
                actor_k: session.actor_k,
                revision: Some(revision as i64),
                occurred_ms: session.occurred_ms,
                phase: Phase::Immediate {
                    mutation_id: progress_name(&self.record, state),
                    digest: Sha256::digest(&body).into(),
                },
                body,
                deliveries: vec![Delivery {
                    recipient_k: session.actor_k,
                    membership_epoch: Some(control.epoch.try_into().map_err(|_| Error::storage())?),
                    projection: 1,
                }],
            });
        }
        if let Some(cancel) = &control.cancellation {
            let saved = &cancel.progress;
            if control.action != "session.consult.return"
                || self.handoff.is_some()
                || control.result["consultation_record_id"].as_str() != Some(saved.record.as_str())
                || saved.conversation != self.conversation
                || saved.session != self.session
                || saved.cancelled_by.as_ref().map(|(id, _)| id) != Some(&self.record)
                || saved.state != OperationState::Cancelled
                || saved.command != "session.consult"
                || cancel.principal <= 0
            {
                return Err(Error::storage());
            }
            let body = serde_jcs::to_vec(saved).map_err(|_| Error::storage())?;
            let mut terminal = result.last().ok_or_else(Error::storage)?.clone();
            terminal.actor_k = cancel.principal;
            terminal.revision = Some(saved.revision.try_into().map_err(|_| Error::storage())?);
            terminal.phase = Phase::Immediate {
                mutation_id: progress_name(&saved.record, OperationState::Cancelled),
                digest: Sha256::digest(&body).into(),
            };
            terminal.body = body;
            terminal.deliveries = vec![Delivery {
                recipient_k: cancel.principal,
                membership_epoch: Some(saved.epoch.try_into().map_err(|_| Error::storage())?),
                projection: 1,
            }];
            result.push(terminal);
        }
        Ok(result)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ConfirmedTopology {
    pub session: String,
    pub conversation: String,
    pub issuer: String,
    pub record: String,
    /// A control receipt carries the original action and client mutation.
    /// Connection replacement has its own outcome and only signals a change.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub control: Option<ConfirmedControl>,
    pub base: u64,
    pub handoff: Option<ConfirmedHandoff>,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ConfirmedHandoff {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub retirements: Vec<(String, u64)>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub conversation_revision: Option<u64>,
    pub incoming: String,
    pub epoch: u64,
    pub role: String,
    pub outgoing: String,
    pub prior_epoch: u64,
    pub leave: bool,
}

/// RAII ownership of the staged receipt. Dropping an uncommitted Store
/// transaction releases the owner reservation without publishing its delta.
pub struct MovementPublication {
    pub session: SessionView,
    pub journal: Arc<Durable>,
    pub fact: Fact,
    /// Consume the exact Session approval only after all Store work. A
    /// denial still owns the rollback callback and never publishes a view.
    pub precommit: Option<Box<dyn FnOnce() -> Result<()> + Send>>,
    pub finish: Option<Box<dyn FnOnce(Result<Option<i64>>) -> Result<()> + Send>>,
}
impl Drop for MovementPublication {
    fn drop(&mut self) {
        if let Some(finish) = self.finish.take() {
            let _ = finish(Ok(None));
        }
    }
}
pub(crate) struct PendingMovement {
    staged: MovementPublication,
    custody: Option<crate::protected_sdp::parent::Pending>,
    closed: Option<completed::Pending>,
    roles: Option<(
        crate::membership::journal::RoleChange,
        Arc<crate::authority_writer_boundary::State>,
        ConfirmedHandoff,
    )>,
    debit: crate::session_control::ending::budget::occupancy::DeliveryDebit,
}
impl PendingMovement {
    pub(crate) fn result(
        &self,
        mut original: connect_protocol::transitions::OperationRecord,
        issuer: &str,
        digest: &str,
    ) -> Result<connect_protocol::transitions::OperationRecord> {
        let pending = self.closed.as_ref().ok_or_else(Error::storage)?;
        pending.decision.apply(&mut original, issuer, digest)?;
        pending.decision.events(&mut original);
        Ok(original)
    }

    pub(crate) fn commit(
        mut self,
        tx: connect_durable::MovementTransaction<'_>,
        committed: impl FnOnce(),
    ) -> Result<()> {
        let approve = self.staged.precommit.take().ok_or_else(Error::storage)?;
        if let Err(error) = approve() {
            drop(tx);
            return Err(error);
        }
        let publication = self
            .closed
            .as_ref()
            .map(completed::Pending::lock)
            .transpose()?;
        let finish = self.staged.finish.take().ok_or_else(Error::storage)?;
        match tx.commit() {
            Ok(seq) => {
                if let Some(accept) = publication {
                    accept.publish();
                }
                self.debit.committed();
                let custody = self.custody.map(|c| c.publish()).transpose();
                let roles = self
                    .roles
                    .map(|(change, writer, handoff)| {
                        change.commit()?;
                        let ticket = writer.movement_ticket(&self.staged.session.id)?;
                        ticket.committed_roles(&self.staged.session, &handoff)?;
                        Ok::<_, Error>(ticket)
                    })
                    .transpose();
                committed();
                let projection = finish(Ok(Some(seq)));
                custody?;
                let ticket = roles?;
                projection?;
                if let Some(ticket) = ticket {
                    ticket.confirm_roles()?;
                }
                Ok(())
            }
            Err(_) => {
                drop(publication);
                let _ = finish(Err(Error::storage()));
                Err(Error::storage())
            }
        }
    }
}
type Handler = dyn Fn(ConfirmedTopology) -> Result<MovementPublication> + Send + Sync;
#[derive(Default)]
pub(super) struct Publication(OnceLock<Arc<Handler>>, completed::Index, attempts::Index);
impl Store {
    pub fn install_topology_publication(
        &self,
        publish: impl Fn(ConfirmedTopology) -> Result<MovementPublication> + Send + Sync + 'static,
    ) -> Result<()> {
        let owner = self.require_runtime_owner()?;
        owner
            .memberships
            .2
             .0
            .set(Arc::new(publish))
            .map_err(|_| Error::storage())
    }
    pub(crate) fn stage_confirmed_topology(
        &self,
        tx: &connect_durable::MovementTransaction<'_>,
        record: &connect_protocol::transitions::OperationRecord,
        issuer: &str,
        base: u64,
        handoff: Option<ConfirmedHandoff>,
        outcome: Option<(&str, serde_json::Value)>,
    ) -> Result<PendingMovement> {
        self.stage_confirmed_topology_with_custody(tx, record, issuer, base, handoff, outcome, None)
    }
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn stage_confirmed_topology_with_custody(
        &self,
        tx: &connect_durable::MovementTransaction<'_>,
        record: &connect_protocol::transitions::OperationRecord,
        issuer: &str,
        base: u64,
        handoff: Option<ConfirmedHandoff>,
        outcome: Option<(&str, serde_json::Value)>,
        custody: Option<crate::protected_sdp::parent::Pending>,
    ) -> Result<PendingMovement> {
        let owner = self.require_runtime_owner()?;
        let run = owner.memberships.2 .0.get().ok_or_else(Error::storage)?;
        let change = ConfirmedTopology {
            session: record.session_id.clone().ok_or_else(Error::forbidden)?,
            conversation: record
                .conversation_id
                .clone()
                .ok_or_else(Error::forbidden)?,
            issuer: issuer.to_owned(),
            record: record.record_id.clone(),
            control: match record.command_type.as_str() {
                "session.handoff" | "session.consult" | "session.consult.return" => {
                    let (participant, epoch) =
                        if let Some(a) = attempts::control::admission(tx, &record.record_id)? {
                            a.members
                                .iter()
                                .find(|(_, v)| v.0 == issuer)
                                .map(|(p, v)| (p.clone(), v.1))
                                .ok_or_else(Error::forbidden)?
                        } else {
                            tx.query_row(
                                "SELECT participant_id,membership_epoch FROM operation_members
                         WHERE operation_record_id=?1 AND identity_id=?2",
                                rusqlite::params![record.record_id, issuer],
                                |row| Ok((row.get(0)?, row.get(1)?)),
                            )
                            .map_err(|_| Error::storage())?
                        };
                    if !matches!(
                        record.state,
                        OperationState::Preparing | OperationState::Unknown
                    ) {
                        return Err(Error::forbidden());
                    }
                    if attempts::control::finished_unknown(tx, &record.record_id)? {
                        return Err(Error::new(
                            "conflict",
                            "The operation already finished as unknown",
                        ));
                    }
                    let (digest, result) = outcome.ok_or_else(Error::storage)?;
                    Some(ConfirmedControl {
                        cancellation: CancelledConsultation::capture(tx, record, &result)?,
                        original_digest: digest.into(),
                        result,
                        action: record.command_type.clone(),
                        operation: record.operation_id.clone(),
                        participant,
                        epoch,
                        previous: record.revision,
                        preparing: record.state == OperationState::Preparing,
                    })
                }
                "connection.replace" => None,
                _ => return Err(Error::forbidden()),
            },
            base,
            handoff,
        };
        let roles = match &change.handoff {
            Some(handoff) if handoff.conversation_revision.is_some() => {
                self.authority_writer_boundary.stage_membership(
                    &change.conversation,
                    &[&handoff.outgoing, &handoff.incoming],
                )?;
                Some(
                    crate::membership::journal::prepare_roles(tx, &change.conversation, handoff)?
                        .ok_or_else(Error::forbidden)?,
                )
            }
            _ => None,
        };
        let staged = run(change.clone())?;
        let next = &staged.session;
        if next.topology_revision != base.checked_add(1).ok_or_else(Error::storage)? {
            return Err(Error::new(
                "conflict",
                "Movement has a different topology revision",
            ));
        }
        if !owner
            .session_writer
            .get()
            .is_some_and(|bound| bound.durable.ptr_eq(&Arc::downgrade(&staged.journal)))
        {
            return Err(Error::forbidden());
        }
        let mut group = vec![staged.fact.clone()];
        group.extend(change.progress(&staged.fact)?);
        let closed = change
            .control
            .as_ref()
            .map(|control| {
                let index = if control.preparing { 2 } else { 1 };
                completed::Pending::new(
                    self,
                    owner.clone(),
                    record,
                    &group[index],
                    group.get(index + 1),
                )
            })
            .transpose()?;
        if let Some(transfer) = &roles {
            let events = transfer.events(&staged.fact)?;
            if events.len() != 2 {
                return Err(Error::storage());
            }
            group.extend(events);
        }
        if let Some(parent) = &custody {
            if record.command_type != "connection.replace" || group.len() != 1 {
                return Err(Error::storage());
            }
            group.push(parent.fact.clone());
        }
        let deliveries: u64 = group[1..]
            .iter()
            .map(|fact| fact.deliveries.len() as u64)
            .sum();
        // The Session's own fact is counted row for row like every other
        // membership fact. The switch it records has happened, so it asks
        // for no room here and cannot be refused for it.
        let debit = owner.facts().session_budget().movement(
            tx,
            self.limits.journal_events,
            deliveries,
            closed.as_ref().map_or(0, completed::Pending::released),
            staged.fact.deliveries.len() as u64,
        )?;
        staged
            .journal
            .append_confirmed_movement_group(tx, &group)
            .map_err(|_| Error::storage())?;
        Ok(PendingMovement {
            staged,
            debit,
            closed,
            roles: roles
                .zip(change.handoff)
                .map(|(roles, handoff)| (roles, self.authority_writer_boundary.clone(), handoff)),
            custody,
        })
    }
}
