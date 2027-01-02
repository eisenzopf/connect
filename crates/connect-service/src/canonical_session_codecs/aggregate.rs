//! A manager owns the policy and one private reconciliation receipt. Each
//! physical offer retains its own independent peer, revision and attempt.
//! The frozen plan is evidence, never an authority to send after restart.
use super::*;
use crate::session_runtime::offer_journal::CodecSelection;
use connect_durable::{
    session_journal::{Entry, Fact, Phase},
    Error as Storage,
};
use connect_protocol::{
    session_codecs::{
        ReconciliationCounts as Counts, ReconciliationOutcome as Outcome,
        ReconciliationReference as Reference,
    },
    session_control::{Action, Request},
    transitions::{id, OperationAction, OperationRecord, OperationState as State},
    Result,
};
use connect_store::{PeerOperationClaim, RuntimeSessionAdmission};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{
        atomic::{AtomicBool, Ordering},
        RwLock,
    },
};
use tokio::sync::{Mutex, Semaphore};

mod coordinator;
pub(crate) use coordinator::Scheduled;
mod journal;
#[cfg(feature = "test-support")]
mod probe;
pub(crate) use journal::Snapshot;
#[cfg(test)]
pub(crate) mod tests;

const COMMAND: &str = "session.codec-reconcile";

fn canonical(value: &impl Serialize) -> Result<Vec<u8>> {
    serde_jcs::to_vec(value).map_err(|_| Error::storage())
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct Target {
    child: String,
    connection: String,
    generation: u64,
    offer: String,
    revision: u64,
    keys: (i64, i64),
    // Digest of the exact requested streams, directions and negotiated
    // formats. Never resolve a different selection from a newer catalog.
    selection: CodecSelection,
    control_digest: String,
    changed: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct Plan {
    version: u8,
    tenant: i64,
    actor: i64,
    subject: i64,
    owner: String,
    policy: String,
    conversation: String,
    session: String,
    revision: u64,
    created_ms: i64,
    expires_at: i64,
    targets: Vec<Target>,
}

impl Target {
    fn verifies(&self, receipt: &connect_protocol::native_streams::CodecObservation) -> bool {
        receipt
            .validate(&self.connection, Some(self.generation), self.revision)
            .is_ok()
            && self.selection.matches(receipt)
    }
}

impl Plan {
    pub(crate) fn reference(&self) -> Reference {
        use crate::session_runtime::membership_journal::projection::record_id;
        let key = record_id(&self.tenant.to_string(), &self.owner, &self.policy);
        let operation_id = format!("scodec_{key}");
        Reference {
            record_id: record_id(&self.tenant.to_string(), &self.owner, &operation_id),
            operation_id,
        }
    }

    /// A plan that was read from the journal. Its body is canonical JSON, and
    /// that writes every number as a double: a Session key above 2^53 comes
    /// back rounded. The row beside the body holds the exact key. Take it from
    /// there, and only if both keys have the same written form.
    pub(crate) fn read_from(mut self, fact: &Fact) -> Option<Self> {
        let exact = fact.session_k?;
        if self.subject as f64 != exact as f64 {
            return None;
        }
        self.subject = exact;
        Some(self)
    }

    pub(crate) fn matches(&self, request: &Request, owner: &str, fact: &Fact) -> bool {
        self.version == 1
            && matches!(request.action, Action::Renegotiate { .. })
            && self.policy == request.operation_id
            && self.owner == owner
            && self.session == request.session_id
            && self.conversation == request.conversation_id
            && self.tenant == fact.tenant_k
            && self.actor == fact.actor_k
            && Some(self.subject) == fact.session_k
            && self.revision > 0
            && i64::try_from(self.revision).ok() == fact.revision
            && self.created_ms == fact.occurred_ms
            && self.expires_at > self.created_ms / 1000
            && self.expires_at <= self.created_ms / 1000 + 30
            && self.targets.len() <= 512
            && !self.targets.is_empty()
            && self.valid_targets()
    }

    fn valid_targets(&self) -> bool {
        let mut connections = BTreeSet::new();
        let mut children = BTreeSet::new();
        self.targets
            .windows(2)
            .all(|pair| pair[0].child < pair[1].child)
            && self.targets.iter().all(|t| {
                t.keys.0 == self.tenant
                    && t.keys.1 > 0
                    && t.generation > 0
                    && t.control_digest.len() == 64
                    && t.control_digest.bytes().all(|b| b.is_ascii_hexdigit())
                    && id(&t.connection).is_ok()
                    && id(&t.offer).is_ok()
                    && t.child.starts_with("scodec_child_")
                    && id(&t.child).is_ok()
                    && t.selection.valid()
                    && connections.insert(&t.connection)
                    && children.insert(&t.child)
            })
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub(super) enum Disposition {
    Updated { record: String, witness: String },
    Unchanged,
    Refused,
    Unavailable,
    Superseded,
    Cancelled,
    Unknown,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Settlement {
    at: i64,
    issued: bool,
    // In the exact order of Plan.targets. Each ordinal names one original.
    outcomes: Vec<Disposition>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Cancellation {
    original_seq: i64,
    operation: String,
    digest: [u8; 32],
    state: State,
    at: i64,
}

#[derive(Default, Clone, Debug, PartialEq, Eq)]
struct Progress {
    issued: bool,
    cancelled: bool,
    settlement: Option<Settlement>,
}

impl Progress {
    fn record(&self, plan: &Plan) -> Result<OperationRecord> {
        let reference = plan.reference();
        let mut record = OperationRecord {
            operation_id: reference.operation_id,
            record_id: reference.record_id,
            command_type: COMMAND.into(),
            conversation_id: Some(plan.conversation.clone()),
            session_id: Some(plan.session.clone()),
            connection_id: None,
            expected_revision: Some(plan.revision),
            subscription_record_id: None,
            state: if self.issued {
                State::Preparing
            } else {
                State::Accepted
            },
            revision: 1 + u64::from(self.issued) + u64::from(self.cancelled),
            created_at: plan.created_ms / 1000,
            updated_at: plan.created_ms / 1000,
            expires_at: Some(plan.expires_at),
            cancel_requested: self.cancelled,
            result: None,
            problem: None,
            effects: vec![],
            causal_event_ids: vec![],
            custody: None,
            events_omitted: 0,
        };
        let Some(done) = &self.settlement else {
            return Ok(record);
        };
        if done.issued != self.issued || done.outcomes.len() != plan.targets.len() {
            return Err(Error::storage());
        }
        let mut counts = Counts {
            targets: plan.targets.len() as u64,
            ..Counts::default()
        };
        for (outcome, target) in done.outcomes.iter().zip(&plan.targets) {
            if !target.changed && *outcome != Disposition::Unchanged
                || target.changed && *outcome == Disposition::Unchanged
            {
                return Err(Error::storage());
            }
            match outcome {
                Disposition::Updated { .. } if done.issued => counts.updated += 1,
                Disposition::Updated { .. } => return Err(Error::storage()),
                Disposition::Unchanged => counts.unchanged += 1,
                Disposition::Refused => counts.refused += 1,
                Disposition::Unavailable => counts.unavailable += 1,
                Disposition::Superseded => counts.superseded += 1,
                Disposition::Cancelled => counts.cancelled += 1,
                Disposition::Unknown => counts.unknown += 1,
            }
        }
        record.updated_at = done.at;
        record.revision += 1;
        record.state = if counts.unknown > 0 {
            State::Unknown
        } else if self.cancelled {
            State::Cancelled
        } else {
            record.result = Some(
                serde_json::to_value(Outcome {
                    session_id: plan.session.clone(),
                    policy_operation_id: plan.policy.clone(),
                    policy_revision: plan.revision,
                    counts,
                })
                .map_err(|_| Error::storage())?,
            );
            State::Completed
        };
        Ok(record)
    }
}

impl Cancellation {
    fn record(&self, plan: &Plan) -> Result<OperationRecord> {
        let reference = plan.reference();
        crate::session_runtime::replace_submit::decision_record(
            &self.operation,
            &reference.operation_id,
            &reference.record_id,
            self.state,
            matches!(self.state, State::Accepted | State::Preparing),
            Some(plan.conversation.clone()),
            Some(plan.session.clone()),
            self.at,
        )
    }
}

pub(super) struct Batch {
    plan: Arc<Plan>,
    seq: i64,
    // Serialize a new dispatch boundary with cancellation and settlement.
    // No lock is held over adapter IO.
    pub(super) boundary: Mutex<()>,
    progress: RwLock<Progress>,
    // A lost writer reply may already have committed. No subsequent
    // command can cross that boundary until its exact outcome is known.
    unresolved: AtomicBool,
    pub(super) stop: CancellationToken,
}

impl Batch {
    pub(super) fn selection(&self, operation: &str) -> Result<CodecSelection> {
        self.plan
            .target(operation)
            .filter(|t| t.changed)
            .map(|t| t.selection.clone())
            .ok_or_else(Error::forbidden)
    }

    pub(super) fn confirmed(
        &self,
        ids: &connect_durable::IdCodec,
        operation: &str,
        committed: OperationRecord,
    ) -> Result<Disposition> {
        let target = self.plan.target(operation).ok_or_else(Error::storage)?;
        if committed.operation_id != operation
            || committed.state != State::Completed
            || committed.command_type != "connection.update"
            || committed.connection_id.as_ref() != Some(&target.connection)
            || committed.conversation_id.as_ref() != Some(&self.plan.conversation)
            || committed.session_id.as_ref() != Some(&self.plan.session)
            || committed.expected_revision != Some(target.revision)
        {
            return Err(Error::storage());
        }
        let receipt = serde_json::from_value(committed.result.ok_or_else(Error::storage)?)
            .map_err(|_| Error::storage())?;
        if !target.verifies(&receipt) {
            return Err(Error::storage());
        }
        self.plan.applied(ids, target, &committed.record_id)
    }

    pub(super) fn issued(&self, runtime: &Runtime) {
        let mut progress = self.progress.write().unwrap_or_else(|e| e.into_inner());
        if !progress.issued {
            progress.issued = true;
            let reference = self.plan.reference();
            drop(progress);
            runtime.media.store.announce_runtime_operation(
                &self.plan.owner,
                &reference.operation_id,
                &reference.record_id,
                "preparing",
                2,
                true,
            );
        }
        #[cfg(feature = "test-support")]
        runtime.codec_book.dispatched(&self.plan);
    }
}

#[derive(Clone)]
pub(crate) struct Route {
    batch: Arc<Batch>,
    decision: Option<Arc<Cancellation>>,
}

impl Route {
    pub(crate) fn subject(&self) -> i64 {
        self.batch.plan.subject
    }

    pub(crate) fn reference(&self) -> Reference {
        self.batch.plan.reference()
    }

    // The signed admission checks the original policy scope even for a
    // refreshed read-only credential following a cancellation decision.
    pub(crate) fn admission_record(&self) -> Result<OperationRecord> {
        let mut row = self.record()?;
        if self.decision.is_some() {
            row.command_type = "session.update".into();
        }
        Ok(row)
    }

    pub(crate) fn policy(&self) -> &str {
        &self.batch.plan.policy
    }

    pub(crate) fn record(&self) -> Result<OperationRecord> {
        if self.batch.unresolved.load(Ordering::Acquire) {
            return Err(Error::storage());
        }
        if let Some(decision) = &self.decision {
            decision.record(&self.batch.plan)
        } else {
            self.batch
                .progress
                .read()
                .map_err(|_| Error::storage())?
                .record(&self.batch.plan)
        }
    }

    pub(crate) fn scope(&self) -> (&str, &str) {
        (&self.batch.plan.conversation, &self.batch.plan.session)
    }
}

type Index = BTreeMap<String, BTreeMap<String, Route>>;
pub(crate) struct Book {
    entries: RwLock<Index>,
    jobs: Arc<Semaphore>,
    recovered: Mutex<Vec<Fact>>,
    #[cfg(feature = "test-support")]
    probe: std::sync::OnceLock<Weak<probe::State>>,
}

impl Book {
    pub(crate) fn route(&self, actor: &str, operation: &str) -> Result<Option<Route>> {
        Ok(self
            .entries
            .read()
            .map_err(|_| Error::storage())?
            .get(actor)
            .and_then(|index| index.get(operation))
            .cloned())
    }

    fn install(
        &self,
        plan: Arc<Plan>,
        seq: i64,
        progress: Progress,
        decisions: &[Cancellation],
    ) -> Result<Arc<Batch>> {
        let stop = CancellationToken::new();
        if progress.cancelled {
            stop.cancel()
        }
        let batch = Arc::new(Batch {
            plan: plan.clone(),
            seq,
            boundary: Mutex::new(()),
            progress: RwLock::new(progress),
            unresolved: AtomicBool::new(false),
            stop,
        });
        let mut entries = self.entries.write().map_err(|_| Error::storage())?;
        let index = entries.entry(plan.owner.clone()).or_default();
        if index
            .insert(
                plan.reference().operation_id,
                Route {
                    batch: batch.clone(),
                    decision: None,
                },
            )
            .is_some()
        {
            return Err(Error::storage());
        }
        for saved in decisions {
            if index
                .insert(
                    saved.operation.clone(),
                    Route {
                        batch: batch.clone(),
                        decision: Some(Arc::new(saved.clone())),
                    },
                )
                .is_some()
            {
                return Err(Error::storage());
            }
        }
        Ok(batch)
    }
}
