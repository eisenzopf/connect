//! Exact closed row deltas for a single registered handoff SQL transaction.
//! This permit neither authorizes media nor turns a connection fence into a
//! conversation fence. Semantic phase builders validate immutable receipts and
//! current authorization before constructing this complete immutable plan.
use super::*;
use encoding::typed;
use rusqlite::types::Value;
use std::collections::BTreeMap;

mod retirement;
pub(crate) use retirement::retire_plan;
mod initial_receive;
mod native_offer;
pub(crate) mod stopped_candidate;
mod strict_validation;
mod telephone_programme;
pub(super) use initial_receive::capture as initial_receive_capture;
pub(super) use native_offer::capture as native_offer_ready_capture;

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Table {
    Operations,
    Effects,
    ReplacementSteps,
    TelephoneReplacementCommits,
    TelephoneReplacementPhases,
    TelephoneReplacementResources,
    TelephoneRoutePublications,
    TelephoneConnectionLifetimes,
    Connections,
    Offers,
    NativeConnectionLifetimes,
    NativeReplacementLifetimes,
    Audiences,
}
impl Table {
    pub(crate) fn from_name(name: &str) -> Option<Self> {
        match name {
            "operations" => Some(Self::Operations),
            "operation_effects" => Some(Self::Effects),
            "native_replacement_steps" => Some(Self::ReplacementSteps),
            "telephone_replacement_commits" => Some(Self::TelephoneReplacementCommits),
            "telephone_replacement_phases" => Some(Self::TelephoneReplacementPhases),
            "telephone_replacement_resources" => Some(Self::TelephoneReplacementResources),
            "telephone_route_publications" => Some(Self::TelephoneRoutePublications),
            "telephone_connection_lifetimes" => Some(Self::TelephoneConnectionLifetimes),
            "connections" => Some(Self::Connections),
            "connection_offers" => Some(Self::Offers),
            "native_connection_lifetimes" => Some(Self::NativeConnectionLifetimes),
            "native_replacement_lifetimes" => Some(Self::NativeReplacementLifetimes),
            "native_replacement_audiences" => Some(Self::Audiences),
            _ => None,
        }
    }
    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Operations => "operations",
            Self::Effects => "operation_effects",
            Self::ReplacementSteps => "native_replacement_steps",
            Self::TelephoneReplacementCommits => "telephone_replacement_commits",
            Self::TelephoneReplacementPhases => "telephone_replacement_phases",
            Self::TelephoneReplacementResources => "telephone_replacement_resources",
            Self::TelephoneRoutePublications => "telephone_route_publications",
            Self::TelephoneConnectionLifetimes => "telephone_connection_lifetimes",
            Self::Connections => "connections",
            Self::Offers => "connection_offers",
            Self::NativeConnectionLifetimes => "native_connection_lifetimes",
            Self::NativeReplacementLifetimes => "native_replacement_lifetimes",
            Self::Audiences => "native_replacement_audiences",
        }
    }
    pub(crate) fn columns(self) -> &'static [&'static str] {
        match self {
            Self::Operations => &[
                "record_id",
                "tenant_id",
                "owner_id",
                "operation_id",
                "digest",
                "command_type",
                "conversation_id",
                "session_id",
                "connection_id",
                "expected_revision",
                "intent_json",
                "state",
                "revision",
                "result_json",
                "problem_json",
                "tombstoned",
                "worker_generation",
                "lease_owner",
                "lease_expires_at",
                "created_at",
                "updated_at",
                "expires_at",
                "ledger_version",
                "worker_runtime",
                "worker_cleanup",
                "cancel_requested",
            ],
            Self::Effects => &[
                "id",
                "operation_record_id",
                "provider",
                "correlation_key",
                "idempotency_mode",
                "state",
                "attempt",
                "provider_ref",
                "observation_json",
                "submission_generation",
                "compensates_effect_id",
            ],
            Self::ReplacementSteps => &[
                "operation_record_id",
                "phase",
                "attempt_id",
                "effect_id",
                "started",
                "observation_json",
            ],
            Self::TelephoneReplacementCommits => &[
                "operation_record_id",
                "runtime_epoch",
                "attempt_id",
                "effect_id",
                "descriptor_json",
                "observation_json",
                "audience_json",
            ],
            Self::TelephoneReplacementPhases => &[
                "operation_record_id",
                "phase",
                "runtime_epoch",
                "attempt_id",
                "effect_id",
                "observation_json",
                "audience_json",
            ],
            Self::TelephoneReplacementResources => &[
                "operation_record_id",
                "runtime_epoch",
                "attempt_id",
                "effect_id",
                "descriptor_json",
                "observation_json",
            ],
            Self::TelephoneRoutePublications => &["operation_record_id", "result_json"],
            Self::TelephoneConnectionLifetimes => Self::NativeConnectionLifetimes.columns(),
            Self::Connections => &[
                "id",
                "session_id",
                "participant_id",
                "membership_epoch",
                "identity_id",
                "tenant_id",
                "endpoint_id",
                "generation",
                "replaces",
                "state",
                "revision",
                "observed_runtime_id",
                "observed_at",
                "readiness_json",
            ],
            Self::Offers => &[
                "connection_id",
                "runtime_connection_id",
                "operation_id",
                "credential_id",
                "offer_json",
                "created_at",
            ],
            Self::NativeConnectionLifetimes => &[
                "operation_record_id",
                "connection_id",
                "runtime_epoch",
                "generation",
                "retired",
            ],
            Self::NativeReplacementLifetimes => &[
                "operation_record_id",
                "credential_id",
                "key_id",
                "device_id",
                "endpoint_id",
                "participant_id",
                "membership_epoch",
                "generation",
                "resources_json",
                "source_expires_at",
                "attempt_runtime",
                "attempt_id",
                "effect_id",
            ],
            Self::Audiences => &[
                "operation_record_id",
                "phase",
                "effect_id",
                "runtime_epoch",
                "capture_json",
            ],
        }
    }
    fn keys(self) -> &'static [&'static str] {
        match self {
            Self::Operations => &["record_id"],
            Self::Effects => &["id"],
            Self::ReplacementSteps | Self::TelephoneReplacementPhases | Self::Audiences => {
                &["operation_record_id", "phase"]
            }
            Self::TelephoneReplacementCommits
            | Self::TelephoneReplacementResources
            | Self::TelephoneRoutePublications
            | Self::TelephoneConnectionLifetimes => &["operation_record_id"],
            Self::Connections => &["id"],
            Self::Offers => &["connection_id"],
            Self::NativeConnectionLifetimes => &["operation_record_id"],
            Self::NativeReplacementLifetimes => &["operation_record_id"],
        }
    }
}
#[derive(Clone)]
pub(crate) struct Row {
    table: Table,
    values: Vec<Value>,
}
impl Row {
    pub(crate) fn new(table: Table, values: Vec<Value>) -> Result<Self> {
        if values.len() != table.columns().len() {
            return Err(Error::forbidden());
        }
        Ok(Self { table, values })
    }
    pub(crate) fn get(&self, column: &str) -> Result<&Value> {
        self.table
            .columns()
            .iter()
            .position(|v| *v == column)
            .map(|i| &self.values[i])
            .ok_or_else(Error::forbidden)
    }
    pub(crate) fn set(&mut self, column: &str, value: Value) -> Result<()> {
        let i = self
            .table
            .columns()
            .iter()
            .position(|v| *v == column)
            .ok_or_else(Error::forbidden)?;
        self.values[i] = value;
        Ok(())
    }
    fn key(&self) -> Result<Vec<Value>> {
        self.table
            .keys()
            .iter()
            .map(|k| self.get(k).cloned())
            .collect()
    }
}
pub(crate) fn trigger_tuple(table: Table, alias: &str) -> String {
    format!(
        "json_array({})",
        table
            .columns()
            .iter()
            .map(|c| typed(&format!("{alias}.\"{c}\"")))
            .collect::<Vec<_>>()
            .join(",")
    )
}
fn row_tuple(c: &Connection, row: &Row) -> Result<String> {
    encoding::row(c, &row.values)
}
pub(crate) fn row_snapshot(c: &Connection, table: Table, keys: &[Value]) -> Result<Option<Row>> {
    if keys.len() != table.keys().len() {
        return Err(Error::forbidden());
    }
    let columns = table
        .columns()
        .iter()
        .map(|c| format!("\"{c}\""))
        .collect::<Vec<_>>()
        .join(",");
    let predicates = table
        .keys()
        .iter()
        .enumerate()
        .map(|(i, k)| format!("\"{k}\" IS ?{}", i + 1))
        .collect::<Vec<_>>()
        .join(" AND ");
    let sql = format!(
        "SELECT {columns} FROM \"{}\" WHERE {predicates}",
        table.name()
    );
    c.prepare_cached(&sql)
        .map_err(|_| Error::storage())?
        .query_row(rusqlite::params_from_iter(keys.iter()), |r| {
            let values = (0..table.columns().len())
                .map(|i| r.get(i))
                .collect::<rusqlite::Result<Vec<Value>>>()?;
            Ok(Row { table, values })
        })
        .optional()
        .map_err(|_| Error::storage())
}
/// No delete exception is supported. PK changes are never a handoff delta.
pub(crate) struct Transition {
    table: Table,
    action: &'static str,
    old: Option<Row>,
    new: Row,
    tuple: String,
}
impl Transition {
    /// Owned synthetic row copies for constructor-refusal unit controls. No
    /// permission, mutable provenance or shipping interface is exposed.
    #[cfg(test)]
    pub(crate) fn rows_for_test(&self) -> (Table, Option<Row>, Row) {
        (self.table, self.old.clone(), self.new.clone())
    }
    pub(crate) fn new(c: &Connection, old: Option<&Row>, new: Option<&Row>) -> Result<Self> {
        let new = new.ok_or_else(Error::forbidden)?;
        if let Some(old) = old {
            if old.table != new.table || old.key()? != new.key()? {
                return Err(Error::forbidden());
            }
        }
        let old_tuple = old.map(|r| row_tuple(c, r)).transpose()?;
        let new_tuple = row_tuple(c, new)?;
        let tuple = encoding::change(old_tuple.as_deref(), &new_tuple);
        Ok(Self {
            table: new.table,
            action: if old.is_some() { "update" } else { "insert" },
            old: old.cloned(),
            new: new.clone(),
            tuple,
        })
    }
}
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Purpose {
    FinalReady,
    OriginalRetire,
    ReplacementRetire,
}
/// References to sealed Store provenance, never caller-provided row IDs.
pub(crate) enum Witness<'a> {
    Ready(&'a crate::NativeReplacementCommitted),
    OriginalRetire(&'a crate::NativeOfferLease),
    ReplacementRetire(&'a crate::NativeMediaOrigin),
}
/// Derived by each provenance type under this exact primary SQL transaction,
/// through its existing complete current/historical authorization boundary.
pub(crate) struct WitnessFacts {
    pub(crate) record: String,
    pub(crate) runtime: String,
    pub(crate) source: String,
    pub(crate) candidate: Option<String>,
    pub(crate) required: Vec<AuthorityScope>,
    pub(crate) until: Option<i64>,
    pub(crate) attempt: Option<String>,
    pub(crate) effect: Option<String>,
    pub(crate) expected: Option<String>,
    pub(crate) reservation: Option<String>,
    pub(crate) digest: Option<String>,
}
pub(crate) struct Plan<'a> {
    pub(crate) witness: Witness<'a>,
    pub(crate) key: Key,
    pub(crate) purpose: Purpose,
    pub(crate) source: String,
    pub(crate) candidate: Option<String>,
    pub(crate) required: Vec<AuthorityScope>,
    pub(crate) until: Option<i64>,
    pub(crate) transitions: Vec<Transition>,
}
pub(super) struct Capture {
    rows: Vec<Transition>,
    until: Option<i64>,
}
// Only the sealed live NotSubmitted receipt can derive this exact nongrant
// mutation. This is separate from movement/retirement Plan purposes.
pub(crate) struct NotSubmittedMutation {
    pub(crate) key: Key,
    pub(crate) required: Vec<AuthorityScope>,
    pub(crate) transitions: Vec<Transition>,
}
pub(super) fn original_not_submitted_capture(
    store: &Store,
    c: &Connection,
    proof: &Arc<AuthorityGuardSet>,
    captured: &crate::NativeReplacementCommitNotSubmitted,
    recorded_at: i64,
) -> Result<(Key, Capture)> {
    let mutation = captured.scoped_metadata_mutation(store, c, recorded_at)?;
    if !store.authority_covers(proof, &mutation.required)
        || mutation.transitions.len() != 3
        || mutation
            .transitions
            .iter()
            .map(|t| t.table)
            .collect::<Vec<_>>()
            != vec![Table::ReplacementSteps, Table::Effects, Table::Operations]
        || mutation.transitions.iter().any(|t| t.action != "update")
    {
        return Err(Error::forbidden());
    }
    Ok((
        mutation.key,
        Capture {
            rows: mutation.transitions,
            until: None,
        },
    ))
}

/// Only the original sealed telephone projection may acknowledge this exact
/// operation tuple. The final ledger update never changes the media authority.
pub(super) fn telephone_route_ack_capture(
    store: &Store,
    c: &Connection,
    proof: &Arc<AuthorityGuardSet>,
    origin: &crate::TelephoneMediaOrigin,
    recorded_at: i64,
) -> Result<(Key, Capture)> {
    let (key, required, until) = origin.publication_ack_facts(store, c)?;
    if !store.authority_covers(proof, &required) {
        return Err(Error::forbidden());
    }
    let old = row_snapshot(c, Table::Operations, &[Value::Text(key.record.clone())])?
        .ok_or_else(Error::forbidden)?;
    let mut new = old.clone();
    let revision = integer(&old, "revision")?;
    if revision >= 9_007_199_254_740_990 {
        return Err(Error::forbidden());
    }
    new.set("state", Value::Text("completed".into()))?;
    new.set("result_json", Value::Text(key.expected.clone()))?;
    new.set("updated_at", Value::Integer(recorded_at))?;
    new.set("revision", Value::Integer(revision + 1))?;
    Ok((
        key,
        Capture {
            rows: vec![Transition::new(c, Some(&old), Some(&new))?],
            until: Some(until),
        },
    ))
}

pub(super) use telephone_programme::{
    capture_begin as telephone_programme_begin,
    capture_observation as telephone_programme_observation,
    capture_private_phase as telephone_programme_private_phase,
    capture_publication as telephone_programme_publication,
};

pub(super) fn matches(
    active: &Active,
    action: &str,
    record: &str,
    effect: Option<&str>,
    phase: Option<&str>,
    expected: Option<&str>,
    attempt: Option<&str>,
    revision: Option<i64>,
) -> bool {
    let Some(capture) = &active.scoped_capture else {
        return false;
    };
    if action == "scoped-row-active" {
        return phase == Some("scoped-handoff")
            && expected.is_none()
            && attempt.is_none()
            && revision.is_none()
            && capture.until.is_none_or(|until| crate::now() < until)
            && capture
                .rows
                .iter()
                .any(|row| record == row.table.name() && effect == Some(row.action));
    }
    action == "scoped-row"
        && phase == Some("scoped-handoff")
        && attempt.is_none()
        && revision.is_none()
        && capture.until.is_none_or(|until| crate::now() < until)
        && capture.rows.iter().any(|row| {
            record == row.table.name()
                && effect == Some(row.action)
                && expected == Some(row.tuple.as_str())
        })
}

impl Purpose {
    fn phase(self) -> &'static str {
        match self {
            Self::FinalReady => "scoped-final-ready",
            Self::OriginalRetire => "scoped-original-retire",
            Self::ReplacementRetire => "scoped-replacement-retire",
        }
    }
    fn cleanup(self) -> bool {
        matches!(self, Self::OriginalRetire | Self::ReplacementRetire)
    }
}
fn text<'a>(row: &'a Row, column: &str) -> Result<&'a str> {
    match row.get(column)? {
        Value::Text(value) => Ok(value),
        _ => Err(Error::forbidden()),
    }
}
fn integer(row: &Row, column: &str) -> Result<i64> {
    match row.get(column)? {
        Value::Integer(value) => Ok(*value),
        _ => Err(Error::forbidden()),
    }
}
/// The operation and its physical source must identify the same live
/// owner and tenant. The guarded topology append checks this base again.
fn next_topology(c: &Connection, root: &Row, source: &Row, cid: &str, sid: &str) -> Result<u64> {
    let tenant = text(root, "tenant_id")?;
    if text(root, "conversation_id")? != cid
        || text(root, "session_id")? != sid
        || text(root, "connection_id")? != text(source, "id")?
        || text(source, "session_id")? != sid
        || text(source, "tenant_id")? != tenant
    {
        return Err(Error::forbidden());
    }
    let owner = crate::audience::session_runtime(c)?;
    let pid = text(source, "participant_id")?;
    let epoch =
        u64::try_from(integer(source, "membership_epoch")?).map_err(|_| Error::forbidden())?;
    let identity = text(source, "identity_id")?;
    owner
        .memberships
        .next_topology(cid, sid, tenant, pid, epoch, identity)
}

fn changed_only(old: &Row, new: &Row, allowed: &[&str]) -> bool {
    old.table == new.table
        && old
            .table
            .columns()
            .iter()
            .zip(old.values.iter().zip(&new.values))
            .all(|(name, (a, b))| a == b || allowed.contains(name))
}
struct Facts {
    conversation: String,
    session: String,
    revision: i64,
    /// FinalReady only: the allocation, start and commit held in memory,
    /// which the plan writes, already confirmed, before the public rows.
    protected_setup: Vec<&'static str>,
    setup: Vec<(
        &'static str,
        crate::transitions::native_replacements::setup_memory::Step,
    )>,
    /// FinalReady only: the commit's audience capture and each retained
    /// connection's exact readiness change it records.
    audience: Option<crate::transitions::native_replacements::setup_memory::FinalAudience>,
}
fn plan_facts(store: &Store, c: &Connection, p: &Plan<'_>) -> Result<Facts> {
    for id in [&p.key.record, &p.key.attempt, &p.key.effect] {
        connect_protocol::transitions::id(id).map_err(|_| Error::forbidden())?;
    }
    if p.key.phase != p.purpose.phase()
        || p.key.runtime != store.runtime_epoch()
        || !store.require_runtime_owner()?.current()
        || p.key.stage != Stage::Confirm
        || p.until.is_some_and(|until| crate::now() >= until)
    {
        return Err(Error::forbidden());
    }
    if p.purpose.cleanup() {
        if p.candidate.is_some() || p.until.is_some() {
            return Err(Error::forbidden());
        }
        let original = p.purpose == Purpose::OriginalRetire;
        let row:Option<(String,String,i64)>=c.query_row(
            "SELECT o.conversation_id,o.session_id,o.revision FROM native_admission_sources n JOIN operations o ON o.record_id=n.operation_record_id JOIN operation_effects e ON e.id=n.effect_id AND e.operation_record_id=o.record_id WHERE o.record_id=?1 AND o.state='completed' AND o.tombstoned=0 AND n.effect_started=1 AND n.attempt_id=?2 AND n.effect_id=?3 AND n.attempt_runtime=?4 AND n.connection_id=?5 AND e.state='confirmed' AND ((?6 AND EXISTS(SELECT 1 FROM native_offer_operations original WHERE original.operation_record_id=o.record_id)) OR (NOT ?6 AND EXISTS(SELECT 1 FROM native_replacement_lifetimes replacement WHERE replacement.operation_record_id=o.record_id)))",
            rusqlite::params![p.key.record,p.key.attempt,p.key.effect,p.key.runtime,p.source,original],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?)),
        ).optional().map_err(|_|Error::storage())?;
        let (conversation, session, revision) = row.ok_or_else(Error::forbidden)?;
        return Ok(Facts {
            conversation,
            session,
            revision,
            setup: Vec::new(),
            protected_setup: Vec::new(),
            audience: None,
        });
    }
    let candidate = p.candidate.as_ref().ok_or_else(Error::forbidden)?;
    if candidate == &p.source || p.until.is_none() {
        return Err(Error::forbidden());
    }
    let Witness::Ready(captured) = &p.witness else {
        return Err(Error::forbidden());
    };
    let mut setup = crate::transitions::native_replacements::setup_steps::setup_for_switch_over(
        store,
        &p.key.record,
    )?;
    // Derive the same sealed values independently from the held originals.
    // A projection plan cannot replace or repair missing setup evidence.
    let mut protected_setup = Vec::new();
    for (phase, step) in &mut setup {
        let (expected, object) = crate::protected_sdp::replacement::protected(
            c,
            &p.key.record,
            phase,
            &step.attempt,
            &step.effect,
            &step.expected,
            false,
        )?;
        if object.is_some() {
            protected_setup.push(*phase);
        }
        step.expected = expected;
    }
    // The current operation, and in the same read the commit's rows: when
    // held in memory the plan writes them, so none may exist yet; else the
    // rows must already record the exact capture.
    const CURRENT: &str =
        "SELECT o.conversation_id,o.session_id,o.revision,min(o.expires_at,n.expires_at),";
    const WHERE: &str = " FROM operations o JOIN native_replacements n ON n.operation_record_id=o.record_id WHERE o.record_id=?1 AND o.command_type='connection.replace' AND o.state='preparing' AND o.cancel_requested=0 AND o.tombstoned=0 AND o.connection_id=?2 AND n.candidate_connection_id=?3 AND n.runtime_epoch=?4 AND n.reservation_id=?5 AND n.plan_digest=?6 AND o.worker_runtime=?7 AND o.lease_owner=n.reservation_id AND o.lease_expires_at=n.expires_at AND o.expires_at>?8 AND n.expires_at>?8";
    let map = |r: &rusqlite::Row<'_>| -> rusqlite::Result<(String, String, i64, i64, bool)> {
        Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?))
    };
    let now = crate::now();
    let row: Option<(String, String, i64, i64, bool)> = if setup.is_empty() {
        let sql = format!("{CURRENT}EXISTS(SELECT 1 FROM native_replacement_steps s JOIN operation_effects e ON e.id=s.effect_id AND e.operation_record_id=s.operation_record_id WHERE s.operation_record_id=?1 AND s.phase='commit' AND s.attempt_id=?9 AND s.effect_id=?10 AND s.started=1 AND s.observation_json=?12 AND e.state='confirmed' AND e.observation_json=?11){WHERE}");
        c.prepare_cached(&sql)
            .and_then(|mut q| {
                q.query_row(
                    rusqlite::params![
                        p.key.record,
                        p.source,
                        candidate,
                        p.key.runtime,
                        p.key.reservation,
                        p.key.digest,
                        store.transition_runtime,
                        now,
                        p.key.attempt,
                        p.key.effect,
                        p.key.expected,
                        captured.commit_ledger_observation()
                    ],
                    map,
                )
                .optional()
            })
            .map_err(|_| Error::storage())?
    } else {
        // Memory must hold this exact confirmed commit.
        let [(_, allocate), (_, start), (_, commit)] = setup.as_slice() else {
            return Err(Error::forbidden());
        };
        if !commit.confirmed(
            &p.key.attempt,
            &p.key.effect,
            &p.key.expected,
            captured.commit_ledger_observation(),
        ) {
            return Err(Error::forbidden());
        }
        let sql = format!("{CURRENT}NOT EXISTS(SELECT 1 FROM native_replacement_steps WHERE operation_record_id=?1 AND phase IN ('allocate','start','commit')) AND NOT EXISTS(SELECT 1 FROM operation_effects WHERE id IN (?9,?10,?11) OR (operation_record_id=?1 AND provider IN ('native-replacement-allocate','native-replacement-start','native-replacement-commit'))) AND NOT EXISTS(SELECT 1 FROM native_replacement_steps WHERE attempt_id IN (?12,?13,?14) OR effect_id IN (?9,?10,?11)){WHERE}");
        c.prepare_cached(&sql)
            .and_then(|mut q| {
                q.query_row(
                    rusqlite::params![
                        p.key.record,
                        p.source,
                        candidate,
                        p.key.runtime,
                        p.key.reservation,
                        p.key.digest,
                        store.transition_runtime,
                        now,
                        allocate.effect,
                        start.effect,
                        commit.effect,
                        allocate.attempt,
                        start.attempt,
                        commit.attempt
                    ],
                    map,
                )
                .optional()
            })
            .map_err(|_| Error::storage())?
    };
    let (conversation, session, revision, cutoff, phase_ok) = row.ok_or_else(Error::forbidden)?;
    if p.until.is_none_or(|until| until > cutoff) {
        return Err(Error::forbidden());
    }
    if !phase_ok {
        return Err(Error::forbidden());
    }
    let audience = captured.final_ready_audience(store, c)?;
    Ok(Facts {
        conversation,
        session,
        revision,
        setup,
        protected_setup,
        audience,
    })
}
fn validate_transition(p: &Plan<'_>, f: &Facts, t: &Transition) -> Result<()> {
    let row = &t.new;
    let fail = || Error::forbidden();
    let owned_connection = |id: &str| id == p.source || p.candidate.as_deref() == Some(id);
    let column_changes = match t.table {
        Table::TelephoneReplacementPhases
        | Table::TelephoneReplacementResources
        | Table::TelephoneReplacementCommits
        | Table::TelephoneRoutePublications
        | Table::TelephoneConnectionLifetimes => return Err(Error::forbidden()),
        Table::Operations => {
            if text(row, "record_id")? != p.key.record {
                return Err(fail());
            }
            if p.purpose == Purpose::FinalReady {
                vec![
                    "state",
                    "result_json",
                    "lease_owner",
                    "lease_expires_at",
                    "worker_runtime",
                    "worker_generation",
                    "revision",
                    "updated_at",
                ]
            } else if p.purpose.cleanup() {
                vec![
                    "lease_owner",
                    "lease_expires_at",
                    "worker_runtime",
                    "worker_generation",
                ]
            } else {
                vec!["revision", "updated_at"]
            }
        }
        Table::Effects => {
            // Only the held steps, inserted already confirmed.
            let id = text(row, "id")?;
            let (phase, step) = f
                .setup
                .iter()
                .find(|(_, s)| s.effect == id)
                .ok_or_else(fail)?;
            if p.purpose != Purpose::FinalReady
                || f.protected_setup.contains(phase)
                || t.old.is_some()
                || text(row, "operation_record_id")? != p.key.record
                || text(row, "provider")? != format!("native-replacement-{phase}")
                || text(row, "correlation_key")? != id
                || text(row, "idempotency_mode")? != "none"
                || text(row, "state")? != "confirmed"
                || integer(row, "attempt")? != 1
                || integer(row, "submission_generation")? != 1
                || row.get("provider_ref")? != &Value::Null
                || row.get("compensates_effect_id")? != &Value::Null
                || text(row, "observation_json")? != step.expected
            {
                return Err(fail());
            }
            vec![]
        }
        Table::ReplacementSteps => {
            let phase = text(row, "phase")?;
            let (_, step) = f
                .setup
                .iter()
                .find(|(name, _)| *name == phase)
                .ok_or_else(fail)?;
            if p.purpose != Purpose::FinalReady
                || f.protected_setup.contains(&phase)
                || t.old.is_some()
                || text(row, "operation_record_id")? != p.key.record
                || text(row, "attempt_id")? != step.attempt
                || text(row, "effect_id")? != step.effect
                || integer(row, "started")? != 1
                || step.observation.as_deref() != Some(text(row, "observation_json")?)
            {
                return Err(fail());
            }
            vec![]
        }
        Table::Audiences => {
            let audience = f.audience.as_ref().ok_or_else(fail)?;
            if p.purpose != Purpose::FinalReady
                || t.old.is_some()
                || text(row, "operation_record_id")? != p.key.record
                || text(row, "phase")? != "commit"
                || text(row, "effect_id")? != p.key.effect
                || text(row, "runtime_epoch")? != p.key.runtime
                || text(row, "capture_json")? != audience.json
            {
                return Err(fail());
            }
            vec![]
        }
        Table::Connections
            if p.purpose == Purpose::FinalReady && !owned_connection(text(row, "id")?) =>
        {
            // A retained live connection's stream revision, exactly as the
            // sealed audience capture recorded it, and nothing else.
            let audience = f.audience.as_ref().ok_or_else(fail)?;
            let old = t.old.as_ref().ok_or_else(fail)?;
            let exact = audience.connections.iter().any(|(id, before, after)| {
                text(row, "id").is_ok_and(|v| v == id)
                    && text(old, "readiness_json").is_ok_and(|v| v == before)
                    && text(row, "readiness_json").is_ok_and(|v| v == after)
            });
            if !exact || text(row, "session_id")? != f.session {
                return Err(fail());
            }
            vec!["readiness_json"]
        }
        Table::Connections => {
            if !owned_connection(text(row, "id")?) || text(row, "session_id")? != f.session {
                return Err(fail());
            }
            vec![
                "generation",
                "replaces",
                "state",
                "revision",
                "observed_runtime_id",
                "observed_at",
                "readiness_json",
            ]
        }
        Table::Offers => {
            if p.purpose != Purpose::FinalReady
                || p.candidate.as_deref() != Some(text(row, "connection_id")?)
            {
                return Err(fail());
            }
            vec![
                "runtime_connection_id",
                "operation_id",
                "credential_id",
                "offer_json",
                "created_at",
            ]
        }
        Table::NativeConnectionLifetimes => {
            if !owned_connection(text(row, "connection_id")?) {
                return Err(fail());
            }
            if t.old.is_none()
                && (p.purpose != Purpose::FinalReady
                    || text(row, "operation_record_id")? != p.key.record
                    || p.candidate.as_deref() != Some(text(row, "connection_id")?)
                    || integer(row, "retired")? != 0)
            {
                return Err(fail());
            }
            vec!["retired"]
        }
        Table::NativeReplacementLifetimes => {
            if p.purpose != Purpose::FinalReady
                || t.old.is_some()
                || text(row, "operation_record_id")? != p.key.record
                || text(row, "attempt_id")? != p.key.attempt
                || text(row, "effect_id")? != p.key.effect
                || text(row, "attempt_runtime")? != p.key.runtime
            {
                return Err(fail());
            }
            vec![]
        }
    };
    if let Some(old) = &t.old {
        if !changed_only(old, row, &column_changes) {
            return Err(fail());
        }
        match t.table {
            Table::Connections if owned_connection(text(row, "id")?) => {
                let retiring = text(row, "id")? == p.source;
                if retiring {
                    if text(row, "state")? != "retired"
                        || !["ready", "active", "held"].contains(&text(old, "state")?)
                        || integer(row, "generation")?
                            != integer(old, "generation")?
                                .checked_add(1)
                                .ok_or_else(fail)?
                        || integer(row, "revision")?
                            != integer(old, "revision")?.checked_add(1).ok_or_else(fail)?
                        || ["observed_runtime_id", "observed_at", "readiness_json"]
                            .iter()
                            .any(|k| !row.get(k).is_ok_and(|v| v == &Value::Null))
                        || row.get("replaces")? != old.get("replaces")?
                    {
                        return Err(fail());
                    }
                } else if text(old, "state")? != "retired"
                    || text(row, "state")? != "ready"
                    || text(row, "replaces")? != p.source
                {
                    return Err(fail());
                }
            }
            Table::NativeConnectionLifetimes => {
                if integer(row, "retired")? != 1 {
                    return Err(fail());
                }
            }
            _ => {}
        }
    } else if !matches!(
        (p.purpose, t.table),
        (
            Purpose::FinalReady,
            Table::Effects
                | Table::ReplacementSteps
                | Table::Audiences
                | Table::Connections
                | Table::Offers
                | Table::NativeConnectionLifetimes
                | Table::NativeReplacementLifetimes
        )
    ) {
        return Err(fail());
    }
    Ok(())
}
fn witness_facts(
    store: &Store,
    c: &Connection,
    proof: &Arc<AuthorityGuardSet>,
    plan: &Plan<'_>,
    resolved_ready: Option<(&crate::NativeReplacementCommitted, WitnessFacts)>,
) -> Result<WitnessFacts> {
    let facts = if let Some((captured, facts)) = resolved_ready {
        match (&plan.witness, plan.purpose) {
            (Witness::Ready(actual), Purpose::FinalReady) if std::ptr::eq(captured, *actual) => {
                facts
            }
            _ => return Err(Error::forbidden()),
        }
    } else {
        match (&plan.witness, plan.purpose) {
            (Witness::Ready(capture), Purpose::FinalReady) => {
                capture.scoped_final_ready_facts(store, c, proof)?
            }
            (Witness::OriginalRetire(lease), Purpose::OriginalRetire) => {
                lease.scoped_original_retire_facts(store, c)?
            }
            (Witness::ReplacementRetire(origin), Purpose::ReplacementRetire) => {
                origin.scoped_replacement_retire_facts(store, c)?
            }
            _ => return Err(Error::forbidden()),
        }
    };
    if facts.record != plan.key.record
        || facts.runtime != plan.key.runtime
        || facts.source != plan.source
        || facts.candidate != plan.candidate
        || facts
            .attempt
            .as_ref()
            .is_some_and(|v| v != &plan.key.attempt)
        || facts.effect.as_ref().is_some_and(|v| v != &plan.key.effect)
        || facts
            .expected
            .as_ref()
            .is_some_and(|v| v != &plan.key.expected)
        || facts.reservation.as_deref().unwrap_or("") != plan.key.reservation
        || facts.digest.as_deref().unwrap_or("") != plan.key.digest
        || match (facts.until, plan.until) {
            (Some(actual), Some(planned)) => planned > actual || crate::now() >= planned,
            (None, None) => false,
            _ => true,
        }
    {
        return Err(Error::forbidden());
    }
    Ok(facts)
}
/// Closed publication values only: no SQL handle, callback, or authority facts.
/// The fixed owner planner and strict validator bind these to the same capture.
#[derive(Clone)]
pub(crate) struct ReadyPlanInputs {
    pub descriptor: serde_json::Value,
    pub intent: connect_protocol::connection_control::OfferIntent,
    pub readiness: String,
    pub result: serde_json::Value,
    pub topology: u64,
    pub recorded_at: i64,
    pub hint_until: i64,
}
impl State {
    /// Derive fresh Ready facts once, then invoke only the fixed read-only owner
    /// planner. No caller closure, reusable facts, or preview token is accepted.
    pub(crate) fn native_final_ready_mutation_ledger<'a>(
        self: &Arc<Self>,
        store: &Store,
        c: &'a Connection,
        proof: &Arc<AuthorityGuardSet>,
        captured: &crate::NativeReplacementCommitted,
        inputs: ReadyPlanInputs,
    ) -> Result<Option<(Permit<'a>, i64)>> {
        if !Arc::ptr_eq(self, &store.authority_writer_boundary)
            || c.is_autocommit()
            || c.transaction_state(Some(rusqlite::DatabaseName::Main))
                .map_err(|_| Error::storage())?
                != rusqlite::TransactionState::Write
        {
            return Err(Error::forbidden());
        }
        {
            let slot = self.slot.lock().map_err(|_| Error::storage())?;
            if !slot.active
                || slot.failed
                || slot.connection != c as *const Connection as usize
                || slot.birth.is_some()
                || slot.phase_ledger.is_some()
                || slot.history.is_some()
            {
                return Err(Error::forbidden());
            }
        }
        let witness = match captured.scoped_final_ready_facts(store, c, proof) {
            Ok(facts) => facts,
            Err(error)
                if matches!(
                    error.code.as_str(),
                    "forbidden" | "unauthorized" | "conflict" | "not-ready"
                ) =>
            {
                return Ok(None)
            }
            Err(error) => return Err(error),
        };
        #[cfg(test)]
        crate::scoped_phase_timing::mark("scoped-ready-current-witness");
        let plan = match captured.scoped_final_ready_plan(store, c, &witness, inputs) {
            Ok(plan) => plan,
            Err(error) if matches!(error.code.as_str(), "forbidden" | "conflict") => {
                return Ok(None)
            }
            Err(error) => return Err(error),
        };
        let until = plan.until.ok_or_else(Error::forbidden)?;
        #[cfg(test)]
        crate::scoped_phase_timing::mark("scoped-ready-pure-plan");
        self.scoped_mutation_ledger_impl(store, c, proof, plan, Some((captured, witness)))
            .map(|permit| Some((permit, until)))
    }
    /// General/test callers still independently derive their opaque witness.
    pub(crate) fn native_scoped_mutation_ledger<'a>(
        self: &Arc<Self>,
        store: &Store,
        c: &'a Connection,
        proof: &Arc<AuthorityGuardSet>,
        plan: Plan<'_>,
    ) -> Result<Permit<'a>> {
        self.scoped_mutation_ledger_impl(store, c, proof, plan, None)
    }
    /// The plan is complete before installation. SQLite callbacks only compare
    /// immutable bytes; no SQL, guard acquisition, or policy refresh occurs there.
    fn scoped_mutation_ledger_impl<'a>(
        self: &Arc<Self>,
        store: &Store,
        c: &'a Connection,
        proof: &Arc<AuthorityGuardSet>,
        plan: Plan<'_>,
        resolved_ready: Option<(&crate::NativeReplacementCommitted, WitnessFacts)>,
    ) -> Result<Permit<'a>> {
        let tag = c as *const Connection as usize;
        let available = |slot: &Slot| {
            slot.active
                && !slot.failed
                && slot.connection == tag
                && slot.birth.is_none()
                && slot.phase_ledger.is_none()
        };
        if !Arc::ptr_eq(self, &store.authority_writer_boundary)
            || c.is_autocommit()
            || c.transaction_state(Some(rusqlite::DatabaseName::Main))
                .map_err(|_| Error::storage())?
                != rusqlite::TransactionState::Write
            || !available(&*self.slot.lock().map_err(|_| Error::storage())?)
            || plan.transitions.is_empty()
            || plan.transitions.len() > 128
        {
            return Err(Error::forbidden());
        }
        let facts = plan_facts(store, c, &plan)?;
        #[cfg(test)]
        crate::scoped_phase_timing::mark("scoped-ctor-envelope");
        let witness = witness_facts(store, c, proof, &plan, resolved_ready)?;
        #[cfg(test)]
        crate::scoped_phase_timing::mark("scoped-ctor-opaque-witness");
        strict_validation::validate(store, c, &plan, &facts)?;
        #[cfg(test)]
        crate::scoped_phase_timing::mark("scoped-ctor-strict-validation");
        let mut required = crate::authority_admission::conversation_scopes(
            c,
            &facts.conversation,
            AuthorityMode::Read,
        )?;
        required.extend(witness.required);
        required.extend(plan.required.iter().cloned());
        required.push(AuthorityScope::record(
            &plan.key.record,
            AuthorityMode::Write,
        )?);
        required.push(AuthorityScope::connection(
            &plan.source,
            AuthorityMode::Write,
        )?);
        if let Some(candidate) = &plan.candidate {
            // FinalReady independently derives the exact installed continuation.
            let candidate_mode = if matches!(
                (&plan.witness, plan.purpose),
                (Witness::Ready(_), Purpose::FinalReady)
            ) {
                AuthorityMode::Read
            } else {
                AuthorityMode::Write
            };
            required.push(AuthorityScope::connection(candidate, candidate_mode)?);
        }
        if !store.authority_covers(proof, &required) {
            return Err(Error::forbidden());
        }
        #[cfg(test)]
        crate::scoped_phase_timing::mark("scoped-ctor-complete-coverage");
        let mut rows: BTreeMap<(Table, String), Row> = BTreeMap::new();
        for transition in &plan.transitions {
            validate_transition(&plan, &facts, transition)?;
            let key = transition.new.key()?;
            // Encoded as SQLite would, without a statement for plain values.
            let encoded_key = encoding::row(c, &key)?;
            let identity = (transition.table, encoded_key);
            let previous = if let Some(row) = rows.get(&identity) {
                Some(row.clone())
            } else if plan.purpose == Purpose::FinalReady
                && transition.old.is_none()
                && matches!(transition.table, Table::Effects | Table::ReplacementSteps)
                && !facts.setup.is_empty()
            {
                // The held setup's absence was read once with the facts, and
                // each insert's primary key refuses a duplicate.
                None
            } else {
                row_snapshot(c, transition.table, &key)?
            };
            if previous.as_ref().map(|r| row_tuple(c, r)).transpose()?
                != transition
                    .old
                    .as_ref()
                    .map(|r| row_tuple(c, r))
                    .transpose()?
            {
                return Err(Error::forbidden());
            }
            rows.insert(identity, transition.new.clone());
        }
        #[cfg(test)]
        crate::scoped_phase_timing::mark("scoped-ctor-typed-current-chain");
        let mut slot = self.slot.lock().map_err(|_| Error::storage())?;
        if !available(&slot)
            || c.is_autocommit()
            || plan.until.is_some_and(|until| crate::now() >= until)
        {
            return Err(Error::forbidden());
        }
        let nonce = slot
            .next_birth_nonce
            .checked_add(1)
            .ok_or_else(Error::storage)?;
        // The permit must end before COMMIT. Pin the complete actual mixed
        // proof to the SQL Unit too, so dropping permit/caller Arcs cannot
        // release any affected Writer or retained Reader before transaction end.
        // Unit::finish releases these outside this mutex after commit/rollback.
        if !slot.proofs.iter().any(|held| Arc::ptr_eq(held, proof)) {
            if slot.proofs.len() >= 32 {
                return Err(Error::new(
                    "capacity-exceeded",
                    "SQL mutation proof capacity exceeded",
                ));
            }
            slot.proofs.push(proof.clone());
        }
        slot.next_birth_nonce = nonce;
        slot.phase_ledger = Some(Active {
            key: plan.key,
            nonce,
            root_revision: facts.revision,
            reservation_root: None,
            candidate_audience: None,
            scoped_capture: Some(Capture {
                rows: plan.transitions,
                until: plan.until,
            }),
            data_control_capture: None,
            _proof: proof.clone(),
        });
        #[cfg(test)]
        crate::scoped_phase_timing::mark("scoped-ctor-slot-installed");
        Ok(Permit {
            state: self.clone(),
            nonce,
            _connection: std::marker::PhantomData,
        })
    }
}

#[cfg(test)]
mod typed_tuple_tests;

#[test]
fn immediate_transaction_rereads_present_and_absent_rows() {
    use rusqlite::{StatementStatus, TransactionBehavior};
    let mut c = Connection::open_in_memory().unwrap();
    c.execute(
        "CREATE TABLE telephone_route_publications(operation_record_id TEXT PRIMARY KEY, result_json TEXT)",
        [],
    ).unwrap();
    let tx = c
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .unwrap();
    let table = Table::TelephoneRoutePublications;
    let sql = r#"SELECT "operation_record_id","result_json" FROM "telephone_route_publications" WHERE "operation_record_id" IS ?1"#;
    let runs = || {
        tx.prepare_cached(sql)
            .unwrap()
            .get_status(StatementStatus::Run)
    };
    let keys = [Value::Text("record".into())];
    let read = || row_snapshot(&tx, table, &keys).unwrap();
    let before = runs();
    assert!(read().is_none());
    assert!(read().is_none());
    assert_eq!(runs(), before + 2);
    tx.execute(
        "INSERT INTO telephone_route_publications VALUES ('record','{}')",
        [],
    )
    .unwrap();
    for _ in 0..2 {
        assert_eq!(read().unwrap().values[1], Value::Text("{}".into()));
    }
    assert_eq!(runs(), before + 4);
    assert!(row_snapshot(&tx, table, &[]).is_err());
    assert_eq!(runs(), before + 4);
}
