//! Exact immutable SQL plans built only after the original phase checks.
use super::*;
use crate::authority_writer_boundary::phase_ledger::scoped::{
    self, Plan, Purpose, Row, Table, Transition, Witness,
};
use crate::authority_writer_boundary::phase_ledger::{Key, Stage};
use rusqlite::types::Value;

fn text(value: impl Into<String>) -> Value {
    Value::Text(value.into())
}
fn number(value: u64) -> Result<Value> {
    i64::try_from(value)
        .map(Value::Integer)
        .map_err(|_| Error::forbidden())
}
fn row(c: &Connection, table: Table, id: &str) -> Result<Row> {
    scoped::row_snapshot(c, table, &[text(id)])?.ok_or_else(Error::forbidden)
}
fn integer(row: &Row, column: &str) -> Result<i64> {
    match row.get(column)? {
        Value::Integer(value) => Ok(*value),
        _ => Err(Error::forbidden()),
    }
}
fn append(c: &Connection, all: &mut Vec<Transition>, old: Option<&Row>, new: &Row) -> Result<()> {
    all.push(Transition::new(c, old, Some(new))?);
    Ok(())
}
/// The held allocation, start and commit, each as one confirmed effect and
/// one observed step: exactly what `write_confirmed_setup` inserts.
fn switch_over_setup(
    store: &Store,
    c: &Connection,
    record: &str,
    all: &mut Vec<Transition>,
) -> Result<()> {
    for (phase, step) in
        crate::transitions::native_replacements::setup_steps::setup_for_switch_over(store, record)?
    {
        let observation = step.observation.clone().ok_or_else(Error::forbidden)?;
        let (expected, protected) = crate::protected_sdp::replacement::protected(
            c,
            record,
            phase,
            &step.attempt,
            &step.effect,
            &step.expected,
            true,
        )?;
        // Signed setup owns protected media and its exact observation.
        // The SQL plan must contain only rows that will actually be written.
        if protected.is_some() {
            continue;
        }
        let effect = Row::new(
            Table::Effects,
            vec![
                text(&step.effect),
                text(record),
                text(format!("native-replacement-{phase}")),
                text(&step.effect),
                text("none"),
                text("confirmed"),
                Value::Integer(1),
                Value::Null,
                text(expected),
                Value::Integer(1),
                Value::Null,
            ],
        )?;
        append(c, all, None, &effect)?;
        let observed = Row::new(
            Table::ReplacementSteps,
            vec![
                text(record),
                text(phase),
                text(&step.attempt),
                text(&step.effect),
                Value::Integer(1),
                text(observation),
            ],
        )?;
        append(c, all, None, &observed)?;
    }
    Ok(())
}

/// Only current known public Ready with a fresh absent candidate enters this
/// plan. Claimed/private/stopped/successor/Unknown cases keep the original broad
/// metadata Writer; actual Core work is never repeated by either path.
pub(super) fn ready_plan<'a>(
    store: &Store,
    c: &Connection,
    p: &Projection,
    captured: &'a NativeReplacementCommitted,
    required: Vec<AuthorityScope>,
    until: i64,
    descriptor: &serde_json::Value,
    intent: &connect_protocol::connection_control::OfferIntent,
    readiness: &str,
    result: &serde_json::Value,
    topology: u64,
    at: i64,
) -> Result<Plan<'a>> {
    let root = row(c, Table::Operations, &p.record)?;
    if root.get("state")? != &text("preparing") {
        return Err(Error::forbidden());
    }
    let source = match root.get("connection_id")? {
        Value::Text(value) => value.clone(),
        _ => return Err(Error::forbidden()),
    };
    let target = &p.facts.target;
    let candidate = &target.connection.connection_id;
    if scoped::row_snapshot(c, Table::Connections, &[text(candidate)])?.is_some()
        || scoped::row_snapshot(c, Table::Offers, &[text(candidate)])?.is_some()
    {
        return Err(Error::forbidden());
    }
    let source_before = row(c, Table::Connections, &source)?;
    let tenant = source_before.get("tenant_id")?.clone();
    let mut all = Vec::new();
    let candidate_row = Row::new(
        Table::Connections,
        vec![
            text(candidate),
            text(&target.connection.session_id),
            text(&target.connection.participant_id),
            number(target.connection.membership_epoch)?,
            text(&target.identity_id),
            tenant,
            text(&target.connection.endpoint_id),
            number(target.connection.generation)?,
            text(&source),
            text("ready"),
            Value::Integer(1),
            text(&p.runtime),
            Value::Integer(at),
            text(readiness),
        ],
    )?;
    append(c, &mut all, None, &candidate_row)?;
    let offer = crate::protected_sdp::replacement::destination(c, &target.identity_id, intent)?;
    let offer_row = Row::new(
        Table::Offers,
        vec![
            text(candidate),
            text(&target.runtime_connection_id),
            text(&intent.operation_id),
            text(
                descriptor["credential_id"]
                    .as_str()
                    .ok_or_else(Error::forbidden)?,
            ),
            text(offer.to_string()),
            Value::Integer(at),
        ],
    )?;
    append(c, &mut all, None, &offer_row)?;
    let source_record: String = c
        .query_row(
            "SELECT operation_record_id FROM current_native_lifetimes WHERE connection_id=?1",
            [&source],
            |r| r.get(0),
        )
        .map_err(|_| Error::storage())?;
    let lifetime = row(c, Table::NativeConnectionLifetimes, &source_record)?;
    if integer(&lifetime, "retired")? == 0 {
        let mut retired = lifetime.clone();
        retired.set("retired", Value::Integer(1))?;
        append(c, &mut all, Some(&lifetime), &retired)?;
    }
    if source_before.get("state")? != &text("retired") {
        let mut retired = source_before.clone();
        retired.set("state", text("retired"))?;
        retired.set(
            "generation",
            Value::Integer(
                integer(&source_before, "generation")?
                    .checked_add(1)
                    .ok_or_else(Error::forbidden)?,
            ),
        )?;
        retired.set(
            "revision",
            Value::Integer(
                integer(&source_before, "revision")?
                    .checked_add(1)
                    .ok_or_else(Error::forbidden)?,
            ),
        )?;
        for column in ["observed_runtime_id", "observed_at", "readiness_json"] {
            retired.set(column, Value::Null)?;
        }
        append(c, &mut all, Some(&source_before), &retired)?;
    }
    // The strict validator independently matches this result to the
    // currently installed Session and the same physical source epoch.
    if result["session_revision"].as_u64() != Some(topology) {
        return Err(Error::forbidden());
    }
    // The held setup and commit, then the commit's audience capture and each
    // retained connection's recorded stream revision, as the capture saw them.
    switch_over_setup(store, c, &p.record, &mut all)?;
    if let Some(audience) = captured.final_ready_audience(store, c)? {
        let captured_row = Row::new(
            Table::Audiences,
            vec![
                text(&p.record),
                text("commit"),
                text(&p.effect),
                text(&p.runtime),
                text(&audience.json),
            ],
        )?;
        append(c, &mut all, None, &captured_row)?;
        for (id, before, after) in &audience.connections {
            let old = row(c, Table::Connections, id)?;
            if old.get("readiness_json")? != &text(before) {
                return Err(Error::forbidden());
            }
            let mut new = old.clone();
            new.set("readiness_json", text(after))?;
            append(c, &mut all, Some(&old), &new)?;
        }
    }
    let mut completed = root.clone();
    for column in ["lease_owner", "lease_expires_at", "worker_runtime"] {
        completed.set(column, Value::Null)?;
    }
    completed.set(
        "worker_generation",
        Value::Integer(
            integer(&root, "worker_generation")?
                .saturating_add(1)
                .min(9_007_199_254_740_991),
        ),
    )?;
    completed.set(
        "revision",
        Value::Integer(
            integer(&root, "revision")?
                .checked_add(1)
                .ok_or_else(Error::forbidden)?,
        ),
    )?;
    completed.set("updated_at", Value::Integer(at))?;
    completed.set("state", text("completed"))?;
    completed.set("result_json", text(result.to_string()))?;
    append(c, &mut all, Some(&root), &completed)?;
    let replacement_lifetime = Row::new(
        Table::NativeReplacementLifetimes,
        vec![
            text(&p.record),
            text(
                descriptor["credential_id"]
                    .as_str()
                    .ok_or_else(Error::forbidden)?,
            ),
            text(descriptor["key_id"].as_str().ok_or_else(Error::forbidden)?),
            text(&target.device_id),
            text(&target.connection.endpoint_id),
            text(&target.connection.participant_id),
            number(target.connection.membership_epoch)?,
            number(target.connection.generation)?,
            text(&p.facts.resources),
            Value::Integer(p.facts.source_expires_at),
            text(&p.runtime),
            text(&p.attempt),
            text(&p.effect),
        ],
    )?;
    append(c, &mut all, None, &replacement_lifetime)?;
    let native_lifetime = Row::new(
        Table::NativeConnectionLifetimes,
        vec![
            text(&p.record),
            text(candidate),
            text(&p.runtime),
            number(target.connection.generation)?,
            Value::Integer(0),
        ],
    )?;
    append(c, &mut all, None, &native_lifetime)?;
    Ok(Plan {
        key: Key {
            record: p.record.clone(),
            phase: "scoped-final-ready",
            attempt: p.attempt.clone(),
            effect: p.effect.clone(),
            expected: p.expected.clone(),
            runtime: p.runtime.clone(),
            reservation: p.reservation.clone(),
            digest: p.hash.clone(),
            stage: Stage::Confirm,
        },
        witness: Witness::Ready(captured),
        purpose: Purpose::FinalReady,
        source,
        candidate: Some(candidate.clone()),
        required,
        until: Some(until),
        transitions: all,
    })
}

pub(super) fn publication_result(
    p: &Projection,
    source: &str,
    retained: &str,
    topology: u64,
    stopped: bool,
) -> Result<serde_json::Value> {
    let target = &p.facts.target;
    let ready: serde_json::Value =
        serde_json::from_str(&p.observation).map_err(|_| Error::storage())?;
    let retired = if stopped {
        vec![source.to_owned(), target.connection.connection_id.clone()]
    } else {
        vec![source.to_owned()]
    };
    Ok(
        serde_json::json!({"activation_state":if stopped{"stopped"}else{"ready"},"retained_connection_ids":[retained],"admitted_connection_ids":[target.connection.connection_id],"retired_connection_ids":retired,"conversation_revision":null,"connection_id":target.connection.connection_id,"replaces":source,"generation":target.connection.generation,"participant_id":target.connection.participant_id,"membership_epoch":target.connection.membership_epoch,"endpoint_id":target.connection.endpoint_id,"device_id":target.device_id,"readiness":if stopped {serde_json::Value::Null}else{ready["readiness"].clone()},"physical_readiness":ready["readiness"],"native_activation":ready["native_activation"],"session_revision":topology}),
    )
}
