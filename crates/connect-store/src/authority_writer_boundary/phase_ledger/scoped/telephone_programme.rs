//! Historical receipt for one already published SIP cut. No serving grant is renewed.
use super::*;
use rusqlite::OptionalExtension;

pub(in super::super) fn capture_observation(
    store: &Store,
    c: &Connection,
    proof: &Arc<AuthorityGuardSet>,
    original: &crate::TelephoneReplacementCommitted,
    programme: &crate::TelephoneProgrammePreparation,
    recorded_at: i64,
) -> Result<(Key, Capture)> {
    let (key, required, audience, revisions) =
        original.programme_observation_facts(store, c, programme)?;
    if !store.authority_covers(proof, &required) {
        return Err(Error::forbidden());
    }
    let record = Value::Text(key.record.clone());
    let mut transitions = Vec::with_capacity(4 + revisions.len());
    let old = row_snapshot(c, Table::TelephoneReplacementCommits, &[record.clone()])?
        .ok_or_else(Error::forbidden)?;
    if text(&old, "attempt_id")? != key.attempt
        || text(&old, "effect_id")? != key.effect
        || !matches!(old.get("observation_json")?, Value::Null)
    {
        return Err(Error::forbidden());
    }
    let mut new = old.clone();
    new.set("observation_json", Value::Text(key.expected.clone()))?;
    new.set("audience_json", Value::Text(audience))?;
    transitions.push(Transition::new(c, Some(&old), Some(&new))?);

    let old = row_snapshot(
        c,
        Table::ReplacementSteps,
        &[record.clone(), Value::Text("commit".into())],
    )?
    .ok_or_else(Error::forbidden)?;
    if !matches!(old.get("observation_json")?, Value::Null) {
        return Err(Error::forbidden());
    }
    let mut new = old.clone();
    new.set("observation_json", Value::Text(key.expected.clone()))?;
    transitions.push(Transition::new(c, Some(&old), Some(&new))?);

    let old = row_snapshot(c, Table::Effects, &[Value::Text(key.effect.clone())])?
        .ok_or_else(Error::forbidden)?;
    let mut new = old.clone();
    new.set("state", Value::Text("confirmed".into()))?;
    transitions.push(Transition::new(c, Some(&old), Some(&new))?);

    for (connection, generation, before, after) in revisions {
        let readiness: Option<String> = c
            .query_row(
                "SELECT json_set(readiness_json,'$.stream_revision',?4) FROM connections
                 WHERE id=?1 AND generation=?2 AND observed_runtime_id=?3 AND state IN ('ready','active')
                 AND json_extract(readiness_json,'$.stream_revision')=?5
                 AND EXISTS(SELECT 1 FROM native_connection_lifetimes l
                     WHERE l.connection_id=connections.id AND l.generation=connections.generation
                       AND l.runtime_epoch=?3 AND l.retired=0)",
                rusqlite::params![connection, generation, key.runtime, after, before],
                |row| row.get(0),
            )
            .optional()
            .map_err(|_| Error::storage())?;
        if let Some(readiness) = readiness {
            let old = row_snapshot(c, Table::Connections, &[Value::Text(connection)])?
                .ok_or_else(Error::forbidden)?;
            let mut new = old.clone();
            new.set("readiness_json", Value::Text(readiness))?;
            transitions.push(Transition::new(c, Some(&old), Some(&new))?);
        }
    }

    let old = row_snapshot(c, Table::Operations, &[record])?.ok_or_else(Error::forbidden)?;
    let revision = integer(&old, "revision")?;
    if revision >= 9_007_199_254_740_990 {
        return Err(Error::forbidden());
    }
    let mut new = old.clone();
    new.set("revision", Value::Integer(revision + 1))?;
    new.set("updated_at", Value::Integer(recorded_at))?;
    transitions.push(Transition::new(c, Some(&old), Some(&new))?);
    Ok((
        key,
        Capture {
            rows: transitions,
            until: None,
        },
    ))
}

pub(in super::super) fn capture_publication(
    c: &Connection,
    key: Key,
    snapshot: &crate::TelephoneConnectionSnapshot,
    result_json: &str,
    recorded_at: i64,
) -> Result<(Key, Capture)> {
    let id = |value: &str| Value::Text(value.to_owned());
    let record = id(&key.record);
    let integer_value = |value| {
        i64::try_from(value)
            .map(Value::Integer)
            .map_err(|_| Error::forbidden())
    };
    let gen = integer_value(snapshot.generation)?;
    let source_gen = i64::try_from(snapshot.source_generation).map_err(|_| Error::forbidden())?;
    let at = Value::Integer(recorded_at);
    let observed: serde_json::Value =
        serde_json::from_str(&key.expected).map_err(|_| Error::storage())?;
    let mut rows = Vec::new();
    let source = row_snapshot(c, Table::Connections, &[id(&snapshot.source_connection_id)])?
        .ok_or_else(Error::forbidden)?;
    let source_generation = integer(&source, "generation")?;
    if source_generation != source_gen && source_generation != source_gen + 1 {
        return Err(Error::forbidden());
    }
    let operation =
        row_snapshot(c, Table::Operations, &[record.clone()])?.ok_or_else(Error::forbidden)?;
    let candidate = Row::new(
        Table::Connections,
        vec![
            id(&snapshot.connection_id),
            id(&snapshot.session_id),
            id(&snapshot.participant_id),
            integer_value(snapshot.membership_epoch)?,
            id(&snapshot.identity_id),
            source.get("tenant_id")?.clone(),
            id(&snapshot.endpoint_id),
            gen.clone(),
            id(&snapshot.source_connection_id),
            id("ready"),
            Value::Integer(1),
            id(&key.runtime),
            at.clone(),
            id(&observed["readiness"].to_string()),
        ],
    )?;
    rows.push(Transition::new(c, None, Some(&candidate))?);
    let offer = Row::new(
        Table::Offers,
        vec![
            id(&snapshot.connection_id),
            id(&snapshot.runtime_connection_id),
            operation.get("operation_id")?.clone(),
            id(&snapshot.route_credential_id),
            id(&serde_json::json!({"transport":"sip","media":snapshot.media}).to_string()),
            at.clone(),
        ],
    )?;
    rows.push(Transition::new(c, None, Some(&offer))?);
    let native_record: Option<String> = c
        .query_row(
            "SELECT operation_record_id FROM native_connection_lifetimes WHERE connection_id=?1",
            [&snapshot.source_connection_id],
            |r| r.get(0),
        )
        .optional()
        .map_err(|_| Error::storage())?;
    if let Some(native_record) = native_record {
        let previous = row_snapshot(c, Table::NativeConnectionLifetimes, &[id(&native_record)])?
            .ok_or_else(Error::forbidden)?;
        let mut retired = previous.clone();
        retired.set("retired", Value::Integer(1))?;
        rows.push(Transition::new(c, Some(&previous), Some(&retired))?);
    }
    if source_generation == source_gen && text(&source, "state")? != "retired" {
        let mut retired = source.clone();
        retired.set("state", id("retired"))?;
        retired.set("generation", Value::Integer(source_generation + 1))?;
        retired.set(
            "revision",
            Value::Integer(integer(&source, "revision")? + 1),
        )?;
        for column in ["observed_runtime_id", "observed_at", "readiness_json"] {
            retired.set(column, Value::Null)?;
        }
        rows.push(Transition::new(c, Some(&source), Some(&retired))?);
    }
    let session = row_snapshot(c, Table::Sessions, &[id(&snapshot.session_id)])?
        .ok_or_else(Error::forbidden)?;
    let revision = integer(&session, "topology_revision")?;
    if revision >= 9_007_199_254_740_990 {
        return Err(Error::forbidden());
    }
    let mut next_session = session.clone();
    next_session.set("topology_revision", Value::Integer(revision + 1))?;
    next_session.set("updated_at", at.clone())?;
    rows.push(Transition::new(c, Some(&session), Some(&next_session))?);

    let mut next_operation = operation.clone();
    if text(&operation, "state")? == "preparing" {
        next_operation.set("state", id("committing"))?;
        rows.push(Transition::new(c, Some(&operation), Some(&next_operation))?);
    }
    let mut relinquished = next_operation.clone();
    for column in ["lease_owner", "lease_expires_at", "worker_runtime"] {
        relinquished.set(column, Value::Null)?;
    }
    relinquished.set(
        "worker_generation",
        Value::Integer(
            (integer(&next_operation, "worker_generation")? + 1).min(9_007_199_254_740_991),
        ),
    )?;
    rows.push(Transition::new(
        c,
        Some(&next_operation),
        Some(&relinquished),
    )?);
    let revision = integer(&relinquished, "revision")?;
    if revision >= 9_007_199_254_740_990 {
        return Err(Error::forbidden());
    }
    let mut updated = relinquished.clone();
    updated.set("revision", Value::Integer(revision + 1))?;
    updated.set("updated_at", at)?;
    rows.push(Transition::new(c, Some(&relinquished), Some(&updated))?);

    // The durable result is assembled by the projection from this exact next
    // topology revision and the already confirmed original observation.
    let route = Row::new(
        Table::TelephoneRoutePublications,
        vec![record.clone(), id(result_json)],
    )?;
    rows.push(Transition::new(c, None, Some(&route))?);
    let lifetime = Row::new(
        Table::TelephoneConnectionLifetimes,
        vec![
            record,
            id(&snapshot.connection_id),
            id(&key.runtime),
            gen,
            Value::Integer(0),
        ],
    )?;
    rows.push(Transition::new(c, None, Some(&lifetime))?);
    if let Some(previous) = row_snapshot(
        c,
        Table::SessionReconnectBoundaries,
        &[id(&snapshot.session_id)],
    )? {
        if previous.get("lost_at_millis")? != &Value::Null {
            let mut connected = previous.clone();
            connected.set("lost_at_millis", Value::Null)?;
            connected.set("deadline_millis", Value::Null)?;
            rows.push(Transition::new(c, Some(&previous), Some(&connected))?);
        }
    }
    Ok((key, Capture { rows, until: None }))
}

pub(in super::super) fn capture_begin(
    c: &Connection,
    key: Key,
    descriptor: &str,
    recorded_at: i64,
) -> Result<(Key, Capture)> {
    let id = |value: &str| Value::Text(value.to_owned());
    let record = id(&key.record);
    let effect = id(&key.effect);
    let attempt = id(&key.attempt);
    let mut rows = Vec::with_capacity(6);
    let planned = Row::new(
        Table::Effects,
        vec![
            effect.clone(),
            record.clone(),
            id("native-replacement-commit"),
            effect.clone(),
            id("none"),
            id("prepared"),
            Value::Integer(0),
            Value::Null,
            id(&key.expected),
            Value::Integer(0),
            Value::Null,
        ],
    )?;
    rows.push(Transition::new(c, None, Some(&planned))?);
    let step = Row::new(
        Table::ReplacementSteps,
        vec![
            record.clone(),
            id("commit"),
            attempt.clone(),
            effect.clone(),
            Value::Integer(0),
            Value::Null,
        ],
    )?;
    rows.push(Transition::new(c, None, Some(&step))?);
    let mut started = step.clone();
    started.set("started", Value::Integer(1))?;
    rows.push(Transition::new(c, Some(&step), Some(&started))?);
    let mut submitted = planned.clone();
    submitted.set("state", id("submitting"))?;
    submitted.set("attempt", Value::Integer(1))?;
    submitted.set("submission_generation", Value::Integer(1))?;
    rows.push(Transition::new(c, Some(&planned), Some(&submitted))?);
    let original = Row::new(
        Table::TelephoneReplacementCommits,
        vec![
            record.clone(),
            id(&key.runtime),
            attempt,
            effect,
            id(descriptor),
            Value::Null,
            Value::Null,
        ],
    )?;
    rows.push(Transition::new(c, None, Some(&original))?);
    let old = row_snapshot(c, Table::Operations, &[record])?.ok_or_else(Error::forbidden)?;
    let revision = integer(&old, "revision")?;
    if revision >= 9_007_199_254_740_990 {
        return Err(Error::forbidden());
    }
    let mut new = old.clone();
    new.set("revision", Value::Integer(revision + 1))?;
    new.set("updated_at", Value::Integer(recorded_at))?;
    rows.push(Transition::new(c, Some(&old), Some(&new))?);
    Ok((key, Capture { rows, until: None }))
}

/// A private candidate has no public route. Reserve or settle only this
/// operation's exact effect while keeping the incumbent's reader epochs live.
pub(in super::super) fn capture_private_phase(
    c: &Connection,
    key: Key,
    correlation: Option<&str>,
    audience: Option<&str>,
    recorded_at: i64,
) -> Result<(Key, Capture)> {
    let (table, provider) = match key.phase {
        "allocate" | "start" => (
            Table::ReplacementSteps,
            format!("native-replacement-{}", key.phase),
        ),
        "resources" => (
            Table::TelephoneReplacementResources,
            "telephone-replacement-resources".into(),
        ),
        "attach" | "activate" | "readiness" => (
            Table::TelephoneReplacementPhases,
            format!("telephone-replacement-{}", key.phase),
        ),
        _ => return Err(Error::forbidden()),
    };
    let id = |value: &str| Value::Text(value.to_owned());
    let record = id(&key.record);
    let effect = id(&key.effect);
    let attempt = id(&key.attempt);
    let phase = id(key.phase);
    let runtime = id(&key.runtime);
    let mut rows = Vec::with_capacity(5);
    if key.stage == Stage::Begin {
        let planned = Row::new(
            Table::Effects,
            vec![
                effect.clone(),
                record.clone(),
                id(&provider),
                id(correlation.unwrap_or(&key.effect)),
                id("none"),
                id("prepared"),
                Value::Integer(0),
                Value::Null,
                id(&key.expected),
                Value::Integer(0),
                Value::Null,
            ],
        )?;
        rows.push(Transition::new(c, None, Some(&planned))?);
        let values = match table {
            Table::ReplacementSteps => vec![
                record.clone(),
                phase,
                attempt,
                effect,
                Value::Integer(0),
                Value::Null,
            ],
            Table::TelephoneReplacementResources => vec![
                record.clone(),
                runtime,
                attempt,
                effect,
                id(&key.expected),
                Value::Null,
            ],
            _ => vec![
                record.clone(),
                phase,
                runtime,
                attempt,
                effect,
                Value::Null,
                Value::Null,
            ],
        };
        let step = Row::new(table, values)?;
        rows.push(Transition::new(c, None, Some(&step))?);
        if table == Table::ReplacementSteps {
            let mut started = step.clone();
            started.set("started", Value::Integer(1))?;
            rows.push(Transition::new(c, Some(&step), Some(&started))?);
        }
        let mut submitted = planned.clone();
        submitted.set("state", id("submitting"))?;
        submitted.set("attempt", Value::Integer(1))?;
        submitted.set("submission_generation", Value::Integer(1))?;
        rows.push(Transition::new(c, Some(&planned), Some(&submitted))?);
    } else {
        let mut keys = vec![record.clone()];
        if table != Table::TelephoneReplacementResources {
            keys.push(phase);
        }
        let old = row_snapshot(c, table, &keys)?.ok_or_else(Error::forbidden)?;
        if (table != Table::ReplacementSteps && old.get("runtime_epoch")? != &runtime)
            || old.get("attempt_id")? != &attempt
            || old.get("effect_id")? != &effect
            || old.get("observation_json")? != &Value::Null
        {
            return Err(Error::forbidden());
        }
        let mut new = old.clone();
        new.set("observation_json", id(&key.expected))?;
        if table == Table::TelephoneReplacementPhases {
            new.set("audience_json", audience.map(id).unwrap_or(Value::Null))?;
        }
        rows.push(Transition::new(c, Some(&old), Some(&new))?);
        let old = row_snapshot(c, Table::Effects, &[effect])?.ok_or_else(Error::forbidden)?;
        let mut new = old.clone();
        new.set("state", id("confirmed"))?;
        rows.push(Transition::new(c, Some(&old), Some(&new))?);
    }
    let old = row_snapshot(c, Table::Operations, &[record])?.ok_or_else(Error::forbidden)?;
    let revision = integer(&old, "revision")?;
    if revision >= 9_007_199_254_740_990 {
        return Err(Error::forbidden());
    }
    let mut new = old.clone();
    new.set("revision", Value::Integer(revision + 1))?;
    new.set("updated_at", Value::Integer(recorded_at))?;
    rows.push(Transition::new(c, Some(&old), Some(&new))?);
    Ok((key, Capture { rows, until: None }))
}
