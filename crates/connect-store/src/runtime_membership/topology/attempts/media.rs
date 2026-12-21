//! The installed handoff receipt owns physical revision and audio gate
//! deltas. They can advance only the captured receiver incarnation. A
//! replacement or later independent observation always wins.
use super::*;
use connect_protocol::native_audience::AudienceStreamState;
use rusqlite::OptionalExtension;
use serde_json::Value;

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Shift {
    pub(super) connection: String,
    receiver: String,
    generation: u64,
    base: u64,
    previous: u64,
    revision: u64,
    gates: Vec<AudienceStreamState>,
}

pub(crate) struct Projection {
    pub(crate) connection: String,
    epoch: String,
    generation: u64,
    base: u64,
    revision: u64,
    descriptor: Option<Arc<str>>,
}

pub(crate) type Index = HashMap<String, Arc<Projection>>;

/// Replay occurs before the installation directory is visible. Seed only
/// the actual native stream snapshot at this position of the shared fold.
pub(crate) fn original(
    index: &mut Index,
    id: &str,
    generation: u64,
    epoch: &str,
    revision: u64,
    metadata: Option<&Value>,
) {
    index.insert(
        id.to_owned(),
        Arc::new(Projection {
            connection: id.to_owned(),
            epoch: epoch.to_owned(),
            generation,
            base: revision,
            revision,
            descriptor: metadata.map(|v| Arc::from(v.to_string())),
        }),
    );
}

/// A verified original SIP receive observation advances the same receiver
/// chain used by handoff and return. It never fabricates native descriptors.
pub(crate) fn sip_receive(
    index: &Index,
    id: &str,
    epoch: &str,
    base: u64,
    previous: u64,
    next: u64,
) -> Result<Arc<Projection>> {
    if base == 0
        || previous.checked_add(1) != Some(next)
        || next > 9_007_199_254_740_991
        || index.get(id).map_or(base != previous, |old| {
            !old.covers(1, epoch, base) || old.revision != previous
        })
    {
        return Err(Error::storage());
    }
    Ok(Arc::new(Projection {
        connection: id.into(),
        epoch: epoch.into(),
        generation: 1,
        base,
        revision: next,
        descriptor: None,
    }))
}
pub(crate) fn directory(owner: &InstallationOwnership) -> Result<&RwLock<Index>> {
    Ok(&ledger(owner)?.media)
}

impl Projection {
    /// Tell the Session owner about its own receiver once this is committed.
    pub(crate) fn publish(&self, owner: &InstallationOwnership, session: &str) {
        owner
            .session_offers
            .audience_applied(session, &self.connection, self.base, self.revision);
    }
    fn covers(&self, generation: u64, epoch: &str, base: u64) -> bool {
        self.generation == generation && self.epoch == epoch && self.base == base
    }
}

/// The same generation and current lifetime checks as the adapter's
/// historical recording boundary. No routing privilege comes from a Shift.
pub(crate) fn capture(
    c: &Connection,
    session: &str,
    binding: &Value,
    epoch: &str,
    previous: u64,
    revision: u64,
    gates: &[AudienceStreamState],
) -> Result<Option<Shift>> {
    let text = |name: &str| binding[name].as_str().ok_or_else(Error::storage);
    let id = text("connection_id")?;
    let receiver = text("runtime_connection_id")?;
    let generation = binding["generation"]
        .as_u64()
        .filter(|g| *g > 0)
        .ok_or_else(Error::storage)?;
    if previous.checked_add(1) != Some(revision) || revision > 9_007_199_254_740_991 {
        return Err(Error::storage());
    }
    let (source, record, call) = match binding["source_kind"].as_str() {
        Some("initial-sip" | "private-initial-sip") => {
            if generation != 1
                || revision >= 9_007_199_254_740_991
                || !Store::initial_sip_snapshot_kind_matches(c, binding)?
            {
                return Err(Error::storage());
            }
            (1, text("record_id")?, text("sip_call_id")?)
        }
        Some("established-sip") => {
            Store::check_established_sip_observation(binding)?;
            if generation <= 1 || revision >= 9_007_199_254_740_991 {
                return Err(Error::storage());
            }
            (2, text("record_id")?, text("sip_call_id")?)
        }
        _ => (0, "", ""),
    };
    let held = if source == 0 {
        crate::authority_facts::active_owner(c).and_then(|owner| {
            crate::authority_facts::used_process_state();
            owner
                .session_offers
                .receiver(session, id, generation, receiver)
        })
    } else {
        None
    };
    if let Some(base) = held {
        return Ok((base == previous).then(|| Shift {
            connection: id.into(),
            receiver: receiver.into(),
            generation,
            base,
            previous,
            revision,
            gates: gates.to_vec(),
        }));
    }
    let base:Option<u64> = c.query_row(
        "SELECT json_extract(v.readiness_json,'$.stream_revision') FROM current_native_connections v
         WHERE v.id=?1 AND v.generation=?2 AND v.observed_runtime_id=?3 AND v.state IN ('ready','active')
         AND connect_observed_stream_v1(v.id,v.generation,v.observed_runtime_id,
             json_extract(v.readiness_json,'$.stream_revision'))=?4
         AND CASE ?5
             WHEN 0 THEN EXISTS(SELECT 1 FROM current_native_lifetimes l
               WHERE l.connection_id=v.id AND l.generation=v.generation AND l.runtime_epoch=?3 AND l.retired=0)
             WHEN 1 THEN EXISTS(SELECT 1 FROM issued_initial_telephone_operations p
               JOIN private_execution_operations o ON o.record_id=p.operation_record_id
               JOIN issued_initial_telephone_answers a ON a.operation_record_id=p.operation_record_id
               WHERE p.operation_record_id=?6 AND o.connection_id=v.id AND p.attempt_runtime=?3
                 AND p.runtime_connection_id=?7 AND p.sip_call_id=?8 AND a.accepted=1
                 AND a.connected_at IS NOT NULL AND a.retired_at IS NULL)
             WHEN 2 THEN EXISTS(SELECT 1 FROM telephone_connection_lifetimes l
               JOIN telephone_replacement_commits t ON t.operation_record_id=l.operation_record_id
               JOIN native_replacements n ON n.operation_record_id=l.operation_record_id
               JOIN current_native_effects e ON e.id=t.effect_id AND e.state='confirmed'
               JOIN current_native_operations o ON o.record_id=l.operation_record_id AND o.state='completed'
               WHERE l.operation_record_id=?6 AND l.connection_id=v.id AND l.generation=?2
                 AND l.runtime_epoch=?3 AND l.retired=0 AND t.runtime_epoch=?3
                 AND n.candidate_runtime_id=?7 AND json_extract(t.descriptor_json,'$.media.call_id')=?8)
             ELSE 0 END",
        params![id,generation,epoch,previous,source,record,receiver,call],|r|r.get(0),
    ).optional().map_err(err)?;
    Ok(base.map(|base| Shift {
        connection: id.into(),
        receiver: receiver.into(),
        generation,
        base,
        previous,
        revision,
        gates: gates.to_vec(),
    }))
}

/// Reconstruct the live descriptor only from the matching baseline. A
/// missing gate cannot turn a stale descriptor into an available Stream.
pub(super) fn fold(
    c: &Connection,
    index: &Index,
    binding: &Binding,
    step: &Step,
) -> Result<Vec<Arc<Projection>>> {
    let Step::Applied {
        observation, media, ..
    } = step
    else {
        return Ok(vec![]);
    };
    let plan: Value = serde_json::from_str(&binding.plan).map_err(err)?;
    let observed: Value = serde_json::from_str(observation).map_err(err)?;
    let selected: Vec<Value> = serde_json::from_str(&binding.selection).map_err(err)?;
    project(
        c,
        index,
        &binding.runtime,
        &plan,
        &selected,
        &observed,
        media,
    )
}

/// Handoff, consultation and restoration share one ordered revision chain
/// per physical receiver. Only durable, captured deltas advance that chain.
pub(crate) fn project(
    c: &Connection,
    index: &Index,
    epoch: &str,
    plan: &Value,
    selected: &[Value],
    observed: &Value,
    media: &[Shift],
) -> Result<Vec<Arc<Projection>>> {
    let mut seen = HashSet::new();
    let mut receivers = serde_json::Map::new();
    let mut gates = connect_protocol::native_audience::AudienceMetadata::new();
    let mut result = Vec::with_capacity(media.len());
    for change in media {
        let id = &change.connection;
        let generation = change.generation;
        if !seen.insert(id)
            || generation == 0
            || change.base > change.previous
            || change.previous.checked_add(1) != Some(change.revision)
            || plan["expected_receiver_revisions"][change.receiver.as_str()] != change.previous
            || observed["receiver_revisions"][change.receiver.as_str()] != change.revision
            || gates
                .insert(change.receiver.clone(), change.gates.clone())
                .is_some()
            || !selected.iter().any(|b| {
                b["connection_id"] == id.as_str()
                    && b["generation"] == generation
                    && b["runtime_connection_id"] == change.receiver.as_str()
            })
        {
            return Err(Error::storage());
        }
        receivers.insert(change.receiver.clone(), Value::from(change.revision));
        let raw: Option<String> = if change.base == change.previous {
            if let Some(original) = index.get(id).filter(|v| {
                v.covers(generation, epoch, change.base) && v.revision == change.previous
            }) {
                original.descriptor.as_deref().map(str::to_owned)
            } else if let Some((g, version, available, raw)) =
                crate::transitions::native_command::snapshot(c, id)?
            {
                (g == generation && version == change.base && available).then_some(raw)
            } else {
                c.query_row(
                    "SELECT projection_json FROM native_stream_snapshots WHERE connection_id=?1
                AND generation=?2 AND stream_revision=?3 AND available=1",
                    params![id, generation, change.base],
                    |r| r.get(0),
                )
                .optional()
                .map_err(err)?
            }
        } else {
            let previous = index
                .get(id)
                .filter(|v| {
                    v.covers(generation, epoch, change.base) && v.revision == change.previous
                })
                .ok_or_else(Error::storage)?;
            previous.descriptor.as_deref().map(str::to_owned)
        };
        let descriptor = if let Some(raw) = raw {
            crate::native_stream_projection::advance_audience(
                &raw,
                generation,
                change.previous,
                change.revision,
                &change.gates,
            )?
            .map(|v| Arc::<str>::from(v.to_string()))
        } else {
            None
        };
        result.push(Arc::new(Projection {
            connection: id.clone(),
            epoch: epoch.into(),
            generation,
            base: change.base,
            revision: change.revision,
            descriptor,
        }));
    }
    connect_protocol::native_audience::validate(&gates, &receivers)?;
    Ok(result)
}

fn latest(c: &Connection, id: &str) -> Result<Option<Arc<Projection>>> {
    let Some(owner) = crate::authority_facts::active_owner(c) else {
        return Ok(None);
    };
    if !owner.current() {
        return Err(Error::forbidden());
    }
    let rows = ledger(&owner)?.media.read().map_err(err)?;
    Ok(rows.get(id).cloned())
}

pub(crate) fn owns(c: &Connection, id: &str, generation: u64, revision: u64) -> Result<bool> {
    Ok(latest(c, id)?.is_some_and(|p| p.generation == generation && p.revision == revision))
}

/// Apply only the revision attributed to this same receiver generation.
pub(crate) fn revision(
    c: &Connection,
    id: &str,
    generation: u64,
    epoch: &str,
    base: u64,
) -> Result<u64> {
    Ok(latest(c, id)?
        .filter(|p| p.covers(generation, epoch, base))
        .map_or(base, |p| p.revision))
}

pub(crate) fn descriptor(
    c: &Connection,
    id: &str,
    generation: u64,
    base: u64,
) -> Result<Option<(u64, Option<Arc<str>>)>> {
    Ok(latest(c, id)?
        .filter(|p| p.generation == generation && p.base == base)
        .map(|p| (p.revision, p.descriptor.clone())))
}

pub(super) fn register(c: &Connection, owner: &Weak<InstallationOwnership>) -> Result<()> {
    let owner = owner.clone();
    c.create_scalar_function(
        "connect_observed_stream_v1",
        4,
        FunctionFlags::SQLITE_UTF8 | FunctionFlags::SQLITE_INNOCUOUS,
        move |ctx| {
            let base = ctx.get::<Option<u64>>(3)?;
            let Some(base) = base else { return Ok(None) };
            let Some(owner) = owner.upgrade() else {
                return Ok(Some(base));
            };
            let Some(index) = owner.memberships.2 .2 .0.get() else {
                return Ok(Some(base));
            };
            let Some(id) = ctx.get::<Option<String>>(0)? else {
                return Ok(Some(base));
            };
            let Some(epoch) = ctx.get::<Option<String>>(2)? else {
                return Ok(Some(base));
            };
            let generation = ctx.get::<u64>(1)?;
            let media = index
                .media
                .read()
                .map_err(|_| rusqlite::Error::InvalidQuery)?;
            Ok(Some(
                media
                    .get(&id)
                    .filter(|p| p.covers(generation, &epoch, base))
                    .map_or(base, |p| p.revision),
            ))
        },
    )
    .map_err(err)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn late_observation_never_crosses_a_generation_runtime_or_later_receiver_revision() {
        let p = Projection {
            connection: "a".into(),
            generation: 7,
            epoch: "boot".into(),
            base: 3,
            revision: 4,
            descriptor: None,
        };
        assert!(p.covers(7, "boot", 3));
        assert!(!p.covers(8, "boot", 3));
        assert!(!p.covers(7, "old", 3));
        assert!(!p.covers(7, "boot", 4));
        assert!(!p.covers(7, "boot", 5));
    }
}
