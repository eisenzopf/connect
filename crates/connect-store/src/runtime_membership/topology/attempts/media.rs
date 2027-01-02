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
    // The movement owner journals route-only changes separately. Carry
    // their exact start forward with the next signed audience delta.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    routed_from: Option<u64>,
}

pub(crate) struct Projection {
    pub(crate) connection: String,
    epoch: String,
    generation: u64,
    base: u64,
    revision: u64,
    descriptor: Option<Arc<str>>,
    routed_from: Option<u64>,
    // The Session owner describes its own receivers. It learns from here only
    // which streams the last journaled change moved.
    gates: Vec<AudienceStreamState>,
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
            routed_from: None,
            descriptor: metadata.map(|v| Arc::from(v.to_string())),
            gates: Vec::new(),
        }),
    );
}

/// A verified original SIP receive observation advances the same receiver
/// chain used by handoff and return. It never fabricates native descriptors.
/// A change of device beside the phone moves its routes without a journaled
/// change of its own, so only a replay may find a later start. The running
/// process has followed each of those changes and goes on exactly from the last.
pub(crate) fn sip_receive(
    index: &Index,
    id: &str,
    epoch: &str,
    base: u64,
    previous: u64,
    next: u64,
    replay: bool,
) -> Result<Arc<Projection>> {
    if base == 0
        || previous.checked_add(1) != Some(next)
        || next > 9_007_199_254_740_991
        || index.get(id).map_or(base != previous, |old| {
            !old.covers(1, epoch, base)
                || old.revision > previous
                || (!replay && old.revision != previous)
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
        routed_from: None,
        descriptor: None,
        gates: Vec::new(),
    }))
}

/// Somebody beside a called phone went on with another device. Core moved the
/// phone's routes, and the next journaled change starts from there.
pub(crate) fn sip_moved(
    index: &Index,
    id: &str,
    epoch: &str,
    before: u64,
    after: u64,
) -> Result<Option<Arc<Projection>>> {
    let old = index
        .get(id)
        .filter(|p| p.generation == 1 && p.epoch == epoch && p.revision == before)
        .ok_or_else(Error::forbidden)?;
    if before == after {
        return Ok(None);
    }
    if before.checked_add(1) != Some(after) || after > 9_007_199_254_740_991 {
        return Err(Error::forbidden());
    }
    Ok(Some(Arc::new(Projection {
        connection: id.into(),
        epoch: epoch.into(),
        generation: 1,
        base: old.base,
        revision: after,
        routed_from: Some(old.routed_from.unwrap_or(before)),
        descriptor: None,
        gates: Vec::new(),
    })))
}

impl Store {
    /// Core switched the person beside this called phone to another device.
    /// This is a fact of the running process. It grants nothing.
    pub fn observe_phone_beside_move(
        &self,
        phone: &crate::InitialTelephoneMediaOrigin,
        before: u64,
        after: u64,
    ) -> Result<()> {
        let owner = self.require_runtime_owner()?;
        let mut index = directory(&owner)?.write().map_err(err)?;
        let id = phone.connection_id();
        if let Some(next) = sip_moved(&index, id, self.runtime_epoch(), before, after)? {
            index.insert(id.to_owned(), next);
        }
        Ok(())
    }
}
pub(crate) fn directory(owner: &InstallationOwnership) -> Result<&RwLock<Index>> {
    Ok(&ledger(owner)?.media)
}

impl Projection {
    // A private cut moves routes only. Descriptor gates, stream generations
    // and the public metadata counter belong to their last observed change.
    fn routed_descriptor(&self, revision: u64) -> Result<Option<String>> {
        if revision <= self.revision || revision > 9_007_199_254_740_991 {
            return Err(Error::storage());
        }
        let Some(raw) = &self.descriptor else {
            return Ok(None);
        };
        let mut value: Value = serde_json::from_str(raw).map_err(err)?;
        if value["stream_metadata_generation"] != self.generation
            || value["stream_metadata_revision"] != self.revision
        {
            return Err(Error::storage());
        }
        value["stream_metadata_revision"] = Value::from(revision);
        Ok(Some(value.to_string()))
    }

    fn before_change(&self, previous: u64, routed_from: Option<u64>) -> Result<Option<String>> {
        if previous == self.revision && routed_from == self.routed_from {
            return Ok(self.descriptor.as_deref().map(str::to_owned));
        }
        // Replay has the original descriptor and a signed interval. It must
        // start exactly there, never on another or partially advanced chain.
        if self.routed_from.is_none() && routed_from == Some(self.revision) {
            return self.routed_descriptor(previous);
        }
        Err(Error::storage())
    }

    /// Tell the Session owner about its own receiver once this is committed.
    pub(crate) fn publish(&self, owner: &InstallationOwnership, session: &str) {
        owner.session_offers.audience_applied(
            session,
            &self.connection,
            self.base,
            self.revision,
            &self.gates,
        );
    }
    fn covers(&self, generation: u64, epoch: &str, base: u64) -> bool {
        self.generation == generation && self.epoch == epoch && self.base == base
    }
}

/// One exact receiver of an already applied consultation, pinned at
/// preparation. No offer, media authorization or SQLite reader is retained.
pub(crate) struct PrivateReceiver {
    runtime: String,
    prior: Arc<Projection>,
}

impl PrivateReceiver {
    pub(crate) fn pin(index: &Index, binding: &Value, epoch: &str) -> Result<Self> {
        let id = binding["connection_id"]
            .as_str()
            .ok_or_else(Error::forbidden)?;
        let prior = index
            .get(id)
            .filter(|p| {
                p.epoch == epoch && binding["generation"] == p.generation && p.connection == id
            })
            .ok_or_else(Error::forbidden)?
            .clone();
        let runtime = binding["runtime_connection_id"]
            .as_str()
            .ok_or_else(Error::forbidden)?
            .to_owned();
        Ok(Self { runtime, prior })
    }

    #[cfg(test)]
    pub(crate) fn test_cut(&self) -> (String, (u64, u64)) {
        (
            self.runtime.clone(),
            (self.prior.revision, self.prior.revision + 1),
        )
    }

    pub(crate) fn prepare(
        &self,
        index: &Index,
        actual: &std::collections::BTreeMap<String, (u64, u64)>,
    ) -> Result<Option<(u64, Arc<Projection>)>> {
        let (before, after) = *actual.get(&self.runtime).ok_or_else(Error::forbidden)?;
        let p = &self.prior;
        if !index.get(&p.connection).is_some_and(|v| Arc::ptr_eq(v, p))
            || before != p.revision
            || before == 0
            || (before != after && before.checked_add(1) != Some(after))
        {
            return Err(Error::forbidden());
        }
        if before == after {
            return Ok(None);
        }
        let next = Projection {
            connection: p.connection.clone(),
            generation: p.generation,
            epoch: p.epoch.clone(),
            base: p.base,
            revision: after,
            descriptor: p.routed_descriptor(after)?.map(Arc::from),
            routed_from: Some(p.routed_from.unwrap_or(before)),
            gates: Vec::new(),
        };
        Ok(Some((before, Arc::new(next))))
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
                .receiver(session, id, generation, receiver, previous)
        })
    } else {
        None
    };
    if let Some(reached) = held {
        return Ok(reached.then(|| Shift {
            connection: id.into(),
            receiver: receiver.into(),
            generation,
            base: previous,
            previous,
            revision,
            gates: gates.to_vec(),
            routed_from: None,
        }));
    }
    // Record late observations without reviving a retired or superseded
    // receiver. Only imported names and legacy lifetimes need the adapter.
    if source == 1 {
        use crate::transitions::private_execution::sip::{captured, Captured};
        if let Some(call) = captured(c, binding, Some(epoch), Some(session))? {
            let Captured::Live { revision: base } = call else {
                return Ok(None);
            };
            let current = latest(c, id)?.filter(|p| p.covers(generation, epoch, base));
            if current.as_ref().map_or(base, |p| p.revision) != previous {
                return Ok(None);
            }
            return Ok(Some(Shift {
                connection: id.into(),
                receiver: receiver.into(),
                generation,
                base,
                previous,
                revision,
                gates: gates.to_vec(),
                routed_from: current.and_then(|p| p.routed_from),
            }));
        }
    }
    if source == 0
        && crate::operations::application::history::installed(c)?
            .is_some_and(|names| !names.prior_connection(id))
    {
        let Some((item, base)) = crate::transitions::native_command::receiver_base(
            c, session, id, generation, receiver,
        )?
        else {
            return Ok(None);
        };
        let current = latest(c, id)?.filter(|p| p.covers(generation, epoch, base));
        if item.runtime.as_deref() != Some(epoch)
            || current.as_ref().map_or(base, |p| p.revision) != previous
        {
            return Ok(None);
        }
        return Ok(Some(Shift {
            connection: id.into(),
            receiver: receiver.into(),
            generation,
            base,
            previous,
            revision,
            gates: gates.to_vec(),
            routed_from: current.and_then(|p| p.routed_from),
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
    let routed_from = latest(c, id)?
        .filter(|p| p.revision == previous && base.is_some_and(|b| p.covers(generation, epoch, b)))
        .and_then(|p| p.routed_from);
    Ok(base.map(|base| Shift {
        connection: id.into(),
        receiver: receiver.into(),
        generation,
        base,
        previous,
        revision,
        gates: gates.to_vec(),
        routed_from,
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
            || change
                .routed_from
                .is_some_and(|r| r < change.base || r >= change.previous)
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
            } else if crate::operations::application::history::installed(c)?
                .is_some_and(|names| !names.prior_connection(id))
            {
                // A Session-owned receiver has no imported stream descriptor.
                None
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
                .filter(|v| v.covers(generation, epoch, change.base))
                .ok_or_else(Error::storage)?;
            previous.before_change(change.previous, change.routed_from)?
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
            routed_from: None,
            descriptor,
            gates: change.gates.clone(),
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
            routed_from: None,
            descriptor: None,
            gates: Vec::new(),
        };
        assert!(p.covers(7, "boot", 3));
        assert!(!p.covers(8, "boot", 3));
        assert!(!p.covers(7, "old", 3));
        assert!(!p.covers(7, "boot", 4));
        assert!(!p.covers(7, "boot", 5));
    }
    #[test]
    fn private_cut_requires_exact_receiver_and_current_signed_predecessor() {
        let mut index = Index::new();
        original(&mut index, "partner", 7, "boot", 4, None);
        let binding = serde_json::json!({
            "connection_id": "partner", "runtime_connection_id": "physical", "generation": 7
        });
        let pin = PrivateReceiver::pin(&index, &binding, "boot").unwrap();
        assert!(PrivateReceiver::pin(&index, &binding, "other").is_err());
        let mut forged = binding.clone();
        forged["generation"] = Value::from(6);
        assert!(PrivateReceiver::pin(&index, &forged, "boot").is_err());
        for (name, pair) in [
            ("wrong", (4, 5)),
            ("physical", (3, 4)),
            ("physical", (4, 6)),
        ] {
            let facts = std::collections::BTreeMap::from([(name.to_string(), pair)]);
            assert!(pin.prepare(&index, &facts).is_err());
            assert_eq!(index["partner"].revision, 4);
        }
        let unchanged = std::collections::BTreeMap::from([("physical".into(), (4, 4))]);
        assert!(pin.prepare(&index, &unchanged).unwrap().is_none());
        let observed = std::collections::BTreeMap::from([pin.test_cut()]);
        let (previous, next) = pin.prepare(&index, &observed).unwrap().unwrap();
        assert_eq!((previous, next.revision), (4, 5));
        index.insert("partner".into(), next);
        assert!(pin.prepare(&index, &observed).is_err());
    }

    #[test]
    fn successive_private_cuts_replay_only_from_the_original_routing_revision() {
        let mut index = Index::new();
        let metadata = serde_json::json!({
            "stream_metadata_generation": 7, "stream_metadata_revision": 4,
            "stream_metadata_counter": 2, "stream_metadata": []
        });
        original(&mut index, "partner", 7, "boot", 4, Some(&metadata));
        let start = index["partner"].clone();
        let binding = serde_json::json!({
            "connection_id": "partner", "runtime_connection_id": "physical", "generation": 7
        });
        for _ in 0..2 {
            let pin = PrivateReceiver::pin(&index, &binding, "boot").unwrap();
            let observed = std::collections::BTreeMap::from([pin.test_cut()]);
            let (_, next) = pin.prepare(&index, &observed).unwrap().unwrap();
            index.insert("partner".into(), next);
        }
        let current = &index["partner"];
        assert_eq!((current.routed_from, current.revision), (Some(4), 6));
        let live = current.before_change(6, Some(4)).unwrap().unwrap();
        let replayed = start.before_change(6, Some(4)).unwrap().unwrap();
        assert_eq!(live, replayed);
        let mut expected = metadata;
        expected["stream_metadata_revision"] = Value::from(6);
        assert_eq!(serde_json::from_str::<Value>(&live).unwrap(), expected);
        assert!(start.before_change(6, None).is_err());
        assert!(start.before_change(6, Some(5)).is_err());
        assert!(current.before_change(7, Some(6)).is_err());
    }

    #[test]
    fn a_phone_beside_a_change_of_device_keeps_one_chain_live_and_on_replay() {
        let mut live = Index::new();
        let first = sip_receive(&live, "phone", "boot", 2, 2, 3, false).unwrap();
        live.insert("phone".into(), first.clone());
        let mut replay = Index::new();
        replay.insert("phone".into(), first);
        assert!(sip_moved(&live, "phone", "other", 3, 4).is_err());
        assert!(sip_moved(&live, "phone", "boot", 2, 3).is_err());
        assert!(sip_moved(&live, "phone", "boot", 3, 5).is_err());
        assert!(sip_moved(&live, "nobody", "boot", 3, 4).is_err());
        assert!(sip_moved(&live, "phone", "boot", 3, 3).unwrap().is_none());
        for (before, after) in [(3, 4), (4, 5)] {
            let next = sip_moved(&live, "phone", "boot", before, after).unwrap();
            live.insert("phone".into(), next.unwrap());
        }
        let moved = &live["phone"];
        assert_eq!((moved.routed_from, moved.revision), (Some(3), 5));
        // The next journaled change names where the moves began.
        assert!(sip_receive(&replay, "phone", "boot", 2, 5, 6, false).is_err());
        for (index, replayed) in [(&live, false), (&replay, true)] {
            let change = index["phone"].before_change(5, moved.routed_from);
            assert!(change.unwrap().is_none());
            let heard = sip_receive(index, "phone", "boot", 2, 5, 6, replayed).unwrap();
            assert_eq!((heard.revision, heard.routed_from), (6, None));
        }
        for replayed in [false, true] {
            assert!(sip_receive(&live, "phone", "boot", 2, 4, 5, replayed).is_err());
        }
    }
}
