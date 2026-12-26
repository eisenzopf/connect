//! Physical handoff lookup for mounted Sessions. A started attempt obstructs
//! authority even before observation. Only a confirmed attempt contributes a
//! previous audience. Neither index confers a live media grant.
use super::*;
use serde_json::Value;
use std::collections::BTreeSet;

#[derive(Default)]
pub(super) struct Session {
    historical: bool,
    consumed: std::collections::HashSet<String>,
    // Ports that a confirmed handoff gave the call to.
    seated: std::collections::HashSet<String>,
    // The newest started original wins, including uncertain submissions. Two
    // can share a second, so they order by their turn on the Session.
    cuts: HashMap<String, BTreeSet<(u64, String)>>,
    // Previous audiences order by observed revision, not admission time.
    audiences: HashMap<String, Arc<Audience>>,
    confirmed: HashMap<String, Arc<Audience>>,
}

pub(super) struct Audience {
    rank: (Option<u64>, u64),
    members: BTreeSet<String>,
    consultation: Option<String>,
    incoming: Option<String>,
    selected: Vec<Value>,
    receivers: Value,
}

pub(super) enum Publication {
    Reserved,
    Historical,
    Started(u64, Vec<String>),
    Confirmed(Arc<Audience>),
}

impl Publication {
    // All decoding is done before committing. Replay uses the same projection.
    pub(super) fn prepare(a: &Attempt, parent: Option<&control::Parent>) -> Result<Self> {
        if !a.started {
            return Ok(Self::Reserved);
        }
        let Some(parent) = parent else {
            // An old SQL admission may still finish under the journal writer.
            return Ok(Self::Historical);
        };
        let p = &a.progress;
        if parent.scope != a.scope
            || parent.progress.record != p.record
            || parent.progress.session != p.session
            || parent.progress.command != "session.handoff"
            || parent.progress.original_digest != p.original_digest
        {
            return Err(Error::storage());
        }
        let mut plan: Value = serde_json::from_str(&a.binding.plan).map_err(err)?;
        let request: Value = serde_json::from_str(&parent.admission.intent).map_err(err)?;
        if let Some(observed) = &a.observed {
            let applied: Value = serde_json::from_str(observed).map_err(err)?;
            let members = plan["private_connections"]
                .as_array()
                .ok_or_else(Error::storage)?
                .iter()
                .map(|v| v.as_str().map(str::to_owned).ok_or_else(Error::storage))
                .collect::<Result<_>>()?;
            return Ok(Self::Confirmed(Arc::new(Audience {
                rank: (applied["audience_revision"].as_u64(), parent.turn()?),
                members,
                selected: serde_json::from_str(&a.binding.selection).map_err(err)?,
                receivers: plan["receivers"].take(),
                incoming: plan["handoff"]["incoming"].as_str().map(str::to_owned),
                consultation: request["payload_extensions"]["consultation_record_id"]
                    .as_str()
                    .map(str::to_owned),
            })));
        }
        let slots: Vec<Value> = serde_json::from_str(&a.binding.selection).map_err(err)?;
        let source = request["intent"]["source_participant"].as_str();
        let incoming = plan["handoff"]["incoming"].as_str();
        let retained = plan["handoff"]["retained"].as_str();
        let mut connections = Vec::new();
        for slot in slots {
            let is_source = source.is_some_and(|id| slot["participant_id"] == id);
            let directed = slot["runtime_connection_id"]
                .as_str()
                .is_some_and(|id| Some(id) == incoming || Some(id) == retained);
            if is_source || directed {
                connections.push(
                    slot["connection_id"]
                        .as_str()
                        .ok_or_else(Error::storage)?
                        .into(),
                );
            }
        }
        Ok(Self::Started(parent.turn()?, connections))
    }
}

impl Session {
    pub(super) fn publish(&mut self, record: &str, change: Publication) {
        match change {
            Publication::Reserved => {}
            Publication::Historical => self.historical = true,
            Publication::Started(turn, connections) => {
                for id in connections {
                    self.cuts
                        .entry(id)
                        .or_default()
                        .insert((turn, record.into()));
                }
            }
            Publication::Confirmed(group) => {
                self.confirmed.insert(record.into(), group.clone());
                if let Some(id) = &group.consultation {
                    self.consumed.insert(id.clone());
                }
                self.seated.extend(group.incoming.clone());
                for id in &group.members {
                    if self
                        .audiences
                        .get(id)
                        .is_none_or(|old| old.rank < group.rank)
                    {
                        self.audiences.insert(id.clone(), group.clone());
                    }
                }
            }
        }
    }

    fn latest<'a>(
        &'a self,
        ancestors: &[String],
        own_unpublished: Option<&str>,
        mut state: impl FnMut(&str) -> Result<OperationState>,
    ) -> Result<Option<&'a str>> {
        let mut newest = None;
        for connection in ancestors {
            let Some(cuts) = self.cuts.get(connection) else {
                continue;
            };
            for rank in cuts.iter().rev() {
                if newest.is_some_and(|best| best >= rank) {
                    break;
                }
                let record = rank.1.as_str();
                if Some(record) == own_unpublished {
                    continue;
                }
                // A started Accepted original projects as Preparing. Its
                // physical effect is submitting, unknown, or confirmed.
                if matches!(
                    state(record)?,
                    OperationState::Accepted
                        | OperationState::Preparing
                        | OperationState::Unknown
                        | OperationState::Completed
                ) {
                    newest = Some(rank);
                    break;
                }
            }
        }
        Ok(newest.map(|rank| rank.1.as_str()))
    }
}

pub(crate) enum Lookup<T> {
    Historical,
    Mounted(T),
}

fn read<T: Default>(
    c: &Connection,
    runtime: &str,
    session: &str,
    select: impl FnOnce(&Session, &Attempts, &InstallationOwnership) -> Result<T>,
) -> Result<Lookup<T>> {
    let Some(names) = crate::operations::application::history::installed(c)? else {
        return Ok(Lookup::Historical);
    };
    if names.prior_handoffs(runtime) {
        return Ok(Lookup::Historical);
    }
    let owner = crate::authority_facts::active_owner(c).ok_or_else(Error::forbidden)?;
    let records = ledger(&owner)?.records.read().map_err(err)?;
    let Some(group) = records
        .sessions
        .get(runtime)
        .and_then(|map| map.get(session))
    else {
        return Ok(Lookup::Mounted(T::default()));
    };
    if group.historical {
        return Ok(Lookup::Historical);
    }
    Ok(Lookup::Mounted(select(group, &records, &owner)?))
}

pub(crate) struct DirectedPair {
    pub(crate) consultation: Option<String>,
}

/// Resolve the latest directed handoff for both physical slots together.
/// A started cut with no observation may not issue a new media grant.
pub(crate) fn session_pair(
    owner: &InstallationOwnership,
    session: &str,
    receiver: &[String],
    sender: &[String],
    matches: impl Fn(bool, &Value) -> bool,
) -> Result<Option<DirectedPair>> {
    let runtime = owner.runtime_epoch();
    let writer = owner.session_writer.get().ok_or_else(Error::forbidden)?;
    if writer.prior_operations.prior_handoffs(runtime) {
        return Err(Error::forbidden());
    }
    let ledger = ledger(owner)?;
    let group = {
        let records = ledger.records.read().map_err(err)?;
        let Some(session) = records.sessions.get(runtime).and_then(|s| s.get(session)) else {
            return Ok(None);
        };
        if session.historical {
            return Err(Error::forbidden());
        }
        let controls = ledger.controls.read().map_err(err)?;
        let latest = |line: &[String]| {
            session.latest(line, None, |id| {
                controls.state(id).ok_or_else(Error::storage)
            })
        };
        let id = match (latest(receiver)?, latest(sender)?) {
            (None, None) => return Ok(None),
            (Some(to), Some(from)) if to == from => to,
            _ => return Err(Error::forbidden()),
        };
        session
            .confirmed
            .get(id)
            .cloned()
            .ok_or_else(Error::forbidden)?
    };
    group.require_direction(matches)?;
    Ok(Some(DirectedPair {
        consultation: group.consultation.clone(),
    }))
}

/// Whether a confirmed handoff gave the call to this physical port. Accepting
/// or starting one, or not knowing how it ended, seats nobody.
pub(crate) fn seated(owner: &InstallationOwnership, session: &str, port: &str) -> Result<bool> {
    crate::authority_facts::used_process_state();
    let records = ledger(owner)?.records.read().map_err(err)?;
    Ok(records
        .sessions
        .get(owner.runtime_epoch())
        .and_then(|sessions| sessions.get(session))
        .is_some_and(|group| group.seats(port)))
}

impl Session {
    /// A call with handoffs from before this ledger cannot tell who has it now.
    fn seats(&self, port: &str) -> bool {
        !self.historical && self.seated.contains(port)
    }
}

/// Whether the last completed handoff that seated `participant` on this line of
/// devices left them observing. Being the retained party seats nobody.
pub(crate) fn left_observing(
    owner: &InstallationOwnership,
    session: &str,
    line: &[String],
    participant: &str,
) -> Result<bool> {
    use connect_protocol::transitions::{OutgoingDisposition, TransitionIntent};
    let runtime = owner.runtime_epoch();
    let writer = owner.session_writer.get().ok_or_else(Error::forbidden)?;
    if writer.prior_operations.prior_handoffs(runtime) {
        return Err(Error::forbidden());
    }
    // Copy the cuts newest first, so no ledger lock spans the decisions.
    let mut handoffs = Vec::new();
    {
        let ledger = ledger(owner)?;
        let records = ledger.records.read().map_err(err)?;
        let Some(session) = records.sessions.get(runtime).and_then(|s| s.get(session)) else {
            return Ok(false);
        };
        if session.historical {
            return Err(Error::forbidden());
        }
        let controls = ledger.controls.read().map_err(err)?;
        let cuts: BTreeSet<_> = line
            .iter()
            .filter_map(|id| session.cuts.get(id))
            .flatten()
            .collect();
        for (_, record) in cuts.into_iter().rev() {
            let parent = controls.parent(record).ok_or_else(Error::storage)?;
            handoffs.push((record.clone(), parent.admission));
        }
    }
    for (record, admission) in handoffs {
        if !super::super::completed::completed(owner, &record)? {
            continue;
        }
        let mut request: Value = serde_json::from_str(&admission.intent).map_err(err)?;
        let TransitionIntent::Handoff {
            source_participant,
            target_participant,
            outgoing,
            ..
        } = serde_json::from_value(request["intent"].take()).map_err(err)?
        else {
            return Err(Error::storage());
        };
        if source_participant == participant {
            return Ok(outgoing == OutgoingDisposition::Observe);
        }
        if target_participant == participant {
            return Ok(false);
        }
    }
    Ok(false)
}

impl Audience {
    fn require_direction(&self, matches: impl Fn(bool, &Value) -> bool) -> Result<()> {
        let port = |target: bool| {
            let mut ports = self.selected.iter().filter(|slot| matches(target, slot));
            let id = ports
                .next()
                .and_then(|s| s["runtime_connection_id"].as_str())
                .ok_or_else(Error::forbidden)?;
            if !self.members.contains(id) || ports.next().is_some() {
                return Err(Error::forbidden());
            }
            Ok(id)
        };
        let to = port(true)?;
        let from = port(false)?;
        if to == from
            || !self.receivers[to]
                .as_array()
                .is_some_and(|list| list.iter().any(|v| v == from))
        {
            return Err(Error::forbidden());
        }
        Ok(())
    }
}

pub(crate) fn require_unconsumed(
    owner: &InstallationOwnership,
    runtime: &str,
    session: &str,
    record: &str,
) -> Result<()> {
    let writer = owner.session_writer.get().ok_or_else(Error::forbidden)?;
    let records = ledger(owner)?.records.read().map_err(err)?;
    if writer.prior_operations.prior_handoffs(runtime)
        || records
            .sessions
            .get(runtime)
            .and_then(|s| s.get(session))
            .is_some_and(|group| group.historical || group.consumed.contains(record))
    {
        return Err(Error::forbidden());
    }
    Ok(())
}

/// Once the directed cut is observed, no new reader may reuse the old
/// consultation grant, even when a later cut supersedes this audience.
pub(crate) fn consumed(
    c: &Connection,
    runtime: &str,
    session: &str,
    record: &str,
) -> Result<Lookup<bool>> {
    read(c, runtime, session, |group, _, _| {
        Ok(group.consumed.contains(record))
    })
}

/// A handoff out of this consultation was submitted and nobody knows whether
/// it took effect. Its pair may no longer be private.
pub(crate) fn unclear(c: &Connection, runtime: &str, session: &str, record: &str) -> Result<bool> {
    let found = read(c, runtime, session, |group, _, owner| {
        let controls = ledger(owner)?.controls.read().map_err(err)?;
        let started: BTreeSet<&String> = group.cuts.values().flatten().map(|(_, id)| id).collect();
        for id in started {
            if controls.state(id).ok_or_else(Error::storage)? != OperationState::Unknown {
                continue;
            }
            let parent = controls.parent(id).ok_or_else(Error::storage)?;
            if consulted(&parent.admission.intent)?.as_deref() == Some(record) {
                return Ok(true);
            }
        }
        Ok(false)
    })?;
    Ok(match found {
        Lookup::Mounted(value) => value,
        Lookup::Historical => c
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM issued_native_handoffs n
                  JOIN handoff_operations o ON o.record_id=n.operation_record_id
                  WHERE n.started=1 AND o.state='unknown'
                  AND json_extract(o.intent_json,'$.payload_extensions.consultation_record_id')=?1)",
                [record],
                |r| r.get(0),
            )
            .map_err(err)?,
    })
}

/// The consultation that a signed handoff request ends.
pub(super) fn consulted(request: &str) -> Result<Option<String>> {
    let request: Value = serde_json::from_str(request).map_err(err)?;
    Ok(request["payload_extensions"]["consultation_record_id"]
        .as_str()
        .map(str::to_owned))
}

/// Private consultations that a completed handoff ended while it kept this
/// same physical remote. They no longer hold it. Any other one still does.
pub(crate) fn ended_beside(
    c: &Connection,
    runtime: &str,
    session: &str,
    retained: &str,
) -> Result<Lookup<BTreeSet<String>>> {
    let ends = read(c, runtime, session, |group, records, _| {
        let mut ends = Vec::new();
        for (record, audience) in &group.confirmed {
            let Some(consultation) = &audience.consultation else {
                continue;
            };
            let attempt = records.by_record.get(record).ok_or_else(Error::storage)?;
            let plan: Value = serde_json::from_str(&attempt.binding.plan).map_err(err)?;
            let port = plan["handoff"]["retained"].as_str();
            if port.is_some()
                && audience.selected.iter().any(|slot| {
                    slot["connection_id"] == retained
                        && slot["runtime_connection_id"].as_str() == port
                })
            {
                ends.push((record.clone(), consultation.clone()));
            }
        }
        Ok(ends)
    })?;
    let Lookup::Mounted(ends) = ends else {
        return Ok(Lookup::Historical);
    };
    // The receipts have their own lock. Never read them under the ledger's.
    let mut ended = BTreeSet::new();
    if !ends.is_empty() {
        let owner = crate::authority_facts::active_owner(c).ok_or_else(Error::forbidden)?;
        for (record, consultation) in ends {
            if super::super::completed::completed(&owner, &record)? {
                ended.insert(consultation);
            }
        }
    }
    Ok(Lookup::Mounted(ended))
}

/// Whether a completed handoff ended this private consultation by giving the
/// call to exactly this physical candidate. Its private invitation is then
/// spent: the candidate speaks in public by that handoff.
pub(crate) fn admitted_from(
    c: &Connection,
    runtime: &str,
    session: &str,
    consultation: &str,
    candidate: &str,
) -> Result<bool> {
    let found = read(c, runtime, session, |group, records, _| {
        for (record, audience) in &group.confirmed {
            if audience.consultation.as_deref() != Some(consultation) {
                continue;
            }
            let attempt = records.by_record.get(record).ok_or_else(Error::storage)?;
            let plan: Value = serde_json::from_str(&attempt.binding.plan).map_err(err)?;
            let port = plan["handoff"]["incoming"].as_str();
            if port.is_some()
                && audience.selected.iter().any(|slot| {
                    slot["connection_id"] == candidate
                        && slot["runtime_connection_id"].as_str() == port
                })
            {
                return Ok(Some(record.clone()));
            }
        }
        Ok(None)
    })?;
    let Lookup::Mounted(Some(record)) = found else {
        return Ok(false);
    };
    // The receipts have their own lock. Never read them under the ledger's.
    Ok(super::super::completed::settled(c, &record)?
        .is_some_and(|decision| decision.admitted_first(session, candidate)))
}

/// The handoff whose audience this port last belonged to, and its members.
pub(crate) fn last_audience(
    c: &Connection,
    runtime: &str,
    session: &str,
    source: &str,
) -> Result<Lookup<Option<(String, BTreeSet<String>)>>> {
    read(c, runtime, session, |group, _, _| {
        let Some(last) = group.audiences.get(source) else {
            return Ok(None);
        };
        let (record, _) = group
            .confirmed
            .iter()
            .find(|(_, audience)| Arc::ptr_eq(audience, last))
            .ok_or_else(Error::storage)?;
        Ok(Some((record.clone(), last.members.clone())))
    })
}

/// Whether a later recorded handoff put this port into its own audience. What
/// the earlier one allowed it to send or hear is then over, for whoever that
/// later one left behind as well.
pub(crate) fn superseded(
    c: &Connection,
    runtime: &str,
    session: &str,
    record: &str,
    port: &str,
) -> Result<bool> {
    let found = read(c, runtime, session, |group, _, _| {
        let own = group.confirmed.get(record);
        let last = group.audiences.get(port);
        Ok(own
            .zip(last)
            .is_some_and(|(own, last)| own.rank < last.rank))
    })?;
    Ok(matches!(found, Lookup::Mounted(true)))
}

pub(crate) struct Cut {
    pub record: String,
    pub operation: String,
    pub request: String,
    pub plan: String,
    pub selected: String,
    pub observed: Option<String>,
}

pub(crate) fn current(
    c: &Connection,
    runtime: &str,
    session: &str,
    ancestors: &[String],
    own_unpublished: Option<&str>,
) -> Result<Lookup<Option<Cut>>> {
    read(c, runtime, session, |group, records, owner| {
        let controls = ledger(owner)?.controls.read().map_err(err)?;
        let Some(id) = group.latest(ancestors, own_unpublished, |id| {
            controls.state(id).ok_or_else(Error::storage)
        })?
        else {
            return Ok(None);
        };
        let attempt = records.by_record.get(id).ok_or_else(Error::storage)?;
        let parent = controls.parent(id).ok_or_else(Error::storage)?;
        Ok(Some(Cut {
            record: id.to_owned(),
            operation: parent.progress.operation,
            request: parent.admission.intent.clone(),
            plan: attempt.binding.plan.clone(),
            selected: attempt.binding.selection.clone(),
            observed: attempt.observed.clone(),
        }))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn confirmed_pair_requires_one_selected_port_per_side_and_respects_receive_only() {
        let mut audience = Audience {
            rank: (Some(1), 1),
            members: ["observer", "incoming", "retained"]
                .into_iter()
                .map(str::to_owned)
                .collect(),
            consultation: None,
            incoming: None,
            selected: ["observer", "incoming", "retained", "sibling"]
                .into_iter()
                .map(|id| serde_json::json!({"runtime_connection_id":id}))
                .collect(),
            receivers: serde_json::json!({
                "observer":["incoming","retained"], "incoming":["retained"], "retained":["incoming"]
            }),
        };
        let allowed = |group: &Audience, to: &str, from: &str| {
            group
                .require_direction(|receiving, slot| {
                    slot["runtime_connection_id"] == if receiving { to } else { from }
                })
                .is_ok()
        };
        assert!(allowed(&audience, "observer", "incoming"));
        assert!(allowed(&audience, "incoming", "retained"));
        assert!(!allowed(&audience, "incoming", "observer"));
        assert!(!allowed(&audience, "incoming", "sibling"));
        assert!(!allowed(&audience, "retained", "retained"));
        audience.selected.push(audience.selected[1].clone());
        assert!(!allowed(&audience, "incoming", "retained"));
    }

    #[test]
    fn latest_cut_follows_lineage_and_uncertainty_blocks_older_authority() {
        let mut s = Session::default();
        for (record, turn, id) in [
            ("z", 10, "child"),
            ("c", 11, "parent"),
            ("b", 12, "child"),
            ("refused", 13, "child"),
            ("foreign", 14, "other"),
        ] {
            s.publish(record, Publication::Started(turn, vec![id.into()]));
        }
        let line = ["child".into(), "parent".into()];
        let status = |id: &str| {
            Ok(match id {
                "refused" => OperationState::Failed,
                "b" => OperationState::Unknown,
                _ => OperationState::Completed,
            })
        };
        assert_eq!(s.latest(&line, None, status).unwrap(), Some("b"));
        assert_eq!(s.latest(&line, Some("b"), status).unwrap(), Some("c"));
        assert!(s.latest(&line, None, |_| Err(Error::storage())).is_err());
    }

    #[test]
    fn confirmed_audience_uses_revision_then_turn_even_on_out_of_order_replay() {
        let mut s = Session::default();
        for (record, revision, turn) in [("a", 8, 4), ("b", 8, 6), ("z", 7, 3), ("ba", 8, 5)] {
            s.publish(
                record,
                Publication::Confirmed(Arc::new(Audience {
                    rank: (Some(revision), turn),
                    members: BTreeSet::from(["shared".into(), record.into()]),
                    consultation: (record == "a").then(|| "old".into()),
                    incoming: (record == "a").then(|| "new".into()),
                    selected: vec![],
                    receivers: Value::Null,
                })),
            );
        }
        assert_eq!(
            s.audiences["shared"].members,
            BTreeSet::from(["shared".into(), "b".into()])
        );
        assert_eq!(s.audiences["z"].rank, (Some(7), 3));
        assert!(s.consumed.contains("old"));
        assert!(!s.consumed.contains("other"));
        assert_eq!(s.seated, ["new".to_owned()].into());
        assert!(!s.historical);
        assert!(s.seats("new") && !s.seats("shared"));
        s.publish("legacy", Publication::Historical);
        assert!(s.historical);
        assert!(!s.seats("new"), "older handoffs are not in this ledger");
    }
}
