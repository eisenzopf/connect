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
    // The newest started original wins, including uncertain submissions.
    cuts: HashMap<String, BTreeSet<(i64, String)>>,
    // Previous audiences order by observed revision, not admission time.
    audiences: HashMap<String, Arc<Audience>>,
}

pub(super) struct Audience {
    rank: (Option<u64>, String),
    members: BTreeSet<String>,
    consultation: Option<String>,
}

pub(super) enum Publication {
    Reserved,
    Historical,
    Started(i64, Vec<String>),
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
        let plan: Value = serde_json::from_str(&a.binding.plan).map_err(err)?;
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
                rank: (applied["audience_revision"].as_u64(), p.record.clone()),
                members,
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
        Ok(Self::Started(parent.created, connections))
    }
}

impl Session {
    pub(super) fn publish(&mut self, record: &str, change: Publication) {
        match change {
            Publication::Reserved => {}
            Publication::Historical => self.historical = true,
            Publication::Started(created, connections) => {
                for id in connections {
                    self.cuts
                        .entry(id)
                        .or_default()
                        .insert((created, record.into()));
                }
            }
            Publication::Confirmed(group) => {
                if let Some(id) = &group.consultation {
                    self.consumed.insert(id.clone());
                }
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

pub(crate) fn members(
    c: &Connection,
    runtime: &str,
    session: &str,
    source: &str,
) -> Result<Lookup<BTreeSet<String>>> {
    read(c, runtime, session, |group, _, _| {
        Ok(group
            .audiences
            .get(source)
            .map(|g| g.members.clone())
            .unwrap_or_default())
    })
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
    fn latest_cut_follows_lineage_and_uncertainty_blocks_older_authority() {
        let mut s = Session::default();
        for (record, created, id) in [
            ("z", 10, "child"),
            ("a", 11, "parent"),
            ("b", 11, "child"),
            ("refused", 12, "child"),
            ("foreign", 13, "other"),
        ] {
            s.publish(record, Publication::Started(created, vec![id.into()]));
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
        assert_eq!(s.latest(&line, Some("b"), status).unwrap(), Some("a"));
        assert!(s.latest(&line, None, |_| Err(Error::storage())).is_err());
    }

    #[test]
    fn confirmed_audience_uses_revision_then_record_even_on_out_of_order_replay() {
        let mut s = Session::default();
        for (record, revision) in [("a", 8), ("b", 8), ("z", 7), ("aa", 8)] {
            s.publish(
                record,
                Publication::Confirmed(Arc::new(Audience {
                    rank: (Some(revision), record.into()),
                    members: BTreeSet::from(["shared".into(), record.into()]),
                    consultation: (record == "a").then(|| "old".into()),
                })),
            );
        }
        assert_eq!(
            s.audiences["shared"].members,
            BTreeSet::from(["shared".into(), "b".into()])
        );
        assert_eq!(s.audiences["z"].rank, (Some(7), "z".into()));
        assert!(s.consumed.contains("old"));
        assert!(!s.consumed.contains("other"));
        assert!(!s.historical);
        s.publish("legacy", Publication::Historical);
        assert!(s.historical);
    }
}
