//! The latest confirmed handoff, keyed by Session and physical receiver.
//! A reservation never publishes a grant. The original controller epoch
//! travels with the frozen group even when it occupies no physical slot.
use super::*;
use serde_json::Value;

#[derive(Default)]
pub(super) struct Receivers(HashMap<(String, String), Arc<Group>>);
struct Group {
    // Imported handoffs have no turn, so any later one replaces them.
    rank: (u64, u64, i64, String),
    members: Vec<(String, u64)>,
}
pub(super) struct Publication {
    targets: Vec<(String, String)>,
    group: Arc<Group>,
}
impl Receivers {
    pub(super) fn restore(c: &Connection) -> Result<Self> {
        let mut groups = Self::default();
        let mut statement=c.prepare("SELECT o.session_id,o.record_id,o.created_at,n.plan_json,n.selection_json,n.applied_json,m.participant_id,m.membership_epoch
           FROM main.native_handoffs n JOIN main.operations o ON o.record_id=n.operation_record_id
           JOIN main.operation_effects e ON e.id=n.effect_id AND e.operation_record_id=o.record_id
           LEFT JOIN main.operation_members m ON m.operation_record_id=o.record_id AND m.identity_id=o.owner_id
           WHERE o.command_type='session.handoff' AND e.state='confirmed' AND n.applied_json IS NOT NULL").map_err(err)?;
        let mut rows = statement.query([]).map_err(err)?;
        while let Some(r) = rows.next().map_err(err)? {
            let owner = r
                .get::<_, Option<String>>(6)
                .map_err(err)?
                .zip(r.get::<_, Option<u64>>(7).map_err(err)?);
            let change = Publication::new(
                &r.get::<_, String>(0).map_err(err)?,
                &r.get::<_, String>(1).map_err(err)?,
                (0, r.get(2).map_err(err)?),
                &r.get::<_, String>(3).map_err(err)?,
                &r.get::<_, String>(4).map_err(err)?,
                &r.get::<_, String>(5).map_err(err)?,
                owner,
            )?;
            groups.publish(change);
        }
        Ok(groups)
    }
    pub(super) fn publish(&mut self, change: Publication) {
        for key in change.targets {
            if self
                .0
                .get(&key)
                .is_none_or(|old| old.rank < change.group.rank)
            {
                self.0.insert(key, change.group.clone());
            }
        }
    }
}
impl Publication {
    pub(super) fn from_attempt(
        a: &Attempt,
        parent: Option<control::Parent>,
    ) -> Result<Option<Self>> {
        let Some(applied) = a.observed.as_ref() else {
            return Ok(None);
        };
        let p = &a.progress;
        let placed = if let Some(parent) = parent {
            if parent.progress.session != p.session
                || parent.progress.record != p.record
                || parent.progress.command != "session.handoff"
                || parent.admission.members.get(&p.participant)
                    != Some(&(p.issuer.clone(), p.epoch))
            {
                return Err(Error::storage());
            }
            (parent.turn()?, parent.created)
        } else {
            (0, a.at)
        };
        Self::new(
            &p.session,
            &p.record,
            placed,
            &a.binding.plan,
            &a.binding.selection,
            applied,
            Some((p.participant.clone(), p.epoch)),
        )
        .map(Some)
    }
    fn new(
        session: &str,
        record: &str,
        (turn, created): (u64, i64),
        plan: &str,
        selection: &str,
        applied: &str,
        owner: Option<(String, u64)>,
    ) -> Result<Self> {
        let plan: Value = serde_json::from_str(plan).map_err(err)?;
        let applied: Value = serde_json::from_str(applied).map_err(err)?;
        let slots: Vec<Value> = serde_json::from_str(selection).map_err(err)?;
        let mut members = vec![];
        let mut targets = vec![];
        if let Some(receivers) = plan["receivers"].as_object() {
            let group = plan["private_connections"]
                .as_array()
                .ok_or_else(Error::storage)?;
            for slot in &slots {
                if group.contains(&slot["runtime_connection_id"])
                    || slot["runtime_connection_id"] == plan["handoff"]["outgoing"]
                {
                    members.push((
                        slot["participant_id"]
                            .as_str()
                            .ok_or_else(Error::storage)?
                            .into(),
                        slot["membership_epoch"]
                            .as_u64()
                            .ok_or_else(Error::storage)?,
                    ));
                }
            }
            members.extend(owner);
            targets.extend(receivers.keys().map(|id| (session.to_owned(), id.clone())));
        }
        let rank = (
            applied["audience_revision"].as_u64().unwrap_or_default(),
            turn,
            created,
            record.into(),
        );
        Ok(Self {
            targets,
            group: Arc::new(Group { rank, members }),
        })
    }
}
pub(crate) fn current(c: &Connection, session: &str, runtime: &str) -> Result<Vec<(String, u64)>> {
    let owner = crate::authority_facts::active_owner(c).ok_or_else(Error::storage)?;
    if !owner.current() {
        return Err(Error::forbidden());
    }
    crate::authority_facts::used_process_state();
    let index = ledger(&owner)?.receivers.read().map_err(err)?;
    Ok(index
        .0
        .get(&(session.into(), runtime.into()))
        .map(|group| group.members.clone())
        .unwrap_or_default())
}
