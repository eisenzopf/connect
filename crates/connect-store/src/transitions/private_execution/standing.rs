//! Where a private consultation stands, worked out from what the journal
//! recorded about it. The generated chart starts from this answer. No caller
//! states the source of its own transition.
//!
//! `Committing` and the live owner's closing of a private device are never
//! recorded, so this can't report them. Only the live Session can refuse a
//! command for those reasons.
use super::*;
use crate::runtime_membership::topology::attempts::control as native_control;
pub(crate) use connect_orchestration::typed::connection_selection::SessionConsultation as Floor;

/// What a new return or handoff has to know about the consultation it names.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct Standing {
    pub floor: Floor,
    /// Connect has decoded audio from the consultant in this private audience.
    /// Silence later, a mute or a device move does not take that back.
    pub heard: bool,
}

/// One attempt by its own evidence. Before its first evidence a signed
/// consultation is only reserved.
pub(super) fn attempt(previous: Option<&Attempt>) -> Floor {
    let Some(a) = previous else {
        return Floor::Reserving;
    };
    if a.unchanged {
        // Its switch never happened. A return leaves the talk private.
        return if a.origin.restore {
            Floor::Private
        } else {
            Floor::Public
        };
    }
    if a.ended.is_some() {
        return Floor::Public;
    }
    // A switch that is proved to have changed nothing counts as never made.
    match (a.origin.restore, a.submitted(), a.applied.is_some()) {
        // An admitted return changes nothing until its one attempt begins.
        (true, false, _) => Floor::Private,
        (true, true, false) => Floor::Restoring,
        (true, true, true) => Floor::Public,
        (false, false, _) => Floor::Preparing,
        (false, true, false) if a.uncertain => Floor::Uncertain,
        (false, true, false) => Floor::Publishing,
        // Losing someone afterwards doesn't undo the private audience.
        (false, true, true) => Floor::Private,
    }
}

impl State {
    /// The consultation together with the one return that began.
    pub(super) fn consultation(&self, record: &str) -> Option<Floor> {
        let own = attempt(Some(self.attempt(record)?));
        let back = self.returning.get(record).and_then(|id| self.attempt(id));
        Some(match back {
            Some(back) if own == Floor::Private => attempt(Some(back)),
            _ => own,
        })
    }
}

/// Where the consultation stands that a new return or handoff names. `None`
/// means that this installation's journal doesn't know it, and its imported
/// rows remain its proof.
pub(crate) fn recorded(c: &Connection, record: &str) -> Result<Option<Floor>> {
    let Some(owner) = crate::authority_facts::active_owner(c) else {
        return Ok(None);
    };
    let Some(index) = owner.private_executions.get() else {
        return Ok(None);
    };
    crate::authority_facts::used_process_state();
    if !owner.current() {
        return Err(Error::forbidden());
    }
    // Never take the control or handoff locks under the private directory.
    let began = {
        let state = index.0.read().map_err(err)?;
        state
            .consultation(record)
            .zip(state.attempt(record).cloned())
    };
    let ended = || -> Result<Option<bool>> {
        Ok(native_control::state(&owner, record)?.map(|state| floor::over(state, false)))
    };
    Ok(match began {
        // Signed, and nothing of its private side recorded yet.
        None => ended()?.map(|ended| {
            if ended {
                Floor::Public
            } else {
                Floor::Reserving
            }
        }),
        Some((Floor::Preparing, _)) if ended()? == Some(true) => Some(Floor::Public),
        // A handoff that switched took the private audience with it.
        Some((Floor::Private, a))
            if links::media::consumed(c, &a.origin.session, &a.runtime, record)? =>
        {
            Some(Floor::Public)
        }
        Some((floor, _)) => Some(floor),
    })
}

/// The same for a command that names this consultation.
pub(crate) fn named(c: &Connection, record: &str) -> Result<Option<Standing>> {
    let Some(floor) = recorded(c, record)? else {
        return Ok(None);
    };
    let owner = crate::authority_facts::active_owner(c).ok_or_else(Error::forbidden)?;
    let index = owner.private_executions.get().ok_or_else(Error::storage)?;
    let state = index.0.read().map_err(err)?;
    let heard = state.attempt(record).is_some_and(|a| a.decoded);
    Ok(Some(Standing { floor, heard }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::transitions::handoff_control::chart::select;
    use connect_orchestration::typed::connection_selection::{Event, GuardValues};

    fn data(restore: bool, id: &str, version: i64, change: Change) -> Evidence {
        Evidence {
            origin: Origin {
                tenant: 1,
                actor: 2,
                room: 3,
                id: id.into(),
                hash: "original".into(),
                restore,
                session: "session".into(),
            },
            version,
            at: 10,
            ordinary_anchor: 0,
            change,
            progress: None,
            media: Vec::new(),
        }
    }
    fn plan(id: &str) -> Plan {
        let plan = serde_json::json!({"operation_id":id}).to_string();
        Plan {
            worker: "worker".into(),
            until: 50,
            attempt: format!("attempt-{id}"),
            effect: format!("effect-{id}"),
            selection: "{}".into(),
            digest: hex::encode(Sha256::digest(plan.as_bytes())),
            plan,
        }
    }
    fn add(state: &mut State, e: Evidence) {
        let next = state.next(&e).unwrap();
        state.publish(Arc::new(next));
    }
    fn consult(state: &mut State, steps: Vec<Change>) {
        let first = Change::Prepare {
            plan: plan("consult"),
            credential: "cred".into(),
            runtime: "boot".into(),
            expires: 50,
        };
        for (i, change) in std::iter::once(first).chain(steps).enumerate() {
            add(state, data(false, "consult", i as i64 + 1, change));
        }
    }
    fn come_back(state: &mut State, id: &str, steps: Vec<Change>) {
        let first = Change::Return {
            target: Target {
                source: "consult".into(),
                context: "{}".into(),
                audience: "[]".into(),
            },
            credential: "cred".into(),
            runtime: "boot".into(),
        };
        for (i, change) in std::iter::once(first).chain(steps).enumerate() {
            add(state, data(true, id, i as i64 + 1, change));
        }
    }
    fn applied() -> Change {
        Change::Applied("{}".into())
    }

    #[test]
    fn a_consultation_stands_where_its_own_record_says() {
        let of = |steps: Vec<Change>| {
            let mut state = State::default();
            consult(&mut state, steps);
            state.consultation("consult")
        };
        assert_eq!(State::default().consultation("consult"), None);
        assert_eq!(attempt(None), Floor::Reserving);
        assert_eq!(
            of(vec![Change::Begin, Change::NotApplied]),
            Some(Floor::Preparing),
            "its original ends next"
        );
        assert_eq!(of(vec![]), Some(Floor::Preparing));
        assert_eq!(of(vec![Change::Begin]), Some(Floor::Publishing));
        assert_eq!(
            of(vec![Change::Begin, Change::Uncertain]),
            Some(Floor::Uncertain)
        );
        assert_eq!(
            of(vec![Change::Begin, Change::Uncertain, applied()]),
            Some(Floor::Private)
        );
        assert_eq!(
            of(vec![Change::Begin, applied(), Change::Decoded]),
            Some(Floor::Private)
        );
        assert_eq!(
            of(vec![
                Change::Begin,
                applied(),
                Change::Failure("consultant-ended".into())
            ]),
            Some(Floor::Private)
        );
        assert_eq!(
            of(vec![Change::Begin, Change::NotApplied]),
            Some(Floor::Public)
        );
    }

    #[test]
    fn a_return_that_never_switched_leaves_the_consultation_private() {
        let mut state = State::default();
        consult(&mut state, vec![Change::Begin, applied()]);
        come_back(
            &mut state,
            "refused",
            vec![Change::Restore(plan("refused")), Change::Begin],
        );
        assert_eq!(state.consultation("consult"), Some(Floor::Restoring));
        add(&mut state, data(true, "refused", 4, Change::NotApplied));
        assert_eq!(state.consultation("consult"), Some(Floor::Private));
        come_back(
            &mut state,
            "back",
            vec![Change::Restore(plan("back")), Change::Begin, applied()],
        );
        assert_eq!(state.consultation("consult"), Some(Floor::Public));
    }

    #[test]
    fn a_return_counts_from_its_begin_and_ends_the_consultation_when_applied() {
        let mut state = State::default();
        consult(&mut state, vec![Change::Begin, applied()]);
        come_back(
            &mut state,
            "waiting",
            vec![Change::Restore(plan("waiting"))],
        );
        assert_eq!(state.consultation("consult"), Some(Floor::Private));
        come_back(
            &mut state,
            "refused",
            vec![
                Change::Restore(plan("refused")),
                Change::Begin,
                Change::NotApplied,
            ],
        );
        assert_eq!(state.consultation("consult"), Some(Floor::Private));
        come_back(
            &mut state,
            "back",
            vec![Change::Restore(plan("back")), Change::Begin],
        );
        assert_eq!(state.consultation("consult"), Some(Floor::Restoring));
        add(&mut state, data(true, "back", 4, Change::Uncertain));
        assert_eq!(state.consultation("consult"), Some(Floor::Restoring));
        add(&mut state, data(true, "back", 5, applied()));
        assert_eq!(state.consultation("consult"), Some(Floor::Public));
    }

    /// Every recorded state against every event the Store writes for a
    /// consultation. One pair missing from the list, or one too many, fails.
    #[test]
    fn each_recorded_state_accepts_only_its_own_events() {
        let guards = || GuardValues {
            event_custody_matches_fact_custody: true,
            event_applied_witness: true,
            event_binding_matches_fact_binding: true,
            fact_private_scope: true,
            fact_private_audio_heard: true,
            fact_current_authority: true,
            fact_reserved_capacity: true,
            fact_allowed_overlap: true,
            fact_transfer_scope: true,
            fact_parties_present: true,
            event_definitely_not_applied: true,
            fact_consultant_present: true,
            fact_not_remote_alone: true,
            event_revision: Some(1),
            fact_revision: Some(1),
            event_now: Some(1),
            fact_prepare_deadline: Some(2),
            ..GuardValues::default()
        };
        let accepted = |floor| {
            [
                (
                    "consult",
                    Event::SessionConsultDurable,
                    &["journal.reserveConsultation"][..],
                ),
                (
                    "reserved",
                    Event::ConsultReserved,
                    &["adapter.preparePrivateLeg"],
                ),
                (
                    "begin",
                    Event::ConsultPrepared,
                    &["core.publishPrivateGraph"],
                ),
                (
                    "unknown",
                    Event::ConsultUnknown,
                    &["executor.reconcileOriginalCut"],
                ),
                (
                    "applied",
                    Event::ConsultAppliedPartiesPresent,
                    &["journal.recordConsult"],
                ),
                (
                    "not applied",
                    Event::ConsultRefused,
                    &["adapter.discardCandidate"],
                ),
                (
                    "return",
                    Event::SessionConsultReturn,
                    &["core.restoreExactGraph"],
                ),
                (
                    "handoff",
                    Event::SessionHandoffLinkedHeard,
                    &["journal.reserveMoveAndOutbox"],
                ),
                (
                    "return unknown",
                    Event::ReturnUnknown,
                    &["executor.reconcileOriginalCut"],
                ),
                (
                    "return applied",
                    Event::ReturnAppliedWithAgent,
                    &["adapter.joinPrivateCandidate", "journal.recordReturn"],
                ),
                (
                    "return not applied",
                    Event::ReturnRefusedPartiesPresent,
                    &["journal.settleOriginal"],
                ),
            ]
            .into_iter()
            .filter(|(_, event, effects)| select(floor, *event, guards(), effects).is_ok())
            .map(|(name, ..)| name)
            .collect::<Vec<_>>()
        };
        assert_eq!(accepted(Floor::Public), ["consult"]);
        assert_eq!(accepted(Floor::Reserving), ["reserved"]);
        assert_eq!(accepted(Floor::Preparing), ["begin", "not applied"]);
        assert_eq!(
            accepted(Floor::Publishing),
            ["unknown", "applied", "not applied"]
        );
        assert_eq!(accepted(Floor::Uncertain), ["applied", "not applied"]);
        assert_eq!(accepted(Floor::Private), ["return", "handoff"]);
        assert_eq!(
            accepted(Floor::Restoring),
            ["return unknown", "return applied", "return not applied"]
        );
    }
}
