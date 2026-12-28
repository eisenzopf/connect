//! A single command fact freezes the issuer, original Session appearances,
//! exact intent generation and replayable outcome. No separate audience,
//! end-intent or operation rows are created.
use super::{journal::*, *};
use crate::operations::{
    application::{Original, Originals},
    receipts::Saved,
    refusals, OperationCommit,
};
use connect_protocol::{Operation, Outcome};

impl Command {
    pub(super) fn next(
        &self,
        old: Option<&Row>,
        scope: &Scope,
        id: &str,
        at: i64,
    ) -> Result<Option<Row>> {
        let Ok(decision) = &self.decision else {
            return if old.is_none() {
                Ok(None)
            } else {
                Err(conflict())
            };
        };
        let actor_matches = |members: &[Member]| {
            members.iter().any(|m| {
                m.identity == scope.actor
                    && m.participant == self.participant.0
                    && m.epoch == self.participant.1
            })
        };
        let task = self.task.as_ref().map(|t| t.task_id.clone());
        let row = match (decision, &self.op, old) {
            (
                Mutation::Dial {
                    audience,
                    peer,
                    installation_copy,
                },
                Operation::SipDial {
                    session_id,
                    destination,
                    ..
                },
                None,
            ) => {
                if !valid_destination(destination)
                    || session_id.is_empty()
                    || !actor_matches(audience)
                    || audience.len() > 256
                    || !audience.iter().any(|m| m.identity == *peer)
                    || audience
                        .iter()
                        .any(|m| m.epoch == 0 || m.participant.is_empty() || m.identity.is_empty())
                    || audience
                        .windows(2)
                        .any(|p| p[0].participant >= p[1].participant)
                {
                    return Err(Error::storage());
                }
                Row {
                    leg: SipLeg {
                        id: id.into(),
                        conversation_id: scope.cid.clone(),
                        session_id: session_id.clone(),
                        destination: destination.clone(),
                        state: "pending".into(),
                        connection_id: None,
                        ended_reason: None,
                        end_requested: false,
                        created_at: at,
                        updated_at: at,
                        custody: None,
                    },
                    scope: scope.clone(),
                    credential: self.credential.clone(),
                    task,
                    peer: peer.clone(),
                    audience: audience.clone(),
                    end: None,
                    installation_copy: installation_copy.clone(),
                    released: false,
                    dialled_at: None,
                    claimed_here: false,
                    order: 0,
                    revision: 0,
                    digest: [0; 32],
                }
            }
            (
                Mutation::End { generation, cancel },
                Operation::SipEnd {
                    sip_leg_id,
                    request_id,
                    ..
                },
                Some(old),
            ) => {
                if sip_leg_id != id
                    || generation.is_empty()
                    || !actor_matches(&old.audience)
                    || !old.may_end(&scope.actor)
                    || (*cancel && !matches!(old.leg.state.as_str(), "starting" | "pending"))
                    || (!*cancel && old.leg.state == "pending")
                    || old.leg.state == "uncertain"
                {
                    return Err(conflict());
                }
                let mut row = old.clone();
                if !old.terminal() {
                    // An uncommitted hangup may be superseded. Its claimant
                    // cannot acquire the replacement issuer's generation.
                    if *cancel {
                        row.leg.state = "cancelled".into();
                    } else if old.leg.state == "ending" {
                        row.leg.state = "active".into();
                    }
                    row.leg.end_requested = !*cancel;
                    row.leg.updated_at = at;
                    row.end = Some(Intent {
                        id: generation.clone(),
                        request: request_id.clone(),
                        actor: scope.actor.clone(),
                        credential: self.credential.clone(),
                        task,
                    });
                }
                row
            }
            (
                Mutation::Release {
                    decided_by,
                    ended_runtime,
                },
                Operation::SipRelease {
                    sip_leg_id,
                    release,
                    ..
                },
                Some(old),
            ) => {
                if sip_leg_id != id || self.task.is_some() || !old.may_end(&scope.actor) {
                    return Err(conflict());
                }
                if *ended_runtime == old.foreign(&decided_by.copy) {
                    return Err(conflict());
                }
                if *ended_runtime {
                    crate::copied_calls::replay_own(&self.credential, &old.own(), at, release)?;
                } else {
                    crate::copied_calls::replay(
                        &self.credential,
                        &old.copied(),
                        decided_by,
                        release,
                    )?;
                }
                Row {
                    released: true,
                    ..old.clone()
                }
            }
            _ => return Err(Error::storage()),
        };
        Ok(Some(row))
    }

    pub(super) fn register(
        self,
        scope: &Scope,
        at: i64,
        row: Option<&Row>,
        originals: &Originals,
    ) -> Result<((String, String), Saved)> {
        let id = self.op.request_id().ok_or_else(Error::storage)?.to_owned();
        let result = match self.decision {
            Ok(_) => Ok(Outcome::SipLeg(row.ok_or_else(Error::storage)?.leg.clone())),
            Err(e) => Err(e),
        };
        let saved = Saved {
            digest: self.digest,
            resources: self.resources,
            operation: self.op,
            result,
            conversation_id: Some(scope.cid.clone()),
            task_id: self.task.as_ref().map(|v| v.task_id.clone()),
            grant_id: self.task.and_then(|v| v.grant_id),
            participant: Some(self.participant),
            authority: "member".into(),
        };
        if saved.task_id.is_none() {
            originals.install(Original {
                tenant: scope.tenant_id.clone(),
                owner: scope.actor.clone(),
                id: id.clone(),
                command: saved.operation.required_scope().into(),
                digest: saved.digest.clone(),
                conversation: Some(scope.cid.clone()),
                at,
                receipt: Some(Arc::new(saved.clone())),
                result: None,
            })?;
        }
        Ok(((scope.actor.clone(), id), saved))
    }
}
fn decide(
    c: &Connection,
    store: &Store,
    index: &Index,
    actor: &Actor,
    op: &Operation,
) -> Result<Mutation> {
    match op {
        Operation::SipDial {
            conversation_id,
            session_id,
            destination,
            ..
        } => {
            let session = crate::sessions::get(c, conversation_id, session_id)?;
            crate::sessions::require_original_epoch(c, &actor.identity_id, &session)?;
            crate::sessions::require_original_epoch(c, &session.participant_id, &session)?;
            require_dial_authority(actor, &session)?;
            if !valid_destination(destination) {
                return Err(Error::new(
                    "invalid-request",
                    "SIP destination must be a bounded sip: URI",
                ));
            }
            if crate::membership::journal::room(c, conversation_id)?.closed
                || crate::session_media::fenced(c, conversation_id)?
            {
                return Err(Error::new(
                    "conversation-closed",
                    "Conversation no longer accepts SIP legs",
                ));
            }
            if index.read()?.legs.len() as u64 >= store.limits().operation_receipts {
                return Err(Error::new("capacity-exceeded", "SIP leg capacity exceeded"));
            }
            let audience = crate::audience::session_runtime(c)?
                .memberships
                .sip_members(conversation_id, session_id)?;
            Ok(Mutation::Dial {
                audience: audience
                    .into_iter()
                    .map(|(identity, participant, epoch)| Member {
                        identity,
                        participant,
                        epoch,
                    })
                    .collect(),
                peer: session.participant_id,
                installation_copy: Some(index.read()?.copy.clone()),
            })
        }
        Operation::SipEnd {
            conversation_id,
            sip_leg_id,
            ..
        } => {
            let rows = index.read()?;
            let row = rows
                .legs
                .get(sip_leg_id)
                .filter(|r| &r.scope.cid == conversation_id)
                .ok_or_else(Error::forbidden)?;
            if !row.may_end(&actor.identity_id) {
                return Err(Error::forbidden());
            }
            let dispatched = rows.dispatched.contains_key(sip_leg_id);
            // The original may still dial or be on this leg, so this copy can
            // neither cancel it nor hang it up.
            if row.leg.state == "uncertain"
                || (row.leg.state == "ending" && dispatched)
                || (!row.terminal() && row.foreign(&rows.copy))
            {
                return Err(Error::new(
                    "provider-uncertain",
                    "Reconcile the outstanding SIP request before ending",
                ));
            }
            let cancel = row.leg.state == "pending" || (row.leg.state == "starting" && !dispatched);
            Ok(Mutation::End {
                generation: uuid::Uuid::new_v4().to_string(),
                cancel,
            })
        }
        Operation::SipRelease {
            conversation_id,
            sip_leg_id,
            release,
            ..
        } => {
            let rows = index.read()?;
            let row = rows
                .legs
                .get(sip_leg_id)
                .filter(|r| &r.scope.cid == conversation_id)
                .ok_or_else(Error::forbidden)?;
            let may_end = row.may_end(&actor.identity_id);
            let ended_runtime = !row.foreign(&rows.copy);
            if ended_runtime {
                crate::copied_calls::decide_own(
                    actor,
                    may_end,
                    &row.own(),
                    crate::now(),
                    !store.takes_incoming_calls(),
                    release,
                )?;
            } else {
                crate::copied_calls::decide(
                    actor,
                    may_end,
                    &row.copied(),
                    &rows.decider(),
                    release,
                )?;
            }
            Ok(Mutation::Release {
                decided_by: rows.decider(),
                ended_runtime,
            })
        }
        _ => Err(Error::storage()),
    }
}
pub(crate) fn stage(
    c: &Connection,
    store: &Store,
    actor: &Actor,
    op: &Operation,
    resources: Vec<String>,
    digest: &str,
    task: Option<&crate::artifact_links::TaskLinkContext>,
) -> Result<OperationCommit> {
    let index = required(c)?;
    let cid = op.conversation_id().ok_or_else(Error::storage)?;
    let member = crate::audience::member(c, &actor.identity_id, cid, true)?;
    let room = crate::membership::journal::room(c, cid)?;
    let (tenant, principal) =
        crate::identity::directory::keys(c, &actor.identity_id, &room.tenant)?;
    let scope = Scope {
        cid: cid.into(),
        room: room.key,
        tenant,
        tenant_id: room.tenant,
        actor: actor.identity_id.clone(),
        principal,
    };
    let releases = matches!(op, Operation::SipRelease { .. });
    if releases && task.is_some() {
        return Err(Error::forbidden());
    }
    let decision = decide(c, store, &index, actor, op);
    let id = match (&decision, op) {
        (
            Ok(_),
            Operation::SipEnd { sip_leg_id, .. } | Operation::SipRelease { sip_leg_id, .. },
        ) => sip_leg_id.clone(),
        // An end that cannot be decided while a request to the phone network
        // is outstanding stays recorded under its request.
        (Err(e), _) if !releases && e.code == "provider-uncertain" => {
            uuid::Uuid::new_v4().to_string()
        }
        #[cfg(test)]
        (Err(e), _)
            if !releases && refusals::before_dialling(e) && refusals::recorded_for_test() =>
        {
            uuid::Uuid::new_v4().to_string()
        }
        // Neither a refused release nor a refused dial or end is recorded, so
        // the same request can be made again once it is right.
        (Err(e), _) if !releases && refusals::before_dialling(e) => {
            return Ok(refusals::unrecorded(e.clone()))
        }
        (Err(e), _) => return Err(e.clone()),
        (Ok(_), _) => uuid::Uuid::new_v4().to_string(),
    };
    let problem = decision.as_ref().err().cloned();
    let command = Command {
        op: op.clone(),
        credential: actor.credential_id.clone(),
        digest: digest.into(),
        resources,
        participant: (member.participant_id, member.membership_epoch),
        task: task.cloned(),
        decision,
    };
    let originals = crate::operations::application::installed(c).ok_or_else(unavailable)?;
    let candidate = index.prepare(store, scope, id, Change::Command(Box::new(command)))?;
    let outcome = match problem {
        Some(e) => Err(e),
        None => Ok(Outcome::SipLeg(
            candidate
                .row
                .as_ref()
                .ok_or_else(Error::storage)?
                .leg
                .clone(),
        )),
    };
    index.stage(store, candidate, originals, actor.expires_at)?;
    Ok(OperationCommit {
        outcome,
        new_receipt: true,
    })
}
pub(crate) fn saved(c: &Connection, who: &str, id: &str) -> Result<Option<Saved>> {
    let Some(index) = crate::voice::journal::installed(c) else {
        return Ok(None);
    };
    let rows = index.sip.read()?;
    Ok(rows.requests.get(&(who.into(), id.into())).cloned())
}
pub(crate) fn owner(c: &Connection, cid: &str, id: &str) -> Result<Option<String>> {
    let index = required(c)?;
    let rows = index.read()?;
    Ok(rows
        .legs
        .get(id)
        .filter(|r| r.scope.cid == cid)
        .map(|r| r.scope.actor.clone()))
}
pub(crate) fn original(c: &Connection, cid: &str, id: &str, who: &str) -> Result<bool> {
    let m = match crate::audience::member(c, who, cid, true) {
        Ok(m) => m,
        Err(e) if e.code == "forbidden" => return Ok(false),
        Err(e) => return Err(e),
    };
    let index = required(c)?;
    let rows = index.read()?;
    Ok(rows.legs.get(id).is_some_and(|r| {
        r.scope.cid == cid
            && r.audience.iter().any(|a| {
                a.identity == who
                    && a.participant == m.participant_id
                    && a.epoch == m.membership_epoch
            })
    }))
}
pub(crate) fn members(c: &Connection, cid: &str, id: &str) -> Result<Vec<String>> {
    let row = required(c)?.row(id)?;
    if row.scope.cid != cid {
        return Err(Error::forbidden());
    }
    Ok(row.audience.into_iter().map(|a| a.identity).collect())
}
