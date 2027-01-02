//! Controlled media host. Stage on an isolated roster and exercise the same
//! ordered three-fact append as the service. Never publish a failed invitation.
use super::*;
use connect_durable::session_journal::{Delivery, Fact, Phase};

impl Owner {
    pub(super) fn consultation_join(
        &mut self,
        store: &Store,
        join: crate::RuntimeConsultationJoin,
    ) -> Result<()> {
        if self.phone.is_some() {
            return Err(Error::forbidden());
        }
        let join = Arc::new(join);
        let [(caller, invite), (delegate, accept)] = join.commands();
        let (mut roster, mut routes) = self
            .roster
            .preview_for_test(&self.routes)
            .map_err(|_| Error::forbidden())?;
        let Action::Invite { participants, .. } = &invite.action else {
            return Err(Error::forbidden());
        };
        let Action::Accept { capabilities } = &accept.action else {
            return Err(Error::forbidden());
        };
        if participants.as_slice() != [delegate.member.participant_id.as_str()] {
            return Err(Error::forbidden());
        }
        let now = crate::now();
        let original = |r: &Request| Original {
            id: OriginalId::new(&r.operation_id).unwrap(),
            digest: hex::encode(Sha256::digest(serde_jcs::to_vec(r).unwrap())),
        };
        let actor = |p: &RuntimeSessionAdmission| membership::Actor {
            identity: IdentityId::new(&p.member.identity_id).unwrap(),
            admin: p.actor.permits("admin"),
            manage_sessions: p.actor.permits("session.manage"),
            place: None,
        };
        let issued = roster
            .invite(
                &mut routes,
                &original(invite),
                &actor(caller),
                invite.expected_revision,
                vec![self.grant(&delegate.member)],
            )
            .map_err(|_| Error::forbidden())?;
        unobserved(&issued)?;
        let accepted = roster
            .accept(
                &mut routes,
                &original(accept),
                &actor(delegate),
                accept.expected_revision,
            )
            .map_err(|_| Error::forbidden())?;
        unobserved(&accepted)?;
        let fact = |p: &RuntimeSessionAdmission,
                    req: &Request,
                    answer: &membership::Answer|
         -> Result<Fact> {
            let intent = answer
                .decision()
                .and_then(|v| v.intent.as_ref())
                .ok_or_else(Error::forbidden)?;
            let key = connect_durable::movement_ledger::session_address(
                p.tenant_k,
                p.conversation_k,
                &req.session_id,
            );
            let body = serde_json::to_vec(&json!({
                "consultation_parent": join.parent(),
                "request": req,
                "base_revision": intent.base_revision,
                "revision": intent.revision,
                "issuer": {"identity": p.member.identity_id, "participant": p.member.participant_id, "epoch": p.member.membership_epoch}
            })).unwrap();
            let deliveries = intent
                .audience
                .iter()
                .map(|id| {
                    let member = p.resolve(id.as_str())?;
                    Ok(Delivery {
                        recipient_k: member.principal_k,
                        membership_epoch: Some(member.member.membership_epoch.try_into().unwrap()),
                        projection: 1,
                    })
                })
                .collect::<Result<Vec<_>>>()?;
            Ok(Fact {
                tenant_k: p.tenant_k,
                conversation_k: Some(p.conversation_k),
                session_k: Some(key),
                subject_kind: 7,
                subject_k: key,
                actor_k: p.resolve(&p.member.identity_id)?.principal_k,
                revision: Some(intent.revision.try_into().unwrap()),
                occurred_ms: now * 1000,
                phase: Phase::Immediate {
                    mutation_id: req.operation_id.clone(),
                    digest: Sha256::digest(&body).into(),
                },
                body,
                deliveries,
            })
        };
        let writer = crate::transitions::native_streams::witness::writer(store)?;
        let (facts, witness) = join.group(
            &writer,
            [
                fact(caller, invite, &issued)?,
                fact(delegate, accept, &accepted)?,
            ],
        )?;
        // Each original keeps the view its own command published.
        let mut committed = Vec::new();
        for (command, answer) in [(invite, &issued), (accept, &accepted)] {
            let original = facts
                .iter()
                .find(|f| {
                    f.subject_kind == 7
                        && matches!(&f.phase, Phase::Immediate { mutation_id, .. } if *mutation_id == command.operation_id)
                })
                .ok_or_else(Error::storage)?;
            let revision = answer
                .decision()
                .and_then(|v| v.intent.as_ref())
                .ok_or_else(Error::forbidden)?
                .revision;
            committed.push((
                original.body.clone(),
                command.operation_id.clone(),
                revision,
            ));
        }
        let issuers = [&caller.member.identity_id, &delegate.member.identity_id];
        let pin = join.clone();
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(writer.write(move |tx| {
                tx.append_consultation_join(&facts, &witness)?;
                tx.guard_session_commit(move || pin.current())?;
                Ok(())
            }))
            .map_err(|_| Error::storage())?;
        self.roster = roster;
        self.routes = routes;
        self.accepted
            .insert(delegate.member.participant_id.clone(), capabilities.clone());
        self._directory = Some(caller.directory());
        join.publish()?;
        let roster = self.published(&caller.directory(), now)?;
        for ((body, operation, revision), issuer) in committed.into_iter().zip(issuers) {
            let mut view = roster.session.clone();
            view.revision = revision;
            view.topology_revision = revision;
            self.committed.push(CommittedControl {
                body,
                issuer: issuer.clone(),
                operation: Some(operation),
                data: connect_protocol::events::JournalData::SessionControl(view),
            });
        }
        store.publish_runtime_roster(roster)?;
        Ok(())
    }
}
