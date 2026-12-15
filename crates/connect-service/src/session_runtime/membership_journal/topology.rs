//! Confirmed movement effects share the Session revision and receipt lane.
//! A movement is identified by its immutable operation record. It cannot be
//! submitted as a client command or used to grant a new participant epoch.
use super::*;
use crate::canonical_runtime::Runtime as Server;
use connect_protocol::Error;
use connect_store::ConfirmedTopology;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Movement {
    pub(super) effect: ConfirmedTopology,
    pub(super) issuer: Member,
}

impl Movement {
    fn stage(
        &self,
        runtime: &Runtime,
        dir: &Directory,
        session_k: i64,
        now: u64,
        at: i64,
    ) -> Result<Option<(SlotRef, MembershipStamp, Fact)>, Refusal> {
        let change = &self.effect;
        let actor = dir.member(&change.issuer)?;
        if !actor.same_appearance(&self.issuer)
            || change.conversation != dir.conversation.as_str()
            || change.record.is_empty()
        {
            return Err(Refusal::WrongScope);
        }
        let id = SessionId::new(&change.session).map_err(|_| Refusal::WrongScope)?;
        let slot = runtime
            .resolve(&SessionKey {
                tenant: dir.tenant.clone(),
                session: id,
            })
            .map_err(|_| Refusal::Unavailable)?;
        let body = serde_jcs::to_vec(self).map_err(|_| Refusal::InvalidRequest)?;
        let digest: [u8; 32] = Sha256::digest(&body).into();
        let mutation_id = format!(
            "topology_{}",
            hex::encode(Sha256::digest(change.record.as_bytes()))
        );
        let original = Original {
            id: OriginalId::new(&mutation_id).map_err(|_| Refusal::WrongScope)?,
            digest: hex::encode(digest),
        };
        let handoff = change
            .handoff
            .as_ref()
            .map(|h| {
                Ok((
                    ParticipantId::new(&h.incoming).map_err(|_| Refusal::WrongScope)?,
                    h.epoch,
                    Role::new(&h.role).map_err(|_| Refusal::WrongScope)?,
                    ParticipantId::new(&h.outgoing).map_err(|_| Refusal::WrongScope)?,
                    h.prior_epoch,
                    h.leave,
                ))
            })
            .transpose()?;
        let request = MembershipRequest {
            original,
            actor: Actor::member(
                IdentityId::new(&actor.identity).map_err(|_| Refusal::WrongScope)?,
            ),
            expected: Some(change.base),
            action: MembershipAction::ConfirmTopology { handoff },
            deadline: u64::MAX,
        };
        let MembershipStage::Write { stamp, intent } =
            runtime.stage_membership(slot, now, request)?
        else {
            return Ok(None);
        };
        let deliveries = recipients(dir, &stamp).inspect_err(|_| {
            let _ = runtime.finish_membership(&stamp, now, MembershipWrite::RolledBack);
        })?;
        Ok(Some((
            slot,
            stamp,
            Fact {
                tenant_k: dir.tenant_k,
                conversation_k: Some(dir.conversation_k),
                session_k: Some(session_k),
                subject_kind: SUBJECT_SESSION,
                subject_k: session_k,
                actor_k: actor.principal,
                revision: Some(intent.revision as i64),
                occurred_ms: at,
                phase: Phase::Immediate {
                    mutation_id,
                    digest,
                },
                body,
                deliveries,
            },
        )))
    }

    pub(super) fn restore(
        &self,
        runtime: &Runtime,
        dir: &Directory,
        k: i64,
        views: &projection::Views,
        entry: &Fact,
        seq: i64,
        now: u64,
    ) -> Result<(), Refusal> {
        let (_, stamp, mut expected) = self
            .stage(runtime, dir, k, now, entry.occurred_ms)?
            .ok_or(Refusal::Conflict)?;
        expected.deliveries.sort_unstable_by_key(|d| d.recipient_k);
        if &expected != entry {
            return Err(Refusal::Conflict);
        }
        runtime.precommit_membership(&stamp, now, true)?;
        runtime
            .finish_membership(&stamp, now, MembershipWrite::Committed)?
            .ok_or(Refusal::Conflict)?;
        views.topology(dir, k, &self.effect, seq, entry.occurred_ms)
    }
}

impl Writer {
    fn movement(
        &self,
        effect: ConfirmedTopology,
    ) -> connect_protocol::Result<connect_store::MovementPublication> {
        let cell = self.host.room(&effect.conversation)?;
        let room = cell
            .try_lock()
            .map_err(|_| Error::new("authority-busy", "Session directory is changing"))?;
        let active = room
            .as_ref()
            .filter(|r| r.provision.current())
            .ok_or_else(Error::forbidden)?;
        let dir = active.directory.clone();
        let proof = active.provision.clone();
        drop(room);
        if dir.closed
            || dir.withdrawing.load(MemoryOrder::Acquire) != 0
            || dir.propagation_failed.load(MemoryOrder::Acquire)
        {
            return Err(Error::forbidden());
        }
        let permit = dir
            .receipts
            .clone()
            .try_read_owned()
            .map_err(|_| Error::forbidden())?;
        let id = SessionId::new(&effect.session).map_err(|_| Error::forbidden())?;
        let k = self
            .lookup_address(&dir, &id)
            .map_err(host::refused)?
            .ok_or_else(Error::forbidden)?;
        let issuer = dir.member(&effect.issuer).map_err(host::refused)?.clone();
        let movement = Movement { effect, issuer };
        let at = chrono::Utc::now().timestamp_millis();
        let grants = grants::Grants::acquire(&dir, &id, &[]).map_err(host::refused)?;
        let mut session = self.views.snapshot(&dir, k).map_err(host::refused)?.session;
        if session.topology_revision != movement.effect.base {
            return Err(Error::new("conflict", "Stale movement"));
        }
        session.topology_revision = session
            .topology_revision
            .checked_add(1)
            .ok_or_else(Error::storage)?;
        session.revision = session.revision.checked_add(1).ok_or_else(Error::storage)?;
        session.updated_at = at.div_euclid(1000);
        let (slot, stamp, mut fact) = movement
            .stage(&self.runtime, &dir, k, tick(self.clock), at)
            .map_err(host::refused)?
            .ok_or_else(|| Error::new("conflict", "Movement already published"))?;
        fact.deliveries.sort_unstable_by_key(|d| d.recipient_k);
        self.runtime
            .precommit_membership(&stamp, tick(self.clock), proof.current())
            .map_err(host::refused)?;
        let clock = self.clock;
        let owner = self.runtime.clone();
        let delivery = self.delivery.clone();
        let host = self.host.clone();
        let views = self.views.clone();
        let finish = Box::new(move |sequence: Option<i64>| {
            let _published = host.publication();
            let _permit = permit;
            let disposition = if sequence.is_some() {
                MembershipWrite::Committed
            } else {
                MembershipWrite::RolledBack
            };
            let result = (|| {
                let settled = owner.finish_membership(&stamp, tick(clock), disposition)?;
                let Some(seq) = sequence else { return Ok(()) };
                let decision = settled.ok_or(Refusal::Unavailable)?;
                grants.committed(&decision.releases);
                let publish = views
                    .topology(&dir, k, &movement.effect, seq, at)
                    .and_then(|_| host.publish(&views, &dir, k));
                host.dispatch(slot, decision);
                if publish.is_ok() {
                    delivery.transfer_departure(&movement.effect)?;
                    delivery.signal(&movement.effect.session);
                }
                publish
            })();
            if result.is_err() {
                dir.propagation_failed.store(true, MemoryOrder::Release)
            }
            result.map_err(host::refused)
        });
        Ok(connect_store::MovementPublication {
            session,
            journal: self.journal.clone(),
            fact,
            finish: Some(finish),
        })
    }
}

impl Server {
    pub(super) fn install_topology_adapter(self: &Arc<Self>) -> connect_protocol::Result<()> {
        let weak = Arc::downgrade(self);
        self.media
            .store
            .install_topology_publication(move |effect| {
                let server = weak
                    .upgrade()
                    .filter(|s| !s.stop.is_cancelled())
                    .ok_or_else(Error::forbidden)?;
                server.membership_writer()?.movement(effect)
            })
    }
}
