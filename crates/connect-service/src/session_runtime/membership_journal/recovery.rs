//! Recovery never dispatches a historical effect or appends an original.
//! Fold a subject on the ordered reader, then install a complete owner.
use super::*;

impl Directory {
    // Historical issuers and targets authorize no live request. Reconstruct
    // aliases from committed appearances so an already removed identity
    // does not have to be reprovisioned for startup replay.
    fn historical(&self) -> Self {
        Self {
            tenant: self.tenant.clone(),
            tenant_k: self.tenant_k,
            conversation: self.conversation.clone(),
            conversation_k: self.conversation_k,
            members: HashMap::new(),
            owner: self.owner.clone(),
            generation: AtomicU64::new(0),
            withdrawing: AtomicU64::new(0),
            propagation_failed: AtomicBool::new(false),
            receipts: Default::default(),
        }
    }

    fn remember(&mut self, member: &Member, closed: &HashMap<String, u64>) -> Result<(), Refusal> {
        if member.epoch == 0 || member.principal <= 0 {
            return Err(Refusal::WrongScope);
        }
        let row = Arc::new(member.clone());
        for key in [&member.identity, &member.participant] {
            if let Some(old) = self.members.get(key) {
                if old.as_ref() != member
                    && !(member.epoch > old.epoch
                        && old.identity == member.identity
                        && old.principal == member.principal
                        && old.participant == member.participant
                        && closed.get(&old.participant) == Some(&old.epoch))
                {
                    return Err(Refusal::StaleEpoch);
                }
            }
            self.members.insert(key.clone(), row.clone());
        }
        Ok(())
    }
}

impl Writer {
    /// Admission for this key must remain closed until this call returns.
    /// The caller supplies the current provisioning generation and a
    /// non-blocking final generation check. A changed appearance requires
    /// reconciliation with the conversation owner, never an implicit grant.
    pub(crate) async fn recover(
        &self,
        directory: Arc<Directory>,
        session: SessionId,
        session_k: i64,
        current: impl FnOnce() -> bool + Send + 'static,
    ) -> Result<SlotRef, Refusal> {
        if session_k <= 0 {
            return Err(Refusal::WrongScope);
        }
        let key = SessionKey {
            tenant: directory.tenant.clone(),
            session: session.clone(),
        };
        self.bind_address(&key, &directory, session_k, true)?;
        let generation = directory.generation.load(MemoryOrder::Acquire);
        let runtime = self.runtime.clone();
        let turn = self.turn();
        self.journal
            .read(move |reader| {
                // A single reader job gives every bounded page the same cut in
                // the ordered stream. Other subjects may leave gaps in seq.
                let dependencies = std::cell::OnceCell::new();
                let recovered_key = key.clone();
                Ok(runtime.restore_membership(
                    key,
                    |scratch| {
                        let mut history = Arc::new(directory.historical());
                        let mut closed_epochs = HashMap::new();
                        let mut after = 0;
                        loop {
                            let page = reader
                                .session_subject(
                                    directory.tenant_k,
                                    SUBJECT_SESSION,
                                    session_k,
                                    after,
                                    64,
                                )
                                .map_err(|_| Refusal::Unavailable)?;
                            let more = page.len() == 64;
                            for entry in page {
                                let fact = entry.fact;
                                if let Ok(closed) =
                                    serde_json::from_slice::<withdrawal::Withdrawal>(&fact.body)
                                {
                                    if entry.seq <= after || after == 0 {
                                        return Err(Refusal::Conflict);
                                    }
                                    let slot = scratch
                                        .resolve(&recovered_key)
                                        .map_err(|_| Refusal::Unavailable)?;
                                    closed_epochs.insert(closed.participant.clone(), closed.epoch);
                                    closed.restore(
                                        &history, scratch, slot, turn.clock, session_k, &fact,
                                    )?;
                                    after = entry.seq;
                                    continue;
                                }
                                let body: Body = serde_json::from_slice(&fact.body)
                                    .map_err(|_| Refusal::Unavailable)?;
                                let known =
                                    Arc::get_mut(&mut history).ok_or(Refusal::Unavailable)?;
                                known.remember(&body.issuer, &closed_epochs)?;
                                for member in &body.targets {
                                    known.remember(member, &closed_epochs)?;
                                }
                                if entry.seq <= after
                                    || body.initial != (after == 0)
                                    || body.request.session_id != session.as_str()
                                    || body.request.conversation_id
                                        != directory.conversation.as_str()
                                    || fact.tenant_k != directory.tenant_k
                                    || fact.conversation_k != Some(directory.conversation_k)
                                    || fact.session_k != Some(session_k)
                                    || fact.subject_kind != SUBJECT_SESSION
                                    || fact.subject_k != session_k
                                    || fact.actor_k != body.issuer.principal
                                    || history.member(&body.issuer.identity)? != &body.issuer
                                {
                                    return Err(Refusal::WrongScope);
                                }
                                // Historical scope is confined to this private
                                // decision. All future admissions authenticate anew.
                                let admission = Admission {
                                    actor: Actor {
                                        identity: IdentityId::new(&body.issuer.identity)
                                            .map_err(|_| Refusal::InvalidRequest)?,
                                        admin: body.admin,
                                        manage_sessions: body.manage_sessions,
                                    },
                                    directory: history.clone(),
                                    session_k,
                                    initial: body.initial,
                                    occurred_ms: fact.occurred_ms,
                                    deadline: u64::MAX,
                                    pending: None,
                                };
                                let Stage::Append(_, stamp, mut regenerated, _) =
                                    turn.stage(scratch, admission, body.request, None)?
                                else {
                                    return Err(Refusal::Conflict);
                                };
                                regenerated
                                    .deliveries
                                    .sort_unstable_by_key(|d| d.recipient_k);
                                // Includes digest, both revisions, resolved targets,
                                // membership epochs and the entire frozen audience.
                                if regenerated != fact {
                                    return Err(Refusal::Conflict);
                                }
                                scratch.precommit_membership(&stamp, tick(turn.clock), true)?;
                                let settled = scratch
                                    .finish_membership(
                                        &stamp,
                                        tick(turn.clock),
                                        MembershipWrite::Committed,
                                    )?
                                    .ok_or(Refusal::Unavailable)?;
                                // Voluntary departure and rejection release the
                                // grant too. A later withdrawal cannot reference
                                // a slot that no longer holds that dependency.
                                for release in settled.releases {
                                    closed_epochs.insert(
                                        release.participant.as_str().to_owned(),
                                        release.epoch,
                                    );
                                }
                                after = entry.seq;
                            }
                            if !more {
                                break;
                            }
                        }
                        if after == 0 {
                            return Err(Refusal::Unavailable);
                        }
                        let slot = scratch
                            .resolve(&recovered_key)
                            .map_err(|_| Refusal::Unavailable)?;
                        let held = scratch.read_membership(slot, |m| m.dependencies())?;
                        for (id, epoch) in &held {
                            let row = directory.member(id.as_str())?;
                            if row != history.member(id.as_str())? || row.epoch != *epoch {
                                return Err(Refusal::StaleEpoch);
                            }
                        }
                        dependencies.set(held).map_err(|_| Refusal::Unavailable)?;
                        Ok(())
                    },
                    |open| {
                        let mut guard = Some(current);
                        let slot = (turn.gate)(&session, &mut || {
                            if !guard.take().ok_or(Refusal::Unavailable)?() {
                                return Err(Refusal::Forbidden);
                            }
                            let mut owner =
                                directory.owner.lock().map_err(|_| Refusal::Unavailable)?;
                            if generation != directory.generation.load(MemoryOrder::Acquire)
                                || directory.withdrawing.load(MemoryOrder::Acquire) != 0
                            {
                                return Err(Refusal::Forbidden);
                            }
                            let mut registered = Vec::new();
                            let result = (|| {
                                for (id, expected) in
                                    dependencies.get().ok_or(Refusal::Unavailable)?
                                {
                                    let grant = owner.grant(&session, id)?;
                                    registered.push(connect_session_runtime::membership::Release {
                                        participant: id.clone(),
                                        epoch: grant.epoch,
                                        session: session.clone(),
                                    });
                                    if grant.epoch != *expected {
                                        return Err(Refusal::StaleEpoch);
                                    }
                                }
                                open()
                            })();
                            if result.is_err() {
                                for release in registered {
                                    owner.release(&release);
                                }
                            }
                            result
                        })?;
                        Ok(slot)
                    },
                ))
            })
            .await
            .map_err(|_| Refusal::Unavailable)?
            .value
    }
}
