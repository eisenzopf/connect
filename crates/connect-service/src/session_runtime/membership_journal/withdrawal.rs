//! A binding closure is already authoritative. Fence every dependent slot
//! immediately, then record each affected Session revision for cold replay.
use super::*;
use connect_durable::session_journal::{MAX_DELIVERIES, MAX_FACTS};
use connect_session_runtime::membership::{Answer, Intent, Revocation, RevocationCause};

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Withdrawal {
    pub(super) terminal: bool,
    pub(super) record_retention: Option<connect_protocol::record_retention::Policy>,
    original: String,
    source_digest: String,
    pub(super) session: String,
    pub(super) participant: String,
    pub(super) identity: String,
    pub(super) epoch: u64,
    base_revision: u64,
    pub(super) revision: u64,
}

impl Withdrawal {
    pub(super) fn missing(
        host: &host::Host,
        directory: &Directory,
        runtime: &Runtime,
        slot: SlotRef,
        clock: Instant,
        session_k: i64,
        session: &SessionId,
        prior: &Member,
    ) -> Result<Fact, Refusal> {
        let original = binding_loss(directory, prior)?;
        let revoked = Revocation {
            original: original.id.clone(),
            conversation: directory.conversation.clone(),
            participant: ParticipantId::new(&prior.participant).map_err(|_| Refusal::WrongScope)?,
            epoch: prior.epoch,
            sessions: vec![session.clone()],
        };
        let intent = runtime
            .revoke_membership(slot, tick(clock), &revoked)?
            .intent
            .ok_or(Refusal::Conflict)?;
        Self {
            terminal: projection::is_terminal(&intent),
            record_retention: host.withdrawal_policy(&intent)?,
            original: original.id.as_str().into(),
            source_digest: original.digest,
            session: session.as_str().into(),
            participant: prior.participant.clone(),
            identity: prior.identity.clone(),
            epoch: prior.epoch,
            base_revision: intent.base_revision,
            revision: intent.revision,
        }
        .fact(
            directory,
            session_k,
            chrono::Utc::now().timestamp_millis(),
            &intent,
        )
    }

    fn fact(
        &self,
        directory: &Directory,
        session_k: i64,
        occurred_ms: i64,
        intent: &Intent,
    ) -> Result<Fact, Refusal> {
        let removed = directory.member(&self.identity)?;
        if let Some(policy) = &self.record_retention {
            policy.validate().map_err(|_| Refusal::InvalidRequest)?;
        }
        if self.terminal != projection::is_terminal(intent)
            || self.terminal != self.record_retention.is_some()
            || removed.epoch != self.epoch
            || removed.participant != self.participant
            || self.base_revision != intent.base_revision
            || self.revision != intent.revision
            || intent.original.as_str() != self.original
            || intent.session.as_ref().map(SessionId::as_str) != Some(self.session.as_str())
        {
            return Err(Refusal::Conflict);
        }
        let body = serde_jcs::to_vec(self).map_err(|_| Refusal::InvalidRequest)?;
        let digest = Sha256::digest(&body).into();
        // A single binding command may withdraw many Sessions. Preserve the
        // caller's original in the body and derive one stable child per slot.
        let scope = serde_jcs::to_vec(&(
            directory.tenant_k,
            directory.conversation_k,
            session_k,
            &self.original,
            self.epoch,
        ))
        .map_err(|_| Refusal::InvalidRequest)?;
        let mutation_id = format!("withdraw-{}", hex::encode(Sha256::digest(scope)));
        let mut deliveries = Vec::with_capacity(intent.audience.len());
        for identity in &intent.audience {
            let member = directory.member(identity.as_str())?;
            deliveries.push(Delivery {
                recipient_k: member.principal,
                membership_epoch: Some(member.epoch.try_into().map_err(|_| Refusal::StaleEpoch)?),
                projection: 1,
            });
        }
        deliveries.sort_unstable_by_key(|d| d.recipient_k);
        Ok(Fact {
            tenant_k: directory.tenant_k,
            conversation_k: Some(directory.conversation_k),
            session_k: Some(session_k),
            subject_kind: SUBJECT_SESSION,
            subject_k: session_k,
            actor_k: removed.principal,
            revision: Some(
                self.revision
                    .try_into()
                    .map_err(|_| Refusal::InvalidRequest)?,
            ),
            occurred_ms,
            phase: Phase::Immediate {
                mutation_id,
                digest,
            },
            body,
            deliveries,
        })
    }

    pub(super) fn restore(
        self,
        directory: &Directory,
        runtime: &Runtime,
        slot: SlotRef,
        clock: Instant,
        session_k: i64,
        fact: &Fact,
    ) -> Result<Intent, Refusal> {
        let revoked = Revocation {
            original: OriginalId::new(&self.original).map_err(|_| Refusal::InvalidRequest)?,
            conversation: directory.conversation.clone(),
            participant: ParticipantId::new(&self.participant)
                .map_err(|_| Refusal::InvalidRequest)?,
            epoch: self.epoch,
            sessions: vec![SessionId::new(&self.session).map_err(|_| Refusal::InvalidRequest)?],
        };
        let decision = runtime.replay_withdrawal(slot, tick(clock), &revoked, self.terminal)?;
        let intent = decision.intent.ok_or(Refusal::Conflict)?;
        if self.fact(directory, session_k, fact.occurred_ms, &intent)? != *fact {
            return Err(Refusal::Conflict);
        }
        Ok(intent)
    }
}

/// Once a revision has been assigned, cancellation or a failed append
/// must also prevent a later withdrawal from writing past the missing fact.
struct Propagation<'a> {
    failed: &'a AtomicBool,
    complete: bool,
}

impl Drop for Propagation<'_> {
    fn drop(&mut self) {
        if !self.complete {
            self.failed.store(true, MemoryOrder::Release);
        }
    }
}

impl Writer {
    /// Called only after the binding owner durably closes the identity.
    /// A failed propagation, unknown outcome or interrupted caller leaves
    /// admissions closed until a new owner reconciles durable evidence.
    pub(crate) async fn withdraw(
        &self,
        directory: &Arc<Directory>,
        original: &Original,
        identity: &IdentityId,
        cause: RevocationCause,
        occurred_ms: i64,
        dispatch: impl FnMut(SlotRef, Decision),
    ) -> Result<(), Refusal> {
        self.withdraw_before(
            directory,
            None,
            original,
            identity,
            cause,
            occurred_ms,
            dispatch,
        )
        .await
    }

    /// `next` is the provisioning that no longer lists this identity. The
    /// others are shown under it while a switch keeps the removal's record.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn withdraw_before(
        &self,
        directory: &Arc<Directory>,
        next: Option<&connect_store::RuntimeSessionDirectory>,
        original: &Original,
        identity: &IdentityId,
        cause: RevocationCause,
        occurred_ms: i64,
        mut dispatch: impl FnMut(SlotRef, Decision),
    ) -> Result<(), Refusal> {
        let decision = {
            let mut owner = directory.owner.lock().map_err(|_| Refusal::Unavailable)?;
            let Answer::Applied(decision) = owner.revoke_identity(original, identity, cause) else {
                return if directory.withdrawing.load(MemoryOrder::Acquire) == 0 {
                    Ok(())
                } else {
                    Err(Refusal::Unavailable)
                };
            };
            directory.withdrawing.fetch_add(1, MemoryOrder::AcqRel);
            directory.generation.fetch_add(1, MemoryOrder::AcqRel);
            owner.confirm(decision.revision);
            decision
        };
        directory
            .revoked
            .write()
            .map_err(|_| Refusal::Unavailable)?
            .insert(identity.as_str().to_owned());
        self.delivery.withdraw(directory, identity);
        let mut targets = Vec::new();
        let mut result = Ok(());
        for revoked in decision.revocations {
            for id in &revoked.sessions {
                let key = SessionKey {
                    tenant: directory.tenant.clone(),
                    session: id.clone(),
                };
                let apply = || -> Result<_, Refusal> {
                    let slot = self
                        .runtime
                        .resolve(&key)
                        .map_err(|_| Refusal::Unavailable)?;
                    let [tenant, conversation, session_k] =
                        self.runtime.membership_address(slot, &directory.owner)?;
                    if (tenant, conversation) != (directory.tenant_k, directory.conversation_k) {
                        return Err(Refusal::WrongScope);
                    }
                    // A slot checks one address. Copying and rescanning the
                    // whole dependency list here would be quadratic.
                    let addressed = Revocation {
                        original: revoked.original.clone(),
                        conversation: revoked.conversation.clone(),
                        participant: revoked.participant.clone(),
                        epoch: revoked.epoch,
                        sessions: vec![id.clone()],
                    };
                    let urgent =
                        self.runtime
                            .fence_membership(slot, tick(self.clock), &addressed)?;
                    Ok((slot, session_k, urgent, addressed))
                };
                match apply() {
                    Ok(changed) => targets.push(changed),
                    Err(error) => result = Err(error),
                }
            }
        }
        for (slot, _, urgent, _) in &mut targets {
            if !urgent.is_empty() {
                dispatch(
                    *slot,
                    Decision {
                        effects: std::mem::take(urgent),
                        ..Decision::default()
                    },
                );
            }
        }
        // All authority fences above are immediate. A physical cut already
        // issued against the old revision must settle before assigning the
        // removal's base. Wait without a Conversation receipt, one affected
        // Session at a time. Withdrawing prevents a fresh reservation.
        for (_, k, _, revoked) in &targets {
            let sid = revoked.sessions.first().ok_or(Refusal::WrongScope)?;
            if let Some(turn) = self.views.session_turn(directory, *k, sid.as_str())? {
                let stop = self.host.stop().unwrap_or_default();
                let waits = turn.lock_owned();
                tokio::select! {
                    biased;
                    _ = stop.cancelled() => return Err(Refusal::Unavailable),
                    _ = self.with_the_others(directory, next, *k, sid.as_str(), waits) => {}
                }
            }
        }
        // Queue behind accepted commits and prior closures. No owner or
        // SQLite lock is held while waiting. The epoch fences remain active.
        let _published = self.host.publication();
        let _ordered = directory.receipts.write().await;
        if directory.propagation_failed.load(MemoryOrder::Acquire) {
            return Err(Refusal::Unavailable);
        }
        let mut propagation = Propagation {
            failed: &directory.propagation_failed,
            complete: false,
        };
        let mut effects = Vec::with_capacity(targets.len());
        for (slot, session_k, _, revoked) in targets {
            match self
                .runtime
                .stage_withdrawal(slot, tick(self.clock), &revoked)
            {
                Ok((change, stamp)) => effects.push((slot, session_k, change, stamp)),
                Err(error) => result = Err(error),
            }
        }
        let mut facts = Vec::new();
        let mut changes = Vec::new();
        let mut confirmations = Vec::with_capacity(effects.len());
        for (slot, session_k, mut change, stamp) in effects {
            // Dispatch only physical effects here. The Session journal owns
            // this intent, and no callback can observe half-closed siblings.
            if let Some(intent) = change.intent.take() {
                let build = || {
                    let connect_session_runtime::membership::Fact::ParticipantRemoved {
                        participant,
                        epoch,
                        ..
                    } = &intent.fact
                    else {
                        return Err(Refusal::Conflict);
                    };
                    let record_retention = self.host.withdrawal_policy(&intent)?;
                    let withdrawal = Withdrawal {
                        terminal: projection::is_terminal(&intent),
                        record_retention,
                        original: original.id.as_str().into(),
                        source_digest: original.digest.clone(),
                        participant: participant.as_str().into(),
                        identity: identity.as_str().into(),
                        epoch: *epoch,
                        session: intent
                            .session
                            .as_ref()
                            .ok_or(Refusal::WrongScope)?
                            .as_str()
                            .into(),
                        base_revision: intent.base_revision,
                        revision: intent.revision,
                    };
                    let fact = withdrawal.fact(directory, session_k, occurred_ms, &intent)?;
                    Ok((fact, withdrawal.record_retention))
                };
                match build() {
                    Ok((fact, policy)) => {
                        facts.push(fact);
                        changes.push((session_k, intent, policy));
                    }
                    Err(error) => result = Err(error),
                }
            }
            if !change.effects.is_empty() {
                dispatch(
                    slot,
                    Decision {
                        effects: std::mem::take(&mut change.effects),
                        ..Decision::default()
                    },
                );
            }
            confirmations.push((slot, stamp, change));
        }
        let mut remaining = facts.into_iter().peekable();
        while remaining.peek().is_some() {
            let mut batch = Vec::new();
            let (mut deliveries, mut bytes) = (0, 0);
            while let Some(fact) = remaining.peek() {
                let size = fact.body.len() + 288 + 32 * fact.deliveries.len();
                if batch.len() == MAX_FACTS
                    || deliveries + fact.deliveries.len() > MAX_DELIVERIES
                    || bytes + size > 1024 * 1024
                {
                    break;
                }
                bytes += size;
                deliveries += fact.deliveries.len();
                if let Some(fact) = remaining.next() {
                    batch.push(fact);
                }
            }
            if batch.is_empty() {
                return Err(Refusal::Capacity);
            }
            self.journal
                .write(move |tx| tx.append_session_facts(&batch))
                .await
                .map_err(|_| Refusal::Unavailable)?;
        }
        result?;
        for (session_k, intent, policy) in changes {
            self.views
                .withdraw(directory, session_k, &intent, occurred_ms, policy)?;
            self.host.publish(&self.views, directory, session_k)?;
            if let Some(sid) = intent.session.as_ref() {
                self.delivery.roster_departure(sid.as_str(), &intent.fact)?;
                self.delivery.signal(sid.as_str());
            }
        }
        let mut confirmed = Vec::with_capacity(confirmations.len());
        for (slot, stamp, change) in confirmations {
            self.runtime.confirm_withdrawal(stamp, tick(self.clock))?;
            confirmed.push((slot, change));
        }
        propagation.complete = true;
        directory.withdrawing.fetch_sub(1, MemoryOrder::AcqRel);
        directory.receipts.tally().changed();
        drop(_ordered);
        for (slot, change) in confirmed {
            dispatch(slot, change);
            // An end that settled while this withdrawal was open could not
            // release its slot. Nothing else re-enters a finished Session.
            self.host.retire_if_complete(slot);
        }
        Ok(())
    }
}

pub(super) fn binding_loss(dir: &Directory, prior: &Member) -> Result<Original, Refusal> {
    let name = serde_jcs::to_vec(&(
        dir.tenant_k,
        dir.conversation_k,
        prior.principal,
        prior.epoch,
        &prior.participant,
    ))
    .map_err(|_| Refusal::InvalidRequest)?;
    let digest = hex::encode(Sha256::digest(name));
    Ok(Original {
        id: OriginalId::new(format!("membership-{digest}")).map_err(|_| Refusal::InvalidRequest)?,
        digest,
    })
}
