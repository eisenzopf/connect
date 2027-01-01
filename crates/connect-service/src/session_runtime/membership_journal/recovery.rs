//! Recovery never dispatches a historical effect or appends an original.
//! Fold a subject on the ordered reader, then install a complete owner.
use super::*;

impl Member {
    // A conversation role may change without creating a new appearance.
    // The role of the Session itself comes from its ordered decisions.
    pub(super) fn same_appearance(&self, other: &Member) -> bool {
        self.identity == other.identity
            && self.participant == other.participant
            && self.principal == other.principal
            && self.epoch == other.epoch
            && self.kind == other.kind
    }
}

impl Directory {
    // Historical issuers and targets authorize no live request. Reconstruct
    // aliases from committed appearances so an already removed identity
    // does not have to be reprovisioned for startup replay.
    fn historical(&self) -> Self {
        Self {
            tenant: self.tenant.clone(),
            closed: false,
            history: HashMap::new(),
            display_names: HashMap::new(),
            provisioning: None,
            revoked: Default::default(),
            tenant_label: self.tenant_label.clone(),
            conversation_revision: self.conversation_revision,
            owner_identity: self.owner_identity.clone(),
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
                if !old.same_appearance(member)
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
        let repairs = Arc::new(Mutex::new(Vec::new()));
        let guard = Arc::new(Mutex::new(Some(current)));
        let checked = guard.clone();
        let result = self
            .recover_once(
                directory.clone(),
                session.clone(),
                session_k,
                move || {
                    checked
                        .lock()
                        .ok()
                        .and_then(|mut f| f.take())
                        .is_some_and(|check| check())
                },
                Some(repairs.clone()),
            )
            .await;
        if !matches!(result, Err(Refusal::StaleEpoch)) {
            return result.map(|(slot, _)| slot);
        }
        let repairs = std::mem::take(&mut *repairs.lock().map_err(|_| Refusal::Unavailable)?);
        if repairs.is_empty() {
            return result.map(|(slot, _)| slot);
        }
        // A durable provisioning loss can precede its dependent withdrawals
        // if the process exits between the two writes. Append each missing
        // child once. Re-fold the exact committed history before opening.
        // These are already derived and authorized at one exclusive cut.
        // Keep the same order and let each bounded append carry its whole
        // audience. On interruption the next fold sees the committed prefix.
        let mut batch = Vec::new();
        let mut deliveries = 0;
        let mut bytes = 0;
        for repair in repairs {
            let count = repair.deliveries.len();
            let size = repair.append_bytes();
            if batch.len() == connect_durable::session_journal::MAX_FACTS
                || bytes + size > connect_durable::session_journal::MAX_BATCH_BYTES
                || deliveries + count > connect_durable::session_journal::MAX_DELIVERIES
            {
                if batch.is_empty() {
                    return Err(Refusal::Capacity);
                }
                let ready = std::mem::take(&mut batch);
                self.journal
                    .write(move |tx| tx.append_session_facts(&ready))
                    .await
                    .map_err(|_| Refusal::Unavailable)?;
                deliveries = 0;
                bytes = 0;
            }
            bytes += size;
            deliveries += count;
            batch.push(repair);
        }
        if !batch.is_empty() {
            self.journal
                .write(move |tx| tx.append_session_facts(&batch))
                .await
                .map_err(|_| Refusal::Unavailable)?;
        }
        let current = guard
            .lock()
            .map_err(|_| Refusal::Unavailable)?
            .take()
            .ok_or(Refusal::Forbidden)?;
        self.recover_once(directory, session, session_k, current, None)
            .await
            .map(|(slot, _)| slot)
    }

    /// The watermark covers all interleaved subjects. A close reservation
    /// must be matched to this verified history, never just a live slot.
    pub(super) async fn recover_once(
        &self,
        directory: Arc<Directory>,
        session: SessionId,
        session_k: i64,
        current: impl FnOnce() -> bool + Send + 'static,
        repairs: Option<Arc<Mutex<Vec<Fact>>>>,
    ) -> Result<(SlotRef, i64), Refusal> {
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
        let mut turn = self.turn();
        let gate = turn.gate.clone();
        let views = self.views.clone();
        let delivery = self.delivery.clone();
        let host = self.host.clone();
        let fold = views.scratch();
        let staged = delivery::DeliveryIndex::default();
        let ids = self.journal.ids().clone();
        let installation = self.journal.installation_id();
        let unresolved = self.end_unresolved(directory.tenant_k, session_k);
        let catalog = self.catalog.clone();
        self.journal
            .read(move |reader| {
                // A single reader job gives every bounded page the same cut in
                // the ordered stream. Other subjects may leave gaps in seq.
                let dependencies = std::cell::OnceCell::new();
                let mut through = 0;
                let recovered_key = key.clone();
                let published = runtime.restore_membership_with_end(
                    key,
                    |scratch| {
                        let mut history = Arc::new(directory.historical());
                        let mut closed_epochs = HashMap::new();
                        let mut after = 0;
                        let mut membership_through = 0;
                        let mut ends = end_attempt::Fold::default();
                        let mut joining = Vec::new();
                        let mut observations = catalog.observed.replay((
                            directory.tenant_k,
                            directory.conversation_k,
                            session_k,
                        ));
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
                            for mut entry in page {
                                // The subject reader omits the adjoining private fact.
                                // Read it once after the pair, still inside the same
                                // snapshot and before installing this scratch roster.
                                connect_store::Store::observe_consultation(
                                    &mut joining,
                                    &entry,
                                    &ids,
                                    &installation,
                                )
                                .map_err(|_| Refusal::Conflict)?;
                                if joining.len() == 2 {
                                    let tail = reader
                                        .session_recovery(entry.seq, 1)
                                        .map_err(|_| Refusal::Unavailable)?;
                                    let link = tail.first().ok_or(Refusal::Conflict)?;
                                    connect_store::Store::observe_consultation(
                                        &mut joining,
                                        link,
                                        &ids,
                                        &installation,
                                    )
                                    .map_err(|_| Refusal::Conflict)?;
                                }
                                if ends
                                    .observe(&mut entry, &ids, &installation)
                                    .map_err(|_| Refusal::Conflict)?
                                {
                                    after = entry.seq;
                                    continue;
                                }
                                membership_through = entry.seq;
                                observations.before(
                                    entry.seq,
                                    reader,
                                    &history,
                                    session_k,
                                    &recovered_key,
                                    scratch,
                                    &fold,
                                    &staged,
                                )?;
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
                                    let identity = IdentityId::new(&closed.identity)
                                        .map_err(|_| Refusal::InvalidRequest)?;
                                    let policy = closed.record_retention.clone();
                                    let intent = closed.restore(
                                        &history, scratch, slot, turn.clock, session_k, &fact,
                                    )?;
                                    fold.withdraw(
                                        &history,
                                        session_k,
                                        &intent,
                                        fact.occurred_ms,
                                        policy,
                                    )?;
                                    staged.roster_departure(
                                        recovered_key.session.as_str(),
                                        &intent.fact,
                                    )?;
                                    staged.withdraw(&history, &identity);
                                    after = entry.seq;
                                    continue;
                                }
                                if let Ok(effect) =
                                    serde_json::from_slice::<topology::Movement>(&fact.body)
                                {
                                    if entry.seq <= after || after == 0 {
                                        return Err(Refusal::Conflict);
                                    }
                                    effect.restore(
                                        scratch,
                                        &history,
                                        session_k,
                                        &fold,
                                        &fact,
                                        entry.seq,
                                        tick(turn.clock),
                                    )?;
                                    staged.transfer_departure(&effect.effect)?;
                                    after = entry.seq;
                                    continue;
                                }
                                let body: Body = serde_json::from_slice(&fact.body)
                                    .map_err(|_| Refusal::Unavailable)?;
                                if body.initial {
                                    turn.limits.reconnect_grace_ms = body
                                        .reconnect_grace_ms
                                        .filter(|v| *v <= 300_000)
                                        .ok_or(Refusal::Conflict)?;
                                }
                                let known =
                                    Arc::get_mut(&mut history).ok_or(Refusal::Unavailable)?;
                                // Only regenerate frozen deliveries. A history reader
                                // may have left and must never gain roster authority.
                                known
                                    .history
                                    .insert(body.request.session_id.clone(), body.shared.clone());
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
                                if after != 0 {
                                    let slot = scratch
                                        .resolve(&recovered_key)
                                        .map_err(|_| Refusal::Unavailable)?;
                                    scratch.replay_past_quiet_grace(slot, tick(turn.clock))?;
                                }
                                // Historical scope is confined to this private
                                // decision. All future admissions authenticate anew.
                                let codec = match body.codec {
                                    Some(plan) => {
                                        Some(plan.read_from(&fact).ok_or(Refusal::Conflict)?)
                                    }
                                    None => None,
                                };
                                let admission = Admission {
                                    codec: codec.map(Arc::new),
                                    closing: None,
                                    original_request: body.original_request.clone(),
                                    follows: None,
                                    silences: None,
                                    intervals: None,
                                    gateway_digest: body.gateway_digest.clone(),
                                    record_retention: body.record_retention.clone(),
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
                                let Stage::Append(_, stamp, mut regenerated, data, intent) = turn
                                    .stage_after(
                                    scratch,
                                    admission.clone(),
                                    body.request,
                                    None,
                                    body.task_intent,
                                    None,
                                    body.consultation_parent,
                                )?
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
                                let mut proposal =
                                    fold.stage(&admission, &data.request, &intent)?;
                                proposal.widen(fact.deliveries.len());
                                check_policy(&proposal, &data.request, &intent)?;
                                scratch.precommit_membership(&stamp, tick(turn.clock), true)?;
                                let settled = scratch
                                    .finish_membership(
                                        &stamp,
                                        tick(turn.clock),
                                        MembershipWrite::Committed,
                                    )?
                                    .ok_or(Refusal::Unavailable)?;
                                fold.commit(proposal, entry.seq, &stamp)?;
                                staged.apply(&history, &data, &settled, &fold, fact.occurred_ms)?;
                                // Voluntary departure and rejection release the
                                // grant too. A later withdrawal cannot reference
                                // a slot that no longer holds that dependency.
                                // Reissuing a disconnected appearance trades
                                // grants within one still-open epoch.
                                if !matches!(data.request.action, Action::Invite { .. }) {
                                    for release in settled.releases {
                                        closed_epochs.insert(
                                            release.participant.as_str().to_owned(),
                                            release.epoch,
                                        );
                                    }
                                }
                                after = entry.seq;
                            }
                            if !more {
                                break;
                            }
                        }
                        observations.before(
                            i64::MAX,
                            reader,
                            &history,
                            session_k,
                            &recovered_key,
                            scratch,
                            &fold,
                            &staged,
                        )?;
                        if !joining.is_empty() {
                            return Err(Refusal::Conflict);
                        }
                        if after == 0 {
                            return Err(Refusal::Unavailable);
                        }
                        ends.complete().map_err(|_| Refusal::Conflict)?;
                        if ends.unresolved(directory.tenant_k, session_k) != unresolved {
                            return Err(Refusal::Conflict);
                        }
                        through = membership_through.max(observations.through());
                        let slot = scratch
                            .resolve(&recovered_key)
                            .map_err(|_| Refusal::Unavailable)?;
                        let held = scratch.read_membership(slot, |m| m.dependencies())?;
                        let mut missed = Vec::new();
                        for (id, epoch) in &held {
                            let prior = history.member(id.as_str())?;
                            if prior.epoch != *epoch {
                                return Err(Refusal::StaleEpoch);
                            }
                            if directory.closed && host.attached() && repairs.is_some() {
                                missed.push(prior.clone());
                                continue;
                            }
                            if directory.closed {
                                return Err(Refusal::StaleEpoch);
                            }
                            match directory.members.get(id.as_str()) {
                                Some(row) if prior.same_appearance(row) => continue,
                                Some(row)
                                    if row.epoch <= prior.epoch
                                        || row.principal != prior.principal
                                        || row.identity != prior.identity =>
                                {
                                    return Err(Refusal::StaleEpoch)
                                }
                                _ if host.attached() && repairs.is_some() => {
                                    missed.push(prior.clone())
                                }
                                _ => return Err(Refusal::StaleEpoch),
                            }
                        }
                        if !missed.is_empty() {
                            missed.sort_unstable_by(|a, b| a.participant.cmp(&b.participant));
                            let mut derived = Vec::with_capacity(missed.len());
                            for member in missed {
                                derived.push(withdrawal::Withdrawal::missing(
                                    &host,
                                    &history,
                                    scratch,
                                    slot,
                                    turn.clock,
                                    session_k,
                                    &recovered_key.session,
                                    &member,
                                )?);
                            }
                            *repairs
                                .as_ref()
                                .ok_or(Refusal::StaleEpoch)?
                                .lock()
                                .map_err(|_| Refusal::Unavailable)? = derived;
                            return Err(Refusal::StaleEpoch);
                        }
                        dependencies.set(held).map_err(|_| Refusal::Unavailable)?;
                        Ok(())
                    },
                    |open| {
                        let mut guard = Some(current);
                        let slot = (gate)(&session, &mut || {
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
                    unresolved,
                );
                Ok(published.and_then(|slot| {
                    let complete = (|| {
                        views.install(fold)?;
                        delivery.install(staged, &directory)?;
                        host.publish(&views, &directory, session_k)?;
                        Ok((slot, through))
                    })();
                    if complete.is_err() {
                        directory
                            .propagation_failed
                            .store(true, MemoryOrder::Release);
                    }
                    complete
                }))
            })
            .await
            .map_err(|_| Refusal::Unavailable)?
            .value
    }
}
