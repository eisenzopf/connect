//! Live and cold entries share the same transition checks. A restart can
//! disclose an original answer. It cannot recreate the physical owner.
use super::*;
use connect_protocol::webrtc_ice_restart as wire;

impl State {
    pub(super) fn advance(
        &self,
        r: &Receipt,
        change: &Change,
        now: i64,
        authority: repair::Authority<'_>,
    ) -> Result<(Self, Phase)> {
        let mut next = self.clone();
        let b = &mut next.binding;
        let original_seq = r.original;
        let phase = match change {
            Change::Start { attempt, effect }
                if self.status == OperationState::Accepted && now < r.source.expires =>
            {
                next.transport = repair::begin(self, r, now, authority)?;
                b.attempt = Some(attempt.clone());
                b.effect = Some(effect.clone());
                b.runtime = Some(r.source.runtime.clone());
                next.status = OperationState::Preparing;
                Phase::Attempt { original_seq }
            }
            Change::Refused if self.status == OperationState::Accepted => {
                next.status = OperationState::Failed;
                Phase::Final { original_seq }
            }
            _ if !matches!(
                self.status,
                OperationState::Preparing | OperationState::Unknown
            ) =>
            {
                return Err(conflict())
            }
            Change::Baseline(reference) if b.local.is_none() => {
                b.local = Some(reference.clone());
                Phase::Observation { original_seq }
            }
            Change::Answer(reference) if b.local.is_some() && b.answer.is_none() => {
                b.answer = Some(reference.clone());
                Phase::Observation { original_seq }
            }
            Change::Uncertain if self.status == OperationState::Preparing => {
                next.status = OperationState::Unknown;
                Phase::Unknown {
                    original_seq,
                    attempt_seq: self.attempt_seq.ok_or_else(Error::storage)?,
                }
            }
            Change::Committed(generation) => {
                next.transport = repair::observed(self, r, *generation)?;
                next.status = OperationState::Completed;
                Phase::Settlement {
                    original_seq,
                    attempt_seq: self.attempt_seq.ok_or_else(Error::storage)?,
                    terminal: true,
                }
            }
            Change::NoEffect if b.answer.is_none() => {
                next.status = OperationState::Failed;
                Phase::Settlement {
                    original_seq,
                    attempt_seq: self.attempt_seq.ok_or_else(Error::storage)?,
                    terminal: true,
                }
            }
            _ => return Err(conflict()),
        };
        next.revision = next.revision.checked_add(1).ok_or_else(Error::storage)?;
        next.updated = now;
        Ok((next, phase))
    }
}

impl Maps {
    pub(super) fn open(
        &mut self,
        source: Source,
        address: Address,
        original: i64,
        lifetime: crate::SessionLifetime,
    ) -> Result<Arc<Receipt>> {
        let b = &source.binding;
        if self
            .by_actor
            .contains_key(&(b.owner.clone(), b.operation.clone()))
            || self.by_record.contains_key(&b.record)
        {
            return Err(Error::storage());
        }
        if let Some(prior) = self.pending.get(&b.parent) {
            if prior != &b.record {
                let p = self.by_record.get(prior).ok_or_else(Error::storage)?;
                let state = p.lock()?;
                if state.status != OperationState::Accepted
                    || (p.source.runtime == source.runtime && p.source.expires > source.created)
                {
                    return Err(Error::storage());
                }
            }
        }
        match self.heads.get(&b.parent) {
            Some(r) => {
                let p = &r.source.binding;
                if b.expected != p.expected.checked_add(1).ok_or_else(Error::storage)?
                    || b.previous != p.proposed
                    || source.previous_scope != p.scope()
                    || b.tenant != p.tenant
                    || b.owner != p.owner
                    || b.connection != p.connection
                    || b.generation != p.generation
                    || b.session != p.session
                    || b.conversation != p.conversation
                    || source.parent_operation != r.source.parent_operation
                    || source.origin != r.source.origin
                    || source.peer != r.source.peer
                    || source.participant != r.source.participant
                    || source.epoch != r.source.epoch
                    || source.runtime != r.source.runtime
                    || source.core_connection != r.source.core_connection
                {
                    return Err(Error::storage());
                }
            }
            None => {
                let scope = offer_scope(
                    &b.owner,
                    &source.parent_operation,
                    &b.conversation,
                    &b.session,
                    &b.connection,
                );
                if b.expected != 0 || source.previous_scope != scope {
                    return Err(Error::storage());
                }
            }
        }
        let state = State {
            // Both parent paths require an already usable physical attachment.
            // Replay reconstructs this original admission, never a live handle.
            transport:
                connect_orchestration::typed::connection_selection::ConnectionTransport::Usable,
            binding: b.clone(),
            status: OperationState::Accepted,
            attempt_seq: None,
            revision: 1,
            updated: source.created,
            blocked: false,
            cancelled: false,
        };
        let receipt = Arc::new(Receipt {
            source,
            address,
            original,
            lifetime,
            state: Mutex::new(state),
        });
        let b = &receipt.source.binding;
        self.by_actor
            .insert((b.owner.clone(), b.operation.clone()), receipt.clone());
        self.by_record.insert(b.record.clone(), receipt.clone());
        self.names.insert(b.operation.clone());
        self.pending.insert(b.parent.clone(), b.record.clone());
        Ok(receipt)
    }

    pub(super) fn finish(&mut self, r: &Arc<Receipt>, status: OperationState) -> Result<()> {
        let b = &r.source.binding;
        if self.pending.remove(&b.parent).as_ref() != Some(&b.record) {
            return Err(Error::storage());
        }
        r.lifetime.release_ice(&b.record);
        if status == OperationState::Completed {
            self.heads.insert(b.parent.clone(), r.clone());
        }
        Ok(())
    }
}

pub(crate) fn recover(
    c: &Connection,
    vault: Option<&Vault>,
    refs: &mut BTreeSet<String>,
    install: bool,
    preparations: &crate::connection_control::preparation::Index,
) -> Result<()> {
    // An unbound store can be initialized and backed up before the
    // installation's durable worker has created its first journal.
    if !c.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='durable_journal_facts')",[],|r|r.get::<_,bool>(0)).map_err(io)? {
        return Ok(());
    }
    let mut query=c.prepare("SELECT seq,tenant_k,conversation_k,session_k,subject_kind,subject_k,revision,
        kind,format_version,occurred_ms,actor_k,mutation_id,digest,original_seq,attempt_seq,terminal,body,
        EXISTS(SELECT 1 FROM durable_journal_deliveries d WHERE d.seq=f.seq)
        FROM durable_journal_facts f WHERE subject_kind=?1 ORDER BY seq").map_err(io)?;
    let mut rows = query.query([SUBJECT_ICE]).map_err(io)?;
    let mut maps = Maps::default();
    let mut originals = HashMap::new();
    while let Some(row) = rows.next().map_err(io)? {
        let vault = vault.ok_or_else(Error::storage)?;
        let e = crate::session_signal::private_journal_entry(row)?;
        let change = decode(&e, Some(vault))?;
        let f = e.fact;
        let address = Address {
            tenant: f.tenant_k,
            actor: f.actor_k,
            conversation: f.conversation_k.ok_or_else(Error::storage)?,
        };
        if let Change::Admit(source) = change {
            if source.binding.expected == 0 {
                if let Origin::Direct(anchor) = &source.origin {
                    let prepared = preparations.snapshot(&source.binding.connection)?;
                    let original =
                        super::super::parent::Object::new(vault, source.binding.previous.clone())?;
                    if prepared.offer["substrate_setup"]["sdp"] != original.commitment {
                        return Err(Error::storage());
                    }
                    anchor.verify(c, &prepared, &source, address, e.seq)?;
                }
            }
            let receipt = maps.open(*source, address, e.seq, Default::default())?;
            let held = receipt.evidence(vault)?;
            wire::validate_restart_candidate(&held.previous, &held.proposed).map_err(io)?;
            refs.insert(held.previous_ref);
            refs.insert(held.proposed_ref);
            originals.insert(e.seq, receipt);
            continue;
        }
        if let Change::Cancel(d) = change {
            let Phase::Immediate { digest, .. } = f.phase else {
                return Err(Error::storage());
            };
            let r = originals.get(&d.original).ok_or_else(Error::storage)?;
            let b = &r.source.binding;
            let mut state = r.lock()?;
            if r.address != address
                || f.subject_k != session_address(address.tenant, address.actor, &b.record)
                || f.session_k
                    != Some(session_address(
                        address.tenant,
                        address.conversation,
                        &b.session,
                    ))
                || f.revision != Some(state.revision + 1)
                || maps.pending.get(&b.parent) != Some(&b.record)
            {
                return Err(Error::storage());
            }
            d.apply(&mut state).map_err(io)?;
            if state.status.terminal() {
                maps.finish(r, state.status)?;
            }
            maps.names.insert(d.operation.clone());
            if maps
                .decisions
                .insert(
                    (b.owner.clone(), d.operation.clone()),
                    (r.clone(), d, digest),
                )
                .is_some()
            {
                return Err(Error::storage());
            }
            continue;
        }
        let original = match &f.phase {
            Phase::Attempt { original_seq }
            | Phase::Final { original_seq }
            | Phase::Observation { original_seq }
            | Phase::Settlement { original_seq, .. }
            | Phase::Unknown { original_seq, .. } => *original_seq,
            _ => return Err(Error::storage()),
        };
        let r = originals.get(&original).ok_or_else(Error::storage)?;
        let mut state = r.lock()?;
        let (mut next, phase) = state
            .advance(
                r,
                &change,
                f.occurred_ms / 1000,
                repair::Authority::Recorded,
            )
            .map_err(io)?;
        let b = &next.binding;
        if f.phase != phase
            || f.revision != Some(next.revision)
            || r.address != address
            || f.subject_k != session_address(address.tenant, address.actor, &b.record)
            || f.session_k
                != Some(session_address(
                    address.tenant,
                    address.conversation,
                    &b.session,
                ))
            || maps.pending.get(&b.parent) != Some(&b.record)
        {
            return Err(Error::storage());
        }
        match change {
            Change::Start { .. } => next.attempt_seq = Some(e.seq),
            Change::Baseline(reference) | Change::Answer(reference) => {
                let held = super::super::ice::evidence(vault, b, &r.source.previous_scope)?;
                let local = held.local.as_deref().ok_or_else(Error::storage)?;
                wire::validate_negotiated_offer_change(&held.previous, local, &held.proposed)
                    .map_err(io)?;
                if let Some(prior) = maps.heads.get(&b.parent) {
                    if prior.evidence(vault)?.answer.as_deref() != Some(local) {
                        return Err(Error::storage());
                    }
                }
                if let Some(answer) = held.answer {
                    wire::validate_offer_change(local, &answer).map_err(io)?;
                }
                refs.insert(reference);
            }
            _ => (),
        }
        if next.status.terminal() {
            maps.finish(r, next.status)?;
        }
        *state = next;
    }
    if install {
        // A missing observation never licenses a retry after process loss.
        for r in maps.by_record.values() {
            let mut state = r.lock()?;
            match state.status {
                OperationState::Accepted => state.status = OperationState::Interrupted,
                OperationState::Preparing => state.status = OperationState::Unknown,
                _ => (),
            }
        }
        // An unresolved issue still occupies its parent even when no
        // successor can reconstruct a physical lease. Admissions that never
        // reached Attempt hold no right to issue after restart.
        let open = &maps.by_record;
        maps.pending.retain(|_, record| {
            open.get(record).is_some_and(|r| {
                r.state
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .attempt_seq
                    .is_some()
            })
        });
        *vault.ok_or_else(Error::storage)?.ice.0.lock().map_err(io)? = maps;
    }
    Ok(())
}
