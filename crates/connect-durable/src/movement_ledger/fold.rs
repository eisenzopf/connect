use super::*;

const BAD: Error = Error::Invalid("inconsistent replacement evidence");

impl Change {
    /// The fact and the audience frozen before Ready use the provisioned
    /// principal directory. A numeric key by itself carries no tenant proof.
    pub(super) fn check_principals(
        &self,
        f: &Fact,
        directory: &crate::originals::Originals,
    ) -> Result<()> {
        let owns = |key| directory.principals.get(&key) == Some(&f.tenant_k);
        if !owns(f.actor_k) || !f.deliveries.iter().all(|d| owns(d.recipient_k)) {
            return Err(BAD);
        }
        if let Self::Device(device::Event::Accept {
            seed: Some(seed), ..
        }) = self
        {
            if !seed.recipients_belong_to(owns) {
                return Err(BAD);
            }
        }
        Ok(())
    }
}

impl Projection {
    pub(super) fn operation(&self, ids: &crate::IdCodec) -> Result<OpKey> {
        #[derive(Deserialize)]
        struct Address<'a> {
            record_id: &'a str,
        }
        let address: Address<'_> = serde_json::from_str(&self.data_json).map_err(|_| BAD)?;
        ids.decode(address.record_id)
    }
    pub(super) fn validate(&self, row: &OperationRecord) -> Result<()> {
        let source = row.source.as_ref().ok_or(BAD)?;
        let authority = source.replacement().ok_or(BAD)?;
        let data: serde_json::Value = serde_json::from_str(&self.data_json).map_err(|_| BAD)?;
        let state = match row.state {
            OperationState::Succeeded => "completed",
            OperationState::Failed => "failed",
            OperationState::Cancelled => "cancelled",
            OperationState::Unknown => "unknown",
            _ => return Err(BAD),
        };
        check::id(&self.recipient, "movement recipient")?;
        let id = data["record_id"].as_str().ok_or(BAD)?;
        check::id(id, "record id")?;
        if self.conversation_id != source.conversation_id
            || self.participant != authority.actor_participant_id
            || self.epoch != authority.actor_epoch
            || self.revision != row.revision
            || self.event_id != format!("rt-{id}-{}-0", row.revision)
            || self.kind != "operation_updated"
            || data["command_type"] != "connection.replace"
            || data["state"] != state
            || data["session_id"] != source.session_id
            || data["connection_id"] != authority.source_connection_id
            || data["operation_id"].as_str().map(str::as_bytes) != Some(row.operation_id.as_slice())
            || data["runtime_operation"] != true
            || data["replacement_subjects"]
                != serde_json::json!([authority.initiator_identity, authority.retained_identity])
        {
            return Err(BAD);
        }
        Ok(())
    }
}

impl Ledger {
    pub(super) fn apply(
        &mut self,
        seq: i64,
        f: &Fact,
        change: Change,
        installation: &[u8; 16],
    ) -> Result<Prior> {
        if f.subject_kind == crate::session_journal::SUBJECT_RECEIPT {
            return self.apply_receipt(seq, f, change, installation);
        }
        if f.subject_kind == crate::session_journal::SUBJECT_DEVICE {
            return self.apply_device(seq, f, change, installation);
        }
        let op = OpKey(f.subject_k);
        if self.receipt(op) {
            return Err(BAD);
        }
        let mut prior = Prior {
            publication: None,
            op,
            before: self.by_key.get(&op).cloned(),
            effect: None,
        };
        let mut update = None;
        let mut next = match change {
            Change::Admit {
                owner_epoch,
                reserve,
                expires_at,
                conversation,
                session,
                expected_revision,
                authority,
            } => {
                let Phase::Admission {
                    mutation_id,
                    digest,
                } = &f.phase
                else {
                    return Err(BAD);
                };
                if prior.before.is_some()
                    || !matches!(expected_revision, Some(0..=9_007_199_254_740_991))
                    || owner_epoch == 0
                    || owner_epoch > i64::MAX as u64
                    || !matches!(
                        authority.transport,
                        Some(
                            ReplacementTransport::Native
                                | ReplacementTransport::Webrtc
                                | ReplacementTransport::Telephone
                        )
                    )
                    || !f.deliveries.is_empty()
                    || reserve == 0
                {
                    return Err(BAD);
                }
                check::key_bytes(mutation_id.as_bytes(), "movement ID")?;
                check::id(mutation_id, "movement ID")?;
                if let Some(at) = expires_at {
                    check::time(at, "movement expiry")?;
                }
                let source = OperationSource {
                    conversation_id: conversation,
                    session_id: session,
                    connection_id: Some(authority.source_connection_id.clone()),
                    expected_revision,
                    authority: Some(OperationAuthority::Replacement(*authority)),
                };
                source.bound_bytes(Command::ConnectionReplace)?;
                let row = OperationRecord {
                    op,
                    owner: PrincipalKey {
                        tenant: f.tenant_k,
                        key: f.actor_k,
                    },
                    operation_id: mutation_id.as_bytes().to_vec(),
                    command: Command::ConnectionReplace,
                    digest: *digest,
                    session: None,
                    state: OperationState::Accepted,
                    code: None,
                    revision: 1,
                    owner_epoch,
                    terminal_reserve: Some(reserve),
                    expires_at,
                    accepted_at: f.occurred_ms,
                    accepted_revision: 1,
                    updated_at: f.occurred_ms,
                    source: Some(Arc::new(source)),
                    finished_at: None,
                    journal: f.conversation_k,
                    outcome: None,
                    attempts: Vec::new(),
                };
                if self.names.contains_key(&name(&row)) {
                    return Err(BAD);
                }
                Original {
                    receipt: None,
                    device: None,
                    row,
                    seq,
                    active: None,
                    setup: None,
                    last: seq,
                }
            }
            Change::Retry {
                owner_epoch,
                reserve,
                expires_at,
            } => {
                let mut current = prior.before.as_deref().cloned().ok_or(BAD)?;
                if current.device.is_some()
                    || current.last >= seq
                    || current.row.status()? != Status::Interrupted
                    || current.active.is_some()
                    || current.pending().is_some()
                    || current.cancelled_start()
                    || f.phase
                        != (Phase::Observation {
                            original_seq: current.seq,
                        })
                    || !f.deliveries.is_empty()
                    || owner_epoch == 0
                    || owner_epoch > i64::MAX as u64
                    || reserve == 0
                {
                    return Err(BAD);
                }
                if let Some(at) = expires_at {
                    check::time(at, "movement expiry")?;
                }
                // The old process's private readiness cannot authorize a
                // takeover. Its successor must prove the setup again.
                current.setup = None;
                let row = &mut current.row;
                row.state = OperationState::Accepted;
                row.code = None;
                row.owner_epoch = owner_epoch;
                row.terminal_reserve = Some(reserve);
                row.expires_at = expires_at;
                row.revision = row.revision.checked_add(1).ok_or(BAD)?;
                row.accepted_revision = row.revision;
                row.accepted_at = f.occurred_ms;
                row.updated_at = f.occurred_ms;
                row.finished_at = None;
                row.outcome = None;
                current
            }
            change => {
                let mut current = prior.before.as_deref().cloned().ok_or(BAD)?;
                let telephone = current.telephone();
                let dial = current.dial();
                let row = &mut current.row;
                if current.device.is_some() || current.last >= seq || !row.state.is_open() {
                    return Err(BAD);
                }
                let original_seq = current.seq;
                match change {
                    Change::Setup(setup) => {
                        current.check_setup(&setup)?;
                        if f.phase != (Phase::Attempt { original_seq }) || !f.deliveries.is_empty()
                        {
                            return Err(BAD);
                        }
                        current.setup = Some(SetupState::Pending(setup, seq));
                    }
                    result @ (Change::Prepared | Change::Unstarted | Change::CancelledStart) => {
                        let Some(SetupState::Pending(setup, attempt_seq)) = current.setup.take()
                        else {
                            return Err(BAD);
                        };
                        if row.state != OperationState::Accepted
                            || current.active.is_some()
                            || f.phase
                                != (Phase::Settlement {
                                    original_seq,
                                    attempt_seq,
                                    terminal: false,
                                })
                            || !f.deliveries.is_empty()
                        {
                            return Err(BAD);
                        }
                        current.setup = match result {
                            Change::Prepared => Some(SetupState::Confirmed(setup)),
                            // As before the preparation was begun.
                            Change::Unstarted if setup.step == Step::Prepare => None,
                            Change::CancelledStart if setup.step == Step::Start => {
                                Some(SetupState::CancelledStart)
                            }
                            _ => return Err(BAD),
                        };
                    }
                    attempt @ (Change::Issue { .. } | Change::Dial { .. }) => {
                        let (effect, provider, provider_ref) = match attempt {
                            Change::Dial { effect, call_id }
                                if telephone
                                    && row.state == OperationState::Accepted
                                    && current.setup.is_none()
                                    && current.active.is_none() =>
                            {
                                check::id(&call_id, "telephone Call-ID")?;
                                current.setup = Some(SetupState::Dial(EffectKey(effect)));
                                (effect, Provider::SipReplace, Some(call_id))
                            }
                            Change::Issue { effect }
                                if telephone
                                    && dial.is_some()
                                    && current.active == dial
                                    && row.state == OperationState::Committing =>
                            {
                                (effect, Provider::DeviceSignal, None)
                            }
                            Change::Issue { effect }
                                if !telephone
                                    && current.active.is_none()
                                    && matches!(&current.setup, Some(SetupState::Confirmed(setup)) if setup.step == Step::Start) =>
                            {
                                (effect, Provider::DeviceSignal, None)
                            }
                            _ => return Err(BAD),
                        };
                        let key = EffectKey(effect);
                        if effect <= 0
                            || self.attempts.contains_key(&key)
                            || !f.deliveries.is_empty()
                            || f.phase != (Phase::Attempt { original_seq })
                        {
                            return Err(BAD);
                        }
                        if row.state == OperationState::Accepted {
                            row.revision += 1;
                            row.state = OperationState::Committing;
                            row.updated_at = f.occurred_ms;
                        }
                        current.active = Some(key);
                        update = Some((
                            seq,
                            EffectRecord {
                                effect: key,
                                op,
                                provider,
                                idempotency_key: crate::idempotency_key(installation, key),
                                state: EffectState::Submitting,
                                owner_epoch: row.owner_epoch,
                                provider_ref,
                                created_at: f.occurred_ms,
                                settled_at: None,
                            },
                        ));
                    }
                    Change::DialAnswer { state } => {
                        update = Some(current.observe_dial_answer(self, f, state)?);
                        current.setup = Some(SetupState::DialAnswer(state, f.occurred_ms));
                    }
                    Change::Unpublished { effect } => {
                        if telephone
                            || current.active != Some(EffectKey(effect))
                            || !f.deliveries.is_empty()
                        {
                            return Err(BAD);
                        }
                        let (attempt_seq, mut e) =
                            self.attempts.get(&EffectKey(effect)).cloned().ok_or(BAD)?;
                        if f.phase
                            != (Phase::Settlement {
                                original_seq,
                                attempt_seq,
                                terminal: false,
                            })
                            || e.state != EffectState::Submitting
                        {
                            return Err(BAD);
                        }
                        e.state = EffectState::Failed;
                        e.settled_at = Some(f.occurred_ms);
                        update = Some((attempt_seq, e));
                        current.active = None;
                    }
                    Change::Finish {
                        state,
                        code,
                        payload,
                        withdrawn_cut,
                        projection,
                    } => {
                        check::payload(payload.as_deref(), check::MAX_OUTCOME, "movement outcome")?;
                        let status = Status::from_stored(state, code)?;
                        if state.is_open()
                            || code.is_some_and(FailureCode::selection_refusal)
                            || (state == OperationState::Succeeded
                                && payload.as_ref().is_none_or(Vec::is_empty))
                        {
                            return Err(BAD);
                        }
                        if let Some(cut) = withdrawn_cut {
                            if !telephone
                                || state != OperationState::Unknown
                                || payload.is_some()
                                || current.active != Some(EffectKey(cut))
                                || !matches!(current.setup, Some(SetupState::DialAnswer(..)))
                            {
                                return Err(BAD);
                            }
                        }
                        if telephone {
                            // One terminal batch owns both observations. A torn,
                            // reordered or contradictory pair cannot certify a cut.
                            match &current.setup {
                                None if current.active.is_none() => {}
                                Some(SetupState::Dial(key))
                                    if current.active == Some(*key)
                                        && state != OperationState::Succeeded => {}
                                Some(SetupState::DialAnswer(answer, at))
                                    if *answer == telephone::disposition(state)
                                        && *at == f.occurred_ms
                                        && current.last.checked_add(1) == Some(seq)
                                        && current.active.is_some() => {}
                                _ => return Err(BAD),
                            }
                            current.setup = withdrawn_cut.map(|_| SetupState::WithdrawnCut);
                        }
                        if let Some(key) = current.active {
                            let (attempt_seq, mut e) =
                                self.attempts.get(&key).cloned().ok_or(BAD)?;
                            if e.state != EffectState::Submitting || status == Status::Interrupted {
                                return Err(BAD);
                            }
                            if state == OperationState::Unknown {
                                if f.phase
                                    != (Phase::Unknown {
                                        original_seq,
                                        attempt_seq,
                                    })
                                {
                                    return Err(BAD);
                                }
                                e.state = EffectState::Unknown;
                            } else {
                                if f.phase
                                    != (Phase::Settlement {
                                        original_seq,
                                        attempt_seq,
                                        terminal: true,
                                    })
                                {
                                    return Err(BAD);
                                }
                                e.state = if state == OperationState::Succeeded {
                                    EffectState::Confirmed
                                } else {
                                    EffectState::Failed
                                };
                                e.settled_at = Some(f.occurred_ms);
                                current.active = None;
                            }
                            update = Some((attempt_seq, e));
                        } else if let Some(SetupState::Pending(_, attempt_seq)) = &current.setup {
                            if state != OperationState::Unknown
                                || f.phase
                                    != (Phase::Unknown {
                                        original_seq,
                                        attempt_seq: *attempt_seq,
                                    })
                            {
                                return Err(BAD);
                            }
                        } else {
                            let phase = if status == Status::Interrupted {
                                Phase::Observation { original_seq }
                            } else {
                                Phase::Final { original_seq }
                            };
                            if row.state != OperationState::Accepted
                                || (matches!(current.setup, Some(SetupState::CancelledStart))
                                    && status == Status::Interrupted)
                                || !matches!(
                                    state,
                                    OperationState::Failed | OperationState::Cancelled
                                )
                                || f.phase != phase
                            {
                                return Err(BAD);
                            }
                        }
                        row.state = state;
                        row.code = code;
                        row.revision += 1;
                        row.updated_at = f.occurred_ms;
                        row.finished_at = Some(f.occurred_ms);
                        row.outcome = payload;
                        if let Some(ids) = self.ids.as_ref() {
                            if projection.operation(ids)? != op {
                                return Err(BAD);
                            }
                        }
                        projection.validate(row)?;
                        if f.deliveries
                            != [Delivery {
                                recipient_k: row.owner.key,
                                membership_epoch: Some(projection.epoch as i64),
                                projection: 1,
                            }]
                        {
                            return Err(BAD);
                        }
                    }
                    Change::Admit { .. }
                    | Change::Retry { .. }
                    | Change::Device(_)
                    | Change::Receipt(_) => return Err(BAD),
                }
                current
            }
        };
        let row = &next.row;
        let cid = row.journal.ok_or(BAD)?;
        let sid = &row.source.as_ref().ok_or(BAD)?.session_id;
        if f.subject_kind != SUBJECT_MOVEMENT
            || f.subject_k <= 0
            || f.tenant_k != row.owner.tenant
            || f.actor_k != row.owner.key
            || f.conversation_k != Some(cid)
            || f.session_k != Some(session_address(row.owner.tenant, cid, sid))
            || f.revision != Some(row.revision as i64)
        {
            return Err(BAD);
        }
        if prior.before.is_none() {
            self.names.insert(name(row), op);
        }
        if let Some((attempt, e)) = update {
            next.row.observe_attempt(&e);
            prior.effect = Some((e.effect, self.attempts.insert(e.effect, (attempt, e))));
        }
        next.last = seq;
        self.by_key.insert(op, std::sync::Arc::new(next));
        Ok(prior)
    }
}

impl Ledger {
    pub(crate) fn restore(
        sql: &rusqlite::Connection,
        installation: &[u8; 16],
        ids: crate::IdCodec,
        keys: &mut Keys,
        tally: &Tally,
        accepted: &mut HashMap<i64, i64>,
        retained: &mut crate::session_journal::Retention,
        originals: &mut crate::originals::Originals,
        devices: Arc<device::Names>,
        budget: Option<&dyn crate::TransitionCapacity>,
    ) -> Result<Self> {
        let mut ledger = Self {
            ids: Some(ids),
            devices,
            ..Self::default()
        };
        use crate::session_journal::{
            SUBJECT_CONVERSATION_CLOSE, SUBJECT_DECISION, SUBJECT_DEVICE, SUBJECT_EXPIRY,
            SUBJECT_RECEIPT, SUBJECT_RETENTION,
        };
        let mut deliveries = 0u64;
        let mut application_receipts = 0u64;
        // A legacy tombstone can precede or follow a purported journal
        // owner. Reject collisions in either order without another scan.
        let mut legacy = std::collections::HashSet::new();
        use crate::movement::history::History;
        let mut pending_history: Option<(i64, History)> = None;
        crate::session_journal::restore_names(
            sql,
            *keys,
            originals,
            retained,
            |entry, originals, retained| {
                let f = &entry.fact;
                let prior = pending_history.take();
                if prior.as_ref().is_some_and(|(seq, _)| *seq != entry.seq) {
                    return Err(BAD);
                }
                let native_message = History::verify(prior.as_ref().map(|(_, v)| v), f)?;
                if let Some(history) = History::required(f)? {
                    pending_history = Some((entry.seq.checked_add(1).ok_or(BAD)?, history));
                }
                if let Some(binding) = crate::provisioning::assignment(f)? {
                    crate::provisioning::adopt(keys, originals, binding)?;
                    // Local bootstrap does not own a public receipt.
                    if f.actor_k == f.subject_k {
                        return Ok(());
                    }
                }
                match f.subject_kind {
                    crate::session_journal::SUBJECT_CREDENTIAL_GRANT
                    | crate::session_journal::SUBJECT_PROTECTED_PARENT => {
                        if !f.deliveries.is_empty()
                            || f.conversation_k.is_none()
                                != (f.subject_kind
                                    == crate::session_journal::SUBJECT_CREDENTIAL_GRANT)
                            || f.session_k.is_some()
                            || !matches!(f.phase, crate::session_journal::Phase::Immediate { .. })
                        {
                            return Err(BAD);
                        }
                        return Ok(());
                    }
                    crate::session_journal::SUBJECT_ROUTING
                    | crate::session_journal::SUBJECT_TELEPHONE => {
                        if !crate::movement::sealed_application(f) {
                            return Err(BAD);
                        }
                        if (f.subject_kind == crate::session_journal::SUBJECT_ROUTING
                            && f.revision == Some(2))
                            || f.subject_kind == crate::session_journal::SUBJECT_TELEPHONE
                                && !matches!(&f.phase,crate::session_journal::Phase::Immediate{mutation_id,..} if mutation_id.starts_with("telephone_progress_"))
                        {
                            application_receipts =
                                application_receipts.checked_add(1).ok_or(BAD)?;
                        }
                        deliveries = deliveries
                            .checked_add(f.deliveries.len() as u64)
                            .ok_or(BAD)?;
                        return Ok(());
                    }
                    crate::session_journal::SUBJECT_INCOMING_CONTACT => {
                        if !crate::movement::private_contact(f) {
                            return Err(BAD);
                        }
                        if f.revision == Some(2) {
                            application_receipts =
                                application_receipts.checked_add(1).ok_or(BAD)?;
                        }
                        return Ok(());
                    }
                    crate::session_journal::SUBJECT_PRIVATE_CONSULTATION
                    | crate::session_journal::SUBJECT_NATIVE_CONTROL
                    | crate::session_journal::SUBJECT_ASSISTANT_LIFECYCLE
                    | crate::session_journal::SUBJECT_PROVIDER_EFFECT
                    | crate::session_journal::SUBJECT_RELEASE_CUSTODY
                    | crate::session_journal::SUBJECT_NATIVE_COMMAND
                    | crate::session_journal::SUBJECT_NATIVE_DATA_WRITE
                    | crate::session_journal::SUBJECT_CONNECTION_PREPARATION
                    | crate::session_journal::SUBJECT_TOPOLOGY_PROGRESS
                    | crate::session_journal::SUBJECT_NATIVE_ATTEMPT
                    | crate::session_journal::SUBJECT_ROLE_CHANGE
                    | crate::session_journal::SUBJECT_HISTORY_SOURCE
                    | crate::session_journal::SUBJECT_MEMBERSHIP
                    | crate::session_journal::SUBJECT_MESSAGE
                    | crate::session_journal::SUBJECT_RECEIPT_STATE
                    | crate::session_journal::SUBJECT_ARTIFACT
                    | crate::session_journal::SUBJECT_ARTIFACT_RANGE
                    | crate::session_journal::SUBJECT_TASK_GRANT
                    | crate::session_journal::SUBJECT_RECORD_OBJECT
                    | crate::session_journal::SUBJECT_RECORD
                    | crate::session_journal::SUBJECT_PROVISIONING
                    | crate::session_journal::SUBJECT_PROVIDER_JOB
                    | crate::session_journal::SUBJECT_TASK_REPLY
                    | crate::session_journal::SUBJECT_WORK => {
                        // Each application reducer separately validates the
                        // exact issuer and delivery audience. Charge once.
                        // A recovery or refusal settles an existing handoff.
                        // Only admission and separate decisions claim a new ID.
                        let settlement = f.subject_kind
                            == crate::session_journal::SUBJECT_NATIVE_CONTROL
                            && serde_json::from_slice::<serde_json::Value>(&f.body)
                                .map_err(|_| BAD)?["data"]["change"]
                                .get("settle")
                                .is_some();
                        let continuation = f.subject_kind
                            == crate::session_journal::SUBJECT_NATIVE_COMMAND
                            && f.revision != Some(1)
                            && serde_json::from_slice::<serde_json::Value>(&f.body)
                                .map_err(|_| BAD)?["data"]["change"]
                                .get("cancel")
                                .is_none();
                        if !settlement
                            && !f.is_terminal_evidence()
                            && !continuation
                            && !native_message
                            && f.subject_kind != crate::session_journal::SUBJECT_NATIVE_DATA_WRITE
                            && !f.is_task_grant_revocation()
                            && !f.is_record_policy()
                            && !f.is_idle_close()
                            && !matches!(
                                f.subject_kind,
                                crate::session_journal::SUBJECT_TOPOLOGY_PROGRESS
                                    | crate::session_journal::SUBJECT_NATIVE_ATTEMPT
                                    | crate::session_journal::SUBJECT_PRIVATE_CONSULTATION
                                    | crate::session_journal::SUBJECT_HISTORY_SOURCE
                                    | crate::session_journal::SUBJECT_ROLE_CHANGE
                                    | crate::session_journal::SUBJECT_ASSISTANT_LIFECYCLE
                                    | crate::session_journal::SUBJECT_PROVIDER_EFFECT
                                    | crate::session_journal::SUBJECT_RELEASE_CUSTODY
                                    | crate::session_journal::SUBJECT_PROVIDER_JOB
                            )
                            && !(f.subject_kind == crate::session_journal::SUBJECT_PROVISIONING
                                && f.revision == Some(2)
                                && matches!(&f.phase, crate::session_journal::Phase::Immediate{mutation_id,..}
                                    if mutation_id.starts_with("enrollment_progress_")))
                        {
                            application_receipts =
                                application_receipts.checked_add(1).ok_or(BAD)?;
                        }
                        let private_work =
                            u64::from(f.subject_kind == crate::session_journal::SUBJECT_WORK)
                                + crate::session_journal::reply_event_charge(f)? as u64;
                        deliveries = deliveries
                            .checked_add(f.deliveries.len() as u64 + private_work)
                            .ok_or(BAD)?;
                        return Ok(());
                    }
                    crate::session_journal::SUBJECT_TASK_EFFECT => {
                        // Effect events remain private, but consume the same
                        // event budget as ordinary task activity. The task
                        // reducer separately authenticates the full envelope.
                        #[derive(serde::Deserialize)]
                        struct Envelope {
                            decision: Decision,
                        }
                        #[derive(serde::Deserialize)]
                        struct Decision {
                            events: Vec<serde::de::IgnoredAny>,
                            lifecycle: Vec<serde::de::IgnoredAny>,
                        }
                        let saved: Envelope = serde_json::from_slice(&f.body).map_err(|_| BAD)?;
                        let count = saved.decision.events.len();
                        if !f.deliveries.is_empty()
                            || !(1..=3).contains(&count)
                            || saved.decision.lifecycle.len() > 2
                        {
                            return Err(BAD);
                        }
                        deliveries = deliveries
                            .checked_add((count + saved.decision.lifecycle.len()) as u64)
                            .ok_or(BAD)?;
                        return Ok(());
                    }
                    crate::session_journal::SUBJECT_DIRECTORY => {
                        return ledger.directory.restore(
                            entry,
                            ledger.ids.as_ref().ok_or(BAD)?,
                            installation,
                            keys,
                            originals,
                        );
                    }
                    crate::session_journal::SUBJECT_INVITATION => {
                        let op = OpKey(f.subject_k);
                        if legacy.contains(&op)
                            || ledger.record(op).is_some()
                            || ledger.retention.expired.contains(&op)
                        {
                            return Err(BAD);
                        }
                        ledger.invitations.restore(
                            entry,
                            &ledger.directory,
                            ledger.ids.as_ref().ok_or(BAD)?,
                            installation,
                        )?;
                        keys.seq = keys.seq.max(ledger.invitations.last_cursor);
                        if f.subject_k > tally.closed_op_k {
                            *accepted.entry(f.tenant_k).or_default() += 1;
                        }
                        if f.subject_k > keys.op {
                            keys.op = f.subject_k;
                            keys.operation_tail_removed = true;
                        }
                        deliveries = deliveries
                            .checked_add(f.deliveries.len() as u64)
                            .ok_or(BAD)?;
                        return Ok(());
                    }
                    SUBJECT_EXPIRY => {
                        let op = OpKey(f.subject_k);
                        if ledger.record(op).is_some() || !legacy.insert(op) {
                            return Err(BAD);
                        }
                        return Ok(());
                    }
                    SUBJECT_RETENTION => {
                        return ledger.restore_retired(
                            entry,
                            installation,
                            tally.closed_op_k,
                            originals,
                            retained,
                        )
                    }
                    SUBJECT_DECISION | SUBJECT_CONVERSATION_CLOSE => {
                        ledger.observe_retention(f, installation)?;
                        return Ok(());
                    }
                    SUBJECT_MOVEMENT | SUBJECT_DEVICE | SUBJECT_RECEIPT => {}
                    // The same rows the writer charged when they were saved.
                    crate::session_journal::SUBJECT_SESSION
                    | crate::session_journal::SUBJECT_LIFECYCLE => {
                        deliveries = deliveries
                            .checked_add(f.deliveries.len() as u64)
                            .ok_or(BAD)?;
                        return Ok(());
                    }
                    _ => return Ok(()),
                }
                if legacy.contains(&OpKey(f.subject_k))
                    || ledger.invitations.record(OpKey(f.subject_k)).is_some()
                {
                    return Err(BAD);
                }
                if ledger.retention.expired.contains(&OpKey(f.subject_k)) {
                    return Err(BAD);
                }
                let change =
                    evidence::verify(ledger.ids.as_ref().ok_or(BAD)?, installation, entry)?;
                if f.deliveries
                    .iter()
                    .any(|d| d.recipient_k <= 0 || d.recipient_k > keys.principal)
                    || f.actor_k <= 0
                    || f.actor_k > keys.principal
                    || f.tenant_k <= 0
                    || (f.subject_kind != crate::session_journal::SUBJECT_RECEIPT
                        && f.conversation_k.is_none_or(|k| k <= 0))
                {
                    return Err(BAD);
                }
                check::time(f.occurred_ms, "movement time")?;
                change.check_principals(f, originals)?;
                if let Change::Receipt(receipt::Event::Admit {
                    session: Some(key), ..
                }) = &change
                {
                    crate::blocks::reserved(
                        keys,
                        crate::codes::KeyKind::Session,
                        *key,
                        "session key",
                    )?;
                }
                match &change {
                    Change::Admit { .. }
                    | Change::Receipt(receipt::Event::Admit { .. })
                    | Change::Device(device::Event::Accept { seed: Some(_), .. }) => {
                        if f.subject_k > tally.closed_op_k {
                            *accepted.entry(f.tenant_k).or_default() += 1;
                        }
                        if f.subject_k > keys.op {
                            keys.op = f.subject_k;
                            keys.operation_tail_removed = true;
                        }
                    }
                    Change::Issue { effect }
                    | Change::Dial { effect, .. }
                    | Change::Receipt(receipt::Event::Issue { effect, .. }) => {
                        keys.effect = keys.effect.max(*effect)
                    }
                    _ => {}
                }
                let prior = ledger.apply(entry.seq, f, change, installation)?;
                if let Some(value) = prior.publication {
                    ledger.devices.publish(value);
                }
                deliveries = deliveries
                    .checked_add(f.deliveries.len() as u64)
                    .ok_or(BAD)?;
                Ok(())
            },
        )?;
        if pending_history.is_some() {
            return Err(BAD);
        }
        if retained.high > keys.op {
            keys.op = retained.high;
            keys.operation_tail_removed = true;
        }
        if retained.count > keys.op {
            return Err(Error::Invalid("inconsistent receipt retention"));
        }
        if ledger.by_key.values().any(|o| {
            matches!(o.setup, Some(SetupState::DialAnswer(..)))
                || o.device
                    .as_ref()
                    .is_some_and(|d| d.requires_publication(&o.row))
        }) {
            return Err(BAD);
        }
        if let Some(budget) = budget {
            budget.restore_deliveries(
                deliveries,
                application_receipts,
                &mut ledger.by_key.values().filter_map(|record| {
                    // Private library receipts have no delivery audience.
                    // Rebuild only holds that admission actually reserved.
                    if record.receipt.is_some() {
                        return None;
                    }
                    let row = &record.row;
                    (row.state.is_open()
                        || (matches!(
                            row.state,
                            OperationState::Succeeded | OperationState::Unknown
                        ) && record
                            .device
                            .as_ref()
                            .is_some_and(|d| d.live_registration())))
                    .then_some(row)
                }),
            )?;
        }
        Ok(ledger)
    }
}

impl Reads<'_> {
    /// Startup already checked the complete typed fold. A foreign writer
    /// cannot supply an unrecognized movement to the Session recovery loop.
    pub fn verify_movement(&self, entry: &Entry) -> Result<&OperationSource> {
        let f = &entry.fact;
        let state = self
            .moves
            .ok_or(Error::Storage)?
            .by_key
            .get(&OpKey(f.subject_k))
            .ok_or(BAD)?;
        if f.subject_kind
            != (if state.device.is_some() {
                crate::session_journal::SUBJECT_DEVICE
            } else {
                SUBJECT_MOVEMENT
            })
            || state.seq > entry.seq
            || state.last < entry.seq
            || f.actor_k != state.row.owner.key
            || f.tenant_k != state.row.owner.tenant
            || f.conversation_k != state.row.journal
        {
            return Err(BAD);
        }
        state.row.source.as_deref().ok_or(BAD)
    }
}
