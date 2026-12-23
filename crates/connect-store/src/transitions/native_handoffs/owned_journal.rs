//! Journal projection of a decision already taken by the live Session owner.
//! The unique original and its effect survive process loss. This transaction
//! never loads a Session, participant, connection or route to decide the move.
use super::*;

fn reserve(
    store: &Store,
    tx: rusqlite::Transaction<'_>,
    selection: NativeHandoffSelection,
    encoded: String,
    selected: String,
    hash: String,
    scopes: Arc<[crate::AuthorityScope]>,
    owner: &Arc<crate::NativeSessionOwner>,
    expiry: i64,
) -> Result<Option<NativeHandoffLease>> {
    let origin = &selection.origin;
    let actor = origin.owner_actor.as_ref().ok_or_else(Error::forbidden)?;
    if !origin.owner_current(store)? {
        return Err(Error::forbidden());
    }
    let mut attempt = format!("nha_{}", uuid::Uuid::new_v4());
    let mut effect = format!("nhe_{}", uuid::Uuid::new_v4());
    let now = crate::now();
    let mut expires = (now + 60).min(origin.request.expires_at);
    // Bind the signed original to this runtime once. The WHERE conditions
    // guard operation identity, cancellation and durable uncertainty. Rust
    // alone decided the Session roles, topology and six directed edges.
    let installed = attempts::installed(&tx);
    let mut pending = None;
    let basis = native_control::admission(&tx, &origin.record)?;
    let changed = if let Some(base) = &basis {
        let row = rows::unlisted(&tx, &origin.record)?;
        if !base.model.as_ref().is_some_and(|(h, data)| {
            handoff_model::incarnation(h, data) == Some(owner.incarnation())
        }) || row.owner != actor.identity_id
            || row.digest != origin.digest
            || row.tenant != origin.tenant()
            || row.record.session_id.as_ref() != Some(&origin.request.session_id)
            || row.record.cancel_requested
            || row.tombstoned
            || base.expires <= now
            || !matches!(
                row.record.state,
                OperationState::Accepted | OperationState::Preparing
            )
        {
            return Ok(None);
        }
        usize::from(admission::untouched_handoff(&row))
    } else if installed {
        // The original's admission model is immutable. The reservation fact
        // owns the first lease generation and exact pre-dispatch deadline.
        tx.query_row("SELECT EXISTS(SELECT 1 FROM handoff_operations o
             WHERE record_id=?1 AND state='accepted' AND ledger_version=1 AND tombstoned=0
               AND cancel_requested=0 AND lease_owner IS NULL AND expires_at>?2
               AND digest=?3 AND owner_id=?4 AND tenant_id=?5 AND session_id=?6
               AND command_type='session.handoff' AND worker_generation=0
               AND EXISTS(SELECT 1 FROM handoff_admissions b WHERE b.source='native-session-owner-admission'
                   AND b.source_event_id=?1 AND b.operation_record_id=?1 AND connect_handoff_model_supported(b.digest,b.data_json))
               AND connect_attempt_steps_v1(o.record_id)=0)",
            params![origin.record,now,origin.digest,actor.identity_id,origin.tenant(),origin.request.session_id],
            |r| r.get::<_,usize>(0)).map_err(|_|Error::storage())?
    } else {
        crate::operations::update_operation(&tx, crate::operations::Prior::state(OperationState::Accepted), "UPDATE operations SET state='preparing',lease_owner=?2,lease_expires_at=?3,
         worker_generation=worker_generation+1,worker_runtime=?4,worker_cleanup=0,
         revision=revision+1,updated_at=?5
         WHERE record_id=?1 AND state='accepted' AND ledger_version=1 AND tombstoned=0
           AND cancel_requested=0 AND lease_owner IS NULL AND expires_at>?5
           AND digest=?6 AND owner_id=?7 AND tenant_id=?8 AND session_id=?9
           AND command_type='session.handoff' AND worker_generation<9007199254740990
           AND revision<9007199254740990
           AND EXISTS(SELECT 1 FROM handoff_admissions b WHERE b.source='native-session-owner-admission'
               AND b.source_event_id=?1 AND b.operation_record_id=?1 AND connect_handoff_model_supported(b.digest,b.data_json))
           AND NOT EXISTS(SELECT 1 FROM operation_effects WHERE operation_record_id=?1)",
            params![
                origin.record,
                attempt,
                expires,
                store.transition_runtime,
                now,
                origin.digest,
                actor.identity_id,
                origin.tenant(),
                origin.request.session_id
            ],
        )?
    };
    if changed == 0 {
        // A retry can recover only the exact unstarted original. The old
        // attempt, effect and deadline are never replaced or extended.
        let prior: Option<(String, String, i64)> = if basis.is_some() {
            attempts::physical(&tx, &origin.record)?.and_then(|(b, started, observed)| {
                (!started
                    && observed.is_none()
                    && b.worker == store.transition_runtime
                    && b.runtime == origin.runtime
                    && b.credential == origin.credential
                    && b.until > now
                    && b.hash == hash
                    && b.plan == encoded
                    && b.selection == selected)
                    .then(|| (b.attempt.clone(), b.effect.clone(), b.until))
            })
        } else {
            tx.query_row(
            "SELECT n.attempt_id,n.effect_id,n.lease_expires_at FROM issued_native_handoffs n
             JOIN handoff_operations o ON o.record_id=n.operation_record_id
             JOIN handoff_effects e ON e.id=n.effect_id AND e.operation_record_id=o.record_id
             WHERE o.record_id=?1 AND n.operation_state='preparing' AND o.cancel_requested=0 AND o.tombstoned=0
               AND n.worker_runtime=?2 AND n.runtime_epoch=?3 AND n.original_digest=?4 AND o.digest=?4
               AND n.credential_id=?5 AND n.lease_owner=n.attempt_id AND n.lease_expires_at>?6
               AND n.started=0 AND e.state='prepared' AND e.attempt=0 AND n.plan_digest=?7
               AND n.plan_json=?8 AND n.selection_json=?9 AND o.owner_id=?10 AND o.tenant_id=?11
               AND EXISTS(SELECT 1 FROM handoff_admissions b WHERE b.source='native-session-owner-admission'
                   AND b.source_event_id=?1 AND b.operation_record_id=?1 AND connect_handoff_model_supported(b.digest,b.data_json))",
            params![origin.record,store.transition_runtime,origin.runtime,origin.digest,origin.credential,
                    now,hash,encoded,selected,actor.identity_id,origin.tenant()],
            |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?)),
        ).optional().map_err(|_| Error::storage())?
        };
        let Some(prior) = prior else { return Ok(None) };
        (attempt, effect, expires) = prior;
    } else if installed {
        pending = Some(attempts::stage(
            store,
            &tx,
            &origin.record,
            &attempt,
            &effect,
            AttemptStep::Reserve(AttemptBinding {
                credential: origin.credential.clone(),
                runtime: origin.runtime.clone(),
                worker: store.transition_runtime.clone(),
                until: expires,
                attempt: attempt.clone(),
                effect: effect.clone(),
                plan: encoded.clone(),
                selection: selected.clone(),
                hash: hash.clone(),
            }),
        )?);
    } else {
        tx.execute(
            "INSERT INTO operation_effects(id,operation_record_id,provider,correlation_key,idempotency_mode,state)
             VALUES(?1,?2,'native-handoff',?2,'none','prepared')",
            params![effect,origin.record],
        ).map_err(|_| Error::storage())?;
        tx.execute(
            "INSERT INTO native_handoffs(operation_record_id,credential_id,runtime_epoch,original_digest,attempt_id,effect_id,selection_json,plan_json,plan_digest)
             VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9)",
            params![origin.record,origin.credential,origin.runtime,origin.digest,attempt,effect,selected,encoded,hash],
        ).map_err(|_| Error::storage())?;
        if !crate::conversations::capacity(&tx, 1, 0, store)? {
            return Err(Error::new(
                "capacity-exceeded",
                "Durable operation journal capacity exceeded",
            ));
        }
        let data = serde_json::json!({"source_kind":"session","source_id":origin.request.session_id,
            "operation_id":origin.request.operation_id,"state":"preparing"});
        let (owner, conversation, revision, participant, epoch): (String, String, u64, String, u64) = tx
            .query_row(
                "SELECT o.owner_id,o.conversation_id,o.revision,m.participant_id,m.membership_epoch
                 FROM operations o JOIN operation_members m ON m.operation_record_id=o.record_id AND m.identity_id=o.owner_id
                 WHERE o.record_id=?1",
                [&origin.record],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
            )
            .optional()
            .map_err(|_| Error::storage())?
            .ok_or_else(conflict)?;
        crate::journal_append::append(
            &tx,
            crate::journal_append::JournalRow {
                operation_record_id: Some(&origin.record),
                resource_revision: Some(revision),
                data_json: Some(data.to_string()),
                recipient_participant_id: Some(&participant),
                recipient_epoch: Some(epoch),
                ..crate::journal_append::JournalRow::new(
                    uuid::Uuid::new_v4().to_string(),
                    &owner,
                    &conversation,
                    "operation_updated",
                )
            },
        )?;
    }
    // All precommit failures roll back without occupying the in-memory plan.
    // Reserve while the SQL writes are still invisible and the exact writer is
    // held. A COMMIT error retains the original because its outcome is unknown.
    let reservation = if let Some(p) = pending {
        p.commit(store, tx, || owner.reserve(origin, &hash, expiry))?
    } else {
        let reservation = owner.reserve(origin, &hash, expiry)?;
        tx.commit().map_err(|_| Error::storage())?;
        reservation
    };
    Ok(Some(NativeHandoffLease {
        prepared_writer_scopes: Some(scopes),
        session_owner: Some(reservation),
        selection,
        attempt,
        effect,
        plan: encoded,
        selection_json: selected,
        hash,
        expires_at: expires,
    }))
}

impl Store {
    pub fn prepare_owned_native_handoff(
        &self,
        read: NativeHandoffRead,
        plan: serde_json::Value,
        owner: &Arc<crate::NativeSessionOwner>,
    ) -> Result<Option<NativeHandoffLease>> {
        let started = std::time::Instant::now();
        let expires = read.expires_at();
        let selection = read.into_selection()?;
        owner.validate_plan(&selection, &plan)?;
        let validated_us = started.elapsed().as_micros() as u64;
        let (hash, encoded) = digest(&plan)?;
        let selected = crate::provisioning::canonical_json(&selection.snapshot())?;
        if encoded.len() > 32768 || selected.len() > 32768 {
            return Err(invalid());
        }
        let origin = &selection.origin;
        let actor = origin.owner_actor.as_ref().ok_or_else(Error::forbidden)?;
        let mut scopes = owner.writer_scopes().to_vec();
        scopes.push(crate::AuthorityScope::record(
            origin.record_id(),
            crate::AuthorityMode::Write,
        )?);
        scopes.push(crate::AuthorityScope::identity(
            &actor.identity_id,
            crate::AuthorityMode::Write,
        )?);
        let scopes = crate::AuthorityScope::merged(&scopes)?;
        let wait = crate::AuthorityWait::new(crate::authority_fences::DEFAULT_WAIT).on_unlock();
        let held = self.acquire_authority(&scopes, &wait)?;
        let authority_us = started.elapsed().as_micros() as u64;
        let mut c = self.connection_with_authority(&held)?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        let transaction_us = started.elapsed().as_micros() as u64;
        let expiry = expires.min(origin.request.expires_at).min(actor.expires_at);
        let reserved = reserve(
            self,
            tx,
            selection,
            encoded,
            selected,
            hash,
            scopes.into(),
            owner,
            expiry,
        );
        tracing::debug!(target: "connect_store::handoff_timing", phase = "reserve-original",
            validated_us, authority_us, transaction_us, total_us = started.elapsed().as_micros() as u64,
            "Owned handoff reservation timing");
        reserved
    }
}
