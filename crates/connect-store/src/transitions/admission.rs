//! Operation metadata writers own the owner's inbox and source Conversation.
//! Graph/role commits retain their broader member-Identity write footprint.
use super::*;
use crate::{AuthorityGuardSet, AuthorityMode, AuthorityScope, AuthorityWait};
use std::{collections::BTreeSet, sync::Arc};

pub(super) fn scopes(owner: &str, cid: Option<&str>) -> Result<Vec<AuthorityScope>> {
    let mut result = vec![AuthorityScope::identity(owner, AuthorityMode::Write)?];
    if let Some(cid) = cid {
        result.push(AuthorityScope::conversation(cid, AuthorityMode::Write)?);
    }
    Ok(result)
}
pub(super) fn candidate_row(row: &rows::Saved) -> Result<bool> {
    Ok(row.ledger
        && row.record.command_type == "connection.replace"
        && matches!(
            rows::request(row)?.intent,
            TransitionIntent::Replace {
                candidate_connid: Some(_),
                ..
            }
        ))
}
fn replacement_row(row: &rows::Saved) -> Result<bool> {
    Ok(row.ledger
        && row.record.command_type == "connection.replace"
        && matches!(rows::request(row)?.intent, TransitionIntent::Replace { .. }))
}
pub(super) fn request_scopes(
    owner: &str,
    request: &TransitionRequest,
) -> Result<Vec<AuthorityScope>> {
    // Admission records an original state change, including its source/member
    // metadata. Own the exact writer only for this bounded transaction; resource
    // and codec preparation starts after this proof is released.
    scopes(owner, Some(&request.conversation_id))
}
// The admitting runtime can read this original before any lease or physical effect.
// A new runtime first settles unreserved originals tied to the previous native owner.
pub(super) fn untouched_handoff(row: &rows::Saved) -> bool {
    row.ledger
        && row.record.command_type == "session.handoff"
        && row.record.state == OperationState::Accepted
        && !row.native_handoff
        && !row.tombstoned
        && !row.record.cancel_requested
        && row.worker.is_none()
        && row.lease_until.is_none()
        && row.generation == 0
        && row.record.effects.is_empty()
}

pub(super) fn fresh_handoff_status(row: &rows::Saved) -> bool {
    untouched_handoff(row)
        && row
            .record
            .expires_at
            .is_some_and(|expiry| expiry > crate::now())
}

pub(super) fn read_only_status(c: &Connection, row: &rows::Saved, store: &Store) -> Result<bool> {
    if row.initial_telephone && private_execution::sip::parent(c, &row.record.record_id)?.is_some()
    {
        return Ok(!private_execution::sip::due(
            c,
            store,
            &row.record.record_id,
        )?);
    }
    if row.unsupported_handoff_model
        || fresh_handoff_status(row)
        || workers::mounted_history(c, row)?
    {
        return Ok(true);
    }
    if row.native_replacement {
        // Nothing to recover means nothing to write: do not take the writer.
        return Ok(super::native_replacements::recovery_disposition(c, row, store)?.is_none());
    }
    let live_attempt = row.native_handoff
        && row.ledger
        && row.record.command_type == "session.handoff"
        && row.record.state == OperationState::Preparing
        && !row.tombstoned
        && !row.record.cancel_requested
        && row.worker.is_some()
        && row.runtime.as_deref() == Some(&store.transition_runtime)
        && matches!(row.record.effects.as_slice(), [effect]
            if effect.provider == "native-handoff"
            && matches!(effect.state, EffectState::Prepared | EffectState::Submitting));
    Ok(live_attempt && super::native_handoffs::recovery_started(c, row, store)?.is_none())
}

pub(super) fn owner_and_conversation_readers(row: &rows::Saved) -> Result<Vec<AuthorityScope>> {
    let mut result = vec![AuthorityScope::identity(&row.owner, AuthorityMode::Read)?];
    if let Some(cid) = &row.record.conversation_id {
        result.push(AuthorityScope::conversation(cid, AuthorityMode::Read)?);
    }
    Ok(result)
}

pub(super) fn status_scopes(c: &Connection, row: &rows::Saved) -> Result<Vec<AuthorityScope>> {
    if row.unsupported_handoff_model
        || fresh_handoff_status(row)
        || opening_receipt(c, row)?
        || workers::mounted_history(c, row)?
    {
        owner_and_conversation_readers(row)
    } else {
        row_scopes(row)
    }
}
pub(super) fn row_scopes(row: &rows::Saved) -> Result<Vec<AuthorityScope>> {
    if row.native
        || row.native_stream
        || (row.native_consultation || row.native_provider)
        || (row.native_return || row.native_handoff || row.native_replacement)
        || row.native_decision
        || replacement_row(row)?
    {
        return owner_and_conversation_readers(row);
    }
    scopes(&row.owner, row.record.conversation_id.as_deref())
}
// Cancellation/reconciliation changes current delivery eligibility even when
// ordinary row reservation and historical observation use only Read scopes.
pub(super) fn mutation_row_scopes(row: &rows::Saved) -> Result<Vec<AuthorityScope>> {
    row_mutation_scopes(
        &row.owner,
        row.record.conversation_id.as_deref(),
        &row.record.record_id,
        row.telephone_commit_attempt,
    )
}
/// The locks for a cancel or reconcile decision. While a private AI is being
/// set up, its owner keeps readers of the Conversation and of the operation's
/// own record through each request to the provider, so that no revocation is
/// confirmed while private text is still leaving. A cancellation there changes
/// nobody's delivery and does not wait for the request: it only reads the owner
/// and the Conversation. The write transaction puts it in order with any other
/// decision and with the media preparation, and checks this rule again.
pub(super) fn decision_scopes(
    c: &Connection,
    row: &rows::Saved,
    cancel: bool,
) -> Result<Vec<AuthorityScope>> {
    if cancel && private_execution::initializing(c, &row.record.record_id)? {
        return owner_and_conversation_readers(row);
    }
    mutation_row_scopes(row)
}
fn row_mutation_scopes(
    owner: &str,
    conversation: Option<&str>,
    record: &str,
    telephone_commit_attempt: bool,
) -> Result<Vec<AuthorityScope>> {
    let mut required = scopes(owner, conversation)?;
    if telephone_commit_attempt {
        required.push(AuthorityScope::record(record, AuthorityMode::Write)?);
    }
    Ok(required)
}
pub(super) fn native_recovery_scope(row: &rows::Saved) -> Result<AuthorityScope> {
    AuthorityScope::conversation(
        row.record
            .conversation_id
            .as_deref()
            .ok_or_else(Error::storage)?,
        AuthorityMode::Write,
    )
}
pub(super) fn native_recovery_scopes(
    c: &Connection,
    row: &rows::Saved,
    store: &Store,
) -> Result<Option<Vec<AuthorityScope>>> {
    if workers::mounted_history(c, row)? {
        return Ok(None);
    }
    if super::handoff_control::due(c, store, row)?.is_some() {
        return Ok(Some(mutation_row_scopes(row)?));
    }
    if row.native_handoff {
        return if super::native_handoffs::recovery_started(c, row, store)?.is_some() {
            Ok(Some(mutation_row_scopes(row)?))
        } else {
            Ok(None)
        };
    }
    let due = if row.native {
        super::native_offers::recovery_disposition(c, row, store)?.is_some()
    } else if row.native_stream {
        super::native_streams::recovery_disposition(c, row, store)?.is_some()
    } else {
        false
    };
    if !due {
        return Ok(None);
    }
    let mut scopes = row_scopes(row)?;
    scopes.push(native_recovery_scope(row)?);
    Ok(Some(scopes))
}
pub(super) fn require_native_recovery(
    store: &Store,
    held: &AuthorityGuardSet,
    row: &rows::Saved,
) -> Result<()> {
    if !store.authority_covers(held, &[native_recovery_scope(row)?]) {
        return Err(native_recovery_busy());
    }
    Ok(())
}
pub(super) fn native_recovery_busy() -> Error {
    Error::new(
        "authority-busy",
        "Current authority is busy; retry the same logical operation",
    )
}
pub(super) fn require_row(
    store: &Store,
    guard: &AuthorityGuardSet,
    row: &rows::Saved,
) -> Result<()> {
    if !store.authority_covers(guard, &row_scopes(row)?) {
        return Err(authority_changed());
    }
    Ok(())
}
pub(super) fn authority_changed() -> Error {
    Error::new("authority-unavailable", "Operation authority changed")
}
pub(super) fn new_request_scopes(
    store: &Store,
    c: &Connection,
    actor: &Actor,
    request: &TransitionRequest,
) -> Result<Vec<AuthorityScope>> {
    if super::intent_birth::eligible(c, actor, request, store)? {
        super::intent_birth::readers(c, actor, request)
    } else {
        request_scopes(&actor.identity_id, request)
    }
}
pub(crate) fn transition_admission_scopes(
    store: &Store,
    c: &Connection,
    actor: &Actor,
    request: &TransitionRequest,
) -> Result<Vec<AuthorityScope>> {
    actor.require(super::native_returns::scope(
        request.intent.required_scope(),
        &request.operation_id,
    ))?;
    let tenant = authority::tenant(c, actor)?;
    if let Some(row) = rows::find(c, &tenant, &actor.identity_id, &request.operation_id)? {
        if row.ledger {
            authority::read(c, actor, &row)?;
            let recover_provider = row.native_provider
                && !row.native_consultation
                && crate::private_provider::recovery_disposition(c, &row, store)?.is_some();
            let recover_consultation = row.native_consultation
                && super::native_consultations::recovery_disposition(c, &row, store)?.is_some();
            let immutable_replay = super::intent_birth::accepted_replay(c, &row, store)?;
            let mut result = if (replacement_row(&row)? && !immutable_replay)
                || recover_provider
                || recover_consultation
                || super::handoff_control::due(c, store, &row)?.is_some()
            {
                mutation_row_scopes(&row)?
            } else {
                row_scopes(&row)?
            };
            // Transition replies project their stored operation sources, not a
            // current Conversation snapshot. Do not widen a retained proof to
            // unrelated members after the first receipt is created.
            for identity in
                crate::transitions::handoff_control::identities(c, &row.record.record_id)?
            {
                result.push(AuthorityScope::identity(&identity, AuthorityMode::Read)?);
            }
            return Ok(result);
        }
        return peer::operation_source_scopes(
            c,
            actor,
            &crate::PeerOperationClaim {
                action: OperationAction::Get {
                    operation_id: request.operation_id.clone(),
                },
                conversation_id: None,
                session_id: None,
                connection_id: None,
            },
            false,
        );
    }
    let mut result = new_request_scopes(store, c, actor, request)?;
    result.extend(authority::admission_readers(c, actor, request, store)?);
    Ok(result)
}
impl Store {
    pub(super) fn transition_operation_authority(
        &self,
        credential: &str,
        operation: &str,
        required: &[&str],
        held: Option<&Arc<AuthorityGuardSet>>,
    ) -> Result<Arc<AuthorityGuardSet>> {
        self.transition_operation_authority_mode(credential, operation, required, held, false)
            .map(|(authority, _)| authority)
    }
    pub(super) fn transition_operation_mutation_authority(
        &self,
        credential: &str,
        operation: &str,
        required: &[&str],
        held: Option<&Arc<AuthorityGuardSet>>,
    ) -> Result<Arc<AuthorityGuardSet>> {
        self.transition_operation_authority_mode(credential, operation, required, held, true)
            .map(|(authority, _)| authority)
    }
    pub(super) fn transition_operation_authority_mode(
        &self,
        credential: &str,
        operation: &str,
        required: &[&str],
        held: Option<&Arc<AuthorityGuardSet>>,
        mutation: bool,
    ) -> Result<(Arc<AuthorityGuardSet>, OperationAccess)> {
        let access = std::cell::Cell::new(OperationAccess::Command);
        let wait = AuthorityWait::new(crate::authority_fences::DEFAULT_WAIT);
        let authority = self.stable_authority_with(held, &wait, || {
            let c = if !mutation && required == ["operation.get"] {
                OperationSql::get_metadata(self, credential, operation, &wait)?
            } else {
                OperationSql::Command(self.connection()?)
            };
            let actor = actor_from_connection(&c, credential)?;
            for scope in required {
                actor.require(scope)?;
            }
            let tenant = authority::tenant(&c, &actor)?;
            let row = rows::find(&c, &tenant, &actor.identity_id, operation)?
                .ok_or_else(Error::forbidden)?;
            authority::read(&c, &actor, &row)?;
            access.set(OperationAccess::Command);
            if !mutation && required == ["operation.get"] {
                if opening_receipt(&c, &row)? {
                    // These immutable facts can share a read guard with an
                    // authorized page. Mutations keep the writer path below.
                    access.set(OperationAccess::Opening(actor));
                    return owner_and_conversation_readers(&row);
                }
                if read_only_status(&c, &row, self)? {
                    access.set(OperationAccess::Snapshot);
                    return owner_and_conversation_readers(&row);
                }
                // Expiry may have crossed while a signed Get retained its original Read.
                if let Some(guard) = held.filter(|_| untouched_handoff(&row)) {
                    if self.authority_covers(guard, &owner_and_conversation_readers(&row)?)
                        && !self.authority_covers(guard, &mutation_row_scopes(&row)?)
                    {
                        return Err(native_recovery_busy());
                    }
                }
                if let Some(scopes) = native_recovery_scopes(&c, &row, self)? {
                    if held.is_some_and(|guard| !self.authority_covers(guard, &scopes)) {
                        return Err(native_recovery_busy());
                    }
                    return Ok(scopes);
                }
            }
            if row.native_replacement
                && super::native_replacements::recovery_disposition(&c, &row, self)?.is_some()
                && !mutation
                && required.iter().all(|scope| *scope == "operation.get")
            {
                let (_, _, scopes) =
                    self.native_replacement_bookkeeping_scopes(&c, &row.record.record_id)?;
                if held.is_some_and(|guard| !self.authority_covers(guard, &scopes)) {
                    return Err(Error::new(
                        "authority-busy",
                        "Current authority is busy; retry the same logical operation",
                    ));
                }
                return Ok(scopes);
            }
            let recover_return = row.native_return
                && super::native_returns::recovery_disposition(&c, &row, self)?.is_some();
            let recover_provider = row.native_provider
                && !row.native_consultation
                && crate::private_provider::recovery_disposition(&c, &row, self)?.is_some();
            let recover_consultation = row.native_consultation
                && super::native_consultations::recovery_disposition(&c, &row, self)?.is_some();
            if recover_return || recover_provider || recover_consultation {
                let scopes = mutation_row_scopes(&row)?;
                // Signed/retained readers cannot be upgraded in place. The
                // original caller must release them before its same Get retry.
                if held.is_some_and(|guard| !self.authority_covers(guard, &scopes)) {
                    return Err(Error::new(
                        "authority-busy",
                        "Current authority is busy; retry the same logical operation",
                    ));
                }
                return Ok(scopes);
            }
            // A generic worker can claim an accepted endpoint replacement
            // only BEFORE its typed native reservation exists. Claiming is
            // a real lease/state mutation, unlike native-owned no-op claims.
            let unreserved_replacement_execution = required.contains(&"operation.execute")
                && replacement_row(&row)?
                && !row.native_replacement
                && !candidate_row(&row)?;
            if mutation
                || unreserved_replacement_execution
                || required
                    .iter()
                    .any(|scope| matches!(*scope, "operation.cancel" | "operation.reconcile"))
            {
                decision_scopes(&c, &row, !mutation && required == ["operation.cancel"])
            } else {
                row_scopes(&row)
            }
        })?;
        Ok((authority, access.into_inner()))
    }
    // Generic effect mutations require the actual owner/Conversation Writer;
    // typed native ledger permits continue to use their separate Read paths.
    pub(super) fn transition_lease_mutation_authority(
        &self,
        credential: &str,
        lease: &TransitionLease,
    ) -> Result<Arc<AuthorityGuardSet>> {
        self.stable_authority(
            &AuthorityWait::new(crate::authority_fences::DEFAULT_WAIT),
            || {
                let c = self.connection()?;
                let actor = actor_from_connection(&c, credential)?;
                mutation_row_scopes(&workers::lease_authority(&c, &actor, lease, self, true)?)
            },
        )
    }
    pub(super) fn transition_lease_authority(
        &self,
        credential: &str,
        lease: &TransitionLease,
    ) -> Result<Arc<AuthorityGuardSet>> {
        self.stable_authority(
            &AuthorityWait::new(crate::authority_fences::DEFAULT_WAIT),
            || {
                let c = self.connection()?;
                let actor = actor_from_connection(&c, credential)?;
                row_scopes(&workers::lease_authority(&c, &actor, lease, self, true)?)
            },
        )
    }
    pub(super) fn transition_admission_authority(
        &self,
        credential: &str,
        request: &TransitionRequest,
        held: Option<&Arc<AuthorityGuardSet>>,
    ) -> Result<Arc<AuthorityGuardSet>> {
        self.stable_authority_with(
            held,
            &AuthorityWait::new(crate::authority_fences::DEFAULT_WAIT),
            || {
                let c = self.connection()?;
                let actor = actor_from_connection(&c, credential)?;
                if let Some(row) = rows::find(
                    &c,
                    &authority::tenant(&c, &actor)?,
                    &actor.identity_id,
                    &request.operation_id,
                )? {
                    let recover_provider = row.native_provider
                        && !row.native_consultation
                        && crate::private_provider::recovery_disposition(&c, &row, self)?.is_some();
                    let recover_consultation = row.native_consultation
                        && super::native_consultations::recovery_disposition(&c, &row, self)?
                            .is_some();
                    if recover_provider
                        || recover_consultation
                        || super::handoff_control::due(&c, self, &row)?.is_some()
                    {
                        let needed = mutation_row_scopes(&row)?;
                        if held.is_some_and(|guard| !self.authority_covers(guard, &needed)) {
                            return Err(Error::new(
                                "authority-busy",
                                "Current authority is busy; retry the same logical operation",
                            ));
                        }
                    }
                }
                transition_admission_scopes(self, &c, &actor, request)
            },
        )
    }
    pub(super) fn transition_cleanup_authority(
        &self,
        credential: &str,
        record: &str,
    ) -> Result<Arc<AuthorityGuardSet>> {
        self.stable_authority(
            &AuthorityWait::new(crate::authority_fences::DEFAULT_WAIT),
            || {
                let c = self.connection()?;
                let actor = actor_from_connection(&c, credential)?;
                let row = rows::by_record(&c, record)?;
                cleanup::authorize(&c, &actor, &row)?;
                let mut result = mutation_row_scopes(&row)?;
                // Repair can belong to another owner and creates the actor's receipt.
                result.push(AuthorityScope::identity(
                    &actor.identity_id,
                    AuthorityMode::Write,
                )?);
                Ok(result)
            },
        )
    }
}

#[derive(Clone, Copy)]
pub(super) enum BatchKind {
    Recover,
    Fence,
    Purge { cutoff: i64 },
}
impl BatchKind {
    fn predicate(self) -> &'static str {
        match self {
            Self::Recover => "o.ledger_version=1 AND o.state NOT IN ('completed','cancelled','failed','unknown')
                AND ((o.lease_owner IS NOT NULL AND ((?3 AND o.worker_runtime IS NOT ?1)
                      OR o.lease_expires_at IS NULL OR o.lease_expires_at<=?2)) OR o.expires_at<=?2
                      OR (?3 AND o.command_type='session.consult.return' AND o.lease_owner IS NULL
                          AND EXISTS (SELECT 1 FROM issued_native_returns r
                              WHERE r.operation_record_id=o.record_id AND r.runtime_epoch IS NOT ?5))
                      OR (o.command_type='session.handoff' AND o.state='accepted' AND connect_attempt_steps_v1(o.record_id)>0
                          AND ((?3 AND connect_handoff_field_v1(o.record_id,'worker') IS NOT ?1)
                               OR connect_handoff_field_v1(o.record_id,'until')<=?2)))",
            Self::Fence => "o.ledger_version=1 AND o.state NOT IN ('completed','cancelled','failed')
                AND ((o.lease_owner IS NOT NULL AND o.worker_runtime IS NOT 'fenced')
                     OR (o.command_type='session.handoff' AND o.state='accepted' AND connect_attempt_steps_v1(o.record_id)>0))",
            // Keep this unsettled predicate equivalent to rows::unsettled: a
            // retained unresolved row must not starve later purgeable results.
            Self::Purge { .. } =>
                crate::authority_writer_boundary::history_retention::PURGEABLE_TRANSITION,
        }
    }
}
pub(super) struct ScopeRow {
    pub id: String,
    owner: String,
    cid: Option<String>,
    pub generation: u64,
    telephone_commit_attempt: bool,
}
impl ScopeRow {
    fn scopes(&self) -> Result<Vec<AuthorityScope>> {
        row_mutation_scopes(
            &self.owner,
            self.cid.as_deref(),
            &self.id,
            self.telephone_commit_attempt,
        )
    }
}
fn select(
    c: &Connection,
    store: &Store,
    kind: BatchKind,
    limit: u32,
    record: Option<&str>,
) -> Result<Vec<ScopeRow>> {
    let suffix = if record.is_some() {
        " AND o.record_id=?4"
    } else {
        match kind {
            BatchKind::Purge { .. } => " ORDER BY o.updated_at,o.record_id LIMIT ?4",
            _ => " ORDER BY o.created_at,o.record_id LIMIT ?4",
        }
    };
    // Exclude ineligible work before LIMIT. A journal-backed lease has no
    // mutable operations row to fence, even during the pre-mount startup scan.
    // After mounting, imported historical generations are read-only too.
    let compatible = match kind {
        _ if crate::runtime_membership::topology::attempts::installed(c) => {
            " AND o.command_type NOT IN ('session.consult','session.consult.return','session.handoff')"
        }
        BatchKind::Recover | BatchKind::Fence => {
            " AND (o.command_type NOT IN ('session.consult','session.consult.return','session.handoff')
                   OR (connect_topology_at_v1(o.record_id) IS NULL
                       AND connect_handoff_basis_v1(o.record_id,'command') IS NULL))
              AND (o.command_type<>'session.handoff' OR NOT EXISTS(
            SELECT 1 FROM operation_observations b WHERE b.source='native-session-owner-admission'
              AND b.source_event_id=o.record_id AND b.operation_record_id=o.record_id
              AND NOT connect_handoff_model_supported(b.digest,b.data_json)))"
        }
        BatchKind::Purge { .. } => " AND connect_handoff_basis_v1(o.record_id,'command') IS NULL",
    };
    // A command issued on the Session journal has no operations row either. Its
    // own recovery settles it on the journal, once that writer is bound.
    let compatible = match kind {
        BatchKind::Recover | BatchKind::Fence => format!(
            "{compatible} AND EXISTS(SELECT 1 FROM main.operations m WHERE m.record_id=o.record_id)"
        ),
        BatchKind::Purge { .. } => compatible.to_owned(),
    };
    let sql = format!("SELECT o.record_id,o.owner_id,o.conversation_id,
        CASE WHEN o.command_type='session.handoff' AND o.state='accepted' AND connect_attempt_steps_v1(o.record_id)>0
             THEN 1 ELSE o.worker_generation END,EXISTS(SELECT 1 FROM telephone_replacement_commits t WHERE t.operation_record_id=o.record_id) FROM private_execution_operations o WHERE {}{compatible}{}", kind.predicate(), suffix);
    let fourth = record
        .map(|value| rusqlite::types::Value::Text(value.to_owned()))
        .unwrap_or_else(|| i64::from(limit).into());
    let reference_time = match kind {
        BatchKind::Purge { cutoff } => cutoff,
        _ => crate::now(),
    };
    let mut st = c.prepare(&sql).map_err(|_| Error::storage())?;
    let runtime = store.runtime_epoch();
    let bindings = params![
        store.transition_runtime,
        reference_time,
        store.recover_foreign_runtime,
        fourth,
        runtime
    ];
    let result = st
        .query_map(
            if matches!(kind, BatchKind::Recover) {
                bindings
            } else {
                &bindings[..4]
            },
            |r| {
                Ok(ScopeRow {
                    id: r.get(0)?,
                    owner: r.get(1)?,
                    cid: r.get(2)?,
                    generation: r.get(3)?,
                    telephone_commit_attempt: r.get(4)?,
                })
            },
        )
        .map_err(|_| Error::storage())?
        .collect::<rusqlite::Result<Vec<_>>>()
        .map_err(|_| Error::storage())?;
    Ok(result)
}
fn prefix(
    c: &Connection,
    store: &Store,
    kind: BatchKind,
    limit: u32,
) -> Result<(Vec<String>, Vec<AuthorityScope>)> {
    let mut ids = vec![];
    let mut merged = BTreeSet::new();
    for row in select(c, store, kind, limit, None)? {
        let scopes = row.scopes()?;
        let extra = scopes.iter().filter(|s| !merged.contains(*s)).count();
        // At most 128 held files (admission + resource), independent of state size.
        if merged.len() + extra > 64 {
            break;
        }
        merged.extend(scopes);
        ids.push(row.id);
    }
    Ok((ids, merged.into_iter().collect()))
}
impl Store {
    pub(super) fn transition_batch_authority(
        &self,
        kind: BatchKind,
        limit: u32,
    ) -> Result<(Vec<String>, Arc<AuthorityGuardSet>)> {
        if limit == 0 || limit > 1000 {
            return Err(invalid());
        }
        let wait = AuthorityWait::new(crate::authority_fences::DEFAULT_WAIT);
        loop {
            let (_, scopes) = prefix(&*self.connection()?, self, kind, limit)?;
            let guard = self.acquire_authority(&scopes, &wait)?;
            let (ids, current) = prefix(&*self.connection()?, self, kind, limit)?;
            if self.authority_covers(&guard, &current) {
                return Ok((ids, guard));
            }
        }
    }
    /// Validate every selected current row before mutating any row. New eligible
    /// rows cannot slip into a transaction behind a previously admitted prefix.
    pub(super) fn transition_batch_rows(
        &self,
        c: &Connection,
        kind: BatchKind,
        ids: &[String],
        guard: &AuthorityGuardSet,
    ) -> Result<Vec<ScopeRow>> {
        let mut result = vec![];
        for id in ids {
            for row in select(c, self, kind, 1, Some(id))? {
                if !self.authority_covers(guard, &row.scopes()?) {
                    return Err(Error::new(
                        "authority-unavailable",
                        "Operation batch authority changed",
                    ));
                }
                result.push(row);
            }
        }
        Ok(result)
    }
}

pub(super) enum OperationAccess {
    Command,
    Snapshot,
    Opening(crate::Actor),
}

pub(super) fn opening_receipt(c: &Connection, row: &rows::Saved) -> Result<bool> {
    if row.tombstoned || !row.record.state.terminal() {
        return Ok(false);
    }
    let target = match row.record.command_type.as_str() {
        "create" => row.record.record_id.clone(),
        "operation.cancel" => {
            let Some((id, action)) = native_control::decision(c, &row.record.record_id)? else {
                return Ok(false);
            };
            if action != "cancel" {
                return Ok(false);
            }
            id
        }
        _ => return Ok(false),
    };
    Ok(
        crate::operations::application::get(c, &target)?.is_some_and(|original| {
            original.command == "create"
                && original.owner == row.owner
                && original.tenant == row.tenant
                && original.conversation == row.record.conversation_id
                && original.receipt.is_some()
        }),
    )
}
