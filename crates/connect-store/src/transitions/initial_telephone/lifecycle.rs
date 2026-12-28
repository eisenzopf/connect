use super::*;
use crate::transitions::private_execution::sip::{self, Action as PrivateAction};
/// One admitted signaling attempt for one immutable Core route and wire dialog.
/// Retransmissions still require a fresh current packet interval for this binding.
pub struct InitialTelephoneSignaling {
    attempt: Arc<InitialTelephoneAttempt>,
    core: String,
    call_id: String,
}
impl std::fmt::Debug for InitialTelephoneSignaling {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("InitialTelephoneSignaling(redacted)")
    }
}
impl InitialTelephoneSignaling {
    /// A called phone of this Store, without any SIP and without a row.
    #[cfg(test)]
    pub(crate) fn controlled(
        store: &Store,
        connection: &str,
        core: &str,
        source: InitialTelephoneSource,
    ) -> Self {
        let origin = InitialTelephoneOrigin {
            owner: Arc::downgrade(&store.require_runtime_owner().unwrap()),
            runtime: store.runtime_epoch().into(),
            credential: "controlled".into(),
            record: source.parent.record_id().into(),
            operation: "controlled-call".into(),
            connection: connection.into(),
            policy: InitialTelephonePolicy {
                endpoint_id: source.endpoint_id.clone(),
                endpoint_credential_id: "controlled-endpoint".into(),
                route_credential_id: "controlled-route".into(),
                route_reference: "controlled-trunk".into(),
                sip_authority: "127.0.0.1:5099".into(),
                timeout_seconds: 30,
                release_unanswered: false,
            },
            source,
            expires_at: crate::now() + 600,
            ring_limit: 30,
        };
        Self {
            attempt: Arc::new(InitialTelephoneAttempt {
                origin,
                attempt: "controlled-attempt".into(),
            }),
            core: core.into(),
            call_id: "controlled-call-id".into(),
        }
    }
    pub fn origin(&self) -> &InitialTelephoneOrigin {
        &self.attempt.origin
    }
    pub fn runtime_connection_id(&self) -> &str {
        &self.core
    }
    pub fn sip_call_id(&self) -> &str {
        &self.call_id
    }
}
/// Keep one consistent attempt, lease and dialog observation through admission.
/// Only the immutable original can authorize an allocation on this child.
pub(super) struct Allocation {
    root: Option<String>,
    started: bool,
    binding: Option<(String, String)>,
    submitted: bool,
}

pub(super) fn allocation(
    c: &Connection,
    store: &Store,
    origin: &InitialTelephoneOrigin,
    attempt: Option<&str>,
) -> Result<Allocation> {
    if let Some(call) = sip::call(c, &origin.record)? {
        let start = &call.start;
        if call.runtime != origin.runtime
            || call.connection != origin.connection
            || start.credential != origin.credential
            || start.operation != origin.operation
            || start.source != origin.source
            || start.policy != origin.policy
            || start.expires != origin.expires_at
            || start.expires <= crate::now()
            || call.cancelled
            || !matches!(
                call.state,
                OperationState::Accepted | OperationState::Preparing
            )
            || attempt.is_some_and(|id| {
                call.state != OperationState::Preparing
                    || call.attempt.as_deref() != Some(id)
                    || start.worker != store.transition_runtime.as_str()
            })
        {
            return Err(Error::forbidden());
        }
        return Ok(Allocation {
            root: Some(call.root),
            started: call.attempt.is_some() || call.state != OperationState::Accepted,
            binding: call.binding,
            submitted: call.submitted,
        });
    }

    let row = rows::unlisted(c, &origin.record)?;
    if !row.initial_telephone
        || row.record.cancel_requested
        || !matches!(
            row.record.state,
            OperationState::Accepted | OperationState::Preparing
        )
    {
        return Err(Error::forbidden());
    }
    let (started, owner, runtime, core, dialog, submitted): (
        bool, Option<String>, Option<String>, Option<String>, Option<String>, bool,
    ) = c.query_row(
        "SELECT allocation_started,attempt_id,attempt_runtime,runtime_connection_id,sip_call_id,signaling_started FROM issued_initial_telephone_operations WHERE operation_record_id=?1",
        [&origin.record],
        |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?)),
    ).map_err(|_| Error::storage())?;
    if attempt.is_some_and(|id| {
        !started
            || owner.as_deref() != Some(id)
            || runtime.as_deref() != Some(origin.runtime.as_str())
            || row.record.state != OperationState::Preparing
            || row.worker.as_deref() != Some(id)
            || row.runtime.as_deref() != Some(store.transition_runtime.as_str())
            || row.lease_until.is_none_or(|until| until <= crate::now())
    }) {
        return Err(Error::forbidden());
    }
    if core.is_some() != dialog.is_some() {
        return Err(Error::storage());
    }
    Ok(Allocation {
        root: None,
        started: started || row.record.state != OperationState::Accepted,
        binding: core.zip(dialog),
        submitted,
    })
}

impl InitialTelephoneOrigin {
    /// Release the Store unit before waiting. A changed generation gets one
    /// fresh check under the guard and cannot expand the admitted scopes.
    fn acquire(
        &self,
        store: &Store,
        attempt: Option<&str>,
        write: bool,
    ) -> Result<Arc<AuthorityGuardSet>> {
        let required = {
            let c = store.connection()?;
            let current = self.inspect(store, &c, attempt)?;
            private::allocation_scopes(self, current.required, write)?
        };
        store.acquire_authority(
            &required,
            &AuthorityWait::new(crate::authority_fences::DEFAULT_WAIT),
        )
    }

    fn admitted(
        &self,
        store: &Store,
        c: &Connection,
        held: &AuthorityGuardSet,
        attempt: Option<&str>,
        write: bool,
    ) -> Result<((Actor, Actor, i64), Allocation)> {
        let current = self.inspect(store, c, attempt)?;
        let required = private::allocation_scopes(self, current.required, write)?;
        if !store.authority_covers(held, &required) {
            return Err(Error::new(
                "authority-busy",
                "Authority changed during admission",
            ));
        }
        Ok((current.actors, current.allocation))
    }
}
impl Store {
    pub fn begin_initial_telephone_allocation(
        &self,
        origin: &InitialTelephoneOrigin,
    ) -> Result<Option<InitialTelephoneAttempt>> {
        let guard = origin.acquire(self, None, true)?;
        let mut c = self.connection_with_authority(&guard)?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        let (_, call) = origin.admitted(self, &tx, &guard, None, true)?;
        if call.started {
            tx.commit().map_err(|_| Error::storage())?;
            return Ok(None);
        }
        let attempt = format!("tattempt_{}", uuid::Uuid::new_v4().simple());
        if let Some(root) = call.root {
            sip::commit(self, tx, &root, PrivateAction::Allocate(attempt.clone()))?;
            return Ok(Some(InitialTelephoneAttempt {
                origin: origin.clone(),
                attempt,
            }));
        }
        let row = rows::unlisted(&tx, &origin.record)?;
        tx.execute("UPDATE initial_telephone_operations SET allocation_started=1,attempt_id=?2,attempt_runtime=?3 WHERE operation_record_id=?1",params![origin.record,attempt,self.runtime_epoch()]).map_err(|_|Error::storage())?;
        tx.execute("UPDATE operations SET lease_owner=?2,worker_runtime=?3,worker_generation=1,lease_expires_at=expires_at WHERE record_id=?1",params![origin.record,attempt,self.transition_runtime]).map_err(|_|Error::storage())?;
        rows::change(&tx, &row, OperationState::Preparing, None, self)?;
        tx.commit().map_err(|_| Error::storage())?;
        Ok(Some(InitialTelephoneAttempt {
            origin: origin.clone(),
            attempt,
        }))
    }
    /// Commit the actual dormant Core allocation and planned SIP Call-ID before
    /// any submission marker. Retrying metadata may only repeat the exact pair.
    pub fn record_initial_telephone_allocation(
        &self,
        attempt: &InitialTelephoneAttempt,
        core: &str,
        call_id: &str,
    ) -> Result<()> {
        id(core)?;
        if call_id.is_empty()
            || call_id.len() > 512
            || call_id.chars().any(|c| c.is_control() || c.is_whitespace())
        {
            return Err(invalid());
        }
        let guard = attempt.origin.acquire(self, Some(&attempt.attempt), true)?;
        let mut c = self.connection_with_authority(&guard)?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        let (_, call) = attempt
            .origin
            .admitted(self, &tx, &guard, Some(&attempt.attempt), true)?;
        if let Some(old) = call.binding {
            if old != (core.into(), call_id.into()) {
                return Err(conflict());
            }
        } else {
            if let Some(root) = call.root {
                return sip::commit(
                    self,
                    tx,
                    &root,
                    PrivateAction::Allocated(core.to_owned(), call_id.to_owned()),
                );
            }
            tx.execute("UPDATE initial_telephone_operations SET runtime_connection_id=?2,sip_call_id=?3 WHERE operation_record_id=?1 AND signaling_started=0",params![attempt.origin.record,core,call_id]).map_err(|_|Error::storage())?;
        }
        tx.commit().map_err(|_| Error::storage())
    }
    /// Persist uncertainty before the first INVITE can be polled. A replay never
    /// returns another signaling owner, including after a missing response.
    pub fn begin_initial_telephone_signaling(
        &self,
        attempt: Arc<InitialTelephoneAttempt>,
    ) -> Result<Option<InitialTelephoneSignaling>> {
        let guard = attempt.origin.acquire(self, Some(&attempt.attempt), true)?;
        let mut c = self.connection_with_authority(&guard)?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        let (_, call) = attempt
            .origin
            .admitted(self, &tx, &guard, Some(&attempt.attempt), true)?;
        if call.submitted {
            tx.commit().map_err(|_| Error::storage())?;
            return Ok(None);
        }
        let (core, call_id) = call.binding.ok_or_else(Error::forbidden)?;
        let effect = format!("teffect_{}", uuid::Uuid::new_v4().simple());
        if let Some(root) = call.root {
            sip::commit(self, tx, &root, PrivateAction::Signal(effect))?;
            return Ok(Some(InitialTelephoneSignaling {
                attempt,
                core,
                call_id,
            }));
        }
        crate::external_effects::begin(
            &tx,
            &crate::external_effects::Effect {
                id: &effect,
                operation_record_id: &attempt.origin.record,
                provider: "sip-initial",
                idempotency_key: &attempt.origin.record,
                provider_ref: Some(&call_id),
            },
        )?;
        tx.execute("UPDATE initial_telephone_operations SET signaling_started=1,effect_id=?2 WHERE operation_record_id=?1 AND signaling_started=0",params![attempt.origin.record,effect]).map_err(|_|Error::storage())?;
        super::super::effects::touch(&tx, &attempt.origin.record, self)?;
        self.commit_provider_release(
            tx,
            crate::runtime_membership::releases::Kind::Initial,
            &attempt.origin.record,
            Some((
                &attempt.origin.source.conversation_id,
                &attempt.origin.source.session_id,
            )),
            attempt.origin.expires_at,
        )?;
        Ok(Some(InitialTelephoneSignaling {
            attempt,
            core,
            call_id,
        }))
    }
    pub fn initial_telephone_allocation_read(
        &self,
        attempt: &InitialTelephoneAttempt,
    ) -> Result<InitialTelephoneRead> {
        self.initial_telephone_read(attempt, None)
    }
    pub fn initial_telephone_signaling_read(
        &self,
        signaling: &InitialTelephoneSignaling,
    ) -> Result<InitialTelephoneRead> {
        self.initial_telephone_read(
            &signaling.attempt,
            Some((&signaling.core, &signaling.call_id)),
        )
    }
    fn initial_telephone_read(
        &self,
        attempt: &InitialTelephoneAttempt,
        binding: Option<(&str, &str)>,
    ) -> Result<InitialTelephoneRead> {
        let guard = attempt
            .origin
            .acquire(self, Some(&attempt.attempt), false)?;
        let c = self.connection()?;
        let ((endpoint_actor, route_actor, expires_at), call) =
            attempt
                .origin
                .admitted(self, &c, &guard, Some(&attempt.attempt), false)?;
        match binding {
            Some((core, dialog))
                if call.submitted
                    && call
                        .binding
                        .as_ref()
                        .is_some_and(|(a, b)| a == core && b == dialog) => {}
            None if !call.submitted => {}
            _ => return Err(Error::forbidden()),
        }
        let conversation_revision =
            crate::membership::journal::room(&c, &attempt.origin.source.conversation_id)?.revision;
        Ok(InitialTelephoneRead {
            _guard: guard,
            conversation_revision,
            origin: attempt.origin.clone(),
            endpoint_actor,
            route_actor,
            expires_at,
            binding: binding.map(|(a, b)| (a.into(), b.into())),
        })
    }
}
pub(in crate::transitions) fn cancel(
    c: &Connection,
    row: &rows::Saved,
    store: &Store,
    decision: &str,
) -> Result<&'static str> {
    crate::operations::update_operation(
        c,
        crate::operations::Prior::cancelled(row.record.cancel_requested),
        "UPDATE operations SET cancel_requested=1 WHERE record_id=?1",
        [&row.record.record_id],
    )?;
    settle_abandoned(c, row, store, Some(decision))?;
    Ok(
        if rows::by_record(c, &row.record.record_id)?.record.state == OperationState::Unknown {
            "reconciliation_required"
        } else {
            "cancelled_before_commit"
        },
    )
}
fn settle_abandoned(
    c: &Connection,
    row: &rows::Saved,
    store: &Store,
    decision: Option<&str>,
) -> Result<()> {
    let (started,effect):(bool,Option<String>)=c.query_row("SELECT signaling_started,effect_id FROM issued_initial_telephone_operations WHERE operation_record_id=?1",[&row.record.record_id],|r|Ok((r.get(0)?,r.get(1)?))).map_err(|_|Error::storage())?;
    let next = if started {
        OperationState::Unknown
    } else if decision.is_some() {
        OperationState::Cancelled
    } else {
        OperationState::Failed
    };
    if started {
        if let Some(effect) = &effect {
            crate::external_effects::mark_unknown(c, effect)?;
        }
        c.execute("UPDATE connections SET state='unknown',revision=revision+1,readiness_json=NULL WHERE id=?1 AND state NOT IN ('retired','failed')",[&row.record.connection_id]).map_err(|_|Error::storage())?;
    } else {
        c.execute("UPDATE connections SET state='retired',generation=generation+1,revision=revision+1 WHERE id=?1 AND state='preparing'",[&row.record.connection_id]).map_err(|_|Error::storage())?;
    }
    if row.record.state == OperationState::Unknown
        && next == OperationState::Unknown
        && decision.is_some()
        && !row.record.cancel_requested
    {
        // The first cancel changed the request bit even though the signaling
        // attempt still needs reconciliation. Link its observation at append.
        effects::touch_linked(c, &row.record.record_id, store, crate::now(), decision)?;
    } else {
        rows::change_linked(c, row, next, None, store, decision)?;
    }
    super::super::workers::invalidate(c, &row.record.record_id)
}
pub(in crate::transitions) fn recover_one(
    c: &Connection,
    row: &rows::Saved,
    store: &Store,
) -> Result<bool> {
    if row.record.state.terminal() || row.record.state == OperationState::Unknown {
        return Ok(false);
    }
    let (started,runtime):(bool,Option<String>)=c.query_row("SELECT allocation_started,attempt_runtime FROM issued_initial_telephone_operations WHERE operation_record_id=?1",[&row.record.record_id],|r|Ok((r.get(0)?,r.get(1)?))).map_err(|_|Error::storage())?;
    let expired = row.record.expires_at.is_none_or(|v| v <= crate::now());
    let abandoned = started
        && (runtime.as_deref() != Some(store.runtime_epoch())
            || row.runtime.as_deref() != Some(store.transition_runtime.as_str())
            || row.lease_until.is_none_or(|v| v <= crate::now()));
    if expired || abandoned {
        settle_abandoned(c, row, store, None)?;
        return Ok(true);
    }
    Ok(false)
}
