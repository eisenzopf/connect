//! Exactly one native handoff attempt; captured results only authorize recording.
use super::*;
mod confirmation;
mod owned_journal;
use crate::runtime_membership::topology::attempts::{
    self, Binding as AttemptBinding, Step as AttemptStep,
};
mod retired_candidate;
mod unstarted;
use crate::{NativeHandoffRead, NativeHandoffSelection};
use std::sync::Weak;

/// Begin waits at most this long for current readers of its Writer scopes to
/// drain after it reserves admission. Busy beyond it returns before any DML.
const BEGIN_AUTHORITY_DRAIN: std::time::Duration = std::time::Duration::from_millis(10);
fn validate_observation(
    lease: &NativeHandoffLease,
    plan: &serde_json::Value,
    observed: &serde_json::Value,
) -> Result<()> {
    let revisions = plan["expected_receiver_revisions"]
        .as_object()
        .ok_or_else(invalid)?;
    let actual = observed["receiver_revisions"]
        .as_object()
        .ok_or_else(invalid)?;
    let h = &plan["handoff"];
    let role = &observed["participant_handoff"];
    let request = &lease.selection.origin.request;
    let TransitionIntent::Handoff {
        source_participant,
        target_participant,
        outgoing,
        ..
    } = &request.intent
    else {
        return Err(invalid());
    };
    let selected = lease.selection.snapshot();
    let selected = selected.as_array().ok_or_else(invalid)?;
    let source = selected
        .iter()
        .find(|s| s["runtime_connection_id"] == h["outgoing"])
        .ok_or_else(invalid)?;
    let target = selected
        .iter()
        .find(|s| s["runtime_connection_id"] == h["incoming"])
        .ok_or_else(invalid)?;
    let retired = if *outgoing == OutgoingDisposition::Leave {
        selected
            .iter()
            .filter(|s| s["participant_id"] == *source_participant)
            .map(|s| s["runtime_connection_id"].as_str().ok_or_else(invalid))
            .collect::<Result<std::collections::BTreeSet<_>>>()?
    } else {
        Default::default()
    };
    let declared = role["retired"].as_array().ok_or_else(invalid)?;
    let outgoing_role = if *outgoing == OutgoingDisposition::Observe {
        serde_json::json!("observer")
    } else {
        serde_json::Value::Null
    };
    if observed["operation_id"] != plan["operation_id"]
        || observed["audience_revision"].as_u64()
            != plan["audience_revision"]
                .as_u64()
                .and_then(|r| r.checked_add(1))
        || observed["restored"] != false
        || !observed["departed_connections"]
            .as_array()
            .is_some_and(Vec::is_empty)
        || !observed["participant_replacement"].is_null()
        || actual.len() != revisions.len()
        || revisions.iter().any(|(id, old)| {
            actual.get(id).and_then(|r| r.as_u64()) != old.as_u64().and_then(|r| r.checked_add(1))
        })
        || role["session"] != request.session_id
        || role["operation_id"] != lease.record_id()
        || role["correlation_id"] != lease.record_id()
        || role["revision"].as_u64()
            != h["participant_revision"]
                .as_u64()
                .and_then(|r| r.checked_add(1))
        || role["outgoing"] != *source_participant
        || role["incoming"] != *target_participant
        || role["outgoing_epoch"] != source["membership_epoch"]
        || role["incoming_epoch"] != target["membership_epoch"]
        || role["retained"] != h["retained"]
        || role["admitted"] != h["incoming"]
        || role["incoming_role"] != h["incoming_role"]
        || role["outgoing_role"] != outgoing_role
        || declared.len() != retired.len()
        || declared
            .iter()
            .map(|s| s.as_str().ok_or_else(invalid))
            .collect::<Result<std::collections::BTreeSet<_>>>()?
            != retired
    {
        return Err(conflict());
    }
    Ok(())
}

/// The one disposition used both to choose a read-only Get and to recover its
/// original receipt. A prepared effect is known unsent; a started effect is uncertain.
pub(super) fn recovery_started(
    c: &Connection,
    row: &rows::Saved,
    store: &Store,
) -> Result<Option<bool>> {
    if row.unsupported_handoff_model
        || row.record.state.terminal()
        || row.record.state == OperationState::Unknown
        || attempts::reporter::awaited(c, &row.record.record_id)?
    {
        return Ok(None);
    }
    let (started, runtime) =
        if let Some((binding, started, _)) = attempts::physical(c, &row.record.record_id)? {
            (started, binding.runtime.clone())
        } else {
            c.query_row(
                "SELECT started,runtime_epoch FROM native_handoffs WHERE operation_record_id=?1",
                [&row.record.record_id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .map_err(|_| Error::storage())?
        };
    let now = crate::now();
    let due = row.record.expires_at.is_none_or(|t| t <= now)
        || (store.recover_foreign_runtime && runtime != store.runtime_epoch())
        || (row.worker.is_some() && row.lease_until.is_none_or(|t| t <= now));
    Ok(due.then_some(started))
}
pub(super) fn recover_one(c: &Connection, row: &rows::Saved, store: &Store) -> Result<bool> {
    let Some(started) = recovery_started(c, row, store)? else {
        return Ok(false);
    };
    apply_recovery(c, row, store, started)?;
    Ok(true)
}

pub(super) fn apply_recovery(
    c: &Connection,
    row: &rows::Saved,
    store: &Store,
    started: bool,
) -> Result<()> {
    row.require_handoff_model()?;
    super::private_execution::require_standalone(c)?;
    if attempts::owns(c, &row.record.record_id)? {
        attempts::recovery_worker(c, &row.record.record_id)?;
    } else {
        c.execute("UPDATE operation_effects SET state=?2 WHERE operation_record_id=?1 AND state IN ('prepared','submitting')",params![row.record.record_id,if started{"unknown"}else{"cancelled"}]).map_err(|_|Error::storage())?;
    }
    crate::operations::update_operation(
        c,
        crate::operations::Prior::state(row.record.state),
        "UPDATE operations SET state=?2 WHERE record_id=?1",
        params![
            row.record.record_id,
            if started { "unknown" } else { "failed" }
        ],
    )?;
    touch(c, &row.record.record_id, store)?;
    workers::invalidate(c, &row.record.record_id)
}
pub struct NativeHandoffLease {
    session_owner: Option<crate::NativeSessionReservation>,
    // Original-bound scope names only. They grant no authority and hold no
    // readers. The final Writer must cover the fresh, complete Session scene.
    prepared_writer_scopes: Option<Arc<[crate::AuthorityScope]>>,
    selection: NativeHandoffSelection,
    attempt: String,
    effect: String,
    plan: String,
    selection_json: String,
    hash: String,
    expires_at: i64,
}
pub struct NativeHandoffAttempt {
    lease: NativeHandoffLease,
    reporter: Arc<attempts::reporter::Reporter>,
    original_until: i64,
}
/// Same-attempt read routing only; never an outcome or current authority.
#[derive(Clone)]
pub struct NativeHandoffAdmission {
    lease: Arc<NativeHandoffLease>,
    original_until: i64,
}
impl std::fmt::Debug for NativeHandoffAdmission {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("NativeHandoffAdmission(redacted)")
    }
}
pub struct NativeHandoffApplied {
    session_owner: Option<crate::NativeSessionReservation>,
    credential: String,
    owner: Weak<crate::InstallationOwnership>,
    runtime: String,
    record: String,
    attempt: String,
    effect: String,
    hash: String,
    observation: String,
    metadata: connect_protocol::native_audience::AudienceMetadata,
    _reporter: Arc<attempts::reporter::Reporter>,
}
impl std::fmt::Debug for NativeHandoffLease {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("NativeHandoffLease(redacted)")
    }
}
impl std::fmt::Debug for NativeHandoffAttempt {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("NativeHandoffAttempt(redacted)")
    }
}
impl std::fmt::Debug for NativeHandoffApplied {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("NativeHandoffApplied(redacted)")
    }
}
impl NativeHandoffApplied {
    /// Routing metadata of this actual Rust-owner cut, bound to the settled receipt.
    pub fn published_handoff_members(&self) -> Option<[(&str, u64); 3]> {
        self.session_owner
            .as_ref()?
            .owner()
            .published_handoff_members()
    }

    pub fn attempt_binding(&self) -> (&str, &str, &str) {
        (&self.record, &self.attempt, &self.effect)
    }

    pub fn record_id(&self) -> &str {
        &self.record
    }
}
impl NativeHandoffLease {
    /// The immutable request and tenant bound at admission. It carries no
    /// current media authority. The final grant must still cover this plan.
    pub fn publication_origin(&self) -> &NativeHandoffOrigin {
        &self.selection.origin
    }

    pub fn session_owner_reservation(&self) -> Option<&crate::NativeSessionReservation> {
        self.session_owner.as_ref()
    }

    pub fn has_prepared_writer_scopes(&self) -> bool {
        self.prepared_writer_scopes.is_some()
    }

    fn preparation_copy(&self) -> Self {
        Self {
            session_owner: self.session_owner.clone(),
            prepared_writer_scopes: self.prepared_writer_scopes.clone(),
            selection: self.selection.clone(),
            attempt: self.attempt.clone(),
            effect: self.effect.clone(),
            plan: self.plan.clone(),
            selection_json: self.selection_json.clone(),
            hash: self.hash.clone(),
            expires_at: self.expires_at,
        }
    }
    pub fn attempt_binding(&self) -> (&str, &str, &str) {
        (self.record_id(), &self.attempt, &self.effect)
    }

    pub fn expires_at(&self) -> i64 {
        self.expires_at
    }
    pub fn record_id(&self) -> &str {
        self.selection.origin.record_id()
    }
    pub fn plan(&self) -> Result<serde_json::Value> {
        serde_json::from_str(&self.plan).map_err(|_| Error::storage())
    }
}
impl NativeHandoffAdmission {
    pub(crate) fn session_owner_reservation(&self) -> Option<&crate::NativeSessionReservation> {
        self.lease.session_owner_reservation()
    }

    pub(crate) fn has_prepared_writer_scopes(&self) -> bool {
        self.lease.has_prepared_writer_scopes()
    }

    pub(crate) fn require_unpublished(&self, store: &Store, c: &Connection) -> Result<()> {
        let lease = &self.lease;
        let row = bound(c, store, lease)?;
        let exact: bool = if let Some((b, started, observed)) =
            attempts::physical(c, lease.record_id())?
        {
            started
                && observed.is_none()
                && b.worker == store.transition_runtime
                && !row.record.cancel_requested
                && row.record.expires_at.is_some_and(|t| t > crate::now())
        } else {
            c.query_row(
                "SELECT EXISTS(SELECT 1 FROM issued_native_handoffs n JOIN handoff_effects e ON e.id=n.effect_id AND e.operation_record_id=n.operation_record_id JOIN handoff_operations o ON o.record_id=n.operation_record_id WHERE n.operation_record_id=?1 AND n.attempt_id=?2 AND n.effect_id=?3 AND n.runtime_epoch=?4 AND n.plan_digest=?5 AND n.started=1 AND n.applied_json IS NULL AND e.provider='native-handoff' AND e.correlation_key=n.operation_record_id AND e.idempotency_mode='none' AND e.state='submitting' AND e.observation_json IS NULL AND e.provider_ref IS NULL AND e.attempt=1 AND e.submission_generation=1 AND n.worker_runtime=?6 AND o.cancel_requested=0 AND o.expires_at>?7)",
                params![lease.record_id(),lease.attempt,lease.effect,lease.selection.origin.runtime,lease.hash,store.transition_runtime,crate::now()],|row|row.get(0)
            ).map_err(|_|Error::storage())?
        };
        if !exact
            || row.record.state != OperationState::Preparing
            || crate::now() >= self.expires_at()
        {
            return Err(Error::forbidden());
        }
        Ok(())
    }

    pub(crate) fn owner_installed_seal(
        &self,
        store: &Store,
    ) -> Result<crate::peer_authority::NativeInstalledHandoffSeal> {
        let reservation = self
            .session_owner_reservation()
            .ok_or_else(Error::forbidden)?;
        if !reservation.current()
            || crate::now() >= self.expires_at()
            || !self.lease.selection.origin.owner_current(store)?
        {
            return Err(Error::forbidden());
        }
        self.capture_installed_seal(store)
    }

    pub(crate) fn installed_seal(
        &self,
        store: &Store,
        c: &Connection,
    ) -> Result<crate::peer_authority::NativeInstalledHandoffSeal> {
        self.require_unpublished(store, c)?;
        self.capture_installed_seal(store)
    }
    fn capture_installed_seal(
        &self,
        store: &Store,
    ) -> Result<crate::peer_authority::NativeInstalledHandoffSeal> {
        crate::peer_authority::NativeInstalledHandoffSeal::capture(
            store,
            self.record_id(),
            &self.lease.attempt,
            &self.lease.effect,
            &self.lease.hash,
            &self.lease.plan,
            &self.lease.selection_json,
            self.lease.selection.origin.request().clone(),
        )
    }

    pub fn expires_at(&self) -> i64 {
        self.lease.expires_at.min(self.original_until)
    }
    pub fn record_id(&self) -> &str {
        self.lease.record_id()
    }
}
impl NativeHandoffAttempt {
    pub fn attempt_binding(&self) -> (&str, &str, &str) {
        self.lease.attempt_binding()
    }

    pub fn admission(&self) -> NativeHandoffAdmission {
        let lease = &self.lease;
        NativeHandoffAdmission {
            original_until: self.original_until,
            lease: Arc::new(lease.preparation_copy()),
        }
    }

    pub fn expires_at(&self) -> i64 {
        self.lease.expires_at.min(self.original_until)
    }
    pub fn record_id(&self) -> &str {
        self.lease.record_id()
    }
    pub fn plan(&self) -> Result<serde_json::Value> {
        self.lease.plan()
    }
    /// Trusted runtime boundary after the actual managed Core handoff returned
    /// its paired media/role observation. This method cannot mint readiness.
    pub fn applied(
        self,
        observation: serde_json::Value,
        metadata: connect_protocol::native_audience::AudienceMetadata,
    ) -> Result<NativeHandoffApplied> {
        let plan = self.lease.plan()?;
        validate_observation(&self.lease, &plan, &observation)?;
        connect_protocol::native_audience::validate(
            &metadata,
            observation["receiver_revisions"]
                .as_object()
                .ok_or_else(invalid)?,
        )?;
        let encoded = crate::provisioning::canonical_json(&observation)?;
        if encoded.len() > 32768 {
            return Err(invalid());
        }
        let origin = &self.lease.selection.origin;
        if self
            .lease
            .session_owner
            .as_ref()
            .is_some_and(|r| !r.was_published())
        {
            return Err(Error::forbidden());
        }
        Ok(NativeHandoffApplied {
            session_owner: self.lease.session_owner,
            owner: origin.owner.clone(),
            runtime: origin.runtime.clone(),
            record: origin.record.clone(),
            attempt: self.lease.attempt,
            effect: self.lease.effect,
            credential: origin.credential.clone(),
            hash: self.lease.hash,
            observation: encoded,
            metadata,
            _reporter: self.reporter,
        })
    }
}

impl Store {
    /// Why a switch that happened leaves the conversation's own roles alone.
    /// It is the admission check again, for the person who asked.
    fn keeps_conversation_roles(
        &self,
        c: &Connection,
        issuer: &str,
        credential: &str,
        request: &TransitionRequest,
        incoming_role: &str,
    ) -> Result<Option<&'static str>> {
        let TransitionIntent::Handoff {
            source_participant,
            target_participant,
            expected_conversation_revision,
            ..
        } = &request.intent
        else {
            return Err(invalid());
        };
        let cid = &request.conversation_id;
        let revision = crate::membership::provisioned_revision(c, cid)?;
        if Some(revision) != *expected_conversation_revision {
            return Ok(Some("conversation-changed"));
        }
        // The credential may have been renewed or ended since. Then only the
        // requester's own place in the conversation can let them manage it.
        let actor = match actor_from_connection(c, credential) {
            Ok(actor) if actor.identity_id == issuer => actor,
            Ok(_) => return Err(Error::forbidden()),
            Err(error) if error.code == "unauthorized" => Actor {
                credential_id: credential.into(),
                identity_id: issuer.into(),
                scope: crate::Scope {
                    operations: vec![],
                    recipients: vec![],
                },
                expires_at: 0,
            },
            Err(error) => return Err(error),
        };
        match crate::membership::require_handoff_roles(
            c,
            &actor,
            cid,
            source_participant,
            (target_participant, incoming_role),
        ) {
            Ok(()) => Ok(None),
            Err(error) if error.code == "forbidden" => Ok(Some("requester-not-manager")),
            Err(error) => Err(error),
        }
    }

    /// Project a captured local Core role commit once. No credential, native
    /// reader or execution attempt is recovered here. Newer topology/epochs
    /// remain untouched; the known applied observation remains available.
    pub fn complete_native_handoff(
        &self,
        receipt: &NativeHandoffApplied,
    ) -> Result<Option<OperationRecord>> {
        let owner = self.require_runtime_owner()?;
        if receipt.runtime != self.runtime_epoch()
            || !owner.current()
            || !receipt
                .owner
                .upgrade()
                .is_some_and(|o| Arc::ptr_eq(&o, &owner))
        {
            return Err(Error::forbidden());
        }
        let held = self.stable_authority(
            &crate::AuthorityWait::new(crate::authority_fences::DEFAULT_WAIT).on_unlock(),
            || {
                let c = self.connection()?;
                let row = rows::by_record(&c, &receipt.record)?;
                let mut scopes = admission::row_scopes(&row)?;
                if row.record.state != OperationState::Completed {
                    scopes.extend(crate::authority_admission::conversation_scopes(
                        &c,
                        row.record
                            .conversation_id
                            .as_deref()
                            .ok_or_else(Error::storage)?,
                        crate::AuthorityMode::Write,
                    )?);
                }
                crate::AuthorityScope::merged(&scopes)
            },
        )?;
        let mut c = self.connection_with_authority(&held)?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        let tx = connect_durable::MovementTransaction::new(tx);
        let row = rows::by_record(&tx, &receipt.record)?;
        admission::require_row(self, &held, &row)?;
        let saved: Option<(String, String)> = if let Some((b, started, observed)) =
            attempts::physical(&tx, &receipt.record)?
        {
            (b.attempt == receipt.attempt
                && b.effect == receipt.effect
                && b.hash == receipt.hash
                && b.runtime == receipt.runtime
                && started
                && observed.as_ref() == Some(&receipt.observation))
            .then(|| (b.plan.clone(), b.selection.clone()))
        } else {
            super::private_execution::require_standalone(&tx)?;
            tx.query_row("SELECT n.plan_json,n.selection_json FROM issued_native_handoffs n JOIN handoff_effects e ON e.id=n.effect_id AND e.operation_record_id=n.operation_record_id AND e.state='confirmed' WHERE n.operation_record_id=?1 AND n.attempt_id=?2 AND n.effect_id=?3 AND n.plan_digest=?4 AND n.runtime_epoch=?5 AND n.started=1 AND n.applied_json=?6",params![receipt.record,receipt.attempt,receipt.effect,receipt.hash,receipt.runtime,receipt.observation],|r|Ok((r.get(0)?,r.get(1)?))).optional().map_err(|_|Error::storage())?
        };
        let (plan, selected) = saved.ok_or_else(Error::forbidden)?;
        if row.tombstoned {
            return Err(Error::new("gone", "Operation progress has expired"));
        }
        if row.record.state == OperationState::Completed {
            return Ok(Some(row.record));
        }
        // A finished `unknown` takes no later result.
        if row.record.state == OperationState::Unknown {
            return Ok(None);
        }
        row.require_handoff_model()?;
        if row.record.state != OperationState::Preparing {
            return Err(conflict());
        }
        let request = rows::request(&row)?;
        let TransitionIntent::Handoff {
            source_participant,
            target_participant,
            outgoing,
            role_scope,
            expected_conversation_revision,
            retained_connid,
            candidate_connid,
            ..
        } = &request.intent
        else {
            return Err(invalid());
        };
        let plan: serde_json::Value = serde_json::from_str(&plan).map_err(|_| Error::storage())?;
        let selected: serde_json::Value =
            serde_json::from_str(&selected).map_err(|_| Error::storage())?;
        let observed: serde_json::Value =
            serde_json::from_str(&receipt.observation).map_err(|_| Error::storage())?;
        let role = &observed["participant_handoff"];
        let owned_publication = receipt.session_owner.as_ref().map(|r| r.was_published());
        let (admitted, retired) = if let Some(published) = owned_publication {
            // The owned cut was published in Rust and that fact cannot be
            // revoked retroactively. Project its exact role observation; the
            // row counts and expected revision below detect a diverged mirror.
            if !published
                || *role_scope != RoleScope::Session
                || *outgoing != OutgoingDisposition::Observe
            {
                return Err(Error::forbidden());
            }
            let incoming = selected
                .as_array()
                .ok_or_else(Error::storage)?
                .iter()
                .find(|slot| slot["runtime_connection_id"] == role["admitted"])
                .and_then(|slot| slot["connection_id"].as_str())
                .ok_or_else(Error::storage)?;
            (incoming.to_owned(), Vec::new())
        } else {
            // The switch happened with the people it was admitted with. Who
            // belongs to the conversation today can't undo it: a later change
            // applies on top of this record, which gives nobody a right.
            let mut people = [("", 0); 2];
            for (slot, (pid, epoch)) in people.iter_mut().zip([
                (source_participant, &role["outgoing_epoch"]),
                (target_participant, &role["incoming_epoch"]),
            ]) {
                *slot = (pid.as_str(), epoch.as_u64().ok_or_else(Error::storage)?);
            }
            if crate::runtime_membership::adapters::switched(
                &tx,
                &request.conversation_id,
                &request.session_id,
                people,
            )? != Some(request.expected_revision)
            {
                return Ok(None);
            }
            let basis = native_control::admission(&tx, &receipt.record)?;
            if basis.is_none() && attempts::installed(&tx) {
                return Ok(None);
            }
            if basis.is_none() && !tx.query_row("SELECT NOT EXISTS(SELECT 1 FROM operation_members m LEFT JOIN connect_current_participants_v161 p ON p.participant_id=m.participant_id AND p.identity_id=m.identity_id AND p.membership_epoch=m.membership_epoch AND p.active=1 WHERE m.operation_record_id=?1 AND p.participant_id IS NULL)",params![receipt.record],|r|r.get::<_,bool>(0)).map_err(|_|Error::storage())? {
                return Ok(None);
            }
            let mut admitted = None;
            let mut retired = Vec::new();
            for source in selected.as_array().ok_or_else(Error::storage)? {
                let affected = source["participant_id"] == *source_participant
                    || source["runtime_connection_id"] == plan["handoff"]["incoming"]
                    || source["connection_id"] == *retained_connid;
                if !affected {
                    continue;
                }
                let id = source["connection_id"]
                    .as_str()
                    .ok_or_else(Error::storage)?;
                let leaving = source["participant_id"] == *source_participant
                    && *outgoing == OutgoingDisposition::Leave;
                let confirmed = if let Some(basis) = &basis {
                    native_command::confirms_handoff_leg(
                        &tx,
                        basis,
                        &request,
                        &receipt.runtime,
                        source,
                        leaving,
                    )?
                } else {
                    confirmation::standalone_leg(&tx, &receipt.runtime, source, id, leaving)?
                };
                if !confirmed {
                    return Ok(None);
                }
                if source["runtime_connection_id"] == plan["handoff"]["incoming"] {
                    admitted = Some(id.to_owned());
                }
                if leaving {
                    retired.push(id.to_owned());
                }
            }
            (admitted.ok_or_else(Error::storage)?, retired)
        };
        if candidate_connid.as_ref().is_some_and(|id| id != &admitted) {
            return Err(conflict());
        }
        let incoming_role = role["incoming_role"].as_str().ok_or_else(Error::storage)?;
        // Decided once, here. A restart reads the decision from the record.
        let kept_roles = if *role_scope == RoleScope::Conversation {
            self.keeps_conversation_roles(
                &tx,
                &row.owner,
                &receipt.credential,
                &request,
                incoming_role,
            )?
        } else {
            None
        };
        let conversation_revision =
            if *role_scope == RoleScope::Conversation && kept_roles.is_none() {
                Some(
                    expected_conversation_revision
                        .and_then(|v| v.checked_add(1))
                        .filter(|v| *v < 9_007_199_254_740_991)
                        .ok_or_else(conflict)?,
                )
            } else {
                None
            };
        let handoff = crate::ConfirmedHandoff {
            retirements: selected
                .as_array()
                .ok_or_else(Error::storage)?
                .iter()
                .filter(|source| {
                    *outgoing == OutgoingDisposition::Leave
                        && source["participant_id"] == *source_participant
                })
                .map(|source| {
                    Ok((
                        source["connection_id"]
                            .as_str()
                            .ok_or_else(Error::storage)?
                            .to_owned(),
                        source["generation"].as_u64().ok_or_else(Error::storage)?,
                    ))
                })
                .collect::<Result<Vec<_>>>()?,
            conversation_revision,
            incoming: target_participant.clone(),
            epoch: role["incoming_epoch"].as_u64().ok_or_else(Error::storage)?,
            role: incoming_role.into(),
            outgoing: source_participant.clone(),
            prior_epoch: role["outgoing_epoch"].as_u64().ok_or_else(Error::storage)?,
            leave: *outgoing == OutgoingDisposition::Leave,
        };
        let revision = request
            .expected_revision
            .checked_add(1)
            .filter(|r| *r < 9_007_199_254_740_991)
            .ok_or_else(conflict)?;
        let mut result = serde_json::json!({"retained_connection_ids":[retained_connid],"admitted_connection_ids":[admitted],"retired_connection_ids":retired,"session_revision":revision,"conversation_revision":conversation_revision,"native_handoff":{"participant_revision":role["revision"],"role_scope":role_scope,"outgoing":outgoing,"source_participant":source_participant,"target_participant":target_participant,"cleanup":if *outgoing==OutgoingDisposition::Leave{"pending"}else{"not_requested"}}});
        if let Some(reason) = kept_roles {
            result["conversation_roles"] = "not_applied".into();
            result["conversation_roles_reason"] = reason.into();
        }
        let pending = self.stage_confirmed_topology(
            &tx,
            &row.record,
            &row.owner,
            request.expected_revision,
            Some(handoff),
            Some((&row.digest, result)),
        )?;
        let result = pending.result(row.record, &row.owner, &row.digest)?;
        pending.commit(tx, || {})?;
        Ok(Some(result))
    }
}
#[cfg(test)]
impl Store {
    /// Whether completing would accept this connection of the recorded switch,
    /// with a change to what the switch captured of it.
    pub(crate) fn handoff_leg_for_test(
        &self,
        receipt: &NativeHandoffApplied,
        connection: &str,
        change: impl FnOnce(&mut serde_json::Value),
    ) -> Result<bool> {
        let c = self.connection()?;
        let request = rows::request(&rows::by_record(&c, &receipt.record)?)?;
        let basis = native_control::admission(&c, &receipt.record)?.ok_or_else(Error::storage)?;
        let (binding, _, _) =
            attempts::physical(&c, &receipt.record)?.ok_or_else(Error::storage)?;
        let mut selected: Vec<serde_json::Value> =
            serde_json::from_str(&binding.selection).map_err(|_| Error::storage())?;
        let leg = selected
            .iter_mut()
            .find(|leg| leg["connection_id"] == connection)
            .ok_or_else(Error::storage)?;
        change(leg);
        native_command::confirms_handoff_leg(&c, &basis, &request, &receipt.runtime, leg, false)
    }
}
fn bound(c: &Connection, store: &Store, lease: &NativeHandoffLease) -> Result<rows::Saved> {
    let origin = &lease.selection.origin;
    if let Some(reservation) = lease.session_owner_reservation() {
        if !reservation.current() || !origin.owner_current(store)? {
            return Err(Error::forbidden());
        }
    } else {
        origin.require(store, c)?;
    }
    let matches: bool = if let Some((b, _, _)) = attempts::physical(c, &origin.record)? {
        b.attempt == lease.attempt
            && b.runtime == origin.runtime
            && b.credential == origin.credential
            && b.effect == lease.effect
            && b.plan == lease.plan
            && b.selection == lease.selection_json
            && b.hash == lease.hash
            && b.until == lease.expires_at
    } else {
        c.query_row("SELECT EXISTS(SELECT 1 FROM issued_native_handoffs n JOIN handoff_operations o ON o.record_id=n.operation_record_id JOIN handoff_effects e ON e.id=n.effect_id AND e.operation_record_id=o.record_id WHERE n.operation_record_id=?1 AND n.attempt_id=?2 AND n.runtime_epoch=?3 AND n.credential_id=?4 AND n.effect_id=?5 AND n.plan_json=?6 AND n.selection_json=?7 AND n.plan_digest=?8 AND n.lease_owner=?2 AND n.lease_expires_at=?9)",params![origin.record,lease.attempt,origin.runtime,origin.credential,lease.effect,lease.plan,lease.selection_json,lease.hash,lease.expires_at],|r|r.get(0)).map_err(|_|Error::storage())?
    };
    if !matches || crate::now() >= lease.expires_at {
        return Err(Error::forbidden());
    }
    let row = rows::by_record(c, &origin.record)?;
    row.require_handoff_model()?;
    Ok(row)
}
pub(super) fn event(c: &Connection, record: &str, store: &Store) -> Result<()> {
    event_in(c, record, store, true)
}
/// The same, for a transaction that already reserved journal capacity for
/// this event together with its others.
pub(super) fn event_reserved(c: &Connection, record: &str, store: &Store) -> Result<()> {
    event_in(c, record, store, false)
}
fn event_in(c: &Connection, record: &str, store: &Store, check: bool) -> Result<()> {
    // This internal append needs the current row and its original recipient
    // binding. Public recovery renders effects and event history separately.
    let (owner, conversation, session, operation, state, revision, reconcile, participant, epoch) =
        c.prepare_cached(
            "SELECT o.owner_id,o.conversation_id,o.session_id,o.operation_id,o.state,o.revision+connect_attempt_steps_v1(o.record_id),
                    (o.state!='preparing' OR o.cancel_requested) AND EXISTS
                    (SELECT 1 FROM native_replacements n WHERE n.operation_record_id=o.record_id),
                    m.participant_id,m.membership_epoch
             FROM operations o JOIN operation_members m
               ON m.operation_record_id=o.record_id AND m.identity_id=o.owner_id
             WHERE o.record_id=?1",
        )
        .and_then(|mut query| {
            query.query_row([record], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, Option<String>>(1)?,
                    r.get::<_, Option<String>>(2)?,
                    r.get::<_, String>(3)?,
                    r.get::<_, String>(4)?,
                    r.get::<_, u64>(5)?,
                    r.get::<_, bool>(6)?,
                    r.get::<_, String>(7)?,
                    r.get::<_, u64>(8)?,
                ))
            })
        })
        .map_err(|_| Error::storage())?;
    attempts::recovery_notice(c, store, record, revision, &state)?;
    if reconcile {
        if let (Some(cid), Some(sid)) = (&conversation, &session) {
            crate::session_participant_lifecycle::reconcile(c, store, cid, sid, None)?;
        }
    }

    if check && !crate::conversations::capacity(c, 1, 0, store)? {
        return Err(Error::new(
            "capacity-exceeded",
            "Durable operation journal capacity exceeded",
        ));
    }
    let data = serde_json::json!({"source_kind":"session","source_id":session,"operation_id":operation,"state":state});
    crate::journal_append::append(
        c,
        crate::journal_append::JournalRow {
            operation_record_id: Some(record),
            resource_revision: Some(revision),
            data_json: Some(data.to_string()),
            recipient_participant_id: Some(&participant),
            recipient_epoch: Some(epoch),
            ..crate::journal_append::JournalRow::new(
                uuid::Uuid::new_v4().to_string(),
                &owner,
                conversation.as_deref().ok_or_else(Error::storage)?,
                "operation_updated",
            )
        },
    )
}
pub(super) fn touch(c: &Connection, record: &str, store: &Store) -> Result<()> {
    touch_at(c, record, store, crate::now())
}
pub(super) fn touch_at(
    c: &Connection,
    record: &str,
    store: &Store,
    recorded_at: i64,
) -> Result<()> {
    let changed=c.execute("UPDATE operations SET revision=revision+1,updated_at=?2 WHERE record_id=?1 AND revision<9007199254740990",params![record,recorded_at]).map_err(|_|Error::storage())?;
    if changed != 1 {
        return Err(conflict());
    }
    event(c, record, store)
}
impl Store {
    /// Drop planning readers before acquiring metadata writer authority. Plan
    /// and selected incarnations are durable before any execution permit exists.
    pub fn prepare_native_handoff(
        &self,
        read: NativeHandoffRead,
        plan: serde_json::Value,
    ) -> Result<Option<NativeHandoffLease>> {
        let retain_writer_scopes = read.supports_prepared_sql_handoff();
        self.prepare_native_handoff_in(read, plan, retain_writer_scopes)
    }

    /// Keep the former SQLite plan available for a matched test control.
    #[cfg(any(test, feature = "test-support"))]
    pub fn prepare_native_handoff_unoptimized_for_test(
        &self,
        read: NativeHandoffRead,
        plan: serde_json::Value,
    ) -> Result<Option<NativeHandoffLease>> {
        self.prepare_native_handoff_in(read, plan, false)
    }

    fn prepare_native_handoff_in(
        &self,
        read: NativeHandoffRead,
        plan: serde_json::Value,
        retain_writer_scopes: bool,
    ) -> Result<Option<NativeHandoffLease>> {
        let mut scope_hint = retain_writer_scopes
            .then(|| read.reservation_scope_hint())
            .transpose()?;
        let selection = read.into_selection()?;
        if selection.origin.session_incarnation.is_some() {
            return Err(Error::new(
                "conflict",
                "Session-owned handoff requires its original owner",
            ));
        }
        if let Some(scopes) = &mut scope_hint {
            // Only these current Conversation members and the caller need write
            // mode. Other physical-route dependencies retain their read mode.
            let c = self.connection()?;
            scopes.extend(crate::authority_admission::conversation_scopes(
                &c,
                &selection.origin.request().conversation_id,
                crate::AuthorityMode::Write,
            )?);
            *scopes = crate::AuthorityScope::merged(scopes)?;
        } else {
            let c = self.connection()?;
            selection.validate_plan(self, &c, &plan)?;
        }
        let (hash, encoded) = digest(&plan)?;
        let selected = crate::provisioning::canonical_json(&selection.snapshot())?;
        if encoded.len() > 32768 || selected.len() > 32768 {
            return Err(invalid());
        }
        let wait = crate::AuthorityWait::new(crate::authority_fences::DEFAULT_WAIT).on_unlock();
        loop {
            wait.check()?;
            let held = match &scope_hint {
                Some(scopes) => self.acquire_authority(scopes, &wait)?,
                None => self.stable_authority(&wait, || {
                    let c = self.connection()?;
                    selection.scopes(self, &c, true)
                })?,
            };
            let mut c = self.connection_with_authority(&held)?;
            let tx = c
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(|_| Error::storage())?;
            let scopes = if scope_hint.is_some() {
                selection.validate_reservation_scene(self, &tx, &plan)?
            } else {
                selection.scopes(self, &tx, true)?
            };
            if !self.authority_covers(&held, &scopes) {
                if scope_hint.is_none() {
                    return Err(Error::forbidden());
                }
                // A different footprint appeared after the planning read. Drop
                // both transaction and guards before any wait for the new set.
                scope_hint = Some(scopes);
                continue;
            }
            let mut pending = None;
            let Some((attempt, effect, expires_at)) = self.record_native_handoff_reservation(
                &tx,
                &selection.origin,
                &encoded,
                &selected,
                &hash,
                &mut pending,
            )?
            else {
                return Ok(None);
            };
            let approve = || {
                if selection.origin.movement.current() {
                    Ok(())
                } else {
                    Err(Error::forbidden())
                }
            };
            if let Some(p) = pending {
                p.commit(self, tx, approve)?;
            } else {
                approve()?;
                tx.commit().map_err(|_| Error::storage())?;
            }
            return Ok(Some(NativeHandoffLease {
                session_owner: None,
                prepared_writer_scopes: retain_writer_scopes.then(|| Arc::from(scopes)),
                selection,
                attempt,
                effect,
                plan: encoded,
                selection_json: selected,
                hash,
                expires_at,
            }));
        }
    }

    fn record_native_handoff_reservation(
        &self,
        tx: &rusqlite::Transaction<'_>,
        origin: &NativeHandoffOrigin,
        encoded: &str,
        selected: &str,
        hash: &str,
        pending: &mut Option<attempts::Pending>,
    ) -> Result<Option<(String, String, i64)>> {
        let existing = if native_control::admission(tx, &origin.record)?.is_some() {
            let row = rows::unlisted(tx, &origin.record)?;
            attempts::physical(tx, &origin.record)?.map(|(b, started, _)| {
                (
                    b.attempt.clone(),
                    b.effect.clone(),
                    b.plan.clone(),
                    b.selection.clone(),
                    b.hash.clone(),
                    started,
                    b.runtime.clone(),
                    b.credential.clone(),
                    b.until,
                    row.record.state == OperationState::Preparing && !row.record.cancel_requested,
                )
            })
        } else {
            tx.prepare_cached(
                "SELECT n.attempt_id,n.effect_id,n.plan_json,n.selection_json,n.plan_digest,
                    n.started,n.runtime_epoch,n.credential_id,n.lease_expires_at,n.operation_state='preparing'
             FROM issued_native_handoffs n JOIN handoff_operations o ON o.record_id=n.operation_record_id
             WHERE n.operation_record_id=?1 AND n.attempt_id IS NOT NULL",
            )
            .map_err(|_| Error::storage())?
            .query_row([&origin.record], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, String>(3)?,
                    r.get::<_, String>(4)?,
                    r.get::<_, bool>(5)?,
                    r.get::<_, String>(6)?,
                    r.get::<_, String>(7)?,
                    r.get::<_, i64>(8)?,
                    r.get::<_, bool>(9)?,
                ))
            })
            .optional()
            .map_err(|_| Error::storage())?
        };
        if let Some((
            attempt,
            effect,
            old_plan,
            old_selection,
            old_hash,
            started,
            runtime,
            credential,
            expires,
            preparing,
        )) = existing
        {
            if old_plan != encoded
                || old_selection != selected
                || old_hash != hash
                || credential != origin.credential
            {
                return Err(conflict());
            }
            if runtime != self.runtime_epoch() || started || !preparing || expires <= crate::now() {
                return Ok(None);
            }
            // A caller can hold an origin from before a concurrent reserve.
            // Match its generation again against the actual reserved effect.
            if origin.attempt_id(&effect)? != attempt {
                return Err(Error::forbidden());
            }
            return Ok(Some((attempt, effect, expires)));
        }
        let effect = format!("nhe_{}", uuid::Uuid::new_v4());
        let attempt = origin.attempt_id(&effect)?;
        let expires = (crate::now() + 60).min(origin.request.expires_at);
        if attempts::installed(tx) {
            *pending = Some(attempts::stage(
                self,
                tx,
                &origin.record,
                &attempt,
                &effect,
                AttemptStep::Reserve(AttemptBinding {
                    credential: origin.credential.clone(),
                    runtime: origin.runtime.clone(),
                    worker: self.transition_runtime.clone(),
                    until: expires,
                    attempt: attempt.clone(),
                    effect: effect.clone(),
                    plan: encoded.into(),
                    selection: selected.into(),
                    hash: hash.into(),
                }),
            )?);
            return Ok(Some((attempt, effect, expires)));
        }
        let reserved = crate::operations::update_operation(
            &tx,
            crate::operations::Prior::state(OperationState::Accepted),
            "UPDATE operations SET state='preparing',lease_owner=?2,lease_expires_at=?3,
             worker_generation=worker_generation+1,worker_runtime=?4,worker_cleanup=0
             WHERE record_id=?1 AND state='accepted' AND worker_generation<9007199254740990
             AND NOT EXISTS(SELECT 1 FROM operation_effects WHERE operation_record_id=?1)",
            params![origin.record, attempt, expires, self.transition_runtime],
        )?;
        if reserved != 1 {
            return Err(conflict());
        }
        tx.execute("INSERT INTO operation_effects(id,operation_record_id,provider,correlation_key,idempotency_mode,state) VALUES(?1,?2,'native-handoff',?2,'none','prepared')",params![effect,origin.record]).map_err(|_|Error::storage())?;
        let changed=tx.execute("INSERT INTO native_handoffs(operation_record_id,credential_id,runtime_epoch,original_digest,attempt_id,effect_id,selection_json,plan_json,plan_digest) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9)",params![origin.record,origin.credential,origin.runtime,origin.digest,attempt,effect,selected,encoded,hash]).map_err(|_|Error::storage())?;
        if changed != 1 {
            return Err(conflict());
        }
        touch(tx, &origin.record, self)?;
        Ok(Some((attempt, effect, expires)))
    }
    pub fn native_handoff_attempt_read(
        &self,
        lease: &NativeHandoffLease,
    ) -> Result<NativeHandoffRead> {
        {
            if lease.session_owner_reservation().is_some() {
                return self.native_handoff_attempt_read_until(lease, lease.expires_at);
            }
            let c = self.try_connection()?;
            bound(&c, self, lease)?;
        }
        let mut read = lease.selection.read(self)?;
        read.limit(lease.expires_at)?;
        Ok(read)
    }
    /// A fresh complete selection remains held through the bounded Core call.
    /// SQL permits exactly one transition from prepared to possibly submitted.
    pub fn begin_native_handoff(
        &self,
        lease: NativeHandoffLease,
        read: NativeHandoffRead,
    ) -> Result<(NativeHandoffAttempt, NativeHandoffRead)> {
        self.begin_native_handoff_in(lease, read, None, || Ok(()))?
            .ok_or_else(|| Error::new("authority-busy", "Handoff begin admission is busy"))
    }
    /// Bound read-only preparation to the original once-chosen publication
    /// interval. A caller can only shorten an actual current read.
    pub fn native_handoff_attempt_read_until(
        &self,
        lease: &NativeHandoffLease,
        original_until: i64,
    ) -> Result<NativeHandoffRead> {
        let deadline = lease.expires_at.min(original_until);
        let remaining = deadline.saturating_sub(crate::now());
        if remaining <= 0 {
            return Err(Error::forbidden());
        }
        let wait = crate::AuthorityWait::new(std::time::Duration::from_secs(remaining as u64));
        if let Some(reservation) = lease.session_owner_reservation() {
            wait.check()?;
            if !reservation.current() {
                return Err(Error::forbidden());
            }
            let scopes = lease
                .prepared_writer_scopes
                .as_deref()
                .ok_or_else(Error::forbidden)?
                .iter()
                .map(crate::AuthorityScope::read_scope)
                .collect::<Vec<_>>();
            let held = self.try_acquire_authority(&scopes)?;
            let mut read =
                reservation
                    .owner()
                    .read_with_authority(self, lease.selection.clone(), held)?;
            read.limit(deadline)?;
            return Ok(read);
        }
        let mut read = lease
            .selection
            .planning_read_checked(self, &wait, |c| bound(c, self, lease).map(|_| ()))?;
        read.limit(deadline)?;
        Ok(read)
    }
    /// First durable begin after cold preparation, using the SAME lease/IDs.
    /// Cancellation/cutoff is checked before mutations and commit. A late
    /// successful commit always returns owned attempt custody, never a lost
    /// error that could authorize another begin or physical publication.
    pub fn try_begin_native_handoff_with_wait(
        &self,
        lease: &NativeHandoffLease,
        read: NativeHandoffRead,
        original_until: i64,
        wait: &crate::AuthorityWait,
    ) -> Result<Option<(NativeHandoffAttempt, NativeHandoffRead)>> {
        self.try_begin_native_handoff_with_dispatch(lease, read, original_until, wait, || Ok(()))
    }

    /// Mark possible submission at the original attempt's first DML. Queueing,
    /// SQL acquisition and validating the complete cut are still pre-submission.
    /// The marker must complete synchronously without I/O or acquiring any lock.
    pub fn try_begin_native_handoff_with_dispatch(
        &self,
        lease: &NativeHandoffLease,
        mut read: NativeHandoffRead,
        original_until: i64,
        wait: &crate::AuthorityWait,
        issue_begin: impl FnOnce() -> Result<()>,
    ) -> Result<Option<(NativeHandoffAttempt, NativeHandoffRead)>> {
        read.limit(original_until)?;
        let wait = wait.bounded(std::time::Duration::from_secs(
            (read.expires_at() - crate::now()).max(0) as u64,
        ));
        wait.check()?;
        self.begin_native_handoff_in(lease.preparation_copy(), read, Some(&wait), issue_begin)
    }
    /// The original preparation supplies only an acquisition hint. Commit
    /// revalidates the current signed request, scene and exact purpose under
    /// the newly acquired Writer before issuing the unique durable attempt.
    pub fn try_begin_prepared_native_handoff(
        &self,
        lease: &NativeHandoffLease,
        original_until: i64,
        wait: &crate::AuthorityWait,
        issue_begin: impl FnOnce() -> Result<()>,
    ) -> Result<Option<(NativeHandoffAttempt, NativeHandoffRead)>> {
        let until = original_until.min(lease.expires_at());
        if until <= crate::now() || lease.prepared_writer_scopes.is_none() {
            return Err(Error::forbidden());
        }
        wait.check()?;
        self.begin_selected_native_handoff(
            lease.preparation_copy(),
            lease.selection.clone(),
            until,
            Some(wait),
            issue_begin,
        )
    }
    fn begin_native_handoff_in(
        &self,
        lease: NativeHandoffLease,
        mut read: NativeHandoffRead,
        control_wait: Option<&crate::AuthorityWait>,
        issue_begin: impl FnOnce() -> Result<()>,
    ) -> Result<Option<(NativeHandoffAttempt, NativeHandoffRead)>> {
        read.limit(lease.expires_at)?;
        let original = &read.selection().origin;
        if !read.current()
            || read.selection().snapshot() != lease.selection.snapshot()
            || original.record_id() != lease.record_id()
            || original.credential != lease.selection.origin.credential
            || !original.movement.same(&lease.selection.origin.movement)
        {
            return Err(Error::forbidden());
        }
        let cutoff = read.expires_at().min(lease.expires_at);
        // started/submitting closes ordinary packet authority until attribution.
        // Drop EVERY old planning reader before acquiring the actual cut Writer.
        let selection = read.into_selection()?;
        self.begin_selected_native_handoff(lease, selection, cutoff, control_wait, issue_begin)
    }

    fn begin_selected_native_handoff(
        &self,
        lease: NativeHandoffLease,
        selection: NativeHandoffSelection,
        cutoff: i64,
        control_wait: Option<&crate::AuthorityWait>,
        issue_begin: impl FnOnce() -> Result<()>,
    ) -> Result<Option<(NativeHandoffAttempt, NativeHandoffRead)>> {
        let started = std::time::Instant::now();
        let remaining = std::time::Duration::from_secs((cutoff - crate::now()).max(0) as u64);
        let default_wait = crate::AuthorityWait::new(crate::authority_fences::DEFAULT_WAIT)
            .on_unlock()
            .bounded(remaining);
        let (held, mut c) = if let Some(wait) = control_wait {
            // Only this pre-DML admission may return None. The compatible
            // planning read was already consumed; no Writer exists while SQL
            // readiness waits. Authority acquisition waits only a short bounded
            // drain: each failed try already reserved admission and withdrew
            // the scope's media snapshots, so retrying try-only admission
            // re-invited the readers it then lost to.
            // The SQL connection is released before the drain: a reader we
            // wait for may need it to finish.
            let scopes: Arc<[crate::AuthorityScope]> = match &lease.prepared_writer_scopes {
                Some(prepared) => prepared.clone(),
                None => {
                    let c = self.try_connection_with_wait(wait)?;
                    Arc::from(selection.scopes(self, &c, true)?)
                }
            };
            wait.check()?;
            let drain = wait.bounded(BEGIN_AUTHORITY_DRAIN).on_unlock();
            let held = match self.acquire_authority(&scopes, &drain) {
                Ok(held) => held,
                // The drain is over. Leave the audio readers asked for while
                // the caller waits in its scope, or they share the lock again
                // before the next try.
                Err(error) if error.code == "authority-busy" => {
                    match self.try_scoped_writer(&scopes) {
                        Ok(held) => held,
                        Err(error) if error.code == "authority-busy" => return Ok(None),
                        Err(error) => return Err(error),
                    }
                }
                Err(error) => return Err(error),
            };
            wait.check()?;
            let c = self.try_connection_with_wait(wait)?;
            c.bind_available_mutation_authority(self, &held)?;
            tracing::debug!(target: "connect_store::handoff_timing", phase = "begin-authority",
                elapsed_us = started.elapsed().as_micros() as u64, "Handoff Begin authority acquired");
            (held, c)
        } else {
            let held = self.stable_authority(&default_wait, || {
                let c = self.connection()?;
                selection.scopes(self, &c, true)
            })?;
            let c = self.connection_with_authority(&held)?;
            (held, c)
        };
        // This try got its locks, also when the bounded wait and not the
        // scoped try took them. A caller that waited in a scope must not
        // carry an earlier request to audio past it.
        if let Some(scope) = crate::ReleaseScope::current() {
            scope.writer_admitted();
        }
        let Some(tx) = c.try_handoff_transaction(control_wait.is_some())? else {
            return Ok(None);
        };
        let row = bound(&tx, self, &lease)?;
        let live_owner = lease.session_owner_reservation();
        let owned_read = if let Some(reservation) = live_owner {
            if !reservation.current() || row.record.cancel_requested || row.tombstoned {
                return Err(Error::forbidden());
            }
            Some(
                reservation
                    .owner()
                    .read_with_authority(self, selection.clone(), held.clone())?,
            )
        } else {
            None
        };
        let mut read = if let Some(read) = owned_read {
            read
        } else if lease.prepared_writer_scopes.is_some() {
            self.fresh_handoff_cut_view(&tx, selection, held, None, &lease.plan()?)?
        } else {
            if !self.authority_covers(&held, &selection.scopes(self, &tx, true)?) {
                return Err(Error::forbidden());
            }
            lease.selection.validate_plan(self, &tx, &lease.plan()?)?;
            self.native_handoff_read_with_authority(&tx, selection, held)?
        };
        read.limit(cutoff)?;
        if row.record.state != OperationState::Preparing {
            return Err(conflict());
        }
        if let Some(wait) = control_wait {
            wait.check()?;
        }
        let pending = if attempts::owns(&tx, lease.record_id())? {
            let p = attempts::stage(
                self,
                &tx,
                lease.record_id(),
                &lease.attempt,
                &lease.effect,
                AttemptStep::Begin,
            )?;
            Some((p, issue_begin))
        } else {
            super::private_execution::require_standalone(&tx)?;
            issue_begin()?;
            let changed = tx
                .execute(
                    "UPDATE native_handoffs SET started=1 WHERE operation_record_id=?1 AND started=0",
                    [lease.record_id()],
                )
                .map_err(|_| Error::storage())?;
            if changed != 1 {
                return Err(Error::new(
                    "reconciliation-required",
                    "Native handoff already attempted",
                ));
            }
            let changed=tx.execute("UPDATE operation_effects SET state='submitting',attempt=1,submission_generation=1 WHERE id=?1 AND state='prepared' AND attempt=0",[&lease.effect]).map_err(|_|Error::storage())?;
            if changed != 1 {
                return Err(conflict());
            }
            touch(&tx, lease.record_id(), self)?;
            None
        };
        let approve = || {
            if !read.current() {
                return Err(Error::forbidden());
            }
            if let Some(wait) = control_wait {
                wait.check()?;
            }
            Ok(())
        };
        let reporter = attempts::reporter::take(&self.require_runtime_owner()?, lease.record_id())?;
        let before_commit_us = started.elapsed().as_micros() as u64;
        if let Some((p, issue)) = pending {
            p.commit_with_issue(
                self,
                tx,
                || {
                    if let Some(wait) = control_wait {
                        wait.check()?;
                    }
                    issue()
                },
                approve,
            )?;
        } else {
            approve()?;
            tx.commit().map_err(|_| Error::storage())?;
        }
        tracing::debug!(target: "connect_store::handoff_timing", phase = "begin-committed",
            before_commit_us, elapsed_us = started.elapsed().as_micros() as u64, "Handoff Begin timing");
        if lease.session_owner_reservation().is_none() {
            let lane = if lease.has_prepared_writer_scopes() {
                "sqlite_prepared_begin"
            } else {
                "sqlite_legacy_begin"
            };
            tracing::debug!(target: "connect_store::native_handoff_planner", record=lease.record_id(), lane, "SQLite handoff Begin committed");
        }
        Ok(Some((
            NativeHandoffAttempt {
                lease,
                reporter,
                original_until: cutoff,
            },
            read,
        )))
    }
    /// A fresh final Writer for the SAME owned, still-unobserved attempt.
    /// This rechecks current authority but performs no SQL mutation or renewal.
    /// Its existence alone is never permission to retry a Core effect.
    pub fn try_native_handoff_started_scene_write(
        &self,
        attempt: &NativeHandoffAdmission,
        wait: &crate::AuthorityWait,
    ) -> Result<NativeHandoffRead> {
        let lease = &attempt.lease;
        let until = attempt.expires_at();
        let wait = wait.bounded(std::time::Duration::from_secs(
            (until - crate::now()).max(0) as u64,
        ));
        if let Some(reservation) = lease.session_owner_reservation() {
            wait.check()?;
            if !reservation.current() {
                return Err(Error::forbidden());
            }
            let scopes = lease
                .prepared_writer_scopes
                .as_deref()
                .ok_or_else(Error::forbidden)?;
            // Audio renews its reads all the time. A refused try asks it to
            // let go and stays asked while the caller waits in its scope.
            let held = self.try_scoped_writer(scopes)?;
            let c = self.snapshot_reader.take_for_handoff_cut(Some(&wait))?;
            // The same installation-scoped Rust projections as the cut
            // reader below: the original's current check reads them.
            let owner = self.require_runtime_owner()?;
            let facts = crate::authority_facts::Interval::begin(&c, Some(&owner));
            attempt.require_unpublished(self, &c)?;
            drop(facts);
            drop(c);
            let mut read =
                reservation
                    .owner()
                    .read_with_authority(self, lease.selection.clone(), held)?;
            read.limit(until)?;
            return Ok(read);
        }
        // Reserve control metadata capacity before acquiring any scene Writer.
        // Never queue a Writer behind a live reader or retain a SQL transaction
        // across admission. A genuine conflicting grant still returns Busy.
        let mut reader = self.snapshot_reader.take_for_handoff_cut(Some(&wait))?;
        // The cut reader keeps its zero busy timeout and uses the same
        // installation-scoped Rust projections as ordinary planning reads.
        let owner = self.require_runtime_owner()?;
        let _facts = crate::authority_facts::Interval::begin(&reader, Some(&owner));
        let scopes = {
            let tx = reader.transaction().map_err(|_| Error::storage())?;
            let scopes = lease.selection.scopes_for_attempt(self, &tx, attempt)?;
            tx.commit().map_err(|_| Error::storage())?;
            scopes
        };
        wait.check()?;
        // As above: a refused try leaves the audio readers asked for. The
        // reader and the facts end with this call, before the caller waits.
        let held = self.try_scoped_writer(&scopes)?;
        let tx = reader.transaction().map_err(|_| Error::storage())?;
        let mut read = self.native_handoff_read_for_attempt(
            &tx,
            lease.selection.clone(),
            held,
            attempt,
            &lease.plan()?,
        )?;
        tx.commit().map_err(|_| Error::storage())?;
        read.limit(until)?;
        wait.check()?;
        Ok(read)
    }
    /// An engine error after attempt admission is uncertainty, never permission
    /// to call Core again. The caller drops its bounded IO readers first.
    pub fn native_handoff_uncertain(&self, attempt: NativeHandoffAttempt) -> Result<()> {
        self.record_native_handoff_uncertain(&attempt)
    }

    /// Recording-only retry of the original unknown attempt. Never enters Core.
    pub fn record_native_handoff_uncertain(&self, attempt: &NativeHandoffAttempt) -> Result<()> {
        self.settle_native_handoff_attempt(attempt, false)
    }

    /// Core was never entered for this attempt, or refused it before its first
    /// effect, and the prepared switch is gone. Both people keep what they had
    /// and the next movement may follow. An `unknown` that was already written
    /// stays final.
    pub fn record_native_handoff_not_applied(&self, attempt: &NativeHandoffAttempt) -> Result<()> {
        self.settle_native_handoff_attempt(attempt, true)
    }

    fn settle_native_handoff_attempt(
        &self,
        attempt: &NativeHandoffAttempt,
        not_applied: bool,
    ) -> Result<()> {
        let lease = &attempt.lease;
        let owner = self.require_runtime_owner()?;
        let origin = &lease.selection.origin;
        if origin.runtime != self.runtime_epoch()
            || !origin
                .owner
                .upgrade()
                .is_some_and(|p| Arc::ptr_eq(&owner, &p))
            || !owner.current()
        {
            return Err(Error::forbidden());
        }
        let held = self.stable_authority(
            &crate::AuthorityWait::new(crate::authority_fences::DEFAULT_WAIT).on_unlock(),
            || {
                let c = self.connection()?;
                admission::mutation_row_scopes(&rows::by_record(&c, &origin.record)?)
            },
        )?;
        let mut c = self.connection_with_authority(&held)?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        let row = rows::by_record(&tx, &origin.record)?;
        row.require_handoff_model()?;
        admission::require_row(self, &held, &row)?;
        let exact: bool = if let Some((b, started, _)) = attempts::physical(&tx, &origin.record)? {
            started
                && b.attempt == lease.attempt
                && b.effect == lease.effect
                && b.runtime == origin.runtime
                && b.hash == lease.hash
        } else {
            tx.query_row("SELECT EXISTS(SELECT 1 FROM issued_native_handoffs WHERE operation_record_id=?1 AND attempt_id=?2 AND effect_id=?3 AND runtime_epoch=?4 AND plan_digest=?5 AND started=1)",params![origin.record,lease.attempt,lease.effect,origin.runtime,lease.hash],|r|r.get(0)).map_err(|_|Error::storage())?
        };
        if exact
            && not_applied
            && matches!(
                row.record.state,
                OperationState::Failed | OperationState::Cancelled
            )
        {
            return Ok(());
        }
        if !exact
            || !matches!(
                row.record.state,
                OperationState::Preparing | OperationState::Unknown
            )
        {
            return Err(Error::forbidden());
        }
        if native_control::admission(&tx, &origin.record)?.is_some() {
            if row.record.state == OperationState::Unknown {
                return Ok(());
            }
            if not_applied {
                let problem = serde_json::json!({"code":"native-handoff-not-applied","source":"native-handoff"});
                return native_control::not_applied(self, &tx, &row, problem)?.commit(
                    self,
                    tx,
                    || Ok(()),
                );
            }
            return native_control::settle(self, &tx, &row, None, None)?.commit(
                self,
                tx,
                || Ok(()),
            );
        }
        super::private_execution::require_standalone(&tx)?;
        if attempts::owns(&tx, &origin.record)? {
            if row.record.state != OperationState::Unknown {
                attempts::recovery_worker(&tx, &origin.record)?;
            }
        } else {
            tx.execute(
                "UPDATE operation_effects SET state='unknown' WHERE id=?1 AND state='submitting'",
                [&lease.effect],
            )
            .map_err(|_| Error::storage())?;
        }
        if row.record.state != OperationState::Unknown {
            crate::operations::update_operation(
                &tx,
                crate::operations::Prior::state(row.record.state),
                "UPDATE operations SET state='unknown' WHERE record_id=?1",
                [&origin.record],
            )?;
            touch(&tx, &origin.record, self)?;
        }
        tx.commit().map_err(|_| Error::storage())
    }
    /// Recording-only historical custody after actual native application. No
    /// original grant, reader, selected native origin or command is retained.
    pub fn record_native_handoff_applied(
        &self,
        receipt: &NativeHandoffApplied,
    ) -> Result<OperationRecord> {
        let owner = self.require_runtime_owner()?;
        if receipt.runtime != self.runtime_epoch()
            || !receipt
                .owner
                .upgrade()
                .is_some_and(|p| Arc::ptr_eq(&owner, &p))
            || !owner.current()
        {
            return Err(Error::forbidden());
        }
        let held = self.stable_authority(
            &crate::AuthorityWait::new(crate::authority_fences::DEFAULT_WAIT).on_unlock(),
            || {
                let c = self.connection()?;
                let row = rows::by_record(&c, &receipt.record)?;
                admission::mutation_row_scopes(&row)
            },
        )?;
        let mut c = self.connection_with_authority(&held)?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        let row = rows::by_record(&tx, &receipt.record)?;
        if !row.record.state.terminal() {
            row.require_handoff_model()?;
        }
        admission::require_row(self, &held, &row)?;
        let mut pending = None;
        let existing: Option<Option<String>> = if let Some((b, started, observed)) =
            attempts::physical(&tx, &receipt.record)?
        {
            (started
                && b.attempt == receipt.attempt
                && b.effect == receipt.effect
                && b.hash == receipt.hash
                && b.runtime == receipt.runtime)
                .then_some(observed)
        } else {
            tx.query_row("SELECT applied_json FROM issued_native_handoffs WHERE operation_record_id=?1 AND attempt_id=?2 AND effect_id=?3 AND plan_digest=?4 AND runtime_epoch=?5 AND started=1",params![receipt.record,receipt.attempt,receipt.effect,receipt.hash,receipt.runtime],|r|r.get(0)).optional().map_err(|_|Error::storage())?
        };
        let existing = existing.ok_or_else(Error::forbidden)?;
        if let Some(existing) = existing {
            if existing != receipt.observation {
                return Err(conflict());
            }
        } else {
            if !matches!(
                row.record.state,
                OperationState::Preparing | OperationState::Unknown
            ) {
                return Err(conflict());
            }
            let journal = attempts::owns(&tx, &receipt.record)?;
            if !journal {
                super::private_execution::require_standalone(&tx)?;
                tx.execute(
                    "UPDATE native_handoffs SET applied_json=?2 WHERE operation_record_id=?1",
                    params![receipt.record, receipt.observation],
                )
                .map_err(|_| Error::storage())?;
                let changed=tx.execute("UPDATE operation_effects SET state='confirmed' WHERE id=?1 AND state IN ('submitting','unknown')",[&receipt.effect]).map_err(|_|Error::storage())?;
                if changed != 1 {
                    return Err(conflict());
                }
            }
            let (plan, selected): (String, String) = if let Some((b, _, _)) =
                attempts::physical(&tx, &receipt.record)?
            {
                (b.plan.clone(), b.selection.clone())
            } else {
                tx.query_row("SELECT plan_json,selection_json FROM issued_native_handoffs WHERE operation_record_id=?1",[&receipt.record],|r|Ok((r.get(0)?,r.get(1)?))).map_err(|_|Error::storage())?
            };
            let plan: serde_json::Value =
                serde_json::from_str(&plan).map_err(|_| Error::storage())?;
            let selected: serde_json::Value =
                serde_json::from_str(&selected).map_err(|_| Error::storage())?;
            let observed: serde_json::Value =
                serde_json::from_str(&receipt.observation).map_err(|_| Error::storage())?;
            let mut media = Vec::new();
            for binding in selected.as_array().ok_or_else(Error::storage)? {
                let id = binding["connection_id"]
                    .as_str()
                    .ok_or_else(Error::storage)?;
                let runtime = binding["runtime_connection_id"]
                    .as_str()
                    .ok_or_else(Error::storage)?;
                let generation = binding["generation"].as_u64().ok_or_else(Error::storage)?;
                let previous = plan["expected_receiver_revisions"][runtime]
                    .as_u64()
                    .ok_or_else(Error::storage)?;
                let Some(revision) = observed["receiver_revisions"][runtime].as_u64() else {
                    continue;
                };
                // The live Session owns such a line. No row follows its stream.
                if binding["source_kind"] == "installed-sip" {
                    continue;
                }
                if journal {
                    if let Some(stream) = attempts::media::capture(
                        &tx,
                        row.record
                            .session_id
                            .as_deref()
                            .ok_or_else(Error::storage)?,
                        binding,
                        &receipt.runtime,
                        previous,
                        revision,
                        receipt.metadata.get(runtime).ok_or_else(invalid)?,
                    )? {
                        media.push(stream);
                    }
                    continue;
                }
                if matches!(
                    binding["source_kind"].as_str(),
                    Some("initial-sip" | "private-initial-sip" | "established-sip")
                ) {
                    if self.record_sip_audience_revision(
                        &tx,
                        binding,
                        &receipt.runtime,
                        previous,
                        revision,
                    )? {
                        crate::native_stream_projection::audience(
                            &tx,
                            id,
                            generation,
                            previous,
                            revision,
                            receipt.metadata.get(runtime).ok_or_else(invalid)?,
                        )?;
                    }
                    continue;
                }
                // Historical metadata never revives a retired/replaced generation
                // or rewrites a later native observation.
                let changed=tx.execute("UPDATE connections SET readiness_json=json_set(readiness_json,'$.stream_revision',?4) WHERE id=?1 AND generation=?2 AND observed_runtime_id=?3 AND state IN ('ready','active') AND connect_observed_stream_v1(id,generation,observed_runtime_id,json_extract(readiness_json,'$.stream_revision'))=?5 AND EXISTS(SELECT 1 FROM current_native_lifetimes l WHERE l.connection_id=connections.id AND l.generation=connections.generation AND l.runtime_epoch=?3 AND l.retired=0)",params![id,generation,receipt.runtime,revision,previous]).map_err(|_|Error::storage())?;
                if changed == 1 {
                    crate::native_stream_projection::audience(
                        &tx,
                        id,
                        generation,
                        previous,
                        revision,
                        receipt.metadata.get(runtime).ok_or_else(invalid)?,
                    )?;
                }
            }
            // Preserve an attributed, bounded public fact even when a crash or
            // newer topology prevents current role projection. Unrelated scene
            // ports and private provider state never enter this observation.
            let role = &observed["participant_handoff"];
            let fact = serde_json::json!({"operation_id":row.record.operation_id,"native_handoff_applied":true,"source_participant":role["outgoing"],"target_participant":role["incoming"],"outgoing_epoch":role["outgoing_epoch"],"incoming_epoch":role["incoming_epoch"],"outgoing_role":role["outgoing_role"],"incoming_role":role["incoming_role"],"participant_revision":role["revision"],"audience_revision":observed["audience_revision"]});
            let (hash, encoded) = digest(&fact)?;
            if journal {
                pending = Some(attempts::stage(
                    self,
                    &tx,
                    &receipt.record,
                    &receipt.attempt,
                    &receipt.effect,
                    AttemptStep::Applied {
                        observation: receipt.observation.clone(),
                        public: encoded,
                        media,
                    },
                )?);
            } else {
                tx.execute("INSERT INTO operation_observations(id,operation_record_id,source,source_event_id,digest,actor_id,data_json,observed_at) VALUES(?1,?2,'native-handoff',?3,?4,?5,?6,?7)",params![format!("nho_{}",uuid::Uuid::new_v4()),receipt.record,receipt.attempt,hash,row.owner,encoded,crate::now()]).map_err(|_|Error::storage())?;
                touch(&tx, &receipt.record, self)?;
            }
        }
        if let Some(p) = pending {
            p.commit(self, tx, || Ok(()))?;
            return Ok(rows::by_record(&c, &receipt.record)?.record);
        }
        if !owner.current() {
            return Err(Error::forbidden());
        }
        let result = rows::by_record(&tx, &receipt.record)?.record;
        tx.commit().map_err(|_| Error::storage())?;
        Ok(result)
    }
}
