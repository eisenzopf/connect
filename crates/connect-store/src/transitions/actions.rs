use super::*;
struct Projection<'a> {
    claim: &'a crate::PeerOperationClaim,
    snapshot: &'a mut Option<crate::PublicVideoOperationSnapshot>,
    recovered: &'a mut bool,
}
impl Store {
    /// HTTP resource assertions are checked under the same owned source set as
    /// signed operation recovery, without inventing a physical peer or key.
    pub fn execute_operation_action_claim(
        &self,
        credential: &str,
        claim: crate::PeerOperationClaim,
    ) -> Result<OperationRecord> {
        if let Some(record) = self.ice_get(credential, &claim, None, None)? {
            return Ok(record);
        }
        if let Some(record) = self.signal_get(credential, &claim, None, None)? {
            return Ok(record);
        }
        let authority = self.operation_claim_authority(credential, &claim)?;
        let result = self.execute_operation_action_inner(
            credential,
            claim.action.clone(),
            Some(&authority),
            None,
            None,
        )?;
        let wait = crate::AuthorityWait::new(crate::authority_fences::DEFAULT_WAIT);
        let c = self.claim_metadata(credential, &claim, &wait)?;
        let actor = actor_from_connection(&c, credential)?;
        let sources = peer::operation_source_scopes(&c, &actor, &claim, true)?;
        if !self.authority_covers(&authority, &sources) {
            return Err(Error::forbidden());
        }
        Ok(result)
    }
    fn claim_metadata<'a>(
        &'a self,
        credential: &str,
        claim: &crate::PeerOperationClaim,
        wait: &crate::AuthorityWait,
    ) -> Result<OperationSql<'a>> {
        if let OperationAction::Get { operation_id } = &claim.action {
            OperationSql::get_metadata(self, credential, operation_id, wait)
        } else {
            Ok(OperationSql::Command(self.connection()?))
        }
    }
    fn operation_claim_authority(
        &self,
        credential: &str,
        claim: &crate::PeerOperationClaim,
    ) -> Result<std::sync::Arc<crate::AuthorityGuardSet>> {
        let wait = crate::AuthorityWait::new(crate::authority_fences::DEFAULT_WAIT);
        self.stable_authority(&wait, || {
            let c = self.claim_metadata(credential, claim, &wait)?;
            let actor = actor_from_connection(&c, credential)?;
            peer::peer_operation_scopes(self, &c, &actor, claim)
        })
    }

    /// Current canonical Get and its optional replacement projection share
    /// the same SQL transaction and the original admitted authority.
    pub fn observe_operation_get(
        &self,
        credential: &str,
        claim: &crate::PeerOperationClaim,
        peer: Option<&crate::PeerAuthorityGuard>,
    ) -> Result<crate::PublicVideoOperationSnapshot> {
        self.observe_operation_get_with_recovery(credential, claim, peer)
            .map(|(snapshot, _)| snapshot)
    }

    /// Report whether this Get committed a recovery transition. Comparing
    /// the locked revisions avoids a second observation and a race with
    /// another writer after commit.
    pub fn observe_operation_get_with_recovery(
        &self,
        credential: &str,
        claim: &crate::PeerOperationClaim,
        peer: Option<&crate::PeerAuthorityGuard>,
    ) -> Result<(crate::PublicVideoOperationSnapshot, bool)> {
        let OperationAction::Get { operation_id } = &claim.action else {
            return Err(invalid());
        };
        id(operation_id)?;
        // Signal status uses its own installed receipt and authority. Resolve
        // it before classifying operations that can have a video projection.
        if let Some(operation) =
            if let Some(ice) = self.ice_get(credential, claim, peer.map(Self::peer_scopes), peer)? {
                Some(ice)
            } else {
                self.signal_get(credential, claim, peer.map(Self::peer_scopes), peer)?
            }
        {
            return Ok((
                crate::PublicVideoOperationSnapshot {
                    operation,
                    intent: None,
                    phase: None,
                    bridge: None,
                },
                false,
            ));
        }
        let owned = if peer.is_none() {
            Some(self.operation_claim_authority(credential, claim)?)
        } else {
            None
        };
        let held = peer.map(Self::peer_scopes).or(owned.as_ref());
        let mut projected = None;
        let mut recovered = false;
        self.execute_operation_action_inner(
            credential,
            claim.action.clone(),
            held,
            peer,
            Some(Projection {
                claim,
                snapshot: &mut projected,
                recovered: &mut recovered,
            }),
        )?;
        Ok((projected.ok_or_else(Error::storage)?, recovered))
    }

    pub fn execute_operation_action(
        &self,
        credential: &str,
        action: OperationAction,
    ) -> Result<OperationRecord> {
        if let OperationAction::Get { operation_id } = &action {
            if let Some(record) = self.inspect_installed_operation(|c| {
                id(operation_id)?;
                let load = || {
                    let actor = actor_from_connection(c, credential)?;
                    actor.require("operation.get")?;
                    let tenant = authority::tenant(c, &actor)?;
                    let row = rows::find(c, &tenant, &actor.identity_id, operation_id)?
                        .ok_or_else(Error::forbidden)?;
                    Ok::<_, Error>((actor, row))
                };
                // Scope discovery never discloses or settles the operation.
                let scopes = admission::owner_and_conversation_readers(&load()?.1)?;
                let held = self.acquire_authority(
                    &scopes,
                    &crate::AuthorityWait::new(crate::authority_fences::DEFAULT_WAIT),
                )?;
                crate::authority_facts::steady(c, |c| {
                    let (actor, row) = load()?;
                    if !self
                        .authority_covers(&held, &admission::owner_and_conversation_readers(&row)?)
                    {
                        return Err(Error::forbidden());
                    }
                    rows::view(c, &actor, row)
                })
            })? {
                return Ok(record);
            }
        }
        self.execute_unscoped_action(credential, action, None, None)
    }
    /// Protected composition retains an already owned sufficient write proof.
    /// Current principal, target, replay and decision checks still run in the transaction.
    pub fn execute_operation_action_with_authority(
        &self,
        credential: &str,
        action: OperationAction,
        authority: &std::sync::Arc<crate::AuthorityGuardSet>,
    ) -> Result<OperationRecord> {
        self.execute_unscoped_action(credential, action, Some(authority), None)
    }
    /// Signed canonical composition reuses its exact admitted write/read set.
    pub fn execute_operation_action_with_peer(
        &self,
        credential: &str,
        action: OperationAction,
        peer: &crate::PeerAuthorityGuard,
    ) -> Result<OperationRecord> {
        self.execute_unscoped_action(
            credential,
            action,
            Some(Self::peer_scopes(peer)),
            Some(peer),
        )
    }
    // The claim and projection entry points already resolved their signal
    // scope. Only callers without a claim need to construct one here.
    fn execute_unscoped_action(
        &self,
        credential: &str,
        action: OperationAction,
        held: Option<&std::sync::Arc<crate::AuthorityGuardSet>>,
        peer: Option<&crate::PeerAuthorityGuard>,
    ) -> Result<OperationRecord> {
        let claim = crate::PeerOperationClaim {
            action,
            conversation_id: None,
            session_id: None,
            connection_id: None,
        };
        if let Some(record) = self.ice_get(credential, &claim, held, peer)? {
            return Ok(record);
        }
        if let Some(record) = self.signal_get(credential, &claim, held, peer)? {
            return Ok(record);
        }
        self.execute_operation_action_inner(credential, claim.action, held, peer, None)
    }
    /// A status with nothing to recover. It takes no writer and no transaction.
    fn read_only_operation(
        &self,
        c: &rusqlite::Connection,
        credential: &str,
        action: &OperationAction,
        peer: Option<&crate::PeerAuthorityGuard>,
        authority: &std::sync::Arc<crate::AuthorityGuardSet>,
        projection: Option<&mut Projection<'_>>,
    ) -> Result<OperationRecord> {
        let OperationAction::Get { operation_id } = action else {
            return Err(Error::forbidden());
        };
        if let Some(peer) = peer {
            self.require_peer_operation(c, peer, credential, action)?;
        }
        let actor = actor_from_connection(c, credential)?;
        actor.require("operation.get")?;
        let tenant = authority::tenant(c, &actor)?;
        let row = rows::find(c, &tenant, &actor.identity_id, operation_id)?
            .ok_or_else(Error::forbidden)?;
        authority::read(c, &actor, &row)?;
        // A stale reader cannot switch to recovery or upgrade.
        // Admission took exactly these readers for a status with no recovery.
        if !admission::read_only_status(c, &row, self)?
            || !self.authority_covers(authority, &admission::owner_and_conversation_readers(&row)?)
        {
            return Err(admission::native_recovery_busy());
        }
        if row.tombstoned {
            return Err(Error::new(
                "gone",
                "Operation result expired; ID remains reserved",
            ));
        }
        self.observed_operation(c, credential, &actor, row, peer, authority, projection)
    }
    #[allow(clippy::too_many_arguments)]
    fn observed_operation(
        &self,
        c: &rusqlite::Connection,
        credential: &str,
        actor: &crate::Actor,
        row: rows::Saved,
        peer: Option<&crate::PeerAuthorityGuard>,
        authority: &std::sync::Arc<crate::AuthorityGuardSet>,
        projection: Option<&mut Projection<'_>>,
    ) -> Result<OperationRecord> {
        let result = rows::view(c, actor, row)?;
        if let Some(projection) = projection {
            let sources = peer::operation_source_scopes(c, actor, projection.claim, true)?;
            if !self.authority_covers(authority, &sources) {
                return Err(Error::forbidden());
            }
            *projection.snapshot = Some(native_replacements::project_operation_status(
                c,
                result.clone(),
            )?);
        }
        actor_from_connection(c, credential)?;
        if let Some(peer) = peer {
            self.require_peer_source(c, peer, credential)?;
        }
        Ok(result)
    }
    fn execute_operation_action_inner(
        &self,
        credential: &str,
        action: OperationAction,
        held: Option<&std::sync::Arc<crate::AuthorityGuardSet>>,
        peer: Option<&crate::PeerAuthorityGuard>,
        mut projection: Option<Projection<'_>>,
    ) -> Result<OperationRecord> {
        let (own, target, scope) = match &action {
            OperationAction::Get { operation_id } => (None, operation_id, "operation.get"),
            OperationAction::Cancel {
                operation_id,
                target_operation_id,
                ..
            } => (Some(operation_id), target_operation_id, "operation.cancel"),
            OperationAction::Reconcile {
                operation_id,
                target_operation_id,
                ..
            } => (
                Some(operation_id),
                target_operation_id,
                "operation.reconcile",
            ),
        };
        id(target)?;
        if let Some(id_) = own {
            id(id_)?;
            if id_ == target {
                return Err(invalid());
            }
        }
        if let OperationAction::Cancel {
            reason: Some(reason),
            ..
        } = &action
        {
            if reason.len() > 512 || reason.chars().any(|c| c.is_control()) {
                return Err(invalid());
            }
        }
        if !action.well_formed() {
            return Err(invalid());
        }
        // Evidence is attested here, so releasing needs the right to observe too.
        let release = matches!(
            &action,
            OperationAction::Reconcile {
                release: Some(_),
                ..
            }
        );
        let scopes: &[&str] = if release {
            &[scope, "operation.observe"]
        } else {
            &[scope]
        };
        let (authority, access) =
            self.transition_operation_authority_mode(credential, target, scopes, held, false)?;
        let mut c = if !matches!(access, admission::OperationAccess::Command) {
            match OperationSql::snapshot(self, None) {
                Err(error) if error.code == "authority-busy" => {
                    OperationSql::Command(self.connection()?)
                }
                reader => reader?,
            }
        } else {
            let command = self.connection()?;
            command.bind_available_mutation_authority(self, &authority)?;
            OperationSql::Command(command)
        };
        if let admission::OperationAccess::Opening(actor) = access {
            // The admission actor and exact scopes travel together. Check the
            // mounted original before disclosure without re-entering a writer.
            let tenant = authority::tenant(&c, &actor)?;
            let row = rows::find(&c, &tenant, &actor.identity_id, target)?
                .ok_or_else(Error::forbidden)?;
            if !admission::opening_receipt(&c, &row)? {
                return Err(admission::native_recovery_busy());
            }
            if !self.authority_covers(
                &authority,
                &admission::owner_and_conversation_readers(&row)?,
            ) {
                return Err(Error::forbidden());
            }
            let result = rows::view(&c, &actor, row)?;
            if let Some(projection) = projection.as_mut() {
                let sources = peer::operation_source_scopes(&c, &actor, projection.claim, true)?;
                if !self.authority_covers(&authority, &sources) {
                    return Err(Error::forbidden());
                }
                *projection.snapshot = Some(native_replacements::project_operation_status(
                    &c,
                    result.clone(),
                )?);
            }
            if let Some(peer) = peer {
                self.require_peer_operation(&c, peer, credential, &action)?;
            } else {
                crate::operations::current_reader(&c, &actor, "operation.get")?;
            }
            return Ok(result);
        }
        if !matches!(access, admission::OperationAccess::Command) {
            return crate::authority_facts::steady(&c, |c| {
                self.read_only_operation(
                    c,
                    credential,
                    &action,
                    peer,
                    &authority,
                    projection.as_mut(),
                )
            });
        }
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        if let Some(peer) = peer {
            self.require_peer_operation(&tx, peer, credential, &action)?;
        }
        let actor = actor_from_connection(&tx, credential)?;
        for scope in scopes {
            actor.require(scope)?;
        }
        let tenant = authority::tenant(&tx, &actor)?;
        let mut row =
            rows::find(&tx, &tenant, &actor.identity_id, target)?.ok_or_else(Error::forbidden)?;
        authority::read(&tx, &actor, &row)?;
        admission::require_row(self, &authority, &row)?;
        if row.tombstoned {
            return Err(Error::new(
                "gone",
                "Operation result expired; ID remains reserved",
            ));
        }
        if own.is_some() && !row.record.state.terminal() {
            row.require_handoff_model()?;
        }
        // The original SIP attempt can be reserved between admission and this transaction.
        // A signed decision must include its exact Record writer before changing that attempt.
        if own.is_some()
            && row.telephone_commit_attempt
            && !self.authority_covers(&authority, &admission::mutation_row_scopes(&row)?)
        {
            return Err(Error::new(
                "authority-busy",
                "Current authority is busy; retry the same logical operation",
            ));
        }
        // The private AI may have prepared its media switch since admission. A
        // cancellation then needs the same writers as for any other operation.
        if matches!(action, OperationAction::Cancel { .. })
            && row.native_provider
            && !self.authority_covers(&authority, &admission::mutation_row_scopes(&row)?)
            && !self.authority_covers(&authority, &admission::decision_scopes(&tx, &row, true)?)
        {
            return Err(admission::native_recovery_busy());
        }
        if own.is_none() {
            // Expiry can cross after admission. Never perform newly required
            // recovery under an already retained Read; retry the same Get with
            // fresh admission after releasing it.
            if row.native_return
                && super::native_returns::recovery_disposition(&tx, &row, self)?.is_some()
                && !self.authority_covers(&authority, &admission::mutation_row_scopes(&row)?)
            {
                return Err(Error::new(
                    "authority-busy",
                    "Current authority is busy; retry the same logical operation",
                ));
            }
            if native_command::get(&tx, &row.record.record_id)?.is_some() {
                let due = if row.native {
                    native_offers::recovery_disposition(&tx, &row, self)?
                } else {
                    native_streams::recovery_disposition(&tx, &row, self)?
                };
                if due.is_some() {
                    self.observed_operation(
                        &tx,
                        credential,
                        &actor,
                        row.clone(),
                        peer,
                        &authority,
                        projection.as_mut(),
                    )?;
                    let record = native_command::recover(self, tx, &row, &authority, || {
                        handoff_control::current(actor.expires_at, peer, None)
                    })?;
                    if let Some(projection) = &mut projection {
                        *projection.recovered = true;
                        if let Some(snapshot) = projection.snapshot.as_mut() {
                            snapshot.operation = record.clone();
                        }
                    }
                    return Ok(record);
                }
            }
            if let Some(parent) = private_execution::sip::parent(&tx, &row.record.record_id)? {
                if private_execution::sip::due(&tx, self, &row.record.record_id)? {
                    if !self.authority_covers(&authority, &admission::mutation_row_scopes(&row)?) {
                        return Err(admission::native_recovery_busy());
                    }
                    let id = row.record.record_id.clone();
                    self.observed_operation(
                        &tx,
                        credential,
                        &actor,
                        row,
                        peer,
                        &authority,
                        projection.as_mut(),
                    )?;
                    private_execution::sip::commit_if(
                        self,
                        tx,
                        &parent,
                        private_execution::sip::Action::Fence,
                        || handoff_control::current(actor.expires_at, peer, None),
                    )?;
                    let result = rows::by_record(&c, &id)?.record;
                    if let Some(projection) = &mut projection {
                        *projection.recovered = true;
                        if let Some(snapshot) = projection.snapshot.as_mut() {
                            snapshot.operation = result.clone();
                        }
                    }
                    return Ok(result);
                }
            }
            let previous_revision = row.record.revision;
            let mut pending = None;
            if native_control::admission(&tx, &row.record.record_id)?.is_some() {
                pending = handoff_control::recover(&tx, self, &mut row, &authority)?;
            } else if row.native_handoff {
                if let Some(started) = native_handoffs::recovery_started(&tx, &row, self)? {
                    if !self.authority_covers(&authority, &admission::mutation_row_scopes(&row)?) {
                        return Err(admission::native_recovery_busy());
                    }
                    native_handoffs::apply_recovery(&tx, &row, self, started)?;
                    row = rows::by_record(&tx, &row.record.record_id)?;
                }
            } else {
                workers::recover_one(&tx, &row, &self.transition_runtime, self, &authority)?;
                row = rows::by_record(&tx, &row.record.record_id)?;
            }
            if let Some(projection) = &mut projection {
                *projection.recovered = row.record.revision != previous_revision;
            }
            let result = self.observed_operation(
                &tx,
                credential,
                &actor,
                row,
                peer,
                &authority,
                projection.as_mut(),
            )?;
            if let Some(pending) = pending {
                pending.commit(self, tx, || {
                    handoff_control::current(actor.expires_at, peer, None)
                })?;
            } else {
                tx.commit().map_err(|_| Error::storage())?;
            }
            return Ok(result);
        }
        let own = own.ok_or_else(invalid)?;
        crate::operations::reject_control_id(&tx, &actor, own)?;
        // Cancel/reconcile are separate logical decisions, never new target intent.
        let mut value = serde_json::to_value(&action).map_err(|_| invalid())?;
        value
            .as_object_mut()
            .ok_or_else(invalid)?
            .remove("operation_id");
        let (hash, intent) = digest(&value)?;
        if let Some(saved) = rows::find(&tx, &tenant, &actor.identity_id, own)? {
            authority::read(&tx, &actor, &saved)?;
            if saved.digest != hash || saved.record.command_type != scope {
                return Err(conflict());
            }
            // The first answer is final. Repeating it only reads it.
            if !self.authority_covers(
                &authority,
                &admission::owner_and_conversation_readers(&saved)?,
            ) {
                return Err(admission::authority_changed());
            }
            let result = rows::view(&tx, &actor, saved)?;
            actor_from_connection(&tx, credential)?;
            if let Some(peer) = peer {
                self.require_peer_source(&tx, peer, credential)?;
            }
            tx.commit().map_err(|_| Error::storage())?;
            return Ok(result);
        }
        // Offers and streams own their originals separately from control exchanges.
        // A decision cannot itself be a target, including an installed cancel receipt.
        let installed_command = native_command::get(&tx, &row.record.record_id)?;
        let installed_target = installed_command.is_some()
            || native_control::admission(&tx, &row.record.record_id)?.is_some();
        if native_control::decision(&tx, &row.record.record_id)?.is_some() {
            return Err(invalid());
        }
        let application_target = !installed_target
            && crate::operations::application::get(&tx, &row.record.record_id)?.is_some();
        let decision: bool = !installed_target
            && !application_target
            && tx
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM operation_decisions WHERE operation_record_id=?1)",
                    [&row.record.record_id],
                    |r| r.get(0),
                )
                .map_err(|_| Error::storage())?;
        if decision {
            return Err(invalid());
        }
        if let OperationAction::Reconcile {
            outcome,
            evidence_id,
            release: None,
            ..
        } = &action
        {
            id(evidence_id)?;
            if row.record.state.terminal() {
                if row.record.state != outcome.state() {
                    return Err(conflict());
                }
                // Like native commands, mounted application receipts cannot
                // acquire external evidence (record_transition_evidence).
                // Never consult historical SQL for these exact originals.
                if installed_command.is_some() || application_target {
                    return Err(Error::forbidden());
                }
                let attributed: bool = if installed_target {
                    native_control::attributed(
                        &tx,
                        &row.record.record_id,
                        evidence_id,
                        outcome.state(),
                    )?
                } else {
                    tx.query_row("SELECT EXISTS(SELECT 1 FROM operation_evidence WHERE observation_id=?1 AND operation_record_id=?2 AND outcome=?3 AND (?3!='completed' OR source_kind='local-state'))",params![evidence_id,row.record.record_id,outcome.state().as_str()],|r|r.get(0)).map_err(|_|Error::storage())?
                };
                if !attributed {
                    return Err(Error::forbidden());
                }
            }
        }
        // Reserve the decision identity before building the target event.
        // Both records commit together or disappear together on failure.
        let record = format!("opr_{}", uuid::Uuid::new_v4());
        if let Some(parent) = private_execution::sip::parent(&tx, &row.record.record_id)? {
            let until = actor
                .expires_at
                .min(actor_from_connection(&tx, credential)?.expires_at);
            if release {
                let release = private_execution::sip::custody::prepare(
                    &tx,
                    self,
                    &row.record.record_id,
                    &actor.credential_id,
                    native_control::Decision {
                        record: record.clone(),
                        command: scope.into(),
                        operation: own.to_string(),
                        digest: hash,
                        intent,
                        result: serde_json::Value::Null,
                    },
                )?;
                private_execution::sip::commit_if(
                    self,
                    tx,
                    &parent,
                    private_execution::sip::Action::Release(Box::new(release)),
                    || handoff_control::current(until, peer, None),
                )?;
                return Ok(rows::by_record(&c, &record)?.record);
            }
            if !matches!(action, OperationAction::Cancel { .. }) {
                return Err(Error::new(
                    "reconciliation-required",
                    "A private call needs attributed runtime observations",
                ));
            }
            let (state, disposition) =
                private_execution::sip::cancel_state(&tx, &row.record.record_id)?;
            let decision = native_control::Decision {
                record: record.clone(),
                command: scope.into(),
                operation: own.to_string(),
                digest: hash,
                intent,
                result: serde_json::json!({"target_operation_id":target,"state_at_decision":state,"disposition":disposition,"evidence_id":null}),
            };
            private_execution::sip::commit_if(
                self,
                tx,
                &parent,
                private_execution::sip::Action::Cancel(decision),
                || handoff_control::current(until, peer, None),
            )?;
            return Ok(rows::by_record(&c, &record)?.record);
        }
        if release {
            return Err(Error::new(
                "reconciliation-required",
                "Only a telephone call lost in a server restart can be released",
            ));
        }
        if let Some(original) = installed_command {
            if !matches!(action, OperationAction::Cancel { .. }) {
                return Err(Error::new(
                    "reconciliation-required",
                    "Native effects require attributed runtime observations",
                ));
            }
            let media = (row.native && !row.record.state.terminal() && original.dispatch.is_none())
                .then(|| native_command::Media::retired(&original, 0));
            let decision = native_command::Decision {
                id: record,
                operation: own.clone(),
                digest: hash,
                intent,
            };
            let until = actor
                .expires_at
                .min(actor_from_connection(&tx, credential)?.expires_at);
            return native_command::commit(
                self,
                tx,
                &row.record.record_id,
                native_command::Change::Cancel(decision),
                media,
                None,
                || handoff_control::current(until, peer, None),
            );
        }

        if installed_target {
            let (state, disposition) = if row.record.state.terminal() {
                (row.record.state, "already_terminal")
            } else if !matches!(action, OperationAction::Cancel { .. }) {
                return Err(Error::new(
                    "reconciliation-required",
                    "Native exchange requires attributed local runtime evidence",
                ));
            } else {
                let possible = row.record.effects.iter().any(|e| e.attempt != 0)
                    || private_execution::sip::outstanding(&tx, &row.record.record_id)?
                    || (row.native_provider
                        && private_execution::provider::spent(&tx, &row.record.record_id)?);
                let choice = native_control::cancel_outcome(
                    row.record.state,
                    possible,
                    native_control::reporting(&tx, &row.record.record_id)?,
                    row.record.operation_id == target.as_str() && actor.identity_id == row.owner,
                )?;
                (choice.state, choice.disposition)
            };
            let result = serde_json::json!({"target_operation_id":target,"state_at_decision":state,
                "disposition":disposition,"evidence_id":match &action{OperationAction::Reconcile{evidence_id,..}=>Some(evidence_id),_=>None}});
            let pending = native_control::settle(
                self,
                &tx,
                &row,
                None,
                Some(native_control::Decision {
                    record,
                    command: scope.into(),
                    operation: own.to_string(),
                    digest: hash,
                    intent,
                    result,
                }),
            )?;
            let expires = actor
                .expires_at
                .min(actor_from_connection(&tx, credential)?.expires_at);
            if let Some(peer) = peer {
                self.require_peer_source(&tx, peer, credential)?;
            }
            let result = pending.result();
            let stage = if scope == "operation.cancel" {
                "decision-cancel"
            } else {
                "decision-reconcile"
            };
            fault(&format!("{stage}:before-commit"), target);
            pending.commit(self, tx, || handoff_control::current(expires, peer, None))?;
            fault(&format!("{stage}:after-commit"), target);
            return Ok(result);
        }
        // Existing decision replay and journal-owned decisions returned above.
        // A terminal historical target must not allocate a new SQL receipt either.
        workers::require_standalone_movement(&tx, &row.record.command_type)?;
        crate::authority_facts::refuse_unowned_settlement(&tx)?;
        if row.record.state.terminal() && crate::operations::application::installed(&tx).is_some() {
            // The finished original belongs to its owner's journal. The answer
            // joins it there: SQL has neither its record nor its conversation.
            let result = serde_json::json!({"target_operation_id":target,"state_at_decision":row.record.state,
                "disposition":"already_terminal","evidence_id":match &action{OperationAction::Reconcile{evidence_id,..}=>Some(evidence_id),_=>None}});
            let until = actor
                .expires_at
                .min(actor_from_connection(&tx, credential)?.expires_at);
            if let Some(peer) = peer {
                self.require_peer_source(&tx, peer, credential)?;
            }
            return native_control::finish(
                self,
                tx,
                &row,
                native_control::Decision {
                    record,
                    command: scope.into(),
                    operation: own.to_string(),
                    digest: hash,
                    intent,
                    result,
                },
                || handoff_control::current(until, peer, None),
            );
        }
        let initial_revision = row.record.revision;
        let mut disposition = "already_terminal";
        if !row.record.state.terminal() {
            if !row.ledger && !row.native && !row.native_stream && !row.received_dtmf {
                return Err(Error::forbidden());
            }
            match &action {
                OperationAction::Cancel { .. } => {
                    if row.received_dtmf {
                        disposition = received_dtmf::cancel(&tx, &row, self, &record)?;
                    } else if row.initial_telephone {
                        disposition = initial_telephone::cancel(&tx, &row, self, &record)?;
                    } else if row.native_stream {
                        disposition = native_streams::cancel(&tx, &row, self, &record)?;
                    } else if row.native {
                        disposition = native_offers::cancel(&tx, &row, self, &record)?;
                    } else {
                        if row.native_handoff {
                            crate::runtime_membership::topology::attempts::recovery_worker(
                                &tx,
                                &row.record.record_id,
                            )?;
                        }
                        crate::operations::update_operation(
                            &tx,
                            crate::operations::Prior::cancelled(row.record.cancel_requested),
                            "UPDATE operations SET cancel_requested=1 WHERE record_id=?1",
                            [&row.record.record_id],
                        )?;
                        let handoff_started = row.native_handoff && tx.query_row("SELECT started FROM issued_native_handoffs WHERE operation_record_id=?1",[&row.record.record_id],|r|r.get::<_,bool>(0)).map_err(|_|Error::storage())?;
                        // ORCH-OPERATION/cancel-uncertain requires evidence. Absence of
                        // an effect row cannot prove an unknown attempt was never sent.
                        let next = if row.record.state == OperationState::Unknown
                            || handoff_started
                            || rows::unsettled(&tx, &row.record.record_id)?
                            || row.record.state == OperationState::Committing
                        {
                            if matches!(
                                row.record.state,
                                OperationState::Accepted | OperationState::Ready
                            ) {
                                rows::change(&tx, &row, OperationState::Interrupted, None, self)?;
                                row = rows::by_record(&tx, &row.record.record_id)?;
                            }
                            OperationState::Unknown
                        } else {
                            OperationState::Cancelled
                        };
                        if row.record.state == OperationState::Unknown {
                            // A repeated unknown observation advances the revision
                            // even when there is no subsequent state transition.
                            effects::touch_linked(
                                &tx,
                                &row.record.record_id,
                                self,
                                crate::now(),
                                Some(&record),
                            )?;
                            row = rows::by_record(&tx, &row.record.record_id)?;
                        }
                        if next == OperationState::Cancelled
                            && !(row.native_handoff
                                && crate::runtime_membership::topology::attempts::owns(
                                    &tx,
                                    &row.record.record_id,
                                )?)
                        {
                            tx.execute("UPDATE operation_effects SET state='cancelled' WHERE operation_record_id=?1 AND state='prepared'",[&row.record.record_id]).map_err(|_|Error::storage())?;
                        }
                        rows::change_linked(&tx, &row, next, None, self, Some(&record))?;
                        workers::invalidate(&tx, &row.record.record_id)?;
                        disposition = if next == OperationState::Cancelled {
                            "cancelled_before_commit"
                        } else {
                            "reconciliation_required"
                        };
                    }
                }
                OperationAction::Reconcile {
                    outcome,
                    evidence_id,
                    ..
                } => {
                    if row.initial_telephone
                        || row.received_dtmf
                        || row.native
                        || row.native_stream
                        || (row.native_consultation || row.native_provider)
                        || (row.native_return || row.native_handoff || row.native_replacement)
                        || admission::candidate_row(&row)?
                    {
                        return Err(Error::new(
                            "reconciliation-required",
                            "Native exchange requires attributed local runtime evidence",
                        ));
                    }
                    id(evidence_id)?;
                    if !matches!(
                        row.record.state,
                        OperationState::Unknown | OperationState::Interrupted
                    ) {
                        return Err(conflict());
                    }
                    let evidence:Option<(u64,u64,String,String,Option<String>)>=tx.query_row("SELECT operation_revision,worker_generation,outcome,source_kind,completion_json FROM operation_evidence WHERE observation_id=?1 AND operation_record_id=?2",params![evidence_id,row.record.record_id],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?))).optional().map_err(|_|Error::storage())?;
                    let (revision, generation, expected, source, completion) =
                        evidence.ok_or_else(Error::forbidden)?;
                    if revision != row.record.revision
                        || generation != row.generation
                        || expected != outcome.state().as_str()
                    {
                        return Err(conflict());
                    }
                    let result = if *outcome == ReconcileOutcome::Completed {
                        if source != "local-state"
                            || row
                                .record
                                .effects
                                .iter()
                                .any(|e| e.state != EffectState::Confirmed)
                        {
                            return Err(conflict());
                        }
                        let result: TransitionCompletion =
                            serde_json::from_str(completion.as_deref().ok_or_else(conflict)?)
                                .map_err(|_| Error::storage())?;
                        workers::completion_authority(&tx, &row, &result, self)?;
                        // Completion must not revive a removed or re-admitted participant epoch.
                        let changed:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM operation_members m JOIN participants p ON p.participant_id=m.participant_id JOIN identities i ON i.id=p.identity_id WHERE m.operation_record_id=?1 AND (p.active=0 OR p.membership_epoch!=m.membership_epoch OR i.revoked=1))",[&row.record.record_id],|r|r.get(0)).map_err(|_|Error::storage())?;
                        if changed {
                            return Err(Error::forbidden());
                        }
                        Some(serde_json::to_value(result).map_err(|_| Error::storage())?)
                    } else {
                        if rows::unsettled(&tx, &row.record.record_id)? {
                            return Err(Error::new("reconciliation-required","Submitted effects require attributed settlement or confirmed compensation"));
                        }
                        None
                    };
                    rows::change_linked(&tx, &row, outcome.state(), result, self, Some(&record))?;
                    workers::invalidate(&tx, &row.record.record_id)?;
                    disposition = "reconciled";
                }
                _ => return Err(invalid()),
            }
        }
        capacity(&tx, self, 1)?;
        let final_row = rows::by_record(&tx, &row.record.record_id)?;
        let result = serde_json::json!({"target_operation_id":target,"state_at_decision":final_row.record.state,"disposition":disposition,"evidence_id":match &action {OperationAction::Reconcile{evidence_id,..}=>Some(evidence_id),_=>None}});
        crate::operations::namespace::insert!(
            tx,
            "digest,command_type,conversation_id,session_id,intent_json,state,result_json,created_at,updated_at",
            "?5,?6,?7,?8,?9,'completed',?10,?11,?11",
            params![record,tenant,actor.identity_id,own,hash,scope,row.record.conversation_id,row.record.session_id,intent,result.to_string(),crate::now()],
        )?;
        tx.execute(
            "INSERT INTO operation_decisions VALUES(?1,?2,?3)",
            params![
                record,
                row.record.record_id,
                if scope == "operation.cancel" {
                    "cancel"
                } else {
                    "reconcile"
                }
            ],
        )
        .map_err(|_| Error::storage())?;
        if final_row.record.revision == initial_revision {
            rows::event(&tx, &record, "operation_decision", self)?;
        }
        actor_from_connection(&tx, credential)?;
        let result = rows::by_record(&tx, &record)?.record;
        let stage = if scope == "operation.cancel" {
            "decision-cancel"
        } else {
            "decision-reconcile"
        };
        if let Some(peer) = peer {
            self.require_peer_source(&tx, peer, credential)?;
        }
        fault(&format!("{stage}:before-commit"), target);
        tx.commit().map_err(|_| Error::storage())?;
        fault(&format!("{stage}:after-commit"), target);
        Ok(result)
    }
    /// Explicit retention maintenance. Closed state alone is not permission to erase
    /// unresolved effects; keep digests and scope tombstones permanently.
    pub fn purge_transition_results(&self, limit: u32) -> Result<u32> {
        self.purge_transition_results_before(crate::now() - 30 * 86400, limit)
    }

    fn purge_transition_results_before(&self, cutoff: i64, limit: u32) -> Result<u32> {
        let kind = admission::BatchKind::Purge { cutoff };
        let (ids, authority) = self.transition_batch_authority(kind, limit)?;
        let mut c = self.connection()?;
        c.bind_available_mutation_authority(self, &authority)?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        let rows = self.transition_batch_rows(&tx, kind, &ids, &authority)?;
        for row in &rows {
            tx.execute("UPDATE operations SET intent_json=NULL,result_json=NULL,tombstoned=1 WHERE record_id=?1", [&row.id]).map_err(|_| Error::storage())?;
        }
        let count = rows.len() as u32;
        tx.commit().map_err(|_| Error::storage())?;
        Ok(count)
    }
}
