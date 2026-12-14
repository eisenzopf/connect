//! A short owner lookup copies only the facts needed for authorization.
//! The caller drops the index lock before any credential or durable read.
use super::*;
use crate::session_runtime::durable_sink::ReplacementAuthority;
use connect_protocol::{Error, Result};
use connect_store::{RuntimeReplacement, RuntimeTarget};

fn resources(
    key: &OperationKey,
    accepted: &AcceptedRef,
    conversation: Option<&str>,
    session: Option<&str>,
    connection: Option<&str>,
    authority: Option<&ReplacementAuthority>,
) -> Result<RuntimeReplacement> {
    let source = authority.ok_or_else(Error::forbidden)?;
    if &accepted.key != key
        || accepted.record_id.is_empty()
        || connection != Some(source.source_connection_id.as_str())
    {
        return Err(Error::forbidden());
    }
    Ok(RuntimeReplacement {
        tenant: key.tenant.clone(),
        owner: key.owner.clone(),
        durable_keys: (key.keys.tenant, key.keys.principal),
        operation: key.operation.clone(),
        record: accepted.record_id.clone(),
        conversation: conversation.ok_or_else(Error::forbidden)?.to_owned(),
        session: session.ok_or_else(Error::forbidden)?.to_owned(),
        source: source.source_connection_id.clone(),
        retained: source.retained_connection_id.clone(),
        candidate: source.candidate_connection_id.clone(),
        participant: source.actor_participant_id.clone(),
        epoch: source.actor_epoch,
        initiator: source.initiator_identity.clone(),
        retained_owner: source.retained_identity.clone(),
        target: None,
    })
}

fn recovered(key: &OperationKey, saved: &DurableRecord) -> Result<RuntimeReplacement> {
    resources(
        key,
        &saved.accepted,
        saved.conversation_id.as_deref(),
        saved.session_id.as_deref(),
        saved.connection_id.as_deref(),
        saved.authority.as_ref(),
    )
}

fn accepted(key: &OperationKey, live: &Live) -> Result<RuntimeReplacement> {
    let accepted = live
        .accepted
        .as_ref()
        .ok_or_else(|| Error::new("authority-busy", "Replacement admission is pending"))?;
    resources(
        key,
        accepted,
        Some(&live.record.conversation),
        Some(&live.record.session),
        live.record.connection.as_deref(),
        live.record.authority.as_ref(),
    )
}

impl<S: DurableSink, M: ReplaceMedia> Replacer<S, M> {
    /// A delayed role observation may only affect the exact slot and
    /// physical generation admitted by the native media registry.
    pub(crate) fn role_changed_at(
        &self,
        connection: &ConnectionId,
        conversation: &str,
        revision: u64,
        role: &str,
        expected: Option<(SlotRef, u64)>,
    ) {
        if !self
            .owner
            .project_role_revision_at(connection, conversation, revision, role, expected)
        {
            return;
        }
        let moving = self.carriers.lock().moving(connection);
        for (original, slot, participant) in moving {
            if expected.is_some_and(|(observed, _)| observed != slot) {
                continue;
            }
            self.carriers.deliver(
                slot,
                OwnerEvent::RoleChanged {
                    original: original.as_str().to_owned(),
                    participant: participant.as_str().to_owned(),
                    role: role.to_owned(),
                },
            );
        }
    }

    /// No matching owner is distinct from a record whose scope is missing.
    /// Missing scope never falls back to a different operation store.
    pub(crate) fn operation_resources(
        &self,
        key: &OperationKey,
    ) -> Result<Option<RuntimeReplacement>> {
        let original = key.replacement_id().ok_or_else(Error::forbidden)?;
        if let Some(entry) = self.carriers.lock().get(&original) {
            if &entry.record.key != key {
                return Err(Error::forbidden());
            }
            let scope = match entry.replayed.as_ref().or(entry.finished.as_ref()) {
                Some(saved) => recovered(key, saved),
                None => accepted(key, entry),
            };
            return scope.map(Some);
        }
        self.stored(key)
            .map_err(|_| Error::storage())?
            .as_ref()
            .map(|saved| recovered(key, saved))
            .transpose()
    }

    /// A target must name the exact live accepted operation. Replay and
    /// restart are status-only, even if a caller retained the old record ID.
    pub(crate) fn target_resources(&self, record: &str) -> Result<RuntimeReplacement> {
        let live = self.carriers.lock();
        let (_, entry) = live.target(record).ok_or_else(Error::forbidden)?;
        if !entry.prepared {
            return Err(Error::forbidden());
        }
        let target = entry.target.as_ref().ok_or_else(Error::forbidden)?;
        let mut original = accepted(&entry.record.key, entry)?;
        original.target = Some(RuntimeTarget {
            runtime_connection_id: entry.new.as_str().to_owned(),
            endpoint: target.endpoint_id.clone(),
            endpoint_revision: target.endpoint_revision,
            device: target.device_id.clone(),
            route_owner: target.route_owner_id.clone(),
            generation: entry
                .scope
                .native
                .as_ref()
                .map(|plan| plan.endpoint.clone()),
            transport: target.transport.clone(),
            controller: entry.credential.clone(),
            controller_witness: entry
                .scope
                .native
                .as_ref()
                .and_then(|p| p.credential.controller.clone()),
            expires_at: entry.credential_expires_at.ok_or_else(Error::forbidden)?,
        });
        Ok(original)
    }
}

/// Classification is never permission. Keep this exact command observation
/// beside the new grant until reply. A cold replay reads the durable record
/// once. A live reply resolves the latest state of the same accepted record.
pub(crate) struct CommandReplay {
    pub(crate) scope: RuntimeReplacement,
    digest: String,
    source: ReplaySource,
}

enum ReplaySource {
    Live(
        SlotRef,
        OriginalId,
        crate::session_runtime::replace_submit::Named,
    ),
    Stored(Box<DurableRecord>),
}

impl<S: DurableSink, M: ReplaceMedia> Replacer<S, M> {
    /// Called on a blocking lane before resolving the source attachment. After
    /// publication or restart, the old attachment is normally gone.
    pub(crate) fn command_replay(
        &self,
        key: &OperationKey,
        command: &connect_protocol::transitions::TransitionCommand,
    ) -> Result<Option<CommandReplay>> {
        let id = key.replacement_id().ok_or_else(Error::forbidden)?;
        {
            let live = self.carriers.lock();
            if let Some(entry) = live.get(&id) {
                if &entry.record.key != key {
                    return Err(Error::forbidden());
                }
                if let Some(refused) = entry.accept_refused {
                    return Err(crate::session_runtime::replace_submit::refusal(refused));
                }
                let scope = match entry.replayed.as_ref().or(entry.finished.as_ref()) {
                    Some(saved) if saved.digest != entry.record.digest => {
                        return Err(Error::forbidden())
                    }
                    Some(saved) => recovered(key, saved)?,
                    None => accepted(key, entry)?,
                };
                return Ok(Some(CommandReplay {
                    scope,
                    digest: entry.record.digest.clone(),
                    source: ReplaySource::Live(entry.slot, id, entry.named.clone()),
                }));
            }
        }
        let Some(record) = self.stored(key).map_err(|_| Error::storage())? else {
            return Ok(None);
        };
        let scope = recovered(key, &record)?;
        // Interrupted is the sole restart outcome that may be re-admitted.
        // The later writer also checks the digest and exact original scope
        // before advancing its accepted revision. Unknown is never retried.
        if record.state == DurableState::Failed
            && record.outcome == Some(Finish::Interrupted)
            && record.digest == crate::session_runtime::replace_submit::digest(command)?
            && self.owner.attached(&scope.source).is_some_and(|source| {
                source.membership_epoch == Some(scope.epoch)
                    && *source.identity == *scope.owner
                    && *source.conversation == *scope.conversation
            })
        {
            return Ok(None);
        }
        Ok(Some(CommandReplay {
            scope,
            digest: record.digest.clone(),
            source: ReplaySource::Stored(Box::new(record)),
        }))
    }

    pub(crate) fn replay_record(
        &self,
        replay: &CommandReplay,
        key: &OperationKey,
        command: &connect_protocol::transitions::TransitionCommand,
        permitted: &str,
    ) -> Result<connect_protocol::transitions::OperationRecord> {
        use crate::session_runtime::replace_submit as submit;
        let scope = &replay.scope;
        if scope.record != permitted
            || scope.operation != command.operation_id
            || key.operation != command.operation_id
            || scope.tenant != key.tenant
            || scope.owner != key.owner
            || scope.durable_keys != (key.keys.tenant, key.keys.principal)
        {
            return Err(Error::forbidden());
        }
        if replay.digest != submit::digest(command)? {
            return Err(submit::refusal(ReplaceRefusal::Conflict));
        }
        let record = match &replay.source {
            ReplaySource::Live(slot, id, named) => {
                // Missing status alone defaults to Accepted. Require the
                // matching view afterwards so an eviction cannot regress a
                // published or settled command to Accepted.
                match self.status(*slot, id) {
                    ReplaceStatus::Finished(done) => submit::stored_record(&scope.operation, &done),
                    status => {
                        let view = self.view(*slot, id).ok_or_else(Error::forbidden)?;
                        submit::live_record(&scope.operation, named, &view, &status)
                    }
                }
            }
            ReplaySource::Stored(record) => submit::stored_record(&scope.operation, record),
        };
        (record.record_id == permitted)
            .then_some(record)
            .ok_or_else(Error::forbidden)
    }
}
