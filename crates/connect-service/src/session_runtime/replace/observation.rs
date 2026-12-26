//! Carry one exact original through classification, authorization and reply.
use super::peer::{accepted, recovered};
use super::*;
use crate::session_runtime::{durable_binding::DurableBinding, offer_journal};
use connect_protocol::{Error, Result};
use connect_store::RuntimeReplacement;

/// An operation ID is unique across commands for this durable principal.
/// The variant selects the new grant to request, never permission itself.
pub(crate) enum RuntimeObservation {
    Replacement(ReplacementObservation),
    Offer(offer_journal::Observation),
    SessionEnd(Box<crate::session_runtime::ending::Observation>),
}

pub(crate) trait Lookup: DurableSink {
    /// Check the committed private retirement index before any retained
    /// live receipt. Maintenance never turns this into a SQLite read.
    fn expired(&self, _key: &OperationKey) -> Result<Option<ReplacementObservation>> {
        Ok(None)
    }

    /// No live replacement. Check other owners before asking the journal.
    fn lookup(&self, key: &OperationKey) -> Result<Option<RuntimeObservation>>;
}

impl<M: ReplaceMedia> Replacer<DurableBinding, M> {
    pub(crate) fn offers(&self) -> &offer_journal::Operations {
        &self.carriers.sink.offers
    }
}

/// Classification is never permission. Keep this exact command observation
/// beside the new grant until reply. A cold replay reads the durable record
/// once. A live reply resolves the latest state of the same accepted record.
pub(crate) struct ReplacementObservation {
    pub(crate) scope: RuntimeReplacement,
    pub(crate) video: Option<Arc<connect_durable::VideoReservation>>,
    digest: String,
    source: ReplaySource,
}

enum ReplaySource {
    Live(
        SlotRef,
        OriginalId,
        crate::session_runtime::replace_submit::Named,
        u64, // Re-admission of an interrupted target advances this revision.
    ),
    Stored(Box<DurableRecord>),
    Expired,
}

impl<S: Lookup, M: ReplaceMedia> Replacer<S, M> {
    /// One snapshot per request, always on a blocking lane. No durable
    /// read for a live original. A stored result travels with its scope
    /// through fresh authorization and is never reused across requests.
    pub(crate) fn classify_operation(
        &self,
        key: &OperationKey,
    ) -> Result<Option<RuntimeObservation>> {
        let id = key.replacement_id().ok_or_else(Error::forbidden)?;
        if let Some(expired) = self.carriers.sink.expired(key)? {
            return Ok(Some(RuntimeObservation::Replacement(expired)));
        }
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
                let revision = entry
                    .accepted
                    .as_ref()
                    .or_else(|| entry.replayed.as_ref().map(|r| &r.accepted))
                    .ok_or_else(Error::forbidden)?
                    .accepted_revision;
                return Ok(Some(RuntimeObservation::Replacement(
                    ReplacementObservation {
                        scope,
                        video: entry
                            .replayed
                            .as_ref()
                            .or(entry.finished.as_ref())
                            .map_or(entry.record.authority.as_ref(), |saved| {
                                saved.authority.as_ref()
                            })
                            .and_then(|authority| authority.video.clone()),
                        digest: entry.record.digest.clone(),
                        source: ReplaySource::Live(entry.slot, id, entry.named.clone(), revision),
                    },
                )));
            }
        }
        self.carriers.sink.lookup(key)
    }

    pub(crate) fn observe_operation(
        &self,
        key: &OperationKey,
    ) -> Result<Option<ReplacementObservation>> {
        match self.classify_operation(key)? {
            Some(RuntimeObservation::Replacement(original)) => Ok(Some(original)),
            Some(RuntimeObservation::Offer(_) | RuntimeObservation::SessionEnd(_)) => Err(
                crate::session_runtime::replace_submit::refusal(ReplaceRefusal::Conflict),
            ),
            None => Ok(None),
        }
    }

    /// Called on a blocking lane before resolving the source attachment. After
    /// publication or restart, the old attachment is normally gone.
    pub(crate) fn command_replay(
        &self,
        key: &OperationKey,
        command: &connect_protocol::transitions::TransitionCommand,
    ) -> Result<Option<ReplacementObservation>> {
        let observation = match self.observe_operation(key) {
            Ok(Some(observation)) => observation,
            Ok(None) => return Ok(None),
            Err(error) => {
                // Signed and HTTP callers check current replacement rights
                // before classification. Without the original acknowledgment
                // we cannot authorize a reply. An exact duplicate may wake
                // the lane that retains the original commit guard and job.
                if error.code == "authority-busy" && key.operation == command.operation_id {
                    let id = key.replacement_id().ok_or_else(Error::forbidden)?;
                    let digest = crate::session_runtime::replace_submit::digest(command)?;
                    let live = self.carriers.lock();
                    if let Some(entry) = live.get(&id).filter(|entry| {
                        !entry.accept_settled
                            && entry.reservation.is_some()
                            && &entry.record.key == key
                            && entry.record.digest == digest
                    }) {
                        self.owner.wake_reservation(entry.slot, &id);
                    }
                }
                return Err(error);
            }
        };
        let ReplaySource::Stored(record) = &observation.source else {
            return Ok(Some(observation));
        };
        let scope = &observation.scope;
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
        Ok(Some(observation))
    }
}

impl<S: Lookup, M: ReplaceMedia> Replacer<S, M> {
    pub(crate) fn replay_record(
        &self,
        replay: &ReplacementObservation,
        key: &OperationKey,
        command: &connect_protocol::transitions::TransitionCommand,
        permitted: &str,
    ) -> Result<connect_protocol::transitions::OperationRecord> {
        use crate::session_runtime::replace_submit as submit;
        if key.operation != command.operation_id {
            return Err(Error::forbidden());
        }
        replay.check(key, permitted)?;
        if replay.digest != submit::digest(command)? {
            return Err(submit::refusal(ReplaceRefusal::Conflict));
        }
        let result = self.observed_record(replay, key, permitted, false)?;
        // Only an authorized replay of the same command can wake an
        // outstanding finish in an otherwise idle installation. A status
        // query, a stale admission or a changed digest cannot do so.
        if let ReplaySource::Live(slot, id, _, revision) = &replay.source {
            let mut live = self.carriers.lock();
            if let Some(entry) = live.get_mut(id).filter(|entry| {
                entry.slot == *slot
                    && entry.record.digest == replay.digest
                    && entry.accepted.as_ref().is_some_and(|accepted| {
                        accepted.key == *key
                            && accepted.record_id == permitted
                            && accepted.accepted_revision == *revision
                    })
            }) {
                entry.resume_finish();
            }
        }
        Ok(result)
    }

    /// Stage the request without changing a live Session. The publication
    /// closure cannot address a replacement that reuses the same slot.
    pub(crate) fn prepare_cancel(
        self: &Arc<Self>,
        replay: &ReplacementObservation,
        key: &OperationKey,
        permitted: &str,
    ) -> Result<(
        connect_protocol::transitions::OperationRecord,
        super::decisions::Signal,
    )> {
        use connect_protocol::transitions::OperationState as State;
        let mut target = self.observed_record(replay, key, permitted, false)?;
        let ReplaySource::Live(slot, id, _, revision) = &replay.source else {
            return Ok((target, decisions::Signal::settled()));
        };
        if target.state.terminal() || target.state == State::Unknown {
            return Ok((target, decisions::Signal::settled()));
        }
        let (slot, id, record, revision) = (*slot, id.clone(), permitted.to_owned(), *revision);
        let (observed, checked_id, checked_record) = (self.clone(), id.clone(), record.clone());
        let state = target.state;
        let pending = target.cancel_requested;
        let request = matches!(state, State::Accepted | State::Preparing) && !pending;
        target.cancel_requested |= request;
        let owner = self.clone();
        let signal = decisions::Signal::new(
            move || {
                observed.still_observed(
                    slot,
                    &checked_id,
                    &checked_record,
                    revision,
                    state,
                    pending,
                )
            },
            move || {
                if request {
                    // A cut or retirement since the write fence can no longer
                    // be stopped. It governs the target's eventual outcome.
                    owner.cancel_record(slot, &id, &record, revision);
                }
            },
        );
        Ok((target, signal))
    }

    /// A status record with the live facts it describes. The move can finish
    /// between the two reads. Its facts are then sealed in the finished
    /// record, so a record from before that never leaves without them.
    pub(crate) fn observed_with<T>(
        &self,
        replay: &ReplacementObservation,
        key: &OperationKey,
        permitted: &str,
        live: impl FnOnce() -> Option<T>,
    ) -> Result<(connect_protocol::transitions::OperationRecord, Option<T>)> {
        use connect_protocol::transitions::OperationState;
        let record = self.observed_record(replay, key, permitted, false)?;
        let live = live();
        if live.is_none()
            && matches!(
                record.state,
                OperationState::Preparing | OperationState::Ready | OperationState::Committing
            )
        {
            return Ok((self.observed_record(replay, key, permitted, false)?, None));
        }
        Ok((record, live))
    }

    pub(crate) fn observed_record(
        &self,
        replay: &ReplacementObservation,
        key: &OperationKey,
        permitted: &str,
        cancel: bool,
    ) -> Result<connect_protocol::transitions::OperationRecord> {
        use crate::session_runtime::replace_submit as submit;
        replay.check(key, permitted)?;
        let scope = &replay.scope;
        let mut record = match &replay.source {
            ReplaySource::Live(slot, id, named, revision) => {
                if cancel && !self.cancel_record(*slot, id, permitted, *revision) {
                    // A closed Session can still have a committed receipt.
                    // Confirm that receipt without addressing a reused slot.
                    let (view, status) =
                        self.view_status(*slot, id).ok_or_else(Error::forbidden)?;
                    if view.record_id != permitted
                        || !matches!(
                            status,
                            ReplaceStatus::Finished(_) | ReplaceStatus::Committing
                        )
                    {
                        return Err(Error::forbidden());
                    }
                }
                let (view, status) = self.view_status(*slot, id).ok_or_else(|| {
                    Error::new("authority-busy", "Replacement observation expired")
                })?;
                match status {
                    ReplaceStatus::Finished(done) => submit::stored_record(&scope.operation, &done),
                    status => submit::live_record(&scope.operation, named, &view, &status),
                }
            }
            ReplaySource::Stored(record) => submit::stored_record(&scope.operation, record),
            ReplaySource::Expired => return Err(submit::refusal(ReplaceRefusal::Gone)),
        };
        // Classification can precede a maintenance commit while the
        // caller obtains a grant. A cached terminal observation cannot
        // disclose payload after the ordered writer retires the receipt.
        if record.state.terminal() {
            if let Some(retired) = self.carriers.sink.expired(key)? {
                retired.check(key, permitted)?;
                return Err(submit::refusal(ReplaceRefusal::Gone));
            }
        }
        if record.state == connect_protocol::transitions::OperationState::Unknown {
            record.custody = self.carriers.custody(&record.record_id)?;
        }
        (record.record_id == permitted)
            .then_some(record)
            .ok_or_else(Error::forbidden)
    }
}

impl ReplacementObservation {
    pub(crate) fn expired(
        key: &OperationKey,
        record: &str,
        witness: &connect_durable::ExpiredReplacement,
    ) -> Result<Self> {
        let source = &witness.source;
        Ok(Self {
            scope: super::peer::resources(
                key,
                record,
                Some(&source.conversation_id),
                Some(&source.session_id),
                source.connection_id.as_deref(),
                source.replacement(),
            )?,
            video: None,
            digest: hex::encode(witness.digest),
            source: ReplaySource::Expired,
        })
    }

    pub(crate) fn stored(key: &OperationKey, record: DurableRecord) -> Result<Self> {
        Ok(Self {
            scope: recovered(key, &record)?,
            video: record.authority.as_ref().and_then(|a| a.video.clone()),
            digest: record.digest.clone(),
            source: ReplaySource::Stored(Box::new(record)),
        })
    }

    fn check(&self, key: &OperationKey, permitted: &str) -> Result<()> {
        let scope = &self.scope;
        if scope.record != permitted
            || scope.operation != key.operation
            || scope.tenant != key.tenant
            || scope.owner != key.owner
            || scope.durable_keys != (key.keys.tenant, key.keys.principal)
        {
            return Err(Error::forbidden());
        }
        Ok(())
    }
}
