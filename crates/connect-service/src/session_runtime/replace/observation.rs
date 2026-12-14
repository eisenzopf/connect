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
    ),
    Stored(Box<DurableRecord>),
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
                        source: ReplaySource::Live(entry.slot, id, entry.named.clone()),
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
        let Some(observation) = self.observe_operation(key)? else {
            return Ok(None);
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

impl<S: DurableSink, M: ReplaceMedia> Replacer<S, M> {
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
        self.observed_record(replay, key, permitted, false)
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
        let record = match &replay.source {
            ReplaySource::Live(slot, id, named) => {
                if cancel && !self.cancel_record(*slot, id, permitted) {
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
        };
        (record.record_id == permitted)
            .then_some(record)
            .ok_or_else(Error::forbidden)
    }
}

impl ReplacementObservation {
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
