//! D6: `connection.replace` owned by the Session runtime.
//!
//! Admission, authorization, capture, preparation, the cut and old-receiver
//! retirement are decided in memory by the owner. The only durable writes go
//! through [`DurableSink`]: the accepted record (the owner's `RecordIntent`),
//! a Committing attempt immediately before the signed takeover is sent to the
//! devices, and the finished record with its journal entries (the owner's
//! `Settle`). Status reports the move done only once that finish committed.
//!
//! Authorization is granted from owner state at admission. One fresh durable
//! check runs at the switch, and only when the credential may have been
//! revoked by another process ([`ReplaceGrant::revocable_elsewhere`]).
use super::durable_sink::{
    Accept, AcceptRecord, AcceptedRef, DurableError, DurableRecord, DurableSink, DurableState,
    ExternalAttempt, Finish, JournalNote, OperationKey,
};
use super::{Admitted, Carriers, DurableOutcome, SessionRuntime};
use connect_session_runtime::{
    ConnectionId, CutOutcome, CutPlan, Effect, MoveError, MoveRequest, MoveVariant, OriginalId,
    ParticipantId, ReceiptState, SlotRef, TrackKey,
};
use std::collections::{BTreeSet, HashMap};
use std::sync::{Arc, Mutex, OnceLock, Weak};

/// Media and notification work, carried by the rvoip adapter. Every method
/// enqueues and returns.
pub(crate) trait ReplaceMedia: Send + Sync + 'static {
    /// Prepare, discard, drain, retire and fence effects.
    fn media(&self, slot: SlotRef, effect: Effect);
    /// Send the signed takeover and apply this exact plan; report the
    /// physical result with [`Replacer::complete_cut`].
    fn cut(&self, slot: SlotRef, plan: CutPlan);
    fn notice(&self, slot: SlotRef, effect: Effect);
}

/// The one fresh durable permission check at the switch.
pub(crate) trait FreshAuthority: Send + Sync + 'static {
    fn still_authorized(&self, credential: &str) -> bool;
}

/// What the service already holds in memory about the submitter.
#[derive(Clone, Debug)]
pub(crate) struct ReplaceGrant {
    pub(crate) credential: String,
    /// The authenticated identity.
    pub(crate) identity: String,
    /// The credential's scope includes `connection.replace`.
    pub(crate) may_replace: bool,
    /// The identity that owns the participant being moved.
    pub(crate) participant_identity: String,
    /// The identity that owns the target endpoint.
    pub(crate) target_identity: String,
    /// Another process may revoke this credential (shared installation).
    pub(crate) revocable_elsewhere: bool,
}

#[derive(Clone, Debug)]
pub(crate) struct ReplaceSubmit {
    pub(crate) key: OperationKey,
    pub(crate) digest: String,
    pub(crate) conversation: String,
    pub(crate) session: String,
    pub(crate) intent_json: String,
    pub(crate) participant: ParticipantId,
    pub(crate) old: ConnectionId,
    pub(crate) new: ConnectionId,
    pub(crate) required: Vec<TrackKey>,
    /// Milliseconds from now.
    pub(crate) within: u64,
    /// Participant identities that receive the finished journal entry.
    pub(crate) recipients: Vec<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ReplaceRefusal {
    Forbidden,
    Conflict,
    Busy,
    Invalid,
    Stopped,
}

/// The status a client may see.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum ReplaceStatus {
    Accepted,
    Preparing,
    /// The switch is decided or applied; the finish has not committed yet.
    Committing,
    Finished(DurableRecord),
}

struct Live {
    record: AcceptRecord,
    credential: String,
    fresh_at_switch: bool,
    recipients: Vec<String>,
    accepted: Option<AcceptedRef>,
    /// The durable store already held this command (for example from before
    /// a restart). The live move is cancelled and this record answers.
    replayed: Option<DurableRecord>,
    finished: Option<DurableRecord>,
    result_json: Option<String>,
}

/// The carriers of runtime-owned replaces.
pub(crate) struct ReplaceCarriers<S: DurableSink, M: ReplaceMedia> {
    sink: Arc<S>,
    media: Arc<M>,
    fresh: Arc<dyn FreshAuthority>,
    owner: OnceLock<Weak<SessionRuntime>>,
    live: Mutex<HashMap<OriginalId, Live>>,
}

impl<S: DurableSink, M: ReplaceMedia> ReplaceCarriers<S, M> {
    pub(crate) fn new(sink: Arc<S>, media: Arc<M>, fresh: Arc<dyn FreshAuthority>) -> Arc<Self> {
        Arc::new(Self {
            sink,
            media,
            fresh,
            owner: OnceLock::new(),
            live: Mutex::new(HashMap::new()),
        })
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<OriginalId, Live>> {
        self.live.lock().unwrap_or_else(|p| p.into_inner())
    }

    fn owner(&self) -> Option<Arc<SessionRuntime>> {
        self.owner.get().and_then(Weak::upgrade)
    }

    fn finish(&self, original: &OriginalId, outcome: Finish) -> DurableOutcome {
        let (accepted, recipients) = {
            let live = self.lock();
            let Some(entry) = live.get(original) else {
                return DurableOutcome::Committed;
            };
            if entry.finished.is_some() || entry.replayed.is_some() {
                return DurableOutcome::Committed;
            }
            let Some(accepted) = entry.accepted.clone() else {
                // Never accepted: nothing durable to finish.
                return DurableOutcome::Committed;
            };
            (accepted, entry.recipients.clone())
        };
        let body = match &outcome {
            Finish::Completed { result_json } => result_json.clone(),
            Finish::Failed { code } => serde_json::json!({ "code": code }).to_string(),
            Finish::Cancelled | Finish::Unknown => "{}".into(),
        };
        let journal: Vec<JournalNote> = recipients
            .into_iter()
            .map(|recipient| JournalNote {
                recipient,
                kind: "operation_updated",
                body_json: body.clone(),
                membership: None,
            })
            .collect();
        match self.sink.finish(&accepted, &outcome, &journal) {
            Ok(record) => {
                if let Some(entry) = self.lock().get_mut(original) {
                    entry.finished = Some(record);
                }
                DurableOutcome::Committed
            }
            Err(DurableError::Unknown) => DurableOutcome::Unknown,
            Err(_) => DurableOutcome::Refused,
        }
    }
}

fn finish_for(state: &ReceiptState, result_json: Option<String>) -> Finish {
    match state {
        ReceiptState::Published { .. } => Finish::Completed {
            result_json: result_json.unwrap_or_else(|| "{}".into()),
        },
        ReceiptState::Cancelled => Finish::Cancelled,
        ReceiptState::Expired => Finish::expired(),
        ReceiptState::Revoked => Finish::Failed {
            code: "revoked".into(),
        },
        ReceiptState::Refused(code) => Finish::Failed {
            code: (*code).into(),
        },
        ReceiptState::Uncertain => Finish::Unknown,
        ReceiptState::Accepted | ReceiptState::Preparing | ReceiptState::Publishing => {
            Finish::Unknown
        }
    }
}

impl<S: DurableSink, M: ReplaceMedia> Carriers for ReplaceCarriers<S, M> {
    fn media(&self, slot: SlotRef, effect: Effect) {
        self.media.media(slot, effect);
    }

    fn cut(&self, slot: SlotRef, plan: CutPlan) {
        // Committing and the takeover attempt are durable before anything is
        // sent; the fresh check, when needed, runs in the same blocking step.
        let original = plan.original.clone();
        let (accepted, credential, fresh) = {
            let live = self.lock();
            match live.get(&original) {
                Some(entry) => (
                    entry.accepted.clone(),
                    entry.credential.clone(),
                    entry.fresh_at_switch,
                ),
                None => (None, String::new(), false),
            }
        };
        let sink = self.sink.clone();
        let media = self.media.clone();
        let authority = self.fresh.clone();
        let owner = self.owner.get().cloned();
        let attempt = ExternalAttempt {
            id: format!("{}:takeover:{}", original, plan.route_generation),
            provider: "device-takeover",
            idempotency_key: format!("{}:{}", original, plan.route_generation),
        };
        let send = move || {
            let allowed = !fresh || authority.still_authorized(&credential);
            let recorded = allowed
                && accepted
                    .as_ref()
                    .is_some_and(|a| sink.begin_external(a, &attempt).is_ok());
            if recorded {
                media.cut(slot, plan);
            } else if let Some(owner) = owner.and_then(|w| w.upgrade()) {
                // Not sent: definitely unpublished. A revoked grant ends the
                // move; an unrecorded attempt leaves it to its deadline.
                let _ = owner.complete_cut(slot, &original, CutOutcome::Unpublished);
                if !allowed {
                    let _ = owner.turn(slot, |s| ((), s.cancel(&original).unwrap_or_default()));
                }
            }
        };
        match tokio::runtime::Handle::try_current() {
            Ok(handle) => {
                handle.spawn_blocking(send);
            }
            Err(_) => send(),
        }
    }

    fn durable(&self, _slot: SlotRef, effect: &Effect) -> DurableOutcome {
        match effect {
            Effect::RecordIntent { original, .. } => {
                let Some(record) = self.lock().get(original).map(|l| l.record.clone()) else {
                    return DurableOutcome::Refused;
                };
                match self.sink.accept(&record) {
                    Ok(Accept::New(accepted)) => {
                        if let Some(entry) = self.lock().get_mut(original) {
                            entry.accepted = Some(accepted);
                        }
                        DurableOutcome::Committed
                    }
                    Ok(Accept::Replay(existing)) => {
                        if let Some(entry) = self.lock().get_mut(original) {
                            entry.replayed = Some(existing);
                        }
                        DurableOutcome::Refused
                    }
                    Ok(Accept::Conflict) | Err(DurableError::Refused | DurableError::NotOpen) => {
                        DurableOutcome::Refused
                    }
                    Err(DurableError::Unknown) => DurableOutcome::Unknown,
                }
            }
            Effect::Settle { original, state } => {
                let result = self
                    .lock()
                    .get(original)
                    .and_then(|l| l.result_json.clone());
                self.finish(original, finish_for(state, result))
            }
            Effect::Reconcile { original, .. } => self.finish(original, Finish::Unknown),
            // The finish carries every outcome; a reservation has nothing
            // else to release.
            _ => DurableOutcome::Committed,
        }
    }

    fn notice(&self, slot: SlotRef, effect: Effect) {
        self.media.notice(slot, effect);
    }
}

/// The service's entry points for runtime-owned replaces.
pub(crate) struct Replacer<S: DurableSink, M: ReplaceMedia> {
    owner: Arc<SessionRuntime>,
    carriers: Arc<ReplaceCarriers<S, M>>,
}

impl<S: DurableSink, M: ReplaceMedia> Replacer<S, M> {
    pub(crate) fn new(owner: Arc<SessionRuntime>, carriers: Arc<ReplaceCarriers<S, M>>) -> Self {
        let _ = carriers.owner.set(Arc::downgrade(&owner));
        Self { owner, carriers }
    }

    pub(crate) fn owner(&self) -> &Arc<SessionRuntime> {
        &self.owner
    }

    /// Admit one replace. Authorization is decided from the grant the
    /// service holds; nothing here reads storage.
    pub(crate) fn submit(
        &self,
        slot: SlotRef,
        grant: &ReplaceGrant,
        submit: ReplaceSubmit,
    ) -> Result<ReplaceStatus, ReplaceRefusal> {
        if !grant.may_replace
            || grant.identity != grant.participant_identity
            || grant.identity != grant.target_identity
            || grant.identity != submit.key.owner
        {
            return Err(ReplaceRefusal::Forbidden);
        }
        let original =
            OriginalId::new(&submit.key.operation).map_err(|_| ReplaceRefusal::Invalid)?;
        {
            let mut live = self.carriers.lock();
            if let Some(existing) = live.get(&original) {
                if existing.record.digest != submit.digest || existing.record.key != submit.key {
                    return Err(ReplaceRefusal::Conflict);
                }
            } else {
                live.insert(
                    original.clone(),
                    Live {
                        record: AcceptRecord {
                            key: submit.key.clone(),
                            command_type: "connection.replace",
                            digest: submit.digest.clone(),
                            conversation: submit.conversation.clone(),
                            session: submit.session.clone(),
                            intent_json: submit.intent_json.clone(),
                        },
                        credential: grant.credential.clone(),
                        fresh_at_switch: grant.revocable_elsewhere,
                        recipients: submit.recipients.clone(),
                        accepted: None,
                        replayed: None,
                        finished: None,
                        result_json: None,
                    },
                );
            }
        }
        // The successor may receive exactly what the incumbent receives now.
        let old = submit.old.clone();
        let new = submit.new.clone();
        let participant = submit.participant.clone();
        let grant_sources: BTreeSet<ConnectionId> = self
            .owner
            .turn(slot, |s| {
                let _ = s.attach(new.clone(), participant.clone());
                let sources = s
                    .edges()
                    .filter(|e| e.receiver == old && e.source != new)
                    .map(|e| e.source.clone())
                    .collect();
                (sources, Vec::new())
            })
            .map_err(|_| ReplaceRefusal::Stopped)?;
        let request = MoveRequest {
            original: original.clone(),
            digest: submit.digest.clone(),
            variant: MoveVariant::ReplaceAttachment {
                participant: submit.participant,
                old: submit.old,
                new: submit.new,
            },
            required: submit.required,
            deadline: self.owner.now() + submit.within,
            drain: None,
            durable: true,
            successor_may_receive: grant_sources,
        };
        match self.owner.admit(slot, request) {
            Ok(Ok(Admitted::Accepted | Admitted::Replay(_))) => Ok(self.status(slot, &original)),
            Ok(Err(MoveError::Conflict)) => Err(ReplaceRefusal::Conflict),
            Ok(Err(MoveError::Busy)) => Err(ReplaceRefusal::Busy),
            Ok(Err(_)) => Err(ReplaceRefusal::Invalid),
            Err(_) => Err(ReplaceRefusal::Stopped),
        }
    }

    /// Ordinary status: owner memory plus the committed finish. A move the
    /// owner has published is Committing until its finish commits.
    pub(crate) fn status(&self, slot: SlotRef, original: &OriginalId) -> ReplaceStatus {
        if let Some(entry) = self.carriers.lock().get(original) {
            if let Some(done) = entry.finished.as_ref().or(entry.replayed.as_ref()) {
                return if done.state.is_final() {
                    ReplaceStatus::Finished(done.clone())
                } else if done.state == DurableState::Committing {
                    ReplaceStatus::Committing
                } else {
                    ReplaceStatus::Accepted
                };
            }
        }
        match self
            .owner
            .receipt(slot, original)
            .ok()
            .flatten()
            .map(|r| r.state)
        {
            Some(ReceiptState::Accepted) | None => ReplaceStatus::Accepted,
            Some(ReceiptState::Preparing) => ReplaceStatus::Preparing,
            Some(_) => ReplaceStatus::Committing,
        }
    }

    /// The result the finish records when the move publishes.
    pub(crate) fn set_result(&self, original: &OriginalId, result_json: String) {
        if let Some(entry) = self.carriers.lock().get_mut(original) {
            entry.result_json = Some(result_json);
        }
    }

    /// The adapter observed the successor present one required track.
    pub(crate) fn ready(
        &self,
        slot: SlotRef,
        original: &OriginalId,
        successor: &ConnectionId,
        track: &TrackKey,
    ) {
        let generation = self.owner.read(slot, |s| match s.phase(original) {
            Some(connect_session_runtime::MovePhase::Preparing) => {
                s.attachment(successor).map(|a| a.generation)
            }
            _ => None,
        });
        if let Ok(Some(generation)) = generation {
            let _ = self.owner.observe_ready(slot, original, track, generation);
        }
    }

    pub(crate) fn complete_cut(&self, slot: SlotRef, original: &OriginalId, outcome: CutOutcome) {
        let _ = self.owner.complete_cut(slot, original, outcome);
    }

    /// The target device left or lost its authority before or after the cut.
    pub(crate) fn target_lost(&self, slot: SlotRef, connection: &ConnectionId) {
        let _ = self.owner.project_detach(slot, connection);
    }

    pub(crate) fn cancel(&self, slot: SlotRef, original: &OriginalId) {
        let _ = self.owner.cancel(slot, original);
    }

    /// Forget finished entries (bounded retention; the durable record keeps
    /// duplicate protection).
    pub(crate) fn forget(&self, original: &OriginalId) {
        let mut live = self.carriers.lock();
        if live
            .get(original)
            .is_some_and(|l| l.finished.is_some() || l.replayed.is_some())
        {
            live.remove(original);
        }
    }
}

#[cfg(test)]
#[path = "replace_tests.rs"]
mod tests;
