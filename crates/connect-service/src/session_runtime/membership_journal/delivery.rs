//! The registered invitation and reply are projections of confirmed facts.
//! A route never supplies an invitation identity or grants a later command.
use super::*;
use connect_session_runtime::membership::{Fact as Change, InvitationSource};
use std::sync::{OnceLock, Weak};
use tokio::sync::{mpsc, watch};

#[path = "delivery/frames.rs"]
mod frames;
pub(crate) use frames::Visibility;
#[path = "delivery/lifecycle.rs"]
mod lifecycle;
use lifecycle::Events;
pub(crate) use lifecycle::{EndClaim, Hint, Published};
pub(super) use lifecycle::{Replay, SUBJECT_LIFECYCLE};

pub(crate) struct Offer {
    pub invitation: String,
    pub operation: String,
    pub conversation_id: String,
    pub session_id: String,
    pub issuer: Member,
    pub medium: String,
    pub intent: String,
    pub capabilities_offer: serde_json::Value,
    revision: u64,
}

#[derive(Clone)]
pub(crate) enum Resolution {
    Decided(Action),
    Cancelled {
        by: Member,
        code: u64,
        reason: String,
    },
    Withdrawn,
}

pub(crate) struct TargetSlot {
    // A recovered Session has a new owner even if every wire ID is identical.
    owner: Weak<()>,
    pub offer: Arc<Offer>,
    pub target: Member,
    result: OnceLock<Arc<Resolution>>,
    change: watch::Sender<bool>,
}

pub(crate) type Source = Arc<TargetSlot>;

impl TargetSlot {
    pub fn invitation_id(&self) -> &str {
        &self.offer.invitation
    }
    pub fn target_participant_id(&self) -> &str {
        &self.target.participant
    }
    pub fn target_identity_id(&self) -> &str {
        &self.target.identity
    }
    pub fn current(&self) -> bool {
        self.owner.strong_count() != 0 && self.result.get().is_none()
    }
    pub fn resolved(&self) -> Option<Arc<Resolution>> {
        self.result.get().cloned()
    }
    pub async fn invalidated(&self) {
        let mut waiter = self.change.subscribe();
        if self.current() {
            let _ = waiter.changed().await;
        }
    }
    fn settle(&self, result: Resolution) {
        if self.result.set(Arc::new(result)).is_ok() {
            self.change.send_replace(true);
        }
    }
    fn matches(&self, original: &InvitationSource, epoch: u64) -> bool {
        self.target.epoch == epoch
            && self.offer.operation == original.original.as_str()
            && self.offer.revision == original.revision
            && self.offer.issuer.identity == original.issuer.as_str()
            && original.issuer_member.as_ref().is_none_or(|(id, e)| {
                id.as_str() == self.offer.issuer.participant && *e == self.offer.issuer.epoch
            })
    }
    /// The physical exchange has no client mutation ID. Derive one from
    /// the committed issue and appearance, never from the transport nonce.
    pub fn decision_id(&self) -> String {
        let mut hash = Sha256::new();
        hash.update(self.invitation_id().as_bytes());
        hash.update(self.target_participant_id().as_bytes());
        hash.update(self.target.epoch.to_be_bytes());
        format!("answer_{}", hex::encode(hash.finalize()))
    }
}

#[derive(Default)]
struct Session {
    owner: Arc<()>,
    directory: Option<Arc<Directory>>,
    replay: lifecycle::Live,
    originals: HashMap<String, Arc<[Source]>>,
    pending: HashMap<String, Source>,
}

impl Drop for Session {
    fn drop(&mut self) {
        self.close();
    }
}
impl Session {
    fn issue(&mut self, body: &Body, invited: &[(ParticipantId, u64)]) -> Result<(), Refusal> {
        let request = &body.request;
        let Action::Invite {
            medium,
            intent,
            capabilities,
            ..
        } = &request.action
        else {
            return Err(Refusal::Conflict);
        };
        if invited.is_empty() {
            return Ok(());
        }
        let record = super::projection::record_id(
            &body.tenant,
            &body.issuer.identity,
            &request.operation_id,
        );
        let id = Sha256::digest(record.as_bytes());
        let offer = Arc::new(Offer {
            invitation: format!("sinv_{}", hex::encode(&id[..16])),
            operation: request.operation_id.clone(),
            conversation_id: request.conversation_id.clone(),
            session_id: request.session_id.clone(),
            issuer: body.issuer.clone(),
            medium: medium.clone(),
            intent: intent.clone(),
            capabilities_offer: capabilities.clone(),
            revision: body.revision,
        });
        let members: HashMap<_, _> = body
            .targets
            .iter()
            .map(|m| (m.participant.as_str(), m))
            .collect();
        let mut batch = Vec::with_capacity(invited.len());
        for (participant, epoch) in invited {
            let target = members
                .get(participant.as_str())
                .copied()
                .filter(|m| m.epoch == *epoch)
                .ok_or(Refusal::Conflict)?;
            let source = Arc::new(TargetSlot {
                owner: Arc::downgrade(&self.owner),
                offer: offer.clone(),
                target: target.clone(),
                result: OnceLock::new(),
                change: watch::channel(false).0,
            });
            batch.push(source);
        }
        for source in &batch {
            if let Some(old) = self
                .pending
                .insert(source.target.participant.clone(), source.clone())
            {
                old.settle(Resolution::Withdrawn);
            }
        }
        self.originals.insert(record, batch.into());
        Ok(())
    }

    fn settle(
        &mut self,
        participant: &ParticipantId,
        epoch: u64,
        issuer: &InvitationSource,
        value: Resolution,
    ) -> Result<Source, Refusal> {
        let source = self
            .pending
            .get(participant.as_str())
            .filter(|v| v.matches(issuer, epoch))
            .cloned()
            .ok_or(Refusal::Conflict)?;
        source.settle(value);
        self.pending.remove(participant.as_str());
        Ok(source)
    }

    fn close(&mut self) {
        for (_, source) in self.pending.drain() {
            source.settle(Resolution::Withdrawn);
        }
    }
}

#[derive(Default)]
struct Index {
    sessions: HashMap<String, Session>,
    // Only current deliveries have a reverse link. Drop the link on
    // withdrawal. Weak entries never extend a caller's registration.
    dependents: HashMap<(String, String), Vec<Weak<TargetSlot>>>,
}

impl Index {
    fn track(&mut self, source: &Source) {
        let cid = &source.offer.conversation_id;
        for id in [&source.offer.issuer.identity, &source.target.identity] {
            let values = self
                .dependents
                .entry((cid.clone(), id.clone()))
                .or_default();
            if values.len().is_power_of_two() && values.len() >= 64 {
                values.retain(|v| v.upgrade().is_some_and(|s| s.current()));
            }
            values.push(Arc::downgrade(source));
        }
    }
}

/// The reader of committed decisions, and its wake when the queue was full.
struct Decided {
    queue: mpsc::Sender<Source>,
    missed: Arc<tokio::sync::Notify>,
}

/// The cold fold uses a private instance. It cannot enqueue network IO or
/// retain the temporary directory needed to verify a later journal page.
#[derive(Default)]
pub(crate) struct DeliveryIndex {
    index: Mutex<Index>,
    frames: Mutex<HashMap<String, Weak<frames::Expected>>>,
    events: OnceLock<Events>,
    decided: OnceLock<Decided>,
    /// A test holds this to commit a change between an event and its hints.
    #[cfg(feature = "test-support")]
    pub(crate) hints: Arc<tokio::sync::Mutex<()>>,
    /// A test makes the queue of committed decisions look full.
    #[cfg(feature = "test-support")]
    pub(crate) decisions_full: std::sync::atomic::AtomicBool,
}
impl Decided {
    fn offer(&self, source: Source, _index: &DeliveryIndex) -> bool {
        #[cfg(feature = "test-support")]
        if _index
            .decisions_full
            .load(std::sync::atomic::Ordering::SeqCst)
        {
            return false;
        }
        self.queue.try_send(source).is_ok()
    }
}
impl DeliveryIndex {
    pub(super) fn apply(
        &self,
        directory: &Arc<Directory>,
        body: &Body,
        decision: &Decision,
        views: &projection::Views,
        occurred_ms: i64,
    ) -> Result<(), Refusal> {
        let intent = decision.intent.as_ref().ok_or(Refusal::Conflict)?;
        let request = &body.request;
        let sid = &request.session_id;
        let mut state = self.index.lock().map_err(|_| Refusal::Unavailable)?;
        let session = state.sessions.entry(sid.clone()).or_default();
        if self.events.get().is_some() {
            session.directory = Some(directory.clone());
        }
        let mut additions = None;
        let mut decided = None;
        let mut end = None;
        match &intent.fact {
            Change::SessionOpened { invited, .. } | Change::ParticipantsInvited { invited } => {
                session.issue(body, invited)?;
                let record = super::projection::record_id(
                    &body.tenant,
                    &body.issuer.identity,
                    &request.operation_id,
                );
                additions = session.originals.get(&record).cloned();
            }
            Change::InvitationAccepted {
                source,
                participant,
                epoch,
                ..
            }
            | Change::InvitationRejected {
                source,
                participant,
                epoch,
                ..
            } => {
                decided = Some(session.settle(
                    participant,
                    *epoch,
                    source,
                    Resolution::Decided(request.action.clone()),
                )?);
                if matches!(
                    intent.fact,
                    Change::InvitationRejected {
                        ending: Some(_),
                        ..
                    }
                ) {
                    session.close();
                }
            }
            Change::Cancelled {
                invitations,
                ending,
            } => {
                for (member, source) in invitations.pending() {
                    session.settle(
                        &member.participant,
                        member.epoch,
                        source,
                        Resolution::Cancelled {
                            by: body.issuer.clone(),
                            code: invitations.reason_code.into(),
                            reason: ending.reason.to_string(),
                        },
                    )?;
                }
                session.close();
            }
            Change::ParticipantLeft { participant, .. }
            | Change::ParticipantRemoved { participant, .. } => {
                if let Some(target) = session.pending.remove(participant.as_str()) {
                    target.settle(Resolution::Withdrawn);
                }
            }
            Change::SessionEnded {
                by,
                reason_code,
                ending,
                ..
            } => {
                session.close();
                end = Some(Published::end(
                    directory,
                    decision,
                    views.session(sid).ok_or(Refusal::Unavailable)?,
                    by.as_ref().map(|m| m.participant.as_str().to_owned()),
                    u64::from(*reason_code),
                    ending.reason.to_string(),
                    occurred_ms,
                )?);
            }
            _ => {}
        }
        if body.terminal {
            if end.is_some() && self.events.get().is_none() {
                // A terminal fold cannot silently erase an outstanding
                // public appearance, even if a prefix was omitted entirely.
                session.replay.check_departed()?;
            }
            session.replay.retire();
            if self.events.get().is_none() {
                if let Some(event) = &end {
                    session.replay.remember(event);
                }
            }
        }
        if let Some(batch) = additions {
            for source in batch.iter() {
                state.track(source);
            }
        }
        drop(state);
        self.roster_departure(sid, &intent.fact)?;
        if let Some(events) = self.events.get() {
            events.committed(body, end);
        }
        if let (Some(source), Some(relay)) = (decided, self.decided.get()) {
            // Never a wait. The decision is settled above, so a reader that
            // finds the queue was full can look up what it missed.
            if !relay.offer(source, self) {
                relay.missed.notify_one();
            }
        }
        Ok(())
    }

    pub(super) fn install(&self, staged: Self, directory: &Arc<Directory>) -> Result<(), Refusal> {
        let recovered = staged
            .index
            .into_inner()
            .map_err(|_| Refusal::Unavailable)?;
        let mut state = self.index.lock().map_err(|_| Refusal::Unavailable)?;
        for (sid, mut session) in recovered.sessions {
            session.directory = Some(directory.clone());
            for source in session.pending.values() {
                state.track(source);
            }
            if let Some(events) = self.events.get() {
                events.restore(&sid, std::mem::take(&mut session.replay));
            }
            if let Some(mut previous) = state.sessions.insert(sid, session) {
                previous.close();
            }
        }
        Ok(())
    }

    /// Every invitation decided from now on goes to this reader, once.
    /// `missed` wakes it when some of them did not fit into the queue.
    pub(crate) fn relay_decisions(
        &self,
        queue: mpsc::Sender<Source>,
        missed: Arc<tokio::sync::Notify>,
    ) -> Result<(), Refusal> {
        self.decided
            .set(Decided { queue, missed })
            .map_err(|_| Refusal::Conflict)
    }

    pub(super) fn withdraw(&self, directory: &Arc<Directory>, identity: &IdentityId) {
        let mut state = self.index.lock().unwrap_or_else(|p| p.into_inner());
        let key = (
            directory.conversation.as_str().to_owned(),
            identity.as_str().to_owned(),
        );
        if let Some(sources) = state.dependents.remove(&key) {
            for source in sources.into_iter().filter_map(|s| s.upgrade()) {
                source.settle(Resolution::Withdrawn);
            }
        }
    }

    pub(crate) fn batch(&self, sid: &str, record: &str) -> Option<Arc<[Source]>> {
        self.index
            .lock()
            .ok()?
            .sessions
            .get(sid)?
            .originals
            .get(record)
            .cloned()
    }

    pub(crate) fn directory(&self, sid: &str) -> Option<Arc<Directory>> {
        self.index.lock().ok()?.sessions.get(sid)?.directory.clone()
    }
}

impl DeliveryIndex {
    /// Capture the registered recipient in the same owner turn as the
    /// invitation. A signed reply cannot follow a replacement invitation.
    pub(crate) fn pending(
        &self,
        writer: &Writer,
        sid: &str,
        identity: &str,
        invitation: Option<&str>,
    ) -> Result<PendingInvitation, Refusal> {
        let (directory, source) = {
            let index = self.index.lock().map_err(|_| Refusal::Unavailable)?;
            let session = index.sessions.get(sid).ok_or(Refusal::Forbidden)?;
            let directory = session.directory.clone().ok_or(Refusal::Unavailable)?;
            let target = directory.active_member(identity)?;
            let source = session
                .pending
                .get(&target.participant_id)
                .filter(|s| {
                    s.target.epoch == target.membership_epoch
                        && s.target.identity == identity
                        && invitation.is_none_or(|id| id == s.invitation_id())
                })
                .ok_or(Refusal::Forbidden)?;
            (directory, source.clone())
        };
        let actor = Actor::member(IdentityId::new(identity).map_err(|_| Refusal::Forbidden)?);
        let slot = writer
            .runtime
            .resolve(&SessionKey {
                tenant: directory.tenant.clone(),
                session: SessionId::new(sid).map_err(|_| Refusal::WrongScope)?,
            })
            .map_err(|_| Refusal::WrongScope)?;
        writer
            .runtime
            .read_membership(slot, |m| {
                if m.conversation() != &directory.conversation || !source.current() {
                    return Err(Refusal::Forbidden);
                }
                m.pending_invitation(&actor)
            })
            .map_err(|_| Refusal::Unavailable)?
    }
}
