//! Only a frame created from a confirmed owner receipt may reach the
//! reliable writer. Correlate the entire unsigned frame before final signing.
use super::*;
use connect_protocol::{Error, Result as WireResult};
use rvoip_uctp::v2::{Envelope, Scope};

#[derive(Clone)]
pub(crate) enum Visibility {
    Invite(Source),
    Cancel(Source),
    Relay(Source),
    Lifecycle(Arc<Published>),
    /// The server gives the call back after a private consultation. Only the
    /// agent of that consultation is told so.
    Returning(Member),
}

impl Visibility {
    fn valid(&self, recipient: &str) -> bool {
        match self {
            Self::Invite(s) => s.current() && recipient == s.target.identity,
            Self::Cancel(s) => {
                recipient == s.target.identity
                    && matches!(s.resolved().as_deref(), Some(Resolution::Cancelled { .. }))
            }
            Self::Relay(s) => {
                recipient == s.offer.issuer.identity
                    && matches!(s.resolved().as_deref(), Some(Resolution::Decided(_)))
            }
            Self::Lifecycle(event) => event.members.iter().any(|m| m.identity == recipient),
            Self::Returning(agent) => agent.identity == recipient,
        }
    }
    /// The members whose current membership one recipient's frame depends on.
    /// A settled fact is owed to every recipient that is still a member, so
    /// another member's withdrawal never withholds it. Only an open
    /// invitation also needs its issuer.
    fn required(&self, recipient: &str) -> Vec<Member> {
        match self {
            Self::Invite(s) => vec![s.offer.issuer.clone(), s.target.clone()],
            Self::Cancel(s) => vec![s.target.clone()],
            Self::Relay(s) => vec![s.offer.issuer.clone()],
            Self::Lifecycle(event) => event
                .members
                .iter()
                .filter(|m| m.identity == recipient)
                .cloned()
                .collect(),
            Self::Returning(agent) => vec![agent.clone()],
        }
    }
    fn members(&self) -> Vec<Member> {
        match self {
            Self::Invite(s) | Self::Relay(s) | Self::Cancel(s) => {
                let mut members = vec![s.offer.issuer.clone(), s.target.clone()];
                if let Some(Resolution::Cancelled { by, .. }) = s.resolved().as_deref() {
                    if !members.iter().any(|m| m.identity == by.identity) {
                        members.push(by.clone());
                    }
                }
                members
            }
            Self::Lifecycle(event) => event.members.clone(),
            Self::Returning(agent) => vec![agent.clone()],
        }
    }
}

pub(super) struct Expected {
    owner: Weak<DeliveryIndex>,
    frame: Envelope,
    recipient: String,
    visibility: Visibility,
}

pub(crate) struct Flight {
    owner: Arc<DeliveryIndex>,
    expected: Arc<Expected>,
}
impl Drop for Flight {
    fn drop(&mut self) {
        if let Ok(mut frames) = self.owner.frames.lock() {
            frames.remove(self.expected.frame.id());
        }
    }
}

/// A transport observation contains no authorization for a subsequent answer.
#[derive(Clone)]
pub(crate) struct Read(Arc<Expected>);
impl Read {
    pub fn identities(&self) -> Vec<String> {
        self.0
            .visibility
            .required(&self.0.recipient)
            .into_iter()
            .map(|m| m.identity)
            .collect()
    }
    /// Every required member holds its original epoch in the directory the
    /// Session is bound to now. Unrelated membership changes are ignored.
    fn admitted(&self, owner: &DeliveryIndex) -> bool {
        let e = &self.0;
        let required = e.visibility.required(&e.recipient);
        !required.is_empty()
            && e.frame
                .scope(Scope::Session)
                .and_then(|sid| owner.directory(sid))
                .is_some_and(|directory| {
                    !directory.propagation_failed.load(MemoryOrder::Acquire)
                        && required.iter().all(|m| {
                            directory.active_member(&m.identity).is_ok_and(|v| {
                                v.identity_id == m.identity
                                    && v.participant_id == m.participant
                                    && v.membership_epoch == m.epoch
                            })
                        })
                })
    }
    pub fn current(&self) -> bool {
        let e = &self.0;
        let Some(owner) = e.owner.upgrade() else {
            return false;
        };
        self.admitted(&owner)
            && e.visibility.valid(&e.recipient)
            && match &e.visibility {
                Visibility::Lifecycle(event) => owner.current_event(event),
                Visibility::Returning(_) => true,
                Visibility::Invite(s) | Visibility::Relay(s) | Visibility::Cancel(s) => {
                    s.owner.strong_count() != 0
                }
            }
    }
    /// `member` is the participant and epoch of the same fresh Store
    /// admission as `actor`. It must be the frozen recipient: an identity
    /// that returned under a later epoch is not told of earlier facts.
    pub fn allows(&self, actor: &connect_store::Actor, member: Option<(&str, u64)>) -> bool {
        let e = &self.0;
        if !self.current()
            || actor.identity_id != e.recipient
            || !e.visibility.required(&e.recipient).iter().any(|m| {
                m.identity == e.recipient && member == Some((m.participant.as_str(), m.epoch))
            })
        {
            return false;
        }
        let permitted = match &e.visibility {
            Visibility::Relay(_) => actor.permits("session.invite"),
            Visibility::Invite(_) | Visibility::Cancel(_) => {
                actor.permits("session_get")
                    || actor.permits("session.accept")
                    || actor.permits("session.reject")
            }
            Visibility::Lifecycle(_) => actor.permits("session_get"),
            // Whoever may start a private consultation may know that it ends.
            Visibility::Returning(_) => {
                actor.permits("session.consult") || actor.permits("session_get")
            }
        };
        permitted
            && e.visibility
                .members()
                .iter()
                .all(|m| actor.permits_recipient(&m.identity))
            && self.current()
    }
}

impl DeliveryIndex {
    /// The agent of a private consultation, if they are still the same member
    /// of this Session's conversation.
    pub(crate) fn consulting_agent(
        &self,
        session: &str,
        participant: &str,
        epoch: u64,
    ) -> Option<Member> {
        let directory = self.directory(session)?;
        directory.active_member(participant).ok()?;
        let member = directory.member(participant).ok()?;
        (member.participant == participant && member.epoch == epoch).then(|| member.clone())
    }
    pub(crate) fn flight(
        self: &Arc<Self>,
        recipient: &str,
        frame: &Envelope,
        visibility: Visibility,
    ) -> WireResult<Flight> {
        let sid = frame.scope(Scope::Session).ok_or_else(Error::forbidden)?;
        let directory = {
            let state = self.index.lock().map_err(|_| Error::storage())?;
            let session = state.sessions.get(sid).ok_or_else(Error::forbidden)?;
            if let Visibility::Invite(source)
            | Visibility::Relay(source)
            | Visibility::Cancel(source) = &visibility
            {
                if !source.owner.ptr_eq(&Arc::downgrade(&session.owner))
                    || source.offer.session_id != sid
                {
                    return Err(Error::forbidden());
                }
            }
            session.directory.clone().ok_or_else(Error::forbidden)?
        };
        if frame.scope(Scope::Conversation) != Some(directory.conversation.as_str())
            || !visibility.valid(recipient)
        {
            return Err(Error::forbidden());
        }
        let expected = Arc::new(Expected {
            owner: Arc::downgrade(self),
            frame: frame.clone(),
            recipient: recipient.into(),
            visibility,
        });
        let mut frames = self.frames.lock().map_err(|_| Error::storage())?;
        if frames.contains_key(frame.id()) {
            return Err(Error::forbidden());
        }
        frames.insert(frame.id().into(), Arc::downgrade(&expected));
        Ok(Flight {
            owner: self.clone(),
            expected,
        })
    }
    pub(crate) fn read(&self, recipient: &str, frame: &Envelope) -> Option<Read> {
        let expected = self.frames.lock().ok()?.get(frame.id())?.upgrade()?;
        if expected.recipient != recipient || expected.frame.original() != frame.original() {
            return None;
        }
        let read = Read(expected);
        read.current().then_some(read)
    }
}
