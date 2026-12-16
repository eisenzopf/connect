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
        }
    }
}

pub(super) struct Expected {
    owner: Weak<DeliveryIndex>,
    frame: Envelope,
    recipient: String,
    visibility: Visibility,
    directory: Arc<Directory>,
    generation: u64,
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
            .members()
            .into_iter()
            .map(|m| m.identity)
            .collect()
    }
    pub fn current(&self) -> bool {
        let e = &self.0;
        e.directory.generation.load(MemoryOrder::Acquire) == e.generation
            && e.directory.withdrawing.load(MemoryOrder::Acquire) == 0
            && !e.directory.propagation_failed.load(MemoryOrder::Acquire)
            && e.visibility.valid(&e.recipient)
            && match &e.visibility {
                Visibility::Lifecycle(event) => e
                    .owner
                    .upgrade()
                    .is_some_and(|owner| owner.current_event(event)),
                Visibility::Invite(s) | Visibility::Relay(s) | Visibility::Cancel(s) => {
                    s.owner.strong_count() != 0
                }
            }
    }
    pub fn allows(&self, actor: &connect_store::Actor) -> bool {
        let e = &self.0;
        if !self.current() || actor.identity_id != e.recipient {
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
        };
        permitted
            && e.visibility.members().iter().all(|m| {
                actor.permits_recipient(&m.identity)
                    && e.directory.active_member(&m.identity).is_ok_and(|v| {
                        v.active
                            && v.identity_id == m.identity
                            && v.participant_id == m.participant
                            && v.membership_epoch == m.epoch
                    })
            })
            && self.current()
    }
}

impl DeliveryIndex {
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
            generation: directory.generation.load(MemoryOrder::Acquire),
            directory,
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
