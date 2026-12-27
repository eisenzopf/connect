//! Media a person receives beyond their own first offer. The server offers it
//! for one subscription, and it counts from the person's signed answer. Only a
//! recorded result keeps it.
use super::*;
use connect_protocol::native_streams::CodecBinding;
use serde_json::Value;
use std::collections::BTreeSet;

#[derive(Clone, Default)]
pub(in crate::peer_authority::connection_media::session_offer) struct Received {
    recorded: BTreeSet<String>,
    /// Answered by the command that holds the slot, and not yet recorded.
    pending: BTreeSet<String>,
}

impl Received {
    pub(super) fn withdraw(&mut self) {
        self.pending.clear();
    }
    /// A selection's result names every stream the connection now has. One
    /// that could not list them keeps what was there and what was answered.
    pub(super) fn record(&mut self, bindings: Option<&[CodecBinding]>) {
        let answered = std::mem::take(&mut self.pending);
        match bindings {
            Some(bindings) => {
                self.recorded = received(bindings.iter().map(|b| (&*b.direction, &*b.medium)));
            }
            None => self.recorded.extend(answered),
        }
    }
}

/// The server sends what the person receives, and directions are its own.
fn received<'a>(streams: impl Iterator<Item = (&'a str, &'a str)>) -> BTreeSet<String> {
    streams
        .filter(|(direction, _)| matches!(*direction, "sendonly" | "sendrecv"))
        .map(|(_, medium)| medium.to_owned())
        .collect()
}

/// The streams of one server offer, until the person's answer is verified.
pub struct AnsweredOffer {
    active: Weak<Active>,
    audience: Weak<OfferAudience>,
    media: BTreeSet<String>,
}

impl AnsweredOffer {
    /// The caller has verified the person's signature over exactly this
    /// offer. Core may now prepare its streams.
    pub fn confirm(&self) -> Result<()> {
        let active = self.active.upgrade().ok_or_else(Error::forbidden)?;
        let mut control = active.control.lock().map_err(|_| Error::storage())?;
        if control
            .held
            .as_ref()
            .is_none_or(|held| !held.ptr_eq(&self.audience))
            || !active.current()
        {
            return Err(Error::forbidden());
        }
        control.answered.pending.clone_from(&self.media);
        Ok(())
    }
}

impl ControlSlot {
    /// Describe the new offer this dispatched selection sends. `streams` are
    /// the server's own, each with its `kind` and `direction`.
    pub fn offer(&self, control: &PreparedControl, streams: &[Value]) -> Result<AnsweredOffer> {
        if !self.original(control)
            || self.dispatched.is_none()
            || self.resolved
            || !matches!(
                control.intent().command,
                Command::Subscribe | Command::Unsubscribe | Command::Reconcile
            )
        {
            return Err(Error::forbidden());
        }
        let streams = streams
            .iter()
            .map(|s| Some((s["direction"].as_str()?, s["kind"].as_str()?)))
            .collect::<Option<Vec<_>>>()
            .ok_or_else(Error::forbidden)?;
        Ok(AnsweredOffer {
            active: Arc::downgrade(&self.active),
            audience: self.audience.clone(),
            media: received(streams.into_iter()),
        })
    }
}

impl SessionLifetime {
    /// Whether the person signed an answer that lets them receive this medium.
    pub(in crate::peer_authority::connection_media) fn answered(&self, medium: &str) -> bool {
        let Some(active) = self.0.as_ref().and_then(Weak::upgrade) else {
            return false;
        };
        let control = active.control.lock().unwrap_or_else(|e| e.into_inner());
        let answered = &control.answered;
        answered.recorded.contains(medium) || answered.pending.contains(medium)
    }
}
