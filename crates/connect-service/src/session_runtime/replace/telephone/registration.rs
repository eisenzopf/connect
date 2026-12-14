//! A Prepare delivery is a hint. Only the exact live owner can register
//! its issued candidate for an outbound SIP preparation.
use super::super::*;
use connect_session_runtime::{Attachment, AttachmentState, MovePhase, Session};
use tokio_util::sync::CancellationToken;

/// The owner's candidate generation and record are frozen before Core may
/// allocate anything. Callback code must return this exact registration.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Registration {
    pub(crate) slot: SlotRef,
    pub(crate) original: OriginalId,
    pub(crate) accepted: AcceptedRef,
    pub(crate) candidate: ConnectionId,
    pub(crate) generation: u64,
}

impl Registration {
    pub(super) fn issued<'a>(&self, session: &'a Session) -> Option<&'a Attachment> {
        let candidate = session.attachment(&self.candidate)?;
        let belongs =
            matches!(&candidate.state, AttachmentState::Candidate(id) if id == &self.original);
        (belongs && candidate.generation == self.generation).then_some(candidate)
    }

    pub(super) fn matches(&self, entry: &Live) -> bool {
        self.slot == entry.slot
            && entry.record.key.replacement_id().as_ref() == Some(&self.original)
            && entry.accepted.as_ref() == Some(&self.accepted)
            && entry.new == self.candidate
            && !entry.closed
            && entry.finished.is_none()
            && entry.replayed.is_none()
    }
}

impl<S: DurableSink, M: ReplaceMedia> Replacer<S, M> {
    /// Same lock order as cancel_record. Nothing calls Core under either
    /// guard. A cancel won before registration, or owes this callback.
    pub(crate) fn start_telephone(&self, stamp: &Registration) -> Option<CancellationToken> {
        self.owner
            .read(stamp.slot, |session| {
                if !matches!(session.phase(&stamp.original), Some(MovePhase::Preparing)) {
                    return None;
                }
                let candidate = stamp.issued(session)?;
                let mut live = self.carriers.lock();
                let entry = live.get_mut(&stamp.original)?;
                if entry.participant != candidate.participant || entry.prepared {
                    return None;
                }
                entry.register(stamp)
            })
            .ok()
            .flatten()
    }
}

impl Live {
    fn register(&mut self, stamp: &Registration) -> Option<CancellationToken> {
        if !stamp.matches(self) || self.cancel_requested {
            return None;
        }
        let call = self.telephone.as_mut()?;
        if call.running.is_some() || call.stop.is_cancelled() {
            return None;
        }
        call.running = Some(stamp.clone());
        Some(call.stop.clone())
    }
}
