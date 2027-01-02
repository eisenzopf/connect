//! A Call-ID can cross the adapter boundary only after the writer confirms
//! that exact begin for this registration. No event can forge the reply.
use super::super::*;
use super::{Registration, Settlement};
use connect_media::replace::{telephone::Durable, Begun};
use connect_session_runtime::MovePhase;
use tokio::sync::oneshot;

type Reply = Box<dyn FnOnce(&Registration, &Begun, bool) + Send>;

pub(crate) struct Request {
    stamp: Registration,
    begun: Begun,
    reply: Option<Reply>,
}

impl Request {
    fn complete(&mut self, recorded: bool) {
        if let Some(reply) = self.reply.take() {
            reply(&self.stamp, &self.begun, recorded);
        }
    }
}

impl Drop for Request {
    fn drop(&mut self) {
        // A lost queue item or failed blocking task still owns the reply.
        // Never leave a stranded begin or allow dispatch on a lost claim.
        self.complete(false);
    }
}

#[derive(Default)]
pub(super) struct Attempts {
    dial: Option<Begun>,
    confirmed: bool,
    cut: Option<Begun>,
    cut_confirmed: bool,
    pending: Option<Begun>,
}

// A queued writer and its completion must see the same admission
// revision as the sealed physical plan. A newer media effect cannot adopt
// the old callback, even when the operation and candidate still match.
fn revision_matches(entry: &Live, begun: &Begun) -> bool {
    let revision = match begun {
        Begun::Dial { revision, .. } | Begun::Cut { revision, .. } => *revision,
    };
    entry.prepared && entry.revision == revision
}

impl Settlement {
    fn can_record(&self, stamp: &Registration, begun: &Begun) -> bool {
        if self.running.as_ref() != Some(stamp)
            || self.stop.is_cancelled()
            || self.physical.is_some()
        {
            return false;
        }
        let a = &self.attempts;
        match begun {
            Begun::Dial { call_id, .. } => !call_id.is_empty() && a.dial.is_none(),
            Begun::Cut { attempt, .. } => {
                attempt.original == stamp.original && a.confirmed && a.cut.is_none()
            }
        }
    }

    pub(super) fn dial_confirmed(&self) -> bool {
        self.attempts.confirmed && !self.writing_begin() && self.attempts.cut.is_none()
    }
    pub(super) fn issued(&self, attempt: &CutAttempt) -> bool {
        self.attempts.cut_confirmed
            && matches!(self.attempts.cut.as_ref(), Some(Begun::Cut{attempt:a,..}) if a==attempt)
    }
    pub(super) fn writing_begin(&self) -> bool {
        self.attempts.pending.is_some()
    }
}

impl<S: DurableSink, M: ReplaceMedia> Replacer<S, M> {
    /// Reserve the step once. An ambiguous write consumes the step as well.
    /// Only a matching positive acknowledgement can release a send.
    pub(crate) async fn telephone_begin(
        &self,
        stamp: &Registration,
        request: &Durable,
    ) -> Option<(Begun, bool)> {
        let effect = request.effect(stamp.original.as_str());
        let (original, begun) = Begun::of(&effect)?;
        if original != stamp.original.as_str() {
            return None;
        }
        let (tx, rx) = oneshot::channel();
        self.owner
            .read(stamp.slot, |s| {
                let target = stamp.issued(s)?;
                let revision = match &begun {
                    Begun::Dial { revision, .. }
                        if matches!(s.phase(&stamp.original), Some(MovePhase::Preparing)) =>
                    {
                        *revision
                    }
                    Begun::Cut { attempt, revision }
                        if s.issued_cut(&stamp.original) == Some(attempt) =>
                    {
                        *revision
                    }
                    _ => return None,
                };
                let mut live = self.carriers.lock();
                let entry = live.get_mut(&stamp.original)?;
                if !stamp.matches(entry)
                    || entry.cancel_requested
                    || entry.participant != target.participant
                    || !entry.prepared
                    || entry.revision != revision
                {
                    return None;
                }
                let call = entry.telephone.as_mut()?;
                if call.writing_begin() || !call.can_record(stamp, &begun) {
                    return None;
                }
                call.attempts.pending = Some(begun.clone());
                Some(())
            })
            .ok()??;
        let owner = self.carriers.me.clone();
        let job = Request {
            stamp: stamp.clone(),
            begun: begun.clone(),
            reply: Some(Box::new(move |stamp, begun, written| {
                let confirmed = owner
                    .upgrade()
                    .is_some_and(|owner| owner.begin_returned(stamp, begun, written));
                let _ = tx.send(confirmed);
            })),
        };
        self.carriers
            .enqueue(super::super::effects::Write::Telephone(Box::new(job)));
        // Even cancellation joins an outstanding write. Teardown cannot
        // overtake a pending begin on the independent terminal lane.
        let acknowledged = rx.await.unwrap_or(false);
        Some((begun, acknowledged))
    }
}

impl<S: DurableSink, M: ReplaceMedia> ReplaceCarriers<S, M> {
    /// The writer owns the pending step. A dropped call cannot strand a
    /// settlement by losing the reply before it retires its ticket.
    fn begin_returned(&self, stamp: &Registration, begun: &Begun, written: bool) -> bool {
        let current = written
            && self.owner().is_some_and(|owner| {
                owner.read(stamp.slot, |s| {
                    stamp.issued(s).is_some()
                        && match begun {
                            Begun::Dial { .. } => {
                                matches!(s.phase(&stamp.original), Some(MovePhase::Preparing))
                            }
                            Begun::Cut { attempt, .. } => {
                                s.issued_cut(&stamp.original) == Some(attempt)
                            }
                        }
                }) == Ok(true)
            });
        let mut live = self.lock();
        let Some(entry) = live
            .get_mut(&stamp.original)
            .filter(|entry| stamp.matches(entry))
        else {
            return false;
        };
        let current = current && revision_matches(entry, begun);
        let Some(call) = entry.telephone.as_mut() else {
            return false;
        };
        if call.running.as_ref() != Some(stamp) || call.attempts.pending.as_ref() != Some(begun) {
            return false;
        }
        call.attempts.pending = None;
        let dispatched = current && call.can_record(stamp, begun) && !entry.cancel_requested;
        match begun {
            Begun::Dial { .. } => {
                call.attempts.dial = Some(begun.clone());
                call.attempts.confirmed = dispatched;
            }
            Begun::Cut { .. } => {
                call.attempts.cut = Some(begun.clone());
                call.attempts.cut_confirmed = dispatched;
            }
        }
        let wake = call.wake();
        drop(live);
        if dispatched && matches!(begun, Begun::Cut { .. }) {
            self.sink.announce_replacement(
                &stamp.accepted,
                connect_protocol::transitions::OperationState::Committing,
            );
        }
        self.resume_telephone(stamp, wake);
        dispatched
    }

    pub(in crate::session_runtime::replace) fn record_telephone(&self, mut job: Request) {
        let stamp = &job.stamp;
        let begun = &job.begun;
        let written = (|| {
            let (credential, fresh) = {
                let live = self.lock();
                let entry = live.get(&stamp.original)?;
                let call = entry.telephone.as_ref()?;
                if !stamp.matches(entry)
                    || !revision_matches(entry, begun)
                    || entry.cancel_requested
                    || call.attempts.pending.as_ref() != Some(begun)
                    || !call.can_record(stamp, begun)
                {
                    return None;
                }
                (entry.credential.clone(), entry.fresh_at_switch)
            };
            if fresh
                && matches!(begun, Begun::Cut { .. })
                && !self.fresh.still_authorized(&credential)
            {
                return None;
            }
            let attempt = ExternalAttempt::telephone(&stamp.original, begun);
            self.sink.begin_external(&stamp.accepted, &attempt).ok()
        })()
        .is_some();
        job.complete(written);
    }
}

impl ExternalAttempt {
    pub(in crate::session_runtime::replace) fn telephone(
        original: &OriginalId,
        begun: &Begun,
    ) -> Self {
        match begun {
            Begun::Dial { call_id, .. } => Self {
                id: format!("{original}:dial:{call_id}"),
                provider: "sip-invite",
                idempotency_key: if std::env::var("PLANT").is_ok_and(|v| v == "dial-other-id") { format!("{call_id}-x") } else { call_id.clone() },
            },
            Begun::Cut { attempt, revision } => {
                let token = format!(
                    "{revision}:{}:{}",
                    attempt.route_generation, attempt.sequence
                );
                Self {
                    id: format!("{original}:cut:{token}"),
                    provider: "telephone-cut",
                    idempotency_key: format!("{original}:{token}"),
                }
            }
        }
    }
}
