//! Apply route changes atomically and retain the exact participant grants for restoration.
use super::*;

pub(super) fn live(s: &Session, c: &ConnectionId) -> bool {
    s.attachment(c)
        .is_some_and(|a| a.state != AttachmentState::Retired)
}

pub(super) type Programme = BTreeSet<(ConnectionId, TrackId)>;

pub(super) fn programme(s: &Session, receiver: &ConnectionId) -> Programme {
    s.edges()
        .filter(|e| &e.receiver == receiver)
        .map(|e| (e.source.clone(), e.track.clone()))
        .collect()
}

/// Set every receiver's programme, or none. A refusal part-way restores the
/// programmes this call already replaced and drops their effects. The route
/// view publishes once at the end of the owner turn, so media never sees the
/// partial state.
pub(super) fn set_programmes(
    s: &mut Session,
    changes: BTreeMap<ConnectionId, Programme>,
) -> Result<Vec<Effect>, MoveError> {
    let mut done: Vec<(ConnectionId, Programme)> = Vec::new();
    let mut effects = Vec::new();
    for (receiver, wanted) in changes {
        let before = programme(s, &receiver);
        if before == wanted {
            continue;
        }
        let sources: Vec<_> = wanted.into_iter().collect();
        match s.set_programme(&receiver, &sources) {
            Ok(e) => {
                effects.extend(e);
                done.push((receiver, before));
            }
            Err(err) => {
                for (r, previous) in done.into_iter().rev() {
                    let sources: Vec<_> = previous.into_iter().collect();
                    s.set_programme(&r, &sources)
                        .expect("a programme replaced in this turn can be put back");
                }
                return Err(err);
            }
        }
    }
    Ok(effects)
}

/// The participant epochs a set of permissions was resolved under, and the
/// withdrawals reported since, by direction. A route installed after a wait
/// needs its source still allowed to send and its receiver still allowed to
/// receive: a muted customer keeps hearing the person it was handed to.
#[derive(Clone, Debug, Default)]
pub(super) struct Grants {
    epochs: BTreeMap<ParticipantId, u64>,
    /// Participant -> (send withdrawn, receive withdrawn, latest epoch).
    withdrawn: BTreeMap<ParticipantId, (bool, bool, u64)>,
}

impl Grants {
    /// Record the current epoch of each participant behind these connections.
    pub(super) fn resolve<'a>(
        s: &Session,
        connections: impl IntoIterator<Item = &'a ConnectionId>,
    ) -> Self {
        let epochs = connections
            .into_iter()
            .filter_map(|c| s.attachment(c))
            .map(|a| (a.participant.clone(), s.epoch(&a.participant)))
            .collect();
        Self {
            epochs,
            withdrawn: BTreeMap::new(),
        }
    }

    pub(super) fn record(
        &mut self,
        participant: &ParticipantId,
        withdrawal: Withdrawal,
        epoch: u64,
    ) {
        if !self.epochs.contains_key(participant) {
            return;
        }
        let entry = self
            .withdrawn
            .entry(participant.clone())
            .or_insert((false, false, 0));
        entry.0 |= matches!(withdrawal, Withdrawal::Send | Withdrawal::All);
        entry.1 |= matches!(withdrawal, Withdrawal::Receive | Withdrawal::All);
        entry.2 = entry.2.max(epoch);
    }

    /// Whether the connection's participant still holds the permission in
    /// one direction (`send` true for the source end of a route). An epoch
    /// change that no reported withdrawal explains fails closed.
    fn allows(&self, s: &Session, c: &ConnectionId, send: bool) -> bool {
        let Some(a) = s.attachment(c) else {
            return false;
        };
        if a.state == AttachmentState::Retired {
            return false;
        }
        let Some(recorded) = self.epochs.get(&a.participant) else {
            return false;
        };
        let now = s.epoch(&a.participant);
        if now == *recorded {
            return true;
        }
        match self.withdrawn.get(&a.participant) {
            Some((send_gone, receive_gone, epoch)) if *epoch == now => {
                if send {
                    !send_gone
                } else {
                    !receive_gone
                }
            }
            _ => false,
        }
    }

    /// Whether the route source -> receiver may be installed now.
    pub(super) fn route(
        &self,
        s: &Session,
        source: &ConnectionId,
        receiver: &ConnectionId,
    ) -> bool {
        self.allows(s, source, true) && self.allows(s, receiver, false)
    }
}
