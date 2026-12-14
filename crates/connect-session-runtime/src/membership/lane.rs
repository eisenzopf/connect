//! The priority lane: what the host must provide so that a revocation
//! fences without waiting behind ordinary work.
//!
//! Contract for the host (the service that embeds the runtime):
//!
//! 1. Every owner (each Session, each loaded conversation) has a
//!    [`Mailbox`]: a bounded ordinary queue and a separate urgent queue with
//!    its own reserved capacity. Ordinary load can never fill the urgent
//!    queue.
//! 2. Before each turn the host takes [`Mailbox::take_next`]: urgent first, always.
//!    No batching window, durable flush or ordinary command is ever ahead of a
//!    queued urgent item.
//! 3. Urgent items are [`Revocation`]s to a Session, and [`PriorityCommand`]s
//!    to a conversation (an admin removal, or an identity or credential
//!    revocation from the binding index, R5).
//! 4. A revocation's fence is in the turn's own effects ([`Decision::effects`]),
//!    dispatched media-first by [`crate::route`]. It never waits for the
//!    durable writer: a held or slow Store delays only the record.
//! 5. Revocations to one Session coalesce per participant (the higher epoch
//!    wins), so the urgent queue of a Session needs at most one slot per
//!    participant and cannot overflow when sized to the participant limit.
//!    Priority commands do not coalesce (each has an original to answer);
//!    on overflow `push_urgent` hands the item back and the sender keeps it
//!    and retries on the next turn completion event. It is never dropped.
//!
//! [`Decision::effects`]: super::Decision::effects
use super::{Actor, IdentityId, Original, Revocation, RevocationCause};
use crate::ids::{OriginalId, ParticipantId};
use std::collections::VecDeque;
use std::hash::Hash;

/// An urgent item that may merge with an earlier queued one of the same key.
pub trait Coalesce {
    type Key: Eq + Hash + Clone;
    fn key(&self) -> Self::Key;
    /// Merge a later item of the same key into this queued one.
    fn absorb(&mut self, later: Self);
}

impl Coalesce for Revocation {
    type Key = ParticipantId;
    fn key(&self) -> ParticipantId {
        self.participant.clone()
    }
    fn absorb(&mut self, later: Self) {
        if later.epoch > self.epoch {
            *self = later;
        }
    }
}

/// A conversation command that travels on the priority lane.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PriorityCommand {
    /// An administrator removes a member.
    Remove {
        original: Original,
        actor: Actor,
        expected: u64,
        participant: ParticipantId,
        reason: Option<String>,
    },
    /// The binding index (R5) reports a revoked identity or credential.
    /// The seam: [`super::Conversation::revoke_identity`].
    RevokeIdentity {
        original: Original,
        identity: IdentityId,
        cause: RevocationCause,
    },
}

impl Coalesce for PriorityCommand {
    type Key = OriginalId;
    fn key(&self) -> OriginalId {
        match self {
            Self::Remove { original, .. } | Self::RevokeIdentity { original, .. } => {
                original.id.clone()
            }
        }
    }
    fn absorb(&mut self, _later: Self) {
        // Same original: a retry of the same command. Keep the first.
    }
}

/// What the host runs next.
#[derive(Debug, PartialEq, Eq)]
pub enum Next<U, T> {
    Urgent(U),
    Ordinary(T),
}

pub struct Mailbox<U: Coalesce, T> {
    urgent: VecDeque<U>,
    ordinary: VecDeque<T>,
    urgent_capacity: usize,
    ordinary_capacity: usize,
}

impl<U: Coalesce, T> Mailbox<U, T> {
    pub fn new(urgent_capacity: usize, ordinary_capacity: usize) -> Self {
        Self {
            urgent: VecDeque::new(),
            ordinary: VecDeque::new(),
            urgent_capacity: urgent_capacity.max(1),
            ordinary_capacity,
        }
    }

    /// Queue an urgent item. Coalesces with a queued item of the same key;
    /// otherwise uses the reserved urgent capacity. A full urgent queue
    /// hands the item back (the sender keeps it), never drops it.
    pub fn push_urgent(&mut self, item: U) -> Result<(), U> {
        let key = item.key();
        if let Some(queued) = self.urgent.iter_mut().find(|q| q.key() == key) {
            queued.absorb(item);
            return Ok(());
        }
        if self.urgent.len() >= self.urgent_capacity {
            return Err(item);
        }
        self.urgent.push_back(item);
        Ok(())
    }

    /// Queue an ordinary command; a full queue refuses it (backpressure to
    /// the client), which never affects the urgent queue.
    pub fn push(&mut self, item: T) -> Result<(), T> {
        if self.ordinary.len() >= self.ordinary_capacity {
            return Err(item);
        }
        self.ordinary.push_back(item);
        Ok(())
    }

    /// Urgent first, always.
    pub fn take_next(&mut self) -> Option<Next<U, T>> {
        if let Some(u) = self.urgent.pop_front() {
            return Some(Next::Urgent(u));
        }
        self.ordinary.pop_front().map(Next::Ordinary)
    }

    pub fn urgent_len(&self) -> usize {
        self.urgent.len()
    }

    pub fn ordinary_len(&self) -> usize {
        self.ordinary.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::membership::tests::{a, cid, grant, orig, p, sid};
    use crate::membership::{SessionLimits, SessionMembership};
    use crate::session::{Edge, Effect, Session};
    use crate::{route, ConnectionId, Dispatch, Lane, SlotRef, TrackId};

    fn c(x: &str) -> ConnectionId {
        ConnectionId::new(x).unwrap()
    }
    fn edge(s: &str, r: &str) -> Edge {
        Edge {
            source: c(s),
            receiver: c(r),
            track: TrackId::new("audio").unwrap(),
        }
    }
    fn revocation(epoch: u64, original: &str) -> Revocation {
        Revocation {
            original: orig(original).id,
            conversation: cid("c1"),
            participant: p("bob"),
            epoch,
            sessions: vec![sid("s1")],
        }
    }

    #[test]
    fn urgent_goes_first_and_ordinary_load_cannot_take_its_capacity() {
        let mut m: Mailbox<Revocation, u32> = Mailbox::new(2, 3);
        for i in 0..3 {
            m.push(i).unwrap();
        }
        assert_eq!(m.push(9), Err(9), "ordinary queue full: backpressure");
        m.push_urgent(revocation(1, "r1")).unwrap();
        // Same participant coalesces to the higher epoch: no extra slot.
        m.push_urgent(revocation(3, "r3")).unwrap();
        m.push_urgent(revocation(2, "r2")).unwrap();
        assert_eq!(m.urgent_len(), 1);
        match m.take_next() {
            Some(Next::Urgent(r)) => assert_eq!((r.epoch, r.original), (3, orig("r3").id)),
            other => panic!("urgent first, got {other:?}"),
        }
        assert_eq!(
            m.take_next(),
            Some(Next::Ordinary(0)),
            "ordinary order kept"
        );
    }

    #[test]
    fn a_full_priority_lane_hands_the_command_back_never_drops_it() {
        let mut m: Mailbox<PriorityCommand, ()> = Mailbox::new(1, 0);
        let cmd = |o: &str| PriorityCommand::RevokeIdentity {
            original: orig(o),
            identity: crate::membership::tests::ident("bob"),
            cause: RevocationCause::CredentialRevoked,
        };
        m.push_urgent(cmd("x")).unwrap();
        m.push_urgent(cmd("x")).unwrap(); // a retry of the same original
        assert_eq!(m.push_urgent(cmd("y")), Err(cmd("y")));
    }

    struct Recorder(std::cell::RefCell<Vec<Lane>>);
    impl Dispatch for Recorder {
        fn media(&self, _: SlotRef, _: Effect) {
            self.0.borrow_mut().push(Lane::Media);
        }
        fn runnable(&self, _: SlotRef, _: crate::OriginalId) {}
        fn store(&self, _: SlotRef, _: Effect) {
            self.0.borrow_mut().push(Lane::Store);
        }
        fn notice(&self, _: SlotRef, _: Effect) {
            self.0.borrow_mut().push(Lane::Notice);
        }
    }

    /// The lane holds while the ordinary queue is full and the durable
    /// writer is held: the revocation runs next, its fence is in the turn's
    /// own media effects, and no store confirmation is needed for it.
    #[test]
    fn a_revocation_fences_ahead_of_queued_work_with_the_store_held() {
        let mut m = SessionMembership::new(cid("c1"), sid("s1"), SessionLimits::default());
        let mut s = Session::new(8);
        m.open(&mut s, &orig("o"), grant("alice", 1), vec![grant("bob", 1)])
            .unwrap();
        m.accept(&mut s, &orig("acc"), &a("bob"), Some(0)).unwrap();
        m.attach(&mut s, &a("alice"), c("al")).unwrap();
        m.attach(&mut s, &a("bob"), c("bo")).unwrap();
        m.subscribe(&mut s, edge("al", "bo")).unwrap();
        m.subscribe(&mut s, edge("bo", "al")).unwrap();

        // Ordinary commands queued to capacity (say a status storm); the
        // writer holds every intent (nothing is ever confirmed here).
        #[derive(Debug, PartialEq)]
        enum Cmd {
            End,
        }
        let mut inbox: Mailbox<Revocation, Cmd> = Mailbox::new(8, 4);
        while inbox.push(Cmd::End).is_ok() {}
        inbox.push_urgent(revocation(1, "rm")).unwrap();

        let Some(Next::Urgent(r)) = inbox.take_next() else {
            panic!("the revocation must run before queued commands");
        };
        let d = m.revoke(&mut s, &r).unwrap();
        let fenced: Vec<&Effect> = d
            .effects
            .iter()
            .filter(|e| matches!(e, Effect::FenceRoutes { .. }))
            .collect();
        assert!(!fenced.is_empty(), "the fence is in this turn's effects");
        assert!(s
            .edges()
            .all(|e| e.source != c("bo") && e.receiver != c("bo")));
        s.publish_routes();
        assert!(s.route_view().current().fences_send("bo"));
        // Media effects go out first, before any durable work.
        let rec = Recorder(Default::default());
        route(&rec, crate::membership::tests::slot(), d.effects);
        let lanes = rec.0.into_inner();
        assert!(lanes.first() == Some(&Lane::Media));
        assert!(d.intent.is_some(), "the record follows on the Store lane");
        // Then the queued ordinary commands, in order.
        assert_eq!(inbox.take_next(), Some(Next::Ordinary(Cmd::End)));
    }
}
