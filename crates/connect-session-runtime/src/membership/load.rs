//! Loading a conversation's membership into its owner.
//!
//! Ruling: membership, invitations and credentials are durable records. The
//! runtime loads one conversation's membership once, when the first live
//! Session for it is admitted, with one read off the media path. While
//! loaded, the owner is authoritative: every change goes owner, then durable
//! intent, then the single writer. It unloads when the last Session ends and
//! the writer has confirmed every intent the owner sent.
//!
//! Contract (pure parts are modelled and tested here; the rest is what the
//! service must do):
//!
//! 1. **Register, then read.** The service installs a [`Loading`] for the
//!    conversation in its directory before issuing the read. From then on,
//!    every command for the conversation goes to that entry, which holds it
//!    in a bounded queue ([`Loading::hold`]) until the load finishes. A
//!    second admission while loading joins the same entry; there is never a
//!    second read beside the first.
//! 2. **Base revisions.** Every conversation intent carries
//!    `base_revision`. The writer refuses one whose base no longer equals the
//!    durable revision; the service then calls
//!    [`Conversation::write_refused`], which fences the owner (commands get
//!    `Unavailable`), reloads with a fresh [`Loading`], and hands the snapshot
//!    to [`Conversation::reconcile`], which closes any epoch the durable
//!    records no longer hold and sends the revocations. The owner never
//!    diverges from the store.
//! 3. **Unload.** Only when [`Conversation::can_unload`]: no live Session
//!    holds the owner and every intent sent is confirmed
//!    ([`Conversation::confirm`]). The check and the removal from the
//!    directory happen under the directory entry's lock, so an admission
//!    racing the unload either keeps the owner loaded or starts a fresh load
//!    after the removal, never a second owner beside the first.
//! 4. **Priority lane.** While loaded, admin removals and identity or
//!    credential revocations arrive as [`super::PriorityCommand`]s on the
//!    owner's urgent queue and fence in the same turn (see `lane`). The load
//!    read excludes members whose identity is revoked in the binding index.
//! 5. **Deadline.** The admission passes a deadline. A load that has not
//!    finished by then refuses every held command ([`Loading::abandon`]) and
//!    the admission; a late snapshot is refused ([`Loading::finish`]). The
//!    deadline fires from the directory's deadline queue: no retry loop and
//!    no polling.
//! 6. **Bounded size.** Only members (active and departed, for their epoch
//!    history), roles and pending invitations are loaded, each under
//!    [`ConversationLimits`]; a snapshot over a limit refuses the load and
//!    so the admission.
use super::{
    Conversation, ConversationId, ConversationLimits, IdentityId, Invitation, InvitationId, Member,
    Refusal,
};
use crate::ids::ParticipantId;
use std::collections::VecDeque;

/// One conversation's durable membership, as the load read returns it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Snapshot {
    pub conversation: ConversationId,
    pub owner: IdentityId,
    /// The durable conversation revision.
    pub revision: u64,
    pub members: Vec<(ParticipantId, Member)>,
    pub invitations: Vec<(InvitationId, Invitation)>,
}

/// A conversation whose membership is being read. Holds commands that
/// arrive meanwhile, up to a bound, until the snapshot or the deadline.
pub struct Loading<T> {
    conversation: ConversationId,
    deadline: u64,
    bound: usize,
    held: VecDeque<T>,
}

impl<T> Loading<T> {
    /// Register the load before the read is issued.
    pub fn begin(conversation: ConversationId, deadline: u64, bound: usize) -> Self {
        Self {
            conversation,
            deadline,
            bound,
            held: VecDeque::new(),
        }
    }

    pub fn conversation(&self) -> &ConversationId {
        &self.conversation
    }

    pub fn deadline(&self) -> u64 {
        self.deadline
    }

    pub fn held(&self) -> usize {
        self.held.len()
    }

    pub fn expired(&self, now: u64) -> bool {
        now >= self.deadline
    }

    /// Hold a command until the load finishes. Refused past the deadline or
    /// over the bound; the command is handed back with the reason.
    pub fn hold(&mut self, command: T, now: u64) -> Result<(), (T, Refusal)> {
        if self.expired(now) {
            return Err((command, Refusal::Unavailable));
        }
        if self.held.len() >= self.bound {
            return Err((command, Refusal::Capacity));
        }
        self.held.push_back(command);
        Ok(())
    }

    /// The read returned. On success the owner is installed and the held
    /// commands are returned in arrival order to run next. A late, foreign
    /// or oversized snapshot refuses the load and hands the held commands
    /// back to be refused.
    pub fn finish(
        self,
        snapshot: Snapshot,
        limits: ConversationLimits,
        now: u64,
    ) -> Result<(Conversation, Vec<T>), (Refusal, Vec<T>)> {
        let held: Vec<T> = self.held.into_iter().collect();
        if now >= self.deadline {
            return Err((Refusal::Unavailable, held));
        }
        if snapshot.conversation != self.conversation {
            return Err((Refusal::WrongScope, held));
        }
        match Conversation::load(snapshot, limits) {
            Ok(c) => Ok((c, held)),
            Err(e) => Err((e, held)),
        }
    }

    /// The deadline fired before the read returned: refuse everything held.
    pub fn abandon(self) -> Vec<T> {
        self.held.into_iter().collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::membership::tests::{a, admin, cid, ident, orig, p, sid};
    use crate::membership::{Answer, Fact, RevocationCause, Role};

    fn member(identity: &str, epoch: u64, active: bool) -> Member {
        Member {
            identity: ident(identity),
            role: Role::participant(),
            epoch,
            active,
        }
    }

    fn snapshot(revision: u64, members: Vec<(&str, Member)>) -> Snapshot {
        Snapshot {
            conversation: cid("c1"),
            owner: ident("owner"),
            revision,
            members: members.into_iter().map(|(id, m)| (p(id), m)).collect(),
            invitations: Vec::new(),
        }
    }

    fn base() -> Snapshot {
        snapshot(
            7,
            vec![
                ("p-owner", member("owner", 1, true)),
                ("p-bob", member("bob", 2, true)),
                ("p-old", member("old", 1, false)),
            ],
        )
    }

    #[test]
    fn commands_wait_for_the_load_up_to_a_bound_and_run_in_order() {
        let mut l: Loading<&str> = Loading::begin(cid("c1"), 100, 2);
        l.hold("first", 10).unwrap();
        l.hold("second", 11).unwrap();
        assert_eq!(l.hold("third", 12), Err(("third", Refusal::Capacity)));
        let (c, held) = l.finish(base(), ConversationLimits::default(), 50).unwrap();
        assert_eq!(held, vec!["first", "second"]);
        assert_eq!(c.revision(), 7);
        assert_eq!(c.member(&p("p-bob")).unwrap().epoch, 2);
    }

    #[test]
    fn a_slow_load_refuses_at_the_callers_deadline() {
        let mut l: Loading<&str> = Loading::begin(cid("c1"), 100, 4);
        l.hold("cmd", 10).unwrap();
        assert_eq!(l.hold("late", 100), Err(("late", Refusal::Unavailable)));
        assert!(l.expired(100));
        // The read comes back after the deadline: refused, held work returned.
        let Err((why, held)) = l.finish(base(), ConversationLimits::default(), 101) else {
            panic!("late snapshot must be refused")
        };
        assert_eq!((why, held), (Refusal::Unavailable, vec!["cmd"]));
        // Or the deadline fires first: everything held is refused.
        let mut l: Loading<&str> = Loading::begin(cid("c1"), 100, 4);
        l.hold("cmd", 10).unwrap();
        assert_eq!(l.abandon(), vec!["cmd"]);
    }

    #[test]
    fn an_oversized_or_foreign_snapshot_refuses_the_load() {
        let limits = ConversationLimits {
            members: 1,
            ..ConversationLimits::default()
        };
        let l: Loading<()> = Loading::begin(cid("c1"), 100, 1);
        assert!(matches!(
            l.finish(base(), limits, 1),
            Err((Refusal::Capacity, _))
        ));
        let limits = ConversationLimits {
            member_records: 2,
            ..ConversationLimits::default()
        };
        let l: Loading<()> = Loading::begin(cid("c1"), 100, 1);
        assert!(matches!(
            l.finish(base(), limits, 1),
            Err((Refusal::Capacity, _))
        ));
        let l: Loading<()> = Loading::begin(cid("c2"), 100, 1);
        assert!(matches!(
            l.finish(base(), ConversationLimits::default(), 1),
            Err((Refusal::WrongScope, _))
        ));
    }

    #[test]
    fn intents_carry_their_base_and_a_refused_write_fences_and_reconciles() {
        let mut c = Conversation::load(base(), ConversationLimits::default()).unwrap();
        c.grant(&sid("s1"), &p("p-bob")).unwrap();
        let Ok(Answer::Applied(d)) = c.add(
            &orig("a1"),
            &admin("owner"),
            7,
            ident("carol"),
            p("p-carol"),
            Role::participant(),
        ) else {
            panic!()
        };
        let intent = d.intent.unwrap();
        assert_eq!((intent.base_revision, intent.revision), (7, 8));
        assert_eq!(c.unconfirmed(), 1);
        // The writer finds the durable revision moved on (another node, or a
        // lost update): it refuses. The owner stops deciding.
        c.write_refused(8);
        assert!(c.is_fenced());
        assert_eq!(c.leave(&orig("l"), &a("bob"), 8), Err(Refusal::Unavailable));
        assert_eq!(c.grant(&sid("s2"), &p("p-bob")), Err(Refusal::Unavailable));
        // Reload: durably, Bob was removed and rejoined (epoch 3), and Carol
        // was never added. Bob's epoch-2 dependents are revoked.
        let fresh = snapshot(
            9,
            vec![
                ("p-owner", member("owner", 1, true)),
                ("p-bob", member("bob", 3, true)),
            ],
        );
        let revocations = c.reconcile(&orig("reload").id, fresh).unwrap();
        assert_eq!(revocations.len(), 1);
        assert_eq!(
            (
                &revocations[0].participant,
                revocations[0].epoch,
                &revocations[0].sessions
            ),
            (&p("p-bob"), 2, &vec![sid("s1")])
        );
        assert!(!c.is_fenced());
        assert_eq!(c.revision(), 9);
        assert!(
            c.member(&p("p-carol")).is_none(),
            "the refused change is gone"
        );
        // The refused original is forgotten, so its retry is decided afresh.
        assert!(matches!(
            c.add(
                &orig("a1"),
                &admin("owner"),
                9,
                ident("carol"),
                p("p-carol"),
                Role::participant()
            ),
            Ok(Answer::Applied(_))
        ));
    }

    #[test]
    fn unload_waits_for_sessions_and_confirmations() {
        let mut c = Conversation::load(base(), ConversationLimits::default()).unwrap();
        assert!(c.can_unload());
        c.session_opened();
        assert!(!c.can_unload());
        let Ok(Answer::Applied(d)) = c.update_role(
            &orig("r"),
            &admin("owner"),
            7,
            &p("p-bob"),
            Role::observer(),
        ) else {
            panic!()
        };
        c.session_closed();
        assert!(!c.can_unload(), "an intent is still unconfirmed");
        c.confirm(d.revision);
        assert!(c.can_unload());
    }

    #[test]
    fn identity_revocation_closes_the_epoch_and_revokes_dependents_even_when_fenced() {
        let mut c = Conversation::load(base(), ConversationLimits::default()).unwrap();
        c.grant(&sid("s1"), &p("p-bob")).unwrap();
        let Answer::Applied(d) = c.revoke_identity(
            &orig("x"),
            &ident("bob"),
            RevocationCause::CredentialRevoked,
        ) else {
            panic!()
        };
        assert_eq!(d.revocations[0].sessions, vec![sid("s1")]);
        assert!(matches!(
            d.intent.unwrap().fact,
            Fact::MemberDeparted {
                departure: crate::membership::Departure::Revoked { .. },
                ..
            }
        ));
        // Fenced owner: still closes and revokes, writes nothing.
        let mut c = Conversation::load(base(), ConversationLimits::default()).unwrap();
        c.grant(&sid("s1"), &p("p-bob")).unwrap();
        c.write_refused(8);
        let Answer::Applied(d) =
            c.revoke_identity(&orig("y"), &ident("bob"), RevocationCause::IdentityRevoked)
        else {
            panic!()
        };
        assert!(d.intent.is_none());
        assert_eq!(d.revocations[0].epoch, 2);
        assert!(!c.member(&p("p-bob")).unwrap().active);
        // Not a member: nothing happens.
        assert!(matches!(
            c.revoke_identity(
                &orig("z"),
                &ident("nobody"),
                RevocationCause::IdentityRevoked
            ),
            Answer::Replay { .. }
        ));
    }
}
