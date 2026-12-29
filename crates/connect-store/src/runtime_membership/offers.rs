//! The standing under which a member's waiting offers were admitted.
//!
//! A Session's member list is installed again whenever a membership fact is
//! saved, whoever it concerns. An established appearance is carried into the
//! new list when its member's standing is the same (`presence.rs`). A waiting
//! offer is carried by the same judgement, made here inside the one
//! publication: nobody sees the new list while a lost standing is current.
//!
//! Carrying grants nothing. The activation takes a fresh write proof and reads
//! who hears whom from the list that is current then.
use super::*;

/// Empty until the member's first offer under this list, or after a loss.
#[derive(Default)]
pub(super) struct Standing(std::sync::Mutex<Option<Generation>>);

impl Standing {
    fn get(&self) -> Option<Generation> {
        self.0.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }
    /// The current value, or a new one in place of none or of a withdrawn one.
    fn current(&self) -> Generation {
        let mut slot = self.0.lock().unwrap_or_else(|e| e.into_inner());
        match slot.as_ref().filter(|live| live.current()) {
            Some(live) => live.clone(),
            None => slot.insert(Generation::default()).clone(),
        }
    }
    fn set(&self, carried: Generation) {
        *self.0.lock().unwrap_or_else(|e| e.into_inner()) = Some(carried);
    }
}

impl Member {
    /// The live value a new offer of this member is admitted under. A retired
    /// list grants none: its own withdrawn generation is the answer.
    pub(super) fn offer_standing(&self, session: &Session) -> Generation {
        if !session.generation.current() {
            return session.generation.clone();
        }
        self.offers.current()
    }

    /// Nothing about this person changed that an offer was admitted with.
    fn stands_as(&self, new: &Member) -> bool {
        self.active
            && new.active
            && self.identity == new.identity
            && self.kind == new.kind
            && self.epoch == new.epoch
            && self.role == new.role
            && self.session_role == new.session_role
            && self.left == new.left
            && self.invited == new.invited
            && self.present_role == new.present_role
            && self.accepted == new.accepted
    }

    /// The same person, who may meanwhile have accepted or connected. Nothing
    /// was taken from them and their place in the conversation is the same.
    fn stays_beside(&self, new: &Member) -> bool {
        new.active
            && self.identity == new.identity
            && self.kind == new.kind
            && self.epoch == new.epoch
            && self.role == new.role
            && self.session_role == new.session_role
            && !new.left
            && (self.present_role.is_none() || self.present_role == new.present_role)
            && (self.accepted.is_none() || self.accepted == new.accepted)
    }
}

impl Session {
    /// End every waiting offer admitted under this list.
    pub(super) fn withdraw_offers(&self, withdrawals: &mut Withdrawals) {
        for standing in self.original.values().filter_map(|m| m.offers.get()) {
            withdrawals.invalidate(&standing);
        }
    }

    /// The Session an offer was admitted into goes on unchanged for it: the
    /// same routing, conversation and reconnect state, nobody removed or
    /// given another role. A member who accepts or connects raises the
    /// topology revision, so that number is not compared. A device move is
    /// told by its publisher (`moving`).
    fn continues_for_offers(&self, new: &Session) -> bool {
        let (a, b) = (&self.view.session, &new.view.session);
        self.continues(new)
            && new.generation.current()
            && self.owner == new.owner
            && self.view.conversation_revision == new.view.conversation_revision
            && self.view.closed == new.view.closed
            && self.reconnect_deadline == new.reconnect_deadline
            && self.counterpart == new.counterpart
            && a.is_main == b.is_main
            && a.media == b.media
            && a.capabilities_offer == b.capabilities_offer
            && self.original.iter().filter(|(_, m)| m.active).all(|(pid, prior)| {
                new.original
                    .get(pid)
                    .is_some_and(|member| prior.stays_beside(member))
            })
    }

    /// Called under the directory lock of the publication that replaced this
    /// list by `next`. Each waiting offer either goes on under the same live
    /// value in `next`, or ends here.
    pub(super) fn transfer_offers(
        &self,
        next: Option<&Session>,
        moving: bool,
        withdrawals: &mut Withdrawals,
    ) {
        let compatible = next.filter(|new| !moving && self.continues_for_offers(new));
        for (pid, prior) in &self.original {
            let Some(standing) = prior.offers.get() else {
                continue;
            };
            let member = compatible
                .and_then(|new| new.original.get(pid))
                .filter(|member| standing.current() && prior.stands_as(member));
            match member {
                Some(member) => member.offers.set(standing),
                None => withdrawals.invalidate(&standing),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use connect_protocol::membership::MemberView;
    use connect_protocol::provisioning::IdentityKind;
    use connect_protocol::session_control::SessionView;
    use serde_json::json;

    const OWNER: &str = "p-owner";
    const ASSISTANT: &str = "p-assistant";
    const PHONE: &str = "p-phone";

    fn member(pid: &str, kind: IdentityKind, state: &str) -> RuntimeRosterMember {
        RuntimeRosterMember {
            invitation: None,
            member: MemberView {
                participant_id: pid.into(),
                conversation_id: "room".into(),
                identity_id: format!("id-{pid}"),
                kind,
                role: "participant".into(),
                membership_epoch: 1,
                active: true,
                removal_reason: None,
            },
            state: state.into(),
            role: "participant".into(),
            accepted: (state == "present").then(|| json!({"audio":["opus"]})),
        }
    }

    /// The owner and the assistant are in; the dialed phone still rings.
    fn ringing() -> RuntimeRoster {
        RuntimeRoster {
            closed: false,
            codec_policy: None,
            record_retention: None,
            terminal_reason_code: None,
            record_connections: Vec::new(),
            counterpart_identity: format!("id-{ASSISTANT}"),
            session: SessionView {
                id: "call".into(),
                conversation_id: "room".into(),
                state: "accepted".into(),
                media: vec!["audio".into()],
                intent: Some("call".into()),
                capabilities_offer: Some(json!({"audio":["opus"]})),
                codec_preferences: Vec::new(),
                is_main: true,
                revision: 3,
                topology_revision: 2,
                created_at: 1,
                updated_at: 1,
                ended_reason: None,
            },
            reconnect_deadline: None,
            initiator_identity: format!("id-{OWNER}"),
            conversation_k: 7,
            conversation_revision: 4,
            tenant: "tenant".into(),
            members: vec![
                member(OWNER, IdentityKind::Human, "present"),
                member(ASSISTANT, IdentityKind::Ai, "present"),
                member(PHONE, IdentityKind::Human, "invited"),
            ],
        }
    }

    /// The same list after the phone's own acceptance was saved.
    fn answered() -> RuntimeRoster {
        let mut next = ringing();
        next.session.revision += 1;
        next.session.topology_revision += 1;
        next.session.updated_at += 1;
        next.members[2] = member(PHONE, IdentityKind::Human, "present");
        next
    }

    fn edit(pid: &str, change: impl Fn(&mut RuntimeRosterMember)) -> RuntimeRoster {
        let mut next = answered();
        let entry = next.members.iter_mut().find(|m| m.member.participant_id == pid);
        change(entry.unwrap());
        next
    }

    struct Waiting {
        old: Session,
        standing: Generation,
    }

    /// The assistant's offer was admitted while the phone rang.
    fn waiting(who: &str) -> Waiting {
        let old = ringing().build(None).unwrap();
        let standing = old.original[who].offer_standing(&old);
        assert!(standing.current());
        assert!(old.original[who].offer_standing(&old).same(&standing));
        Waiting { old, standing }
    }

    /// True when the offer goes on. A later offer of the same member is then
    /// admitted under the very same value; after a loss under another one,
    /// exactly as if nothing had waited.
    fn published(w: &Waiting, who: &str, next: Option<RuntimeRoster>, moving: bool) -> bool {
        let next = next.map(|roster| roster.build(None).unwrap());
        let mut ended = Withdrawals::default();
        w.old.transfer_offers(next.as_ref(), moving, &mut ended);
        let later = next
            .as_ref()
            .and_then(|new| new.original.get(who).map(|m| m.offer_standing(new)));
        let same = later.is_some_and(|later| later.same(&w.standing));
        assert_eq!(same, w.standing.current());
        same
    }

    #[test]
    fn another_members_answer_keeps_a_waiting_offer() {
        for who in [ASSISTANT, OWNER] {
            let w = waiting(who);
            assert!(published(&w, who, Some(answered()), false));
            // Published once more with nothing new.
            let again = waiting(who);
            assert!(published(&again, who, Some(ringing()), false));
        }
    }

    #[test]
    fn a_newly_invited_member_keeps_a_waiting_offer() {
        let w = waiting(ASSISTANT);
        let mut next = answered();
        next.members
            .push(member("p-guest", IdentityKind::Human, "invited"));
        assert!(published(&w, ASSISTANT, Some(next), false));
    }

    #[test]
    fn a_change_to_the_offering_member_ends_the_waiting_offer() {
        type Change = fn(&mut RuntimeRosterMember);
        let changes: [(&str, Change); 8] = [
            ("removed", |m| m.state = "removed".into()),
            ("inactive", |m| m.member.active = false),
            ("left", |m| m.state = "left".into()),
            ("readmitted", |m| m.member.membership_epoch = 2),
            ("conversation role", |m| m.member.role = "observer".into()),
            ("session role", |m| m.role = "observer".into()),
            ("another person", |m| m.member.identity_id = "id-other".into()),
            ("accepted otherwise", |m| {
                m.accepted = Some(json!({"audio":["pcmu"]}))
            }),
        ];
        for (name, change) in changes {
            let w = waiting(ASSISTANT);
            assert!(
                !published(&w, ASSISTANT, Some(edit(ASSISTANT, change)), false),
                "{name}"
            );
        }
    }

    #[test]
    fn a_member_taken_out_of_the_audience_ends_the_waiting_offer() {
        type Change = fn(&mut RuntimeRosterMember);
        let changes: [(&str, Change); 6] = [
            ("removed", |m| m.state = "removed".into()),
            ("inactive", |m| m.member.active = false),
            ("left", |m| m.state = "left".into()),
            ("readmitted", |m| m.member.membership_epoch = 2),
            ("conversation role", |m| m.member.role = "observer".into()),
            ("session role", |m| m.role = "observer".into()),
        ];
        for (name, change) in changes {
            for other in [OWNER, PHONE] {
                let w = waiting(ASSISTANT);
                assert!(
                    !published(&w, ASSISTANT, Some(edit(other, change)), false),
                    "{name} {other}"
                );
            }
        }
        // Somebody missing from the new list was taken out as well.
        let w = waiting(ASSISTANT);
        let mut next = answered();
        next.members.remove(0);
        assert!(!published(&w, ASSISTANT, Some(next), false));
    }

    #[test]
    fn a_changed_session_ends_the_waiting_offer() {
        type Change = fn(&mut RuntimeRoster);
        let changes: [(&str, Change); 11] = [
            ("ended", |r| r.session.state = "ended".into()),
            ("conversation closed", |r| r.closed = true),
            ("not yet accepted", |r| r.session.state = "invited".into()),
            ("conversation changed", |r| r.conversation_revision += 1),
            ("handed to another", |r| {
                r.counterpart_identity = format!("id-{PHONE}")
            }),
            ("another inviter", |r| {
                r.initiator_identity = format!("id-{PHONE}")
            }),
            ("reconnecting", |r| r.reconnect_deadline = Some(9)),
            ("no longer main", |r| r.session.is_main = false),
            ("media", |r| r.session.media.push("video".into())),
            ("capabilities", |r| {
                r.session.capabilities_offer = Some(json!({"audio":["pcmu"]}))
            }),
            ("another tenant", |r| r.tenant = "other".into()),
        ];
        for (name, change) in changes {
            let w = waiting(ASSISTANT);
            let mut next = answered();
            change(&mut next);
            assert!(!published(&w, ASSISTANT, Some(next), false), "{name}");
        }
    }

    #[test]
    fn a_device_move_or_a_removed_session_ends_the_waiting_offer() {
        let w = waiting(ASSISTANT);
        assert!(!published(&w, ASSISTANT, Some(answered()), true));
        let w = waiting(ASSISTANT);
        assert!(!published(&w, ASSISTANT, None, false));
    }

    #[test]
    fn a_list_published_as_already_retired_carries_nothing() {
        let w = waiting(ASSISTANT);
        let next = answered().build(None).unwrap();
        let mut ended = Withdrawals::default();
        ended.invalidate(&next.generation);
        w.old.transfer_offers(Some(&next), false, &mut ended);
        assert!(!w.standing.current());
        // And it admits no offer of its own.
        assert!(!next.original[ASSISTANT].offer_standing(&next).current());
    }

    #[test]
    fn withdrawing_a_list_ends_every_waiting_offer_of_it() {
        let w = waiting(ASSISTANT);
        let owner = w.old.original[OWNER].offer_standing(&w.old);
        assert!(!owner.same(&w.standing));
        let mut ended = Withdrawals::default();
        w.old.withdraw_offers(&mut ended);
        assert!(!w.standing.current() && !owner.current());
    }

    #[test]
    fn an_ended_offer_is_not_revived_by_a_later_harmless_publication() {
        let w = waiting(ASSISTANT);
        let lost = edit(ASSISTANT, |m| m.role = "observer".into());
        let lost = lost.build(None).unwrap();
        let mut ended = Withdrawals::default();
        w.old.transfer_offers(Some(&lost), false, &mut ended);
        assert!(!w.standing.current());
        let back = answered().build(None).unwrap();
        lost.transfer_offers(Some(&back), false, &mut ended);
        assert!(!w.standing.current());
        assert!(back.original[ASSISTANT].offer_standing(&back).current());
    }
}
