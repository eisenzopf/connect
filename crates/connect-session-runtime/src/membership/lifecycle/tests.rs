use super::*;
use crate::ids::TrackId;
use crate::membership::tests::{a, cid, grant, orig, p, sid};

mod cancellation;
mod ending;
mod interruption;
mod invitations;
mod replay;
mod replies;
mod returning;
mod terminal_commit;
use cancellation::cancel;

fn c(x: &str) -> ConnectionId {
    ConnectionId::new(x).unwrap()
}

fn audio() -> TrackId {
    TrackId::new("audio").unwrap()
}

fn edge(src: &str, rx: &str) -> Edge {
    Edge {
        source: c(src),
        receiver: c(rx),
        track: audio(),
    }
}

fn applied(answer: Result<Answer, Refusal>) -> Decision {
    match answer {
        Ok(Answer::Applied(d)) => *d,
        other => panic!("expected applied, got {other:?}"),
    }
}

fn opened(creator: &str, invited: &[&str]) -> (SessionMembership, Session, Decision) {
    let mut m = SessionMembership::new(cid("c1"), sid("s1"), SessionLimits::default());
    let mut s = Session::new(16);
    let d = applied(m.open(
        &mut s,
        &orig("open"),
        grant(creator, 1),
        invited.iter().map(|i| grant(i, 1)).collect(),
    ));
    (m, s, d)
}

#[test]
fn appearance_role_requires_the_accepted_identity_and_original_epoch() {
    let (roster, _session, _) = opened("alice", &["bob"]);
    let original = SessionMember {
        participant: p("alice"),
        identity: grant("alice", 1).identity,
        epoch: 1,
    };
    assert_eq!(roster.appearance_role(&original), Ok(&Role::participant()));
    let mut stale = original.clone();
    stale.epoch += 1;
    assert_eq!(roster.appearance_role(&stale), Err(Refusal::StaleEpoch));
    let mut crossed = original;
    crossed.identity = grant("bob", 1).identity;
    assert_eq!(roster.appearance_role(&crossed), Err(Refusal::WrongScope));
    crossed.participant = p("bob");
    assert_eq!(roster.appearance_role(&crossed), Err(Refusal::WrongState));
}

fn revocation(who: &str, epoch: u64) -> Revocation {
    Revocation {
        original: orig("rm").id,
        conversation: cid("c1"),
        participant: p(who),
        epoch,
        sessions: vec![sid("s1")],
    }
}

/// Alice calls Bob and Carol; Bob accepts; Alice and Bob talk.
fn call() -> (SessionMembership, Session) {
    let (mut m, mut s, _) = opened("alice", &["bob", "carol"]);
    applied(m.accept(&mut s, &orig("acc"), &a("bob"), Some(0)));
    m.attach(&mut s, &a("alice"), c("alice-1")).unwrap();
    m.attach(&mut s, &a("bob"), c("bob-1")).unwrap();
    m.subscribe(&mut s, edge("alice-1", "bob-1")).unwrap();
    m.subscribe(&mut s, edge("bob-1", "alice-1")).unwrap();
    (m, s)
}

fn removed_edges(effects: &[Effect]) -> Vec<Edge> {
    effects
        .iter()
        .flat_map(|e| match e {
            Effect::FenceRoutes { removed, .. } => removed.clone(),
            _ => Vec::new(),
        })
        .collect()
}

#[test]
fn open_with_invitees_waits_for_acceptance_and_solo_starts_accepted() {
    let (m, s, d) = opened("alice", &["bob"]);
    assert_eq!(m.phase(), Phase::Invited);
    assert!(matches!(
        d.intent.unwrap().fact,
        Fact::SessionOpened {
            phase: Phase::Invited,
            ..
        }
    ));
    assert_eq!(
        s.permit_of(&p("alice")),
        None,
        "nobody is permitted before acceptance"
    );
    let (m, s, _) = opened("alice", &[]);
    assert_eq!(m.phase(), Phase::Accepted);
    assert!(s.permit_of(&p("alice")).is_some());
}

#[test]
fn open_replays_and_a_second_open_is_refused() {
    let (mut m, mut s, _) = opened("alice", &["bob"]);
    assert_eq!(
        m.open(
            &mut s,
            &orig("open"),
            grant("alice", 1),
            vec![grant("bob", 1)]
        ),
        Ok(Answer::Replay { revision: 0 })
    );
    assert_eq!(
        m.open(&mut s, &orig("other"), grant("alice", 1), vec![]),
        Err(Refusal::WrongState)
    );
}

#[test]
fn a_reserved_owner_refuses_everything_but_open_and_records_revocations() {
    let mut m = SessionMembership::new(cid("c1"), sid("s1"), SessionLimits::default());
    let mut s = Session::new(4);
    assert_eq!(
        m.accept(&mut s, &orig("x"), &a("bob"), Some(0)),
        Err(Refusal::WrongState)
    );
    assert_eq!(m.attach(&mut s, &a("bob"), c("b")), Err(Refusal::Forbidden));
    assert_eq!(
        m.revoke(&mut s, &revocation("bob", 1)).unwrap().intent,
        None
    );
    assert_eq!(m.closed_epoch(&p("bob")), 1);
    assert_eq!(
        m.open(&mut s, &orig("o"), grant("alice", 1), vec![grant("bob", 1)]),
        Err(Refusal::StaleEpoch)
    );
    assert_eq!(m.phase(), Phase::Reserved, "refusal changed nothing");
}

#[test]
fn grants_for_another_scope_are_refused() {
    let mut m = SessionMembership::new(cid("c1"), sid("s1"), SessionLimits::default());
    let mut s = Session::new(4);
    let mut g = grant("bob", 1);
    g.session = sid("s2");
    assert_eq!(
        m.open(&mut s, &orig("o"), grant("alice", 1), vec![g]),
        Err(Refusal::WrongScope)
    );
}

#[test]
fn nobody_attaches_before_acceptance_and_strangers_never_do() {
    let (mut m, mut s, _) = opened("alice", &["bob"]);
    assert_eq!(
        m.attach(&mut s, &a("alice"), c("x")),
        Err(Refusal::Forbidden)
    );
    assert_eq!(
        s.attach(c("x"), p("alice")),
        Err(MoveError::NotPermitted),
        "the route owner itself refuses, whoever calls"
    );
    applied(m.accept(&mut s, &orig("acc"), &a("bob"), Some(0)));
    assert_eq!(
        m.attach(&mut s, &a("mallory"), c("m")),
        Err(Refusal::Forbidden)
    );
    assert_eq!(s.attach(c("m"), p("mallory")), Err(MoveError::NotPermitted));
    assert!(m.attach(&mut s, &a("alice"), c("x")).is_ok());
}

#[test]
fn stale_expected_revision_and_digest_conflicts_are_refused() {
    let (mut m, mut s, _) = opened("alice", &["bob"]);
    assert_eq!(
        m.accept(&mut s, &orig("acc"), &a("bob"), Some(5)),
        Err(Refusal::StaleRevision)
    );
    assert_eq!(
        m.accept(&mut s, &orig("acc"), &a("bob"), None),
        Err(Refusal::StaleRevision)
    );
    applied(m.accept(&mut s, &orig("acc"), &a("bob"), Some(0)));
    assert_eq!(
        m.accept(&mut s, &orig("acc"), &a("bob"), Some(0)),
        Ok(Answer::Replay { revision: 1 })
    );
    let other = Original {
        id: orig("acc").id,
        digest: "different".into(),
    };
    assert_eq!(
        m.accept(&mut s, &other, &a("bob"), Some(1)),
        Err(Refusal::Conflict)
    );
}

#[test]
fn unguarded_callers_cannot_restore_a_revoked_route() {
    let (mut m, mut s) = call();
    m.revoke(&mut s, &revocation("bob", 1)).unwrap();
    // Bob's attachment was retired; a caller holding an old programme
    // (as handoff restoration does) tries to put Bob's routes back.
    assert_eq!(
        s.subscribe(edge("alice-1", "bob-1")),
        Err(MoveError::UnknownAttachment)
    );
    // An attachment of Bob's that is still live cannot get routes either.
    assert_eq!(s.attach(c("bob-2"), p("bob")), Err(MoveError::NotPermitted));
    // set_programme clips: the permitted part of a change still applies.
    let (mut m, mut s) = call();
    applied(m.accept(&mut s, &orig("acc2"), &a("carol"), Some(1)));
    m.attach(&mut s, &a("carol"), c("carol-1")).unwrap();
    // Bob's second device reached the route owner directly; this owner
    // does not record it, so it stays live after the revocation.
    s.attach(c("bob-side"), p("bob")).unwrap();
    m.revoke(&mut s, &revocation("bob", 1)).unwrap();
    s.set_programme(
        &c("alice-1"),
        &[(c("bob-side"), audio()), (c("carol-1"), audio())],
    )
    .unwrap();
    assert!(s.edges().any(|e| *e == edge("carol-1", "alice-1")));
    assert!(s.edges().all(|e| e.source != c("bob-side")));
}

#[test]
fn send_withdrawal_keeps_what_a_participant_hears() {
    let (mut m, mut s) = call();
    applied(m.set_role(
        &mut s,
        &orig("r"),
        &a("alice"),
        Some(1),
        &p("bob"),
        Role::observer(),
    ));
    assert!(
        s.edges().any(|e| *e == edge("alice-1", "bob-1")),
        "still hears Alice"
    );
    assert!(s.edges().all(|e| e.source != c("bob-1")), "no longer heard");
    assert_eq!(
        s.subscribe(edge("bob-1", "alice-1")),
        Err(MoveError::NotPermitted)
    );
    // Receive-only withdrawal by the route owner: Bob still speaks.
    let (_, mut s) = call();
    s.permit(
        &p("bob"),
        Some(Permit {
            epoch: 1,
            may_send: true,
            may_receive: false,
        }),
    );
    assert!(s.edges().any(|e| *e == edge("bob-1", "alice-1")));
    assert!(s.edges().all(|e| e.receiver != c("bob-1")));
}

#[test]
fn leave_fences_the_leaver_in_the_same_turn_and_spares_others() {
    let (mut m, mut s) = call();
    assert_eq!(
        m.attach(&mut s, &a("carol"), c("carol-1")),
        Err(Refusal::Forbidden),
        "invited is not present"
    );
    applied(m.accept(&mut s, &orig("acc2"), &a("carol"), Some(1)));
    m.attach(&mut s, &a("carol"), c("carol-1")).unwrap();
    m.subscribe(&mut s, edge("alice-1", "carol-1")).unwrap();
    let d = applied(m.leave(&mut s, &orig("l"), &a("bob"), Some(2), &p("bob")));
    let removed = removed_edges(&d.effects);
    assert!(removed.contains(&edge("alice-1", "bob-1")));
    assert!(removed.contains(&edge("bob-1", "alice-1")));
    s.publish_routes();
    let view = s.route_view().current();
    assert!(!view.admits(&c("alice-1"), &c("bob-1"), &audio()));
    assert!(view.fences_send("bob-1") && view.fences_receive("bob-1"));
    assert!(view.admits(&c("alice-1"), &c("carol-1"), &audio()));
    assert_eq!(
        d.releases,
        vec![Release {
            session: sid("s1"),
            participant: p("bob"),
            epoch: 1
        }]
    );
    assert_eq!(m.phase(), Phase::Accepted);
    assert_eq!(s.permit_of(&p("bob")), None);
}

#[test]
fn revocation_removes_and_fences_at_once_and_closes_the_epoch() {
    let (mut m, mut s) = call();
    let r = revocation("bob", 1);
    let d = m.revoke(&mut s, &r).unwrap();
    assert_eq!(m.presence(&p("bob")).unwrap().state, PresenceState::Removed);
    assert!(removed_edges(&d.effects).contains(&edge("alice-1", "bob-1")));
    assert!(matches!(
        d.intent.as_ref().unwrap().fact,
        Fact::ParticipantRemoved { ending: None, .. }
    ));
    assert!(d.releases.is_empty(), "the conversation already dropped it");
    s.publish_routes();
    assert!(s.route_view().current().fences_send("bob-1"));
    assert_eq!(
        m.revoke(&mut s, &r).unwrap().intent,
        None,
        "repeat changes nothing"
    );
    let rev = m.revision();
    assert_eq!(
        m.invite(
            &mut s,
            &orig("re"),
            &a("alice"),
            Some(rev),
            vec![grant("bob", 1)]
        ),
        Err(Refusal::StaleEpoch)
    );
    applied(m.invite(
        &mut s,
        &orig("re2"),
        &a("alice"),
        Some(rev),
        vec![grant("bob", 2)],
    ));
}

fn moving_call() -> (SessionMembership, Session, crate::CutPlan) {
    use crate::moves::{MoveRequest, MoveVariant};
    use crate::session::{AdmitOutcome, Direction, TrackKey};
    let (mut m, mut s) = call();
    m.attach(&mut s, &a("bob"), c("bob-2")).unwrap();
    let rx = TrackKey {
        track: audio(),
        direction: Direction::Receive,
    };
    let AdmitOutcome::Accepted(effects) = s
        .admit(MoveRequest {
            engagement: crate::SessionEngagement::Active,
            expected_revision: 1,
            original: orig("mv").id,
            digest: "d".into(),
            variant: MoveVariant::ReplaceAttachment {
                participant: p("bob"),
                old: c("bob-1"),
                new: c("bob-2"),
            },
            required: vec![rx.clone()],
            deadline: 100,
            drain: None,
            durable: false,
            successor_may_receive: [c("alice-1")].into(),
        })
        .unwrap()
    else {
        panic!()
    };
    let generation = effects
        .iter()
        .find_map(|e| match e {
            Effect::Prepare { generation, .. } => Some(*generation),
            _ => None,
        })
        .unwrap();
    s.observe_ready(&orig("mv").id, &rx, generation);
    let plan = s.begin_cut(&orig("mv").id, 10).unwrap();
    (m, s, plan)
}

#[test]
fn published_move_invalidates_an_earlier_roster_revision_and_preserves_the_next_fact() {
    let (mut m, mut s, plan) = moving_call();
    assert_eq!(m.revision(), 1);
    s.complete_cut(&plan.attempt, crate::CutOutcome::Published, 11)
        .unwrap();
    assert_eq!(m.revision(), 2);
    let request = orig("later");
    assert_eq!(
        m.invite(
            &mut s,
            &request,
            &a("alice"),
            Some(1),
            vec![grant("new", 1)]
        ),
        Err(Refusal::StaleRevision)
    );
    let answer = applied(m.invite(
        &mut s,
        &request,
        &a("alice"),
        Some(2),
        vec![grant("new", 1)],
    ));
    let intent = answer.intent.unwrap();
    assert_eq!((intent.base_revision, intent.revision), (2, 3));
    assert_eq!((m.revision(), s.topology_revision()), (3, 3));
}

#[test]
#[cfg(feature = "store-projection")]
fn an_invitation_and_a_roster_owned_cut_each_advance_once() {
    let (mut owner, mut s, plan) = moving_call();
    assert_eq!(
        s.follow_store_cut(&plan.attempt),
        Err(crate::MoveError::NotPermitted)
    );
    let added = applied(owner.invite(
        &mut s,
        &orig("during"),
        &a("alice"),
        Some(1),
        vec![grant("new", 1)],
    ));
    assert_eq!(added.revision, 2);
    assert!(s.owns_cut(&plan));
    s.complete_cut(&plan.attempt, crate::CutOutcome::Published, 11)
        .unwrap();
    assert_eq!((owner.revision(), s.topology_revision()), (3, 3));
}

/// Bob hands his speaking role to Carol; her cut is published. The
/// roster stood at revision 2 when the handoff was admitted.
#[cfg(feature = "test-support")]
fn published_handoff() -> (SessionMembership, Session, crate::CutAttempt) {
    let (m, mut s, attempt) = switching_handoff();
    s.complete_cut(&attempt, crate::CutOutcome::Published, 11)
        .unwrap();
    // The media moved and the cut holds revision 3 for its commit.
    assert!(!s.attachment(&c("bob-1")).unwrap().sends);
    assert_eq!((m.revision(), s.topology_revision()), (3, 3));
    (m, s, attempt)
}

/// The same handoff while its cut is still in flight.
fn switching_handoff() -> (SessionMembership, Session, crate::CutAttempt) {
    use crate::moves::{Disposition, MoveRequest, MoveVariant, RoleScope};
    use crate::session::{AdmitOutcome, Direction, TrackKey};
    let (mut m, mut s) = call();
    applied(m.accept(&mut s, &orig("acc-carol"), &a("carol"), Some(1)));
    m.attach(&mut s, &a("carol"), c("carol-1")).unwrap();
    let rx = TrackKey {
        track: audio(),
        direction: Direction::Receive,
    };
    let AdmitOutcome::Accepted(effects) = s
        .admit(MoveRequest {
            engagement: crate::SessionEngagement::Active,
            expected_revision: 2,
            original: orig("handoff").id,
            digest: "d".into(),
            variant: MoveVariant::TransferResponsibility {
                from: p("bob"),
                from_connection: c("bob-1"),
                to: p("carol"),
                to_connection: c("carol-1"),
                disposition: Disposition::Observe,
                scope: RoleScope::Session,
            },
            required: vec![rx.clone()],
            deadline: 100,
            drain: None,
            durable: false,
            successor_may_receive: [c("alice-1")].into(),
        })
        .unwrap()
    else {
        panic!()
    };
    let generation = effects
        .iter()
        .find_map(|e| match e {
            Effect::Prepare { generation, .. } => Some(*generation),
            _ => None,
        })
        .unwrap();
    s.observe_ready(&orig("handoff").id, &rx, generation);
    let plan = s.begin_cut(&orig("handoff").id, 10).unwrap();
    (m, s, plan.attempt)
}

#[cfg(feature = "test-support")]
fn confirm(reservation: Option<crate::CutAttempt>, expected: u64) -> MembershipRequest {
    MembershipRequest {
        original: orig("topology_handoff"),
        actor: a("alice"),
        expected: Some(expected),
        action: MembershipAction::ConfirmTopology {
            handoff: Some((
                p("carol"),
                1,
                Role::new("consultant").unwrap(),
                p("bob"),
                1,
                false,
            )),
            reservation,
        },
        deadline: 100,
    }
}

#[test]
#[cfg(feature = "test-support")]
fn a_handoffs_signed_commit_records_the_revision_its_published_cut_reserved() {
    let (mut m, mut s, attempt) = published_handoff();
    let decision = applied(m.decide_for_test(&mut s, &confirm(Some(attempt.clone()), 2)));
    let intent = decision.intent.unwrap();
    assert_eq!((intent.base_revision, intent.revision), (2, 3));
    assert_eq!(decision.revision, 3);
    assert_eq!(s.topology_revision(), 3);
    assert_eq!(m.presence(&p("carol")).unwrap().role.as_str(), "consultant");
    // A retry of the same signed commit is answered from the record.
    assert!(matches!(
        m.decide_for_test(&mut s, &confirm(Some(attempt), 2)),
        Ok(Answer::Replay { revision: 3 })
    ));
}

#[test]
#[cfg(feature = "test-support")]
fn only_the_exact_published_handoff_may_commit_its_reserved_revision() {
    let (mut m, mut s, attempt) = published_handoff();
    let mut other_move = attempt.clone();
    other_move.original = orig("another-handoff").id;
    let mut other_attempt = attempt.clone();
    other_attempt.sequence += 1;
    for (reservation, expected) in [
        (None, 2),
        (Some(other_move), 2),
        (Some(other_attempt), 2),
        (Some(attempt.clone()), 1),
        (Some(attempt.clone()), 3),
    ] {
        assert_eq!(
            m.decide_for_test(&mut s, &confirm(reservation, expected))
                .err(),
            Some(Refusal::StaleRevision)
        );
    }
    // Nothing else builds on the reserved revision in the window either.
    for expected in [2, 3] {
        let invite = MembershipRequest {
            original: orig("during"),
            actor: a("alice"),
            expected: Some(expected),
            action: MembershipAction::Invite {
                invited: vec![grant("dave", 1)],
            },
            deadline: 100,
        };
        assert_eq!(
            m.decide_for_test(&mut s, &invite).err(),
            Some(Refusal::StaleRevision)
        );
    }
    assert_eq!((m.revision(), s.topology_revision()), (3, 3));
    applied(m.decide_for_test(&mut s, &confirm(Some(attempt), 2)));
}

#[test]
#[cfg(feature = "test-support")]
fn a_handoff_failing_after_its_cut_returns_to_the_journaled_revision() {
    let (mut m, mut s, attempt) = published_handoff();
    let mut other = attempt.clone();
    other.original = orig("another-handoff").id;
    assert!(s.release_handoff_reservation(&other).is_empty());
    assert_eq!(s.topology_revision(), 3);
    s.release_handoff_reservation(&attempt);
    // The media stay where the cut put them; the revision is the journal's.
    assert!(!s.attachment(&c("bob-1")).unwrap().sends);
    assert_eq!((m.revision(), s.topology_revision()), (2, 2));
    assert!(s.handoff_reservation.is_none());
    // A later confirmation of the same handoff takes the ordinary path once.
    let decision = applied(m.decide_for_test(&mut s, &confirm(Some(attempt), 2)));
    assert_eq!(decision.revision, 3);
}

#[test]
fn a_replacement_cut_reserves_no_revision() {
    let (_, mut s, plan) = moving_call();
    s.complete_cut(&plan.attempt, crate::CutOutcome::Published, 11)
        .unwrap();
    assert!(s.handoff_reservation.is_none());
}

#[test]
fn revocation_during_a_cut_in_flight_fences_the_sender_now() {
    let (mut m, mut s, _) = moving_call();
    let d = m.revoke(&mut s, &revocation("bob", 1)).unwrap();
    assert!(
        d.effects.iter().any(|e| matches!(
            e,
            Effect::FenceSenders { senders } if senders.contains(&c("bob-1"))
        )),
        "the in-flight incumbent stops sending in this turn"
    );
    assert!(!s.attachment(&c("bob-1")).unwrap().sends);
    assert!(!s.attachment(&c("bob-2")).unwrap().sends);
}

#[test]
fn revocation_fences_attachments_this_owner_did_not_record() {
    // An attachment of Bob's admitted by Session's gate directly (not
    // through this owner) still loses every route at revocation.
    let (mut m, mut s) = call();
    s.attach(c("bob-side"), p("bob")).unwrap();
    s.subscribe(edge("alice-1", "bob-side")).unwrap();
    s.subscribe(edge("bob-side", "alice-1")).unwrap();
    let d = m.revoke(&mut s, &revocation("bob", 1)).unwrap();
    let removed = removed_edges(&d.effects);
    assert!(removed.contains(&edge("alice-1", "bob-side")));
    assert!(removed.contains(&edge("bob-side", "alice-1")));
    assert!(!s.attachment(&c("bob-side")).unwrap().sends);
    assert_eq!(
        s.subscribe(edge("alice-1", "bob-side")),
        Err(MoveError::NotPermitted)
    );
}

/// ORCH-CONSULT/isolation-failed and hold-end-failed. The end needs nobody's
/// right, cuts everyone off at once and is recorded only after the join.
#[test]
fn a_call_the_server_cannot_restore_ends_now_and_is_recorded_after_the_join() {
    let (mut m, mut s, _) = opened("alice", &[]);
    m.attach(&mut s, &a("alice"), c("alice-1")).unwrap();
    m.confirm_start(&s, "c1", "s1", m.revision()).unwrap();
    let reason = orig("consultation-end-failed").id;
    assert!(m.failure_joined(&mut s, &reason).is_err());
    let effects = m.fail(&mut s).unwrap();
    assert!(effects.iter().any(
        |e| matches!(e, Effect::FenceRoutes { senders, .. } if senders.contains(&c("alice-1")))
    ));
    // It fails once, and nobody can start another end or come back.
    assert!(m.failing(&s) && m.fail(&mut s).is_err());
    assert!(m.grace_timer().is_none());
    assert_eq!(
        m.begin_end(&mut s, &orig("e"), &a("alice"), Some(1), 0, "bye")
            .err(),
        Some(Refusal::Ended)
    );
    let ended = m.failure_joined(&mut s, &reason).unwrap();
    assert!(matches!(
        ended.intent.unwrap().fact,
        Fact::SessionEnded { by: None, .. }
    ));
    assert_eq!(m.phase(), Phase::Ended(EndKind::Ended));
    assert!(!m.failing(&s) && m.failure_joined(&mut s, &reason).is_err());
}

#[test]
fn removing_the_last_live_participant_fences_now_and_ends_only_after_grace_and_join() {
    let (mut m, mut s, _) = opened("alice", &[]);
    m.attach(&mut s, &a("alice"), c("alice-1")).unwrap();
    m.confirm_start(&s, "c1", "s1", m.revision()).unwrap();
    let d = m.revoke(&mut s, &revocation("alice", 1)).unwrap();
    assert_eq!(m.phase(), Phase::Accepted);
    assert!(d.intent.is_some());
    let timer = m.grace_timer().unwrap().clone();
    assert_eq!(timer.at, 30_000);
    assert!(m.grace_expiry(&mut s, &timer, false).is_err());
    s.at(timer.at);
    assert!(m.grace_expiry(&mut s, &timer, true).is_err());
    m.grace_expiry(&mut s, &timer, false).unwrap();
    assert!(m
        .grace_joined(&mut s, &timer, &orig("lost").id, false)
        .is_err());
    let ended = m
        .grace_joined(&mut s, &timer, &orig("lost").id, true)
        .unwrap();
    assert!(matches!(
        ended.intent.unwrap().fact,
        Fact::SessionEnded { by: None, .. }
    ));
    assert!(m
        .grace_joined(&mut s, &timer, &orig("lost").id, true)
        .is_err());
    assert_eq!(m.phase(), Phase::Ended(EndKind::Ended));
    assert!(d.effects.iter().any(
        |e| matches!(e, Effect::FenceRoutes { senders, .. } if senders.contains(&c("alice-1")))
    ));
    assert!(matches!(
        m.begin_end(&mut s, &orig("e"), &a("alice"), Some(1), 0, "bye"),
        Err(Refusal::Ended)
    ));
}

#[test]
fn reject_by_the_last_invitee_ends_as_rejected_cancel_ends_as_cancelled() {
    let (mut m, mut s, _) = opened("alice", &["bob", "carol"]);
    let d = applied(m.reject(&mut s, &orig("r1"), &a("bob"), None, "busy"));
    assert!(matches!(
        d.intent.unwrap().fact,
        Fact::InvitationRejected { ending: None, .. }
    ));
    let d = applied(m.reject(&mut s, &orig("r2"), &a("carol"), None, "busy"));
    let intent = d.intent.unwrap();
    assert!(matches!(
        intent.fact,
        Fact::InvitationRejected {
            ending: Some(Ending {
                kind: EndKind::Rejected,
                ..
            }),
            ..
        }
    ));
    // The rejection that ends the Session is addressed to the inviter too.
    assert_eq!(intent.audience, [a("alice").identity, a("carol").identity]);
    assert_eq!(d.releases.len(), 2, "carol and the creator released");

    let (mut m, mut s, _) = opened("alice", &["bob"]);
    assert_eq!(
        m.cancel(&mut s, &orig("c"), &a("bob"), None, cancel(&p("bob"), "x")),
        Err(Refusal::Forbidden)
    );
    applied(m.cancel(
        &mut s,
        &orig("c"),
        &a("alice"),
        None,
        cancel(&p("alice"), "changed my mind"),
    ));
    assert_eq!(m.phase(), Phase::Ended(EndKind::Cancelled));
    assert_eq!(m.live_participants(), 0);
}

#[test]
fn cancel_after_acceptance_needs_end() {
    let (mut m, mut s) = call();
    assert_eq!(
        m.cancel(
            &mut s,
            &orig("c"),
            &a("alice"),
            Some(1),
            cancel(&p("alice"), "x")
        ),
        Err(Refusal::WrongState)
    );
    let EndDispatch::Join { ticket, effects } = m
        .begin_end(&mut s, &orig("e"), &a("bob"), Some(1), 0, "done")
        .unwrap()
    else {
        panic!("fresh end")
    };
    assert_eq!(removed_edges(&effects).len(), 2);
    let d = applied(m.end_joined(&mut s, &ticket, true));
    assert!(matches!(d.intent.unwrap().fact, Fact::SessionEnded { .. }));
    assert_eq!(s.edges().count(), 0);
    assert!(s.attachment(&c("alice-1")).is_some_and(|x| !x.sends));
    assert_eq!(s.permit_of(&p("alice")), None);
}

#[test]
fn observer_cannot_be_a_source_and_promotion_reopens_sending() {
    let (mut m, mut s) = call();
    let d = applied(m.set_role(
        &mut s,
        &orig("r"),
        &a("alice"),
        Some(1),
        &p("bob"),
        Role::observer(),
    ));
    assert!(d
        .effects
        .iter()
        .any(|e| matches!(e, Effect::FenceRoutes { senders, .. } if senders == &vec![c("bob-1")])));
    assert!(!m.permits(&p("bob"), Permission::Send));
    assert!(m.permits(&p("bob"), Permission::Receive));
    assert_eq!(
        m.subscribe(&mut s, edge("bob-1", "alice-1")),
        Err(Refusal::Forbidden)
    );
    m.attach(&mut s, &a("bob"), c("bob-2")).unwrap();
    assert!(
        !s.attachment(&c("bob-2")).unwrap().sends,
        "an Observer attaches muted"
    );
    // Promotion: both attachments send again in this turn, no reattach.
    let d = applied(m.set_role(
        &mut s,
        &orig("r2"),
        &a("alice"),
        Some(2),
        &p("bob"),
        Role::participant(),
    ));
    assert!(d.effects.iter().any(|e| matches!(e, Effect::Hint { .. })));
    assert!(s.attachment(&c("bob-1")).unwrap().sends);
    assert!(s.attachment(&c("bob-2")).unwrap().sends);
    m.subscribe(&mut s, edge("bob-1", "alice-1")).unwrap();
    s.publish_routes();
    assert!(s
        .route_view()
        .current()
        .admits(&c("bob-1"), &c("alice-1"), &audio()));
}

#[test]
fn leave_for_someone_else_needs_a_manager() {
    let (mut m, mut s) = call();
    assert_eq!(
        m.leave(&mut s, &orig("l"), &a("bob"), Some(1), &p("alice")),
        Err(Refusal::Forbidden)
    );
    let d = applied(m.leave(&mut s, &orig("l"), &a("alice"), Some(1), &p("bob")));
    assert!(matches!(
        d.intent.unwrap().fact,
        Fact::ParticipantLeft { by: Some(ref by), .. } if *by == p("alice")
    ));
}

#[test]
fn membership_is_not_public_presence_and_duplicates_never_restart_grace() {
    let (mut m, mut s, _) = opened("alice", &[]);
    let actor = a("alice");
    let participant = p("alice");
    m.attach(&mut s, &actor, c("a")).unwrap();
    m.attach(&mut s, &actor, c("b")).unwrap();
    assert_eq!(s.public_devices(&participant), 0);
    assert_eq!(s.public_participants(), 0);
    let g = s.attachment(&c("a")).unwrap().generation;
    assert!(m.public_flow(&mut s, &c("a"), g + 1).is_err());
    assert!(s.public_flow(&c("a"), &participant, 2, g).is_err());
    assert!(m.public_flow(&mut s, &c("a"), g).unwrap());
    assert!(!m.public_flow(&mut s, &c("a"), g).unwrap());
    let other = s.attachment(&c("b")).unwrap().generation;
    assert!(!m.public_flow(&mut s, &c("b"), other).unwrap());
    assert_eq!(s.public_devices(&participant), 2);
    assert_eq!(s.public_participants(), 1);
    m.detach(&mut s, &c("a")).unwrap();
    assert_eq!(s.public_devices(&participant), 1);
    assert!(m.grace_timer().is_none());
    m.confirm_start(&s, "c1", "s1", m.revision()).unwrap();
    s.at(100);
    m.detach(&mut s, &c("b")).unwrap();
    let first = m.grace_timer().unwrap().clone();
    assert_eq!(first.at, 30_100);
    assert_eq!(s.public_devices(&participant), 0);
    assert!(m.public_flow(&mut s, &c("b"), other).is_err());
    s.at(101);
    m.detach(&mut s, &c("b")).unwrap();
    assert_eq!(m.grace_timer(), Some(&first));
    m.attach(&mut s, &actor, c("new")).unwrap();
    let new = s.attachment(&c("new")).unwrap().generation;
    assert!(m.public_flow(&mut s, &c("new"), new).unwrap());
    assert!(m.grace_timer().is_none());
    m.detach(&mut s, &c("new")).unwrap();
    let next = m.grace_timer().unwrap().clone();
    s.at(next.at);
    assert!(m.grace_expiry(&mut s, &first, false).is_err());
    assert_eq!(m.grace_timer(), Some(&next));
    m.grace_expiry(&mut s, &next, false).unwrap();
    assert!(m
        .grace_joined(&mut s, &first, &orig("wrong").id, true)
        .is_err());
    m.grace_joined(&mut s, &next, &orig("ended").id, true)
        .unwrap();
}

#[test]
fn rejoining_before_the_deadline_still_requires_verified_flow_in_time() {
    let (mut m, mut s, _) = opened("alice", &[]);
    m.attach(&mut s, &a("alice"), c("old")).unwrap();
    let g = s.attachment(&c("old")).unwrap().generation;
    m.public_flow(&mut s, &c("old"), g).unwrap();
    m.confirm_start(&s, "c1", "s1", m.revision()).unwrap();
    m.detach(&mut s, &c("old")).unwrap();
    let timer = m.grace_timer().unwrap().clone();
    s.at(timer.at - 1);
    m.attach(&mut s, &a("alice"), c("new")).unwrap();
    assert_eq!(m.grace_timer(), Some(&timer));
    let ready = s.attachment(&c("new")).unwrap().generation;
    s.at(timer.at);
    assert!(m.attach(&mut s, &a("alice"), c("too-late")).is_err());
    assert!(m.public_flow(&mut s, &c("new"), ready).is_err());
    assert_eq!(s.public_participants(), 0);
    m.grace_expiry(&mut s, &timer, false).unwrap();
    assert!(m.public_flow(&mut s, &c("new"), ready).is_err());
    assert_eq!(s.public_participants(), 0);
}

#[test]
fn pending_and_grace_refuse_roster_updates_without_mutating_the_target() {
    let (mut m, mut s, _) = opened("alice", &["bob"]);
    let alice = a("alice");
    let target = p("alice");
    let refuse = |m: &mut SessionMembership, s: &mut Session, rev| {
        assert_eq!(
            m.leave(s, &orig("leave"), &alice, Some(rev), &target),
            Err(Refusal::WrongState)
        );
        assert_eq!(
            m.set_role(
                s,
                &orig("role"),
                &alice,
                Some(rev),
                &target,
                Role::observer()
            ),
            Err(Refusal::WrongState)
        );
        assert_eq!(m.revision(), rev);
        assert_eq!(m.state_of(&target), Some(PresenceState::Accepted));
        assert_eq!(m.presence(&target).unwrap().role, Role::participant());
    };
    refuse(&mut m, &mut s, 0);
    applied(m.accept(&mut s, &orig("accept"), &a("bob"), Some(0)));
    m.attach(&mut s, &alice, c("device")).unwrap();
    let generation = s.attachment(&c("device")).unwrap().generation;
    m.public_flow(&mut s, &c("device"), generation).unwrap();
    m.confirm_start(&s, "c1", "s1", m.revision()).unwrap();
    m.detach(&mut s, &c("device")).unwrap();
    let grace = m.grace_timer().unwrap().clone();
    refuse(&mut m, &mut s, 1);
    assert_eq!(m.grace_timer(), Some(&grace));
}

/// A call that everybody left ends by its deadline, also if nobody was ever
/// heard in it. One that is only waiting for its first sound does not.
#[test]
fn the_last_member_to_go_starts_the_deadline_of_a_call_without_sound() {
    for removed in [false, true] {
        let (mut m, mut s, _) = opened("alice", &["bob"]);
        applied(m.accept(&mut s, &orig("yes"), &a("bob"), Some(0)));
        let mut go = |m: &mut SessionMembership, s: &mut Session, who: &str| {
            if removed {
                m.revoke(s, &revocation(who, 1)).unwrap();
            } else {
                let revision = m.revision();
                applied(m.leave(s, &orig(who), &a(who), Some(revision), &p(who)));
            }
        };
        go(&mut m, &mut s, "bob");
        assert!(m.grace_timer().is_none(), "alice can still connect");
        go(&mut m, &mut s, "alice");
        let timer = m.grace_timer().expect("nobody is left").clone();
        m.grace_expiry(&mut s, &timer, false).unwrap_err();
        s.at(timer.at);
        m.grace_expiry(&mut s, &timer, false).unwrap();
    }
}

/// Before an answer nobody can leave, the caller cancels instead. If the
/// caller is removed from the conversation, the call is over at once.
#[test]
fn a_call_that_nobody_can_answer_any_more_ends_at_once() {
    let (mut m, mut s, _) = opened("alice", &["bob", "carol"]);
    let refused = m.leave(&mut s, &orig("go"), &a("alice"), Some(0), &p("alice"));
    assert_eq!(refused, Err(Refusal::WrongState));
    m.revoke(&mut s, &revocation("bob", 1)).unwrap();
    assert_eq!(m.phase(), Phase::Invited);
    // Nobody can answer the invitation of somebody who was removed.
    let last = m.revoke(&mut s, &revocation("alice", 1)).unwrap();
    assert_eq!(m.phase(), Phase::Ended(EndKind::Cancelled));
    let told = last.intent.unwrap();
    assert!(told.audience.contains(&a("carol").identity));
    let Fact::ParticipantRemoved { ending, .. } = told.fact else {
        panic!("{:?}", told.fact)
    };
    assert_eq!(ending.unwrap().kind, EndKind::Cancelled);
}

/// The same after an answer: who is still rung by somebody who was removed
/// does not hold the call that everybody else left.
#[test]
fn an_invitation_that_cannot_be_answered_does_not_hold_a_call() {
    let (mut m, mut s, _) = opened("alice", &["bob", "carol"]);
    applied(m.accept(&mut s, &orig("in"), &a("bob"), Some(0)));
    m.revoke(&mut s, &revocation("alice", 1)).unwrap();
    assert!(m.grace_timer().is_none());
    let revision = m.revision();
    applied(m.leave(&mut s, &orig("out"), &a("bob"), Some(revision), &p("bob")));
    assert!(m.grace_timer().is_some());
}

/// Somebody who is still being rung can answer after the others left. The
/// deadline starts when they are gone too.
#[test]
fn somebody_who_is_still_rung_keeps_the_call_that_the_others_left() {
    for answers in [true, false] {
        let (mut m, mut s, _) = opened("alice", &["bob", "carol"]);
        applied(m.accept(&mut s, &orig("bob-in"), &a("bob"), Some(0)));
        applied(m.leave(&mut s, &orig("bob-out"), &a("bob"), Some(1), &p("bob")));
        applied(m.leave(
            &mut s,
            &orig("alice-out"),
            &a("alice"),
            Some(2),
            &p("alice"),
        ));
        assert!(m.grace_timer().is_none());
        if answers {
            applied(m.accept(&mut s, &orig("in"), &a("carol"), Some(3)));
            assert!(m.grace_timer().is_none());
            applied(m.leave(&mut s, &orig("out"), &a("carol"), Some(4), &p("carol")));
            assert!(m.grace_timer().is_some());
        } else {
            applied(m.reject(&mut s, &orig("no"), &a("carol"), Some(3), "no"));
            assert!(matches!(m.phase(), Phase::Ended(_)));
        }
    }
}

#[test]
fn last_public_loss_restores_negotiation_before_start_and_resumes_active_only_after_start() {
    let (mut m, mut s, _) = opened("alice", &["bob"]);
    applied(m.accept(&mut s, &orig("yes"), &a("bob"), Some(0)));
    let observed = |m: &mut SessionMembership, s: &mut Session, who: &str, device: &str| {
        m.attach(s, &a(who), c(device)).unwrap();
        let generation = s.attachment(&c(device)).unwrap().generation;
        m.public_flow(s, &c(device), generation).unwrap();
    };
    observed(&mut m, &mut s, "alice", "a1");
    observed(&mut m, &mut s, "alice", "a2");
    assert_eq!(s.public_participants(), 1);
    assert_eq!(m.end_from().unwrap(), EndFrom::Negotiating);
    m.detach(&mut s, &c("a1")).unwrap();
    assert!(m.grace_timer().is_none());
    m.detach(&mut s, &c("a2")).unwrap();
    assert!(m.grace_timer().is_some());
    observed(&mut m, &mut s, "alice", "a3");
    assert!(m.grace_timer().is_none());
    assert_eq!(m.end_from().unwrap(), EndFrom::Negotiating);
    observed(&mut m, &mut s, "bob", "b1");
    m.confirm_start(&s, "c1", "s1", 1).unwrap();
    m.detach(&mut s, &c("a3")).unwrap();
    assert!(m.grace_timer().is_none());
    m.detach(&mut s, &c("b1")).unwrap();
    let timer = m.grace_timer().unwrap().clone();
    assert_eq!(m.end_from().unwrap(), EndFrom::Grace);
    m.attach(&mut s, &a("bob"), c("b2")).unwrap();
    let generation = s.attachment(&c("b2")).unwrap().generation;
    assert!(m.public_flow(&mut s, &c("b2"), generation + 1).is_err());
    assert_eq!(m.grace_timer(), Some(&timer));
    assert!(m.public_flow(&mut s, &c("b2"), generation).unwrap());
    assert_eq!(s.public_participants(), 1);
    assert!(m.grace_timer().is_none());
    assert_eq!(m.end_from().unwrap(), EndFrom::Active);
    assert_eq!(m.confirm_start(&s, "c1", "s1", 1), Err(Refusal::WrongState));
}

/// Bob moves to a second device while Alice's handoff to Carol waits for
/// Carol's media. However the move fails, once his first device is really
/// gone Bob is gone too, the reconnect deadline counts from that loss, and
/// the handoff neither notices nor needs to be asked for again.
#[test]
fn a_failed_device_move_leaves_no_ghost_no_extra_grace_and_the_waiting_handoff() {
    use crate::moves::{Disposition, MovePhase, MoveRequest, MoveVariant, RoleScope};
    use crate::session::{AdmitOutcome, Direction, TrackKey};
    let rx = TrackKey {
        track: audio(),
        direction: Direction::Receive,
    };
    let (bob, mv, handoff) = (p("bob"), orig("mv").id, orig("handoff").id);
    for failure in ["cancelled", "expired", "stopped at its cut"] {
        let (mut m, mut s, _) = opened("alice", &["bob", "carol", "dave"]);
        for (revision, who) in ["bob", "carol", "dave"].into_iter().enumerate() {
            let accepted = m.accept(&mut s, &orig(who), &a(who), Some(revision as u64));
            applied(accepted);
        }
        for (who, device) in [
            ("alice", "alice-1"),
            ("bob", "bob-1"),
            ("bob", "bob-2"),
            ("carol", "carol-1"),
            ("dave", "dave-1"),
        ] {
            m.attach(&mut s, &a(who), c(device)).unwrap();
        }
        m.subscribe(&mut s, edge("alice-1", "bob-1")).unwrap();
        m.subscribe(&mut s, edge("alice-1", "dave-1")).unwrap();
        // Only Bob's first device has been observed in the call so far.
        let first = s.attachment(&c("bob-1")).unwrap().generation;
        assert!(m.public_flow(&mut s, &c("bob-1"), first).unwrap());
        m.confirm_start(&s, "c1", "s1", m.revision()).unwrap();

        let admit = |s: &mut Session, original: &OriginalId, variant, hears: &str, deadline| {
            let AdmitOutcome::Accepted(effects) = s
                .admit(MoveRequest {
                    engagement: crate::SessionEngagement::Active,
                    expected_revision: s.topology_revision(),
                    original: original.clone(),
                    digest: "d".into(),
                    variant,
                    required: vec![rx.clone()],
                    deadline,
                    drain: None,
                    durable: false,
                    successor_may_receive: [c(hears)].into(),
                })
                .unwrap()
            else {
                panic!("{failure}: replayed")
            };
            effects
                .iter()
                .find_map(|e| match e {
                    Effect::Prepare { generation, .. } => Some(*generation),
                    _ => None,
                })
                .unwrap()
        };
        let carol = admit(
            &mut s,
            &handoff,
            MoveVariant::TransferResponsibility {
                from: p("alice"),
                from_connection: c("alice-1"),
                to: p("carol"),
                to_connection: c("carol-1"),
                disposition: Disposition::Observe,
                scope: RoleScope::Session,
            },
            "dave-1",
            50_000,
        );
        let second = admit(
            &mut s,
            &mv,
            MoveVariant::ReplaceAttachment {
                participant: bob.clone(),
                old: c("bob-1"),
                new: c("bob-2"),
            },
            "alice-1",
            100,
        );
        s.observe_ready(&mv, &rx, second);
        let waits = |s: &Session| {
            assert_eq!(s.phase(&handoff), Some(&MovePhase::Preparing), "{failure}");
            assert!(s.in_move(&c("alice-1")) && s.in_move(&c("carol-1")));
            assert!(s.attachment(&c("alice-1")).unwrap().sends);
            assert!(s.edges().any(|e| e == &edge("alice-1", "dave-1")));
        };
        waits(&s);

        let lost_at = if failure == "stopped at its cut" {
            // The old device goes while the media cut is out. Until the cut
            // answers, Bob may still turn out to have moved.
            let plan = s.begin_cut(&mv, 10).unwrap();
            s.at(20);
            m.detach(&mut s, &c("bob-1")).unwrap();
            assert!(s.has_public_appearance(&bob));
            assert_eq!(s.public_devices(&bob), 0);
            assert!(s.cancel(&mv).is_err(), "the cut is already out");
            assert_eq!(m.grace_timer().unwrap().at, 30_020);
            s.complete_cut(&plan.attempt, crate::CutOutcome::Unpublished, 60)
                .unwrap();
            20
        } else {
            if failure == "cancelled" {
                s.at(10);
                s.cancel(&mv).unwrap();
                assert!(s.cancel(&mv).unwrap().is_empty(), "repeated");
            } else {
                assert!(!s.expire(&mv, crate::TimerKind::Preparation, 100).is_empty());
            }
            // The failed move took nothing from the device Bob is using.
            assert_eq!(s.public_devices(&bob), 1, "{failure}");
            assert!(s.edges().any(|e| e == &edge("alice-1", "bob-1")));
            assert!(m.grace_timer().is_none(), "{failure}");
            s.at(200);
            m.detach(&mut s, &c("bob-1")).unwrap();
            200
        };
        assert!(s.phase(&mv).unwrap().is_terminal(), "{failure}");
        waits(&s);

        // The second device never carried Bob, so nothing stands for him.
        assert!(!s.has_public_appearance(&bob), "{failure}");
        assert_eq!(s.public_participants(), 0, "{failure}");
        let timer = m.grace_timer().unwrap().clone();
        assert_eq!(timer.at, lost_at + 30_000, "{failure}");
        s.at(300);
        let _ = s.cancel(&mv);
        m.detach(&mut s, &c("bob-2")).unwrap();
        assert_eq!(m.grace_timer(), Some(&timer), "{failure}");
        waits(&s);

        // The same handoff completes when Carol's media arrives.
        s.observe_ready(&handoff, &rx, carol);
        let plan = s.begin_cut(&handoff, 400).unwrap();
        s.complete_cut(&plan.attempt, crate::CutOutcome::Published, 401)
            .unwrap();
        assert!(s.phase(&handoff).unwrap().published(), "{failure}");
        assert!(s.edges().any(|e| e == &edge("carol-1", "dave-1")));
        assert!(!s.edges().any(|e| e == &edge("alice-1", "dave-1")));

        // Nobody came back: the call may end at the first deadline, not before.
        assert_eq!(m.grace_timer(), Some(&timer), "{failure}");
        s.at(timer.at - 1);
        assert!(m.grace_expiry(&mut s, &timer, false).is_err(), "{failure}");
        s.at(timer.at);
        m.grace_expiry(&mut s, &timer, false).unwrap();
    }
}

#[test]
fn revocation_of_an_invitee_closes_only_the_matching_grant_once() {
    let (mut roster, mut routes, _) = opened("alice", &["bob", "carol"]);
    let mut event = revocation("bob", 1);
    event.conversation = cid("unrelated");
    assert!(roster.revoke(&mut routes, &event).unwrap().intent.is_none());
    assert_eq!(roster.closed_epoch(&p("bob")), 0);
    event.conversation = cid("c1");
    let decision = roster.revoke(&mut routes, &event).unwrap();
    assert!(matches!(
        decision.intent.unwrap().fact,
        Fact::ParticipantRemoved { epoch: 1, .. }
    ));
    assert_eq!(
        roster.presence(&p("bob")).unwrap().state,
        PresenceState::Removed
    );
    assert_eq!(
        roster.presence(&p("carol")).unwrap().state,
        PresenceState::Invited
    );
    assert!(roster.revoke(&mut routes, &event).unwrap().intent.is_none());
}
