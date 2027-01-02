//! The permission gate and the private-floor hook, exercised by callers
//! that skip every other module's checks.
use super::*;
use crate::moves::{Disposition, MoveRequest, MoveVariant, RoleScope};

fn c(x: &str) -> ConnectionId {
    ConnectionId::new(x).unwrap()
}
fn p(x: &str) -> ParticipantId {
    ParticipantId::new(x).unwrap()
}
fn o(x: &str) -> OriginalId {
    OriginalId::new(x).unwrap()
}
fn e(s: &str, r: &str) -> Edge {
    Edge {
        source: c(s),
        receiver: c(r),
        track: TrackId::new("audio").unwrap(),
    }
}
fn full(epoch: u64) -> Option<Permit> {
    Some(Permit {
        epoch,
        may_send: true,
        may_receive: true,
    })
}

/// r (customer), a (agent), x (supervisor), b (consultant).
fn session() -> Session {
    let mut s = Session::new(16);
    for (conn, who) in [
        ("r", "customer"),
        ("a", "agent"),
        ("x", "supervisor"),
        ("b", "consultant"),
    ] {
        s.permit(&p(who), full(1));
        s.attach(c(conn), p(who)).unwrap();
    }
    s
}

#[test]
fn nothing_attaches_or_routes_without_a_permit() {
    let mut s = Session::new(4);
    assert_eq!(s.attach(c("m"), p("mallory")), Err(MoveError::NotPermitted));
    let mut s2 = session();
    s2.permit(&p("customer"), None);
    assert_eq!(s2.subscribe(e("a", "r")), Err(MoveError::NotPermitted));
    assert_eq!(s2.subscribe(e("r", "a")), Err(MoveError::NotPermitted));
    assert!(s.edges().next().is_none());
}

#[test]
fn a_policy_withdrawal_stays_shut_until_a_new_epoch() {
    let mut s = session();
    s.subscribe(e("a", "r")).unwrap();
    s.withdraw(&p("customer"), Withdrawal::Receive, 1);
    assert!(s.edges().next().is_none());
    // The permit still says may_receive; the withdrawal wins.
    assert_eq!(s.subscribe(e("a", "r")), Err(MoveError::NotPermitted));
    s.set_programme(&c("r"), &[(c("a"), TrackId::new("audio").unwrap())])
        .unwrap();
    assert!(s.edges().next().is_none(), "restoration clipped");
    // The customer still speaks: only receive was withdrawn.
    s.subscribe(e("r", "a")).unwrap();
    // Membership publishes a new epoch: the gate opens again.
    s.permit(&p("customer"), full(2));
    s.subscribe(e("a", "r")).unwrap();
}

#[test]
fn a_send_withdrawal_holds_at_the_gate_whatever_the_permit_says() {
    let mut s = session();
    s.subscribe(e("r", "a")).unwrap();
    let next = s.epoch(&p("customer")) + 1;
    s.withdraw(&p("customer"), Withdrawal::Send, next);
    assert!(s.edges().next().is_none());
    // Membership republishes the same epoch (a role refresh): the
    // policy withdrawal still wins, no send gate reopens.
    s.permit(&p("customer"), full(1));
    assert!(!s.attachment(&c("r")).unwrap().sends);
    assert_eq!(s.subscribe(e("r", "a")), Err(MoveError::NotPermitted));
    // A new attachment of the customer starts muted and cannot route.
    s.attach(c("r2"), p("customer")).unwrap();
    // The gate itself refuses, even with the send gate forced open.
    s.attachments.get_mut(&c("r2")).unwrap().sends = true;
    assert_eq!(s.subscribe(e("r2", "a")), Err(MoveError::NotPermitted));
    s.set_programme(&c("a"), &[(c("r2"), TrackId::new("audio").unwrap())])
        .unwrap();
    assert!(s.edges().next().is_none(), "programme clipped");
    // The customer still hears: only send was withdrawn.
    s.subscribe(e("a", "r")).unwrap();
    // A new epoch opens it again.
    s.permit(&p("customer"), full(2));
    s.subscribe(e("r", "x")).unwrap();
}

#[test]
fn floors_mute_and_seal_against_any_caller() {
    let mut s = session();
    let k = o("k1");
    s.set_floor(&c("b"), Some(Floor::Muted(k.clone())));
    s.set_floor(&c("r"), Some(Floor::Held(k.clone())));
    assert_eq!(s.subscribe(e("a", "b")), Err(MoveError::Busy), "muted");
    assert_eq!(s.subscribe(e("b", "x")), Err(MoveError::Busy), "muted");
    s.subscribe(e("a", "r")).unwrap();
    s.subscribe(e("r", "x")).unwrap();
    // Apply: primary and candidate become Private.
    s.set_floor(&c("a"), Some(Floor::Private(k.clone())));
    s.set_floor(&c("b"), Some(Floor::Private(k.clone())));
    s.subscribe(e("a", "b")).unwrap();
    s.subscribe(e("b", "a")).unwrap();
    assert_eq!(
        s.subscribe(e("a", "x")),
        Err(MoveError::Busy),
        "no leak out"
    );
    assert_eq!(s.subscribe(e("x", "b")), Err(MoveError::Busy), "no leak in");
    assert_eq!(
        s.set_programme(&c("x"), &[(c("a"), TrackId::new("audio").unwrap())]),
        Err(MoveError::Busy)
    );
    // Removal always passes: the outside receiver's programme can drop a.
    s.set_programme(&c("r"), &[]).unwrap();
    // Another consultation's private connection does not join this one.
    s.set_floor(&c("x"), Some(Floor::Private(o("k2"))));
    assert_eq!(s.subscribe(e("a", "x")), Err(MoveError::Busy));
    s.set_floor(&c("a"), None);
    s.set_floor(&c("x"), None);
    s.subscribe(e("a", "x")).unwrap();
}

#[test]
fn floors_refuse_moves_except_the_consultations_own_transfer() {
    use crate::session::{Direction, TrackKey};
    let mut s = session();
    s.permit(&p("customer"), full(1));
    s.attach(c("r2"), p("customer")).unwrap();
    let k = o("k1");
    s.set_floor(&c("r"), Some(Floor::Held(k.clone())));
    let req = |variant, original: &str| MoveRequest {
        engagement: crate::SessionEngagement::Active,
        expected_revision: 1,
        original: o(original),
        digest: "d".into(),
        variant,
        required: vec![TrackKey {
            track: TrackId::new("audio").unwrap(),
            direction: Direction::Receive,
        }],
        deadline: 10,
        drain: None,
        durable: false,
        successor_may_receive: BTreeSet::new(),
    };
    assert_eq!(
        s.admit(req(
            MoveVariant::ReplaceAttachment {
                participant: p("customer"),
                old: c("r"),
                new: c("r2"),
            },
            "m1"
        )),
        Err(MoveError::Busy),
        "a held remote cannot replace its device mid-consultation"
    );
    s.set_floor(&c("a"), Some(Floor::Private(k.clone())));
    s.set_floor(&c("b"), Some(Floor::Private(k.clone())));
    let transfer = MoveVariant::TransferResponsibility {
        from: p("agent"),
        from_connection: c("a"),
        to: p("consultant"),
        to_connection: c("b"),
        disposition: Disposition::Observe,
        scope: RoleScope::Session,
    };
    // Nobody has said yet that the consultant was ever heard.
    let silent = s.admit(req(transfer.clone(), "h1"));
    assert_eq!(silent, Err(MoveError::NotPermitted));
    let silent = s.admit_move(req(transfer.clone(), "h1"), Some((&k, false)));
    assert_eq!(silent, Err(MoveError::NotPermitted));
    assert!(!s.in_move(&c("a")) && !s.in_move(&c("b")));
    let heard = s.admit_move(req(transfer, "h1"), Some((&k, true)));
    assert!(heard.is_ok());
    assert!(s.in_move(&c("a")) && s.in_move(&c("b")));
}

#[test]
fn a_move_cannot_make_an_unpermitted_participant_a_source() {
    use crate::session::{Direction, TrackKey};
    let mut s = session();
    // The consultant is an Observer: attached muted, may not send.
    s.permit(
        &p("consultant"),
        Some(Permit {
            epoch: 1,
            may_send: false,
            may_receive: true,
        }),
    );
    let transfer = MoveVariant::TransferResponsibility {
        from: p("agent"),
        from_connection: c("a"),
        to: p("consultant"),
        to_connection: c("b"),
        disposition: Disposition::Observe,
        scope: RoleScope::Session,
    };
    let request = MoveRequest {
        engagement: crate::SessionEngagement::Active,
        expected_revision: 1,
        original: o("h1"),
        digest: "d".into(),
        variant: transfer,
        required: vec![TrackKey {
            track: TrackId::new("audio").unwrap(),
            direction: Direction::Receive,
        }],
        deadline: 10,
        drain: None,
        durable: false,
        successor_may_receive: BTreeSet::from([c("r")]),
    };
    assert_eq!(s.admit(request.clone()), Err(MoveError::NotPermitted));
    // A receive-only policy withdrawal blocks a move that adds receive routes.
    s.permit(&p("consultant"), full(1));
    let next = s.epoch(&p("consultant")) + 1;
    s.withdraw(&p("consultant"), Withdrawal::Receive, next);
    assert_eq!(s.admit(request), Err(MoveError::NotPermitted));
}

/// A transfer from the agent to the consultant is cut in flight; the
/// adapter already holds the post-cut table.
fn transfer_cut_in_flight() -> (
    Session,
    std::sync::Arc<crate::routes::RouteView>,
    CutAttempt,
) {
    transfer_cut_with(BTreeSet::from([c("r")]))
}

fn transfer_cut_with(
    successor_may_receive: BTreeSet<ConnectionId>,
) -> (
    Session,
    std::sync::Arc<crate::routes::RouteView>,
    CutAttempt,
) {
    use crate::session::{Direction, TrackKey};
    let mut s = session();
    let view = s.route_view();
    for (src, rcv) in [("r", "a"), ("a", "r"), ("x", "b")] {
        s.subscribe(e(src, rcv)).unwrap();
    }
    let request = MoveRequest {
        engagement: crate::SessionEngagement::Active,
        expected_revision: 1,
        original: o("h1"),
        digest: "d".into(),
        variant: MoveVariant::TransferResponsibility {
            from: p("agent"),
            from_connection: c("a"),
            to: p("consultant"),
            to_connection: c("b"),
            disposition: Disposition::Leave,
            scope: RoleScope::Session,
        },
        required: vec![TrackKey {
            track: TrackId::new("audio").unwrap(),
            direction: Direction::Receive,
        }],
        deadline: 100,
        drain: None,
        durable: false,
        successor_may_receive: successor_may_receive.clone(),
    };
    let AdmitOutcome::Accepted(effects) = s.admit(request).unwrap() else {
        panic!("accepted")
    };
    let generation = effects
        .iter()
        .find_map(|e| match e {
            Effect::Prepare { generation, .. } => Some(*generation),
            _ => None,
        })
        .unwrap();
    let rx = TrackKey {
        track: TrackId::new("audio").unwrap(),
        direction: Direction::Receive,
    };
    s.observe_ready(&o("h1"), &rx, generation);
    let attempt = s.begin_cut(&o("h1"), 1).unwrap().attempt;
    s.publish_routes();
    let pending = view.pending(&attempt).expect("post-cut table");
    assert_eq!(
        pending.admits(&c("r"), &c("b"), &TrackId::new("audio").unwrap()),
        !successor_may_receive.is_empty()
    );
    (s, view, attempt)
}

fn no_media_reaches(view: &crate::routes::RouteView, attempt: &CutAttempt, who: &str) {
    let audio = TrackId::new("audio").unwrap();
    let tables: Vec<_> = std::iter::once(view.current())
        .chain(view.pending(attempt))
        .collect();
    for t in tables {
        assert!(t.fences_receive(who), "{who} still receives");
        for src in ["r", "a", "x", "b"] {
            assert!(!t.admits(&c(src), &c(who), &audio), "{src} reaches {who}");
        }
    }
}

#[test]
fn a_successor_revoked_during_the_cut_stops_receiving_in_the_revoking_turn() {
    // Membership revokes the consultant (permit gone) while the cut that
    // makes it the agent's successor is in flight.
    let (mut s, view, attempt) = transfer_cut_in_flight();
    let effects = s.permit(&p("consultant"), None);
    assert!(effects
        .iter()
        .any(|x| matches!(x, Effect::FenceRoutes { removed, .. }
            if removed.contains(&e("x", "b")))));
    s.publish_routes();
    no_media_reaches(&view, &attempt, "b");
    // The adapter reports the publication: settled Revoked, no route for
    // the successor, and the customer's old leg to the agent is cut.
    let out = s.complete_cut(&attempt, CutOutcome::Published, 2).unwrap();
    assert!(out.contains(&Effect::Settle {
        original: o("h1"),
        state: ReceiptState::Revoked,
    }));
    s.publish_routes();
    no_media_reaches(&view, &attempt, "b");
    assert!(!s
        .edges()
        .any(|x| x.source == c("b") || x.receiver == c("b")));
    assert!(!s
        .edges()
        .any(|x| x.source == c("a") || x.receiver == c("a")));
    // An unguarded caller cannot put it back.
    assert_eq!(s.subscribe(e("r", "b")), Err(MoveError::NotPermitted));
    s.set_programme(&c("b"), &[(c("r"), TrackId::new("audio").unwrap())])
        .unwrap();
    assert!(!s.edges().any(|x| x.receiver == c("b")));
}

#[test]
fn repeated_send_withdrawal_fences_the_published_successor_once_and_keeps_receive() {
    let (mut s, view, attempt) = transfer_cut_in_flight();
    let participant = p("consultant");
    for _ in 0..2 {
        let next = s.epoch(&participant) + 1;
        s.withdraw(&participant, Withdrawal::Send, next);
        assert!(!s.attachment(&c("b")).unwrap().sends);
    }
    let effects = s.complete_cut(&attempt, CutOutcome::Published, 2).unwrap();
    let senders: Vec<_> = effects
        .iter()
        .filter_map(|effect| match effect {
            Effect::FenceRoutes { senders, .. } => Some(senders),
            _ => None,
        })
        .flatten()
        .cloned()
        .collect();
    assert_eq!(senders, vec![c("b")]);
    s.publish_routes();
    let audio = TrackId::new("audio").unwrap();
    assert!(view.current().admits(&c("r"), &c("b"), &audio));
    assert!(!view.current().admits(&c("b"), &c("r"), &audio));
    assert!(!s.attachment(&c("b")).unwrap().sends);
}

#[test]
fn a_policy_receive_withdrawal_during_the_cut_fences_the_successor_now() {
    let (mut s, view, attempt) = transfer_cut_in_flight();
    let next = s.epoch(&p("consultant")) + 1;
    s.withdraw(&p("consultant"), Withdrawal::Receive, next);
    s.publish_routes();
    no_media_reaches(&view, &attempt, "b");
    s.complete_cut(&attempt, CutOutcome::Published, 2).unwrap();
    assert_eq!(s.receipt(&o("h1")).unwrap().state, ReceiptState::Revoked);
    s.publish_routes();
    no_media_reaches(&view, &attempt, "b");
}

#[test]
fn a_receive_only_loss_without_receive_routes_publishes_and_fences_by_direction() {
    // The move gives the consultant no receive routes: losing receive
    // during the cut does not undo the transfer. The consultant speaks
    // to the customer and hears nothing.
    let (mut s, view, attempt) = transfer_cut_with(BTreeSet::new());
    let next = s.epoch(&p("consultant")) + 1;
    s.withdraw(&p("consultant"), Withdrawal::Receive, next);
    s.publish_routes();
    no_media_reaches(&view, &attempt, "b");
    s.complete_cut(&attempt, CutOutcome::Published, 2).unwrap();
    assert!(matches!(
        s.receipt(&o("h1")).unwrap().state,
        ReceiptState::Published { .. }
    ));
    s.publish_routes();
    no_media_reaches(&view, &attempt, "b");
    let audio = TrackId::new("audio").unwrap();
    assert!(view.current().admits(&c("b"), &c("r"), &audio));
}

#[test]
fn a_binding_fence_during_the_cut_withdraws_the_routes_into_the_successor() {
    let (mut s, view, attempt) = transfer_cut_in_flight();
    let effects = s.fence_connection(&c("b"));
    assert!(effects
        .iter()
        .any(|x| matches!(x, Effect::FenceRoutes { removed, .. }
            if removed.contains(&e("x", "b")))));
    s.publish_routes();
    no_media_reaches(&view, &attempt, "b");
    s.complete_cut(&attempt, CutOutcome::Published, 2).unwrap();
    assert_eq!(s.receipt(&o("h1")).unwrap().state, ReceiptState::Revoked);
    s.publish_routes();
    no_media_reaches(&view, &attempt, "b");
    assert_eq!(
        s.attachment(&c("b")).map(|a| &a.state),
        Some(&AttachmentState::Retired)
    );
}

#[test]
fn a_binding_fence_clears_the_connection_for_every_caller() {
    let mut s = session();
    s.subscribe(e("r", "a")).unwrap();
    s.subscribe(e("a", "r")).unwrap();
    let effects = s.fence_connection(&c("a"));
    assert!(effects
        .iter()
        .any(|x| matches!(x, Effect::FenceRoutes { removed, senders, .. }
        if removed.len() == 2 && senders == &vec![c("a")])));
    assert!(s.is_fenced(&c("a")));
    assert!(s.edges().next().is_none());
    // The agent's permit is untouched, yet nothing reaches or leaves `a`.
    assert!(s.permit_of(&p("agent")).is_some());
    assert!(s.subscribe(e("r", "a")).is_err());
    let _ = s.set_programme(&c("r"), &[(c("a"), TrackId::new("audio").unwrap())]);
    assert!(!s.edges().any(|x| x.source == c("a")));
    assert_eq!(s.attach(c("a"), p("agent")), Err(MoveError::Conflict));
    // A fence that arrives before the attach refuses the attach.
    s.fence_connection(&c("late"));
    assert_eq!(
        s.attach(c("late"), p("agent")),
        Err(MoveError::NotPermitted)
    );
    // Another device of the same participant is unaffected.
    s.attach(c("a2"), p("agent")).unwrap();
    s.subscribe(e("a2", "r")).unwrap();
}

#[test]
fn observer_replacement_moves_only_the_held_receive_edge_and_never_opens_a_sender() {
    observer_replacement(false, false);
}

#[test]
fn deferred_send_withdrawal_for_an_observer_never_invents_a_sender() {
    observer_replacement(true, false);
}

#[test]
fn later_speaker_permission_cannot_extend_a_receive_only_issued_cut() {
    observer_replacement(false, true);
}

fn observer_replacement(deferred: bool, promote: bool) {
    let mut s = session();
    s.subscribe(e("a", "r")).unwrap();
    s.subscribe(e("r", "a")).unwrap();
    let original = o("observer-move");
    let rx = TrackKey {
        track: TrackId::new("audio").unwrap(),
        direction: Direction::Receive,
    };
    let request = MoveRequest {
        engagement: crate::SessionEngagement::Active,
        expected_revision: 1,
        original: original.clone(),
        digest: "intent".into(),
        variant: MoveVariant::ReplaceAttachment {
            participant: p("agent"),
            old: c("a"),
            new: c("phone"),
        },
        required: vec![rx.clone()],
        deadline: 10,
        drain: None,
        durable: true,
        successor_may_receive: BTreeSet::new(),
    };
    s.withdraw(&p("agent"), Withdrawal::Send, 1);
    assert_eq!(
        s.admit_replacement(request.clone()),
        Err(MoveError::NotPermitted)
    );
    assert!(s.attachment(&c("phone")).is_none());
    s.permit(
        &p("agent"),
        Some(Permit {
            epoch: 1,
            may_send: false,
            may_receive: true,
        }),
    );
    assert!(matches!(
        s.admit_replacement(request).unwrap(),
        AdmitOutcome::Accepted(_)
    ));
    let generation = s
        .reserved(&original)
        .into_iter()
        .find_map(|e| match e {
            Effect::Prepare { generation, .. } => Some(generation),
            _ => None,
        })
        .unwrap();
    assert!(s.permits_replacement_receive(&original, &c("r"), &c("phone"), &rx.track));
    assert!(!s.permits_replacement_receive(&original, &c("phone"), &c("r"), &rx.track));
    s.observe_ready(&original, &rx, generation);
    let plan = s.begin_cut(&original, 1).unwrap();
    assert!(plan.switch_sources.is_empty());
    assert_eq!(plan.add_receivers, vec![e("r", "phone")]);
    assert!(s.current_edge(&e("r", "a")));
    if promote {
        s.permit(&p("agent"), full(1));
        s.publish_routes();
        let view = s.route_view();
        assert!(view.pending(&plan.attempt).unwrap().fences_send("phone"));
    }
    if deferred {
        let next = s.epoch(&p("agent")) + 1;
        s.withdraw(&p("agent"), Withdrawal::Send, next);
    }
    let published = s
        .complete_cut(&plan.attempt, CutOutcome::Published, 2)
        .unwrap();
    assert!(!published.iter().any(|effect| matches!(effect,
        Effect::FenceRoutes { senders, .. } if senders.contains(&c("phone"))
    )));
    assert!(s.current_edge(&e("r", "phone")));
    assert!(!s.current_edge(&e("r", "a")));
    assert!(!s.attachment(&c("phone")).unwrap().sends);
    assert!(!s.senders().contains(&c("phone")));
    assert_eq!(s.subscribe(e("phone", "r")), Err(MoveError::NotPermitted));
}

/// The agent only listens and moves from `a` to `phone`; the customer stays.
fn silent_move() -> (Session, OriginalId) {
    let mut s = session();
    s.subscribe(e("a", "r")).unwrap();
    s.subscribe(e("r", "a")).unwrap();
    s.permit(
        &p("agent"),
        Some(Permit {
            epoch: 1,
            may_send: false,
            may_receive: true,
        }),
    );
    let original = o("silent-move");
    s.admit_replacement(MoveRequest {
        engagement: crate::SessionEngagement::Active,
        expected_revision: 1,
        original: original.clone(),
        digest: "intent".into(),
        variant: MoveVariant::ReplaceAttachment {
            participant: p("agent"),
            old: c("a"),
            new: c("phone"),
        },
        required: vec![TrackKey {
            track: TrackId::new("audio").unwrap(),
            direction: Direction::Receive,
        }],
        deadline: 10,
        drain: None,
        durable: false,
        successor_may_receive: BTreeSet::new(),
    })
    .unwrap();
    assert!(s.permits_replacement_silence(&original, &c("phone"), &c("r")));
    (s, original)
}

#[test]
fn a_silent_mover_is_granted_no_other_direction() {
    let (s, original) = silent_move();
    for (source, receiver) in [("r", "phone"), ("a", "r"), ("b", "r"), ("phone", "phone")] {
        assert!(!s.permits_replacement_silence(&original, &c(source), &c(receiver)));
    }
    assert!(!s.permits_replacement_silence(&o("other"), &c("phone"), &c("r")));
}

#[test]
fn a_silent_mover_is_admitted_only_to_someone_who_may_still_receive() {
    let silent = |change: &dyn Fn(&mut Session)| {
        let (mut s, original) = silent_move();
        change(&mut s);
        s.permits_replacement_silence(&original, &c("phone"), &c("r"))
    };
    assert!(silent(&|_| ()));
    let customer = p("customer");
    assert!(!silent(&|s| {
        s.withdraw(&customer, Withdrawal::Receive, 1);
    }));
    assert!(!silent(&|s| {
        s.permit(&customer, None);
    }));
    assert!(!silent(&|s| {
        s.set_floor(&c("r"), Some(Floor::Private(o("consult"))));
    }));
    // A mover who may speak again needs the ordinary permission.
    assert!(!silent(&|s| {
        s.permit(&p("agent"), full(1));
    }));
}

#[test]
fn a_listener_who_stays_keeps_being_chosen_and_speaks_to_nobody() {
    let (mut s, _) = silent_move();
    // The listener's old device, to somebody who may hear the call.
    assert!(s.permits_silence(&c("a"), &c("r")));
    // A speaker is never silent, nobody chooses themselves, and a device that
    // is not in the call yet is the business of its own move.
    for (source, receiver) in [("r", "a"), ("a", "a"), ("phone", "r"), ("a", "phone")] {
        assert!(!s.permits_silence(&c(source), &c(receiver)));
    }
    assert!(s
        .directed_witness(&c("a"), &c("r"), &TrackId::new("audio").unwrap())
        .is_none_or(|edge| !edge.current()));
    let may = |s: &mut Session, who: &str, may_send, may_receive| {
        s.permit(
            &p(who),
            Some(Permit {
                epoch: 1,
                may_send,
                may_receive,
            }),
        );
        s.permits_silence(&c("a"), &c("r"))
    };
    assert!(!may(&mut s, "customer", true, false));
    assert!(may(&mut s, "customer", true, true));
    assert!(!may(&mut s, "agent", true, true));
    assert!(may(&mut s, "agent", false, true));
    s.set_floor(&c("r"), Some(Floor::Private(o("talk"))));
    assert!(!s.permits_silence(&c("a"), &c("r")));
}

/// The agent moves and speaks. The customer stays and may only listen, and so
/// may the supervisor, whom the agent also chose. The consultant speaks.
fn move_beside_listeners() -> (Session, OriginalId) {
    let mut s = session();
    for (source, receiver) in [("a", "r"), ("r", "a"), ("x", "a"), ("b", "a"), ("a", "b")] {
        s.subscribe(e(source, receiver)).unwrap();
    }
    for who in ["customer", "supervisor"] {
        s.permit(
            &p(who),
            Some(Permit {
                epoch: 1,
                may_send: false,
                may_receive: true,
            }),
        );
    }
    let original = o("beside-listeners");
    s.admit_replacement(MoveRequest {
        engagement: crate::SessionEngagement::Active,
        expected_revision: 1,
        original: original.clone(),
        digest: "intent".into(),
        variant: MoveVariant::ReplaceAttachment {
            participant: p("agent"),
            old: c("a"),
            new: c("phone"),
        },
        required: vec![TrackKey {
            track: TrackId::new("audio").unwrap(),
            direction: Direction::Receive,
        }],
        deadline: 10,
        drain: None,
        durable: false,
        successor_may_receive: BTreeSet::new(),
    })
    .unwrap();
    (s, original)
}

#[test]
fn a_choice_of_somebody_who_only_listens_moves_along_and_admits_no_route() {
    let (s, original) = move_beside_listeners();
    let track = TrackId::new("audio").unwrap();
    for listener in ["r", "x"] {
        assert!(s.permits_replacement_silence(&original, &c(listener), &c("phone")));
        // It is no right to send: the ordinary permission stays refused, and
        // the Session holds no route from them to either device.
        assert!(!s.permits_replacement_receive(&original, &c(listener), &c("phone"), &track));
        assert!(!s.edges().any(|edge| edge.source == c(listener)));
        // Nor does it say anything about the device that is replaced.
        assert!(!s.permits_replacement_silence(&original, &c(listener), &c("a")));
        assert!(!s.permits_replacement_silence(&o("other"), &c(listener), &c("phone")));
    }
    // Everybody who may speak needs the ordinary permission, the mover too.
    for (source, receiver) in [("b", "phone"), ("phone", "r"), ("phone", "x"), ("r", "x")] {
        assert!(!s.permits_replacement_silence(&original, &c(source), &c(receiver)));
    }
}

#[test]
fn a_silent_choice_ends_with_the_right_to_listen_and_with_the_listening_role() {
    let silent = |change: &dyn Fn(&mut Session)| {
        let (mut s, original) = move_beside_listeners();
        change(&mut s);
        s.permits_replacement_silence(&original, &c("r"), &c("phone"))
    };
    assert!(silent(&|_| ()));
    assert!(!silent(&|s| {
        s.permit(&p("customer"), full(1));
    }));
    assert!(!silent(&|s| {
        s.permit(&p("customer"), None);
    }));
    assert!(!silent(&|s| {
        let next = s.epoch(&p("customer")) + 1;
        s.withdraw(&p("customer"), Withdrawal::Send, next);
    }));
    assert!(!silent(&|s| {
        let next = s.epoch(&p("agent")) + 1;
        s.withdraw(&p("agent"), Withdrawal::Receive, next);
    }));
    assert!(!silent(&|s| {
        s.set_floor(&c("r"), Some(Floor::Private(o("consult"))));
    }));
}

#[test]
fn a_private_replacement_cannot_extend_the_incumbents_authorized_audience() {
    let mut s = session();
    s.subscribe(e("r", "a")).unwrap();
    s.subscribe(e("b", "x")).unwrap();
    let original = o("private");
    let track = TrackId::new("audio").unwrap();
    s.admit_replacement(MoveRequest {
        engagement: crate::SessionEngagement::Active,
        expected_revision: 1,
        original: original.clone(),
        digest: "d".into(),
        variant: MoveVariant::ReplaceAttachment {
            participant: p("agent"),
            old: c("a"),
            new: c("phone"),
        },
        required: vec![TrackKey {
            track: track.clone(),
            direction: Direction::Receive,
        }],
        deadline: 10,
        drain: None,
        durable: false,
        successor_may_receive: BTreeSet::new(),
    })
    .unwrap();
    let allowed = |s: &Session, source: &str, target: &str| {
        s.permits_replacement_receive(&original, &c(source), &c(target), &track)
    };
    assert!(allowed(&s, "r", "phone"));
    assert!(!s.edges().any(|edge| edge.receiver == c("phone")));
    assert!(!allowed(&s, "b", "phone"));
    assert!(!allowed(&s, "b", "x"));
    assert!(!allowed(&s, "phone", "r"));
    assert!(!s.permits_replacement_receive(&o("other"), &c("r"), &c("phone"), &track));
    assert!(!s.permits_replacement_receive(
        &original,
        &c("r"),
        &c("phone"),
        &TrackId::new("video").unwrap()
    ));
    s.withdraw(&p("agent"), Withdrawal::Receive, 2);
    assert!(!allowed(&s, "r", "phone"));
}

mod selected;

#[test]
fn permits_compare_route_revision_and_advance_only_on_role_change() {
    let mut s = Session::new(16);
    let who = p("agent");
    let now = s.topology_revision();
    s.permit_at(&who, full(1), now + 1);
    assert!(!s.published.contains(&who));
    assert!(!s.role_generations.contains_key(&who));
    s.permit_at(&who, full(1), now);
    s.permit_at(&who, full(1), now);
    assert_eq!(s.role_generations[&who], 1);
    s.install_topology_revision(now + 1);
    s.permit_at(&who, full(2), now);
    assert_eq!(s.permit_of(&who), full(1));
    // A priority withdrawal must not wait for a revision refresh.
    s.permit_at(&who, None, now);
    assert_eq!(s.permit_of(&who), None);
    assert_eq!(s.role_generations[&who], 2);
    s.permit_at(&who, full(2), now);
    assert_eq!(s.permit_of(&who), None);
    s.permit_at(&who, full(2), now + 1);
    assert_eq!(s.permit_of(&who), full(2));
    assert_eq!(s.role_generations[&who], 3);
    s.role_generations.insert(who.clone(), u64::MAX);
    s.permit(&who, None);
    s.permit(&who, full(3));
    assert_eq!(s.permit_of(&who), None);
    assert_eq!(s.role_generations[&who], u64::MAX);
}

#[test]
fn exhausted_permit_or_policy_epoch_cannot_leave_a_demoted_sender_live() {
    for exhausted_role in [false, true] {
        let mut s = session();
        let who = p("customer");
        s.withdraw(&who, Withdrawal::Receive, u64::MAX);
        assert!(s.withdraw(&who, Withdrawal::All, u64::MAX).is_empty());
        assert!(s.attachment(&c("r")).unwrap().sends);
        if exhausted_role {
            s.role_generations.insert(who.clone(), u64::MAX);
        }
        s.permit(
            &who,
            Some(Permit {
                epoch: 1,
                may_send: false,
                may_receive: true,
            }),
        );
        assert!(!s.attachment(&c("r")).unwrap().sends);
        assert_eq!(s.permit_of(&who).is_none(), exhausted_role);
        assert_eq!(s.epoch(&who), u64::MAX);
    }
}

mod target;
