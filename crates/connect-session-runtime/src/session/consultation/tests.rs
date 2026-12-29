//! Which chart row each situation of a consultation runs. These are the cases
//! that `handoff/tests.rs` proves for its hand-written states, each with the
//! name of the row that now decides it. Routes and audio stay with the tests
//! of the owner that changes them.
use super::*;
use crate::moves::DrainPolicy;
use crate::SessionEngagement::Active;
use SessionConsultation as At;

fn c(x: &str) -> ConnectionId {
    ConnectionId::new(x).unwrap()
}
fn p(x: &str) -> ParticipantId {
    ParticipantId::new(x).unwrap()
}
fn o(x: &str) -> OriginalId {
    OriginalId::new(x).unwrap()
}
fn permit(epoch: u64) -> Option<Permit> {
    Some(Permit {
        epoch,
        may_send: true,
        may_receive: true,
    })
}

const PEOPLE: [(&str, &str); 4] = [
    ("r", "customer"),
    ("a", "agent"),
    ("x", "supervisor"),
    ("b", "consultant"),
];

/// Customer `r`, agent `a`, supervisor `x` and the consultant's device `b`.
fn session() -> Session {
    let mut s = Session::new(16);
    for (device, who) in PEOPLE {
        s.permit(&p(who), permit(1));
        s.attach(c(device), p(who)).unwrap();
    }
    for (source, receiver) in [("r", "a"), ("a", "r"), ("a", "x"), ("r", "x")] {
        s.subscribe(edge(source, receiver)).unwrap();
    }
    s
}
fn edge(source: &str, receiver: &str) -> Edge {
    Edge {
        source: c(source),
        receiver: c(receiver),
        track: TrackId::new("audio").unwrap(),
    }
}
fn consult(id: &str) -> Consult {
    Consult {
        original: o(id),
        remote: Leg::Attached(c("r")),
        agent: Leg::Attached(c("a")),
        consultant: p("consultant"),
        revision: 1,
        deadline: 100,
        durable: true,
        authorized: true,
        capacity: true,
    }
}
fn commit(id: &str) -> Commit {
    Commit {
        original: o(id),
        from: p("agent"),
        to: p("consultant"),
        engagement: Active,
        revision: 1,
        deadline: 100,
        durable: true,
        authorized: true,
        overlap: true,
        capacity: true,
        heard: true,
    }
}
fn give_back(id: &str) -> Report {
    Report::Return {
        original: o(id),
        revision: 1,
        authorized: true,
    }
}
fn failed(request: Request) -> Report {
    Report::Failed {
        request,
        engagement: Active,
    }
}
fn ready(s: &Session) -> Report {
    on(s, "b")
}
fn on(s: &Session, device: &str) -> Report {
    Report::Prepared {
        leg: Leg::Attached(c(device)),
        generation: s.attachment(&c(device)).unwrap().generation,
    }
}

struct Call {
    session: Session,
    book: Consultations,
}
impl Call {
    /// Consultation `k` in the state that `at` names.
    fn new(at: At) -> Self {
        Self::with(session(), at)
    }
    fn with(session: Session, at: At) -> Self {
        let mut call = Self {
            session,
            book: Consultations::default(),
        };
        call.book.begin(&call.session, consult("k")).unwrap();
        if at == At::Abandoned {
            call.ok(Report::Cancel { authorized: true });
            return call;
        }
        let prepared = ready(&call.session);
        let steps = [
            (At::Preparing, Report::Reserved),
            (At::Publishing, prepared),
            (At::Private, Report::Applied),
        ];
        for (reached, report) in steps {
            if call.at() == Some(at) || (at == At::Uncertain && call.at() == Some(At::Publishing)) {
                break;
            }
            call.ok(report);
            assert_eq!(call.at(), Some(reached));
        }
        match at {
            At::Uncertain => drop(call.ok(Report::Unknown)),
            At::Restoring => drop(call.ok(give_back("back"))),
            At::Committing => drop(call.ok(Report::Handoff(commit("pass")))),
            At::Closing | At::Lifting => {
                call.revoke("consultant");
                assert_eq!(call.changed(), [GONE]);
            }
            _ => {}
        }
        if at == At::Lifting {
            let isolated = Report::Isolated(call.request());
            assert_eq!(call.ok(isolated), ["ORCH-CONSULT/candidate-isolated"]);
        }
        assert_eq!(call.at(), Some(at));
        call
    }
    fn request(&self) -> Request {
        self.book.get(&o("k")).unwrap().request.unwrap()
    }
    fn at(&self) -> Option<At> {
        self.book.get(&o("k")).map(Consultation::at)
    }
    fn send(&mut self, report: Report) -> Result<Vec<&'static str>, Refusal> {
        let done = self.book.report(&self.session, &o("k"), report)?;
        Ok(done.iter().map(|d| d.row.id).collect())
    }
    fn ok(&mut self, report: Report) -> Vec<&'static str> {
        self.send(report).unwrap()
    }
    /// The rows that the present state of the Session calls for.
    fn changed(&mut self) -> Vec<&'static str> {
        let done = self.book.changed(&self.session);
        done.iter().map(|(_, d)| d.row.id).collect()
    }
    fn revoke(&mut self, who: &str) {
        self.session.permit(&p(who), None);
    }
}

const GONE: &str = "ORCH-CONSULT/party-gone";
const PRESENT: &str = "ORCH-CONSULT/applied-parties-present";
const BEFORE_THE_SWITCH: [At; 2] = [At::Reserving, At::Preparing];
const EVERY_STATE: [At; 10] = [
    At::Reserving,
    At::Preparing,
    At::Publishing,
    At::Uncertain,
    At::Private,
    At::Committing,
    At::Restoring,
    At::Closing,
    At::Lifting,
    At::Abandoned,
];

// admission_rules, every_consult_input_check_refuses,
// the_same_participant_cannot_fill_two_roles,
// a_party_that_is_not_active_is_refused
#[test]
fn yaml_181_a_consultation_needs_three_present_people_and_a_free_device() {
    let refused = |s: &Session, wrong: Consult| {
        let mut book = Consultations::default();
        let result = book.begin(s, wrong);
        assert_eq!(book.len(), 0);
        match result.unwrap_err() {
            Refusal::GuardRejected(guard) => guard,
            Refusal::OutOfState => panic!("a guard decides this"),
        }
    };
    let s = session();
    let mut book = Consultations::default();
    let done = book.begin(&s, consult("k")).unwrap();
    assert_eq!(done.row.id, "ORCH-CONSULT/session.consult-durable");
    assert_eq!(done.row.effects, &[Command::JournalReserveConsultation]);

    let change = |f: fn(&mut Consult)| {
        let mut wrong = consult("k");
        f(&mut wrong);
        wrong
    };
    for (guard, wrong) in [
        ("currentAuthority", change(|k| k.authorized = false)),
        ("currentRevision", change(|k| k.revision = 2)),
        ("finiteCapacity", change(|k| k.capacity = false)),
        ("privateScope", change(|k| k.consultant = p("customer"))),
        ("privateScope", change(|k| k.consultant = p("agent"))),
        (
            "privateScope",
            change(|k| k.agent = Leg::Attached(c("nobody"))),
        ),
        ("privateScope", change(|k| k.agent = Leg::Attached(c("r")))),
        ("privateScope", change(|k| k.deadline = 0)),
    ] {
        assert_eq!(refused(&s, wrong), guard);
    }
    // A device that is being replaced belongs to its move.
    let mut s = session();
    replace(&mut s, "m", "agent", "a", "a2");
    assert_eq!(refused(&s, consult("k")), "privateScope");
    for (device, who) in [PEOPLE[0], PEOPLE[1]] {
        let mut s = session();
        s.detach(&c(device));
        assert_eq!(refused(&s, consult("k")), "privateScope", "{who} left");
        let mut s = session();
        s.permit(&p(who), None);
        assert_eq!(refused(&s, consult("k")), "privateScope", "{who} revoked");
        let mut s = session();
        s.fence_connection(&c(device));
        assert_eq!(refused(&s, consult("k")), "privateScope", "{who} fenced");
    }
}

// a_remote_already_held_by_another_consultation_is_refused
#[test]
fn yaml_181_nobody_is_in_two_consultations() {
    for at in EVERY_STATE {
        let mut call = Call::new(at);
        call.session.permit(&p("second"), permit(1));
        call.session.attach(c("b2"), p("second")).unwrap();
        let mut other = consult("k2");
        other.consultant = p("second");
        let result = call.book.begin(&call.session, other);
        // An abandoned one holds nobody.
        assert_eq!(result.is_ok(), at == At::Abandoned, "{at:?}");
        // Its own name is never taken a second time.
        let again = call.book.begin(&call.session, consult("k"));
        assert_eq!(again.unwrap_err(), Refusal::OutOfState);
    }
}

// durable_consult_waits_for_the_reservation_and_releases_a_late_one
#[test]
fn yaml_182_to_184_and_266_a_late_reservation_is_released_once() {
    let mut call = Call::new(At::Reserving);
    let prepared = ready(&call.session);
    assert_eq!(call.send(prepared), Err(Refusal::OutOfState));
    assert_eq!(call.ok(Report::Reserved), ["ORCH-CONSULT/consult.reserved"]);

    let mut call = Call::new(At::Reserving);
    assert_eq!(
        call.ok(Report::Cancel { authorized: true }),
        ["ORCH-CONSULT/cancel-reserving"]
    );
    assert_eq!(call.ok(Report::Reserved), ["ORCH-CONSULT/late-reservation"]);
    assert_eq!(call.at(), None);
    assert_eq!(call.send(Report::Reserved), Err(Refusal::OutOfState));

    let mut call = Call::new(At::Abandoned);
    assert_eq!(
        call.ok(Report::ReservationAbsent),
        ["ORCH-CONSULT/reservation-absent"]
    );
    assert_eq!(call.at(), None);

    // The Store refused it: the people are free at once.
    let mut call = Call::new(At::Reserving);
    assert_eq!(
        call.ok(Report::ReservationAbsent),
        ["ORCH-CONSULT/reservation-refused"]
    );
    assert_eq!(call.at(), None);
}

#[test]
fn yaml_67_a_consultation_that_is_not_recorded_prepares_at_once() {
    let mut book = Consultations::default();
    let mut live = consult("k");
    live.durable = false;
    let done = book.begin(&session(), live).unwrap();
    assert_eq!(done.row.id, "ORCH-CONSULT/session.consult");
    assert_eq!(done.row.effects, &[Command::AdapterPreparePrivateLeg]);
}

// apply_refuses_changes_late_and_expired_work,
// apply_refuses_a_party_whose_epoch_or_attachment_changed
#[test]
fn yaml_68_the_switch_needs_the_same_people_in_time() {
    let refused = |prepare: fn(&mut Session), report: Option<Report>| {
        let mut call = Call::new(At::Preparing);
        prepare(&mut call.session);
        let report = report.unwrap_or_else(|| ready(&call.session));
        let result = call.send(report).unwrap_err();
        assert_eq!(call.at(), Some(At::Preparing));
        result
    };
    let guard = Refusal::GuardRejected;
    let stale = Report::Prepared {
        leg: Leg::Attached(c("b")),
        generation: 999,
    };
    assert_eq!(refused(|_| {}, Some(stale)), guard("currentBinding"));
    assert_eq!(refused(|s| s.at(100), None), guard("prepareInTime"));
    // Another person's device, one that already hears the call, one in a move.
    let mut call = Call::new(At::Preparing);
    call.session.permit(&p("second"), permit(1));
    call.session.attach(c("s"), p("second")).unwrap();
    let other = on(&call.session, "s");
    assert_eq!(call.send(other), Err(guard("currentBinding")));
    let routed = |s: &mut Session| assert!(s.subscribe(edge("x", "b")).unwrap());
    assert_eq!(refused(routed, None), guard("currentBinding"));
    let moving = |s: &mut Session| drop(replace(s, "m", "consultant", "b", "b2"));
    assert_eq!(refused(moving, None), guard("currentBinding"));
    let muted = |s: &mut Session| drop(s.withdraw(&p("agent"), Withdrawal::Send, 1));
    assert_eq!(refused(muted, None), guard("privateScope"));
    let deafened = |s: &mut Session| drop(s.withdraw(&p("agent"), Withdrawal::Receive, 1));
    assert_eq!(refused(deafened, None), guard("privateScope"));
    let left = |s: &mut Session| drop(s.detach(&c("r")));
    assert_eq!(refused(left, None), guard("privateScope"));

    // The consultant may lose a device while they are still connecting.
    let mut call = Call::new(At::Preparing);
    call.session.detach(&c("b"));
    assert!(call.changed().is_empty());
    call.session.attach(c("b2"), p("consultant")).unwrap();
    let prepared = on(&call.session, "b2");
    assert_eq!(call.ok(prepared), ["ORCH-CONSULT/consult.prepared"]);
    call.ok(Report::Applied);
    call.session.detach(&c("b2"));
    assert_eq!(call.changed(), [GONE]);
}

// a_definite_preparation_refusal_ends_the_consultation
#[test]
fn yaml_70_71_269_and_270_only_an_answer_ends_an_uncertain_switch() {
    let mut call = Call::new(At::Publishing);
    assert_eq!(call.ok(Report::Unknown), ["ORCH-CONSULT/consult.unknown"]);
    // Neither the deadline, nor a cancel, nor a loss settles it.
    call.session.at(500);
    assert!(call.send(Report::Deadline { at: 100 }).is_err());
    assert!(call.send(Report::Cancel { authorized: true }).is_err());
    call.revoke("agent");
    assert!(call.changed().is_empty());
    assert_eq!(call.at(), Some(At::Uncertain));
    // The answer comes, and the loss is dealt with in the same turn.
    assert_eq!(
        call.ok(Report::Applied),
        ["ORCH-CONSULT/applied-party-gone"]
    );
    assert_eq!(call.at(), Some(At::Closing));
    for at in [At::Publishing, At::Uncertain] {
        assert_eq!(Call::new(at).ok(Report::Applied), [PRESENT]);
    }
    for at in [At::Preparing, At::Publishing, At::Uncertain] {
        let mut call = Call::new(at);
        assert_eq!(call.ok(Report::Refused), ["ORCH-CONSULT/consult.refused"]);
        assert_eq!(call.at(), None);
    }
}

#[test]
fn yaml_185_to_188_deadline_and_cancel_before_the_switch() {
    for (at, deadline, cancel) in [
        (
            At::Reserving,
            "ORCH-CONSULT/prepare-deadline-reserving",
            "ORCH-CONSULT/cancel-reserving",
        ),
        (
            At::Preparing,
            "ORCH-CONSULT/prepare-deadline-preparing",
            "ORCH-CONSULT/cancel-preparing",
        ),
    ] {
        let mut call = Call::new(at);
        call.session.at(99);
        assert!(call.send(Report::Deadline { at: 100 }).is_err(), "early");
        call.session.at(100);
        assert!(
            call.send(Report::Deadline { at: 99 }).is_err(),
            "other timer"
        );
        assert_eq!(call.ok(Report::Deadline { at: 100 }), [deadline]);

        let mut call = Call::new(at);
        assert!(call.send(Report::Cancel { authorized: false }).is_err());
        assert_eq!(call.ok(Report::Cancel { authorized: true }), [cancel]);
    }
}

// a_lost_binding_before_apply_revokes_the_consultation,
// revocation_before_apply_ends_the_consultation,
// a_repeated_withdrawal_report_does_not_revoke
#[test]
fn yaml_193_194_267_and_268_any_loss_before_the_switch_ends_it() {
    for (at, state) in BEFORE_THE_SWITCH
        .into_iter()
        .zip(["reserving", "preparing"])
    {
        for (device, who) in PEOPLE.into_iter().filter(|(d, _)| *d != "x") {
            let row = |loss: &str| [format!("ORCH-CONSULT/{loss}-{state}")];
            // The consultant has no device yet that could be lost.
            let waiting = device == "b";
            let mut call = Call::new(at);
            assert!(call.changed().is_empty(), "nothing happened");
            if !waiting {
                call.session.detach(&c(device));
                assert_eq!(call.changed(), row("anyone-gone"));
                assert!(call.changed().is_empty(), "once");
            }
            let mut call = Call::new(at);
            call.revoke(who);
            let loss = if waiting { "withdrawn" } else { "anyone-gone" };
            assert_eq!(call.changed(), row(loss));
            let mut call = Call::new(at);
            call.session.withdraw(&p(who), Withdrawal::Send, 1);
            assert_eq!(call.changed(), row("withdrawn"));
        }
        let mut call = Call::new(at);
        call.revoke("supervisor");
        assert!(call.changed().is_empty(), "somebody else");
    }
}

type Loss = fn(&mut Session, &str, &str);
const LOSSES: [Loss; 3] = [
    |s, device, _| drop(s.detach(&c(device))),
    |s, _, who| drop(s.permit(&p(who), None)),
    |s, device, _| s.lease(&c(device), 0),
];

// revoking_the_agent_during_an_applied_consultation_fences_and_ends_it,
// revoking_the_consultant_during_an_applied_consultation_returns_the_agent,
// revoking_the_remote_fences_it_and_keeps_the_private_floor
#[test]
fn yaml_271_to_277_a_loss_shuts_the_private_device_off_before_the_hold_ends() {
    for lose in LOSSES {
        for (device, who, end) in [
            ("b", "consultant", "ORCH-CONSULT/hold-ended"),
            ("a", "agent", "ORCH-CONSULT/hold-ended-remote-alone"),
        ] {
            let mut call = Call::new(At::Private);
            lose(&mut call.session, "r", "customer");
            assert_eq!(call.changed(), ["ORCH-CONSULT/remote-fenced"]);
            assert_eq!(call.at(), Some(At::Private));
            assert!(call.changed().is_empty(), "once");
            lose(&mut call.session, device, who);
            assert_eq!(call.changed(), [GONE]);

            let mut call = Call::new(At::Private);
            lose(&mut call.session, device, who);
            let done = call.book.changed(&call.session);
            assert_eq!(done[0].1.row.id, GONE);
            assert_eq!(
                done[0].1.row.effects,
                &[
                    Command::AuthorityFenceCandidate,
                    Command::AdapterDiscardCandidate
                ]
            );
            let isolate = done[0].1.request.unwrap();
            assert!(call.changed().is_empty(), "once");
            let done = call
                .book
                .report(&call.session, &o("k"), Report::Isolated(isolate))
                .unwrap();
            assert_eq!(done[0].row.effects, &[Command::CoreRestoreExactGraph]);
            let restore = done[0].request.unwrap();
            assert_eq!(call.ok(Report::HoldEnded(restore)), [end]);
            assert_eq!(call.at(), None);
        }
    }
    // A muted person is still here.
    let mut call = Call::new(At::Private);
    call.session.withdraw(&p("consultant"), Withdrawal::Send, 1);
    assert!(call.changed().is_empty());
}

#[test]
fn an_answer_counts_once_and_only_for_its_own_request() {
    let mut call = Call::new(At::Closing);
    let isolate = call.request();
    // Core can't end the hold before the private device is shut off.
    assert!(call.send(Report::HoldEnded(isolate)).is_err());
    assert!(call.send(Report::Isolated(Request(9))).is_err());
    assert_eq!(call.at(), Some(At::Closing));
    // Losing the remote meanwhile doesn't replace the open request.
    call.revoke("customer");
    let done = call.book.changed(&call.session);
    assert_eq!(done[0].1.row.id, "ORCH-CONSULT/remote-fenced-closing");
    assert_eq!(done[0].1.request, None, "it asks for nothing new");
    assert_eq!(
        call.ok(Report::Isolated(isolate)),
        ["ORCH-CONSULT/candidate-isolated"]
    );
    let restore = call.request();
    assert_ne!(restore, isolate);
    for stale in [
        Report::Isolated(isolate),
        failed(isolate),
        Report::HoldEnded(isolate),
        Report::Isolated(restore),
    ] {
        assert!(call.send(stale).is_err());
        assert_eq!(call.at(), Some(At::Lifting));
    }
    // Nobody is left who could be told: not alone, just over.
    call.revoke("agent");
    assert_eq!(
        call.ok(Report::HoldEnded(restore)),
        ["ORCH-CONSULT/hold-ended"]
    );
    assert_eq!(call.at(), None);
}

#[test]
fn yaml_274_278_and_279_a_failed_step_ends_the_session_once() {
    for (at, row) in [
        (At::Closing, "ORCH-CONSULT/isolation-failed"),
        (At::Lifting, "ORCH-CONSULT/hold-end-failed"),
    ] {
        let mut call = Call::new(at);
        call.revoke("customer");
        assert_eq!(call.changed(), ["ORCH-CONSULT/remote-fenced-closing"]);
        let request = call.request();
        let ending = crate::SessionEngagement::Ending;
        assert!(call.send(failed(Request(9))).is_err());
        let late = Report::Failed {
            request,
            engagement: ending,
        };
        assert!(call.send(late).is_err(), "it ends already");
        let done = call
            .book
            .report(&call.session, &o("k"), failed(request))
            .unwrap();
        assert_eq!(done[0].row.id, row);
        assert_eq!(done[0].state.session_engagement, ending);
        assert_eq!(done[0].request, None);
        // The hold isn't over, and neither answer comes a second time.
        assert_eq!(call.at(), Some(at));
        assert!(call.send(failed(request)).is_err());
        assert!(call.send(Report::Isolated(request)).is_err());
        assert!(call.send(Report::HoldEnded(request)).is_err());
    }
}

#[test]
fn yaml_280_a_move_that_was_running_at_the_end_can_still_leave_the_remote_alone() {
    let told = ["ORCH-CONSULT/move-settled-remote-alone"];
    let start = |at| {
        let mut call = Call::new(at);
        let plan = replace(&mut call.session, "m", "agent", "a", "a2");
        call.session.detach(&c("a"));
        assert!(call.changed().is_empty(), "the move covers them");
        let end = match at {
            At::Lifting => Report::HoldEnded(call.request()),
            _ => Report::ReturnApplied(o("back")),
        };
        assert_eq!(call.ok(end).len(), 1);
        // It is over: it holds nobody and answers nothing more.
        assert_eq!(call.at(), Some(At::Public));
        assert!(!call.book.get(&o("k")).unwrap().holds(&c("r")));
        assert!(call.send(give_back("late")).is_err());
        (call, plan)
    };
    for at in [At::Lifting, At::Restoring] {
        // The new device is in place.
        let (mut call, plan) = start(at);
        call.session
            .complete_cut(&plan.attempt, CutOutcome::Published, 2)
            .unwrap();
        assert!(call.changed().is_empty());
        assert_eq!(call.book.len(), 0);
        // Nobody can say. The agent doesn't count as here.
        let (mut call, plan) = start(at);
        call.session
            .complete_cut(&plan.attempt, CutOutcome::Uncertain, 2)
            .unwrap();
        assert_eq!(call.changed(), told);
        assert_eq!(call.book.len(), 0, "told once");
        // The move ran out of time.
        let (mut call, _) = start(at);
        call.session.at(50);
        assert_eq!(call.changed(), told);
        // The remote left as well.
        let (mut call, _) = start(at);
        call.revoke("customer");
        call.session.at(50);
        assert!(call.changed().is_empty());
    }
}

fn uplink() -> TrackKey {
    TrackKey {
        track: TrackId::new("audio").unwrap(),
        direction: Direction::Send,
    }
}
/// The new device proves its uplink and the move reaches its cut.
fn cut(s: &mut Session, id: &str, new: &str) -> CutPlan {
    let generation = s.attachment(&c(new)).unwrap().generation;
    s.observe_ready(&o(id), &uplink(), generation);
    s.begin_cut(&o(id), 1).unwrap()
}
fn replace(s: &mut Session, id: &str, who: &str, old: &str, new: &str) -> CutPlan {
    s.attach(c(new), p(who)).unwrap();
    s.admit(MoveRequest {
        engagement: Active,
        expected_revision: 1,
        original: o(id),
        digest: id.into(),
        variant: MoveVariant::ReplaceAttachment {
            participant: p(who),
            old: c(old),
            new: c(new),
        },
        required: vec![uplink()],
        deadline: 50,
        drain: Some(DrainPolicy { duration: 60 }),
        durable: false,
        successor_may_receive: BTreeSet::new(),
    })
    .unwrap();
    cut(s, id, new)
}

#[test]
fn a_device_move_keeps_its_person_until_its_own_deadline() {
    // The old device goes while its replacement is being switched in.
    let mut call = Call::new(At::Private);
    let plan = replace(&mut call.session, "m", "consultant", "b", "b2");
    call.session.detach(&c("b"));
    assert!(call.changed().is_empty());
    call.session
        .complete_cut(&plan.attempt, CutOutcome::Published, 2)
        .unwrap();
    assert!(call.changed().is_empty());
    // From here the new device counts.
    call.session.detach(&c("b2"));
    assert_eq!(call.changed(), [GONE]);

    let mut call = Call::new(At::Private);
    replace(&mut call.session, "m", "consultant", "b", "b2");
    call.session.detach(&c("b"));
    call.session.at(50);
    assert_eq!(call.changed(), [GONE]);

    // A move that nobody can confirm doesn't protect anybody.
    let mut call = Call::new(At::Private);
    let plan = replace(&mut call.session, "m", "consultant", "b", "b2");
    call.session.detach(&c("b"));
    call.session
        .complete_cut(&plan.attempt, CutOutcome::Uncertain, 2)
        .unwrap();
    assert_eq!(call.changed(), [GONE]);
}

// return_restores_exactly_the_authorized_held_routes_and_retires_the_candidate,
// the row only
#[test]
fn yaml_72_73_281_and_283_a_return_is_settled_by_its_own_answer() {
    let mut call = Call::new(At::Private);
    assert!(call
        .send(Report::Return {
            original: o("back"),
            revision: 9,
            authorized: true
        })
        .is_err());
    assert_eq!(call.ok(give_back("back")), ["ORCH-RETURN/begin"]);
    assert_eq!(call.send(give_back("again")), Err(Refusal::OutOfState));
    assert!(call.send(Report::ReturnApplied(o("other"))).is_err());
    assert_eq!(
        call.ok(Report::ReturnUnknown(o("back"))),
        ["ORCH-RETURN/unknown"]
    );
    assert_eq!(call.at(), Some(At::Restoring));
    assert_eq!(
        call.ok(Report::ReturnRefused(o("back"))),
        ["ORCH-RETURN/refused-parties-present"]
    );
    assert_eq!(call.at(), Some(At::Private));
    // The refused return is over. Its late answer moves nothing.
    call.ok(give_back("second"));
    assert!(call.send(Report::ReturnApplied(o("back"))).is_err());
    assert_eq!(
        call.ok(Report::ReturnApplied(o("second"))),
        ["ORCH-RETURN/restored-with-agent"]
    );
    assert_eq!(call.at(), None);
}

#[test]
fn a_remote_whose_device_move_is_unknown_may_still_be_there() {
    let mut call = Call::new(At::Restoring);
    let plan = replace(&mut call.session, "m", "customer", "r", "r2");
    call.session.detach(&c("r"));
    call.session
        .complete_cut(&plan.attempt, CutOutcome::Uncertain, 2)
        .unwrap();
    call.revoke("agent");
    call.changed();
    assert_eq!(
        call.ok(Report::ReturnApplied(o("back"))),
        ["ORCH-RETURN/restored-remote-alone"]
    );
}

// return_after_the_remote_departed_reports_no_continuing_call, the row
#[test]
fn yaml_283_to_286_a_return_says_who_it_came_back_to() {
    for (gone, row) in [
        (&["consultant"][..], "restored-with-agent-consultant-gone"),
        (&["agent"], "restored-remote-alone"),
        (
            &["agent", "consultant"],
            "restored-remote-alone-consultant-gone",
        ),
        (&["customer"], "restored-with-agent"),
        (&["customer", "agent"], "restored-with-agent"),
    ] {
        let mut call = Call::new(At::Restoring);
        for who in gone {
            call.revoke(who);
        }
        call.changed();
        assert_eq!(
            call.ok(Report::ReturnApplied(o("back"))),
            [format!("ORCH-RETURN/{row}")]
        );
        assert_eq!(call.at(), None);
    }
}

// handoff_rules, handoff_that_does_not_publish_keeps_the_private_context,
// linked_and_standalone_handoffs_require_current_engagement
#[test]
fn yaml_198_to_200_and_272_a_handoff_out_of_the_consultation() {
    let mut call = Call::new(At::Private);
    let change = |f: fn(&mut Commit)| {
        let mut wrong = commit("pass");
        f(&mut wrong);
        Report::Handoff(wrong)
    };
    for wrong in [
        change(|h| h.authorized = false),
        change(|h| h.revision = 9),
        change(|h| h.overlap = false),
        change(|h| h.capacity = false),
        change(|h| h.deadline = 0),
        change(|h| h.heard = false),
        change(|h| h.to = p("supervisor")),
        change(|h| h.engagement = crate::SessionEngagement::Grace),
    ] {
        assert!(call.send(wrong).is_err());
        assert_eq!(call.at(), Some(At::Private));
    }
    // Nobody hands off to a person who has just gone.
    let mut late = Call::new(At::Private);
    late.revoke("consultant");
    assert!(late.send(Report::Handoff(commit("pass"))).is_err());
    let done = call
        .book
        .report(&call.session, &o("k"), Report::Handoff(commit("pass")))
        .unwrap();
    assert_eq!(done[0].row.id, "ORCH-HANDOFF/begin-linked-heard");
    // The same row opens the move. Its regions go to the move's owner.
    assert_eq!(done[0].state.connection_selection, Selection::Reserving);
    assert!(call.send(Report::HandoffPublished(o("other"))).is_err());
    assert_eq!(
        call.ok(Report::HandoffUnpublished(o("pass"))),
        ["ORCH-CONSULT/handoff-unpublished-parties-present"]
    );
    assert_eq!(call.at(), Some(At::Private));
    let mut live = commit("live");
    live.durable = false;
    assert_eq!(
        call.ok(Report::Handoff(live)),
        ["ORCH-HANDOFF/begin-linked-ephemeral-heard"]
    );
    assert_eq!(
        call.ok(Report::HandoffPublished(o("live"))),
        ["ORCH-CONSULT/handoff-published"]
    );
    assert_eq!(call.at(), None);
}

// revoking_a_private_party_while_a_handoff_waits_ends_the_context,
// revocation_while_a_return_waits_drops_the_restored_route
#[test]
fn a_loss_during_a_handoff_or_a_return_waits_for_that_answer() {
    for who in ["agent", "consultant"] {
        let mut call = Call::new(At::Committing);
        call.revoke(who);
        assert!(call.changed().is_empty());
        assert_eq!(
            call.ok(Report::HandoffUnpublished(o("pass"))),
            ["ORCH-CONSULT/handoff-unpublished-party-gone"]
        );
        assert_eq!(call.at(), Some(At::Closing));
    }
    let mut call = Call::new(At::Restoring);
    call.revoke("customer");
    call.revoke("consultant");
    assert_eq!(call.changed(), ["ORCH-CONSULT/remote-fenced"]);
    assert_eq!(
        call.ok(Report::ReturnRefused(o("back"))),
        ["ORCH-RETURN/refused-party-gone"]
    );
    assert_eq!(call.at(), Some(At::Closing));
}

// a_successor_revoked_during_a_leave_cut_settles_revoked_not_success, the row
#[test]
fn linked_physical_cut_only_closes_its_reserved_consultation_on_revocation() {
    for (remote_here, row) in [
        (true, "ORCH-CONSULT/handoff-revoked-at-cut-remote-live"),
        (false, "ORCH-CONSULT/handoff-revoked-at-cut"),
    ] {
        let mut call = Call::new(At::Committing);
        let s = &mut call.session;
        s.consultations = call.book;
        for device in ["a", "b"] {
            s.set_floor(&c(device), Some(Floor::Private(o("k"))));
        }
        let request = MoveRequest {
            engagement: Active,
            expected_revision: 1,
            original: o("pass"),
            digest: "pass".into(),
            variant: MoveVariant::TransferResponsibility {
                from: p("agent"),
                from_connection: c("a"),
                to: p("consultant"),
                to_connection: c("b"),
                disposition: Disposition::Leave,
                scope: crate::RoleScope::Session,
            },
            required: vec![uplink()],
            deadline: 100,
            drain: None,
            durable: false,
            successor_may_receive: BTreeSet::from([c("r")]),
        };

        let mut unlinked = request.clone();
        unlinked.original = o("other");
        assert!(matches!(
            s.follow_consultation_transfer(unlinked, &o("k")),
            Err(MoveError::NotPermitted)
        ));
        let mut wrong = request.clone();
        if let MoveVariant::TransferResponsibility {
            ref mut to_connection,
            ..
        } = wrong.variant
        {
            *to_connection = c("r");
        }
        assert!(matches!(
            s.follow_consultation_transfer(wrong, &o("k")),
            Err(MoveError::NotPermitted)
        ));
        s.follow_consultation_transfer(request, &o("k")).unwrap();
        let plan = cut(s, "pass", "b");
        if !remote_here {
            s.complete_cut(&plan.attempt, CutOutcome::Uncertain, 2)
                .unwrap();
            s.detach(&c("r"));
        }
        s.permit(&p("consultant"), None);
        let effects = s
            .complete_cut(&plan.attempt, CutOutcome::Published, 3)
            .unwrap();
        assert_eq!(
            effects
                .iter()
                .filter_map(|e| match e {
                    Effect::Consultation { original, row, .. } if original == &o("k") => Some(*row),
                    _ => None,
                })
                .collect::<Vec<_>>(),
            [row]
        );
        assert!(s.consultations.get(&o("k")).is_none());
        assert!(!s.attachment(&c("b")).unwrap().sends);
        assert!(s
            .complete_cut(&plan.attempt, CutOutcome::Published, 4)
            .is_err());
    }
}

#[test]
fn yaml_204_and_205_a_successor_revoked_at_the_cut() {
    for (remote_here, row) in [
        (true, "ORCH-CONSULT/handoff-revoked-at-cut-remote-live"),
        (false, "ORCH-CONSULT/handoff-revoked-at-cut"),
    ] {
        let mut call = Call::new(At::Committing);
        let s = &mut call.session;
        for device in ["a", "b"] {
            s.set_floor(&c(device), Some(Floor::Private(o("k"))));
        }
        let request = MoveRequest {
            engagement: Active,
            expected_revision: 1,
            original: o("pass"),
            digest: "pass".into(),
            variant: MoveVariant::TransferResponsibility {
                from: p("agent"),
                from_connection: c("a"),
                to: p("consultant"),
                to_connection: c("b"),
                disposition: Disposition::Leave,
                scope: crate::RoleScope::Session,
            },
            required: vec![uplink()],
            deadline: 100,
            drain: None,
            durable: false,
            successor_may_receive: BTreeSet::from([c("r")]),
        };
        s.admit_move(request, Some((&o("k"), true))).unwrap();
        // Before the cut there is nothing that could have been switched.
        let revoked = || Report::HandoffRevokedAtCut(o("pass"));
        assert_eq!(call.send(revoked()), Err(Refusal::OutOfState));
        cut(&mut call.session, "pass", "b");
        if !remote_here {
            call.session.detach(&c("r"));
        }
        call.revoke("consultant");
        assert_eq!(call.ok(revoked()), [row]);
        assert_eq!(call.at(), None);
    }
}

// work_does_not_depend_on_other_sessions,
// consultation_of_and_live_records_count_what_is_held
#[test]
fn a_finished_consultation_leaves_nothing_behind() {
    for at in EVERY_STATE {
        let mut call = Call::new(at);
        match at {
            At::Reserving => {
                call.ok(Report::Cancel { authorized: true });
                call.ok(Report::Reserved);
            }
            At::Preparing => drop(call.ok(Report::Cancel { authorized: true })),
            At::Publishing | At::Uncertain => drop(call.ok(Report::Refused)),
            At::Private => {
                call.revoke("agent");
                call.changed();
                let isolate = call.request();
                call.ok(Report::Isolated(isolate));
                let restore = call.request();
                call.ok(Report::HoldEnded(restore));
            }
            At::Closing => {
                let isolate = call.request();
                call.ok(Report::Isolated(isolate));
                let restore = call.request();
                call.ok(Report::HoldEnded(restore));
            }
            At::Lifting => {
                let restore = call.request();
                call.ok(Report::HoldEnded(restore));
            }
            At::Committing => drop(call.ok(Report::HandoffPublished(o("pass")))),
            At::Restoring => drop(call.ok(Report::ReturnApplied(o("back")))),
            At::Abandoned => drop(call.ok(Report::ReservationAbsent)),
            At::Public => unreachable!(),
        }
        assert_eq!(call.book.len(), 0, "{at:?}");
        call.book.begin(&call.session, consult("k9")).ok();
    }
}

fn dice(seed: &mut u64) -> u64 {
    *seed ^= *seed << 13;
    *seed ^= *seed >> 7;
    *seed ^= *seed << 17;
    *seed
}

// random_histories_keep_the_private_floor_and_the_indexes
/// Any order of reports and losses. A refused report changes nothing, nobody
/// stays in a private talk after the agent or the consultant is gone, and
/// each consultation leaves the private states only through its own end.
#[test]
fn random_histories_never_keep_a_private_talk_without_its_people() {
    let mut reached = BTreeSet::new();
    for seed in 1..=3_000u64 {
        let mut seed = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15);
        let mut call = Call {
            session: session(),
            book: Consultations::default(),
        };
        call.book.begin(&call.session, consult("k")).unwrap();
        for _ in 0..24 {
            let before = call.at();
            let (device, who) = [PEOPLE[0], PEOPLE[1], PEOPLE[3]][(dice(&mut seed) % 3) as usize];
            let roll = dice(&mut seed) % 40;
            let report = match roll {
                0 => {
                    call.session.detach(&c(device));
                    call.changed();
                    None
                }
                1 => {
                    call.revoke(who);
                    call.changed();
                    None
                }
                2 => {
                    let now = call.session.now + 40;
                    call.session.at(now);
                    Some(Report::Deadline { at: 100 })
                }
                3 => Some(Report::Cancel { authorized: true }),
                4 => Some(Report::ReservationAbsent),
                5 => Some(Report::Refused),
                6..=11 => Some(Report::Reserved),
                12..=17 => Some(ready(&call.session)),
                18..=22 => Some(Report::Applied),
                23 => Some(Report::Unknown),
                24..=26 => Some(give_back("back")),
                27 => Some(Report::ReturnUnknown(o("back"))),
                28 => Some(Report::ReturnRefused(o("back"))),
                29 => Some(Report::ReturnApplied(o("back"))),
                30..=33 => Some(Report::Handoff(commit("pass"))),
                34 => Some(Report::HandoffPublished(o("pass"))),
                35 => Some(Report::HandoffUnpublished(o("pass"))),
                36..=38 => call.book.get(&o("k")).and_then(|k| k.request).map(|open| {
                    match dice(&mut seed) % 4 {
                        0 => Report::Isolated(Request(1)),
                        1 => Report::HoldEnded(Request(1)),
                        2 => Report::Isolated(open),
                        _ => Report::HoldEnded(open),
                    }
                }),
                _ => Some(Report::ReturnApplied(o("other"))),
            };
            if let Some(report) = report {
                if call.send(report).is_err() {
                    assert_eq!(call.at(), before, "a refusal changed the state");
                }
            }
            if let Some(at) = call.at() {
                reached.insert(at.name());
                assert_ne!(at, At::Public, "a finished one is dropped");
                let gone = |device: &str| {
                    call.session.attachment(&c(device)).unwrap().state == AttachmentState::Retired
                };
                if at == At::Private {
                    assert!(!gone("a") && !gone("b"));
                }
                if BEFORE_THE_SWITCH.contains(&at) {
                    assert!(!gone("a") && !gone("r"));
                }
            }
        }
    }
    assert_eq!(reached.len(), EVERY_STATE.len(), "{reached:?}");
}

fn rows(effects: Vec<Effect>) -> Vec<&'static str> {
    effects
        .into_iter()
        .map(|effect| match effect {
            Effect::Consultation { row, .. } => row,
            other => panic!("{other:?}"),
        })
        .collect()
}

/// The Session's own entry: the same rows, its timer, and no question about
/// losses until the server can shut a private device off.
#[test]
fn the_session_runs_the_book_and_its_deadline() {
    let mut s = session();
    let k = o("k");
    s.begin_consultation(consult("k")).unwrap();
    let armed = s.take_scheduled();
    assert!(matches!(&armed[..],
        [DeadlineChange::Arm(id, 100, TimerKind::Consultation)] if *id == k));
    assert_eq!(s.consultation(&k), Some(At::Reserving));
    let early = s.expire(&k, TimerKind::Consultation, 99);
    assert!(early.is_empty());
    assert_eq!(
        rows(s.expire(&k, TimerKind::Consultation, 100)),
        ["ORCH-CONSULT/prepare-deadline-reserving"]
    );
    // The writer's late answer still releases what it reserved.
    assert_eq!(
        rows(s.report_consultation(&k, Report::Reserved).unwrap()),
        ["ORCH-CONSULT/late-reservation"]
    );
    assert_eq!(s.consultation(&k), None);
    assert!(s.expire(&k, TimerKind::Consultation, 200).is_empty());
}

#[test]
fn a_confirmation_that_comes_too_late_starts_nothing() {
    let mut s = session();
    let k = o("k");
    s.begin_consultation(consult("k")).unwrap();
    s.at(100);
    assert_eq!(
        rows(s.report_consultation(&k, Report::Reserved).unwrap()),
        [
            "ORCH-CONSULT/consult.reserved",
            "ORCH-CONSULT/prepare-deadline-preparing"
        ]
    );
    assert_eq!(s.consultation(&k), None);

    let started = || {
        let mut s = session();
        s.begin_consultation(consult("k")).unwrap();
        s.report_consultation(&o("k"), Report::Reserved).unwrap();
        assert!(!s.consultation_may_switch(&o("k")), "nothing was decided");
        let prepared = ready(&s);
        s.report_consultation(&o("k"), prepared).unwrap();
        assert!(s.consultation_may_switch(&o("k")));
        s
    };
    let mut s = started();
    s.at(100);
    assert!(!s.consultation_may_switch(&k), "too late");
    assert!(s.expire(&k, TimerKind::Consultation, 100).is_empty());
    assert_eq!(s.consultation(&k), Some(At::Publishing));
    for lose in LOSSES {
        let mut s = started();
        lose(&mut s, "b", "consultant");
        assert!(!s.consultation_may_switch(&k), "somebody is gone");
        s.report_consultation(&k, Report::Refused).unwrap();
        assert_eq!(s.consultation(&k), None);
    }
    let mut s = started();
    s.report_consultation(&k, Report::Applied).unwrap();
    s.permit(&p("consultant"), None);
    assert_eq!(s.consultations_changed().len(), 1);
    assert_eq!(s.consultation(&k), Some(At::Closing));
    // The end of the whole Session is nobody's loss. It closes every device
    // itself, and there is no call to give back.
    let mut s = started();
    s.report_consultation(&k, Report::Applied).unwrap();
    assert!(!s.end().is_empty());
    assert!(s.consultations_changed().is_empty());
    assert_eq!(s.consultation(&k), Some(At::Private));
}

fn phone(id: &str, participant: &str) -> Leg {
    Leg::Call {
        connection: c(id),
        participant: p(participant),
    }
}

/// Some Sessions have no attachment for a telephone call.
#[test]
fn a_caller_and_a_consultant_on_the_telephone_are_held_without_an_attachment() {
    let mut session = session();
    let mut book = Consultations::default();
    let calls = |id| Consult {
        remote: phone("pstn", "caller"),
        ..consult(id)
    };
    book.begin(&session, calls("k")).unwrap();
    let other = book.begin(&session, calls("second"));
    assert_eq!(other, Err(Refusal::GuardRejected("privateScope")));
    let mut send = |session: &Session, report| book.report(session, &o("k"), report);
    send(&session, Report::Reserved).unwrap();
    let stranger = Report::Prepared {
        leg: phone("call", "agent"),
        generation: 1,
    };
    assert!(send(&session, stranger).is_err());
    let consultant = Report::Prepared {
        leg: phone("call", "consultant"),
        generation: 1,
    };
    send(&session, consultant).unwrap();
    send(&session, Report::Applied).unwrap();
    // The agent leaves: the caller is taken to be there, and is alone later.
    session.detach_device(&c("a"));
    let lost = send(&session, Report::Unknown).is_err();
    assert!(lost);
    assert_eq!(
        book.changed(&session)[0].1.row.id,
        "ORCH-CONSULT/party-gone"
    );
}

/// The end of such a call is the only sign that its person is gone.
#[test]
fn a_telephone_call_that_ends_takes_its_person_out_of_the_consultation() {
    let started = || {
        let mut s = session();
        s.begin_consultation(Consult {
            remote: phone("pstn", "caller"),
            ..consult("k")
        })
        .unwrap();
        s.report_consultation(&o("k"), Report::Reserved).unwrap();
        let prepared = Report::Prepared {
            leg: phone("call", "consultant"),
            generation: 0,
        };
        s.report_consultation(&o("k"), prepared).unwrap();
        s
    };
    let mut s = started();
    s.report_consultation(&o("k"), Report::Applied).unwrap();
    s.consultation_call_ended(&c("another"), None);
    assert!(s.consultations_changed().is_empty(), "somebody else's call");
    // The caller on hold hangs up. That ends nothing.
    s.consultation_call_ended(&c("pstn"), None);
    assert_eq!(s.consultations_changed().len(), 1);
    assert_eq!(s.consultation(&o("k")), Some(At::Private));
    s.consultation_call_ended(&c("call"), None);
    assert_eq!(s.consultations_changed().len(), 1);
    assert_eq!(s.consultation(&o("k")), Some(At::Closing));
    assert!(s.consultations_changed().is_empty(), "lost once");

    // While the switch is on its way, its answer decides.
    let mut s = started();
    s.consultation_call_ended(&c("call"), None);
    assert!(s.consultations_changed().is_empty());
    assert!(!s.consultation_may_switch(&o("k")));
    s.report_consultation(&o("k"), Report::Applied).unwrap();
    assert_eq!(s.consultation(&o("k")), Some(At::Closing));

    // The agent leaves after the caller's call has ended: nobody is alone.
    let mut s = started();
    s.report_consultation(&o("k"), Report::Applied).unwrap();
    s.consultation_call_ended(&c("pstn"), None);
    s.detach_device(&c("a"));
    let rows = s.consultations_changed();
    assert!(!rows.is_empty());
    assert_eq!(s.consultation(&o("k")), Some(At::Closing));

    // A finished move carries the person to another phone, or to a device.
    let mut s = started();
    s.report_consultation(&o("k"), Report::Applied).unwrap();
    s.consultation_call_ended(&c("call"), Some(&c("mobile")));
    assert!(s.consultations_changed().is_empty());
    s.consultation_call_ended(&c("call"), None);
    assert!(s.consultations_changed().is_empty(), "the old phone");
    s.consultation_call_ended(&c("mobile"), Some(&c("b")));
    assert!(s.consultations_changed().is_empty());
    s.detach_device(&c("b"));
    assert_eq!(s.consultations_changed().len(), 1);
    assert_eq!(s.consultation(&o("k")), Some(At::Closing));
}

/// An attachment is asked for where one exists, and a phone cannot name it for
/// somebody else.
#[test]
fn a_call_with_an_attachment_uses_it() {
    let session = session();
    let mut book = Consultations::default();
    let named = |participant| Consult {
        remote: phone("r", participant),
        ..consult("k")
    };
    let wrong = book.begin(&session, named("somebody"));
    assert_eq!(wrong, Err(Refusal::GuardRejected("privateScope")));
    let caller = session.attachment(&c("r")).unwrap().participant.clone();
    book.begin(&session, named(caller.as_str())).unwrap();
    assert!(book.get(&o("k")).unwrap().holds(&c("r")));
}

/// Customer `r2` and agent `a2` on a second line, and a second device for each
/// of the three on the first one.
fn two_lines() -> Session {
    let mut session = session();
    let more = [
        ("r2", "customer2"),
        ("a2", "agent2"),
        ("b2", "consultant"),
        ("r3", "customer"),
        ("a3", "agent"),
    ];
    for (device, who) in more {
        session.permit(&p(who), permit(1));
        session.attach(c(device), p(who)).unwrap();
    }
    session
}

/// They would hear one private talk while in another, or come off hold while
/// they still talk privately. Neither another device nor another part in it
/// makes a difference.
#[test]
fn nobody_is_in_two_consultations_even_with_two_devices() {
    let taken = Err(Refusal::GuardRejected("privateScope"));
    for at in EVERY_STATE {
        for (remote, agent, consultant) in [
            ("r2", "a2", "consultant"),
            ("r2", "a2", "agent"),
            ("r2", "a2", "customer"),
            ("r2", "b2", "expert"),
            ("r2", "a3", "expert"),
            ("r2", "r3", "expert"),
            ("b2", "a2", "expert"),
            ("a3", "a2", "expert"),
            ("r3", "a2", "expert"),
        ] {
            let mut call = Call::with(two_lines(), at);
            let new = || Consult {
                remote: Leg::Attached(c(remote)),
                agent: Leg::Attached(c(agent)),
                consultant: p(consultant),
                ..consult("second")
            };
            let result = call.book.begin(&call.session, new());
            if at == At::Abandoned {
                // An abandoned one holds nobody.
                result.unwrap();
                continue;
            }
            assert_eq!(result, taken, "{at:?}: {remote}, {agent}, {consultant}");
            assert_eq!(call.book.len(), 1);
            if at == At::Restoring {
                call.ok(Report::ReturnApplied(o("back")));
                call.book.begin(&call.session, new()).unwrap();
            }
        }
    }
    // Others are free to have one of their own at the same time.
    let mut call = Call::with(two_lines(), At::Private);
    let other = Consult {
        remote: Leg::Attached(c("r2")),
        agent: Leg::Attached(c("a2")),
        consultant: p("expert"),
        ..consult("second")
    };
    call.book.begin(&call.session, other).unwrap();
}

/// A phone without an attachment names its caller, on whatever line.
#[test]
fn a_caller_on_hold_is_not_asked_into_another_consultation() {
    let session = two_lines();
    let mut book = Consultations::default();
    let first = Consult {
        remote: phone("line-1", "caller"),
        ..consult("first")
    };
    book.begin(&session, first).unwrap();
    let second = |remote, consultant| Consult {
        remote,
        agent: Leg::Attached(c("a2")),
        consultant: p(consultant),
        ..consult("second")
    };
    let taken = Err(Refusal::GuardRejected("privateScope"));
    for new in [
        second(phone("line-2", "caller"), "expert"),
        second(Leg::Attached(c("r2")), "caller"),
    ] {
        assert_eq!(book.begin(&session, new), taken);
    }
}

/// A report is judged by the devices people have now. Nobody has to announce
/// a finished device move first.
#[test]
fn a_report_follows_a_finished_device_move_by_itself() {
    let mut call = Call::new(At::Preparing);
    let plan = replace(&mut call.session, "m", "agent", "a", "a9");
    call.session
        .complete_cut(&plan.attempt, CutOutcome::Published, 2)
        .unwrap();
    call.session.detach(&c("a"));
    let prepared = ready(&call.session);
    call.ok(prepared);
    assert_eq!(call.at(), Some(At::Publishing));
    assert!(call.book.get(&o("k")).unwrap().holds(&c("a9")));
}

#[test]
fn who_is_alone_never_depends_on_a_private_consultation() {
    let mut s = Session::new(16);
    for (device, who) in [("r", "customer"), ("a", "agent"), ("b", "consultant")] {
        s.permit(&p(who), permit(1));
        s.attach(c(device), p(who)).unwrap();
    }
    let flow = |s: &mut Session, device: &str, who: &str| {
        let generation = s.attachment(&c(device)).unwrap().generation;
        s.public_flow(&c(device), &p(who), 1, generation)
    };
    let alone = |s: &Session| {
        s.alone()
            .map(|(who, epoch)| (who.as_str().to_owned(), epoch))
    };
    // Being invited or attached is not being heard and seen.
    assert_eq!(alone(&s), None);
    flow(&mut s, "r", "customer").unwrap();
    assert_eq!(alone(&s), Some(("customer".into(), 1)));
    // It clears as soon as somebody joins.
    flow(&mut s, "a", "agent").unwrap();
    assert_eq!(alone(&s), None);
    s.set_floor(&c("a"), Some(Floor::Private(o("k"))));
    s.set_floor(&c("b"), Some(Floor::Private(o("k"))));
    assert!(flow(&mut s, "b", "consultant").is_err());
    // The customer waits and the agent talks in private: nothing changes.
    assert_eq!(alone(&s), None);
    s.detach(&c("a"));
    // The consultant is still there. Saying so would betray the private talk.
    assert_eq!(alone(&s), Some(("customer".into(), 1)));
    s.detach(&c("r"));
    assert_eq!(alone(&s), None);
    s.set_floor(&c("b"), None);
    flow(&mut s, "b", "consultant").unwrap();
    assert_eq!(alone(&s), Some(("consultant".into(), 1)));
    // A second device of the same person is not company.
    s.attach(c("b2"), p("consultant")).unwrap();
    flow(&mut s, "b2", "consultant").unwrap();
    assert_eq!(alone(&s), Some(("consultant".into(), 1)));
    s.permit(&p("consultant"), None);
    assert_eq!(alone(&s), None);
}

#[test]
fn session_end_settles_unanswered_consultations_once_but_never_guesses_a_switch() {
    for (state, row) in [
        (At::Reserving, "ORCH-CONSULT/anyone-gone-reserving"),
        (At::Preparing, "ORCH-CONSULT/anyone-gone-preparing"),
    ] {
        let mut call = Call::new(state);
        call.session.end();
        let decisions = call.book.changed(&call.session);
        assert_eq!(decisions.len(), 1);
        let (original, decision) = &decisions[0];
        assert_eq!(original, &o("k"));
        assert_eq!(decision.row.id, row);
        assert!(decision
            .row
            .effects
            .contains(&Command::JournalSettleOriginal));
        assert!(call.changed().is_empty());
        if state == At::Reserving {
            assert_eq!(call.ok(Report::Reserved), ["ORCH-CONSULT/late-reservation"]);
        }
        assert_eq!(call.at(), None);
    }
    for state in [At::Publishing, At::Uncertain, At::Private] {
        let mut call = Call::new(state);
        call.session.end();
        assert!(call.changed().is_empty());
        assert_eq!(call.at(), Some(state));
    }
}
