#![allow(clippy::unwrap_used)] // Panics are deliberate assertions in these tests.
//! The owner's published route view: what media delivery may read without
//! the owner, and when each change becomes visible.
use connect_session_runtime::*;
use std::sync::Arc;

/// Test fixture: publish a full permit for the participant (as the
/// membership owner would once it is present), then attach through the
/// gate.
trait AdmitForTest {
    fn admit_attachment(
        &mut self,
        connection: ConnectionId,
        participant: ParticipantId,
    ) -> Result<u64, MoveError>;
}

impl AdmitForTest for Session {
    fn admit_attachment(
        &mut self,
        connection: ConnectionId,
        participant: ParticipantId,
    ) -> Result<u64, MoveError> {
        if self.permit_of(&participant).is_none() {
            self.permit_for_test(
                &participant,
                Some(Permit {
                    epoch: 1,
                    may_send: true,
                    may_receive: true,
                }),
            );
        }
        self.attach(connection, participant)
    }
}

fn c(s: &str) -> ConnectionId {
    ConnectionId::new(s).unwrap()
}
fn p(s: &str) -> ParticipantId {
    ParticipantId::new(s).unwrap()
}
fn o(s: &str) -> OriginalId {
    OriginalId::new(s).unwrap()
}
fn t(s: &str) -> TrackId {
    TrackId::new(s).unwrap()
}
fn e(source: &str, receiver: &str) -> Edge {
    Edge {
        source: c(source),
        receiver: c(receiver),
        track: t("audio"),
    }
}
fn admits(view: &RouteView, source: &str, receiver: &str) -> bool {
    view.admits(&c(source), &c(receiver), &t("audio"))
}

/// Alice's laptop talks to Bob; her phone is attached but receives nothing.
fn session() -> (Runtime, SlotRef, Arc<RouteView>) {
    let runtime = Runtime::new(2, 16);
    let slot = runtime
        .open(SessionKey {
            tenant: TenantId::new("t").unwrap(),
            session: SessionId::new("s").unwrap(),
        })
        .unwrap();
    let view = runtime
        .turn(slot, 0, |s| {
            s.admit_attachment(c("laptop"), p("alice")).unwrap();
            s.admit_attachment(c("bob"), p("bob")).unwrap();
            s.admit_attachment(c("phone"), p("alice")).unwrap();
            s.subscribe(e("laptop", "bob")).unwrap();
            s.subscribe(e("bob", "laptop")).unwrap();
            s.route_view()
        })
        .unwrap();
    (runtime, slot, view)
}

fn replace(drain: Option<u64>) -> MoveRequest {
    MoveRequest {
        engagement: connect_session_runtime::SessionEngagement::Active,
        expected_revision: 1,
        original: o("r1"),
        digest: "r1".into(),
        variant: MoveVariant::ReplaceAttachment {
            participant: p("alice"),
            old: c("laptop"),
            new: c("phone"),
        },
        required: vec![TrackKey {
            track: t("audio"),
            direction: Direction::Receive,
        }],
        deadline: 1_000,
        drain: drain.map(|duration| DrainPolicy { duration }),
        durable: false,
        successor_may_receive: [c("bob")].into(),
    }
}

fn cut_in_flight(runtime: &Runtime, slot: SlotRef, drain: Option<u64>) -> CutPlan {
    runtime
        .turn(slot, 0, |s| {
            let AdmitOutcome::Accepted(effects) = s.admit(replace(drain)).unwrap() else {
                panic!("accepted")
            };
            let generation = effects
                .iter()
                .find_map(|e| match e {
                    Effect::Prepare { generation, .. } => Some(*generation),
                    _ => None,
                })
                .unwrap();
            s.observe_ready(
                &o("r1"),
                &TrackKey {
                    track: t("audio"),
                    direction: Direction::Receive,
                },
                generation,
            );
            s.begin_cut(&o("r1"), 10).unwrap()
        })
        .unwrap()
}

#[test]
fn routes_are_readable_without_the_owner_and_fences_apply_in_the_deciding_turn() {
    let (runtime, slot, view) = session();
    assert!(admits(&view, "laptop", "bob"));
    assert!(admits(&view, "bob", "laptop"));
    assert!(
        !admits(&view, "phone", "bob"),
        "an attached device without an edge"
    );
    let before = view.current().version;
    runtime.read(slot, |s| s.edges().count()).unwrap();
    runtime.turn(slot, 0, |_| ()).unwrap();
    assert_eq!(view.current().version, before, "no change, no publication");

    runtime.turn(slot, 0, |s| s.detach(&c("bob"))).unwrap();
    assert!(!admits(&view, "laptop", "bob"));
    assert!(!admits(&view, "bob", "laptop"));
    assert_eq!(view.current().version, before + 1);
}

#[test]
fn a_cut_in_flight_publishes_the_post_cut_table_and_completion_makes_it_current() {
    let (runtime, slot, view) = session();
    let plan = cut_in_flight(&runtime, slot, None);
    // The incumbent still serves until the adapter switches.
    assert!(admits(&view, "laptop", "bob"));
    assert!(!admits(&view, "phone", "bob"));
    let pending = view
        .pending(&plan.attempt)
        .expect("post-cut table published");
    assert!(pending.admits(&c("phone"), &c("bob"), &t("audio")));
    assert!(pending.admits(&c("bob"), &c("phone"), &t("audio")));
    assert!(!pending.admits(&c("laptop"), &c("bob"), &t("audio")));
    assert!(!pending.sends(&c("laptop")));

    runtime
        .turn(slot, 0, |s| {
            s.complete_cut(&plan.attempt, CutOutcome::Published, 20)
        })
        .unwrap()
        .unwrap();
    let current = view.current();
    assert_eq!(
        current.edges().collect::<Vec<_>>(),
        pending.edges().collect::<Vec<_>>(),
        "completion applies exactly the published plan"
    );
    assert_eq!(current.route_generation, pending.route_generation);
    assert!(current.sends(&c("phone")) && !current.sends(&c("laptop")));
    assert!(view.pending(&plan.attempt).is_none());
}

#[test]
fn a_drain_keeps_the_old_device_receiving_in_both_tables() {
    let (runtime, slot, view) = session();
    let plan = cut_in_flight(&runtime, slot, Some(500));
    let pending = view.pending(&plan.attempt).unwrap();
    assert!(pending.admits(&c("bob"), &c("laptop"), &t("audio")));
    assert!(!pending.sends(&c("laptop")));
    runtime
        .turn(slot, 0, |s| {
            s.complete_cut(&plan.attempt, CutOutcome::Published, 20)
        })
        .unwrap()
        .unwrap();
    assert!(admits(&view, "bob", "laptop"), "receive-only drain");
    assert!(!admits(&view, "laptop", "bob"));
}

#[test]
fn an_unpublished_cut_withdraws_its_pending_table() {
    let (runtime, slot, view) = session();
    let plan = cut_in_flight(&runtime, slot, None);
    runtime
        .turn(slot, 0, |s| {
            s.complete_cut(&plan.attempt, CutOutcome::Unpublished, 20)
        })
        .unwrap()
        .unwrap();
    assert!(view.pending(&plan.attempt).is_none());
    assert!(
        admits(&view, "laptop", "bob"),
        "the incumbent keeps serving"
    );
}

#[test]
fn a_detach_withdraws_final_cut_admission_but_keeps_the_original_for_reconciliation() {
    for endpoint in ["phone", "laptop"] {
        let (runtime, slot, view) = session();
        let plan = cut_in_flight(&runtime, slot, None);
        let captured = view.pending(&plan.attempt).unwrap();
        assert!(view.cut_pending(&plan.attempt));
        runtime.turn(slot, 11, |s| s.detach(&c(endpoint))).unwrap();
        assert!(captured.admits(&c("phone"), &c("bob"), &t("audio")));
        assert!(!view.cut_pending(&plan.attempt));
        runtime
            .turn(slot, 12, |s| {
                assert!(s.owns_cut(&plan));
                s.complete_cut(&plan.attempt, CutOutcome::Uncertain, 12)
                    .unwrap();
                assert!(s.owns_cut(&plan));
            })
            .unwrap();
        assert!(!view.cut_pending(&plan.attempt));
        runtime
            .turn(slot, 13, |s| {
                s.complete_cut(&plan.attempt, CutOutcome::Unpublished, 13)
                    .unwrap();
                assert!(!s.owns_cut(&plan));
            })
            .unwrap();
        if endpoint == "phone" {
            assert!(admits(&view, "laptop", "bob"));
            assert!(admits(&view, "bob", "laptop"));
        }
    }
}

#[test]
fn a_revocation_while_the_cut_is_in_flight_withdraws_the_pending_table_at_once() {
    let (runtime, slot, view) = session();
    let plan = cut_in_flight(&runtime, slot, None);
    runtime
        .turn(slot, 0, |s| s.withdraw(&p("alice"), Withdrawal::Send, 1))
        .unwrap();
    assert!(
        view.pending(&plan.attempt).is_none(),
        "the adapter cannot switch to a table built on the old grant"
    );
    assert!(!view.current().sends(&c("laptop")), "sending is fenced now");
    assert!(!view.cut_pending(&plan.attempt));
}

#[test]
fn closing_the_session_leaves_held_views_admitting_nothing() {
    let (runtime, slot, view) = session();
    runtime.close(slot).unwrap();
    assert!(!admits(&view, "laptop", "bob"));
    assert!(!admits(&view, "bob", "laptop"));
    assert_eq!(view.current().edges().count(), 0);
}

#[test]
fn fences_name_only_attachments_the_owner_knows() {
    let (runtime, slot, view) = session();
    let table = view.current();
    assert!(!table.fences_send("laptop") && !table.fences_receive("laptop"));
    assert!(!table.fences_send("unknown") && !table.fences_receive("unknown"));
    let plan = cut_in_flight(&runtime, slot, None);
    let pending = view.pending(&plan.attempt).unwrap();
    assert!(pending.fences_send("laptop") && pending.fences_receive("laptop"));
    assert!(!pending.fences_send("phone") && !pending.fences_receive("phone"));
    runtime
        .turn(slot, 0, |s| {
            s.complete_cut(&plan.attempt, CutOutcome::Published, 20)
        })
        .unwrap()
        .unwrap();
    let table = view.current();
    assert!(table.fences_send("laptop") && table.fences_receive("laptop"));
    assert_eq!(
        *table,
        {
            let mut p = (*pending).clone();
            p.version = table.version;
            p
        },
        "the whole post-cut table, fences included, is exactly what was pending"
    );
}

#[test]
fn a_draining_device_is_fenced_for_sending_only() {
    let (runtime, slot, view) = session();
    let plan = cut_in_flight(&runtime, slot, Some(500));
    runtime
        .turn(slot, 0, |s| {
            s.complete_cut(&plan.attempt, CutOutcome::Published, 20)
        })
        .unwrap()
        .unwrap();
    let table = view.current();
    assert!(table.fences_send("laptop"));
    assert!(!table.fences_receive("laptop"));
}

#[test]
fn a_withdrawn_plan_cannot_retrieve_a_retry_table() {
    let (runtime, slot, view) = session();
    let first = cut_in_flight(&runtime, slot, None).attempt;
    let second = runtime
        .turn(slot, 20, |s| {
            s.complete_cut(&first, CutOutcome::Unpublished, 20).unwrap();
            s.begin_cut(&first.original, 21).unwrap().attempt
        })
        .unwrap();
    assert!(view.pending(&first).is_none());
    assert!(view.pending(&second).is_some());
    assert!(!view.cut_pending(&first));
    assert!(view.cut_pending(&second));
}

/// "This role may not speak" is a fact about a role, with its generation.
/// Nobody who is refused for any other reason is described by it.
#[test]
fn only_a_listening_role_is_reported_as_one() {
    let (runtime, slot, _) = session();
    let permit = |may_send, may_receive| {
        Some(Permit {
            epoch: 1,
            may_send,
            may_receive,
        })
    };
    let turn = |f: &mut dyn FnMut(&mut Session)| runtime.turn(slot, 0, |s| f(s)).unwrap();
    let listens = |s: &Session| s.listens_only(&c("laptop"), &p("alice"), 1);
    turn(&mut |s| {
        assert_eq!(listens(s), None, "a speaker");
        s.permit_for_test(&p("alice"), permit(false, true));
        let first = listens(s).expect("a listener");
        // Their other device has the same role. Other people and other
        // memberships do not.
        assert_eq!(s.listens_only(&c("phone"), &p("alice"), 1), Some(first));
        assert_eq!(s.listens_only(&c("laptop"), &p("alice"), 2), None);
        assert_eq!(s.listens_only(&c("laptop"), &p("bob"), 1), None);
        assert_eq!(s.listens_only(&c("bob"), &p("bob"), 1), None);
        assert_eq!(s.listens_only(&c("nobody"), &p("alice"), 1), None);
        // The same role again is the same generation.
        s.permit_for_test(&p("alice"), permit(false, true));
        assert_eq!(listens(s), Some(first));
        // A role that changed and came back is another one.
        s.permit_for_test(&p("alice"), permit(true, true));
        assert_eq!(listens(s), None, "speaks again");
        s.permit_for_test(&p("alice"), permit(false, true));
        assert!(listens(s).unwrap() > first);
        s.permit_for_test(&p("alice"), permit(false, false));
        assert_eq!(listens(s), None, "may not hear either");
        s.permit_for_test(&p("alice"), None);
        assert_eq!(listens(s), None, "removed");
    });
    for withdrawal in [Withdrawal::Send, Withdrawal::Receive, Withdrawal::All] {
        let (runtime, slot, _) = session();
        runtime
            .turn(slot, 0, |s| {
                s.withdraw(&p("alice"), withdrawal, 2);
                assert_eq!(listens(s), None, "a speaker whose right ended");
                s.permit_for_test(&p("alice"), permit(false, true));
                assert_eq!(listens(s), None, "a listener whose right ended");
            })
            .unwrap();
    }
    // One device's credential ended; the other device's did not.
    let (runtime, slot, _) = session();
    runtime
        .turn(slot, 0, |s| {
            s.permit_for_test(&p("alice"), permit(false, true));
            s.fence_connection(&c("laptop"));
            assert_eq!(listens(s), None, "a revoked credential");
            assert!(s.listens_only(&c("phone"), &p("alice"), 1).is_some());
            s.lease(&c("phone"), 0);
            assert_eq!(s.listens_only(&c("phone"), &p("alice"), 1), None, "expired");
        })
        .unwrap();
}

/// Carol and Alice's laptop also hear each other. The move may take Carol
/// along, or leave one of her directions behind because she lost it.
fn cut_with_carol(runtime: &Runtime, slot: SlotRef) -> CutPlan {
    runtime
        .turn(slot, 0, |s| {
            s.admit_attachment(c("carol"), p("carol")).unwrap();
            s.subscribe(e("laptop", "carol")).unwrap();
            s.subscribe(e("carol", "laptop")).unwrap();
            let mut request = replace(None);
            request.expected_revision = s.topology_revision();
            request.successor_may_receive = [c("bob"), c("carol")].into();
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
            let audio = TrackKey {
                track: t("audio"),
                direction: Direction::Receive,
            };
            s.observe_ready(&o("r1"), &audio, generation);
            s.begin_cut(&o("r1"), 10).unwrap()
        })
        .unwrap()
}

#[test]
fn a_narrowed_cut_moves_exactly_the_carried_directions() {
    let (runtime, slot, view) = session();
    let issued = cut_with_carol(&runtime, slot);
    assert_eq!(issued.switch_sources.len(), 2, "{issued:?}");
    assert_eq!(issued.add_receivers.len(), 2, "{issued:?}");
    // Carol lost her right to speak to Alice. She still hears her.
    let carried = [e("phone", "bob"), e("bob", "phone"), e("phone", "carol")];
    let plan = runtime
        .turn(slot, 11, |s| {
            let plan = s.narrow_cut(&issued, &carried.clone().into()).unwrap();
            assert!(s.owns_cut(&plan));
            assert!(!s.owns_cut(&issued), "one plan for one attempt");
            plan
        })
        .unwrap();
    assert_eq!(plan.attempt, issued.attempt);
    assert_eq!(plan.add_receivers, [e("bob", "phone")]);
    // The table that the switch publishes is already the smaller one.
    let pending = view.pending(&plan.attempt).unwrap();
    assert!(pending.admits(&c("phone"), &c("carol"), &t("audio")));
    assert!(!pending.admits(&c("carol"), &c("phone"), &t("audio")));
    assert!(!pending.admits(&c("carol"), &c("laptop"), &t("audio")));
    assert!(plan.remove.contains(&e("carol", "laptop")), "{plan:?}");
    runtime
        .turn(slot, 12, |s| {
            s.complete_cut(&plan.attempt, CutOutcome::Published, 12)
                .unwrap();
            let mut now: Vec<_> = s.edges().cloned().collect();
            let mut expected = carried.to_vec();
            now.sort();
            expected.sort();
            assert_eq!(now, expected, "nothing more and nothing of the old device");
        })
        .unwrap();
    assert!(admits(&view, "phone", "carol"));
    assert!(!admits(&view, "carol", "phone"));
    assert!(!admits(&view, "carol", "laptop"));
}

#[test]
fn a_cut_is_narrowed_only_to_what_the_session_issued() {
    let (runtime, slot, _) = session();
    let issued = cut_with_carol(&runtime, slot);
    let pair = [e("phone", "bob"), e("bob", "phone")];
    runtime
        .turn(slot, 11, |s| {
            // Core may not add somebody, or a direction, that was never issued.
            for extra in [e("phone", "dave"), e("dave", "phone"), e("carol", "bob")] {
                let mut wanted: std::collections::BTreeSet<_> = pair.clone().into();
                wanted.insert(extra);
                assert_eq!(s.narrow_cut(&issued, &wanted), None);
            }
            // The old device's own name is not a direction of the new one.
            let mut old = std::collections::BTreeSet::from(pair.clone());
            old.insert(e("laptop", "carol"));
            assert_eq!(s.narrow_cut(&issued, &old), None);
            assert!(s.owns_cut(&issued), "a refusal changes nothing");
            let narrowed = s.narrow_cut(&issued, &pair.clone().into()).unwrap();
            // The plan that was replaced is no longer the Session's.
            assert_eq!(s.narrow_cut(&issued, &pair.clone().into()), None);
            s.complete_cut(&narrowed.attempt, CutOutcome::Unpublished, 11)
                .unwrap();
            assert_eq!(s.narrow_cut(&narrowed, &pair.clone().into()), None);
            // Nothing was cut, so Carol and the old device still have each other.
            assert!(s.edges().any(|edge| edge == &e("carol", "laptop")));
            assert!(s.edges().any(|edge| edge == &e("laptop", "carol")));
        })
        .unwrap();
}

#[test]
fn a_changed_right_to_speak_keeps_a_devices_stay_and_leaving_ends_it() {
    let (runtime, slot, _) = session();
    let seen = |id: &str| {
        runtime
            .read(slot, |s| {
                let a = s.attachment(&c(id)).unwrap();
                (a.generation, a.stay, a.state.clone())
            })
            .unwrap()
    };
    let speaks = |may_send| {
        runtime
            .turn(slot, 0, |s| {
                let permit = Permit {
                    epoch: 1,
                    may_send,
                    may_receive: true,
                };
                s.permit_for_test(&p("alice"), Some(permit));
            })
            .unwrap();
        seen("laptop")
    };
    let first = seen("laptop");
    let mut last = first.0;
    for may_send in [false, true, false, true] {
        let (generation, stay, state) = speaks(may_send);
        assert!(generation > last && stay == first.1);
        assert_eq!(state, AttachmentState::Active);
        last = generation;
    }

    // The device leaves while its next move is being switched. It stays
    // Active until the switch is answered, but its stay is over at once.
    let plan = cut_in_flight(&runtime, slot, None);
    runtime.turn(slot, 0, |s| s.detach(&c("laptop"))).unwrap();
    let (_, stay, state) = seen("laptop");
    assert_eq!(state, AttachmentState::Active);
    assert!(stay > first.1);
    runtime
        .turn(slot, 0, |s| {
            s.complete_cut(&plan.attempt, CutOutcome::Unpublished, 20)
        })
        .unwrap()
        .unwrap();

    // Somebody who may no longer listen has left, too.
    let bob = seen("bob");
    runtime
        .turn(slot, 0, |s| s.withdraw(&p("bob"), Withdrawal::All, 2))
        .unwrap();
    let (_, stay, state) = seen("bob");
    assert!(state == AttachmentState::Active && stay > bob.1);
}
