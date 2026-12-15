#![allow(clippy::unwrap_used)] // Panics are deliberate assertions in these tests.
//! Behaviour of the in-memory Session owner: the typed move plan, readiness,
//! the guarded cut, exact authority withdrawal, receipts and the directory.
use connect_session_runtime::*;
#[path = "runtime/publication.rs"]
mod publication;
#[path = "runtime/residency.rs"]
mod residency;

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
fn rx(track: &str) -> TrackKey {
    TrackKey {
        track: t(track),
        direction: Direction::Receive,
    }
}
fn tx(track: &str) -> TrackKey {
    TrackKey {
        track: t(track),
        direction: Direction::Send,
    }
}
fn e(source: &str, receiver: &str, track: &str) -> Edge {
    Edge {
        source: c(source),
        receiver: c(receiver),
        track: t(track),
    }
}
fn edges(s: &Session) -> Vec<(String, String, String)> {
    s.edges()
        .map(|e| {
            (
                e.source.to_string(),
                e.receiver.to_string(),
                e.track.to_string(),
            )
        })
        .collect()
}
fn trip(a: &str, b: &str, k: &str) -> (String, String, String) {
    (a.into(), b.into(), k.into())
}

/// Alice on a laptop talks to Bob: audio and video both ways. Alice's phone is
/// attached but not yet subscribed.
fn two_party() -> Session {
    let mut s = Session::new(64);
    s.admit_attachment(c("laptop"), p("alice")).unwrap();
    s.admit_attachment(c("bob"), p("bob")).unwrap();
    s.admit_attachment(c("phone"), p("alice")).unwrap();
    for k in ["audio", "video"] {
        s.subscribe(e("laptop", "bob", k)).unwrap();
        s.subscribe(e("bob", "laptop", k)).unwrap();
    }
    s
}

fn replace(original: &str, drain: Option<u64>) -> MoveRequest {
    MoveRequest {
        engagement: connect_session_runtime::SessionEngagement::Active,
        expected_revision: 1,
        original: o(original),
        digest: format!("digest-{original}"),
        variant: MoveVariant::ReplaceAttachment {
            participant: p("alice"),
            old: c("laptop"),
            new: c("phone"),
        },
        required: vec![rx("audio"), rx("video"), tx("audio")],
        deadline: 1_000,
        drain: drain.map(|duration| DrainPolicy { duration }),
        durable: false,
        successor_may_receive: [c("bob")].into(),
    }
}

fn prepared(s: &mut Session, request: MoveRequest) -> u64 {
    let AdmitOutcome::Accepted(effects) = s.admit(request.clone()).unwrap() else {
        panic!("accepted")
    };
    let generation = effects
        .iter()
        .find_map(|e| match e {
            Effect::Prepare { generation, .. } => Some(*generation),
            _ => None,
        })
        .expect("preparation dispatched");
    assert!(!request.durable);
    assert!(
        matches!(
            effects.as_slice(),
            [
                Effect::Prepare { .. },
                Effect::Schedule {
                    timer: TimerKind::Preparation,
                    ..
                }
            ]
        ),
        "V3 ephemeral move must not write an intent: {effects:?}"
    );
    for (i, k) in request.required.iter().enumerate() {
        let (out, eff) = s.observe_ready(&request.original, k, generation);
        if i + 1 == request.required.len() {
            assert_eq!(out, ReadyOutcome::AllReady);
            assert_eq!(
                eff,
                vec![Effect::Runnable {
                    original: request.original.clone()
                }]
            );
        } else {
            assert!(matches!(out, ReadyOutcome::Satisfied { .. }));
            assert!(eff.is_empty());
        }
    }
    generation
}

#[test]
fn replace_with_drain_keeps_old_device_receive_only_until_exact_takeover() {
    let mut s = two_party();
    let generation = prepared(&mut s, replace("r1", Some(500)));
    // Duplicate and stale evidence change nothing.
    assert_eq!(
        s.observe_ready(&o("r1"), &rx("audio"), generation).0,
        ReadyOutcome::Duplicate
    );
    assert_eq!(
        s.observe_ready(&o("r1"), &rx("audio"), generation + 99).0,
        ReadyOutcome::Stale
    );
    let before = s.edges().count();
    let plan = s.begin_cut(&o("r1"), 10).unwrap();
    assert_eq!(
        s.begin_cut(&o("r1"), 10),
        Err(CutRefusal::InFlight),
        "one guarded publication"
    );
    assert_eq!(plan.fence_senders, vec![c("laptop")]);
    assert_eq!(plan.switch_sources.len(), 2);
    assert_eq!(plan.add_receivers.len(), 2);
    assert!(plan.remove.is_empty(), "drain keeps the old receive legs");
    assert_eq!(
        s.edges().count(),
        before,
        "nothing changes until the adapter publishes"
    );

    let effects = s
        .complete_cut(&plan.attempt, CutOutcome::Published, 100)
        .unwrap();
    assert!(effects.contains(&Effect::ArmDrain {
        original: o("r1"),
        receiver: c("laptop"),
        until: 600
    }));
    assert!(matches!(
        s.phase(&o("r1")),
        Some(MovePhase::Draining { until: 600, .. })
    ));
    assert_eq!(
        s.receipt(&o("r1")).unwrap().state,
        ReceiptState::Published {
            route_generation: plan.attempt.route_generation
        }
    );
    let laptop = s.attachment(&c("laptop")).unwrap();
    assert!(!laptop.sends, "old sender fenced at the cut");
    assert_eq!(laptop.state, AttachmentState::ReceiveOnly(o("r1")));
    let mut now = edges(&s);
    now.sort();
    assert_eq!(
        now,
        vec![
            trip("bob", "laptop", "audio"),
            trip("bob", "laptop", "video"),
            trip("bob", "phone", "audio"),
            trip("bob", "phone", "video"),
            trip("phone", "bob", "audio"),
            trip("phone", "bob", "video"),
        ],
        "Bob hears the phone only; laptop still hears Bob during the drain"
    );

    // A partial or extra presentation is not a takeover.
    assert!(s.presented(&o("r1"), &[rx("audio")]).is_empty());
    assert!(s
        .presented(&o("r1"), &[rx("audio"), rx("video"), rx("extra")])
        .is_empty());
    let retired = s.presented(&o("r1"), &[rx("video"), rx("audio")]);
    assert!(matches!(
        retired.as_slice(),
        [Effect::RetireReceiver { reason: RetireReason::Takeover, removed, .. }] if removed.len() == 2
    ));
    assert!(matches!(
        s.phase(&o("r1")),
        Some(MovePhase::Alone {
            retired: RetireReason::Takeover,
            ..
        })
    ));
    assert!(s
        .edges()
        .all(|e| e.receiver != c("laptop") && e.source != c("laptop")));
    // The deadline that fires later is a no-op.
    assert!(s.expire(&o("r1"), TimerKind::Drain, 600).is_empty());
}

#[test]
fn drain_deadline_retires_with_its_own_reason_through_the_directory() {
    let rt = Runtime::new(4, 64);
    let key = SessionKey {
        tenant: TenantId::new("t").unwrap(),
        session: SessionId::new("s").unwrap(),
    };
    let slot = rt.open(key.clone()).unwrap();
    rt.turn(slot, 0, |s| {
        *s = two_party();
        prepared(s, replace("r1", Some(500)));
        let plan = s.begin_cut(&o("r1"), 10).unwrap();
        s.complete_cut(&plan.attempt, CutOutcome::Published, 100)
            .unwrap();
    })
    .unwrap();
    assert!(
        rt.fire_due(599).unwrap().is_empty(),
        "the preparation deadline is stale and the drain not yet due"
    );
    let fired = rt.fire_due(600).unwrap();
    assert_eq!(fired.len(), 1);
    assert!(matches!(
        fired[0].1.as_slice(),
        [Effect::RetireReceiver {
            reason: RetireReason::Deadline,
            ..
        }]
    ));
    assert!(
        rt.fire_due(5_000).unwrap().is_empty(),
        "each deadline fires once"
    );
}

#[test]
fn replace_without_drain_retires_old_device_at_the_cut() {
    let mut s = two_party();
    prepared(&mut s, replace("r1", None));
    let plan = s.begin_cut(&o("r1"), 10).unwrap();
    assert_eq!(plan.remove.len(), 2, "old receive legs end at the cut");
    s.complete_cut(&plan.attempt, CutOutcome::Published, 100)
        .unwrap();
    assert_eq!(
        s.attachment(&c("laptop")).unwrap().state,
        AttachmentState::Retired
    );
    assert!(matches!(
        s.phase(&o("r1")),
        Some(MovePhase::Alone {
            retired: RetireReason::AtCut,
            ..
        })
    ));
    assert!(s
        .edges()
        .all(|e| e.receiver != c("laptop") && e.source != c("laptop")));
}

/// Alice serves a customer and consults Bob privately. Bob takes the call.
fn transfer_fixture() -> Session {
    let mut s = Session::new(64);
    s.admit_attachment(c("alice"), p("alice")).unwrap();
    s.admit_attachment(c("bob"), p("bob")).unwrap();
    s.admit_attachment(c("customer"), p("customer")).unwrap();
    s.subscribe(e("alice", "customer", "audio")).unwrap();
    s.subscribe(e("customer", "alice", "audio")).unwrap();
    s.subscribe(e("alice", "bob", "audio")).unwrap();
    s.subscribe(e("bob", "alice", "audio")).unwrap();
    s
}

fn transfer(disposition: Disposition) -> MoveRequest {
    MoveRequest {
        engagement: connect_session_runtime::SessionEngagement::Active,
        expected_revision: 1,
        original: o("h1"),
        digest: "h1".into(),
        variant: MoveVariant::TransferResponsibility {
            from: p("alice"),
            from_connection: c("alice"),
            to: p("bob"),
            to_connection: c("bob"),
            disposition,
            scope: RoleScope::Session,
        },
        required: vec![rx("audio"), tx("audio")],
        deadline: 1_000,
        drain: None,
        durable: false,
        successor_may_receive: [c("customer")].into(),
    }
}

#[test]
fn transfer_with_observe_fences_old_sender_and_keeps_only_its_receive_leg() {
    let mut s = transfer_fixture();
    prepared(&mut s, transfer(Disposition::Observe));
    let plan = s.begin_cut(&o("h1"), 1).unwrap();
    let effects = s
        .complete_cut(&plan.attempt, CutOutcome::Published, 2)
        .unwrap();
    let mut now = edges(&s);
    now.sort();
    assert_eq!(
        now,
        vec![
            trip("bob", "alice", "audio"),
            trip("bob", "customer", "audio"),
            trip("customer", "alice", "audio"),
            trip("customer", "bob", "audio"),
        ],
        "customer and Bob talk; Alice observes both; Alice's private leg to Bob is closed"
    );
    assert!(!s.attachment(&c("alice")).unwrap().sends);
    assert!(s.attachment(&c("bob")).unwrap().sends);
    let hint = effects.iter().find_map(|e| match e {
        Effect::Hint { participants, .. } => Some(participants.clone()),
        _ => None,
    });
    assert_eq!(hint.unwrap().len(), 3);
}

#[test]
fn transfer_with_leave_removes_the_former_speaker() {
    let mut s = transfer_fixture();
    prepared(&mut s, transfer(Disposition::Leave));
    let plan = s.begin_cut(&o("h1"), 1).unwrap();
    s.complete_cut(&plan.attempt, CutOutcome::Published, 2)
        .unwrap();
    let mut now = edges(&s);
    now.sort();
    assert_eq!(
        now,
        vec![
            trip("bob", "customer", "audio"),
            trip("customer", "bob", "audio")
        ]
    );
    assert_eq!(
        s.attachment(&c("alice")).unwrap().state,
        AttachmentState::Retired
    );
}

#[test]
fn revocation_before_the_cut_denies_activation_and_spares_unrelated_routes() {
    let mut s = two_party();
    s.admit_attachment(c("carol"), p("carol")).unwrap();
    s.admit_attachment(c("dave"), p("dave")).unwrap();
    s.subscribe(e("carol", "dave", "audio")).unwrap();
    prepared(&mut s, replace("r1", None));
    let effects = s.withdraw(&p("alice"), Withdrawal::All, 1);
    assert!(effects.contains(&Effect::Settle {
        original: o("r1"),
        state: ReceiptState::Revoked
    }));
    assert_eq!(s.begin_cut(&o("r1"), 10), Err(CutRefusal::NotPreparing));
    assert!(s
        .edges()
        .all(|e| e.source != c("laptop") && e.receiver != c("laptop")));
    assert!(
        s.edges().any(|e| *e == self::e("carol", "dave", "audio")),
        "unrelated route untouched"
    );
    // A stale or repeated epoch changes nothing.
    assert!(s.withdraw(&p("alice"), Withdrawal::All, 1).is_empty());
}

#[test]
fn revocation_while_the_cut_is_in_flight_withdraws_the_published_generation() {
    let mut s = two_party();
    prepared(&mut s, replace("r1", Some(500)));
    let plan = s.begin_cut(&o("r1"), 10).unwrap();
    let during = s.withdraw(&p("alice"), Withdrawal::Send, 1);
    assert!(
        during.iter().all(|e| !matches!(e, Effect::FenceRoutes { removed, .. } if removed.iter().any(|x| x.source == c("phone") || x.source == c("laptop")))),
        "the adapter owns the in-flight attachments until it reports"
    );
    let effects = s
        .complete_cut(&plan.attempt, CutOutcome::Published, 100)
        .unwrap();
    let fenced = effects
        .iter()
        .find_map(|e| match e {
            Effect::FenceRoutes {
                route_generation,
                removed,
                senders,
            } => Some((*route_generation, removed.clone(), senders.clone())),
            _ => None,
        })
        .expect("the publication is withdrawn in the same turn");
    assert!(fenced.0 > plan.attempt.route_generation);
    assert!(fenced.1.iter().all(|e| e.source == c("phone")));
    assert_eq!(fenced.2, vec![c("phone")]);
    assert!(
        s.edges().all(|e| e.source != c("phone")),
        "no route from the revoked sender survives"
    );
    assert!(
        s.edges().any(|e| e.receiver == c("phone")),
        "receive permission was not withdrawn"
    );
}

#[test]
fn unpublished_cut_can_retry_but_revocation_meanwhile_ends_the_move() {
    let mut s = two_party();
    prepared(&mut s, replace("r1", None));
    let plan = s.begin_cut(&o("r1"), 10).unwrap();
    assert!(s
        .complete_cut(&plan.attempt, CutOutcome::Unpublished, 11)
        .unwrap()
        .is_empty());
    assert_eq!(s.receipt(&o("r1")).unwrap().state, ReceiptState::Preparing);
    let plan = s.begin_cut(&o("r1"), 12).unwrap();
    s.withdraw(&p("alice"), Withdrawal::Send, 1);
    let effects = s
        .complete_cut(&plan.attempt, CutOutcome::Unpublished, 13)
        .unwrap();
    assert!(effects.contains(&Effect::Settle {
        original: o("r1"),
        state: ReceiptState::Revoked
    }));
    assert!(s.edges().all(|e| e.source != c("laptop")));
}

#[test]
fn uncertain_publication_reconciles_under_the_same_original() {
    let mut s = two_party();
    prepared(&mut s, replace("r1", None));
    let plan = s.begin_cut(&o("r1"), 10).unwrap();
    let effects = s
        .complete_cut(&plan.attempt, CutOutcome::Uncertain, 11)
        .unwrap();
    assert_eq!(
        effects,
        vec![Effect::Reconcile {
            attempt: plan.attempt.clone()
        }]
    );
    assert_eq!(s.begin_cut(&o("r1"), 12), Err(CutRefusal::InFlight));
    assert!(
        s.subscribe(e("bob", "phone", "data")).is_err(),
        "no new route on an uncertain attachment"
    );
    s.complete_cut(&plan.attempt, CutOutcome::Published, 13)
        .unwrap();
    assert_eq!(s.route_generation(), plan.attempt.route_generation);
}

#[test]
fn originals_replay_conflict_and_exclude_competing_moves() {
    let mut s = two_party();
    prepared(&mut s, replace("r1", None));
    assert!(
        matches!(s.admit(replace("r1", None)), Ok(AdmitOutcome::Replay(r)) if r.state == ReceiptState::Preparing)
    );
    let mut other = replace("r1", None);
    other.digest = "different".into();
    assert_eq!(s.admit(other), Err(MoveError::Conflict));
    assert_eq!(
        s.admit(replace("r2", None)),
        Err(MoveError::Busy),
        "one move per attachment"
    );
    s.cancel(&o("r1")).unwrap();
    assert_eq!(
        s.attachment(&c("phone")).unwrap().state,
        AttachmentState::Active
    );
    prepared(&mut s, replace("r2", None));
}

#[test]
fn another_participants_withdrawal_does_not_refuse_the_cut() {
    let mut s = two_party();
    s.admit_attachment(c("tablet"), p("alice")).unwrap();
    prepared(&mut s, replace("r1", None));
    // Another participant's withdrawal does not touch this move.
    s.admit_attachment(c("carol"), p("carol")).unwrap();
    s.withdraw(&p("carol"), Withdrawal::All, 3);
    assert!(s.begin_cut(&o("r1"), 10).is_ok());
}

#[test]
fn preparation_deadline_expires_and_releases_the_candidate() {
    let mut s = two_party();
    s.admit(replace("r1", None)).unwrap();
    assert_eq!(s.begin_cut(&o("r1"), 2_000), Err(CutRefusal::Expired));
    let effects = s.expire(&o("r1"), TimerKind::Preparation, 1_000);
    assert!(effects.contains(&Effect::Discard {
        original: o("r1"),
        candidate: c("phone")
    }));
    assert_eq!(s.receipt(&o("r1")).unwrap().state, ReceiptState::Expired);
}

#[test]
fn end_fences_every_route_at_once() {
    let mut s = two_party();
    prepared(&mut s, replace("r1", Some(500)));
    let effects = s.end();
    assert!(
        matches!(effects.last(), Some(Effect::FenceRoutes { removed, .. }) if removed.len() == 4)
    );
    assert_eq!(s.edges().count(), 0);
    assert_eq!(s.receipt(&o("r1")).unwrap().state, ReceiptState::Cancelled);
}

#[test]
fn closed_slot_handles_are_stale_and_lookups_do_not_grow_with_residency() {
    let rt = Runtime::new(16, 8);
    let key = |i: usize| SessionKey {
        tenant: TenantId::new("t").unwrap(),
        session: SessionId::new(format!("s{i}")).unwrap(),
    };
    let first = rt.open(key(0)).unwrap();
    assert_eq!(rt.open(key(0)), Err(RuntimeError::AlreadyOpen));
    rt.close(first).unwrap();
    assert_eq!(rt.turn(first, 0, |_| ()), Err(RuntimeError::Stale));
    for i in 0..20_000 {
        rt.open(key(i)).unwrap();
    }
    assert_eq!(rt.stats().resident, 20_000);
    let before = rt.stats().directory_lookups;
    let slot = rt.resolve(&key(12_345)).unwrap();
    assert_eq!(rt.stats().directory_lookups - before, 1);
    let work = rt
        .turn(slot, 0, |s| {
            *s = two_party();
            prepared(s, replace("r1", None));
            let plan = s.begin_cut(&o("r1"), 1).unwrap();
            s.complete_cut(&plan.attempt, CutOutcome::Published, 2)
                .unwrap();
            s.work()
        })
        .unwrap();
    // 4 initial subscriptions + 2 switched (remove+insert each) + 2 added + 2 removed.
    assert_eq!(work.edges_changed, 4 + 4 + 2 + 2);
    assert_eq!(work.publications, 1);
    assert_eq!(rt.stats().turns, 1);
}

#[test]
fn receipt_index_evicts_only_terminal_receipts() {
    let mut s = Session::new(1);
    s.admit_attachment(c("a"), p("alice")).unwrap();
    s.admit_attachment(c("b"), p("alice")).unwrap();
    s.admit_attachment(c("x"), p("bob")).unwrap();
    let req = |id: &str| MoveRequest {
        engagement: connect_session_runtime::SessionEngagement::Active,
        expected_revision: 1,
        original: o(id),
        digest: id.into(),
        variant: MoveVariant::ReplaceAttachment {
            participant: p("alice"),
            old: c("a"),
            new: c("b"),
        },
        required: vec![rx("audio")],
        deadline: 100,
        drain: None,
        durable: false,
        successor_may_receive: [c("x")].into(),
    };
    s.admit(req("m1")).unwrap();
    s.cancel(&o("m1")).unwrap();
    s.admit(req("m2")).unwrap();
    s.cancel(&o("m2")).unwrap();
    assert!(
        s.receipt(&o("m1")).is_none(),
        "oldest terminal receipt evicted; the ledger keeps duplicate protection"
    );
    assert!(s.receipt(&o("m2")).is_some());
    s.admit(req("m3")).unwrap();
    assert_eq!(s.receipt(&o("m3")).unwrap().state, ReceiptState::Preparing);
}

// ---- projection from the connection registry -------------------------

#[test]
fn a_receiver_programme_is_replaced_whole_and_only_removals_fence() {
    let mut s = two_party();
    // Bob now receives only Alice's laptop audio; his video leg is withdrawn.
    let effects = s
        .set_programme(&c("bob"), &[(c("laptop"), t("audio"))])
        .unwrap();
    let Effect::FenceRoutes {
        removed, senders, ..
    } = &effects[0]
    else {
        panic!("removed routes are fenced: {effects:?}")
    };
    assert_eq!(removed, &vec![e("laptop", "bob", "video")]);
    assert!(senders.is_empty(), "a programme change fences no sender");
    assert!(matches!(effects[1], Effect::Hint { .. }));
    assert!(!edges(&s).contains(&trip("laptop", "bob", "video")));
    assert!(edges(&s).contains(&trip("bob", "laptop", "video")));
    // The same programme again is no work.
    assert!(s
        .set_programme(&c("bob"), &[(c("laptop"), t("audio"))])
        .unwrap()
        .is_empty());
    // Adding the phone as a source installs a route and only hints.
    let effects = s
        .set_programme(
            &c("bob"),
            &[(c("laptop"), t("audio")), (c("phone"), t("audio"))],
        )
        .unwrap();
    assert_eq!(effects.len(), 1);
    assert!(matches!(effects[0], Effect::Hint { .. }));
    assert_eq!(
        s.set_programme(&c("bob"), &[(c("nobody"), t("audio"))]),
        Err(MoveError::UnknownAttachment)
    );
    assert_eq!(
        s.set_programme(&c("bob"), &[(c("bob"), t("audio"))]),
        Err(MoveError::UnknownAttachment)
    );
}

#[test]
fn detaching_an_ended_connection_fences_its_routes_and_sending_at_once() {
    let mut s = two_party();
    let effects = s.detach(&c("laptop"));
    let Effect::FenceRoutes {
        removed, senders, ..
    } = &effects[0]
    else {
        panic!("routes fenced: {effects:?}")
    };
    assert_eq!(removed.len(), 4);
    assert_eq!(senders, &vec![c("laptop")]);
    assert_eq!(
        s.attachment(&c("laptop")).unwrap().state,
        AttachmentState::Retired
    );
    assert!(edges(&s).is_empty());
    assert!(s.detach(&c("laptop")).is_empty(), "detach is idempotent");
    assert!(s.detach(&c("nobody")).is_empty());
}

#[test]
fn detaching_a_candidate_before_the_cut_revokes_its_move() {
    let mut s = two_party();
    let mut request = replace("r9", Some(500));
    request.durable = false;
    let AdmitOutcome::Accepted(_) = s.admit(request).unwrap() else {
        panic!("accepted")
    };
    let effects = s.detach(&c("phone"));
    assert!(effects
        .iter()
        .any(|e| matches!(e, Effect::Discard { candidate, .. } if candidate == &c("phone"))));
    assert_eq!(s.receipt(&o("r9")).unwrap().state, ReceiptState::Revoked);
    assert_eq!(
        s.attachment(&c("laptop")).unwrap().state,
        AttachmentState::Active,
        "the incumbent keeps serving"
    );
    assert_eq!(s.begin_cut(&o("r9"), 10), Err(CutRefusal::NotPreparing));
}

#[test]
fn an_incumbent_lost_during_the_cut_is_fenced_now_and_detached_after_publication() {
    let mut s = two_party();
    prepared(&mut s, replace("r10", Some(500)));
    let plan = s.begin_cut(&o("r10"), 10).unwrap();
    let edges_before = s.edges().count();
    let effects = s.detach(&c("laptop"));
    assert_eq!(
        effects,
        vec![Effect::FenceSenders {
            senders: vec![c("laptop")]
        }],
        "the plan in flight is untouched; only sending stops"
    );
    assert_eq!(s.edges().count(), edges_before);
    assert_eq!(
        s.set_programme(&c("bob"), &[]),
        Err(MoveError::Busy),
        "programmes wait for the cut outcome"
    );
    let effects = s
        .complete_cut(&plan.attempt, CutOutcome::Published, 20)
        .unwrap();
    assert!(
        effects.iter().any(|e| matches!(
            e,
            Effect::RetireReceiver {
                reason: RetireReason::Ended,
                ..
            }
        )),
        "the draining old receiver retires as ended: {effects:?}"
    );
    assert_eq!(
        s.attachment(&c("laptop")).unwrap().state,
        AttachmentState::Retired
    );
    assert!(edges(&s)
        .iter()
        .all(|(a, b, _)| a != "laptop" && b != "laptop"));
}

#[test]
fn the_successor_receives_only_the_sources_its_grant_names() {
    let mut s = Session::new(64);
    s.admit_attachment(c("laptop"), p("alice")).unwrap();
    s.admit_attachment(c("bob"), p("bob")).unwrap();
    s.admit_attachment(c("carol"), p("carol")).unwrap();
    s.admit_attachment(c("phone"), p("alice")).unwrap();
    for peer in ["bob", "carol"] {
        s.subscribe(e(peer, "laptop", "audio")).unwrap();
        s.subscribe(e("laptop", peer, "audio")).unwrap();
    }
    let mut request = replace("g1", None);
    request.required = vec![rx("audio")];
    request.successor_may_receive = [c("bob")].into();
    prepared(&mut s, request);
    let plan = s.begin_cut(&o("g1"), 10).unwrap();
    assert_eq!(plan.add_receivers, vec![e("bob", "phone", "audio")]);
    assert_eq!(
        plan.switch_sources.len(),
        2,
        "sending still moves to both peers"
    );
    s.complete_cut(&plan.attempt, CutOutcome::Published, 20)
        .unwrap();
    assert!(!edges(&s).contains(&trip("carol", "phone", "audio")));
    assert!(edges(&s).contains(&trip("phone", "carol", "audio")));
}

#[test]
fn the_turn_tick_refuses_a_passed_lease_at_every_install_site() {
    // The host passes `now` to the turn; no install call can run on an
    // older clock than the turn's.
    let rt = Runtime::new(4, 64);
    let key = SessionKey {
        tenant: TenantId::new("t").unwrap(),
        session: SessionId::new("s").unwrap(),
    };
    let slot = rt.open(key).unwrap();
    rt.turn(slot, 10, |s| {
        s.admit_attachment(c("bob"), p("bob")).unwrap();
        s.admit_attachment(c("phone"), p("alice")).unwrap();
        s.lease(&c("phone"), 50);
        s.subscribe(e("bob", "phone", "audio")).unwrap();
    })
    .unwrap();
    rt.turn(slot, 50, |s| {
        assert_eq!(
            s.subscribe(e("phone", "bob", "audio")),
            Err(MoveError::NotPermitted)
        );
        s.set_programme(&c("bob"), &[(c("phone"), t("audio"))])
            .unwrap();
        assert!(!s.edges().any(|x| x.source == c("phone")));
    })
    .unwrap();
    let table = rt.read(slot, |s| s.route_view().current()).unwrap();
    assert!(table.fences_receive("phone") && table.fences_send("phone"));
    assert!(!table.admits(&c("bob"), &c("phone"), &t("audio")));
}

#[test]
fn the_store_projection_never_readmits_a_participant_membership_published_for() {
    // The validator's probe: membership granted, then revoked; the
    // projection must refuse, not grant epoch 1 with send and receive.
    let mut s = Session::new(8);
    s.permit_for_test(
        &p("mallory"),
        Some(Permit {
            epoch: 3,
            may_send: true,
            may_receive: true,
        }),
    );
    s.attach(c("m1"), p("mallory")).unwrap();
    s.permit_for_test(&p("mallory"), None);
    assert_eq!(
        s.project_permit(&p("mallory"), 4),
        Err(MoveError::NotPermitted)
    );
    assert_eq!(s.permit_of(&p("mallory")), None);
    assert_eq!(
        s.attach(c("m2"), p("mallory")),
        Err(MoveError::NotPermitted)
    );
    // A participant membership published a narrower permit for keeps it.
    s.permit_for_test(
        &p("olga"),
        Some(Permit {
            epoch: 2,
            may_send: false,
            may_receive: true,
        }),
    );
    assert_eq!(
        s.project_permit(&p("olga"), 3),
        Err(MoveError::NotPermitted)
    );
    assert!(!s.permit_of(&p("olga")).unwrap().may_send);
    // One membership never touched is projected once; again is a no-op.
    assert!(
        s.project_permit(&p("sam"), 0).is_err(),
        "epoch 0 is never an authorization"
    );
    assert!(s.project_permit(&p("sam"), 5).is_ok());
    assert_eq!(s.project_permit(&p("sam"), 5), Ok(Vec::new()));
    assert_eq!(s.permit_of(&p("sam")).map(|x| x.epoch), Some(5));
    // The Store's epoch is used, never a fixed one; a stale one is refused
    // and a rejoin's higher epoch replaces it.
    assert_eq!(s.project_permit(&p("sam"), 4), Err(MoveError::NotPermitted));
    assert!(s.project_permit(&p("sam"), 6).is_ok());
    assert_eq!(s.permit_of(&p("sam")).map(|x| x.epoch), Some(6));
    // Membership publishing for a projected participant takes over for good.
    s.permit_for_test(&p("sam"), None);
    assert_eq!(s.project_permit(&p("sam"), 7), Err(MoveError::NotPermitted));
}

// ---- ORCH-REPLACE/abort-reserve: move.reserve-refused ---------------------

fn durable_replace(original: &str) -> MoveRequest {
    MoveRequest {
        engagement: connect_session_runtime::SessionEngagement::Active,
        expected_revision: 1,
        durable: true,
        ..replace(original, None)
    }
}

/// Model row ORCH-REPLACE/abort-reserve: from `reserving`, the store refuses
/// the reservation; selection returns to `incumbent` with no effects.
#[test]
fn a_refused_move_reservation_returns_to_the_incumbent_at_once() {
    let mut s = two_party();
    let before = edges(&s);
    let AdmitOutcome::Accepted(_) = s.admit(durable_replace("op1")).unwrap() else {
        panic!()
    };
    assert_eq!(s.phase(&o("op1")), Some(&MovePhase::Reserving));

    // move.reserve-refused → ORCH-REPLACE/abort-reserve: emit []
    assert!(s.reserve_refused(&o("op1")).is_empty());
    assert_eq!(s.phase(&o("op1")), Some(&MovePhase::Refused));
    assert_eq!(
        s.receipt(&o("op1")).unwrap().state,
        ReceiptState::Refused("reservation")
    );
    // The incumbent never stopped: same routes, the phone is no candidate.
    assert_eq!(edges(&s), before);
    assert_eq!(
        s.attachment(&c("phone")).unwrap().state,
        AttachmentState::Active
    );
    assert!(!s.in_move(&c("laptop")) && !s.in_move(&c("phone")));
    // Released now, not at the preparation deadline: a new move admits.
    assert!(matches!(
        s.admit(durable_replace("op2")).unwrap(),
        AdmitOutcome::Accepted(_)
    ));

    // A contradictory late commit and a duplicate refusal change nothing,
    // and the preparation timer finds nothing to expire.
    assert!(s.reserved(&o("op1")).is_empty());
    assert!(s.reserve_refused(&o("op1")).is_empty());
    assert!(s
        .expire(&o("op1"), TimerKind::Preparation, 1_000)
        .is_empty());
    assert_eq!(s.phase(&o("op1")), Some(&MovePhase::Refused));
    // A replay of the same original reads the refusal.
    assert!(matches!(
        s.admit(durable_replace("op1")).unwrap(),
        AdmitOutcome::Replay(Receipt {
            state: ReceiptState::Refused("reservation"),
            ..
        })
    ));
}

/// The same row from `cancellingReservation`: the move was cancelled while
/// reserving; the refusal ends the wait for a late reservation.
#[test]
fn a_refusal_after_cancelling_a_reservation_ends_the_wait() {
    let mut s = two_party();
    s.admit(durable_replace("op1")).unwrap();
    let cancelled = s.cancel(&o("op1")).unwrap();
    assert!(matches!(cancelled[..], [Effect::Settle { .. }]));
    assert!(s.reserve_refused(&o("op1")).is_empty());
    assert_eq!(s.phase(&o("op1")), Some(&MovePhase::Cancelled));
    assert_eq!(s.receipt(&o("op1")).unwrap().state, ReceiptState::Cancelled);
    // The store answered: a later commit is contradictory and releases
    // nothing twice.
    assert!(s.reserved(&o("op1")).is_empty());
}

/// Without a refusal the late reservation is still released
/// (ORCH-REPLACE/late-reservation), so that row is unchanged.
#[test]
fn a_late_reservation_after_a_cancel_is_still_released() {
    let mut s = two_party();
    s.admit(durable_replace("op1")).unwrap();
    s.cancel(&o("op1")).unwrap();
    assert!(matches!(
        s.reserved(&o("op1"))[..],
        [Effect::ReleaseReservation { .. }]
    ));
    assert!(s.reserved(&o("op1")).is_empty(), "answered once");
}

/// `correlated`/`noSubmission`: once the reservation committed and
/// preparation started, a refusal is not this row and changes nothing.
#[test]
fn a_refusal_after_the_reservation_committed_changes_nothing() {
    let mut s = two_party();
    s.admit(durable_replace("op1")).unwrap();
    assert!(matches!(
        s.reserved(&o("op1"))[..],
        [Effect::Prepare { .. }]
    ));
    assert!(s.reserve_refused(&o("op1")).is_empty());
    assert_eq!(s.phase(&o("op1")), Some(&MovePhase::Preparing));
    assert!(s.in_move(&c("phone")));
    // An ephemeral move has no reservation to refuse.
    let mut e = two_party();
    e.admit(replace("op9", None)).unwrap();
    assert!(e.reserve_refused(&o("op9")).is_empty());
    assert_eq!(e.phase(&o("op9")), Some(&MovePhase::Preparing));
}

#[test]
fn only_an_earlier_head_wakes_the_host_and_the_next_deadline_is_retained() {
    let rt = Runtime::new(1, 64);
    let schedule = |id: &str, deadline: u64| {
        let slot = rt
            .open(SessionKey {
                tenant: TenantId::new("tenant").unwrap(),
                session: SessionId::new(id).unwrap(),
            })
            .unwrap();
        let ((), wake) = rt
            .turn_with_deadline(slot, 0, |s| {
                *s = two_party();
                let mut request = replace(id, None);
                request.deadline = deadline;
                assert!(matches!(s.admit(request), Ok(AdmitOutcome::Accepted(_))));
            })
            .unwrap();
        (slot, wake)
    };
    let (first, wake) = schedule("first", 50);
    assert!(wake);
    assert!(!schedule("later", 80).1);
    let (urgent, wake) = schedule("urgent", 10);
    assert!(wake);
    let (stale, wake) = schedule("stale", 10);
    assert!(!wake);
    rt.close(stale).unwrap();
    let (reused, wake) = schedule("reused", 100);
    assert!(!wake);
    let mut fired = Vec::new();
    assert_eq!(rt.fire_shard_due(0, 9, &mut fired), Ok(Some(10)));
    assert!(fired.is_empty());
    assert_eq!(rt.fire_shard_due(0, 10, &mut fired), Ok(Some(50)));
    assert_eq!(fired.len(), 1);
    assert_eq!(fired[0].0, urgent);
    fired.clear();
    assert_eq!(rt.fire_shard_due(0, 50, &mut fired), Ok(Some(80)));
    assert_eq!(fired[0].0, first);
    fired.clear();
    assert_eq!(rt.fire_shard_due(0, 100, &mut fired), Ok(None));
    assert_eq!(fired.len(), 2);
    assert_eq!(fired[1].0, reused);
    assert_eq!(rt.stats().deadlines_fired, 4);
    assert_eq!(
        rt.fire_shard_due(1, 100, &mut fired),
        Err(RuntimeError::Stale)
    );
}

#[test]
fn cancellation_and_close_remove_the_last_deadline_and_disarm_the_sleeper() {
    for close in [false, true] {
        let rt = Runtime::new(1, 4);
        for i in 0..128 {
            let slot = rt
                .open(SessionKey {
                    tenant: TenantId::new("tenant").unwrap(),
                    session: SessionId::new("session").unwrap(),
                })
                .unwrap();
            let (_, changed) = rt
                .turn_with_deadline(slot, i, |s| {
                    *s = two_party();
                    let mut request = replace("move", None);
                    request.deadline = 3_600_000 + i;
                    assert!(matches!(s.admit(request), Ok(AdmitOutcome::Accepted(_))));
                })
                .unwrap();
            assert!(changed);
            if close {
                assert!(rt.close_with_deadline(slot).unwrap().1);
            } else {
                assert!(
                    rt.turn_with_deadline(slot, i, |s| s.cancel(&o("move")).unwrap())
                        .unwrap()
                        .1
                );
                assert!(!rt.close_with_deadline(slot).unwrap().1);
            }
            assert_eq!(rt.fire_shard_due(0, i, &mut Vec::new()), Ok(None));
        }
        assert!(rt.fire_due(u64::MAX).unwrap().is_empty());
        assert_eq!(rt.stats().deadlines_fired, 0);
    }
}

#[test]
fn a_definite_no_cut_restores_the_original_timer_even_if_it_elapsed_while_pending() {
    let rt = Runtime::new(1, 4);
    let slot = rt
        .open(SessionKey {
            tenant: TenantId::new("tenant").unwrap(),
            session: SessionId::new("call").unwrap(),
        })
        .unwrap();
    let id = o("move");
    rt.turn(slot, 0, |s| {
        *s = two_party();
        prepared(s, replace("move", Some(5)));
    })
    .unwrap();
    let (plan, changed) = rt
        .turn_with_deadline(slot, 1, |s| s.begin_cut(&id, 1).unwrap())
        .unwrap();
    assert!(changed);
    assert_eq!(rt.fire_shard_due(0, 1_001, &mut Vec::new()), Ok(None));
    assert!(
        rt.turn_with_deadline(slot, 1_002, |s| s
            .complete_cut(&plan.attempt, CutOutcome::Unpublished, 1_002)
            .unwrap())
            .unwrap()
            .1
    );
    let mut fired = Vec::new();
    assert_eq!(rt.fire_shard_due(0, 1_002, &mut fired), Ok(None));
    assert_eq!(fired.len(), 1);
    assert_eq!(
        rt.read(slot, |s| s.phase(&id).cloned()).unwrap(),
        Some(MovePhase::Expired)
    );
}

#[test]
fn an_issued_cut_holds_only_an_existing_appearance_until_settlement_or_expiry() {
    for (observed, outcome, time) in [
        (true, CutOutcome::Published, 50),
        (true, CutOutcome::Unpublished, 51),
        (true, CutOutcome::Uncertain, 1000),
        (false, CutOutcome::Published, 50),
    ] {
        let mut s = two_party();
        let old = c("laptop");
        let participant = p("alice");
        if observed {
            let g = s.attachment(&old).unwrap().generation;
            assert!(s.public_flow(&old, &participant, 1, g).unwrap());
        }
        prepared(&mut s, replace("public", None));
        let plan = s.begin_cut(&o("public"), 10).unwrap();
        s.detach(&old);
        assert_eq!(s.public_devices(&participant), 0);
        assert_eq!(s.has_public_appearance(&participant), observed);
        let mut stale = plan.attempt.clone();
        stale.sequence += 1;
        assert_eq!(
            s.complete_cut(&stale, CutOutcome::Unpublished, 1010),
            Err(MoveError::StaleAttempt)
        );
        assert_eq!(s.has_public_appearance(&participant), observed);
        s.complete_cut(&plan.attempt, outcome, time).unwrap();
        let follows = observed && outcome == CutOutcome::Published;
        assert_eq!(s.has_public_appearance(&participant), follows);
        assert_eq!(s.public_devices(&participant), usize::from(follows));
        assert_eq!(s.public_participants(), usize::from(follows));
    }
}
