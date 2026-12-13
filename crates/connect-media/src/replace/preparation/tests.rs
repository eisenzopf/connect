use super::*;

const OP: &str = "op-1";

/// Feeds a snapshot read's result, as [`Preparation::read`] does after the
/// continuation check.
fn rd(p: &mut Preparation, purpose: ReadFor, result: ReadResult) -> Vec<Action> {
    p.step(Input::Read(purpose, result))
}

fn revisions(pairs: &[(&str, u64, u64)]) -> Revisions {
    Revisions {
        by_connection: pairs
            .iter()
            .map(|(id, b, a)| (id.to_string(), (*b, *a)))
            .collect(),
    }
}

fn lease() -> Lease {
    Lease {
        kind: crate::replace::LeaseKind::Preparation,
        original: OP.into(),
        generation: 1,
    }
}

fn readers(purpose: ReadFor) -> Action {
    Action::Read {
        purpose,
        custody: Custody::Readers,
    }
}

const MUTED: Plan = Plan { muted_only: true };
const FULL: Plan = Plan { muted_only: false };

/// Drives the attach phase to its applied capture and returns the machine
/// waiting on the activation plan.
fn attached() -> Preparation {
    let mut p = Preparation::new(OP);
    assert_eq!(p.start(), vec![readers(ReadFor::Attach)]);
    assert_eq!(
        rd(&mut p, ReadFor::Attach, Ok(())),
        vec![begin(OP, Phase::Attach)]
    );
    assert_eq!(
        p.on(Report::Begun {
            phase: Phase::Attach,
            expected: 7
        }),
        vec![readers(ReadFor::Attach)]
    );
    assert_eq!(
        rd(&mut p, ReadFor::Attach, Ok(())),
        vec![Action::CoreAttach]
    );
    assert_eq!(
        p.on(Report::CoreAttached(Ok(()))),
        vec![record(OP, Phase::Attach, true), Action::PlanActivation]
    );
    p
}

/// Drives a muted activation up to the Core call.
fn muted_core() -> Preparation {
    let mut p = attached();
    assert_eq!(
        p.on(Report::Planned(Ok(MUTED))),
        vec![readers(ReadFor::Activate)]
    );
    assert_eq!(
        rd(&mut p, ReadFor::Activate, Ok(())),
        vec![Action::Live(MediaEffect::CandidateActivationBegun {
            original: OP.into()
        })]
    );
    assert_eq!(
        p.on(Report::Begun {
            phase: Phase::Activate,
            expected: 8
        }),
        vec![Action::CoreActivate]
    );
    p
}

fn prepared() -> Preparation {
    let mut p = muted_core();
    let acts = p.on(Report::CoreActivated(Ok(revisions(&[("c1", 1, 2)]))));
    assert_eq!(acts.last(), Some(&Action::PrepareEndpoint));
    assert_eq!(
        p.on(Report::Prerolled(Ok(lease()))),
        vec![
            Action::Live(MediaEffect::PreparationSnapshotRegistered { lease: lease() }),
            Action::StartEndpoint
        ]
    );
    assert_eq!(p.on(Report::Prepared(Ok(()))), vec![Action::AwaitDuplex]);
    p
}

#[test]
fn the_attach_records_its_applied_capture_before_planning() {
    let p = attached();
    assert!(!p.finished());
}

#[test]
fn an_admission_refused_after_the_begin_keeps_only_an_uncertain_capture() {
    let mut p = Preparation::new(OP);
    rd(&mut p, ReadFor::Attach, Ok(()));
    p.on(Report::Begun {
        phase: Phase::Attach,
        expected: 3,
    });
    assert_eq!(
        rd(&mut p, ReadFor::Attach, Err(LiveRefusal::Stale)),
        vec![
            record(OP, Phase::Attach, false),
            Action::Fail(LiveRefusal::Stale)
        ]
    );
    assert!(p.finished());
}

#[test]
fn an_admission_refused_before_the_begin_records_nothing() {
    let mut p = Preparation::new(OP);
    assert_eq!(
        rd(&mut p, ReadFor::Attach, Err(LiveRefusal::Forbidden)),
        vec![Action::Fail(LiveRefusal::Forbidden)]
    );
    let mut p = Preparation::new(OP);
    rd(&mut p, ReadFor::Attach, Ok(()));
    assert_eq!(
        p.on(Report::BeginRefused(Phase::Attach)),
        vec![Action::Fail(LiveRefusal::Forbidden)]
    );
}

#[test]
fn a_refused_core_attach_is_recorded_uncertain() {
    let mut p = Preparation::new(OP);
    rd(&mut p, ReadFor::Attach, Ok(()));
    p.on(Report::Begun {
        phase: Phase::Attach,
        expected: 3,
    });
    rd(&mut p, ReadFor::Attach, Ok(()));
    assert_eq!(
        p.on(Report::CoreAttached(Err(ControlError::MetadataBusy))),
        vec![
            record(OP, Phase::Attach, false),
            Action::Fail(LiveRefusal::Forbidden)
        ]
    );
}

#[test]
fn a_full_plan_reads_with_write_custody_and_keeps_only_after_revisions() {
    let mut p = attached();
    assert_eq!(
        p.on(Report::Planned(Ok(FULL))),
        vec![Action::Read {
            purpose: ReadFor::Activate,
            custody: Custody::Write
        }]
    );
    assert_eq!(
        rd(&mut p, ReadFor::Activate, Ok(())),
        vec![begin(OP, Phase::Activate)]
    );
    p.on(Report::Begun {
        phase: Phase::Activate,
        expected: 9,
    });
    let after: BTreeMap<_, _> = [("a".to_string(), 5), ("b".to_string(), 12)].into();
    assert_eq!(
        p.on(Report::CoreActivated(Ok(revisions(&[
            ("a", 4, 5),
            ("b", 11, 12)
        ])))),
        vec![record(OP, Phase::Activate, true), Action::PrepareEndpoint]
    );
    assert_eq!(
        p.activation(),
        Some(&Capture::Applied {
            expected: 9,
            audience: Some(Audience::After(after))
        })
    );
}

#[test]
fn a_muted_plan_uses_the_candidate_begin_and_keeps_both_revisions() {
    let mut p = muted_core();
    let both = revisions(&[("c1", 1, 2)]).by_connection;
    assert_eq!(
        p.on(Report::CoreActivated(Ok(revisions(&[("c1", 1, 2)])))),
        vec![record(OP, Phase::Activate, true), Action::PrepareEndpoint]
    );
    assert_eq!(
        p.activation(),
        Some(&Capture::Applied {
            expected: 8,
            audience: Some(Audience::CandidateOnly(both))
        })
    );
}

#[test]
fn a_busy_muted_activation_retries_under_the_same_attempt() {
    let mut p = muted_core();
    assert_eq!(
        p.on(Report::CoreActivated(Err(ControlError::MetadataBusy))),
        vec![Action::RetryActivationAfter { millis: 20 }]
    );
    assert_eq!(
        p.on(Report::Planned(Ok(MUTED))),
        vec![readers(ReadFor::Activate)]
    );
    // No second begin: the retry runs straight to Core.
    assert_eq!(
        rd(&mut p, ReadFor::Activate, Ok(())),
        vec![Action::CoreActivate]
    );
    // And the capture still names the first begin's generation.
    let acts = p.on(Report::CoreActivated(Ok(revisions(&[("c1", 2, 3)]))));
    assert_eq!(acts[0], record(OP, Phase::Activate, true));
    assert_eq!(
        p.activation(),
        Some(&Capture::Applied {
            expected: 8,
            audience: Some(Audience::CandidateOnly(
                revisions(&[("c1", 2, 3)]).by_connection
            ))
        })
    );
}

#[test]
fn a_busy_full_activation_is_not_retried() {
    let mut p = attached();
    p.on(Report::Planned(Ok(FULL)));
    rd(&mut p, ReadFor::Activate, Ok(()));
    p.on(Report::Begun {
        phase: Phase::Activate,
        expected: 9,
    });
    assert_eq!(
        p.on(Report::CoreActivated(Err(ControlError::MetadataBusy))),
        vec![
            record(OP, Phase::Activate, false),
            Action::Fail(LiveRefusal::Forbidden)
        ]
    );
}

#[test]
fn a_retry_that_plans_a_full_activation_stops_uncertain() {
    let mut p = muted_core();
    p.on(Report::CoreActivated(Err(ControlError::MetadataBusy)));
    assert_eq!(
        p.on(Report::Planned(Ok(FULL))),
        vec![
            record(OP, Phase::Activate, false),
            Action::Fail(LiveRefusal::Forbidden)
        ]
    );
}

#[test]
fn a_retry_that_runs_out_of_time_is_busy() {
    for after_plan in [false, true] {
        let mut p = muted_core();
        p.on(Report::CoreActivated(Err(ControlError::MetadataBusy)));
        if after_plan {
            p.on(Report::Planned(Ok(MUTED)));
        }
        assert_eq!(
            p.on(Report::RetryDeadline),
            vec![
                record(OP, Phase::Activate, false),
                Action::Fail(LiveRefusal::Busy)
            ]
        );
    }
}

#[test]
fn a_refused_retry_read_is_recorded_uncertain() {
    let mut p = muted_core();
    p.on(Report::CoreActivated(Err(ControlError::MetadataBusy)));
    p.on(Report::Planned(Ok(MUTED)));
    assert_eq!(
        rd(&mut p, ReadFor::Activate, Err(LiveRefusal::Stale)),
        vec![
            record(OP, Phase::Activate, false),
            Action::Fail(LiveRefusal::Stale)
        ]
    );
}

#[test]
fn unreadable_revisions_are_recorded_uncertain() {
    let mut p = muted_core();
    assert_eq!(
        p.on(Report::RevisionsUnreadable),
        vec![
            record(OP, Phase::Activate, false),
            Action::Fail(LiveRefusal::Forbidden)
        ]
    );
}

#[test]
fn the_duplex_wait_probes_only_when_no_real_audio_arrives() {
    let tick = |duplex_io, decoder_observed, remote_audio_delivered| {
        duplex_tick(DuplexInputs {
            duplex_io,
            decoder_observed,
            remote_audio_delivered,
        })
    };
    assert_eq!(tick(false, false, false), Tick::Silence);
    assert_eq!(tick(true, false, false), Tick::Silence);
    assert_eq!(tick(false, true, false), Tick::Silence);
    assert_eq!(tick(false, false, true), Tick::Wait);
    assert_eq!(tick(true, false, true), Tick::Wait);
    assert_eq!(tick(true, true, false), Tick::Observe);
    assert_eq!(tick(true, true, true), Tick::Observe);
}

#[test]
fn observation_busy_or_pending_returns_to_the_wait() {
    for result in [Err(ControlError::MetadataBusy), Ok(Confirmation::Pending)] {
        let mut p = prepared();
        assert_eq!(p.observe_now(), Some(readers(ReadFor::Signal)));
        assert_eq!(
            rd(&mut p, ReadFor::Signal, Ok(())),
            vec![Action::CoreObserve]
        );
        assert_eq!(p.observe_now(), None);
        assert_eq!(p.on(Report::Observed(result)), vec![Action::AwaitDuplex]);
        assert!(!p.finished());
    }
}

#[test]
fn a_refused_observation_fails_without_a_record() {
    let mut p = prepared();
    rd(&mut p, ReadFor::Signal, Ok(()));
    assert_eq!(
        p.on(Report::Observed(Err(ControlError::Refused("gone")))),
        vec![Action::Fail(LiveRefusal::Forbidden)]
    );
}

#[test]
fn a_confirmed_endpoint_records_readiness_then_proceeds() {
    let mut p = prepared();
    rd(&mut p, ReadFor::Signal, Ok(()));
    assert_eq!(
        p.on(Report::Observed(Ok(Confirmation::NotRequired))),
        vec![readers(ReadFor::Signal)]
    );
    assert_eq!(
        rd(&mut p, ReadFor::Signal, Ok(())),
        vec![begin(OP, Phase::Readiness)]
    );
    assert_eq!(
        p.on(Report::Begun {
            phase: Phase::Readiness,
            expected: 11
        }),
        vec![record(OP, Phase::Readiness, true), Action::Proceed]
    );
    assert!(p.finished());
}

#[test]
fn a_failed_endpoint_preparation_stops_without_a_record() {
    let mut p = muted_core();
    p.on(Report::CoreActivated(Ok(Revisions::default())));
    assert_eq!(
        p.on(Report::Prerolled(Err(LiveRefusal::Stale))),
        vec![Action::Fail(LiveRefusal::Stale)]
    );
    let mut p = muted_core();
    p.on(Report::CoreActivated(Ok(Revisions::default())));
    p.on(Report::Prerolled(Ok(lease())));
    assert_eq!(
        p.on(Report::Prepared(Err(LiveRefusal::Stale))),
        vec![Action::Fail(LiveRefusal::Stale)]
    );
}

#[test]
fn a_report_out_of_order_fails_forbidden_and_invents_no_capture() {
    use Input::Report as R;
    let cases: Vec<(Preparation, Input)> = vec![
        (Preparation::new(OP), R(Report::CoreAttached(Ok(())))),
        (
            attached(),
            R(Report::Begun {
                phase: Phase::Attach,
                expected: 1,
            }),
        ),
        (muted_core(), Input::Read(ReadFor::Signal, Ok(()))),
        (
            prepared(),
            R(Report::Observed(Ok(Confirmation::NotRequired))),
        ),
        (Preparation::new(OP), Input::Read(ReadFor::Activate, Ok(()))),
    ];
    for (mut p, input) in cases {
        assert_eq!(p.step(input), vec![Action::Fail(LiveRefusal::Forbidden)]);
        assert!(p.finished());
        // Nothing more is accepted once failed.
        assert_eq!(
            rd(&mut p, ReadFor::Attach, Ok(())),
            vec![Action::Fail(LiveRefusal::Forbidden)]
        );
    }
}

/// What a replace may write to connect-durable. Preparation owns none of
/// these; they belong to accept, the physical cut and finish.
#[derive(Debug)]
#[allow(dead_code)]
enum DurableWrite {
    Accept,
    CutBegin,
    Finish,
}

/// Stands in for connect-durable: panics on any write other than accept,
/// cut-begin or finish.
#[derive(Default)]
struct FakeDurable {
    writes: Vec<DurableWrite>,
}

impl FakeDurable {
    fn write(&mut self, action: &Action) {
        // No preparation action maps to Accept, CutBegin or Finish.
        panic!("preparation sent {action:?} to the durable lane");
    }
}

/// Routes actions the way the adapter does, by lane.
fn route(durable: &mut FakeDurable, actions: &[Action]) {
    for action in actions {
        match action.lane() {
            Lane::Durable => durable.write(action),
            Lane::Owner | Lane::Media | Lane::Adapter => {}
        }
    }
}

fn every_input() -> Vec<Input> {
    let mut inputs = Vec::new();
    for purpose in [ReadFor::Attach, ReadFor::Activate, ReadFor::Signal] {
        inputs.push(Input::Read(purpose, Ok(())));
        inputs.push(Input::Read(purpose, Err(LiveRefusal::Stale)));
    }
    for phase in [Phase::Attach, Phase::Activate, Phase::Readiness] {
        inputs.push(Input::Report(Report::Begun { phase, expected: 5 }));
        inputs.push(Input::Report(Report::BeginRefused(phase)));
    }
    inputs.extend(
        [
            Report::Planned(Ok(MUTED)),
            Report::Planned(Ok(FULL)),
            Report::Planned(Err(LiveRefusal::Forbidden)),
            Report::CoreAttached(Ok(())),
            Report::CoreAttached(Err(ControlError::MetadataBusy)),
            Report::CoreActivated(Ok(revisions(&[("c1", 1, 2)]))),
            Report::CoreActivated(Err(ControlError::MetadataBusy)),
            Report::CoreActivated(Err(ControlError::Refused("x"))),
            Report::RevisionsUnreadable,
            Report::RetryDeadline,
            Report::Prerolled(Ok(lease())),
            Report::Prerolled(Err(LiveRefusal::Stale)),
            Report::Prepared(Ok(())),
            Report::Prepared(Err(LiveRefusal::Stale)),
            Report::Observed(Ok(Confirmation::NotRequired)),
            Report::Observed(Ok(Confirmation::Pending)),
            Report::Observed(Err(ControlError::MetadataBusy)),
            Report::Observed(Err(ControlError::Refused("x"))),
        ]
        .map(Input::Report),
    );
    inputs
}

#[test]
fn no_preparation_step_reaches_the_durable_sink() {
    // Breadth-first over every report sequence that keeps the preparation
    // alive, deep enough to reach Proceed through a retry and a pending
    // observation. Every action on every path is routed by lane.
    let inputs = every_input();
    let mut durable = FakeDurable::default();
    let mut frontier = vec![Preparation::new(OP)];
    route(&mut durable, &frontier[0].start());
    let (mut proceeded, mut steps) = (false, 0usize);
    for _depth in 0..20 {
        let mut next = Vec::new();
        for state in &frontier {
            if let Some(action) = state.observe_now() {
                route(&mut durable, &[action]);
            }
            for input in &inputs {
                let mut p = state.clone();
                let actions = p.step(input.clone());
                steps += 1;
                route(&mut durable, &actions);
                proceeded |= actions.contains(&Action::Proceed);
                // Keep only the live, on-script branches (others fail at
                // once and are covered above); cap the frontier.
                if !p.finished() && !actions.iter().any(|a| matches!(a, Action::Fail(_))) {
                    next.push(p);
                }
            }
        }
        next.dedup_by(|a, b| format!("{a:?}") == format!("{b:?}"));
        next.truncate(64);
        frontier = next;
    }
    assert!(proceeded, "the walk never reached Proceed");
    assert!(steps > 1000, "only {steps} steps");
    assert!(durable.writes.is_empty());
}

#[test]
fn a_read_must_be_the_one_the_stage_waits_for() {
    let live = ReplaceLive::default();
    let mut p = Preparation::new(OP);
    assert_eq!(
        p.read(ReadFor::Activate, &live, 0),
        vec![Action::Fail(LiveRefusal::Forbidden)]
    );
}

#[test]
fn a_read_without_the_scene_of_its_custody_refuses_missing() {
    let live = ReplaceLive::default();
    let mut p = Preparation::new(OP);
    assert_eq!(
        p.read(ReadFor::Attach, &live, 0),
        vec![Action::Fail(LiveRefusal::Missing("scene.plain"))]
    );
    // A full plan's activation read needs the write-custody scene.
    let mut p = attached();
    p.on(Report::Planned(Ok(FULL)));
    assert_eq!(
        p.read(ReadFor::Activate, &live, 0),
        vec![Action::Fail(LiveRefusal::Missing("scene.write"))]
    );
}

#[test]
fn an_expired_continuation_or_a_revoked_lease_is_stale() {
    assert_eq!(admit(100, true, 99), Ok(()));
    assert_eq!(admit(100, true, 100), Err(LiveRefusal::Stale));
    assert_eq!(admit(100, false, 99), Err(LiveRefusal::Stale));
}

#[test]
fn the_preparation_lease_is_kept_for_later_reads() {
    let p = prepared();
    assert_eq!(p.lease(), Some(&lease()));
    assert_eq!(Preparation::new(OP).lease(), None);
}

// ---- reads over a real owner snapshot -------------------------------------

mod snapshot {
    use super::*;
    use crate::replace::live::{
        ConnectionProjection, NativeMedia, Preparation as Prepared, ReplaceContext, Scene,
        SceneReads, SessionProjection, SourceMedia, TargetMedia,
    };
    use crate::replace::{LeaseKind, LiveGenerations};
    use connect_protocol::provisioning::EndpointTransport;
    use serde_json::json;
    use std::sync::Arc;

    fn session() -> SessionProjection {
        SessionProjection {
            session: serde_json::from_value(json!({
                "id": "s1", "conversation_id": "c1", "state": "active", "media": ["audio"],
                "intent": null, "capabilities_offer": null, "codec_preferences": [],
                "is_main": true, "revision": 1, "topology_revision": 1,
                "created_at": 0, "updated_at": 0, "ended_reason": null
            }))
            .expect("session view"),
            actor: serde_json::from_value(json!({
                "participant_id": "p1", "conversation_id": "c1", "identity_id": "i1",
                "kind": "human", "role": "member", "membership_epoch": 1, "active": true,
                "removal_reason": null
            }))
            .expect("member view"),
            conversation_revision: 1,
            present: true,
        }
    }

    fn connection(id: &str) -> ConnectionProjection {
        ConnectionProjection {
            session: session(),
            connection: serde_json::from_value(json!({
                "connection_id": id, "conversation_id": "c1", "session_id": "s1",
                "participant_id": "p1", "membership_epoch": 1, "endpoint_id": "e1",
                "generation": 1, "revision": 1, "state": "active"
            }))
            .expect("prepared connection"),
            runtime_connection_id: format!("rt-{id}"),
            device_id: "d1".into(),
            endpoint_address: "addr".into(),
            endpoint_transport: EndpointTransport::Quic,
            endpoint_capabilities: vec![],
            accepted_capabilities: json!({}),
            presence_role: "member".into(),
            offer: json!({}),
            private_consultation: None,
            handoff_preparation: false,
            publication_suspended: false,
        }
    }

    fn native(id: &str) -> NativeMedia {
        NativeMedia {
            target: connection(id),
            source: None,
            snapshot_stamp: None,
            packet_epoch: None,
            permits_subscriptions: true,
            expires_at: 1_000,
        }
    }

    fn context() -> ReplaceContext {
        ReplaceContext {
            operation_record_id: "r1".into(),
            conversation_id: "c1".into(),
            session_id: "s1".into(),
            participant_id: "p1".into(),
            identity_id: "i1".into(),
            membership_epoch: 1,
            role: "member".into(),
            source_connection_id: "laptop".into(),
            source_runtime_connection_id: "rt-laptop".into(),
            source_generation: 1,
            retained_connection_id: "laptop".into(),
            retained_runtime_connection_id: "rt-laptop".into(),
            retained_generation: 1,
            candidate_connection_id: Some("phone".into()),
            target_endpoint_id: "e1".into(),
            target_endpoint_revision: 1,
            target_device_id: "d1".into(),
            target_device_kind: "phone".into(),
            target_device_platform: "ios".into(),
            target_transport: EndpointTransport::Quic,
            target_address: "addr".into(),
            target_capabilities: vec![],
            target_secret_ref: None,
            target_route_owner_id: "o1".into(),
        }
    }

    fn scene(expires_at: i64) -> Arc<Scene> {
        let prepared = Arc::new(Prepared {
            context: context(),
            caller: session(),
            source: SourceMedia::Native(Box::new(native("laptop"))),
            source_session: session(),
            accepted_capabilities: json!({}),
            retained: native("laptop"),
            expires_at,
        });
        Arc::new(Scene {
            media: Arc::new(TargetMedia {
                source: prepared,
                target: connection("phone"),
                expires_at,
            }),
            existing: Default::default(),
            current_sources: Default::default(),
            receive: Default::default(),
            supports_native_quic_established_cut: true,
            expires_at,
        })
    }

    fn live(owner: &LiveGenerations, expires_at: i64) -> ReplaceLive {
        let scene = scene(expires_at);
        ReplaceLive {
            original: OP.into(),
            leases: owner.snapshot(),
            scene: SceneReads {
                plain: Some(scene.clone()),
                write: Some(scene.clone()),
                commit: Some(scene),
            },
            ..ReplaceLive::default()
        }
    }

    #[test]
    fn a_whole_preparation_runs_over_owner_snapshots() {
        let mut owner = LiveGenerations::default();
        let mut p = Preparation::new(OP);
        assert_eq!(
            p.read(ReadFor::Attach, &live(&owner, 1_000), 10),
            vec![begin(OP, Phase::Attach)]
        );
        p.on(Report::Begun {
            phase: Phase::Attach,
            expected: 1,
        });
        p.read(ReadFor::Attach, &live(&owner, 1_000), 10);
        p.on(Report::CoreAttached(Ok(())));
        p.on(Report::Planned(Ok(FULL)));
        p.read(ReadFor::Activate, &live(&owner, 1_000), 10);
        p.on(Report::Begun {
            phase: Phase::Activate,
            expected: 2,
        });
        p.on(Report::CoreActivated(Ok(Revisions::default())));
        let lease = owner.issue(LeaseKind::Preparation, OP);
        p.on(Report::Prerolled(Ok(lease)));
        p.on(Report::Prepared(Ok(())));
        assert_eq!(
            p.read(ReadFor::Signal, &live(&owner, 1_000), 10),
            vec![Action::CoreObserve]
        );
        p.on(Report::Observed(Ok(Confirmation::NotRequired)));
        assert_eq!(
            p.read(ReadFor::Signal, &live(&owner, 1_000), 10),
            vec![begin(OP, Phase::Readiness)]
        );
    }

    #[test]
    fn an_expired_continuation_refuses_stale() {
        let owner = LiveGenerations::default();
        let mut p = Preparation::new(OP);
        assert_eq!(
            p.read(ReadFor::Attach, &live(&owner, 10), 10),
            vec![Action::Fail(LiveRefusal::Stale)]
        );
    }

    #[test]
    fn a_read_after_the_owner_revoked_the_preparation_lease_refuses_stale() {
        let mut owner = LiveGenerations::default();
        let mut p = prepared_with(owner.issue(LeaseKind::Preparation, OP));
        owner.revoke(LeaseKind::Preparation, OP);
        assert_eq!(
            p.read(ReadFor::Signal, &live(&owner, 1_000), 10),
            vec![Action::Fail(LiveRefusal::Stale)]
        );
    }

    fn prepared_with(lease: Lease) -> Preparation {
        let mut p = muted_core();
        p.on(Report::CoreActivated(Ok(Revisions::default())));
        p.on(Report::Prerolled(Ok(lease)));
        p.on(Report::Prepared(Ok(())));
        p
    }
}
