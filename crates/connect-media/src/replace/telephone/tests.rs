#![allow(clippy::unwrap_used)]
use super::*;
use crate::replace::effect::Begun;
use crate::replace::lease::LeaseKind;
use crate::replace::live::{
    ConnectionProjection, NativeMedia, RouteActor, SessionProjection, SourceMedia,
    TelephoneReplacement,
};
use connect_protocol::connection_control::PreparedConnection;
use connect_protocol::membership::MemberView;
use connect_protocol::provisioning::IdentityKind;
use connect_protocol::session_control::SessionView;
use std::sync::Arc;

const NOW: i64 = 1_000;
const DEST: &str = "sip:15551230000@pbx.example";

fn route() -> LiveRoute {
    LiveRoute {
        route_ref: "route-a".into(),
        credential_scopes: vec!["sip_dial".into()],
        target_secret_ref: Some("route-a".into()),
        credential_id: "cred-sip".into(),
        identity_id: "route-owner".into(),
        recipients: BTreeSet::from(["alice".to_owned(), "bob".to_owned()]),
        expires_at: NOW + 60,
        sip_authority: "pbx.example".into(),
    }
}

/// The route as the owner's credential binding fills it.
fn account() -> LiveRoute {
    route()
}

fn context() -> ReplaceContext {
    ReplaceContext {
        operation_record_id: "rec-1".into(),
        conversation_id: "conv".into(),
        session_id: "sess".into(),
        participant_id: "p-alice".into(),
        identity_id: "alice".into(),
        membership_epoch: 7,
        role: "speaker".into(),
        source_connection_id: "src".into(),
        source_runtime_connection_id: "src-rt".into(),
        source_generation: 1,
        retained_connection_id: "ret".into(),
        retained_runtime_connection_id: "ret-rt".into(),
        retained_generation: 1,
        candidate_connection_id: Some("phone".into()),
        target_endpoint_id: "ep-1".into(),
        target_endpoint_revision: 1,
        target_device_id: "dev-1".into(),
        target_device_kind: "phone".into(),
        target_device_platform: "pstn".into(),
        target_transport: EndpointTransport::Telephone,
        target_address: "15551230000".into(),
        target_capabilities: vec![],
        target_secret_ref: Some("route-a".into()),
        target_route_owner_id: "route-owner".into(),
    }
}

fn member_view(identity: &str, epoch: u64) -> MemberView {
    MemberView {
        participant_id: format!("p-{identity}"),
        conversation_id: "conv".into(),
        identity_id: identity.into(),
        kind: IdentityKind::Human,
        role: "speaker".into(),
        membership_epoch: epoch,
        active: true,
        removal_reason: None,
    }
}

fn projection(identity: &str) -> SessionProjection {
    SessionProjection {
        session: SessionView {
            id: "sess".into(),
            conversation_id: "conv".into(),
            state: "active".into(),
            media: vec!["audio".into()],
            intent: None,
            capabilities_offer: None,
            codec_preferences: vec![],
            is_main: true,
            revision: 1,
            topology_revision: 1,
            created_at: 0,
            updated_at: 0,
            ended_reason: None,
        },
        actor: member_view(identity, 7),
        conversation_revision: 1,
        present: true,
    }
}

fn native(identity: &str) -> NativeMedia {
    NativeMedia {
        target: ConnectionProjection {
            session: projection(identity),
            connection: PreparedConnection {
                connection_id: format!("conn-{identity}"),
                conversation_id: "conv".into(),
                session_id: "sess".into(),
                participant_id: format!("p-{identity}"),
                membership_epoch: 7,
                endpoint_id: "ep".into(),
                generation: 1,
                revision: 1,
                state: "active".into(),
            },
            runtime_connection_id: "rt".into(),
            device_id: "dev".into(),
            endpoint_address: "addr".into(),
            endpoint_transport: EndpointTransport::Quic,
            endpoint_capabilities: vec![],
            accepted_capabilities: serde_json::Value::Null,
            presence_role: "speaker".into(),
            offer: serde_json::Value::Null,
            private_consultation: None,
            handoff_preparation: false,
            publication_suspended: false,
        },
        source: None,
        snapshot_stamp: None,
        packet_epoch: None,
        permits_subscriptions: true,
        expires_at: NOW + 60,
    }
}

/// A preparation whose retained recipient is `bob`.
fn preparation(context: ReplaceContext) -> Arc<Preparation> {
    Arc::new(Preparation {
        context,
        caller: projection("alice"),
        source: SourceMedia::Native(Box::new(native("alice"))),
        source_session: projection("alice"),
        accepted_capabilities: serde_json::Value::Null,
        retained: native("bob"),
        expires_at: NOW + 60,
    })
}

fn replacement(source: Arc<Preparation>) -> TelephoneReplacement {
    TelephoneReplacement {
        source,
        route_actor: RouteActor {
            credential_id: "cred-sip".into(),
            identity_id: "route-owner".into(),
            scopes: vec!["sip_dial".into()],
            expires_at: NOW + 60,
        },
        target_member: member_view("alice", 7),
        destination: Some(DEST.into()),
        call_id: "c1".into(),
        candidate: Some("phone".into()),
        generation: Some(1),
        audio_codecs: BTreeSet::from(["pcmu".to_owned()]),
        expires_at: NOW + 60,
    }
}

fn lease(kind: LeaseKind) -> Lease {
    Lease {
        kind,
        original: "op-1".into(),
        generation: 1,
    }
}

/// The owner's snapshot of this replace, at revision 4.
fn live_with(context: ReplaceContext) -> ReplaceLive {
    let prepared = preparation(context.clone());
    ReplaceLive {
        original: "op-1".into(),
        revision: 4,
        leases: BTreeMap::from([
            ((LeaseKind::Preparation, "op-1".to_owned()), 1),
            ((LeaseKind::SceneSnapshot, "op-1".to_owned()), 1),
        ]),
        context: Some(context),
        preparation: Some(prepared.clone()),
        telephone_replacement: Some(Arc::new(replacement(prepared))),
        route: Some(route()),
        ..ReplaceLive::default()
    }
}

fn live() -> ReplaceLive {
    live_with(context())
}

fn member() -> Member {
    Member {
        identity_id: "alice".into(),
        participant_id: "p-alice".into(),
        epoch: 7,
    }
}

fn resolve_with(
    live: &ReplaceLive,
    route: &LiveRoute,
    original: &Member,
    destination: &str,
) -> Result<Target, Refusal> {
    let live = ReplaceLive {
        route: Some(route.clone()),
        ..live.clone()
    };
    target(
        &live,
        &lease(LeaseKind::Preparation),
        original,
        destination,
        NOW,
    )
}

#[test]
fn the_route_resolves_the_target() {
    let t = resolve_with(&live(), &account(), &member(), DEST).unwrap();
    assert_eq!(t.route_owner_id, "route-owner");
    assert_eq!(t.member, member());
    assert_eq!(
        (t.endpoint_id.as_str(), t.device_id.as_str()),
        ("ep-1", "dev-1")
    );
    assert_eq!(t.destination, DEST);
}

#[test]
fn every_route_check_refuses_on_its_own() {
    type Change =
        fn(&mut ReplaceLive, &mut LiveRoute, &mut ReplaceContext, &mut Member, &mut String);
    let cases: Vec<(&str, Change)> = vec![
        ("no sip_dial", |_, a, _, _, _| {
            a.credential_scopes = vec!["sip_answer".into()]
        }),
        ("expired credential", |_, a, _, _, _| a.expires_at = NOW),
        ("secret names another route", |_, _, x, _, _| {
            x.target_secret_ref = Some("route-b".into())
        }),
        ("no secret", |_, _, x, _, _| x.target_secret_ref = None),
        (
            "route and context disagree on the secret",
            |_, a, _, _, _| {
                a.route_ref = "route-b".into();
                a.target_secret_ref = Some("route-b".into());
            },
        ),
        ("stale preparation", |l, _, _, _, _| {
            l.leases
                .insert((LeaseKind::Preparation, "op-1".to_owned()), 2);
        }),
        ("not a telephone target", |_, _, x, _, _| {
            x.target_transport = EndpointTransport::Sip
        }),
        ("credential is not the route owner", |_, a, _, _, _| {
            a.identity_id = "mallory".into()
        }),
        ("cannot reach the endpoint owner", |_, a, _, _, _| {
            a.recipients.remove("alice");
        }),
        ("cannot reach the retained recipient", |_, a, _, _, _| {
            a.recipients.remove("bob");
        }),
        ("another identity", |_, _, _, m, _| {
            m.identity_id = "carol".into()
        }),
        ("another participant", |_, _, _, m, _| {
            m.participant_id = "p-carol".into()
        }),
        ("another membership epoch", |_, _, _, m, _| m.epoch = 8),
        ("another destination", |_, _, _, _, d| {
            *d = "sip:15559990000@pbx.example".into()
        }),
        ("another authority", |_, a, _, _, _| {
            a.sip_authority = "evil.example".into()
        }),
    ];
    for (name, change) in cases {
        let (mut l, mut a, mut x, mut m, mut d) =
            (live(), account(), context(), member(), DEST.to_owned());
        change(&mut l, &mut a, &mut x, &mut m, &mut d);
        let l = ReplaceLive {
            preparation: Some(preparation(x.clone())),
            context: Some(x),
            ..l
        };
        assert_eq!(
            resolve_with(&l, &a, &m, &d),
            Err(Refusal::Forbidden),
            "{name}"
        );
    }
}

#[test]
fn the_retained_recipient_comes_from_the_preparation() {
    let mut a = account();
    a.recipients = BTreeSet::from(["alice".to_owned(), "carol".to_owned()]);
    assert_eq!(
        resolve_with(&live(), &a, &member(), DEST),
        Err(Refusal::Forbidden)
    );
}

#[test]
fn a_missing_snapshot_fact_refuses_and_never_defaults() {
    let l = ReplaceLive {
        preparation: None,
        ..live()
    };
    assert_eq!(
        resolve_with(&l, &account(), &member(), DEST),
        Err(Refusal::Missing("preparation"))
    );
    let l = ReplaceLive {
        route: None,
        ..live()
    };
    assert_eq!(
        target(&l, &lease(LeaseKind::Preparation), &member(), DEST, NOW),
        Err(Refusal::Missing("route"))
    );
}

#[test]
fn the_transfer_rule_is_sip_dial_and_this_route() {
    assert!(authorizes(&route(), &context(), NOW));
    let mut r = route();
    r.credential_scopes = vec!["sip_answer".into()];
    assert!(!authorizes(&r, &context(), NOW));
    let mut x = context();
    x.target_secret_ref = Some("route-b".into());
    assert!(!authorizes(&route(), &x, NOW));
    assert!(!authorizes(&route(), &context(), NOW + 60));
    assert!(authorizes(&route(), &context(), NOW + 59));
}

fn allocated(live: &ReplaceLive) -> Result<Target, Refusal> {
    allocated_target(live, &lease(LeaseKind::Preparation), &member(), NOW)
}

#[test]
fn an_allocated_target_must_match_what_allocation_recorded() {
    assert!(allocated(&live()).is_ok());
    let changes: Vec<fn(&mut TelephoneReplacement)> = vec![
        |r| r.route_actor.identity_id = "other".into(),
        |r| r.target_member.identity_id = "carol".into(),
        |r| r.target_member.membership_epoch = 6,
        |r| r.destination = Some("sip:1@pbx.example".into()),
    ];
    for change in changes {
        let mut r = replacement(preparation(context()));
        change(&mut r);
        let l = ReplaceLive {
            telephone_replacement: Some(Arc::new(r)),
            ..live()
        };
        assert_eq!(allocated(&l), Err(Refusal::Forbidden));
    }
}

#[test]
fn an_allocated_target_resolves_from_its_own_source_preparation() {
    // The replacement's source preparation, not the snapshot's, is checked.
    let mut other = context();
    other.target_transport = EndpointTransport::Sip;
    let mut r = replacement(preparation(other));
    r.candidate = Some("phone".into());
    let l = ReplaceLive {
        telephone_replacement: Some(Arc::new(r)),
        ..live()
    };
    assert_eq!(allocated(&l), Err(Refusal::Forbidden));
    let mut r = replacement(preparation(context()));
    r.destination = None;
    let l = ReplaceLive {
        telephone_replacement: Some(Arc::new(r)),
        ..live()
    };
    assert_eq!(
        allocated(&l),
        Err(Refusal::Missing("telephone_replacement.destination"))
    );
    let l = ReplaceLive {
        telephone_replacement: None,
        ..live()
    };
    assert_eq!(
        allocated(&l),
        Err(Refusal::Missing("telephone_replacement"))
    );
    let l = ReplaceLive {
        route: None,
        ..live()
    };
    assert_eq!(allocated(&l), Err(Refusal::Missing("route")));
    let l = ReplaceLive {
        leases: BTreeMap::new(),
        ..live()
    };
    assert_eq!(allocated(&l), Err(Refusal::Forbidden));
}

fn scope() -> ControlScope {
    ControlScope {
        stopping: false,
        cancelled: false,
        committed: false,
        expired: false,
        has_plan: false,
        intent_matches: true,
        conversation_id: "conv".into(),
        session_id: "sess".into(),
        same_operator_credential: true,
    }
}

fn facts() -> ControlFacts {
    ControlFacts {
        conversation_id: "conv".into(),
        session_id: "sess".into(),
        target_principal_id: "route-owner".into(),
        target_principal_expired: false,
        source: member(),
        role: "speaker".into(),
        source_receives_audio: true,
        source_sends_audio: true,
    }
}

fn resolved() -> Target {
    resolve_with(&live(), &account(), &member(), DEST).unwrap()
}

fn control(
    f: &ControlFacts,
    s: &ControlScope,
    x: &ReplaceContext,
    t: &Target,
) -> Result<ControlGrant, Refusal> {
    control_authority(&route(), s, f, x, t)
}

#[test]
fn the_control_lease_grants_the_source_audio_rights() {
    let g = control(&facts(), &scope(), &context(), &resolved()).unwrap();
    assert_eq!(
        g,
        ControlGrant {
            may_send_audio: true,
            may_receive_audio: true
        }
    );
    let mut f = facts();
    f.role = "observer".into();
    let g = control(&f, &scope(), &context(), &resolved()).unwrap();
    assert!(!g.may_send_audio && g.may_receive_audio);
    let mut f = facts();
    f.source_receives_audio = false;
    f.source_sends_audio = false;
    let g = control(&f, &scope(), &context(), &resolved()).unwrap();
    assert_eq!(
        g,
        ControlGrant {
            may_send_audio: false,
            may_receive_audio: false
        }
    );
}

#[test]
fn every_control_check_refuses_on_its_own() {
    let scopes: Vec<fn(&mut ControlScope)> = vec![
        |s| s.stopping = true,
        |s| s.cancelled = true,
        |s| s.committed = true,
        |s| s.expired = true,
        |s| s.has_plan = true,
        |s| s.intent_matches = false,
        |s| s.conversation_id = "other".into(),
        |s| s.session_id = "other".into(),
        |s| s.same_operator_credential = false,
    ];
    for change in scopes {
        let mut s = scope();
        change(&mut s);
        assert_eq!(
            control(&facts(), &s, &context(), &resolved()),
            Err(Refusal::Forbidden)
        );
    }
    let targets: Vec<fn(&mut Target, &mut ControlFacts, &mut ReplaceContext)> = vec![
        |t, _, _| t.route_owner_id = "other".into(),
        |_, f, _| f.target_principal_id = "other".into(),
        |_, f, _| f.target_principal_expired = true,
        |t, _, _| t.member.identity_id = "carol".into(),
        |_, f, _| f.source.participant_id = "p-carol".into(),
        |_, f, _| f.source.epoch = 9,
        |t, _, _| t.endpoint_id = "ep-2".into(),
        |t, _, _| t.device_id = "dev-2".into(),
        |t, _, _| t.destination = "sip:2@pbx.example".into(),
        |_, _, x| x.target_secret_ref = Some("route-b".into()),
    ];
    for change in targets {
        let (mut t, mut f, mut x) = (resolved(), facts(), context());
        change(&mut t, &mut f, &mut x);
        assert_eq!(control(&f, &scope(), &x, &t), Err(Refusal::Forbidden));
    }
}

#[test]
fn a_snapshot_refusal_keeps_its_meaning() {
    assert_eq!(
        Refusal::from(LiveRefusal::Missing("route")),
        Refusal::Missing("route")
    );
    assert_eq!(Refusal::from(LiveRefusal::Stale), Refusal::Stale);
    assert_eq!(Refusal::from(LiveRefusal::Busy), Refusal::Busy);
    assert_eq!(Refusal::from(LiveRefusal::Forbidden), Refusal::Forbidden);
}

// ---- step machine ----

fn gate() -> Gate {
    Gate {
        lease: lease(LeaseKind::SceneSnapshot),
        expected_revision: 4,
        busy: false,
    }
}

fn call(id: &str) -> ExternalReference {
    ExternalReference {
        kind: "sip.call-id".into(),
        value: id.into(),
    }
}

fn acceptance() -> Acceptance {
    Acceptance {
        codecs: BTreeSet::from(["pcmu".to_owned()]),
    }
}

fn resources_ok() -> ResourcesObservation {
    ResourcesObservation {
        bindings: 1,
        controller_revision: 2,
        codec: "PCMU".into(),
        payload_type: Some(0),
        clock_rate_hz: 8000,
        channels: 1,
        stream_id: "audio-0".into(),
        stream_generation: 3,
    }
}

/// A leg with every step up to (not including) `upto` applied.
fn leg_until(upto: Stage) -> Leg {
    let mut leg = Leg::default();
    let order = [
        Stage::Allocation,
        Stage::Submission,
        Stage::Resources,
        Stage::Phase(Step::Attach),
        Stage::Phase(Step::Activate),
        Stage::Phase(Step::Readiness),
        Stage::Commit,
    ];
    for stage in order {
        if stage == upto {
            break;
        }
        leg.begin(&live(), &gate(), stage).unwrap();
        match stage {
            Stage::Allocation => drop(leg.allocated(true, Some(&call("c1"))).unwrap()),
            Stage::Submission => {
                dial_recorded(&mut leg);
                drop(leg.submitted(&[call("c1")]).unwrap())
            }
            Stage::Resources => drop(leg.resources(&acceptance(), &resources_ok()).unwrap()),
            Stage::Phase(step) => drop(leg.phase(step, true).unwrap()),
            Stage::Commit => unreachable!(),
        }
    }
    leg
}

/// The DialBegun record of call `c1` committed: the INVITE may go out.
fn dial_recorded(leg: &mut Leg) {
    assert_eq!(
        leg.recorded(
            &Begun::Dial {
                revision: 4,
                call_id: "c1".into()
            },
            true
        ),
        Ok((
            Dispatch::Invite {
                call_id: "c1".into()
            },
            None
        ))
    );
}

/// The CutBegun record committed: the cut may be sent.
fn cut_recorded(leg: &mut Leg) {
    assert_eq!(
        leg.recorded(&Begun::Cut { revision: 4 }, true),
        Ok((Dispatch::Cut, None))
    );
}

#[test]
fn the_steps_run_in_order_and_record_each_result() {
    let mut leg = Leg::default();
    assert_eq!(
        leg.begin(&live(), &gate(), Stage::Allocation),
        Ok(Progress::Begun {
            stage: Stage::Allocation,
            revision: 4
        })
    );
    assert_eq!(
        leg.allocated(true, Some(&call("c1"))),
        Ok(Progress::TelephoneAllocated {
            call_id: "c1".into()
        })
    );
    leg.begin(&live(), &gate(), Stage::Submission).unwrap();
    dial_recorded(&mut leg);
    assert_eq!(
        leg.submitted(&[call("c1")]),
        Ok(Progress::TelephoneSubmitted {
            call_id: "c1".into()
        })
    );
    leg.begin(&live(), &gate(), Stage::Resources).unwrap();
    assert_eq!(
        leg.resources(&acceptance(), &resources_ok()),
        Ok(Progress::TelephoneResources {
            codec: "pcmu".into(),
            payload_type: 0,
            clock_rate_hz: 8000,
            channels: 1,
            stream_id: "audio-0".into(),
            stream_generation: 3,
            prepared_muted: true,
        })
    );
    for step in [Step::Attach, Step::Activate, Step::Readiness] {
        leg.begin(&live(), &gate(), Stage::Phase(step)).unwrap();
        assert_eq!(
            leg.phase(step, true),
            Ok(Progress::TelephonePhase {
                step,
                ready: step == Step::Readiness
            })
        );
    }
    assert!(leg.begin(&live(), &gate(), Stage::Commit).is_ok());
}

#[test]
fn no_step_begins_before_the_one_it_follows_applied() {
    let order = [
        Stage::Submission,
        Stage::Resources,
        Stage::Phase(Step::Attach),
        Stage::Phase(Step::Activate),
        Stage::Phase(Step::Readiness),
        Stage::Commit,
    ];
    for stage in order {
        // Everything before `stage` except its own predecessor has applied:
        // the predecessor only began.
        let prior = stage.after().unwrap();
        let mut leg = leg_until(prior);
        leg.begin(&live(), &gate(), prior).unwrap();
        assert_eq!(
            leg.begin(&live(), &gate(), stage),
            Err(Refusal::Forbidden),
            "{stage:?}"
        );
        // And not after it was uncertain either.
        leg.uncertain(prior).unwrap();
        assert_eq!(
            leg.begin(&live(), &gate(), stage),
            Err(Refusal::Forbidden),
            "{stage:?}"
        );
    }
}

#[test]
fn a_begun_step_is_never_begun_again() {
    let mut leg = Leg::default();
    leg.begin(&live(), &gate(), Stage::Allocation).unwrap();
    assert_eq!(
        leg.begin(&live(), &gate(), Stage::Allocation),
        Err(Refusal::Forbidden)
    );
    leg.uncertain(Stage::Allocation).unwrap();
    assert_eq!(
        leg.begin(&live(), &gate(), Stage::Allocation),
        Err(Refusal::Forbidden)
    );
    let mut leg = leg_until(Stage::Submission);
    assert_eq!(
        leg.begin(&live(), &gate(), Stage::Allocation),
        Err(Refusal::Forbidden)
    );
}

#[test]
fn a_stale_or_busy_snapshot_changes_nothing() {
    let mut leg = Leg::default();
    let stale = ReplaceLive {
        revision: 5,
        ..live()
    };
    assert_eq!(
        leg.begin(&stale, &gate(), Stage::Allocation),
        Err(Refusal::Stale)
    );
    let busy = Gate {
        busy: true,
        ..gate()
    };
    assert_eq!(
        leg.begin(&live(), &busy, Stage::Allocation),
        Err(Refusal::Busy)
    );
    let gone = Gate {
        lease: Lease {
            generation: 0,
            ..lease(LeaseKind::SceneSnapshot)
        },
        ..gate()
    };
    assert_eq!(
        leg.begin(&live(), &gone, Stage::Allocation),
        Err(Refusal::Forbidden)
    );
    assert_eq!(leg, Leg::default());
    // A fresh snapshot then begins it.
    assert!(leg.begin(&live(), &gate(), Stage::Allocation).is_ok());
}

#[test]
fn an_allocation_without_this_call_id_is_uncertain() {
    for (matches, reference) in [
        (false, Some(call("c1"))),
        (true, None),
        (
            true,
            Some(ExternalReference {
                kind: "x-ref".into(),
                value: "c1".into(),
            }),
        ),
        (true, Some(call(""))),
    ] {
        let mut leg = Leg::default();
        leg.begin(&live(), &gate(), Stage::Allocation).unwrap();
        assert_eq!(
            leg.allocated(matches, reference.as_ref()),
            Err(Refusal::ReconciliationRequired)
        );
        assert_eq!(leg.status(Stage::Allocation), Some(Status::Uncertain));
        assert_eq!(leg.call_id(), None);
    }
}

#[test]
fn a_submission_proves_itself_with_the_recorded_call_id_only() {
    for refs in [
        vec![],
        vec![call("c2")],
        vec![call("c1"), call("c1")],
        vec![ExternalReference {
            kind: "x-ref".into(),
            value: "c1".into(),
        }],
    ] {
        let mut leg = leg_until(Stage::Submission);
        leg.begin(&live(), &gate(), Stage::Submission).unwrap();
        dial_recorded(&mut leg);
        assert_eq!(
            leg.submitted(&refs),
            Err(Refusal::ReconciliationRequired),
            "{refs:?}"
        );
        assert_eq!(leg.status(Stage::Submission), Some(Status::Uncertain));
    }
}

#[test]
fn resources_need_one_muted_binding_and_an_accepted_codec() {
    let bad: Vec<fn(&mut ResourcesObservation)> = vec![
        |o| o.bindings = 0,
        |o| o.bindings = 2,
        |o| o.controller_revision = 1,
        |o| o.controller_revision = 3,
        |o| o.codec = "opus".into(),
        |o| o.payload_type = None,
    ];
    for change in bad {
        let mut leg = leg_until(Stage::Resources);
        leg.begin(&live(), &gate(), Stage::Resources).unwrap();
        let mut o = resources_ok();
        change(&mut o);
        assert_eq!(
            leg.resources(&acceptance(), &o),
            Err(Refusal::ReconciliationRequired)
        );
        assert_eq!(leg.status(Stage::Resources), Some(Status::Uncertain));
    }
}

#[test]
fn a_phase_that_did_not_apply_is_uncertain() {
    let mut leg = leg_until(Stage::Phase(Step::Attach));
    leg.begin(&live(), &gate(), Stage::Phase(Step::Attach))
        .unwrap();
    assert_eq!(
        leg.phase(Step::Attach, false),
        Err(Refusal::ReconciliationRequired)
    );
    assert_eq!(
        leg.status(Stage::Phase(Step::Attach)),
        Some(Status::Uncertain)
    );
}

#[test]
fn readiness_needs_duplex_io_and_a_confirmation() {
    assert!(Leg::ready_to_confirm(true, true));
    assert!(!Leg::ready_to_confirm(true, false));
    assert!(!Leg::ready_to_confirm(false, true));
}

#[test]
fn an_outcome_is_settled_once_and_only_for_a_begun_step() {
    let mut leg = Leg::default();
    assert_eq!(
        leg.allocated(true, Some(&call("c1"))),
        Err(Refusal::Forbidden)
    );
    assert_eq!(leg.uncertain(Stage::Allocation), Err(Refusal::Forbidden));
    leg.begin(&live(), &gate(), Stage::Allocation).unwrap();
    leg.allocated(true, Some(&call("c1"))).unwrap();
    assert_eq!(
        leg.allocated(true, Some(&call("c9"))),
        Err(Refusal::Forbidden)
    );
    assert_eq!(leg.uncertain(Stage::Allocation), Err(Refusal::Forbidden));
    assert_eq!(leg.call_id(), Some("c1"));
}

#[test]
fn only_a_dialed_call_whose_later_step_failed_is_torn_down_once() {
    // Nothing failed: nothing to tear down.
    let mut leg = leg_until(Stage::Resources);
    assert_eq!(leg.abandon(), Err(Refusal::Forbidden));
    // An allocation failure finishes at once: nothing was dialed.
    let mut leg = Leg::default();
    leg.begin(&live(), &gate(), Stage::Allocation).unwrap();
    leg.uncertain(Stage::Allocation).unwrap();
    assert_eq!(leg.abandon(), Err(Refusal::Forbidden));
    assert!(leg.finished());
    // A failure after the dial waits for teardown before it finishes.
    let mut leg = leg_until(Stage::Resources);
    leg.begin(&live(), &gate(), Stage::Resources).unwrap();
    leg.uncertain(Stage::Resources).unwrap();
    assert!(!leg.abandoned() && !leg.finished());
    assert_eq!(leg.torn_down(true), Err(Refusal::Forbidden));
    assert_eq!(
        leg.abandon(),
        Ok(Progress::TelephoneAbandoned {
            call_id: "c1".into()
        })
    );
    assert!(leg.abandoned());
    assert_eq!(leg.abandon(), Err(Refusal::Forbidden));
    leg.torn_down(true).unwrap();
    assert!(leg.finished());
    assert_eq!(leg.torn_down(true), Err(Refusal::Forbidden));
}

// ---- the cut ----

fn movement() -> Movement {
    Movement {
        operation_id: "op".into(),
        session_id: "sess".into(),
        participant_id: "p-alice".into(),
        membership_epoch: 7,
        source: "native-1".into(),
        candidate: "sip-1".into(),
        retained: "native-bob".into(),
        endpoint_id: "ep-1".into(),
        device_id: "dev-1".into(),
        generation: 2,
        participant_revision: 11,
        role: String::new(),
        confirmation: Confirmation::MediaOnly,
    }
}

fn published(role: CutRole) -> CutObservation {
    CutObservation::Published {
        core_committed: true,
        role,
        movement: movement(),
        admitted_stream_revision: Some(5),
    }
}

fn committing() -> Leg {
    let mut leg = leg_until(Stage::Commit);
    leg.begin(&live(), &gate(), Stage::Commit).unwrap();
    cut_recorded(&mut leg);
    leg
}

#[test]
fn a_published_cut_is_recorded_with_its_programme_then_prepared() {
    let mut leg = committing();
    assert_eq!(
        leg.programme_staged(),
        Ok(Progress::TelephoneProgrammeStaged)
    );
    assert_eq!(
        leg.cut(published(CutRole::Custom("speaker".into()))),
        Ok(Progress::RoutePublicationPrepared)
    );
    let mut m = movement();
    m.role = "speaker".into();
    assert_eq!(
        leg.take_durable(),
        vec![
            Durable::BeginDial {
                revision: 4,
                call_id: "c1".into()
            },
            Durable::BeginCut { revision: 4 },
            Durable::Finish(Finish::Committed {
                movement: Box::new(m),
                stream_revision: 5
            }),
        ]
    );
    assert_eq!(leg.status(Stage::Commit), Some(Status::Applied));
    let mut leg = committing();
    leg.programme_staged().unwrap();
    leg.cut(published(CutRole::Observer)).unwrap();
    assert!(matches!(
        leg.take_durable().last(),
        Some(Durable::Finish(Finish::Committed { movement, .. })) if movement.role == "observer"
    ));
}

#[test]
fn an_unproven_cut_is_uncertain() {
    let bad: Vec<CutObservation> = vec![
        CutObservation::Unknown,
        CutObservation::Published {
            core_committed: false,
            role: CutRole::Observer,
            movement: movement(),
            admitted_stream_revision: Some(5),
        },
        published(CutRole::Other),
        CutObservation::Published {
            core_committed: true,
            role: CutRole::Observer,
            movement: movement(),
            admitted_stream_revision: None,
        },
    ];
    for observed in bad {
        let mut leg = committing();
        leg.programme_staged().unwrap();
        assert_eq!(
            leg.cut(observed),
            Ok(Progress::TelephoneUncertain {
                stage: Stage::Commit
            })
        );
        assert_eq!(leg.status(Stage::Commit), Some(Status::Uncertain));
        assert_eq!(
            leg.take_durable(),
            vec![
                Durable::BeginDial {
                    revision: 4,
                    call_id: "c1".into()
                },
                Durable::BeginCut { revision: 4 },
                Durable::Finish(Finish::Unknown)
            ]
        );
    }
    // A cut whose programme was never staged is not a known cut either.
    let mut leg = committing();
    assert_eq!(
        leg.cut(published(CutRole::Observer)),
        Ok(Progress::TelephoneUncertain {
            stage: Stage::Commit
        })
    );
}

#[test]
fn the_programme_is_staged_once_and_only_inside_the_commit() {
    let mut leg = leg_until(Stage::Commit);
    assert_eq!(leg.programme_staged(), Err(Refusal::Forbidden));
    let mut leg = committing();
    leg.programme_staged().unwrap();
    assert_eq!(leg.programme_staged(), Err(Refusal::Forbidden));
    leg.cut(published(CutRole::Observer)).unwrap();
    assert_eq!(
        leg.cut(published(CutRole::Observer)),
        Err(Refusal::Forbidden)
    );
}

#[test]
fn only_a_confirmed_current_cut_is_established() {
    let mut leg = committing();
    leg.programme_staged().unwrap();
    leg.cut(published(CutRole::Observer)).unwrap();
    assert_eq!(leg.after_cut(true, true), AfterCut::Establish);
    assert_eq!(leg.after_cut(false, true), AfterCut::Retire);
    assert_eq!(leg.after_cut(true, false), AfterCut::Retire);
    let mut uncertain = committing();
    uncertain.cut(CutObservation::Unknown).unwrap();
    assert_eq!(uncertain.after_cut(true, true), AfterCut::Retire);
}

#[test]
fn publication_completes_once_with_current_signal_authority() {
    let mut leg = committing();
    assert_eq!(leg.publication_completed(true), Err(Refusal::Forbidden));
    leg.programme_staged().unwrap();
    leg.cut(published(CutRole::Observer)).unwrap();
    assert_eq!(leg.publication_completed(false), Err(Refusal::Forbidden));
    assert_eq!(
        leg.publication_completed(true),
        Ok(Progress::RoutePublicationCompleted)
    );
    assert_eq!(leg.publication_completed(true), Err(Refusal::Forbidden));
}

#[test]
fn cleanup_settles_only_the_exact_absent_generation_once() {
    let mut leg = Leg::default();
    assert_eq!(
        leg.connection_absent(("sip-1", 2), ("sip-1", 3), false),
        Err(Refusal::ReconciliationRequired)
    );
    assert_eq!(
        leg.connection_absent(("sip-1", 2), ("sip-9", 2), false),
        Err(Refusal::ReconciliationRequired)
    );
    assert_eq!(
        leg.connection_absent(("sip-1", 2), ("sip-1", 2), true),
        Err(Refusal::ReconciliationRequired)
    );
    assert_eq!(
        leg.connection_absent(("sip-1", 2), ("sip-1", 2), false),
        Ok(Progress::TelephoneConnectionCleanupSettled {
            connection: "sip-1".into(),
            generation: 2
        })
    );
    assert_eq!(
        leg.connection_absent(("sip-1", 2), ("sip-1", 2), false),
        Err(Refusal::Forbidden)
    );
}

// ---- the durable writes: accept (at admission), dial begin, cut begin, finish ----

/// Stands in for connect-durable after the accept: takes the dial's
/// begin_effect once, the cut's begin_effect once (after the dial), and the
/// finish once. Any other write panics. It keeps what it took, so a crash can
/// be replayed with [`recover`].
#[derive(Default)]
struct FakeDurable {
    dial: Option<String>,
    cut_begun: bool,
    finish: Option<Finish>,
}

impl FakeDurable {
    fn write(&mut self, record: Durable) {
        assert!(self.finish.is_none(), "write after the finish: {record:?}");
        match record {
            Durable::BeginDial { call_id, .. } if self.dial.is_none() && !self.cut_begun => {
                self.dial = Some(call_id)
            }
            Durable::BeginCut { .. } if self.dial.is_some() && !self.cut_begun => {
                self.cut_begun = true
            }
            Durable::Finish(f) => self.finish = Some(f),
            other => panic!("not one of the durable writes: {other:?}"),
        }
    }
    fn drain(&mut self, leg: &mut Leg) {
        for record in leg.take_durable() {
            self.write(record);
        }
    }
    fn found(&self) -> Recovered {
        Recovered {
            dial: self.dial.clone(),
            cut_begun: self.cut_begun,
            finished: self.finish.is_some(),
        }
    }
}

fn apply(leg: &mut Leg, stage: Stage) {
    match stage {
        Stage::Allocation => drop(leg.allocated(true, Some(&call("c1"))).unwrap()),
        Stage::Submission => {
            dial_recorded(leg);
            drop(leg.submitted(&[call("c1")]).unwrap())
        }
        Stage::Resources => drop(leg.resources(&acceptance(), &resources_ok()).unwrap()),
        Stage::Phase(step) => drop(leg.phase(step, true).unwrap()),
        Stage::Commit => unreachable!(),
    }
}

#[test]
fn a_committed_replace_writes_only_the_dial_begin_the_cut_begin_and_the_finish() {
    let mut durable = FakeDurable::default();
    let mut leg = Leg::default();
    leg.begin(&live(), &gate(), Stage::Allocation).unwrap();
    apply(&mut leg, Stage::Allocation);
    durable.drain(&mut leg);
    assert_eq!(durable.dial, None, "allocation wrote durably");
    // The dial's begin is durable before the INVITE goes out, with the Call-ID.
    leg.begin(&live(), &gate(), Stage::Submission).unwrap();
    assert_eq!(
        leg.take_durable(),
        vec![Durable::BeginDial {
            revision: 4,
            call_id: "c1".into()
        }]
    );
    durable.write(Durable::BeginDial {
        revision: 4,
        call_id: "c1".into(),
    });
    apply(&mut leg, Stage::Submission);
    for stage in [
        Stage::Resources,
        Stage::Phase(Step::Attach),
        Stage::Phase(Step::Activate),
        Stage::Phase(Step::Readiness),
    ] {
        leg.begin(&live(), &gate(), stage).unwrap();
        apply(&mut leg, stage);
        assert_eq!(leg.take_durable(), vec![], "{stage:?} wrote durably");
    }
    leg.begin(&live(), &gate(), Stage::Commit).unwrap();
    durable.drain(&mut leg);
    assert!(durable.cut_begun && durable.finish.is_none());
    assert!(!leg.finished());
    cut_recorded(&mut leg);
    leg.programme_staged().unwrap();
    durable.drain(&mut leg);
    leg.cut(published(CutRole::Observer)).unwrap();
    durable.drain(&mut leg);
    assert!(matches!(durable.finish, Some(Finish::Committed { .. })));
    // Publication and cleanup after the finish stay in memory.
    leg.publication_completed(true).unwrap();
    leg.connection_absent(("sip-1", 2), ("sip-1", 2), false)
        .unwrap();
    durable.drain(&mut leg);
    assert!(leg.finished());
}

#[test]
fn an_allocation_failure_finishes_failed_with_nothing_dialed() {
    let mut durable = FakeDurable::default();
    let mut leg = Leg::default();
    leg.begin(&live(), &gate(), Stage::Allocation).unwrap();
    assert_eq!(
        leg.allocated(true, None),
        Err(Refusal::ReconciliationRequired)
    );
    durable.drain(&mut leg);
    assert_eq!(durable.dial, None);
    assert_eq!(
        durable.finish,
        Some(Finish::Failed {
            stage: Stage::Allocation,
            problem: FinishProblem::Uncertain
        })
    );
}

#[test]
fn a_failure_after_the_dial_tears_the_call_down_before_it_finishes() {
    type Fail = fn(&mut Leg) -> Result<Progress, Refusal>;
    let cases: Vec<(Stage, Fail)> = vec![
        (Stage::Submission, |l| l.submitted(&[])),
        (Stage::Resources, |l| {
            let mut o = resources_ok();
            o.bindings = 2;
            l.resources(&acceptance(), &o)
        }),
        (Stage::Phase(Step::Attach), |l| l.phase(Step::Attach, false)),
        (Stage::Phase(Step::Activate), |l| {
            l.phase(Step::Activate, false)
        }),
        (Stage::Phase(Step::Readiness), |l| {
            l.phase(Step::Readiness, false)
        }),
    ];
    for gone in [true, false] {
        for (stage, fail) in &cases {
            let mut durable = FakeDurable::default();
            let mut leg = leg_until(*stage);
            durable.drain(&mut leg);
            leg.begin(&live(), &gate(), *stage).unwrap();
            if *stage == Stage::Submission {
                dial_recorded(&mut leg);
            }
            assert_eq!(fail(&mut leg), Err(Refusal::ReconciliationRequired));
            durable.drain(&mut leg);
            assert_eq!(durable.dial.as_deref(), Some("c1"), "{stage:?}");
            assert_eq!(durable.finish, None, "{stage:?} finished before teardown");
            assert_eq!(
                leg.abandon(),
                Ok(Progress::TelephoneAbandoned {
                    call_id: "c1".into()
                })
            );
            leg.torn_down(gone).unwrap();
            durable.drain(&mut leg);
            assert!(!durable.cut_begun, "{stage:?}");
            let expected = if gone {
                Finish::Failed {
                    stage: *stage,
                    problem: FinishProblem::Uncertain,
                }
            } else {
                Finish::Unknown
            };
            assert_eq!(durable.finish, Some(expected), "{stage:?}");
            assert_eq!(
                leg.begin(&live(), &gate(), Stage::Commit),
                Err(Refusal::Forbidden)
            );
            durable.drain(&mut leg);
        }
    }
}

#[test]
fn an_unknown_cut_writes_the_cut_begin_then_finishes_unknown() {
    let mut durable = FakeDurable::default();
    let mut leg = committing();
    durable.drain(&mut leg);
    leg.cut(CutObservation::Unknown).unwrap();
    durable.drain(&mut leg);
    assert!(durable.cut_begun);
    assert_eq!(durable.finish, Some(Finish::Unknown));
}

#[test]
fn a_crash_after_the_dial_begin_ends_unknown_tears_down_the_call_and_never_redials() {
    // Crash at every point after the dial's begin and before the finish.
    for upto in [
        Stage::Resources,
        Stage::Phase(Step::Attach),
        Stage::Phase(Step::Activate),
        Stage::Phase(Step::Readiness),
        Stage::Commit,
    ] {
        let mut durable = FakeDurable::default();
        let mut leg = leg_until(upto);
        durable.drain(&mut leg);
        // The process dies here; only the durable records survive.
        drop(leg);
        let recovery = recover(&durable.found());
        assert_eq!(
            recovery,
            Recovery {
                finish: Some(Finish::Unknown),
                teardown: Some("c1".into())
            },
            "{upto:?}"
        );
        durable.write(Durable::Finish(recovery.finish.unwrap()));
        // Finished: recovery runs again and does nothing, so no second
        // teardown and no dial.
        assert_eq!(
            recover(&durable.found()),
            Recovery {
                finish: None,
                teardown: None
            }
        );
    }
    // A crash right after the dial's begin, before the INVITE's outcome.
    let mut durable = FakeDurable::default();
    let mut leg = leg_until(Stage::Submission);
    leg.begin(&live(), &gate(), Stage::Submission).unwrap();
    durable.drain(&mut leg);
    assert_eq!(
        recover(&durable.found()),
        Recovery {
            finish: Some(Finish::Unknown),
            teardown: Some("c1".into())
        }
    );
    // And after the cut began.
    let mut durable = FakeDurable::default();
    let mut leg = committing();
    durable.drain(&mut leg);
    assert_eq!(
        recover(&durable.found()),
        Recovery {
            finish: Some(Finish::Unknown),
            teardown: Some("c1".into())
        }
    );
}

#[test]
fn a_crash_before_anything_was_dialed_ends_interrupted_with_no_teardown() {
    let mut durable = FakeDurable::default();
    let mut leg = leg_until(Stage::Submission);
    durable.drain(&mut leg);
    assert_eq!(
        recover(&durable.found()),
        Recovery {
            finish: Some(Finish::Interrupted),
            teardown: None
        }
    );
}

#[test]
#[should_panic(expected = "not one of the durable writes")]
fn the_fake_refuses_a_second_dial_begin() {
    let mut durable = FakeDurable::default();
    durable.write(Durable::BeginDial {
        revision: 1,
        call_id: "c1".into(),
    });
    durable.write(Durable::BeginDial {
        revision: 1,
        call_id: "c1".into(),
    });
}

#[test]
#[should_panic(expected = "not one of the durable writes")]
fn the_fake_refuses_a_cut_begin_without_a_dial() {
    let mut durable = FakeDurable::default();
    durable.write(Durable::BeginCut { revision: 1 });
}

#[test]
#[should_panic(expected = "write after the finish")]
fn the_fake_refuses_a_write_after_the_finish() {
    let mut durable = FakeDurable::default();
    durable.write(Durable::Finish(Finish::Unknown));
    durable.write(Durable::Finish(Finish::Unknown));
}

// ---- owner events (no polling) ----

fn cut_result(original: &str, outcome: CutOutcome) -> OwnerEvent {
    OwnerEvent::CutResult {
        original: original.into(),
        route_generation: 2,
        outcome,
    }
}

fn lost(original: &str, connection: &str) -> OwnerEvent {
    OwnerEvent::TargetLost {
        original: original.into(),
        connection: connection.into(),
    }
}

fn finish_of(leg: &mut Leg) -> Vec<Durable> {
    leg.take_durable()
        .into_iter()
        .filter(|d| matches!(d, Durable::Finish(_)))
        .collect()
}

#[test]
fn an_uncertain_cut_result_finishes_unknown() {
    let mut leg = committing();
    assert_eq!(
        leg.event(&live(), &cut_result("op-1", CutOutcome::Uncertain)),
        Ok(Some(Progress::TelephoneUncertain {
            stage: Stage::Commit
        }))
    );
    assert_eq!(finish_of(&mut leg), vec![Durable::Finish(Finish::Unknown)]);
    assert_eq!(leg.status(Stage::Commit), Some(Status::Uncertain));
}

#[test]
fn an_unpublished_cut_tears_the_call_down_then_finishes_failed() {
    let mut leg = committing();
    assert_eq!(
        leg.event(&live(), &cut_result("op-1", CutOutcome::Unpublished)),
        Ok(Some(Progress::CutUnpublished))
    );
    assert!(!leg.finished());
    assert_eq!(leg.status(Stage::Commit), Some(Status::Uncertain));
    assert_eq!(
        leg.abandon(),
        Ok(Progress::TelephoneAbandoned {
            call_id: "c1".into()
        })
    );
    leg.torn_down(true).unwrap();
    assert_eq!(
        finish_of(&mut leg),
        vec![Durable::Finish(Finish::Failed {
            stage: Stage::Commit,
            problem: FinishProblem::NotPublished
        })]
    );
}

#[test]
fn a_published_cut_result_waits_for_the_movement() {
    let mut leg = committing();
    assert_eq!(
        leg.event(&live(), &cut_result("op-1", CutOutcome::Published)),
        Ok(None)
    );
    assert_eq!(leg.status(Stage::Commit), Some(Status::Begun));
    assert!(!leg.finished());
}

#[test]
fn events_for_another_replace_or_outside_the_cut_change_nothing() {
    let mut leg = committing();
    let before = leg.clone();
    for event in [
        cut_result("op-2", CutOutcome::Uncertain),
        lost("op-2", "phone"),
        lost("op-1", "other-connection"),
        OwnerEvent::RoleChanged {
            original: "op-1".into(),
            participant: "p-alice".into(),
            role: "observer".into(),
        },
    ] {
        assert_eq!(leg.event(&live(), &event), Ok(None), "{event:?}");
    }
    assert_eq!(leg, before);
    // A cut result before the commit began is not this cut's.
    let mut leg = leg_until(Stage::Commit);
    let before = leg.clone();
    assert_eq!(
        leg.event(&live(), &cut_result("op-1", CutOutcome::Uncertain)),
        Ok(None)
    );
    assert_eq!(leg, before);
}

#[test]
fn a_lost_target_before_the_cut_finishes_failed_at_its_latest_step() {
    for (upto, begun) in [
        (Stage::Submission, false),
        (Stage::Resources, true),
        (Stage::Phase(Step::Activate), false),
    ] {
        let mut leg = leg_until(upto);
        if begun {
            leg.begin(&live(), &gate(), upto).unwrap();
        }
        let latest = if begun {
            upto
        } else {
            leg.steps.keys().next_back().copied().unwrap()
        };
        drop(leg.take_durable());
        assert_eq!(
            leg.event(&live(), &lost("op-1", "phone")),
            Ok(Some(Progress::TelephoneUncertain { stage: latest })),
            "{upto:?}"
        );
        assert_eq!(
            finish_of(&mut leg),
            vec![Durable::Finish(Finish::Failed {
                stage: latest,
                problem: FinishProblem::TargetLost
            })]
        );
        assert_eq!(
            leg.status(latest),
            Some(if begun {
                Status::Uncertain
            } else {
                Status::Applied
            })
        );
        // Nothing left to tear down: the leg is gone.
        assert!(leg.abandoned());
        assert_eq!(leg.abandon(), Err(Refusal::Forbidden));
        assert_eq!(leg.event(&live(), &lost("op-1", "phone")), Ok(None));
    }
}

#[test]
fn a_lost_target_awaiting_teardown_finishes_failed_at_the_failed_step() {
    let mut leg = leg_until(Stage::Phase(Step::Attach));
    leg.begin(&live(), &gate(), Stage::Phase(Step::Attach))
        .unwrap();
    assert_eq!(
        leg.phase(Step::Attach, false),
        Err(Refusal::ReconciliationRequired)
    );
    drop(leg.take_durable());
    assert_eq!(
        leg.event(&live(), &lost("op-1", "phone")),
        Ok(Some(Progress::TelephoneUncertain {
            stage: Stage::Phase(Step::Attach)
        }))
    );
    assert_eq!(
        finish_of(&mut leg),
        vec![Durable::Finish(Finish::Failed {
            stage: Stage::Phase(Step::Attach),
            problem: FinishProblem::Uncertain
        })]
    );
}

#[test]
fn a_lost_target_during_the_cut_is_unknown_and_after_it_settles_elsewhere() {
    let mut leg = committing();
    drop(leg.take_durable());
    assert_eq!(
        leg.event(&live(), &lost("op-1", "phone")),
        Ok(Some(Progress::TelephoneUncertain {
            stage: Stage::Commit
        }))
    );
    assert_eq!(finish_of(&mut leg), vec![Durable::Finish(Finish::Unknown)]);

    let mut leg = committing();
    leg.programme_staged().unwrap();
    leg.cut(published(CutRole::Observer)).unwrap();
    drop(leg.take_durable());
    let before = leg.clone();
    assert_eq!(leg.event(&live(), &lost("op-1", "phone")), Ok(None));
    assert_eq!(leg, before);
}

#[test]
fn a_lost_target_before_anything_began_changes_nothing() {
    let mut leg = Leg::default();
    assert_eq!(leg.event(&live(), &lost("op-1", "phone")), Ok(None));
    assert_eq!(leg, Leg::default());
    let l = ReplaceLive {
        telephone_replacement: None,
        ..live()
    };
    assert_eq!(
        leg.event(&l, &lost("op-1", "phone")),
        Err(Refusal::Missing("telephone_replacement"))
    );
}

#[test]
fn progress_maps_to_memory_effects_only() {
    let e = |p: Progress| p.effects("op-1", "route-a");
    let o = || "op-1".to_owned();
    assert_eq!(
        e(Progress::Begun {
            stage: Stage::Phase(Step::Readiness),
            revision: 4
        }),
        vec![MediaEffect::Progress {
            original: o(),
            stage: "telephone.readiness.begun".into()
        }]
    );
    for (stage, name) in [
        (Stage::Allocation, "allocation"),
        (Stage::Submission, "submission"),
        (Stage::Resources, "resources"),
        (Stage::Phase(Step::Attach), "attach"),
        (Stage::Phase(Step::Activate), "activate"),
        (Stage::Commit, "commit"),
    ] {
        assert_eq!(
            e(Progress::Begun { stage, revision: 4 }),
            vec![MediaEffect::Progress {
                original: o(),
                stage: format!("telephone.{name}.begun")
            }]
        );
    }
    assert_eq!(
        e(Progress::TelephoneAllocated {
            call_id: "c1".into()
        }),
        vec![MediaEffect::TelephoneAllocated { original: o() }]
    );
    assert_eq!(
        e(Progress::TelephoneSubmitted {
            call_id: "c1".into()
        }),
        vec![MediaEffect::TelephoneSubmitted { original: o() }]
    );
    assert_eq!(
        e(Progress::TelephoneResources {
            codec: "pcmu".into(),
            payload_type: 0,
            clock_rate_hz: 8000,
            channels: 1,
            stream_id: "a".into(),
            stream_generation: 1,
            prepared_muted: true
        }),
        vec![MediaEffect::TelephoneResources {
            original: o(),
            ok: true
        }]
    );
    assert_eq!(
        e(Progress::TelephonePhase {
            step: Step::Activate,
            ready: false
        }),
        vec![MediaEffect::TelephonePhase {
            original: o(),
            phase: "activate".into()
        }]
    );
    assert_eq!(
        e(Progress::TelephoneUncertain {
            stage: Stage::Commit
        }),
        vec![MediaEffect::TelephoneCommitUncertain { original: o() }]
    );
    assert_eq!(
        e(Progress::TelephoneUncertain {
            stage: Stage::Resources
        }),
        vec![MediaEffect::TelephoneUncertain { original: o() }]
    );
    assert_eq!(
        e(Progress::CutUnpublished),
        vec![MediaEffect::CommitNotSubmitted { original: o() }]
    );
    assert_eq!(
        e(Progress::TelephoneAbandoned {
            call_id: "c1".into()
        }),
        vec![MediaEffect::TelephoneAbandoned { original: o() }]
    );
    assert_eq!(
        e(Progress::TelephoneProgrammeStaged),
        vec![MediaEffect::TelephoneProgrammeStaged { original: o() }]
    );
    assert_eq!(
        e(Progress::RoutePublicationPrepared),
        vec![
            MediaEffect::TelephoneProgrammeCommitted { original: o() },
            MediaEffect::RoutePublicationPrepared {
                original: o(),
                route_ref: "route-a".into()
            }
        ]
    );
    assert_eq!(
        e(Progress::RoutePublicationCompleted),
        vec![MediaEffect::RoutePublicationCompleted {
            original: o(),
            route_ref: "route-a".into()
        }]
    );
    assert_eq!(
        e(Progress::TelephoneConnectionCleanupSettled {
            connection: "phone".into(),
            generation: 1
        }),
        vec![MediaEffect::TelephoneConnectionCleanupSettled { original: o() }]
    );
}

// ---- cancel (D1), deadline (D2), route revocation ----

type End = fn(&mut Leg) -> Result<Progress, Refusal>;

/// An ending delivered as an owner event: a refused ending is no reaction.
fn by_event(leg: &mut Leg, event: OwnerEvent) -> Result<Progress, Refusal> {
    leg.event(&live(), &event)?.ok_or(Refusal::Forbidden)
}

fn deadline(leg: &mut Leg) -> Result<Progress, Refusal> {
    by_event(
        leg,
        OwnerEvent::Deadline {
            original: "op-1".into(),
        },
    )
}

fn revoked(leg: &mut Leg) -> Result<Progress, Refusal> {
    by_event(
        leg,
        OwnerEvent::RouteRevoked {
            original: "op-1".into(),
            credential: "cred-sip".into(),
        },
    )
}

fn endings() -> [(&'static str, End, Finish); 3] {
    [
        ("cancel", Leg::cancel, Finish::Cancelled),
        (
            "deadline",
            deadline,
            Finish::Failed {
                stage: Stage::Submission,
                problem: FinishProblem::Expired,
            },
        ),
        (
            "revoked",
            revoked,
            Finish::Failed {
                stage: Stage::Submission,
                problem: FinishProblem::CredentialRevoked,
            },
        ),
    ]
}

/// A leg whose INVITE is out and ringing (submission begun, not answered).
fn ringing() -> Leg {
    let mut leg = leg_until(Stage::Submission);
    leg.begin(&live(), &gate(), Stage::Submission).unwrap();
    leg
}

#[test]
fn while_ringing_the_call_is_torn_down_then_the_replace_finishes() {
    for (name, end, finish) in endings() {
        let mut durable = FakeDurable::default();
        let mut leg = ringing();
        durable.drain(&mut leg);
        assert_eq!(durable.dial.as_deref(), Some("c1"), "{name}");
        assert_eq!(
            end(&mut leg),
            Ok(Progress::TelephoneAbandoned {
                call_id: "c1".into()
            }),
            "{name}"
        );
        assert_eq!(leg.status(Stage::Submission), Some(Status::Uncertain));
        // Nothing is durable until the call is proven gone.
        durable.drain(&mut leg);
        assert_eq!(durable.finish, None, "{name}");
        // A second ending, or another abandon, is refused.
        assert_eq!(leg.cancel(), Err(Refusal::Forbidden), "{name}");
        assert_eq!(leg.deadline(), Err(Refusal::Forbidden), "{name}");
        assert_eq!(leg.abandon(), Err(Refusal::Forbidden), "{name}");
        leg.torn_down(true).unwrap();
        durable.drain(&mut leg);
        assert_eq!(durable.finish, Some(finish), "{name}");
    }
}

#[test]
fn a_call_not_proven_gone_finishes_unknown_whatever_ended_it() {
    for (name, end, _) in endings() {
        let mut leg = ringing();
        drop(leg.take_durable());
        end(&mut leg).unwrap();
        leg.torn_down(false).unwrap();
        assert_eq!(
            finish_of(&mut leg),
            vec![Durable::Finish(Finish::Unknown)],
            "{name}"
        );
    }
}

#[test]
fn with_nothing_dialed_the_replace_finishes_at_once() {
    for (name, end, finish) in endings() {
        let mut durable = FakeDurable::default();
        let mut leg = leg_until(Stage::Submission);
        assert_eq!(end(&mut leg), Ok(Progress::Ended), "{name}");
        durable.drain(&mut leg);
        assert_eq!(durable.dial, None, "{name}");
        let expected = match finish {
            Finish::Failed { problem, .. } => Finish::Failed {
                stage: Stage::Allocation,
                problem,
            },
            other => other,
        };
        assert_eq!(durable.finish, Some(expected), "{name}");
        assert_eq!(
            leg.begin(&live(), &gate(), Stage::Submission),
            Err(Refusal::Forbidden)
        );
        // Before anything began, too.
        let mut leg = Leg::default();
        assert_eq!(end(&mut leg), Ok(Progress::Ended), "{name}");
        assert!(leg.finished());
        // A begun, unsettled allocation becomes uncertain.
        let mut leg = Leg::default();
        leg.begin(&live(), &gate(), Stage::Allocation).unwrap();
        assert_eq!(end(&mut leg), Ok(Progress::Ended), "{name}");
        assert_eq!(leg.status(Stage::Allocation), Some(Status::Uncertain));
    }
}

#[test]
fn a_deadline_after_answer_fails_expired_at_the_latest_step() {
    let mut leg = leg_until(Stage::Phase(Step::Activate));
    drop(leg.take_durable());
    assert!(matches!(
        deadline(&mut leg),
        Ok(Progress::TelephoneAbandoned { .. })
    ));
    assert_eq!(
        leg.status(Stage::Phase(Step::Attach)),
        Some(Status::Applied)
    );
    leg.torn_down(true).unwrap();
    assert_eq!(
        finish_of(&mut leg),
        vec![Durable::Finish(Finish::Failed {
            stage: Stage::Phase(Step::Attach),
            problem: FinishProblem::Expired
        })]
    );
}

#[test]
fn nothing_ends_a_replace_once_its_cut_began_or_it_finished() {
    for (name, end, _) in endings() {
        let mut leg = committing();
        let before = leg.clone();
        assert_eq!(end(&mut leg), Err(Refusal::Forbidden), "{name}");
        assert_eq!(leg, before);
        let mut leg = committing();
        leg.programme_staged().unwrap();
        leg.cut(published(CutRole::Observer)).unwrap();
        assert_eq!(end(&mut leg), Err(Refusal::Forbidden), "{name}");
        let mut leg = Leg::default();
        leg.begin(&live(), &gate(), Stage::Allocation).unwrap();
        leg.uncertain(Stage::Allocation).unwrap();
        assert_eq!(end(&mut leg), Err(Refusal::Forbidden), "{name}");
    }
}

#[test]
fn a_lost_leg_while_ending_keeps_the_ending() {
    for (name, end, finish) in endings() {
        let mut leg = ringing();
        drop(leg.take_durable());
        end(&mut leg).unwrap();
        assert_eq!(
            leg.event(&live(), &lost("op-1", "phone")),
            Ok(Some(Progress::TelephoneUncertain {
                stage: Stage::Submission
            })),
            "{name}"
        );
        assert_eq!(finish_of(&mut leg), vec![Durable::Finish(finish)], "{name}");
    }
}

#[test]
fn recovery_after_a_cancel_began_never_redials() {
    let mut durable = FakeDurable::default();
    let mut leg = ringing();
    durable.drain(&mut leg);
    leg.cancel().unwrap();
    durable.drain(&mut leg);
    // Crash before the teardown is proven.
    assert_eq!(
        recover(&durable.found()),
        Recovery {
            finish: Some(Finish::Unknown),
            teardown: Some("c1".into())
        }
    );
}

#[test]
fn no_step_begins_while_ending() {
    for (name, end, finish) in endings() {
        for upto in [
            Stage::Resources,
            Stage::Phase(Step::Activate),
            Stage::Commit,
        ] {
            let mut leg = leg_until(upto);
            drop(leg.take_durable());
            assert!(
                matches!(end(&mut leg), Ok(Progress::TelephoneAbandoned { .. })),
                "{name} {upto:?}"
            );
            let before = leg.clone();
            for stage in [upto, Stage::Phase(Step::Readiness), Stage::Commit] {
                assert_eq!(
                    leg.begin(&live(), &gate(), stage),
                    Err(Refusal::Forbidden),
                    "{name} {upto:?} {stage:?}"
                );
            }
            assert_eq!(leg, before, "{name} {upto:?}");
            assert_eq!(leg.take_durable(), vec![], "{name} {upto:?}");
            leg.torn_down(true).unwrap();
            let expected = match finish.clone() {
                Finish::Failed { problem, .. } => Finish::Failed {
                    stage: leg.steps.keys().next_back().copied().unwrap(),
                    problem,
                },
                other => other,
            };
            assert_eq!(
                finish_of(&mut leg),
                vec![Durable::Finish(expected)],
                "{name} {upto:?}"
            );
        }
    }
}

#[test]
fn no_step_begins_after_an_unpublished_cut_or_an_unproven_step() {
    let mut leg = committing();
    leg.event(&live(), &cut_result("op-1", CutOutcome::Unpublished))
        .unwrap();
    assert_eq!(
        leg.begin(&live(), &gate(), Stage::Commit),
        Err(Refusal::Forbidden)
    );
    let mut leg = leg_until(Stage::Resources);
    leg.begin(&live(), &gate(), Stage::Resources).unwrap();
    leg.uncertain(Stage::Resources).unwrap();
    assert_eq!(
        leg.begin(&live(), &gate(), Stage::Phase(Step::Attach)),
        Err(Refusal::Forbidden)
    );
}

#[test]
fn a_revocation_of_another_credential_or_replace_changes_nothing() {
    let mut leg = ringing();
    drop(leg.take_durable());
    let before = leg.clone();
    for event in [
        OwnerEvent::RouteRevoked {
            original: "op-1".into(),
            credential: "cred-other".into(),
        },
        OwnerEvent::RouteRevoked {
            original: "op-2".into(),
            credential: "cred-sip".into(),
        },
        OwnerEvent::Deadline {
            original: "op-2".into(),
        },
    ] {
        assert_eq!(leg.event(&live(), &event), Ok(None), "{event:?}");
    }
    assert_eq!(leg, before);
    let l = ReplaceLive {
        route: None,
        ..live()
    };
    assert_eq!(
        leg.event(
            &l,
            &OwnerEvent::RouteRevoked {
                original: "op-1".into(),
                credential: "cred-sip".into(),
            }
        ),
        Err(Refusal::Missing("route"))
    );
}

#[test]
fn durable_records_become_the_builders_durable_effects() {
    let effect = |d: Durable| d.effect("op-1");
    let dial = effect(Durable::BeginDial {
        revision: 4,
        call_id: "c1".into(),
    });
    assert_eq!(
        dial,
        MediaEffect::DialBegun {
            original: "op-1".into(),
            revision: 4,
            call_id: "c1".into()
        }
    );
    assert!(dial.is_durable());
    let cut = effect(Durable::BeginCut { revision: 5 });
    assert_eq!(
        cut,
        MediaEffect::CutBegun {
            original: "op-1".into(),
            revision: 5
        }
    );
    assert!(cut.is_durable());
    let failed = |stage, problem| {
        (
            Finish::Failed { stage, problem },
            FinishOutcome::Failed {
                stage: match stage {
                    Stage::Submission => "submission",
                    _ => "attach",
                }
                .into(),
                problem,
            },
        )
    };
    for (finish, outcome) in [
        (Finish::Interrupted, FinishOutcome::Interrupted),
        (Finish::Unknown, FinishOutcome::Unknown),
        (Finish::Cancelled, FinishOutcome::Cancelled),
        failed(Stage::Phase(Step::Attach), FinishProblem::Uncertain),
        failed(Stage::Submission, FinishProblem::Expired),
        failed(Stage::Submission, FinishProblem::CredentialRevoked),
        failed(Stage::Submission, FinishProblem::TargetLost),
        failed(Stage::Submission, FinishProblem::NotPublished),
    ] {
        assert_eq!(finish.outcome(), outcome, "{finish:?}");
        let e = effect(Durable::Finish(finish));
        assert!(e.is_durable());
        assert_eq!(
            e,
            MediaEffect::Finished {
                original: "op-1".into(),
                outcome
            }
        );
    }
    let committed = Finish::Committed {
        movement: Box::new(movement()),
        stream_revision: 5,
    };
    let FinishOutcome::Committed { result_json } = committed.outcome() else {
        panic!("committed maps to Committed");
    };
    let v: serde_json::Value = serde_json::from_str(&result_json).unwrap();
    assert_eq!(v["stream_revision"], 5);
    assert_eq!(v["operation_id"], "op");
    assert_eq!(v["candidate"], "sip-1");
    assert_eq!(v["membership_epoch"], 7);
    assert_eq!(v["confirmation"]["kind"], "media_only");
    let mut m = movement();
    m.confirmation = Confirmation::AnsweredDtmf { digits: "1".into() };
    let v: serde_json::Value = serde_json::from_str(&m.result_json(5)).unwrap();
    assert_eq!(v["confirmation"]["kind"], "answered_dtmf");
    assert_eq!(v["confirmation"]["digits"], "1");
}

#[test]
fn a_live_deadline_refusal_stays_expired() {
    assert_eq!(
        Refusal::from(crate::replace::live::LiveRefusal::Expired),
        Refusal::Expired
    );
    assert_eq!(
        Refusal::from(crate::replace::live::LiveRefusal::Stale),
        Refusal::Stale
    );
}

// ---- begin records gate the INVITE and the cut (validator finding) ------

fn dial(call_id: &str) -> Begun {
    Begun::Dial {
        revision: 4,
        call_id: call_id.into(),
    }
}

/// Counter: while the DialBegun record is unconfirmed no INVITE may go out:
/// the submission's report is refused, and only a committed record returns
/// [`Dispatch::Invite`], once.
#[test]
fn no_invite_before_the_dial_record_is_confirmed() {
    let mut leg = leg_until(Stage::Submission);
    leg.begin(&live(), &gate(), Stage::Submission).unwrap();
    assert!(leg.dial_pending() && !leg.invite_sent());
    assert_eq!(leg.submitted(&[call("c1")]), Err(Refusal::Forbidden));
    // A record for another call is not this dial's.
    assert_eq!(leg.recorded(&dial("c2"), true), Err(Refusal::Forbidden));
    assert_eq!(
        leg.recorded(&dial("c1"), true),
        Ok((
            Dispatch::Invite {
                call_id: "c1".into()
            },
            None
        ))
    );
    assert!(leg.invite_sent());
    assert_eq!(
        leg.recorded(&dial("c1"), true),
        Err(Refusal::Forbidden),
        "once"
    );
    assert!(leg.submitted(&[call("c1")]).is_ok());
}

/// Counter: a DialBegun record that failed sends nothing; the replace
/// finishes failed at the submission with nothing to tear down, and no
/// later report can make the INVITE count.
#[test]
fn a_failed_dial_record_sends_no_invite_and_finishes_failed() {
    let mut leg = leg_until(Stage::Submission);
    leg.begin(&live(), &gate(), Stage::Submission).unwrap();
    let _ = leg.take_durable();
    assert_eq!(
        leg.recorded(&dial("c1"), false),
        Ok((
            Dispatch::Nothing,
            Some(Progress::TelephoneUncertain {
                stage: Stage::Submission
            })
        ))
    );
    assert!(!leg.invite_sent());
    assert_eq!(
        leg.take_durable(),
        vec![Durable::Finish(Finish::Failed {
            stage: Stage::Submission,
            problem: FinishProblem::Uncertain
        })]
    );
    assert_eq!(leg.submitted(&[call("c1")]), Err(Refusal::Forbidden));
    assert_eq!(
        leg.abandon(),
        Err(Refusal::Forbidden),
        "nothing to tear down"
    );
}

/// A replace cancelled while its dial record is being written sends no
/// INVITE when the record commits; the call never existed, so it finishes
/// cancelled without a teardown.
#[test]
fn a_dial_recorded_after_a_cancel_sends_nothing() {
    let mut leg = leg_until(Stage::Submission);
    leg.begin(&live(), &gate(), Stage::Submission).unwrap();
    let _ = leg.take_durable();
    assert!(matches!(
        leg.cancel(),
        Ok(Progress::TelephoneAbandoned { .. })
    ));
    let (dispatch, _) = leg.recorded(&dial("c1"), true).unwrap();
    assert_eq!(dispatch, Dispatch::Nothing);
    assert!(!leg.invite_sent());
    assert_eq!(leg.take_durable(), vec![Durable::Finish(Finish::Cancelled)]);
}

/// Counter: while the CutBegun record is unconfirmed no cut happens: the
/// programme and the cut are refused. A failed record sends no cut, tears
/// the dialed call down and finishes failed `not_published` at the commit.
#[test]
fn no_cut_before_its_record_is_confirmed_and_none_after_it_failed() {
    let mut leg = leg_until(Stage::Commit);
    leg.begin(&live(), &gate(), Stage::Commit).unwrap();
    let _ = leg.take_durable();
    assert_eq!(leg.programme_staged(), Err(Refusal::Forbidden));
    assert_eq!(
        leg.cut(published(CutRole::Observer)),
        Err(Refusal::Forbidden)
    );
    let (dispatch, progress) = leg.recorded(&Begun::Cut { revision: 4 }, false).unwrap();
    assert_eq!(dispatch, Dispatch::Nothing);
    assert_eq!(
        progress,
        Some(Progress::TelephoneAbandoned {
            call_id: "c1".into()
        })
    );
    assert_eq!(leg.programme_staged(), Err(Refusal::Forbidden));
    assert_eq!(
        leg.cut(published(CutRole::Observer)),
        Err(Refusal::Forbidden)
    );
    assert_eq!(leg.take_durable(), vec![], "waits for the teardown");
    leg.torn_down(true).unwrap();
    assert_eq!(
        leg.take_durable(),
        vec![Durable::Finish(Finish::Failed {
            stage: Stage::Commit,
            problem: FinishProblem::NotPublished
        })]
    );
    // The confirmed path: the record returns the cut once.
    let mut leg = leg_until(Stage::Commit);
    leg.begin(&live(), &gate(), Stage::Commit).unwrap();
    assert_eq!(
        leg.recorded(&Begun::Cut { revision: 4 }, true),
        Ok((Dispatch::Cut, None))
    );
    assert_eq!(
        leg.recorded(&Begun::Cut { revision: 4 }, true),
        Err(Refusal::Forbidden)
    );
}
