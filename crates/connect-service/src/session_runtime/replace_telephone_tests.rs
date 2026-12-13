//! E-d: the telephone leg over a fake SIP stack, and through the real
//! carriers and the real connect-durable writer. Counter-tests D1–D4.
#![allow(clippy::unwrap_used)]
use super::*;
use connect_media::replace::live::{
    ConnectionProjection, CurrentMembership, NativeMedia, Preparation, ReplaceContext, RouteActor,
    SessionProjection, SourceMedia, TelephoneReplacement,
};
use connect_protocol::connection_control::PreparedConnection;
use connect_protocol::membership::MemberView;
use connect_protocol::provisioning::IdentityKind;
use connect_protocol::session_control::SessionView;
use std::collections::BTreeMap;
use tokio::sync::mpsc;

const NOW: i64 = 1_000;
const OP: &str = "op-tel";
const CALL: &str = "call-1@pbx";

// ---- fixture: the snapshot the owner fills (E-c) -----------------------

fn route() -> LiveRoute {
    LiveRoute {
        route_ref: "route-a".into(),
        credential_scopes: vec!["sip_dial".into()],
        target_secret_ref: Some("route-a".into()),
        credential_id: "cred-sip".into(),
        identity_id: "route-owner".into(),
        recipients: BTreeSet::from(["idn-alice".to_owned(), "idn-bob".to_owned()]),
        expires_at: NOW + 60,
        sip_authority: "pbx.example".into(),
    }
}

fn context() -> ReplaceContext {
    ReplaceContext {
        operation_record_id: "rec-1".into(),
        conversation_id: "cnv".into(),
        session_id: "ses".into(),
        participant_id: "alice".into(),
        identity_id: "idn-alice".into(),
        membership_epoch: 1,
        role: "speaker".into(),
        source_connection_id: "laptop".into(),
        source_runtime_connection_id: "laptop-rt".into(),
        source_generation: 1,
        retained_connection_id: "bob".into(),
        retained_runtime_connection_id: "bob-rt".into(),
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

fn member_view(identity: &str) -> MemberView {
    MemberView {
        participant_id: "alice".into(),
        conversation_id: "cnv".into(),
        identity_id: identity.into(),
        kind: IdentityKind::Human,
        role: "speaker".into(),
        membership_epoch: 1,
        active: true,
        removal_reason: None,
    }
}

fn projection(identity: &str) -> SessionProjection {
    SessionProjection {
        session: SessionView {
            id: "ses".into(),
            conversation_id: "cnv".into(),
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
        actor: member_view(identity),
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
                conversation_id: "cnv".into(),
                session_id: "ses".into(),
                participant_id: "alice".into(),
                membership_epoch: 1,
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

fn preparation(context: ReplaceContext) -> Arc<Preparation> {
    Arc::new(Preparation {
        context,
        caller: projection("idn-alice"),
        source: SourceMedia::Native(Box::new(native("idn-alice"))),
        source_session: projection("idn-alice"),
        accepted_capabilities: serde_json::Value::Null,
        retained: native("idn-bob"),
        expires_at: NOW + 60,
    })
}

/// The fields E-c fills, laid over an owner snapshot (which keeps its own
/// original, revision and membership).
fn overlay(mut live: ReplaceLive, route: LiveRoute, context: ReplaceContext) -> ReplaceLive {
    let prepared = preparation(context.clone());
    live.leases
        .insert((LeaseKind::Preparation, live.original.clone()), 1);
    live.leases
        .insert((LeaseKind::SceneSnapshot, live.original.clone()), 1);
    live.context = Some(context);
    live.preparation = Some(prepared.clone());
    live.telephone_replacement = Some(Arc::new(TelephoneReplacement {
        source: prepared,
        route_actor: RouteActor {
            credential_id: route.credential_id.clone(),
            identity_id: route.identity_id.clone(),
            scopes: route.credential_scopes.clone(),
            expires_at: route.expires_at,
        },
        target_member: member_view("idn-alice"),
        destination: Some(route.destination("15551230000")),
        call_id: CALL.into(),
        candidate: Some("phone".into()),
        generation: Some(1),
        audio_codecs: BTreeSet::from(["pcmu".to_owned()]),
        expires_at: NOW + 60,
    }));
    live.route = Some(route);
    live
}

fn snapshot_with(route: LiveRoute, context: ReplaceContext) -> ReplaceLive {
    overlay(
        ReplaceLive {
            original: OP.into(),
            revision: 3,
            leases: BTreeMap::new(),
            membership: Some(CurrentMembership {
                participant_id: "alice".into(),
                membership_epoch: 1,
                presence: "present".into(),
                current: true,
            }),
            ..ReplaceLive::default()
        },
        route,
        context,
    )
}

fn snapshot() -> ReplaceLive {
    snapshot_with(route(), context())
}

// ---- fakes -------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Eq)]
enum Call {
    Allocate,
    Release,
    Invite(String),
    Teardown(String, String),
    Resources,
    Phase(Step),
    Cut,
}

/// The SIP stack as the leg sees it: every request is recorded and sent on
/// a channel, so tests wait for it instead of polling.
struct FakeSip {
    calls: Mutex<Vec<Call>>,
    tx: mpsc::UnboundedSender<Call>,
    /// Runs at each INVITE: what the durable writer held by then.
    at_invite: Mutex<Option<Box<dyn Fn() -> u64 + Send>>>,
    invited_after: Mutex<Vec<u64>>,
}

impl FakeSip {
    fn new() -> (Arc<Self>, mpsc::UnboundedReceiver<Call>) {
        let (tx, rx) = mpsc::unbounded_channel();
        (
            Arc::new(Self {
                calls: Mutex::new(Vec::new()),
                tx,
                at_invite: Mutex::new(None),
                invited_after: Mutex::new(Vec::new()),
            }),
            rx,
        )
    }
    fn calls(&self) -> Vec<Call> {
        self.calls.lock().unwrap().clone()
    }
    fn push(&self, call: Call) {
        self.calls.lock().unwrap().push(call.clone());
        let _ = self.tx.send(call);
    }
    fn invites(&self) -> usize {
        self.calls()
            .iter()
            .filter(|c| matches!(c, Call::Invite(_)))
            .count()
    }
}

impl SipLegs for FakeSip {
    fn allocate(&self, _original: &str, target: &c4::Target) -> Option<ExternalReference> {
        assert_eq!(target.destination, "sip:15551230000@pbx.example");
        self.push(Call::Allocate);
        Some(ExternalReference {
            kind: "sip.call-id".into(),
            value: CALL.into(),
        })
    }
    fn release(&self, _original: &str) {
        self.push(Call::Release);
    }
    fn invite(&self, _original: &str, call_id: &str) {
        if let Some(probe) = self.at_invite.lock().unwrap().as_ref() {
            self.invited_after.lock().unwrap().push(probe());
        }
        self.push(Call::Invite(call_id.into()));
    }
    fn teardown(&self, original: &str, call_id: &str) {
        self.push(Call::Teardown(original.into(), call_id.into()));
    }
    fn resources(&self, _original: &str) {
        self.push(Call::Resources);
    }
    fn phase(&self, _original: &str, step: Step) {
        self.push(Call::Phase(step));
    }
    fn cut(&self, _original: &str) {
        self.push(Call::Cut);
    }
}

/// The carriers as a completion sees them.
struct FakeHost {
    live: Mutex<ReplaceLive>,
    reports: Mutex<Vec<MediaEffect>>,
}

impl LegHost for FakeHost {
    fn live(&self, _original: &str) -> Option<(SlotRef, ReplaceLive)> {
        let directory = connect_session_runtime::Runtime::new(1, 4);
        let slot = directory
            .open(connect_session_runtime::SessionKey {
                tenant: connect_session_runtime::TenantId::new("tnt").unwrap(),
                session: connect_session_runtime::SessionId::new("ses").unwrap(),
            })
            .unwrap();
        Some((slot, self.live.lock().unwrap().clone()))
    }
    fn report(&self, _slot: SlotRef, effects: Vec<MediaEffect>) {
        self.reports.lock().unwrap().extend(effects);
    }
}

struct Unit {
    legs: Arc<TelephoneLegs<FakeSip>>,
    sip: Arc<FakeSip>,
    host: Arc<FakeHost>,
}

fn unit() -> Unit {
    let (sip, _rx) = FakeSip::new();
    let legs = TelephoneLegs::with_clock(sip.clone(), || NOW);
    let host = Arc::new(FakeHost {
        live: Mutex::new(snapshot()),
        reports: Mutex::new(Vec::new()),
    });
    let dyn_host: Arc<dyn LegHost> = host.clone();
    legs.set_host(Arc::downgrade(&dyn_host));
    // The FakeHost lives in `host`; the weak stays valid through it.
    std::mem::forget(dyn_host);
    Unit { legs, sip, host }
}

fn recorded(begun: Begun, recorded: bool) -> OwnerEvent {
    OwnerEvent::BeginRecorded {
        original: OP.into(),
        begun,
        recorded,
    }
}

fn dial_recorded(ok: bool) -> OwnerEvent {
    recorded(
        Begun::Dial {
            revision: 3,
            call_id: CALL.into(),
        },
        ok,
    )
}

fn finishes(effects: &[MediaEffect]) -> Vec<FinishOutcome> {
    effects
        .iter()
        .filter_map(|e| match e {
            MediaEffect::Finished { outcome, .. } => Some(outcome.clone()),
            _ => None,
        })
        .collect()
}

fn failed(stage: &str, problem: FinishProblem) -> FinishOutcome {
    FinishOutcome::Failed {
        stage: stage.into(),
        problem,
    }
}

/// A leg whose INVITE went out (allocation, recorded dial, INVITE).
fn dialed() -> Unit {
    let u = unit();
    let live = snapshot();
    let effects = u.legs.prepare(&live);
    assert!(effects.iter().any(|e| matches!(e,
        MediaEffect::DialBegun { call_id, .. } if call_id == CALL)));
    u.legs.event(&live, &dial_recorded(true));
    assert_eq!(u.sip.invites(), 1);
    u
}

// ---- D1: durable writes and the order of the dial -----------------------

/// D1: the dial's begin carries the Call-ID and is a durable effect; no
/// INVITE goes out until the record committed, and then exactly one.
/// Counter: a repeated record or prepare sends and allocates nothing more.
#[test]
fn d1_the_invite_waits_for_the_recorded_dial_begin_and_goes_once() {
    let u = unit();
    let live = snapshot();
    let effects = u.legs.prepare(&live);
    let durable: Vec<_> = effects.iter().filter(|e| e.is_durable()).collect();
    assert_eq!(
        durable,
        vec![&MediaEffect::DialBegun {
            original: OP.into(),
            revision: 3,
            call_id: CALL.into(),
        }],
        "only the dial's begin is durable so far"
    );
    assert_eq!(u.sip.calls(), vec![Call::Allocate], "nothing sent yet");
    let effects = u.legs.event(&live, &dial_recorded(true));
    assert!(effects.iter().all(|e| !e.is_durable()));
    assert_eq!(
        u.sip.calls(),
        vec![Call::Allocate, Call::Invite(CALL.into())]
    );
    // Counter: neither a duplicate record nor a second prepare repeats it.
    u.legs.event(&live, &dial_recorded(true));
    assert!(u.legs.prepare(&live).is_empty());
    assert_eq!(
        u.sip.calls(),
        vec![Call::Allocate, Call::Invite(CALL.into())]
    );
}

/// No INVITE when DialBegun fails to write: nothing was sent, so the leg
/// releases its dormant allocation and finishes failed at the submission.
#[test]
fn no_invite_when_the_dial_begin_fails_to_write() {
    let u = unit();
    let live = snapshot();
    u.legs.prepare(&live);
    let effects = u.legs.event(&live, &dial_recorded(false));
    assert_eq!(u.sip.invites(), 0, "no INVITE without the record");
    assert!(u.sip.calls().contains(&Call::Release));
    assert_eq!(
        finishes(&effects),
        vec![failed("submission", FinishProblem::Uncertain)]
    );
    // A late duplicate record cannot send it either.
    u.legs.event(&live, &dial_recorded(true));
    assert_eq!(u.sip.invites(), 0);
}

/// D1: the cut is sent only once its CutBegun committed; a cut whose
/// record failed is unpublished, the dialed call is torn down and the
/// finish waits for that teardown.
#[test]
fn d1_the_cut_waits_for_its_recorded_begin() {
    let u = dialed();
    let live = snapshot();
    // Walk the private steps through their completions.
    u.legs.submitted(
        OP,
        vec![ExternalReference {
            kind: "sip.call-id".into(),
            value: CALL.into(),
        }],
    );
    u.legs.resources_done(
        OP,
        Acceptance {
            codecs: BTreeSet::from(["pcmu".to_owned()]),
        },
        Some(ResourcesObservation {
            bindings: 1,
            controller_revision: 2,
            codec: "PCMU".into(),
            payload_type: Some(0),
            clock_rate_hz: 8000,
            channels: 1,
            stream_id: "s".into(),
            stream_generation: 1,
        }),
    );
    for step in [Step::Attach, Step::Activate, Step::Readiness] {
        u.legs.phase_done(OP, step, true);
    }
    assert!(u
        .host
        .reports
        .lock()
        .unwrap()
        .iter()
        .any(|e| matches!(e, MediaEffect::Prepared { .. })));
    let effects = u.legs.cut(&live);
    assert!(effects
        .iter()
        .any(|e| matches!(e, MediaEffect::CutBegun { revision: 3, .. })));
    assert!(!u.sip.calls().contains(&Call::Cut), "not before its record");
    // The record failed: no cut, the call is torn down, no finish yet.
    let effects = u
        .legs
        .event(&live, &recorded(Begun::Cut { revision: 3 }, false));
    assert!(!u.sip.calls().contains(&Call::Cut));
    assert!(u
        .sip
        .calls()
        .contains(&Call::Teardown(OP.into(), CALL.into())));
    assert!(finishes(&effects).is_empty(), "waits for the teardown");
    u.legs.torn_down(OP, true);
    assert_eq!(
        finishes(&u.host.reports.lock().unwrap()),
        vec![failed("commit", FinishProblem::NotPublished)]
    );
}

// ---- D1 cancel / D2 deadline and revocation as owner events --------------

/// D1: cancel while ringing tears the call down by its Call-ID and finishes
/// Cancelled once proven gone; unproven, Unknown. Counter: a cancel after
/// the cut began tears nothing down and writes no finish.
#[test]
fn d1_cancel_tears_down_by_call_id_and_finishes_cancelled_only_when_proven() {
    let u = dialed();
    let live = snapshot();
    let effects = u.legs.settle(&live, &ReceiptState::Cancelled).unwrap();
    assert!(finishes(&effects).is_empty());
    assert!(u
        .sip
        .calls()
        .contains(&Call::Teardown(OP.into(), CALL.into())));
    u.legs.torn_down(OP, true);
    assert_eq!(
        finishes(&u.host.reports.lock().unwrap()),
        vec![FinishOutcome::Cancelled]
    );

    let u = dialed();
    u.legs.settle(&live, &ReceiptState::Cancelled).unwrap();
    u.legs.torn_down(OP, false);
    assert_eq!(
        finishes(&u.host.reports.lock().unwrap()),
        vec![FinishOutcome::Unknown],
        "a call not proven gone is Unknown"
    );

    // Counter: nothing dialed yet -> Cancelled at once, no teardown.
    let u = unit();
    let effects = u.legs.settle(&live, &ReceiptState::Cancelled);
    assert_eq!(effects, None, "no leg: the owner writes its own finish");
}

/// D2: the deadline arrives as an owner event. After the dial it finishes
/// expired only when the teardown proved the call gone (stored
/// `ExpiredAfterTeardown`); otherwise Unknown. Through G5's typed mapping:
/// the finish is Failed/expired or the Unknown close-out, never a guess.
#[test]
fn d2_the_deadline_finishes_expired_only_after_a_proven_teardown() {
    use crate::session_runtime::replace_finish::{CloseOut, StoredFinish};
    let live = snapshot();
    let u = dialed();
    u.legs.settle(&live, &ReceiptState::Expired).unwrap();
    assert!(u
        .sip
        .calls()
        .contains(&Call::Teardown(OP.into(), CALL.into())));
    u.legs.torn_down(OP, true);
    let done = finishes(&u.host.reports.lock().unwrap());
    assert_eq!(done, vec![failed("submission", FinishProblem::Expired)]);
    assert!(StoredFinish::of(&done[0]).is_ok());

    let u = dialed();
    u.legs.event(
        &live,
        &OwnerEvent::Deadline {
            original: OP.into(),
        },
    );
    u.legs.torn_down(OP, false);
    let done = finishes(&u.host.reports.lock().unwrap());
    assert_eq!(done, vec![FinishOutcome::Unknown]);
    assert_eq!(StoredFinish::of(&done[0]), Err(CloseOut::Unknown));
}

/// The route credential's revocation reaches every leg on it as
/// [`OwnerEvent::RouteRevoked`] and tears the call down; another
/// credential's revocation changes nothing.
#[test]
fn a_revoked_route_credential_tears_down_its_legs_only() {
    let u = dialed();
    u.legs.route_revoked("cred-other");
    assert!(!u
        .sip
        .calls()
        .iter()
        .any(|c| matches!(c, Call::Teardown(..))));
    u.legs.route_revoked("cred-sip");
    assert!(u
        .sip
        .calls()
        .contains(&Call::Teardown(OP.into(), CALL.into())));
    u.legs.torn_down(OP, true);
    assert_eq!(
        finishes(&u.host.reports.lock().unwrap()),
        vec![failed("submission", FinishProblem::CredentialRevoked)]
    );
}

// ---- D2 / D3: the route ------------------------------------------------

fn actor(operations: &[&str], recipients: &[&str], expires_at: i64) -> connect_store::Actor {
    connect_store::Actor {
        credential_id: "cred-sip".into(),
        identity_id: "route-owner".into(),
        scope: connect_store::Scope {
            operations: operations.iter().map(|s| (*s).into()).collect(),
            recipients: recipients.iter().map(|s| (*s).into()).collect(),
        },
        expires_at,
    }
}

/// D2: the route carries the credential's subject, recipients, expiry and
/// the policy's SIP authority. Counter: each one wrong refuses before any
/// allocation or dial.
#[test]
fn d2_the_live_route_carries_subject_recipients_expiry_and_authority() {
    let secret = Some("route-a".to_owned());
    let good = live_route(
        "route-a",
        "pbx.example",
        &actor(&["sip_dial"], &["idn-alice", "idn-bob"], NOW + 60),
        secret.clone(),
    );
    assert_eq!(good.identity_id, "route-owner");
    assert!(good.permits_recipient("route-owner"), "its own subject");
    assert_eq!(good.destination("1"), "sip:1@pbx.example");
    let u = unit();
    assert!(!u
        .legs
        .prepare(&snapshot_with(good.clone(), context()))
        .is_empty());
    assert_eq!(u.sip.calls(), vec![Call::Allocate]);
    // A wildcard scope reaches every recipient and dials, as Actor did.
    let operator = live_route(
        "route-a",
        "pbx.example",
        &actor(&["*"], &["*"], NOW + 60),
        secret.clone(),
    );
    assert!(operator.authorizes_transfer() && operator.permits_recipient("idn-bob"));

    let cases: Vec<(&str, LiveRoute, ReplaceContext)> = vec![
        (
            "another subject",
            LiveRoute {
                identity_id: "mallory".into(),
                ..good.clone()
            },
            context(),
        ),
        (
            "retained recipient missing",
            live_route(
                "route-a",
                "pbx.example",
                &actor(&["sip_dial"], &["idn-alice"], NOW + 60),
                secret.clone(),
            ),
            context(),
        ),
        (
            "expired credential",
            live_route(
                "route-a",
                "pbx.example",
                &actor(&["sip_dial"], &["idn-alice", "idn-bob"], NOW),
                secret.clone(),
            ),
            context(),
        ),
    ];
    for (name, route, context) in cases {
        let u = unit();
        let effects = u.legs.prepare(&snapshot_with(route, context));
        assert_eq!(
            finishes(&effects),
            vec![failed("allocation", FinishProblem::Forbidden)],
            "{name}"
        );
        assert!(u.sip.calls().is_empty(), "{name}: nothing allocated");
    }
}

/// D3: transfer authorization is unchanged: the route credential holds
/// `sip_dial` and the target's secret reference names this route. Counter:
/// either missing refuses before any allocation or dial.
#[test]
fn d3_a_transfer_needs_sip_dial_and_the_target_secret_naming_the_route() {
    let without_dial = live_route(
        "route-a",
        "pbx.example",
        &actor(&["sip_answer"], &["idn-alice", "idn-bob"], NOW + 60),
        Some("route-a".into()),
    );
    let other_secret = ReplaceContext {
        target_secret_ref: Some("route-b".into()),
        ..context()
    };
    let other_route = LiveRoute {
        target_secret_ref: Some("route-b".into()),
        ..route()
    };
    for (name, route, context) in [
        ("no sip_dial", without_dial, context()),
        ("secret names another route", other_route, other_secret),
    ] {
        let u = unit();
        let effects = u.legs.prepare(&snapshot_with(route, context));
        assert_eq!(
            finishes(&effects),
            vec![failed("allocation", FinishProblem::Forbidden)],
            "{name}"
        );
        assert!(u.sip.calls().is_empty(), "{name}");
        assert!(!effects
            .iter()
            .any(|e| matches!(e, MediaEffect::DialBegun { .. })));
    }
}

// ---- D4: restart -------------------------------------------------------

/// D4: a restart with a begun dial closes the replace Unknown and tears
/// the call down by the Call-ID the dial's begin recorded (CANCEL while
/// ringing, BYE once established). Nothing is allocated or dialed again.
/// Through the real connect-durable writer and start-up recovery.
#[test]
fn d4_a_restart_with_a_begun_dial_tears_down_by_call_id_and_never_redials() {
    use crate::session_runtime::durable_binding::{DurableBinding, JournalWriter};
    use crate::session_runtime::durable_sink::{
        Accept, AcceptRecord, DurableError, DurableSink, ExternalAttempt, OperationKey,
    };
    use connect_durable as durable;
    struct NoJournal;
    impl JournalWriter for NoJournal {
        fn append(&self, _: &[connect_store::RuntimeJournalEntry]) -> Result<(), DurableError> {
            Ok(())
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state.sqlite");
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let open = |epoch| {
        Arc::new(
            durable::Durable::open(
                &path,
                crate::session_runtime::durable_open::test_config(epoch),
            )
            .unwrap(),
        )
    };
    {
        let durable = open(1);
        crate::session_runtime::durable_open::test_provision(&durable, &runtime);
        let sink = DurableBinding::new(
            durable.clone(),
            Arc::new(NoJournal),
            runtime.handle().clone(),
        );
        let record = AcceptRecord {
            key: OperationKey {
                tenant: "tnt".into(),
                owner: "idn".into(),
                operation: OP.into(),
                keys: crate::session_runtime::durable_open::TEST_KEYS,
            },
            command_type: "connection.replace",
            digest: "0000000000000000000000000000000000000000000000000000000000000001".into(),
            conversation: "cnv".into(),
            session: "ses".into(),
            terminal_reserve: 2,
            expires_at: None,
        };
        let Accept::New(accepted) = sink.accept(&record).unwrap() else {
            panic!("new")
        };
        // What the carriers write for the leg's DialBegun.
        sink.begin_external(
            &accepted,
            &ExternalAttempt {
                id: format!("{OP}:dial:{CALL}"),
                provider: "sip-invite",
                idempotency_key: CALL.into(),
            },
        )
        .unwrap();
        drop(sink);
        Arc::try_unwrap(durable).ok().unwrap().close();
    }
    let durable = open(2);
    let recovered = runtime
        .block_on(super::super::replace_recovery::recover_unfinished(
            &durable, 0,
        ))
        .unwrap();
    let stored = crate::session_runtime::durable_open::test_stored(&durable, &runtime, OP);
    assert_eq!(stored.state, durable::OperationState::Unknown);
    let (sip, _rx) = FakeSip::new();
    let legs = TelephoneLegs::with_clock(sip.clone(), || NOW);
    legs.recovered(&recovered.teardown);
    assert_eq!(
        sip.calls(),
        vec![Call::Teardown(OP.into(), CALL.into())],
        "one teardown by the recorded Call-ID, no allocation, no INVITE"
    );
    assert!(
        !legs.holds(OP),
        "a recovered replace has no live leg to redial"
    );
}

// ---- through the real carriers -----------------------------------------

mod carriers {
    use super::*;
    use crate::session_runtime::durable_sink::{
        Accept, AcceptRecord, AcceptedRef, DurableError, DurableRecord, DurableSink,
        ExternalAttempt, Finish, JournalNote, MemorySink, OperationKey,
    };
    use crate::session_runtime::replace::{
        FixedBudgets, FreshAuthority, ReplaceCarriers, ReplaceGrant, ReplaceSubmit, Replacer,
    };
    use crate::session_runtime::SessionRuntime;
    use connect_session_runtime::capacity::Budget;
    use connect_session_runtime::{
        ConnectionId, CutPlan, Direction, Effect, ParticipantId, SessionId, SessionKey, TenantId,
        TrackId, TrackKey,
    };
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;
    use tokio_util::sync::CancellationToken;

    #[derive(Default)]
    struct Sink {
        memory: MemorySink,
        fail_begins: AtomicBool,
        finished: tokio::sync::Notify,
    }
    impl DurableSink for Sink {
        fn stored(&self, key: &OperationKey) -> Result<Option<DurableRecord>, DurableError> {
            self.memory.stored(key)
        }
        fn accept(&self, record: &AcceptRecord) -> Result<Accept, DurableError> {
            self.memory.accept(record)
        }
        fn begin_external(
            &self,
            a: &AcceptedRef,
            attempt: &ExternalAttempt,
        ) -> Result<(), DurableError> {
            if self.fail_begins.load(Ordering::Acquire) {
                return Err(DurableError::Refused);
            }
            self.memory.begin_external(a, attempt)
        }
        fn finish(
            &self,
            a: &AcceptedRef,
            outcome: &Finish,
            journal: &[JournalNote],
        ) -> Result<DurableRecord, DurableError> {
            let done = self.memory.finish(a, outcome, journal);
            self.finished.notify_one();
            done
        }
    }

    /// The service's telephone routing with E-c's fields laid over the
    /// owner's snapshot.
    struct Media(Arc<TelephoneLegs<FakeSip>>);
    impl Media {
        fn live(&self, live: &ReplaceLive) -> ReplaceLive {
            overlay(live.clone(), route(), context())
        }
    }
    impl ReplaceMedia for Media {
        fn media(&self, _: SlotRef, effect: Effect, live: &ReplaceLive) -> Vec<MediaEffect> {
            match effect {
                Effect::Prepare { .. } => self.0.prepare(&self.live(live)),
                _ => Vec::new(),
            }
        }
        fn cut(&self, _: SlotRef, _: CutPlan, live: &ReplaceLive) -> Vec<MediaEffect> {
            self.0.cut(&self.live(live))
        }
        fn notice(&self, _: SlotRef, _: Effect, _: &ReplaceLive) -> Vec<MediaEffect> {
            Vec::new()
        }
        fn event(&self, _: SlotRef, event: OwnerEvent, live: &ReplaceLive) -> Vec<MediaEffect> {
            self.0.event(&self.live(live), &event)
        }
        fn settle(
            &self,
            _: SlotRef,
            state: &ReceiptState,
            live: &ReplaceLive,
        ) -> Option<Vec<MediaEffect>> {
            self.0.settle(&self.live(live), state)
        }
    }
    use connect_media::replace::ReplaceMedia;

    struct Fresh;
    impl FreshAuthority for Fresh {
        fn still_authorized(&self, _: &str) -> bool {
            true
        }
    }

    struct Rig {
        replacer: Replacer<Sink, Media>,
        sink: Arc<Sink>,
        sip: Arc<FakeSip>,
        rx: mpsc::UnboundedReceiver<Call>,
        slot: SlotRef,
        stop: CancellationToken,
    }

    const KEYS: crate::session_runtime::durable_sink::DurableKeys =
        crate::session_runtime::durable_sink::DurableKeys {
            tenant: 3,
            principal: 5,
        };

    fn audio(direction: Direction) -> TrackKey {
        TrackKey {
            track: TrackId::new("audio").unwrap(),
            direction,
        }
    }

    fn rig(fail_begins: bool) -> Rig {
        let sink = Arc::new(Sink::default());
        sink.fail_begins.store(fail_begins, Ordering::Release);
        let (sip, rx) = FakeSip::new();
        let probe = sink.clone();
        *sip.at_invite.lock().unwrap() =
            Some(Box::new(move || probe.memory.writes().externals as u64));
        let legs = TelephoneLegs::with_clock(sip.clone(), || NOW);
        let budget = Budget {
            limit: 1_000,
            consumed: 0,
            other: 0,
        };
        let carriers = ReplaceCarriers::new(
            sink.clone(),
            Arc::new(Media(legs.clone())),
            Arc::new(Fresh),
            Arc::new(FixedBudgets {
                journal: budget,
                receipts: budget,
            }),
        );
        let host: Arc<dyn LegHost> = carriers.clone();
        legs.set_host(Arc::downgrade(&host));
        let stop = CancellationToken::new();
        let owner = SessionRuntime::start(4, 64, carriers.clone(), stop.clone());
        let replacer = Replacer::new(owner, carriers);
        let slot = replacer
            .owner()
            .open(SessionKey {
                tenant: TenantId::new("tnt").unwrap(),
                session: SessionId::new("ses").unwrap(),
            })
            .unwrap();
        replacer
            .owner()
            .turn(slot, |s| {
                s.project_permit(&ParticipantId::new("alice").unwrap(), 1)
                    .unwrap();
                s.attach(
                    ConnectionId::new("laptop").unwrap(),
                    ParticipantId::new("alice").unwrap(),
                )
                .unwrap();
                ((), Vec::new())
            })
            .unwrap();
        Rig {
            replacer,
            sink,
            sip,
            rx,
            slot,
            stop,
        }
    }

    fn submit(r: &Rig) {
        let grant = ReplaceGrant {
            credential: "cred".into(),
            identity: "idn-alice".into(),
            may_replace: true,
            participant_identity: "idn-alice".into(),
            target_identity: "idn-alice".into(),
            revocable_elsewhere: false,
            keys: KEYS,
        };
        let submit = ReplaceSubmit {
            key: OperationKey {
                tenant: "tnt".into(),
                owner: "idn-alice".into(),
                operation: OP.into(),
                keys: KEYS,
            },
            digest: "digest".into(),
            conversation: "cnv".into(),
            session: "ses".into(),
            participant: ParticipantId::new("alice").unwrap(),
            old: ConnectionId::new("laptop").unwrap(),
            new: ConnectionId::new("phone").unwrap(),
            required: vec![audio(Direction::Receive), audio(Direction::Send)],
            within: 60_000,
            recipients: vec!["idn-alice".into()],
            named: Default::default(),
        };
        r.replacer.submit(r.slot, &grant, submit).unwrap();
    }

    async fn next(r: &mut Rig) -> Call {
        tokio::time::timeout(Duration::from_secs(5), r.rx.recv())
            .await
            .expect("a SIP request")
            .unwrap()
    }

    /// Through the owner, the carriers' durable lane and the begin record:
    /// the INVITE goes out only after the dial's begin (with its Call-ID)
    /// was written, and exactly one is written.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_owner_dials_only_after_the_carriers_recorded_the_dial() {
        let mut r = rig(false);
        submit(&r);
        assert_eq!(next(&mut r).await, Call::Allocate);
        assert_eq!(next(&mut r).await, Call::Invite(CALL.into()));
        assert_eq!(
            *r.sip.invited_after.lock().unwrap(),
            vec![1],
            "the dial's begin was written before the INVITE"
        );
        assert_eq!(r.sink.memory.writes().externals, 1);
        r.stop.cancel();
    }

    /// No INVITE when DialBegun fails to write, through the real carriers:
    /// the replace finishes failed from the leg's own finish.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn no_invite_when_the_carriers_cannot_record_the_dial() {
        let mut r = rig(true);
        submit(&r);
        assert_eq!(next(&mut r).await, Call::Allocate);
        assert_eq!(next(&mut r).await, Call::Release);
        // The finish is written on the lane after the refused begin.
        tokio::time::timeout(Duration::from_secs(5), r.sink.finished.notified())
            .await
            .expect("the leg's finish");
        let finished = r
            .sink
            .memory
            .record(&OperationKey {
                tenant: "tnt".into(),
                owner: "idn-alice".into(),
                operation: OP.into(),
                keys: KEYS,
            })
            .expect("finished");
        assert_eq!(
            finished.outcome,
            Some(Finish::Failed {
                problem: FinishProblem::Uncertain
            })
        );
        assert_eq!(r.sip.invites(), 0, "no INVITE");
        assert_eq!(r.sink.memory.writes().externals, 0);
        r.stop.cancel();
    }
}
