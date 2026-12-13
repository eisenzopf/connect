use super::*;
use connect_session_runtime::binding::{
    CredentialId, DeviceId, IdentityId, KeyId, PreparationId, Resources, SubjectKind,
};
use connect_session_runtime::capacity::Budget;
use connect_session_runtime::connection::{EndpointId, RuntimeConnectionId};
use connect_session_runtime::telephony::{Direction, LegParent, Settlement};
use connect_session_runtime::{ConnectionId, OriginalId, ParticipantId, SessionId, TenantId};
use tokio::sync::mpsc::UnboundedSender as Tx;

pub(super) fn key(session: &str) -> SessionKey {
    SessionKey {
        tenant: TenantId::new("tnt_default").unwrap(),
        session: SessionId::new(session).unwrap(),
    }
}

fn spec(name: &str, parent: LegParent) -> LegSpec {
    LegSpec {
        connection: ConnectionId::new(format!("conn-{name}")).unwrap(),
        runtime_connection: RuntimeConnectionId::new(format!("core-{name}")).unwrap(),
        endpoint: EndpointId::new("phone").unwrap(),
        participant: ParticipantId::new("callee").unwrap(),
        call_id: CallId::new(name).unwrap(),
        parent,
        direction: Direction::Outbound,
        from_uri: "sip:connect@example.test".into(),
        to_uri: "tel:+14155550123".into(),
        deadline: 60_000,
    }
}

fn binding(credential: &str, expires: u64) -> Binding {
    Binding {
        tenant: TenantId::new("tnt_default").unwrap(),
        identity: IdentityId::new(format!("idn-{credential}")).unwrap(),
        credential: CredentialId::new(credential).unwrap(),
        key: KeyId::new(format!("key-{credential}")).unwrap(),
        device: DeviceId::new(format!("dev-{credential}")).unwrap(),
        source_expires_at: expires,
        resources: Resources::new([]).unwrap(),
        preparation: PreparationId::new(format!("prep-{credential}")).unwrap(),
    }
}

/// The phone endpoint credential and the route credential that dials.
pub(super) fn authority() -> LegAuthority {
    LegAuthority {
        tenant: TenantId::new("tnt_default").unwrap(),
        endpoint: binding("cred-phone", u64::MAX),
        route: Some(binding("cred-route", u64::MAX)),
    }
}

fn route_credential() -> Subject {
    Subject {
        tenant: TenantId::new("tnt_default").unwrap(),
        kind: SubjectKind::Credential(CredentialId::new("cred-route").unwrap()),
    }
}

fn limits(limit: u64) -> Limits {
    let budget = Budget {
        limit,
        consumed: 0,
        other: 0,
    };
    Limits {
        journal: budget,
        receipts: budget,
    }
}

pub(super) fn invitation(name: &str) -> LegSpec {
    spec(
        name,
        LegParent::Invitation {
            original: OriginalId::new("invite").unwrap(),
        },
    )
}

/// Durable writes in order, with a scripted outcome for effect begins.
struct Records {
    begin: DurableOutcome,
    written: Tx<Record>,
}

impl CallRecords for Records {
    fn write(&self, _session: &SessionKey, record: &Record) -> DurableOutcome {
        let _ = self.written.send(record.clone());
        match record {
            Record::EffectBegun { .. } => self.begin,
            _ => DurableOutcome::Committed,
        }
    }
}

struct Signals(Tx<TelephonyEffect>, Tx<TelephonyEffect>);

impl SipSignal for Signals {
    fn signal(&self, _session: &SessionKey, effect: TelephonyEffect) {
        let _ = self.0.send(effect);
    }
    fn ended(&self, _session: &SessionKey, effect: TelephonyEffect) {
        let _ = self.1.send(effect);
    }
}

pub(super) struct Harness {
    pub(super) host: Arc<SipLegHost>,
    pub(super) records: UnboundedReceiver<Record>,
    pub(super) signals: UnboundedReceiver<TelephonyEffect>,
    pub(super) endings: UnboundedReceiver<TelephonyEffect>,
    pub(super) stop: CancellationToken,
}

pub(super) fn harness(begin: DurableOutcome) -> Harness {
    harness_within(begin, limits(1_000))
}

fn harness_within(begin: DurableOutcome, limits: Limits) -> Harness {
    let (written, records) = unbounded_channel();
    let (sent, signals) = unbounded_channel();
    let (ends, endings) = unbounded_channel();
    let stop = CancellationToken::new();
    let host = SipLegHost::start(
        Arc::new(Records { begin, written }),
        Arc::new(Signals(sent, ends)),
        64,
        limits,
        stop.clone(),
    );
    Harness {
        host,
        records,
        signals,
        endings,
        stop,
    }
}

pub(super) async fn next<T>(rx: &mut UnboundedReceiver<T>) -> T {
    tokio::time::timeout(Duration::from_secs(5), rx.recv())
        .await
        .expect("in time")
        .expect("open")
}

#[tokio::test]
async fn the_invite_is_signalled_only_after_its_effect_committed() {
    let mut h = harness(DurableOutcome::Committed);
    let session = key("s1");
    h.host
        .place(&session, invitation("a"), &authority())
        .unwrap();
    assert!(matches!(
        next(&mut h.records).await,
        Record::EffectBegun { .. }
    ));
    assert!(matches!(
        next(&mut h.signals).await,
        TelephonyEffect::Invite { .. }
    ));
    assert_eq!(h.host.live(), 1);
    h.stop.cancel();
}

#[tokio::test]
async fn a_refused_or_unknown_begin_never_signals() {
    for begin in [DurableOutcome::Refused, DurableOutcome::Unknown] {
        let mut h = harness(begin);
        let session = key("s1");
        h.host
            .place(&session, invitation("a"), &authority())
            .unwrap();
        // The begin and, for unknown, its bounded retries.
        let _ = next(&mut h.records).await;
        let deadline = tokio::time::Instant::now() + Duration::from_millis(300);
        while tokio::time::Instant::now() < deadline {
            if let Ok(Some(effect)) =
                tokio::time::timeout(Duration::from_millis(50), h.signals.recv()).await
            {
                panic!("signalled after {begin:?}: {effect:?}");
            }
        }
        let expected = match begin {
            DurableOutcome::Refused => EndCause::Refused,
            _ => EndCause::Unknown,
        };
        // The caller learns now that the attempt failed.
        assert!(matches!(
            next(&mut h.endings).await,
            TelephonyEffect::Ended { cause, answered: false, .. } if cause == expected
        ));
        let view = h.host.get(&session, "a").unwrap();
        assert_eq!(view.phase, LegPhase::Ended(expected));
        assert_eq!(view.effect_settled, begin == DurableOutcome::Refused);
        assert_eq!(h.host.live(), 0, "the Call-ID leaves the index");
        h.stop.cancel();
    }
}

#[tokio::test]
async fn a_peer_bye_during_admission_settles_once_and_leaves_nothing_live() {
    let mut h = harness(DurableOutcome::Committed);
    let session = key("s1");
    h.host
        .place(&session, invitation("a"), &authority())
        .unwrap();
    let _ = next(&mut h.records).await;
    let _ = next(&mut h.signals).await;
    assert!(matches!(h.host.answered("a", "pcmu"), Report::Applied(_)));
    assert!(matches!(
        next(&mut h.records).await,
        Record::EffectSettled {
            settlement: Settlement::Confirmed,
            ..
        }
    ));
    assert!(matches!(
        next(&mut h.records).await,
        Record::CallAnswered { .. }
    ));
    // The phone hangs up before media is admitted.
    assert!(matches!(h.host.remote_ended("a"), Report::Applied(_)));
    assert!(matches!(
        next(&mut h.records).await,
        Record::CallEnded {
            reason: EndCause::Remote,
            ..
        }
    ));
    assert_eq!(h.host.live(), 0);
    // A retransmitted BYE and a late connect are absorbed.
    assert_eq!(h.host.remote_ended("a"), Report::Stale);
    assert_eq!(h.host.connected("a"), Report::Stale);
    assert!(h.signals.try_recv().is_err(), "no BYE back to the peer");
    h.stop.cancel();
}

#[tokio::test]
async fn a_consultation_leg_records_its_parent_call() {
    let mut h = harness(DurableOutcome::Committed);
    let session = key("s1");
    h.host
        .place(&session, invitation("root"), &authority())
        .unwrap();
    let _ = next(&mut h.records).await;
    let _ = next(&mut h.signals).await;
    let _ = h.host.answered("root", "pcmu");
    let _ = next(&mut h.records).await;
    let _ = next(&mut h.records).await;
    let consult = spec(
        "private",
        LegParent::Consultation {
            original: OriginalId::new("consult").unwrap(),
            parent_call: CallId::new("root").unwrap(),
        },
    );
    h.host.place(&session, consult, &authority()).unwrap();
    let _ = next(&mut h.records).await;
    let _ = next(&mut h.signals).await;
    let _ = h.host.answered("private", "pcmu");
    let _ = next(&mut h.records).await;
    match next(&mut h.records).await {
        Record::CallAnswered { parent_call, .. } => {
            assert_eq!(parent_call.as_ref().map(CallId::as_str), Some("root"))
        }
        other => panic!("{other:?}"),
    }
    h.stop.cancel();
}

#[tokio::test]
async fn one_call_id_belongs_to_one_session() {
    let h = harness(DurableOutcome::Committed);
    h.host
        .place(&key("s1"), invitation("a"), &authority())
        .unwrap();
    let mut other = invitation("a");
    other.connection = ConnectionId::new("conn-other").unwrap();
    assert_eq!(
        h.host.place(&key("s2"), other, &authority()),
        Err(Admission::Leg(LegError::Exists))
    );
    h.stop.cancel();
}

#[tokio::test]
async fn an_inbound_retransmit_is_absorbed_by_call_id() {
    let h = harness(DurableOutcome::Committed);
    let mut inbound = invitation("in");
    inbound.direction = Direction::Inbound;
    inbound.parent = LegParent::Inbound;
    assert_eq!(
        h.host
            .admit(&key("s1"), inbound.clone(), &authority())
            .unwrap(),
        InboundAdmit::Admitted
    );
    assert_eq!(
        h.host.admit(&key("s1"), inbound, &authority()).unwrap(),
        InboundAdmit::Retransmit(ConnectionId::new("conn-in").unwrap())
    );
    h.stop.cancel();
}

#[test]
fn the_switch_defaults_to_the_old_path() {
    assert_eq!(TelephonyPath::parse(None), TelephonyPath::Legacy);
    assert_eq!(TelephonyPath::parse(Some("legacy")), TelephonyPath::Legacy);
    assert_eq!(
        TelephonyPath::parse(Some("runtime")),
        TelephonyPath::Runtime
    );
}

/// Place, commit and answer one leg; returns after its answer records.
async fn answered_leg(h: &mut Harness, session: &SessionKey, name: &str) {
    h.host
        .place(session, invitation(name), &authority())
        .unwrap();
    let _ = next(&mut h.records).await;
    let _ = next(&mut h.signals).await;
    assert!(matches!(h.host.answered(name, "pcmu"), Report::Applied(_)));
    let _ = next(&mut h.records).await;
    let _ = next(&mut h.records).await;
}

#[tokio::test]
async fn revoking_the_route_credential_hangs_up_its_legs_with_revoked() {
    let mut h = harness(DurableOutcome::Committed);
    let session = key("s1");
    answered_leg(&mut h, &session, "a").await;
    assert_eq!(h.host.held(), (2, 1), "two bindings, one reservation");
    assert_eq!(h.host.revoke(route_credential(), h.host.now() + 60_000), 1);
    assert!(matches!(
        next(&mut h.signals).await,
        TelephonyEffect::Hangup { answered: true, .. }
    ));
    assert!(matches!(h.host.released("a", true), Report::Applied(_)));
    assert!(matches!(
        next(&mut h.records).await,
        Record::CallEnded {
            reason: EndCause::Revoked,
            ..
        }
    ));
    assert!(matches!(
        next(&mut h.endings).await,
        TelephonyEffect::Ended {
            cause: EndCause::Revoked,
            ..
        }
    ));
    assert_eq!(h.host.held(), (0, 0), "nothing outlives the leg");
    assert_eq!(h.host.live(), 0);
    // The revoked route places nothing new while its refusal window lasts.
    assert!(matches!(
        h.host.place(&session, invitation("b"), &authority()),
        Err(Admission::Authority(BindError::Revoked(_)))
    ));
    assert_eq!(h.host.held(), (0, 0));
    assert_eq!(h.host.live(), 0);
    assert!(h.records.try_recv().is_err(), "a refusal writes nothing");
    h.stop.cancel();
}

#[tokio::test]
async fn a_revocation_touches_only_the_legs_bound_to_it() {
    let mut h = harness(DurableOutcome::Committed);
    let session = key("s1");
    answered_leg(&mut h, &session, "a").await;
    let mut other = authority();
    other.route = Some(binding("cred-other-route", u64::MAX));
    other.endpoint = binding("cred-other-phone", u64::MAX);
    let mut spec = invitation("b");
    spec.connection = ConnectionId::new("conn-b2").unwrap();
    h.host.place(&session, spec, &other).unwrap();
    let _ = next(&mut h.records).await;
    let _ = next(&mut h.signals).await;
    assert_eq!(h.host.revoke(route_credential(), h.host.now() + 1), 1);
    assert!(matches!(
        next(&mut h.signals).await,
        TelephonyEffect::Hangup { call_id, .. } if call_id.as_str() == "a"
    ));
    assert!(h.signals.try_recv().is_err(), "leg b keeps its call");
    assert_eq!(
        h.host.get(&session, "b").unwrap().phase,
        LegPhase::Signalling
    );
    h.stop.cancel();
}

#[tokio::test]
async fn a_leg_over_capacity_is_refused_and_holds_nothing() {
    let mut h = harness_within(DurableOutcome::Committed, limits(0));
    let session = key("s1");
    assert!(matches!(
        h.host.place(&session, invitation("a"), &authority()),
        Err(Admission::Capacity(Refused::Limit { .. }))
    ));
    assert_eq!(h.host.held(), (0, 0));
    assert_eq!(h.host.live(), 0);
    assert!(h.records.try_recv().is_err(), "no effect begun, no INVITE");
    h.stop.cancel();
}

#[tokio::test]
async fn a_peer_bye_releases_the_reservation_and_the_bindings() {
    let mut h = harness(DurableOutcome::Committed);
    let session = key("s1");
    answered_leg(&mut h, &session, "a").await;
    assert!(matches!(h.host.remote_ended("a"), Report::Applied(_)));
    assert_eq!(h.host.held(), (0, 0));
    h.stop.cancel();
}

#[tokio::test]
async fn a_duplicate_call_id_never_releases_the_live_leg() {
    let h = harness(DurableOutcome::Committed);
    let session = key("s1");
    h.host
        .place(&session, invitation("a"), &authority())
        .unwrap();
    assert_eq!(
        h.host.place(&session, invitation("a"), &authority()),
        Err(Admission::Leg(LegError::Exists))
    );
    assert_eq!(h.host.live(), 1, "the live leg keeps its index entry");
    assert_eq!(h.host.held(), (2, 1), "and its bindings and reservation");
    h.stop.cancel();
}

#[tokio::test]
async fn an_expired_credential_lease_hangs_up_the_leg() {
    let mut h = harness(DurableOutcome::Committed);
    let session = key("s1");
    let mut short = authority();
    short.endpoint = binding("cred-phone", h.host.now() + 200);
    h.host.place(&session, invitation("a"), &short).unwrap();
    let _ = next(&mut h.records).await;
    let _ = next(&mut h.signals).await;
    assert!(matches!(
        next(&mut h.signals).await,
        TelephonyEffect::Hangup {
            answered: false,
            ..
        }
    ));
    h.stop.cancel();
}
