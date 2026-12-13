use super::*;
use connect_session_runtime::connection::{EndpointId, RuntimeConnectionId};
use connect_session_runtime::telephony::{Direction, LegParent, Settlement};
use connect_session_runtime::{ConnectionId, OriginalId, ParticipantId, SessionId, TenantId};
use tokio::sync::mpsc::UnboundedSender as Tx;

fn key(session: &str) -> SessionKey {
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

fn invitation(name: &str) -> LegSpec {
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

struct Signals(Tx<TelephonyEffect>);

impl SipSignal for Signals {
    fn signal(&self, _session: &SessionKey, effect: TelephonyEffect) {
        let _ = self.0.send(effect);
    }
}

struct Harness {
    host: Arc<SipLegHost>,
    records: UnboundedReceiver<Record>,
    signals: UnboundedReceiver<TelephonyEffect>,
    stop: CancellationToken,
}

fn harness(begin: DurableOutcome) -> Harness {
    let (written, records) = unbounded_channel();
    let (sent, signals) = unbounded_channel();
    let stop = CancellationToken::new();
    let host = SipLegHost::start(
        Arc::new(Records { begin, written }),
        Arc::new(Signals(sent)),
        64,
        stop.clone(),
    );
    Harness {
        host,
        records,
        signals,
        stop,
    }
}

async fn next<T>(rx: &mut UnboundedReceiver<T>) -> T {
    tokio::time::timeout(Duration::from_secs(5), rx.recv())
        .await
        .expect("in time")
        .expect("open")
}

#[tokio::test]
async fn the_invite_is_signalled_only_after_its_effect_committed() {
    let mut h = harness(DurableOutcome::Committed);
    let session = key("s1");
    h.host.place(&session, invitation("a")).unwrap();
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
        h.host.place(&session, invitation("a")).unwrap();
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
        let view = h.host.get(&session, "a").unwrap();
        assert!(matches!(view.phase, LegPhase::Ended(EndCause::Refused)));
        assert_eq!(h.host.live(), 0, "the Call-ID leaves the index");
        h.stop.cancel();
    }
}

#[tokio::test]
async fn a_peer_bye_during_admission_settles_once_and_leaves_nothing_live() {
    let mut h = harness(DurableOutcome::Committed);
    let session = key("s1");
    h.host.place(&session, invitation("a")).unwrap();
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
    h.host.place(&session, invitation("root")).unwrap();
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
    h.host.place(&session, consult).unwrap();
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
    h.host.place(&key("s1"), invitation("a")).unwrap();
    let mut other = invitation("a");
    other.connection = ConnectionId::new("conn-other").unwrap();
    assert_eq!(h.host.place(&key("s2"), other), Err(LegError::Exists));
    h.stop.cancel();
}

#[tokio::test]
async fn an_inbound_retransmit_is_absorbed_by_call_id() {
    let h = harness(DurableOutcome::Committed);
    let mut inbound = invitation("in");
    inbound.direction = Direction::Inbound;
    inbound.parent = LegParent::Inbound;
    assert_eq!(
        h.host.admit(&key("s1"), inbound.clone()).unwrap(),
        InboundAdmit::Admitted
    );
    assert_eq!(
        h.host.admit(&key("s1"), inbound).unwrap(),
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
