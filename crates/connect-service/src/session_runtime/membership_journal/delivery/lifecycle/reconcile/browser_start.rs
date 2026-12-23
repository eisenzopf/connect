//! Which approved YAML transition starts a Session, by its last real flow.
use super::*;

fn call(transports: &[(&str, &str, i64)]) -> (Snapshot, SessionSnapshot) {
    let (mut snapshot, mut view) = example_appearance();
    snapshot.started = false;
    view.state = "accepted".into();
    let member = snapshot.members.remove(0);
    let flow = snapshot.flows.remove(0);
    snapshot.accepted.clear();
    for (n, (participant, transport, at)) in transports.iter().enumerate() {
        let mut member = member.clone();
        member.identity = format!("identity-{participant}");
        member.participant = (*participant).into();
        member.principal = n as i64 + 1;
        snapshot.accepted.insert(
            member.participant.clone(),
            Accepted {
                epoch: member.epoch,
                role: "participant".into(),
                display_name: (*participant).into(),
            },
        );
        snapshot.members.push(member);
        let mut flow = (*flow).clone();
        flow.at = *at;
        flow.connection = SessionActiveConnection {
            connid: format!("connection-{n}"),
            participant_id: (*participant).into(),
            transport: (*transport).into(),
        };
        snapshot.flows.push(Arc::new(flow));
    }
    (snapshot, view)
}
fn started(snapshot: &Snapshot, view: &SessionSnapshot) -> Vec<SessionStarted> {
    snapshot
        .changes(view, 9000)
        .unwrap()
        .into_iter()
        .filter_map(|e| match e.data {
            JournalData::SessionStarted(v) => Some(v),
            _ => None,
        })
        .collect()
}

#[test]
fn a_browser_only_call_starts_once_through_the_public_connection_rule() {
    let (mut snapshot, view) = call(&[
        ("agent", "websocket+webrtc", 3000),
        ("customer", "websocket+webrtc", 4000),
    ]);
    assert_eq!(start_event(&snapshot.flows), Event::PublicConnectionReady);
    let rows = started(&snapshot, &view);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].active_connections.len(), 2);
    // One browser hearing nothing yet leaves the call waiting.
    let silent = snapshot.flows.pop().unwrap();
    assert!(started(&snapshot, &view).is_empty());
    snapshot.flows.push(silent);
    snapshot.started = true;
    assert!(started(&snapshot, &view).is_empty());
}

#[test]
fn a_mixed_call_starts_through_the_rule_of_the_flow_that_completed_it() {
    for (browser, app, event) in [
        (4000, 3000, Event::PublicConnectionReady),
        (3000, 4000, Event::NativeFlowObserved),
    ] {
        for native in ["quic", "webtransport"] {
            let (snapshot, view) = call(&[
                ("agent", "websocket+webrtc", browser),
                ("customer", native, app),
            ]);
            assert_eq!(start_event(&snapshot.flows), event);
            assert_eq!(started(&snapshot, &view).len(), 1);
        }
    }
    let (phone, view) = call(&[
        ("agent", "websocket+webrtc", 3000),
        ("customer", "sip-interop", 4000),
    ]);
    assert_eq!(start_event(&phone.flows), Event::PublicConnectionReady);
    assert_eq!(started(&phone, &view).len(), 1);
}
