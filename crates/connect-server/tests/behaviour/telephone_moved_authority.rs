//! TX-019 / JRN-049. Cross the physical registration or revoke a route at a
//! real delivery boundary. Read only the sealed facts of this test installation.
use super::*;

const LIMIT: Duration = Duration::from_secs(5);

// Never strand a prepared worker if a boundary assertion fails.
struct Release(std::sync::Arc<ToneGate>);
impl Drop for Release {
    fn drop(&mut self) {
        self.0.release();
    }
}

async fn send(m: &mut Moved, operation: &str) -> OperationUpdated {
    let scope = CommandScope {
        conversation_id: Some(m.call.cid.clone()),
        session_id: Some(SESSION.into()),
        connection_id: Some(REMOTE.into()),
        operation_id: Some(operation.into()),
        expected_revision: None,
    };
    m.call
        .remote
        .client
        .send_native_dtmf(scope, "5", 100, "info")
        .await
        .unwrap()
}

async fn settled(m: &Moved, operation: &str, count: usize) -> Vec<Value> {
    let store = &m.host.server().store;
    let progress = store.signal_progress_for_test();
    tokio::time::timeout(LIMIT, async {
        loop {
            let before = progress.generation();
            let facts = store.signal_facts_for_test(store.path(), operation);
            if facts.iter().filter(|f| f.get("Outcome").is_some()).count() >= count {
                return facts;
            }
            progress.after(before).await;
        }
    })
    .await
    .expect("missing signal settlement")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn submitted_info_survives_route_revocation_but_the_next_tone_is_refused() {
    let mut m = Moved::new().await;
    let gate = stop_tones(&m, ToneStop::GatewaySettling);
    let release = Release(gate.clone());
    let id = "tone-before-route-revocation";
    let accepted = send(&mut m, id).await;
    assert_eq!(state_of(&accepted), "preparing");
    tokio::time::timeout(LIMIT, gate.met(1))
        .await
        .expect("INFO submitted");
    assert!(m.route.phone.wait_for(Method::Info, LIMIT).await);
    let store = m.host.server().store.clone();
    let before = store.signal_facts_for_test(store.path(), id);
    assert_eq!(before.len(), 2);
    let targets = before[0]["Open"]["targets"].as_object().unwrap();
    assert_eq!(targets.len(), 1);
    let (record, phone) = targets.iter().next().unwrap();
    assert_eq!(phone["kind"], "sip-established");
    assert_eq!(phone["connection_id"], m.phone);
    assert_eq!(before[1]["Start"]["target"].as_str(), Some(record.as_str()));
    assert_eq!(before[1]["Start"]["channel"], "sip-info");
    tokio::time::timeout(LIMIT, m.host.revoke(&m.route.route_token))
        .await
        .expect("no reader left after IO");
    assert!(store.authenticate(&m.route.route_token).is_err());
    assert!(store.signal_facts_for_test(store.path(), id) == before);
    drop(release);

    let after = settled(&m, id, 1).await;
    assert_eq!(after.len(), 3);
    assert!(after.starts_with(&before));
    assert_eq!(
        after[2]["Outcome"]["target"].as_str(),
        Some(record.as_str())
    );
    assert_eq!(after[2]["Outcome"]["disposition"], "local_submitted");
    assert_eq!(
        store
            .replay_signal_for_test(store.path(), id)
            .state
            .as_str(),
        "completed"
    );

    assert!(m.route.phone.wait_for(Method::Bye, LIMIT).await);
    let mut reader =
        CanonicalHttpClient::open(m.host.http_config(&m.call.remote_config.credential))
            .await
            .unwrap();
    let done = reader
        .operation_get(
            id,
            CommandScope {
                conversation_id: Some(m.call.cid.clone()),
                session_id: Some(SESSION.into()),
                connection_id: Some(REMOTE.into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(done.record_id, accepted.record_id);
    assert_eq!(state_of(&done), "completed");
    let result = done.result.unwrap();
    let recipients = &result["recipients"];
    assert_eq!(recipients.as_array().unwrap().len(), 1);
    assert_eq!(recipients[0]["frame_id"], before[1]["Start"]["frame"]);
    assert_eq!(recipients[0]["disposition"], "local_submitted");

    let next = "tone-after-route-revocation";
    assert_eq!(state_of(&send(&mut m, next).await), "failed");
    let refused = store.replay_signal_for_test(store.path(), next);
    assert_eq!(refused.problem.unwrap()["code"], "not-recipient");
    let facts = store.signal_facts_for_test(store.path(), next);
    assert_eq!(facts.len(), 1);
    assert!(facts[0]["Open"]["targets"].as_object().unwrap().is_empty());
    assert_eq!(m.route.phone.count(Method::Info), 1);
    m.finish().await;
}

async fn check_pair(m: &mut Moved, id: &str, cross_phone: bool) {
    let facts = settled(m, id, 2).await;
    assert_eq!(facts.len(), 4, "one admission, one start and two outcomes");
    let targets = facts[0]["Open"]["targets"].as_object().unwrap();
    assert_eq!(targets.len(), 2);
    let start = &facts.iter().find(|f| f.get("Start").is_some()).unwrap()["Start"];
    let mut submitted = 0;
    for (record, recipient) in targets {
        let phone = match recipient["kind"].as_str() {
            Some("sip-established") => true,
            Some("native") => false,
            _ => panic!("unexpected target"),
        };
        let outcome = facts
            .iter()
            .find(|f| f["Outcome"]["target"].as_str() == Some(record.as_str()))
            .unwrap();
        let disposition = &outcome["Outcome"]["disposition"];
        if phone == cross_phone {
            assert_eq!(disposition, "not_started");
        } else {
            submitted += 1;
            assert_eq!(start["target"].as_str(), Some(record.as_str()));
            assert_eq!(start["channel"], if phone { "sip-info" } else { "native" });
            assert_eq!(disposition, "local_submitted");
        }
    }
    assert_eq!(submitted, 1);
    let store = &m.host.server().store;
    let replay = store.replay_signal_for_test(store.path(), id);
    assert_eq!(replay.problem.unwrap()["code"], "partial-submission");
    if cross_phone {
        next_tone(&mut m.person.client).await;
        assert_eq!(m.route.phone.count(Method::Info), 0);
    } else {
        assert!(m.route.phone.wait_for(Method::Info, LIMIT).await);
        assert_eq!(tones_received(&mut m.person.client).await, 0);
        assert_eq!(m.route.phone.count(Method::Info), 1);
        let call = m.route.phone.invites.lock().unwrap()[0].clone();
        assert!(m.route.phone.info_calls.lock().unwrap().as_slice() == [call]);
    }
}

/// Two mounted calls use the same fixture-level device names. A real dialog
/// or listener from the other call must not satisfy the frozen recipient.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn crossed_phone_and_native_registrations_refuse_only_the_mismatched_recipient() {
    let (mut left, mut right) = tokio::join!(device_and_phone(), device_and_phone());
    for (id, cross_phone) in [
        ("tone-crossed-dialog", true),
        ("tone-crossed-device", false),
    ] {
        let a = stop_tones(&left, ToneStop::Prepared);
        let b = stop_tones(&right, ToneStop::Prepared);
        let release = (Release(a.clone()), Release(b.clone()));
        a.arm_crossing();
        b.arm_crossing();
        let (one, two) = tokio::join!(send(&mut left, id), send(&mut right, id));
        assert_eq!(state_of(&one), "preparing");
        assert_eq!(state_of(&two), "preparing");
        tokio::time::timeout(LIMIT, async { tokio::join!(a.met(2), b.met(2)) })
            .await
            .expect("both pairs prepared");
        if cross_phone {
            a.cross_phones(&b);
        } else {
            a.cross_devices(&b);
        }
        drop(release);
        tokio::join!(
            check_pair(&mut left, id, cross_phone),
            check_pair(&mut right, id, cross_phone)
        );
    }
    tokio::join!(left.finish(), right.finish());
}
