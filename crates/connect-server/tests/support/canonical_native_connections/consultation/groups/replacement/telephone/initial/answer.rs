//! No phone's answer is acknowledged before the journal has it.
use super::*;
use std::sync::atomic::Ordering;

struct Ringing {
    f: Fixture,
    peer: PeerSip,
    client: CanonicalClient,
    room: String,
    db: rusqlite::Connection,
    call: String,
}

async fn ringing() -> Ringing {
    let ConfiguredInitial { f, peer, .. } = configured_initial(None, 30).await;
    ringing_on(f, peer).await
}

async fn ringing_on(f: Fixture, peer: PeerSip) -> Ringing {
    peer.acks_need_record.store(true, Ordering::Release);
    let mut client = CanonicalClient::open(f.client.clone()).await.unwrap();
    let mut input =
        connect_client::conversations::CreateRequest::persistent(vec![f.peer.identity_id.clone()]);
    input.tenant_id = Some("tnt_default".into());
    let room = client
        .create_conversation("answer-room", input)
        .await
        .unwrap();
    let target = room
        .participants
        .iter()
        .find(|p| p.identity_id == f.peer.identity_id)
        .unwrap()
        .participant_id
        .clone();
    client
        .session_command(connect_protocol::session_control::Request {
            operation_id: "answer-invite".into(),
            conversation_id: room.id.clone(),
            session_id: "native-session".into(),
            by_participant: None,
            expected_revision: None,
            action: connect_protocol::session_control::Action::Invite {
                participants: vec![target],
                medium: "voice".into(),
                intent: "call".into(),
                capabilities: json!({"audio":["g.711-mu"]}),
            },
        })
        .await
        .unwrap();
    until(|| peer.unique() == 1).await;
    let db = rusqlite::Connection::open_with_flags(
        &f.config.database,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    let call = peer.calls.lock().unwrap()[0].clone();
    Ringing {
        f,
        peer,
        client,
        room: room.id,
        db,
        call,
    }
}

/// The store is busy past the first repeat of the 200, and a second phone
/// answers the same dial. Nobody is acknowledged until the store has it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_a_busy_store_holds_back_the_ack_of_every_answer() {
    let r = ringing().await;
    let admission = journal::Admission::arm(&r.f, &r.room, "native-session");
    let lock = rusqlite::Connection::open(&r.f.config.database).unwrap();
    lock.execute_batch("BEGIN IMMEDIATE").unwrap();
    r.peer.answer("phone").await;
    tokio::time::sleep(Duration::from_millis(550)).await;
    r.peer.answer("phone").await;
    r.peer.answer("other-phone").await;
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert_eq!(r.peer.count(Method::Ack), 0);
    assert_eq!(r.peer.count(Method::Bye), 0);
    assert_eq!(journal::answers(&r.db, &r.call), 0);
    lock.execute_batch("ROLLBACK").unwrap();
    admission.wait(&r.db, false).await;
    // The first phone keeps the call. The other gets its ACK and its BYE.
    until(|| r.peer.count(Method::Ack) >= 2 && r.peer.count(Method::Bye) == 1).await;
    assert_eq!(journal::answers(&r.db, &r.call), 1);
    assert!(!r.peer.task.is_finished(), "external SIP fixture failed");
    let Ringing { f, client, .. } = r;
    client.close();
    f.server.shutdown().await.unwrap();
}

/// The caller hangs up and the phone picks up at the same moment. The answer is
/// recorded, then acknowledged and ended.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_an_answer_that_crosses_the_cancel_is_recorded_before_its_ack() {
    let mut r = ringing().await;
    r.peer.picked_up.store(true, Ordering::Release);
    let actor =
        r.f.server
            .store
            .authenticate(&r.f.client.credential)
            .unwrap();
    let view = unless_busy(|| {
        r.f.server
            .store
            .session_view(&actor.credential_id, &r.room, "native-session")
    })
    .unwrap();
    let end = r
        .client
        .session_command(connect_protocol::session_control::Request {
            operation_id: "answer-end".into(),
            conversation_id: r.room.clone(),
            session_id: "native-session".into(),
            by_participant: None,
            expected_revision: Some(view.topology_revision),
            action: connect_protocol::session_control::Action::End {
                reason_code: 1000,
                reason: "caller gave up".into(),
            },
        });
    // The command returns when the call is over, so the phone answers during it.
    let crossed = async {
        r.peer.wait_method(Method::Cancel).await;
        assert_eq!(journal::answers(&r.db, &r.call), 0);
        r.peer.answer("phone").await;
    };
    let (ended, ()) = tokio::join!(end, crossed);
    ended.unwrap();
    r.peer.wait_method(Method::Ack).await;
    r.peer.wait_method(Method::Bye).await;
    assert_eq!(journal::answers(&r.db, &r.call), 1);
    assert!(!r.peer.task.is_finished(), "external SIP fixture failed");
    let Ringing { f, client, .. } = r;
    client.close();
    f.server.shutdown().await.unwrap();
}

/// What an operator runs before switching the server's own release on for a
/// trunk: the answer is left alone, and one BYE without an ACK ends the call.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_the_trunk_check_records_and_acknowledges_no_answer() {
    let ConfiguredInitial { f, peer, .. } = configured_initial(None, 30).await;
    let Fixture {
        temp,
        mut config,
        server,
        mut client,
        peer: peer_config,
        admin,
        key_revision,
    } = f;
    server.shutdown().await.unwrap();
    // Per trunk: the route reference of the entry that this call uses.
    config.telephone.as_mut().unwrap().unanswered_check = vec!["config_initial_callback".into()];
    let server = RunningCanonicalServer::start(config.clone()).await.unwrap();
    // An operator reads it in the server's status. The other trunks work, so
    // the check itself never makes the server unready.
    assert!(server.service.readiness.snapshot().components.iter().any(|c| {
        c.component == "telephone-trunk-check:config_initial_callback"
            && c.state == connect_protocol::ReadinessState::Ready
            && c.reason == "check-on-dialled-calls-unanswerable"
    }));
    client.endpoint = server.address;
    let f = Fixture {
        temp,
        config,
        server,
        client,
        peer: peer_config,
        admin,
        key_revision,
    };
    let r = ringing_on(f, peer).await;
    r.peer.answer("phone").await;
    tokio::time::sleep(Duration::from_millis(550)).await;
    r.peer.answer("phone").await;
    tokio::time::timeout(Duration::from_secs(45), async {
        while r.peer.count(Method::Bye) == 0 {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(r.peer.count(Method::Bye), 1);
    assert_eq!(r.peer.count(Method::Ack), 0);
    assert_eq!(journal::answers(&r.db, &r.call), 0);
    assert!(!r.peer.task.is_finished(), "external SIP fixture failed");
    let Ringing { f, client, .. } = r;
    client.close();
    f.server.shutdown().await.unwrap();
}
