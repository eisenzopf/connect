//! A person chooses whom to hear while the server is busy with the same
//! connection, or while that somebody is leaving. Whatever the answer is,
//! they can mute, choose again and hang up afterwards.
use super::*;
use connect_service::UpdateStep;

const CHOICE: &str = "chooses-again";
const MAY: &[&str] = &["connection.update"];

fn revised(cid: &str, operation: &str, revision: Option<u64>) -> CommandScope {
    CommandScope {
        conversation_id: Some(cid.into()),
        session_id: Some(SESSION.into()),
        connection_id: Some(REMOTE.into()),
        operation_id: Some(operation.into()),
        expected_revision: revision,
    }
}

/// Send one command of the remote party. Returns the state its signed answer
/// names, or the code of its refusal.
async fn told(
    client: &mut CanonicalClient,
    command: &str,
    payload: Value,
    scope: CommandScope,
) -> String {
    let request = client.send_value(command, payload, scope).await.unwrap();
    loop {
        let frame = receive_control(client).await.expect("a signed answer");
        // An earlier command's acknowledgement may still be on its way.
        if frame.scope(rvoip_uctp::v2::Scope::Reply) != Some(request.as_str()) {
            continue;
        }
        let body = &frame.original()["payload"];
        match frame.kind() {
            "error" => return body["reason"].as_str().unwrap().into(),
            "operation.updated" => match body["state"].as_str().unwrap() {
                "accepted" | "preparing" | "ready" | "committing" => {}
                state => return state.into(),
            },
            other => panic!("{command} was answered with {other}"),
        }
    }
}

fn hearing(stream: &str) -> Value {
    json!({"subscriptions":[{"strm_id":stream}]})
}

/// Each step is one that a closed connection would refuse.
async fn mutes_chooses_and_hangs_up(host: &Host, call: &mut Call) {
    let cid = call.cid.clone();
    let now = || listening_revision(&host.owner, &cid, REMOTE);
    for (action, heard) in [("mute", false), ("unmute", true)] {
        let gate = json!({"action":action,"streams":["remote-voice"]});
        let scope = revised(&cid, action, Some(now().await));
        let answer = told(&mut call.remote.client, "connection.update", gate, scope).await;
        assert_eq!(answer, "completed", "{action}");
        assert_eq!(
            hears(&mut call.remote, &mut call.old).await,
            heard,
            "heard after {action}"
        );
    }
    let scope = revised(&cid, "the-next-choice", Some(now().await));
    let choice = hearing("old-voice");
    let answer = told(&mut call.remote.client, "stream.subscribe", choice, scope).await;
    assert_eq!(answer, "completed", "the next choice");
    assert!(hears(&mut call.old, &mut call.remote).await);

    let end = json!({"reason_code":1000,"reason":"finished"});
    let scope = revised(&cid, "hangs-up", None);
    let answer = told(&mut call.remote.client, "connection.end", end, scope).await;
    assert_eq!(answer, "completed", "the hang-up");
    assert!(
        !hears(&mut call.remote, &mut call.old).await,
        "heard after hanging up"
    );
    let state = connection_state(&host.owner, &cid, REMOTE).await;
    assert!(state.is_none_or(|(state, _)| state == "retired"));
}

async fn close(host: Host, call: Call) {
    let _ = call.remote.client.shutdown().await;
    let _ = call.old.client.shutdown().await;
    host.finish().await;
}

/// Somebody else has the connection's route for a moment, between the plan
/// of this choice and the change itself. That is no answer to the choice:
/// it waits for the other one and is carried out.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_choice_that_meets_its_route_in_use_waits_and_is_carried_out() {
    let host = Host::start("EdDSA").await;
    let mut call = negotiate_call_for(&host, &[], MAY).await;
    activate_call(&mut call).await;
    let revision = listening_revision(&host.owner, &call.cid, REMOTE).await;
    let busy = host
        .server()
        .service
        .hold_selection_route_for_test(&host.peer.identity_id, CHOICE)
        .unwrap();
    let scope = revised(&call.cid, CHOICE, Some(revision));
    let choice = hearing("old-voice");
    let (answer, ()) = tokio::join!(
        told(&mut call.remote.client, "stream.subscribe", choice, scope),
        async {
            tokio::time::timeout(Duration::from_secs(4), busy.route_met_in_use())
                .await
                .expect("the choice met the route in use");
            busy.release();
        }
    );
    assert_eq!(answer, "completed");
    assert!(hears(&mut call.old, &mut call.remote).await);
    mutes_chooses_and_hangs_up(&host, &mut call).await;
    close(host, call).await;
}

/// The login is withdrawn while the choice waits for the route. It is
/// refused at once, while the route is still in use, and changes nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_choice_that_waits_ends_at_once_when_the_login_is_withdrawn() {
    let host = Host::start("EdDSA").await;
    let mut call = negotiate_call_for(&host, &[], MAY).await;
    activate_call(&mut call).await;
    let revision = listening_revision(&host.owner, &call.cid, REMOTE).await;
    let busy = host
        .server()
        .service
        .hold_selection_route_for_test(&host.peer.identity_id, CHOICE)
        .unwrap();
    let scope = revised(&call.cid, CHOICE, Some(revision));
    call.remote
        .client
        .send_value("stream.subscribe", hearing("old-voice"), scope)
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(4), busy.route_met_in_use())
        .await
        .expect("the choice met the route in use");
    let began = Instant::now();
    host.revoke(&call.remote_config.credential).await;
    let ended = async {
        while connection_state(&host.owner, &call.cid, REMOTE)
            .await
            .is_some_and(|(state, _)| state == "ready")
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(2), ended)
        .await
        .expect("the connection ends while the route is still in use");
    eprintln!("ended {:?} after the withdrawal", began.elapsed());
    assert!(!hears(&mut call.remote, &mut call.old).await);
    let saved = recorded(&host, CHOICE).await;
    assert_ne!(saved, "completed", "carried out without the right to it");
    busy.release();
    assert!(!hears(&mut call.old, &mut call.remote).await);
    assert_eq!(recorded(&host, CHOICE).await, saved);
    close(host, call).await;
}

/// What the journal says about the remote party's command.
async fn recorded(host: &Host, operation: &str) -> String {
    let store = host.server().store.path().to_owned();
    let operation = operation.to_owned();
    tokio::task::spawn_blocking(move || {
        let c = rusqlite::Connection::open(store).unwrap();
        c.query_row(
            "SELECT group_concat(f.kind) FROM durable_journal_facts f
             JOIN durable_journal_facts o ON o.seq=coalesce(f.original_seq,f.seq)
             WHERE o.mutation_id=?1",
            [operation],
            |row| row.get::<_, Option<String>>(0),
        )
        .unwrap()
        .unwrap_or_default()
    })
    .await
    .unwrap()
}

/// The person whom this choice names hangs up after it was planned and noted
/// as issued. Nothing was changed, and the answer says so: a refusal, not an
/// unknown outcome that would close the chooser's own connection.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_choice_of_somebody_who_leaves_at_that_moment_is_refused_and_not_unknown() {
    let host = Host::start("EdDSA").await;
    let identity = host.server().store.create_identity("chosen").unwrap().id;
    let mut call = negotiate_call_for(&host, &[&identity], MAY).await;
    let (config, _) = host.device(&identity, "third", &["stream.subscribe", "connection.end"]);
    let mut client = CanonicalClient::open(config.clone()).await.unwrap();
    let handle = join_audio(&mut client, &call.cid, "third-offer", THIRD, "third-voice").await;
    wait_completed(&host, &config.credential, &call.cid, "third-offer").await;
    let mut third = Party::new(client, THIRD, handle, 0x7468_6901);
    activate_call_with(&mut call, Some(&mut third)).await;
    let revision = listening_revision(&host.owner, &call.cid, REMOTE).await;
    let issued = host
        .server()
        .service
        .hold_update_for_test(&host.peer.identity_id, CHOICE, UpdateStep::Issued)
        .unwrap();
    let scope = revised(&call.cid, CHOICE, Some(revision));
    let choice = hearing("third-voice");
    let (answer, ()) = tokio::join!(
        told(&mut call.remote.client, "stream.subscribe", choice, scope),
        async {
            tokio::time::timeout(Duration::from_secs(4), issued.entered())
                .await
                .expect("the choice is issued");
            let _ = third.client.shutdown().await;
            let gone = async {
                while connection_state(&host.owner, &call.cid, THIRD)
                    .await
                    .is_some_and(|(state, _)| state == "ready")
                {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            };
            tokio::time::timeout(Duration::from_secs(4), gone)
                .await
                .expect("the chosen person is gone");
            issued.release();
        }
    );
    assert_eq!(answer, "failed");
    mutes_chooses_and_hangs_up(&host, &mut call).await;
    close(host, call).await;
}
