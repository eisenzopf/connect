//! A person chooses whom to hear while the server is busy with the same
//! connection, or while that somebody is leaving. Whatever the answer is,
//! they can mute, choose again and hang up afterwards.
use super::*;
use connect_service::{SelectionReplyProbe, UpdateStep};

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
    answer_to(client, &request).await
}

async fn answer_to(client: &mut CanonicalClient, request: &str) -> String {
    loop {
        let frame = receive_control(client).await.expect("a signed answer");
        // An earlier command's acknowledgement may still be on its way.
        if frame.scope(rvoip_uctp::v2::Scope::Reply) != Some(request) {
            continue;
        }
        let body = &frame.original()["payload"];
        match frame.kind() {
            "error" => return body["reason"].as_str().unwrap().into(),
            "operation.updated" => match body["state"].as_str().unwrap() {
                "accepted" | "preparing" | "ready" | "committing" => {}
                state => return state.into(),
            },
            other => panic!("answered with {other}"),
        }
    }
}

fn hearing(stream: &str) -> Value {
    json!({"subscriptions":[{"strm_id":stream}]})
}

/// A choice that waits for the route somebody else has.
struct Waiting {
    busy: SelectionReplyProbe,
    operation: String,
    request: String,
}

/// Ask to hear `old-voice` and return once the choice waits for the route.
/// It can slip through before the other one has the route. Then it is
/// carried out as any other, and this asks again.
async fn waits_for_the_route(host: &Host, call: &mut Call) -> Waiting {
    let busy = host
        .server()
        .service
        .hold_selection_route_for_test(&host.peer.identity_id, CHOICE)
        .unwrap();
    for attempt in 1..=5 {
        let operation = format!("{CHOICE}-{attempt}");
        let revision = listening_revision(&host.owner, &call.cid, REMOTE).await;
        let scope = revised(&call.cid, &operation, Some(revision));
        let request = call
            .remote
            .client
            .send_value("stream.subscribe", hearing("old-voice"), scope)
            .await
            .unwrap();
        if tokio::time::timeout(Duration::from_secs(1), busy.route_met_in_use())
            .await
            .is_ok()
        {
            return Waiting {
                busy,
                operation,
                request,
            };
        }
        eprintln!("{operation} slipped through");
        busy.free_route();
        let answer = answer_to(&mut call.remote.client, &request).await;
        assert_eq!(answer, "completed");
    }
    panic!("no choice met the route in use");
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
    let waiting = waits_for_the_route(&host, &mut call).await;
    waiting.busy.release();
    let answer = answer_to(&mut call.remote.client, &waiting.request).await;
    assert_eq!(answer, "completed");
    assert!(hears(&mut call.old, &mut call.remote).await);
    mutes_chooses_and_hangs_up(&host, &mut call).await;
    close(host, call).await;
}

async fn no_longer_connected(host: &Host, cid: &str, connection: &str) {
    let ended = async {
        while connection_state(&host.owner, cid, connection)
            .await
            .is_some_and(|(state, _)| state == "ready")
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(4), ended)
        .await
        .expect("the connection ended");
}

/// The person closes the app while the choice waits for the route. It is
/// refused at once, while the route is still in use, and changes nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_choice_that_waits_is_refused_at_once_when_the_person_leaves() {
    let host = Host::start("EdDSA").await;
    let mut call = negotiate_call_for(&host, &[], MAY).await;
    activate_call(&mut call).await;
    let waiting = waits_for_the_route(&host, &mut call).await;
    let began = Instant::now();
    let Call {
        remote,
        mut old,
        cid,
        ..
    } = call;
    let _ = remote.client.shutdown().await;
    let answered = async {
        loop {
            if let Some(result) = recorded(&host, &waiting.operation).await {
                return result;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    let result = tokio::time::timeout(Duration::from_secs(2), answered)
        .await
        .expect("an answer while the route is still in use");
    eprintln!("{result} {:?} after the person left", began.elapsed());
    assert_ne!(result, "Succeeded", "carried out for nobody");
    assert_ne!(result, "Unknown", "nothing was changed");
    waiting.busy.release();
    no_longer_connected(&host, &cid, REMOTE).await;
    old.speak().unwrap();
    let _ = old.client.shutdown().await;
    host.finish().await;
}

/// A command keeps the rights that it was accepted with until it ends, so
/// taking the login waits for a choice that waits. Both go on as soon as the
/// route is free, and the login is gone then.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_login_taken_while_the_choice_waits_ends_the_connection_after_it() {
    let host = Host::start("EdDSA").await;
    let mut call = negotiate_call_for(&host, &[], MAY).await;
    activate_call(&mut call).await;
    let waiting = waits_for_the_route(&host, &mut call).await;
    let revoke = host.revocation(&call.remote_config.credential);
    let mut revoked = tokio::task::spawn_blocking(revoke);
    assert!(
        tokio::time::timeout(Duration::from_millis(300), &mut revoked)
            .await
            .is_err(),
        "the login was taken while its command was still running"
    );
    waiting.busy.release();
    tokio::time::timeout(Duration::from_secs(4), &mut revoked)
        .await
        .expect("the login is taken once the route is free")
        .unwrap();
    no_longer_connected(&host, &call.cid, REMOTE).await;
    assert!(!hears(&mut call.old, &mut call.remote).await);
    assert!(!hears(&mut call.remote, &mut call.old).await);
    close(host, call).await;
}

/// The result of the remote party's command in the journal, once it has one.
async fn recorded(host: &Host, operation: &str) -> Option<String> {
    let store = host.server().store.path().to_owned();
    let operation = operation.to_owned();
    tokio::task::spawn_blocking(move || {
        let journal = rusqlite::Connection::open(store).unwrap();
        let facts = journal
            .prepare(
                "SELECT CAST(f.body AS TEXT) FROM durable_journal_facts f
                 JOIN durable_journal_facts o ON o.seq=f.original_seq
                 WHERE o.mutation_id=?1 AND o.seq=o.original_seq ORDER BY f.seq",
            )
            .unwrap()
            .query_map([operation], |row| row.get::<_, String>(0))
            .unwrap()
            .map(Result::unwrap)
            .collect::<Vec<_>>();
        facts.iter().rev().find_map(|body| {
            let body: Value = serde_json::from_str(body).unwrap();
            let result = &body["change"]["Device"]["Result"];
            result["state"].as_str().map(str::to_owned)
        })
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
    let heard = "third-hears-remote";
    subscribe(&mut client, &call.cid, THIRD, heard, 1, "remote-voice").await;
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
