#![recursion_limit = "256"]
//! Signed native and HTTP snapshots, live cursor delivery and private
//! observations over a confirmed native audio connection on loopback.
#![allow(clippy::unwrap_used)]
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use connect_client::{
    application::{ApplicationClient, ApplicationClientConfig},
    canonical::{CanonicalClient, CanonicalClientConfig, CanonicalHttpClient, CommandScope},
    events::*,
    ClientConfig, MessageDraft,
};
use connect_protocol::{
    provisioning::*,
    session_control::{Action, Request},
    Operation, Outcome, Response,
};
use connect_server::{
    canonical::{CanonicalServerConfig, RunningCanonicalServer},
    cli::init,
    config::ServerConfig,
};
use connect_store::Scope;
use serde_json::{json, Value};
use std::{path::Path, time::Duration};
#[path = "support/canonical_listener_fixture.rs"]
mod canonical_listener_fixture;
use canonical_listener_fixture::*;
#[allow(dead_code)]
#[path = "support/canonical_native_connections/identities.rs"]
mod identities;

async fn post(
    http: &reqwest::Client,
    base: &str,
    path: &str,
    token: &str,
    operation: &Value,
) -> Value {
    let response = http
        .post(format!("{base}/{path}"))
        .bearer_auth(token)
        .json(operation)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    response.json().await.unwrap()
}

async fn observations(config: ApplicationClientConfig, request: Operation) -> ObservationPage {
    let mut app = ApplicationClient::open(config).await.unwrap();
    let Outcome::SessionObservations(page) =
        app.execute(request.try_into().unwrap()).await.unwrap()
    else {
        panic!("expected an observation page");
    };
    page
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn native_and_http_share_snapshot_catchup_private_observations_and_restart_boundaries() {
    let f = Fixture::with_native_end_scope("EdDSA", 16).await;
    identities::ready_endpoint_with_capabilities(&f, vec!["audio".into()]).await;
    let mut config = f.client.clone();
    let mut peer_config = canonical_http_config(&f);
    let expires = chrono::Utc::now().timestamp() + 600;
    let peer_token = f
        .server
        .store
        .issue(
            &f.peer.identity_id,
            Scope::collaboration(vec!["*".into()]),
            expires,
        )
        .unwrap()
        .token;
    peer_config.credential = peer_token.clone();
    let publisher = f
        .server
        .store
        .issue(&config.identity_id, Scope::operator(), expires)
        .unwrap();
    let mut client = CanonicalClient::open(config.clone()).await.unwrap();
    let mut peer = CanonicalHttpClient::open(peer_config.clone())
        .await
        .unwrap();
    let mut room =
        connect_client::conversations::CreateRequest::persistent(vec![f.peer.identity_id.clone()]);
    room.tenant_id = Some("tnt_default".into());
    let cid = client
        .create_conversation("events-room", room)
        .await
        .unwrap()
        .id;

    let snapshot = client
        .conversation_snapshot(&cid, serde_json::from_value(json!({"limit":1})).unwrap())
        .await
        .unwrap();
    assert!(snapshot.has_more);
    let original_page = snapshot.next_page.clone().unwrap();
    let mut next = snapshot.next_page.clone();
    let mut parts = vec![];
    while let Some(page) = next {
        let page = client
            .conversation_snapshot(
                &cid,
                serde_json::from_value(json!({"page":page,"limit":1})).unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(page.cursor, snapshot.cursor);
        parts.extend(page.items.into_iter().filter_map(|item| {
            if let SnapshotItem::Participant(p) = serde_json::from_value(item).unwrap() {
                Some(p)
            } else {
                None
            }
        }));
        next = page.next_page;
    }
    assert_eq!(parts.len(), 2);
    let accepted = client
        .send_message(
            "message",
            &cid,
            "message-one",
            MessageDraft::text_all("durable catch-up"),
        )
        .await
        .unwrap();
    let catchup = json!({"after":snapshot.cursor, "live":false, "limit":10});
    let native = client
        .subscribe_conversation(&cid, serde_json::from_value(catchup.clone()).unwrap())
        .await
        .unwrap();
    let events: Vec<_> = native
        .frames
        .iter()
        .filter(|e| e.kind() == "conversation.event")
        .collect();
    assert_eq!(events.len(), 1);
    let event = &events[0].original()["payload"];
    assert_eq!(event["data"]["data"]["kind"], "message");
    assert_eq!(event["data"]["data"]["data"]["id"], accepted.message_id);
    let base = format!("http://{}", f.server.http_address.unwrap());
    let http =
        tokio::task::spawn_blocking(|| reqwest::Client::builder().no_proxy().build().unwrap())
            .await
            .unwrap();
    let wire = |kind: &str, body: Value| json!({"v":2, "id":format!("event_{}",uuid::Uuid::new_v4().simple()),"ts":chrono::Utc::now(),"type":kind,"cid":cid,"payload":body});
    let snapshot_op = wire("conversation.get", json!({"limit":1}));
    let snapshot_json = post(
        &http,
        &base,
        "v2/commands",
        &config.credential,
        &snapshot_op,
    )
    .await;
    let frame = &snapshot_json["envelopes"][0];
    assert_eq!(frame["cid"], cid);
    assert_eq!(frame["type"], "conversation.snapshot");
    assert_eq!(frame["payload"]["revision"], 0);
    let events_op = wire("conversation.subscribe", catchup);
    let events_json = post(&http, &base, "v2/commands", &config.credential, &events_op).await;
    assert!(events_json["envelopes"]
        .as_array()
        .unwrap()
        .iter()
        .any(
            |e| e["type"] == "conversation.event" && e["payload"]["event_id"] == event["event_id"]
        ));

    // A live native subscription returns an explicit registration ACK. Send
    // via HTTP only after that boundary, then wait for the correlated event.
    let cursor = &native.ack().unwrap().details.as_ref().unwrap()["cursor"];
    let live = client
        .subscribe_conversation(
            &cid,
            serde_json::from_value(json!({"live":true,"after":cursor})).unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(live.ack().unwrap().details.as_ref().unwrap()["live"], true);
    let mut sender = CanonicalHttpClient::open(canonical_http_config(&f))
        .await
        .unwrap();
    let during = sender
        .send_message(
            "during-wait",
            &cid,
            "message-two",
            MessageDraft::text_all("arrived during subscription"),
        )
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let next = client.receive().await.unwrap();
            if next.kind() == "conversation.event" {
                assert_eq!(next.original()["in_reply_to"], live.request_id);
                assert_eq!(
                    next.original()["payload"]["data"]["data"]["data"]["id"],
                    during.message_id
                );
                break;
            }
        }
    })
    .await
    .expect("live delivery");
    client.shutdown().await.unwrap();

    let sid = "events-session".to_owned();
    let pid = parts
        .iter()
        .find(|p| p.identity_id == config.identity_id)
        .unwrap()
        .participant_id
        .clone();
    let target = parts
        .iter()
        .find(|p| p.identity_id == f.peer.identity_id)
        .unwrap()
        .participant_id
        .clone();
    let caps = json!({"audio":["g.711-mu"]});
    let mut client = CanonicalClient::open(config.clone()).await.unwrap();
    client
        .session_command(Request {
            operation_id: "invite".into(),
            conversation_id: cid.clone(),
            session_id: sid.clone(),
            by_participant: None,
            expected_revision: None,
            action: Action::Invite {
                participants: vec![target.clone()],
                medium: "voice".into(),
                intent: "conference".into(),
                capabilities: caps.clone(),
            },
        })
        .await
        .unwrap();
    peer.session_command(Request {
        operation_id: "accept".into(),
        conversation_id: cid.clone(),
        session_id: sid.clone(),
        by_participant: None,
        expected_revision: Some(0),
        action: Action::Accept {
            capabilities: caps.clone(),
        },
    })
    .await
    .unwrap();
    // The inviting device hears the answer on its own connection.
    let told = client.receive().await.unwrap();
    assert_eq!(told.kind(), "session.accept", "{:?}", told.original());
    assert_eq!(told.original()["cid"], cid);
    assert_eq!(told.original()["sid"], sid);
    assert_eq!(told.original()["operation_id"], "invite");
    assert_eq!(told.original()["payload"]["by"], target);
    assert_eq!(told.original()["payload"]["capabilities_answer"], caps);
    let audio = client.prepare_public_native_audio(
        CommandScope {
            conversation_id:Some(cid.clone()), session_id:Some(sid.clone()),
            connection_id:Some("observation-connection".into()), operation_id:Some("observation-offer".into()), expected_revision:Some(0),
        },
        json!({"substrate":"quic","capabilities":{"audio_codecs":[{"name":"pcmu","params":{"sample_rate":8000,"channels":1}}],"max_streams_per_connection":8,"identity_assurance_offered":"identified"},"streams_offered":[{"id":"observation-voice","kind":"audio","direction":"sendrecv","codec_preferences":["g.711-mu"]}]}),
    ).await.unwrap();
    let source = f
        .server
        .store
        .bind_session_observation_source(
            &publisher.id,
            audio.connection_id(),
            "fixture",
            "actual-fixture-route",
            &[pid],
            ObservationCapabilities {
                transcript: true,
                speech: false,
                actions: vec![],
            },
        )
        .unwrap();
    let observation = f
        .server
        .service
        .publish_session_observation(
            &source,
            "fragment-one",
            ObservationDraft::Transcript {
                text: "private fragment".into(),
                completeness: TranscriptCompleteness::Final,
                turn_id: None,
                fragment_id: Some("one".into()),
            },
        )
        .unwrap();
    let observation_op = Operation::SessionObservations {
        conversation_id: cid.clone(),
        session_id: sid.clone(),
        query: ObservationQuery::default(),
    };
    let mut app_config = canonical_http_config(&f);
    let own = observations(app_config.clone(), observation_op.clone()).await;
    assert_eq!(own.observations[0].observation_id, observation);
    assert!(!own.routes[0].capabilities.speech);
    let foreign = observations(peer_config, observation_op.clone()).await;
    assert!(foreign.observations.is_empty());
    assert!(foreign.routes.is_empty());
    let observations_json = post(
        &http,
        &base,
        "v1/operations",
        &config.credential,
        &serde_json::to_value(&observation_op).unwrap(),
    )
    .await;
    let parsed: Response = serde_json::from_value(observations_json.clone()).unwrap();
    assert!(
        matches!(parsed.result.unwrap(),Outcome::SessionObservations(page)if page.observations[0].observation_id==observation)
    );
    for forged in [
        json!({"op":"publish_session_observation","connection_id":"observation-connection"}),
        json!({"op":"conversation_events","conversation_id":cid,"query":{"source_identity":"forged"}}),
    ] {
        assert_eq!(
            http.post(format!("{base}/v1/operations"))
                .bearer_auth(&config.credential)
                .json(&forged)
                .send()
                .await
                .unwrap()
                .status(),
            422
        );
    }
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .ancestors()
        .nth(2)
        .unwrap()
        .to_path_buf();
    let data=json!({"base":base,"token":config.credential,"foreign_token":peer_token,"cid":cid,"sid":sid,"cursor":snapshot.cursor,"message_id":accepted.message_id,"observation_id":observation}).to_string();
    tokio::task::spawn_blocking(move || {
        use std::io::Write;
        for (program, script) in [
            ("node", "sdk/tests/events_probe.mjs"),
            ("python3", "sdk/tests/events_probe.py"),
        ] {
            let mut child = std::process::Command::new(program)
                .current_dir(&root)
                .env("PYTHONPATH", root.join("sdk/python"))
                .arg(script)
                .stdin(std::process::Stdio::piped())
                .stdout(std::process::Stdio::piped())
                .stderr(std::process::Stdio::piped())
                .spawn()
                .unwrap();
            child
                .stdin
                .take()
                .unwrap()
                .write_all(data.as_bytes())
                .unwrap();
            let result = child.wait_with_output().unwrap();
            assert!(
                result.status.success(),
                "SDK probe: {}",
                String::from_utf8_lossy(&result.stderr)
            );
            assert_eq!(
                serde_json::from_slice::<Value>(&result.stdout).unwrap(),
                json!({"passed":true})
            );
        }
    })
    .await
    .unwrap();
    if let Some(directory) = std::env::var_os("CONNECT_GATE6_EVENT_SAMPLES") {
        let dir = std::path::PathBuf::from(directory);
        std::fs::create_dir_all(&dir).unwrap();
        for (name, request, response) in [
            ("snapshot", snapshot_op, snapshot_json),
            ("events", events_op, events_json),
            (
                "observations",
                serde_json::to_value(observation_op).unwrap(),
                observations_json,
            ),
        ] {
            std::fs::write(
                dir.join(format!("{name}.json")),
                serde_json::to_vec_pretty(&json!({"request":request,"response":response})).unwrap(),
            )
            .unwrap();
        }
    }
    audio.shutdown().await.unwrap();
    f.server.shutdown().await.unwrap();
    let server = RunningCanonicalServer::start(f.config).await.unwrap();
    config.endpoint = server.address;
    app_config.endpoint = server.http_address.unwrap();
    let mut client = CanonicalClient::open(config).await.unwrap();
    assert!(
        matches!(client.conversation_snapshot(&cid,serde_json::from_value(json!({"page":original_page,"limit":1})).unwrap()).await.unwrap_err(),connect_client::ClientError::Application(error)if error.code=="resync-required")
    );
    let after_restart = observations(
        app_config,
        Operation::SessionObservations {
            conversation_id: cid,
            session_id: sid,
            query: ObservationQuery {
                after: Some(own.cursor),
                ..Default::default()
            },
        },
    )
    .await;
    assert!(after_restart.resync_required);
    assert!(after_restart.observations.is_empty());
    client.shutdown().await.unwrap();
    server.shutdown().await.unwrap();
}
