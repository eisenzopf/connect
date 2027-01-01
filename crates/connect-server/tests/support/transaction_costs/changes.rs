//! TX-003, TX-006: what changes in a running call, and what its devices are
//! told to do.
use super::connection_offer_support::{
    callback_answer, establish_call, guest_scope, next_control, offer_scope, room, run_control,
    subscribe, SESSION,
};
use super::*;
use connect_client::session_control::{Action, Request};

fn may_update() -> Scope {
    let mut scope = guest_scope();
    scope.operations.push("connection.update".into());
    scope.operations.push("session.update".into());
    scope
}

/// An HTTP client of `identity` that may change the call.
async fn changer(f: &Fixture, identity: &str, operations: &[&str]) -> CanonicalHttpClient {
    let mut scope = Scope::collaboration(vec!["*".into()]);
    scope
        .operations
        .retain(|op| op != "session.update" && op != "*");
    scope
        .operations
        .extend(operations.iter().map(|op| op.to_string()));
    let until = chrono::Utc::now().timestamp() + 600;
    let token = f.server.store.issue(identity, scope, until).unwrap().token;
    let mut config = canonical_http_config(f);
    config.credential = token;
    CanonicalHttpClient::open(config).await.unwrap()
}

fn change(cid: &str, operation: &str, revision: u64, action: Action) -> Request {
    Request {
        operation_id: operation.into(),
        conversation_id: cid.into(),
        session_id: SESSION.into(),
        by_participant: None,
        expected_revision: Some(revision),
        action,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_change_of_a_running_call_is_one_append_and_its_replay_is_none() {
    let mut meter = Meter::start().await;
    let mut r = room(guest_scope(), vec![]).await;
    establish_call(&mut r).await;
    meter.calibrate(&r.f.server.store);
    tokio::time::sleep(Duration::from_secs(1)).await;
    let guest = r.participants[&r.guest_config.identity_id].clone();
    let may = ["session.update"];
    let mut owner = changer(&r.f, &r.f.client.identity_id, &may).await;
    let mut other = changer(&r.f, &r.guest_config.identity_id, &may).await;
    let mut weak = changer(&r.f, &r.f.client.identity_id, &[]).await;
    let revision = owner_revision(&r.f, &r.cid).await;
    let role = |op: &str, revision, role: &str| {
        let action = Action::Role {
            participant_id: guest.clone(),
            role: role.into(),
        };
        change(&r.cid, op, revision, action)
    };
    meter.clear();
    for (case, client) in [
        ("TX-003 refusal without the right", &mut weak),
        (
            "TX-003 refusal of a change by somebody who does not manage",
            &mut other,
        ),
    ] {
        let wanted = role("not-allowed", revision, "observer");
        let answer = meter.step(case, &[], client.session_command(wanted)).await;
        because(answer, "forbidden");
    }
    let wanted = role("changed-role", revision, "observer");
    meter
        .step(
            "TX-003/JRN-005 changed role",
            &[2],
            owner.session_command(wanted.clone()),
        )
        .await
        .unwrap();
    meter
        .step(
            "TX-003 replay of a changed role",
            &[],
            owner.session_command(wanted.clone()),
        )
        .await
        .unwrap();
    let other_intent = role("changed-role", revision, "participant");
    let answer = meter
        .step(
            "TX-003 refusal of another change",
            &[],
            owner.session_command(other_intent),
        )
        .await;
    because(answer, "\"conflict\"");
    let revision = owner_revision(&r.f, &r.cid).await;
    let codec = Action::Renegotiate {
        codec_preferences: vec!["g.711-mu".into()],
    };
    let codec = change(&r.cid, "changed-codec", revision, codec);
    meter.clear();
    let answer = meter
        .step(
            "TX-003/JRN-006 codec policy",
            &[2, 1],
            owner.session_command(codec),
        )
        .await;
    answer.unwrap();
    let connection_offer_support::Room { f, host, guest, .. } = r;
    drop((host, guest, owner, other, weak));
    let f = restart(f).await;
    let mut owner = changer(&f, &f.client.identity_id, &may).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    meter.clear();
    meter
        .step(
            "TX-003 replay of a changed role after a restart",
            &[],
            owner.session_command(wanted),
        )
        .await
        .unwrap();
    f.server.shutdown().await.unwrap();
}

/// The revision of the running call as its owner reads it.
async fn owner_revision(f: &Fixture, cid: &str) -> u64 {
    use connect_protocol::events::SnapshotItem;
    let mut client = CanonicalHttpClient::open({
        let mut config = canonical_http_config(f);
        config.credential = f.client.credential.clone();
        config
    })
    .await
    .unwrap();
    let query = serde_json::from_value(json!({"limit":100})).unwrap();
    let page = client.conversation_snapshot(cid, query).await.unwrap();
    let page = serde_json::to_value(page).unwrap();
    fn find(v: &Value) -> Option<u64> {
        match v {
            Value::Object(o) if o.get("id").is_some_and(|i| i == SESSION) => {
                o.get("topology_revision").and_then(Value::as_u64)
            }
            Value::Object(o) => o.values().find_map(find),
            Value::Array(a) => a.iter().find_map(find),
            _ => None,
        }
    }
    find(&page).unwrap()
}

/// Each instruction to a device is saved before the device is told, and its
/// result after. The same instruction again says what happened, and no more.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_instruction_to_a_device_saves_its_attempt_and_its_result() {
    let mut meter = Meter::start().await;
    let mut r = room(may_update(), vec![]).await;
    establish_call(&mut r).await;
    meter.calibrate(&r.f.server.store);
    tokio::time::sleep(Duration::from_secs(1)).await;
    let cid = r.cid.clone();
    meter.clear();
    let mut revision = 2;
    for action in ["mute", "unmute", "hold", "resume"] {
        let input = json!({"action":action,"streams":["guest-voice"]});
        let op = format!("guest-{action}");
        let first = meter
            .step(
                &format!("TX-006/JRN-014 {action}"),
                &[2, 1, 2],
                run_control(
                    &mut r.guest,
                    &cid,
                    "guest-conn",
                    &op,
                    Some(revision),
                    "connection.update",
                    input.clone(),
                ),
            )
            .await;
        assert_eq!(first["result"]["action"], action);
        meter
            .step(
                &format!("TX-006 replay of {action}"),
                &[],
                run_control(
                    &mut r.guest,
                    &cid,
                    "guest-conn",
                    &op,
                    Some(revision),
                    "connection.update",
                    input,
                ),
            )
            .await;
        revision += 1;
    }
    r.f.server.shutdown().await.unwrap();
}

/// Settings that no device has to confirm: what it can do, and how often the
/// quality of its sound is reported.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_setting_without_a_device_is_saved_with_its_result() {
    let mut meter = Meter::start().await;
    let mut scope = may_update();
    scope.operations.push("capability.advertise".into());
    let mut r = room(scope, vec![]).await;
    establish_call(&mut r).await;
    meter.calibrate(&r.f.server.store);
    tokio::time::sleep(Duration::from_secs(1)).await;
    let sender = r.participants[&r.guest_config.identity_id].clone();
    let at = |operation: &str| CommandScope {
        expected_revision: Some(2),
        ..offer_scope(&r.cid, "guest-conn", operation)
    };
    let (catalog, quality) = (at("catalog"), at("quality"));
    let can = json!({"audio_codecs":[{"name":"pcmu","params":{}}]});
    meter.clear();
    for (case, appends) in [
        ("TX-006/JRN-013 capability advertisement", &[2, 1, 2][..]),
        ("TX-006 replay of an advertisement", &[]),
    ] {
        let told = r.guest.advertise_native_capabilities(
            catalog.clone(),
            &sender,
            can.clone(),
            "network-adapt",
        );
        // The plan saves it once. The server takes the way of every update of a
        // connection, and saves an attempt and its result too.
        let planned = if appends.is_empty() { &[][..] } else { &[2] };
        let told = meter.step_beyond_plan(case, planned, appends, &[], told);
        told.await.unwrap();
    }
    for (case, appends) in [
        ("TX-019/JRN-048 quality interval", &[2, 1, 2][..]),
        ("TX-019 replay of a quality interval", &[]),
    ] {
        let told = r.guest.configure_native_quality(quality.clone(), 700);
        // The plan saves it once. The server takes the way of every update of a
        // connection, and saves an attempt and its result too.
        let planned = if appends.is_empty() { &[][..] } else { &[2] };
        let told = meter.step_beyond_plan(case, planned, appends, &[], told);
        told.await.unwrap();
    }
    r.f.server.shutdown().await.unwrap();
}

/// A server starts again after each kind of change of a running call.
async fn starts_again(action: impl Fn(String) -> Action) {
    let _meter = Meter::start().await;
    let mut r = room(guest_scope(), vec![]).await;
    establish_call(&mut r).await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    let guest = r.participants[&r.guest_config.identity_id].clone();
    let mut owner = changer(&r.f, &r.f.client.identity_id, &["session.update"]).await;
    let revision = owner_revision(&r.f, &r.cid).await;
    let wanted = change(&r.cid, "changed", revision, action(guest));
    println!("{:?}", owner.session_command(wanted).await.unwrap());
    let connection_offer_support::Room { f, host, guest, .. } = r;
    drop((host, guest, owner));
    let f = restart(f).await;
    f.server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_server_starts_again_after_a_changed_role() {
    starts_again(|guest| Action::Role {
        participant_id: guest,
        role: "observer".into(),
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_server_starts_again_after_a_changed_codec_policy() {
    starts_again(|_| Action::Renegotiate {
        codec_preferences: vec!["g.711-mu".into()],
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_server_starts_again_after_somebody_left() {
    starts_again(|guest| Action::Leave {
        participant_id: guest,
    })
    .await;
}
