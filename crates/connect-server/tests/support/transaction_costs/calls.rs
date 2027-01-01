//! TX-004, TX-005, TX-018, TX-027: one native call from offer to restart.
use super::connection_offer_support::{
    begin_offer, confirm, end_connection, establish_call, guest_scope, room, subscribe,
    wait_signed_operation, with_audio,
};
use super::*;
use rvoip_uctp::v2::payloads::OperationState;

/// What one direct call writes, step by step.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_call_writes_each_result_once() {
    let mut meter = Meter::start().await;
    let mut r = room(guest_scope(), vec![]).await;
    meter.calibrate(&r.f.server.store);
    let owner = r.f.client.clone();
    meter
        .step("TX-005/JRN-011 offer", &[2, 1, 2], async {
            let pending =
                begin_offer(&mut r.host, &r.cid, "host-conn", "host-offer", "host-voice").await;
            confirm(&mut r.host, &pending).await;
            wait_signed_operation(
                &r.f,
                &owner,
                &r.cid,
                "host-offer",
                OperationState::Completed,
            )
            .await;
        })
        .await;
    let theirs = r.guest_config.clone();
    let pending = begin_offer(
        &mut r.guest,
        &r.cid,
        "guest-conn",
        "guest-offer",
        "guest-voice",
    )
    .await;
    // The second side is ready, so the call starts: both in the same append.
    meter
        .step("TX-002/JRN-004 start of the call", &[2], async {
            confirm(&mut r.guest, &pending).await;
            wait_signed_operation(
                &r.f,
                &theirs,
                &r.cid,
                "guest-offer",
                OperationState::Completed,
            )
            .await;
        })
        .await;
    meter
        .step(
            "TX-008/JRN-021 subscription",
            &[2, 1, 2],
            subscribe(
                &mut r.host,
                &r.cid,
                "host-conn",
                "host-hears-guest",
                "guest-voice",
            ),
        )
        .await;
    // The decision and its result, and the release of the device between them.
    meter
        .step(
            "TX-004/JRN-009+JRN-008 end of one connection",
            &[2, 1, 2, 2],
            end_connection(&mut r.host, &r.cid, "host-conn", "host-end"),
        )
        .await;
}

/// A server that dies under a live call leaves the journal as it was. The next
/// one records what that proves, once, and nothing more when it starts again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restart_writes_only_what_it_newly_knows() {
    let mut meter = Meter::start().await;
    let mut r = room(guest_scope(), vec![]).await;
    establish_call(&mut r).await;
    meter.calibrate(&r.f.server.store);
    let image = image(&r.f);
    let next = meter
        .step_opening(
            "TX-027/JRN-065+JRN-065 start after a crash under a live call",
            &[2, 2],
            &image.database,
            RunningCanonicalServer::start(image.clone()),
        )
        .await
        .unwrap();
    meter
        .step("TX-027 shutdown of an idle server", &[], async {
            next.shutdown().await.unwrap();
        })
        .await;
    let next = meter
        .step_opening(
            "TX-027/JRN-063 start without new evidence",
            &[],
            &image.database,
            RunningCanonicalServer::start(image.clone()),
        )
        .await
        .unwrap();
    next.shutdown().await.unwrap();
    let connection_offer_support::Room { f, .. } = r;
    meter
        .step(
            "TX-027/JRN-065+JRN-065 shutdown under a live call",
            &[2, 2],
            async {
                f.server.shutdown().await.unwrap();
            },
        )
        .await;
}

/// Taking a person out of a live call: the decision, and what it releases.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_person_revoked_in_a_live_call_is_taken_out_and_the_others_are_told() {
    let mut meter = Meter::start().await;
    let mut r = room(guest_scope(), vec![]).await;
    both_speak(&mut r).await;
    let mut admin = application(&r.f, &r.f.admin).await;
    let before = position(&r.f, &r.cid).await;
    meter.calibrate(&r.f.server.store);
    meter
        .step_reading(
            // The decision is private. What the others learn follows it at once:
            // the call changed, whose connection ended, and who is gone.
            "TX-023/JRN-053+JRN-036+JRN-027+JRN-027 identity revoked in a live call",
            &[1, 2, 2, 2],
            4,
            admin.provision(ProvisioningCommand::RevokeIdentity {
                operation_id: "revoke-guest".into(),
                identity_id: r.guest_config.identity_id.clone(),
                expected_revision: 0,
            }),
        )
        .await
        .unwrap();
    let who = &r.participants[&r.guest_config.identity_id];
    left_notice(&r.f, &r.cid, before, who, "kicked").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn removing_a_member_from_a_live_call_releases_the_device_afterwards() {
    let mut meter = Meter::start().await;
    let mut r = room(guest_scope(), vec![]).await;
    both_speak(&mut r).await;
    let host = connect(&r.f.client).await;
    let room = host.conversation_by_id(r.cid.parse().unwrap());
    let guest = participant(&room, &r.guest_config.identity_id).await;
    let now = room.refresh(options()).await.unwrap().revision;
    let before = position(&r.f, &r.cid).await;
    meter.calibrate(&r.f.server.store);
    meter
        .step(
            "TX-013/JRN-035+JRN-036+JRN-027+JRN-027 member removed from a live call",
            &[2, 2, 2, 2],
            async {
                ok(ok(room
                    .participant_by_id(guest)
                    .remove(now, mutation("remove"))
                    .await)
                .wait(options())
                .await)
            },
        )
        .await;
    let who = &r.participants[&r.guest_config.identity_id];
    left_notice(&r.f, &r.cid, before, who, "kicked").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ending_a_session_releases_every_device_once() {
    let mut meter = Meter::start().await;
    let mut r = room(guest_scope(), vec![]).await;
    both_speak(&mut r).await;
    let host = connect(&r.f.client).await;
    let session = host
        .conversation_by_id(r.cid.parse().unwrap())
        .session_by_id(connection_offer_support::SESSION.parse().unwrap());
    let topology = session.refresh(options()).await.unwrap().topology_revision;
    meter.calibrate(&r.f.server.store);
    let end = Request {
        operation_id: "end-session".into(),
        conversation_id: r.cid.clone(),
        session_id: connection_offer_support::SESSION.into(),
        by_participant: None,
        expected_revision: Some(topology.get()),
        action: Action::End {
            reason_code: 1000,
            reason: "done".into(),
        },
    };
    meter
        .step(
            // The record of the call is written when it ends.
            "TX-004/JRN-008+JRN-027+JRN-027+JRN-062 end of a live Session",
            &[1, 2, 2, 2, 2],
            r.host.session_command(end.clone()),
        )
        .await
        .unwrap();
    meter
        .step_reading(
            "TX-004 replay of an end",
            &[],
            4,
            r.host.session_command(end.clone()),
        )
        .await
        .unwrap();
    let other = Request {
        operation_id: "end-again".into(),
        ..end.clone()
    };
    let twice = meter
        .step(
            "TX-004 refusal to end it twice",
            &[],
            r.host.session_command(other),
        )
        .await;
    because(twice, "\"conflict\"");
    let (f, credential) = (restart(r.f).await, end);
    let mut again = CanonicalClient::open(f.client.clone()).await.unwrap();
    meter
        .step_reading(
            "TX-004 replay of an end after a restart",
            &[],
            4,
            again.session_command(credential),
        )
        .await
        .unwrap();
}

/// Nobody has sound on this call, so ending it waits for no device.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ending_a_call_without_devices_still_saves_its_attempt_first() {
    let mut meter = Meter::start().await;
    let mut r = room(guest_scope(), vec![]).await;
    meter.calibrate(&r.f.server.store);
    let revision = connect(&r.f.client)
        .await
        .conversation_by_id(r.cid.parse().unwrap())
        .session_by_id(connection_offer_support::SESSION.parse().unwrap())
        .refresh(options())
        .await
        .unwrap()
        .topology_revision;
    let end = Request {
        operation_id: "end-session".into(),
        conversation_id: r.cid.clone(),
        session_id: connection_offer_support::SESSION.into(),
        by_participant: None,
        expected_revision: Some(revision.get()),
        action: Action::End {
            reason_code: 1000,
            reason: "done".into(),
        },
    };
    meter
        .step(
            "TX-004/JRN-008+JRN-062 end of a call without devices",
            &[1, 2, 2],
            r.host.session_command(end),
        )
        .await
        .unwrap();
}

/// The server dies after it saved that it ends the call, and before the result.
/// The death itself releases everybody, so the next start only records it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_end_that_a_crash_cut_off_is_settled_by_the_next_start() {
    let mut meter = Meter::start().await;
    let r = room(guest_scope(), vec![]).await;
    meter.calibrate(&r.f.server.store);
    let (reached, held) = std::sync::mpsc::channel();
    connect_service::fault::arm("session.end/after-issue", "cut-off", reached);
    let end = Request {
        operation_id: "cut-off".into(),
        conversation_id: r.cid.clone(),
        session_id: connection_offer_support::SESSION.into(),
        by_participant: None,
        expected_revision: Some(1),
        action: Action::End {
            reason_code: 1000,
            reason: "done".into(),
        },
    };
    let mut host = r.host;
    let ending = tokio::spawn(async move { host.session_command(end).await });
    tokio::task::spawn_blocking(move || held.recv_timeout(Duration::from_secs(10)))
        .await
        .unwrap()
        .expect("the end was issued");
    let image = image(&r.f);
    for (case, appends) in [
        (
            "TX-004/JRN-007+JRN-062 start after a crash cut off an end",
            &[2, 2][..],
        ),
        ("TX-004 next start", &[][..]),
    ] {
        let next = meter
            .step_opening(
                case,
                appends,
                &image.database,
                RunningCanonicalServer::start(image.clone()),
            )
            .await
            .unwrap();
        next.shutdown().await.unwrap();
    }
    r.f.server.shutdown().await.unwrap();
    assert!(ending.await.unwrap().is_err());
}

/// The files of a running server, as its sudden death would leave them.
fn image(f: &Fixture) -> CanonicalServerConfig {
    let mut image = f.config.clone();
    image.bind = "127.0.0.1:0".parse().unwrap();
    let (state, copy) = (
        image.database.parent().unwrap(),
        f.temp.path().join("image"),
    );
    assert!(std::process::Command::new("cp")
        .arg("-Rp")
        .args([state, copy.as_path()])
        .status()
        .unwrap()
        .success());
    image.database = copy.join(image.database.file_name().unwrap());
    image
}

/// The people who stay are told, by a saved event, who left.
async fn left_notice(f: &Fixture, cid: &str, after: String, who: &str, why: &str) {
    let (store, cid, token) = (
        f.server.store.clone(),
        cid.to_owned(),
        f.client.credential.clone(),
    );
    let query = connect_protocol::events::EventQuery {
        after: Some(after),
        ..Default::default()
    };
    let page = tokio::task::spawn_blocking(move || {
        let reader = store.authenticate(&token).unwrap().credential_id;
        store.conversation_events(&reader, &cid, query).unwrap()
    })
    .await
    .unwrap();
    let left: Vec<_> = page
        .events
        .iter()
        .filter_map(|e| match &e.data {
            connect_protocol::events::JournalData::SessionParticipantLeft(v) => Some(v),
            _ => None,
        })
        .collect();
    assert_eq!(left.len(), 1);
    assert_eq!(
        (left[0].participant_id.as_str(), left[0].reason.as_str()),
        (who, why)
    );
}

/// A call in which each side has heard the other, so both have joined it.
async fn both_speak(r: &mut connection_offer_support::Room) {
    let call = establish_call(r).await;
    let idle = async {};
    let (_, heard) = with_audio(&r.guest, call.guest_handle, &mut r.host, 1000, idle).await;
    assert!(heard.packets > 10, "{heard:?}");
    let idle = async {};
    let (_, heard) = with_audio(&r.host, call.host_handle, &mut r.guest, 1000, idle).await;
    assert!(heard.packets > 10, "{heard:?}");
    // The start is saved after the sound began.
    let journal = rusqlite::Connection::open(&r.f.config.database).unwrap();
    let started = "SELECT EXISTS(SELECT 1 FROM durable_journal_facts
        WHERE instr(CAST(body AS TEXT), '\"kind\":\"session_started\"') > 0)";
    tokio::time::timeout(Duration::from_secs(5), async {
        while !journal
            .query_row(started, [], |r| r.get::<_, bool>(0))
            .unwrap()
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the start is saved");
}

/// Where the host's events stand now.
async fn position(f: &Fixture, cid: &str) -> String {
    let mut http = connection_offer_support::http(f, &f.client.credential).await;
    let all = serde_json::from_value(json!({})).unwrap();
    http.conversation_snapshot(cid, all).await.unwrap().cursor
}
