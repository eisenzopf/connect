//! Actual Service/UCTP resource wait, real Store writer and fresh activation.
use super::*;
use rvoip_uctp::v2::payloads::{OperationState, OperationUpdated};
use connect_store::{AuthorityMode, AuthorityScope, AuthorityWait};

#[tokio::test]
async fn production_live_subscription_prepares_without_domain_reader_then_activates_original_once()
{
    scenario(false).await;
}
#[tokio::test]
async fn production_live_subscription_fresh_video_withdrawal_refuses_cut_and_preserves_original_audio(
) {
    scenario(true).await;
}

fn local_handle(answer: &Envelope, stream: &str) -> u16 {
    answer.original()["payload"]["substrate_setup"]["streams"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["strm_id"] == stream)
        .unwrap()["stream_local_id"]
        .as_u64()
        .unwrap() as u16
}
/// The original subscription as its sender reads it.
async fn observe(f: &Fixture, cid: &str, until: tokio::time::Instant) -> OperationUpdated {
    let read = operation_read(f, &f.client.credential, cid, "quarantine-add-video");
    tokio::time::timeout_at(until, read)
        .await
        .expect("original subscription observation cutoff")
        .expect("observe same original operation")
}
/// The device was asked once, however often the answer is read.
fn asked_once(f: &Fixture) {
    let c = rusqlite::Connection::open(&f.config.database).unwrap();
    assert_eq!(command_facts(&c, "quarantine-add-video").issued, 1);
}
async fn target_state(f: &Fixture, cid: &str) -> Value {
    listed_connection(f, cid, "quarantine-target").await
}

async fn scenario(withdraw_video: bool) {
    let f = Fixture::with_native_stream_scope("EdDSA", 12).await;
    ready_endpoint(&f).await;
    let config = party_with_capabilities(
        &f,
        &f.peer.identity_id,
        211,
        false,
        vec!["audio".into(), "video".into()],
    );
    let mut target = CanonicalClient::open(f.client.clone()).await.unwrap();
    let mut source = CanonicalClient::open(config.clone()).await.unwrap();
    let cid = session_with_media(
        &f,
        &mut target,
        "voice+video",
        json!({"audio":["g.711-mu"],"video":["vp8"]}),
    )
    .await;
    let target_answer = negotiate_av(&mut target, &cid, "quarantine-target-offer", "quarantine-target",
        json!([{"id":"quarantine-monitor","kind":"audio","direction":"sendrecv","codec_preferences":["g.711-mu"]}])).await;
    let source_answer = negotiate_av(&mut source, &cid, "quarantine-source-offer", "quarantine-source",
        json!([{"id":"quarantine-voice","kind":"audio","direction":"sendrecv","codec_preferences":["g.711-mu"]},
               {"id":"quarantine-camera","kind":"video","direction":"sendonly","codec_preferences":["vp8"]}])).await;
    wait_native_operation(&f, &f.client.credential, &cid, "quarantine-target-offer").await;
    wait_native_operation(&f, &config.credential, &cid, "quarantine-source-offer").await;
    stream_control(
        &mut target,
        &cid,
        "quarantine-target",
        "quarantine-select-audio",
        1,
        "stream.subscribe",
        json!({"subscriptions":[{"strm_id":"quarantine-voice"}]}),
    )
    .await;
    let sh = local_handle(&source_answer, "quarantine-voice");
    let th = local_handle(&target_answer, "quarantine-monitor");
    let vh = local_handle(&source_answer, "quarantine-camera");
    let mut clients = vec![source, target];
    assert_audio_reaches_other_participant(&mut clients, sh, &[th], 41000).await;
    let before = target_state(&f, &cid).await;
    let scope = CommandScope {
        conversation_id: Some(cid.clone()),
        session_id: Some("native-session".into()),
        connection_id: Some("quarantine-target".into()),
        operation_id: Some("quarantine-add-video".into()),
        expected_revision: Some(2),
    };
    // One existing eight-second control budget: no extra offer, resubmission or
    // renewed deadline while the actual native adapter awaits its signed answer.
    let until = tokio::time::Instant::now() + Duration::from_secs(8);
    let input =
        json!({"subscriptions":[{"strm_id":"quarantine-voice"},{"strm_id":"quarantine-camera"}]});
    let request = tokio::time::timeout_at(
        until,
        clients[1].send_value("stream.subscribe", input.clone(), scope.clone()),
    )
    .await
    .unwrap()
    .unwrap();
    let callback = loop {
        let frame = tokio::time::timeout_at(until, clients[1].receive_control())
            .await
            .unwrap()
            .unwrap();
        match frame.kind() {
            "connection.offer" => break frame,
            "operation.updated" => {
                assert_eq!(frame.original()["in_reply_to"], request);
                assert_eq!(
                    frame.original()["payload"]["operation_id"],
                    "quarantine-add-video"
                );
                assert!(matches!(
                    frame.original()["payload"]["state"].as_str(),
                    Some("accepted" | "preparing")
                ));
            }
            "ack" => assert_eq!(frame.original()["in_reply_to"], request),
            _ => panic!("unexpected original subscription frame: {}", frame.kind()),
        }
    };
    assert_eq!(
        callback.scope(rvoip_uctp::v2::Scope::Operation),
        Some("quarantine-add-video")
    );
    assert_eq!(
        callback.original()["payload"]["substrate_setup"]["revision"],
        3
    );
    assert_eq!(
        target_state(&f, &cid).await,
        before,
        "unanswered resource preparation cannot publish a new route"
    );
    let preparing = observe(&f, &cid, until).await;
    assert_eq!(
        preparing.state,
        OperationState::Preparing
    );
    assert!(preparing.record_id.is_some());
    asked_once(&f);
    // Actual Audio remains active while the adapter's real Video preparation is
    // stalled on the SAME signed answer, rather than a synthetic test callback.
    tokio::time::timeout_at(
        until,
        assert_audio_reaches_other_participant(&mut clients, sh, &[th], 41200),
    )
    .await
    .unwrap();

    let store = f.server.store.clone();
    let identity = f.client.identity_id.clone();
    let room = cid.clone();
    let writer = tokio::task::spawn_blocking(move || {
        let held = store.acquire_authority(
            &[
                AuthorityScope::identity(&identity, AuthorityMode::Write)?,
                AuthorityScope::conversation(&room, AuthorityMode::Write)?,
            ],
            &AuthorityWait::new(Duration::from_millis(500)),
        )?;
        if withdraw_video {
            store.withdraw_native_session_video_for_test(
                &held,
                "native-session",
                "quarantine-target",
            )?;
        }
        drop(held);
        connect_protocol::Result::Ok(())
    })
    .await
    .expect("original writer task joined");
    let writer_progressed = writer.is_ok();
    // Counterfactual writer refusal is asserted only AFTER original peers and
    // server join, so even the old held-reader implementation retains custody.
    let withdrawn = withdraw_video && writer_progressed;
    let p = &callback.original()["payload"];
    let streams = p["substrate_setup"]["streams"].as_array().unwrap().iter().map(|s| json!({
        "id":s["strm_id"], "kind":s["kind"], "direction":match s["direction"].as_str().unwrap() {"sendonly"=>"recvonly","recvonly"=>"sendonly",_=>"sendrecv"}, "codec":s["codec"]
    })).collect::<Vec<_>>();
    let answer = serde_json::from_value(json!({"by_participant":p["by_participant"],"substrate":"quic","capabilities":av_capabilities(),"streams_answered":streams,"substrate_setup":p["substrate_setup"]})).unwrap();
    tokio::time::timeout_at(
        until,
        clients[1].answer_connection_offer(&callback, answer, &scope),
    )
    .await
    .unwrap()
    .unwrap();
    if withdrawn {
        // The resource token cannot act as permission; a fresh ordinary authority
        // plus the exact original plan must refuse newly withdrawn Video.
        loop {
            let frame = tokio::time::timeout_at(until, clients[1].receive_control())
                .await
                .unwrap()
                .unwrap();
            assert_ne!(
                frame.kind(),
                "connection.offer",
                "no second preparation/offer after refusal"
            );
            assert_eq!(frame.original()["in_reply_to"], request);
            // The server itself refused to activate it, so the failure is
            // known and told as such.
            if frame.kind() == "ack" {
                continue;
            }
            assert_eq!(frame.kind(), "operation.updated");
            let state = frame.original()["payload"]["state"].as_str().unwrap();
            if state == "failed" {
                assert_eq!(frame.original()["payload"]["problem"]["code"], "forbidden");
                break;
            }
            assert_eq!(state, "preparing");
        }
        // A response may precede completion of the same owned historical
        // recorder under transient metadata pressure. Observe only its SAME
        // operation within the already-running original control deadline.
        let after = loop {
            let value = observe(&f, &cid, until).await;
            assert_eq!(value.record_id, preparing.record_id);
            if value.state == OperationState::Failed {
                break value;
            }
            assert_eq!(value.state, OperationState::Preparing);
            tokio::time::sleep_until(
                (tokio::time::Instant::now() + Duration::from_millis(20)).min(until),
            )
            .await;
        };
        assert!(after.result.is_none());
        assert_eq!(after.problem.unwrap()["code"], "forbidden");
        asked_once(&f);
        assert_eq!(
            target_state(&f, &cid).await,
            before,
            "refused activation leaves old bindings/generation intact"
        );
    } else {
        let (extra_offer, complete) = finish_original_control(
            &mut clients[1],
            scope,
            request,
            "stream.subscribe",
            input,
            "completed",
            None,
            until,
        )
        .await;
        assert!(
            extra_offer.is_none(),
            "same prepared resources activate without another offer"
        );
        assert_eq!(
            complete.original()["payload"]["record_id"],
            json!(preparing.record_id)
        );
        let after = observe(&f, &cid, until).await;
        assert_eq!(after.record_id, preparing.record_id);
        assert_eq!(after.result.as_ref().unwrap()["resources_changed"], true);
        assert_eq!(after.result.as_ref().unwrap()["stream_revision"], 3);
        let video = local_handle(&callback, "quarantine-camera");
        let (sources, targets) = clients.split_at_mut(1);
        assert_vp8_routes(&sources[0], &mut targets[0], vh, video).await;
    }
    assert_audio_reaches_other_participant(&mut clients, sh, &[th], 41400).await;
    wait_slots(&f, 2).await;
    assert_eq!(
        crate::sdk_handles::journal::mutations(&f, "quarantine-add-video"),
        1,
        "same original logical reservation"
    );
    asked_once(&f);
    for client in clients {
        client.shutdown().await.unwrap();
    }
    f.server.shutdown().await.unwrap();
    assert!(
        writer_progressed,
        "actual domain writer or current session acceptance mutation failed during original resource wait: {writer:?}"
    );
}

#[path = "subscription_quarantine/overlap.rs"]
mod overlap;
