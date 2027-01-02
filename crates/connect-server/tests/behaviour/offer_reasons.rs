//! What a device is told when its offer was answered and then did not finish.
use super::*;
use rvoip_uctp::v2::{auth_dispatch::DispatchError, native_negotiation::NativeOfferError};
use tokio_util::sync::CancellationToken;

fn offer(stream: &str) -> serde_json::Value {
    serde_json::json!({"substrate":"quic","capabilities":pcmu_capabilities(),"streams_offered":[{
        "id":stream,"kind":"audio","direction":"sendrecv","codec_preferences":["g.711-mu"]}]})
}

/// The problem that ends the one offer of this client that is still open. The
/// server's own parameter request may or may not have left before it.
async fn told(client: &mut CanonicalClient, within: Duration) -> (u64, String, String) {
    let until = Instant::now() + within;
    loop {
        let frame = tokio::time::timeout_at(until, client.receive())
            .await
            .expect("the offer never ended for its device");
        let frame = frame.unwrap();
        if frame.kind() != "error" {
            continue;
        }
        let problem = &frame.original()["payload"];
        let text = |name: &str| problem[name].as_str().unwrap().to_owned();
        return (
            problem["code"].as_u64().unwrap(),
            text("category"),
            text("reason"),
        );
    }
}

/// Every way in which an answered exchange can end is made to happen once.
/// Only a missing right is called "forbidden". The same device then joins.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_answered_offer_that_does_not_finish_says_why() {
    use DispatchError as Lane;
    use NativeOfferError as Ended;
    let host = Host::start("EdDSA").await;
    let mut call = negotiate_call(&host).await;
    activate_call(&mut call).await;
    let cid = call.cid.clone();
    let (config, _) = host.device(&host.peer.identity_id, "second", &["stream.subscribe"]);
    let mut client = CanonicalClient::open(config.clone()).await.unwrap();
    let busy = (503, "authorization", "authority_unavailable");
    let full = (429, "capacity", "capacity_exceeded");
    let ended = (409, "state", "resource_closed");
    let refused = (403, "auth", "forbidden");
    let mut seen = Vec::new();
    let mut wanted = Vec::new();
    for (index, (fault, expected)) in [
        (Ended::NotReady, busy),
        (Ended::NegotiationBusy, busy),
        (Ended::Dispatch(Lane::AuthorityBusy), busy),
        (Ended::Dispatch(Lane::StorageUnavailable), busy),
        (Ended::Capacity, full),
        (Ended::Dispatch(Lane::Capacity), full),
        (Ended::Deadline, (409, "state", "resource_expired")),
        (Ended::Cancelled, ended),
        (Ended::Dispatch(Lane::Closed), ended),
        (Ended::Dispatch(Lane::SubmissionUnknown), ended),
        (Ended::Conflict, (409, "conflict", "operation_conflict")),
        (Ended::Confirmation, (400, "validation", "invalid_request")),
        (Ended::Authority, refused),
        (Ended::Scope, refused),
        (Ended::Dispatch(Lane::Authority), refused),
    ]
    .into_iter()
    .enumerate()
    {
        let name = format!("ended-{index}");
        let now = CancellationToken::new();
        now.cancel();
        let service = &host.server().service;
        service
            .fail_answered_offer_for_test(&name, fault, now)
            .unwrap();
        let scope = CommandScope {
            conversation_id: Some(cid.clone()),
            session_id: Some(SESSION.into()),
            connection_id: Some(name.clone()),
            operation_id: Some(name.clone()),
            expected_revision: Some(0),
        };
        client
            .send_value("connection.offer", offer(&name), scope)
            .await
            .unwrap();
        let answer = receive_control(&mut client).await.unwrap();
        assert_eq!(answer.kind(), "connection.answer", "{fault:?}");
        let (code, category, reason) = told(&mut client, Duration::from_secs(8)).await;
        seen.push(format!("{fault:?}: {code} {category} {reason}"));
        let (code, category, reason) = expected;
        wanted.push(format!("{fault:?}: {code} {category} {reason}"));
    }
    eprintln!("{}", seen.join("\n"));
    assert_eq!(seen, wanted);
    let held = hold_offer(
        &mut client,
        (&cid, SESSION),
        "joins",
        "second",
        offer("second-voice"),
    )
    .await;
    held.confirm(&mut client).await;
    wait_completed(&host, &config.credential, &cid, "joins").await;
    let _ = client.shutdown().await;
    let _ = call.old.client.shutdown().await;
    let _ = call.remote.client.shutdown().await;
    host.finish().await;
}

/// The device never confirms. Its offer runs out of time, which is no refusal.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_offer_that_is_never_confirmed_is_told_as_expired() {
    let host = Host::start("EdDSA").await;
    let mut call = negotiate_call(&host).await;
    activate_call(&mut call).await;
    let (mut config, _) = host.device(&host.peer.identity_id, "silent", &["stream.subscribe"]);
    // A device that hears nothing for this long gives up its connection, so it
    // must be more patient than an offer lives.
    config.timeout_ms = 60_000;
    let mut client = CanonicalClient::open(config).await.unwrap();
    let _held = hold_offer(
        &mut client,
        (&call.cid, SESSION),
        "silent",
        "silent",
        offer("silent-voice"),
    )
    .await;
    assert_eq!(
        told(&mut client, Duration::from_secs(40)).await,
        (409, "state".into(), "resource_expired".into())
    );
    let _ = client.shutdown().await;
    let _ = call.old.client.shutdown().await;
    let _ = call.remote.client.shutdown().await;
    host.finish().await;
}

/// Somebody whose rights changed while the offer waited learns nothing about
/// the state of the server, whatever ended the exchange.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn whoever_lost_the_right_to_an_offer_is_told_nothing_else() {
    let host = Host::start("EdDSA").await;
    let mut call = negotiate_call(&host).await;
    activate_call(&mut call).await;
    let cid = call.cid.clone();
    let (reader, _) = host.device(&host.owner.identity_id, "reader", &[]);
    let (config, _) = host.device(&host.peer.identity_id, "demoted", &["stream.subscribe"]);
    let mut client = CanonicalClient::open(config).await.unwrap();
    let when = CancellationToken::new();
    let service = &host.server().service;
    service
        .fail_answered_offer_for_test("demoted", NativeOfferError::Capacity, when.clone())
        .unwrap();
    let _held = hold_offer(
        &mut client,
        (&cid, SESSION),
        "demoted",
        "demoted",
        offer("demoted-voice"),
    )
    .await;
    only_listens(&host, &reader, &cid, call.remote_participant.clone()).await;
    when.cancel();
    assert_eq!(
        told(&mut client, Duration::from_secs(8)).await,
        (403, "auth".into(), "forbidden".into())
    );
    let _ = client.shutdown().await;
    let _ = call.old.client.shutdown().await;
    let _ = call.remote.client.shutdown().await;
    host.finish().await;
}

/// What happens to other people in the moment after a device got its answer
/// and before the server asks for its parameters.
#[derive(Clone, Copy, Debug)]
enum Meanwhile {
    /// The first sound of the two others starts the call.
    Active,
    /// Somebody else's device gets its connection.
    Joined,
}

/// Nobody's rights change in that moment, so the device gets in.
async fn joins_while(meanwhile: Meanwhile) {
    let host = Host::start("EdDSA").await;
    let mut call = negotiate_call(&host).await;
    let cid = call.cid.clone();
    let (config, _) = host.device(&host.peer.identity_id, "between", &["stream.subscribe"]);
    let mut client = CanonicalClient::open(config.clone()).await.unwrap();
    let (other, _) = host.device(&host.owner.identity_id, "other", &["stream.subscribe"]);
    let mut other = CanonicalClient::open(other).await.unwrap();
    let go_on = CancellationToken::new();
    let service = &host.server().service;
    service
        .hold_answered_offer_for_test("between", go_on.clone())
        .unwrap();
    let scope = connect_client::canonical::CommandScope {
        conversation_id: Some(cid.clone()),
        session_id: Some(SESSION.into()),
        connection_id: Some("between".into()),
        operation_id: Some("between".into()),
        expected_revision: Some(0),
    };
    let offered = offer("between-voice");
    client
        .send_value("connection.offer", offered.clone(), scope.clone())
        .await
        .unwrap();
    let answer = receive_control(&mut client).await.unwrap();
    assert_eq!(answer.kind(), "connection.answer");
    match meanwhile {
        Meanwhile::Active => activate_call(&mut call).await,
        Meanwhile::Joined => {
            join_audio(&mut other, &cid, "other", "other", "other-voice").await;
            wait_completed(&host, &host.owner.credential, &cid, "other").await;
        }
    }
    go_on.cancel();
    let callback = receive_control(&mut client).await.unwrap();
    assert_eq!(
        callback.kind(),
        "connection.offer",
        "{meanwhile:?} {:?}",
        callback.original()
    );
    let mirrored = mirrored_answer(&callback, &offered["capabilities"]);
    client
        .answer_connection_offer(&callback, serde_json::from_value(mirrored).unwrap(), &scope)
        .await
        .unwrap();
    wait_completed(&host, &config.credential, &cid, "between").await;
    for client in [client, other, call.old.client, call.remote.client] {
        let _ = client.shutdown().await;
    }
    host.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_device_joins_while_the_call_becomes_active_right_after_its_answer() {
    joins_while(Meanwhile::Active).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_device_joins_while_somebody_else_connects_right_after_its_answer() {
    joins_while(Meanwhile::Joined).await;
}
