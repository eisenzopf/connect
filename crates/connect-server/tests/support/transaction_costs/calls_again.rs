//! TX-004, TX-005, TX-008: the same steps of a call asked again, asked with
//! other contents, asked by somebody who may not, and asked after a restart.
use super::connection_offer_support::{
    begin_offer, confirm, create_identity, end_connection, establish_call, guest_scope,
    offer_payload, offer_scope, room, subscribe, SESSION,
};
use super::*;

/// Send one command. The kind of its first answer, or the reason of a refusal.
async fn ask(
    client: &mut CanonicalClient,
    kind: &str,
    input: Value,
    scope: CommandScope,
) -> String {
    let request = client.send_value(kind, input, scope).await.unwrap();
    loop {
        let frame = tokio::time::timeout(Duration::from_secs(10), client.receive())
            .await
            .expect("an answer")
            .unwrap();
        let frame = frame.original();
        if frame["in_reply_to"] == request.as_str() {
            return match frame["payload"]["reason"].as_str() {
                Some(reason) if frame["type"] == "error" => reason.into(),
                _ => format!("{}:{}", frame["type"], frame["payload"]["state"]),
            };
        }
    }
}

const FAILED: &str = "\"operation.updated\":\"failed\"";

/// A replay tells the first result. Other contents under the name are refused.
fn told(case: &str, answer: &str) {
    let result = if case.contains("replay") {
        "\"operation.updated\":\"completed\""
    } else {
        "operation_conflict"
    };
    assert_eq!(answer, result, "{case}");
}

fn scope(cid: &str, connection: &str, operation: &str, revision: Option<u64>) -> CommandScope {
    CommandScope {
        expected_revision: revision,
        ..offer_scope(cid, connection, operation)
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_step_of_a_call_asked_again_or_without_the_right_writes_nothing() {
    let mut meter = Meter::start().await;
    let mut r = room(guest_scope(), vec![]).await;
    let outsider = create_identity(&r.f, "outsider").await;
    let outsider =
        identities::party_with_scope(&r.f, &outsider, 97, vec!["audio".into()], guest_scope());
    let mut outsider = CanonicalClient::open(outsider).await.unwrap();
    meter.calibrate(&r.f.server.store);
    for (client, name) in [(&mut r.host, "host"), (&mut r.guest, "guest")] {
        let (conn, op, voice) = (
            format!("{name}-conn"),
            format!("{name}-offer"),
            format!("{name}-voice"),
        );
        let pending = begin_offer(client, &r.cid, &conn, &op, &voice).await;
        confirm(client, &pending).await;
    }
    // A voice can be chosen once its offer is saved, a moment after the answer.
    tokio::time::sleep(Duration::from_secs(1)).await;
    subscribe(&mut r.host, &r.cid, "host-conn", "hears", "guest-voice").await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    meter.clear();

    let hears = |stream: &str| json!({"subscriptions":[{"strm_id":stream}]});
    let over = |why: &str| json!({"reason_code":1000,"reason":why});
    let cid = r.cid.clone();
    let offer = scope(&cid, "host-conn", "host-offer", Some(0));
    let listen = scope(&cid, "host-conn", "hears", Some(1));
    let other = |op: &str, revision| scope(&cid, "host-conn", op, revision);
    for (case, kind, input, scope) in [
        (
            "TX-005 replay of an offer",
            "connection.offer",
            offer_payload("host-voice"),
            offer.clone(),
        ),
        (
            "TX-005 refusal of another offer",
            "connection.offer",
            offer_payload("other-voice"),
            offer.clone(),
        ),
        (
            "TX-008 replay of a subscription",
            "stream.subscribe",
            hears("guest-voice"),
            listen.clone(),
        ),
        (
            "TX-008 refusal of another subscription",
            "stream.subscribe",
            hears("nobody"),
            listen.clone(),
        ),
    ] {
        let answer = meter
            .step(case, &[], ask(&mut r.host, kind, input, scope))
            .await;
        told(case, &answer);
    }
    // A command that was accepted and then fails is a saved result of its own.
    let nobody = ask(
        &mut r.host,
        "stream.subscribe",
        hears("nobody"),
        other("nobody", Some(2)),
    );
    let answer = meter
        .step(
            // Accepted and then answered with its failure. No device was asked.
            "TX-008 choice of an unknown stream",
            &[2, 2],
            nobody,
        )
        .await;
    assert_eq!(answer, FAILED);
    // The failed command is also refused with its reason.
    let refusal = r.host.receive().await.unwrap();
    assert_eq!(
        refusal.original()["payload"]["reason"],
        "resource_not_found"
    );
    for (case, kind, input, scope) in [
        (
            "TX-005 refusal of an outsider's offer",
            "connection.offer",
            offer_payload("out"),
            scope(&cid, "out-conn", "out", Some(0)),
        ),
        (
            "TX-008 refusal of an outsider's subscription",
            "stream.subscribe",
            hears("guest-voice"),
            other("out-hears", Some(2)),
        ),
        (
            "TX-004 refusal of an outsider's end",
            "connection.end",
            over("finished"),
            other("out-ends", None),
        ),
    ] {
        let answer = meter
            .step(case, &[], ask(&mut outsider, kind, input, scope))
            .await;
        assert_eq!(answer, "forbidden", "{case}");
    }
    let guests = ask(
        &mut r.guest,
        "connection.end",
        over("finished"),
        other("guest-ends", None),
    );
    let answer = meter
        .step(
            "TX-004 refusal to end another person's connection",
            &[],
            guests,
        )
        .await;
    assert_eq!(answer, "forbidden");
    end_connection(&mut r.host, &cid, "host-conn", "host-end").await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    meter.clear();
    let ended = other("host-end", None);
    for (case, why) in [
        ("TX-004 replay of a connection's end", "finished"),
        ("TX-004 refusal of another end", "other"),
    ] {
        let again = ask(&mut r.host, "connection.end", over(why), ended.clone());
        let answer = meter.step(case, &[], again).await;
        told(case, &answer);
    }

    let connection_offer_support::Room { f, host, .. } = r;
    drop((host, outsider));
    let f = restart(f).await;
    let mut host = CanonicalClient::open(f.client.clone()).await.unwrap();
    tokio::time::sleep(Duration::from_millis(500)).await;
    meter.clear();
    for (case, kind, input, scope) in [
        (
            "TX-005 replay of an offer after a restart",
            "connection.offer",
            offer_payload("host-voice"),
            offer,
        ),
        (
            "TX-008 replay of a subscription after a restart",
            "stream.subscribe",
            hears("guest-voice"),
            listen,
        ),
        (
            "TX-004 replay of a connection's end after a restart",
            "connection.end",
            over("finished"),
            ended,
        ),
    ] {
        let answer = meter
            .step(case, &[], ask(&mut host, kind, input, scope))
            .await;
        told(case, &answer);
    }
    f.server.shutdown().await.unwrap();
}

/// A person without a device cannot be chosen. The choice is answered with its
/// failure, no device is asked, and nothing is kept for later.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_choice_of_a_person_without_a_device_is_saved_as_failed() {
    let mut meter = Meter::start().await;
    let mut r = room(guest_scope(), vec![]).await;
    meter.calibrate(&r.f.server.store);
    let pending = begin_offer(&mut r.host, &r.cid, "host-conn", "host-offer", "host-voice").await;
    confirm(&mut r.host, &pending).await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    let guest = r.participants[&r.guest_config.identity_id].clone();
    let choice = json!({"subscriptions": [{"from_participant": guest, "kinds": ["audio"]}]});
    let early = scope(&r.cid, "host-conn", "hears-too-early", Some(1));
    let asked = meter
        .step(
            "TX-008 choice of a person without a device",
            &[2, 2],
            ask(&mut r.host, "stream.subscribe", choice, early),
        )
        .await;
    assert_eq!(asked, FAILED);
    r.f.server.shutdown().await.unwrap();
}
