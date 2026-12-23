//! A browser that arrived by a device move takes its ordinary commands on the
//! same signed socket, while the other person's browser stays where it was.
use super::*;

const LIVE: f32 = 660.0;
const RETAINED: f32 = 1230.0;

struct Moved<'a> {
    cid: &'a str,
    candidate: &'a str,
}

impl Moved<'_> {
    fn request(&self, kind: &str, operation: &str, revision: u64, payload: Value) -> Value {
        let mut request = scoped(self.cid, 0, kind, operation, revision, payload);
        request["connid"] = json!(self.candidate);
        request
    }

    fn update(&self, operation: &str, revision: u64, payload: Value) -> Value {
        self.request("connection.update", operation, revision, payload)
    }
}

/// The recorded outcome and its acknowledgment, both on the original socket.
async fn outcome(target: &mut Peer, request: Value) -> Value {
    let id = target.send(request, true).await;
    let frame = target.read().await;
    assert_eq!(frame.original()["in_reply_to"], id);
    assert_eq!(frame.kind(), "operation.updated", "{:?}", frame.original());
    let last = target.read().await;
    assert_eq!(last.original()["in_reply_to"], id);
    assert!(
        matches!(last.kind(), "ack" | "error"),
        "{:?}",
        last.original()
    );
    frame.original()["payload"].clone()
}

pub(super) async fn playing<T>(
    b: &mut Received,
    c: &mut Received,
    work: impl std::future::Future<Output = T>,
) -> T {
    private_marker::with_original_playout(
        [&mut b.audio, &mut b.video, &mut c.audio, &mut c.video],
        work,
    )
    .await
    .expect("commands must keep both media paths open")
}

pub(super) async fn heard(b: &mut Received, c: &mut Received, moved: bool) {
    drain(b);
    drain(c);
    opus::tone(&mut b.audio, LIVE, !moved).await;
    drain(c);
    opus::tone(&mut c.audio, RETAINED, false).await;
}

/// Returns the stream revision after the last accepted command.
pub(super) async fn run(
    f: &Fixture,
    config: &CanonicalClientConfig,
    target: &mut Peer,
    cid: &str,
    candidate: &str,
    owner: &str,
    retained: &str,
    mut revision: u64,
    b: &mut Received,
    c: &mut Received,
) -> u64 {
    let moved = Moved { cid, candidate };
    let mute = moved.update(
        "rtc-moved-mute",
        revision,
        json!({"action":"mute","streams":["replacement-audio"]}),
    );
    // The credential and the device are right, the physical peer is not.
    playing(b, c, async {
        let mut foreign = Peer::open_config(f, config).await;
        denied_ready(&mut foreign, mute.clone()).await;
        foreign.socket.close(None).await.unwrap();
    })
    .await;
    heard(b, c, true).await;

    let muted = playing(b, c, outcome(target, mute.clone())).await;
    assert_eq!(muted["state"], "completed", "{muted}");
    assert_eq!(muted["result"]["stream_revision"], revision + 1);
    revision += 1;
    tokio::time::sleep(Duration::from_millis(300)).await;
    heard(b, c, false).await;
    // The reply was lost: the same operation has the same result, once.
    let mut again = mute.clone();
    again["id"] = json!(uuid::Uuid::new_v4().to_string());
    assert_eq!(playing(b, c, outcome(target, again)).await, muted);
    // The same name for another intent is a conflict and has no effect.
    let changed = moved.update(
        "rtc-moved-mute",
        revision - 1,
        json!({"action":"unmute","streams":["replacement-audio"]}),
    );
    let id = target.send(changed, true).await;
    let answer = playing(b, c, target.read()).await;
    assert_eq!(answer.original()["in_reply_to"], id);
    assert_eq!(answer.kind(), "error", "{:?}", answer.original());
    assert_eq!(answer.original()["payload"]["code"], 409);
    heard(b, c, false).await;

    for (operation, payload, audible) in [
        (
            "rtc-moved-unmute",
            json!({"action":"unmute","streams":["replacement-audio"]}),
            true,
        ),
        (
            "rtc-moved-hold",
            json!({"action":"hold","details":{"direction":"recvonly"}}),
            false,
        ),
        ("rtc-moved-resume", json!({"action":"resume"}), true),
    ] {
        let done = playing(
            b,
            c,
            outcome(target, moved.update(operation, revision, payload)),
        )
        .await;
        assert_eq!(done["state"], "completed", "{operation} {done}");
        revision += 1;
        assert_eq!(done["result"]["stream_revision"], revision);
        tokio::time::sleep(Duration::from_millis(300)).await;
        heard(b, c, audible).await;
    }

    // Commands a browser never had stay closed, whoever owns the connection.
    for (kind, operation, payload) in [
        (
            "capability.advertise",
            "rtc-moved-catalogue",
            json!({"by_participant":owner,"capabilities":{"audio_codecs":[{"name":"opus"}]},"trigger":"endpoint-change"}),
        ),
        (
            "connection.update",
            "rtc-moved-quality",
            json!({"action":"quality","quality_interval_ms":700}),
        ),
        (
            "stream.subscribe",
            "rtc-moved-screen",
            json!({"subscriptions":[{"from_participant":retained,"kinds":["screen"]}]}),
        ),
    ] {
        let request = moved.request(kind, operation, revision, payload);
        playing(
            b,
            c,
            refused(target, request, "unsupported-media-profile", 501),
        )
        .await;
    }
    // The other browser is still owned by the ledger, so this Session cannot
    // vouch for it. That is a refusal, never a selection of nobody.
    let listen = moved.request(
        "stream.subscribe",
        "rtc-moved-listen",
        revision,
        json!({"subscriptions":[{"from_participant":retained,"kinds":["audio"]}]}),
    );
    let refusal = playing(b, c, outcome(target, listen)).await;
    assert_eq!(refusal["state"], "failed", "{refusal}");
    assert_eq!(refusal["problem"]["code"], "forbidden", "{refusal}");
    assert!(refusal.get("result").is_none());
    heard(b, c, true).await;
    revision
}
