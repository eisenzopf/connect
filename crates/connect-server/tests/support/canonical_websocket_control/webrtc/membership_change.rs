//! People come and go while two browsers talk. Only the person who left
//! loses their media, and nobody else's connection is touched.
use super::*;
use connect_client::membership::MembershipOutcome;
use std::time::Instant;

pub(super) type Frames = mpsc::Receiver<rvoip_core::stream::MediaFrame>;

pub(super) struct Talk {
    pub(super) f: Fixture,
    pub(super) cid: String,
    recipient: String,
    pub(super) sockets: [Peer; 2],
    pub(super) browsers: [Browser; 2],
    pub(super) hears: [Frames; 2],
    _tracks: [Arc<rvoip_webrtc::media::WebRtcMediaStream>; 2],
    _host: Arc<SignalingHost>,
}

pub(super) async fn talk() -> Talk {
    talk_as(|f| f.client.clone()).await
}

/// The first person speaks with the credential that `first` chooses.
pub(super) async fn talk_as(first: impl FnOnce(&Fixture) -> CanonicalClientConfig) -> Talk {
    let mut f = configured_end_scope("EdDSA", 12, None, true).await;
    let _host = host(&f).await;
    let other = canonical_webtransport_media::other(&f);
    provision_config(&f, &f.client, 0).await;
    provision_config(&f, &other, 1).await;
    let (cid, initiator, recipient) = canonical_webtransport_media::accepted(&f, &other).await;
    f.client = first(&f);
    let mut first = Peer::open(&f).await;
    let mut second = Peer::open_config(&f, &other).await;
    let a = Browser::join(&f, &mut first, &f.client, &cid, 0).await;
    let b = Browser::join(&f, &mut second, &other, &cid, 1).await;
    listen(&f, &mut first, &f.client, &cid, 0, &recipient).await;
    listen(&f, &mut second, &other, &cid, 1, &initiator).await;
    let (track_a, mut hears_a) = receiver(&a.peer, 0).await;
    let (track_b, mut hears_b) = receiver(&b.peer, 1).await;
    audible(&mut hears_a, -1).await;
    audible(&mut hears_b, 1).await;
    Talk {
        f,
        cid,
        recipient,
        sockets: [first, second],
        browsers: [a, b],
        hears: [hears_a, hears_b],
        _tracks: [track_a, track_b],
        _host,
    }
}

impl Talk {
    pub(super) async fn finish(self) {
        for browser in self.browsers {
            browser.leave().await;
        }
        for mut ws in self.sockets {
            let _ = ws.socket.close(None).await;
        }
        self.f.server.shutdown().await.unwrap();
    }
}

async fn change(
    client: &mut CanonicalClient,
    cid: &str,
    operation: &str,
    payload: Value,
) -> MembershipOutcome {
    let rooms = client.list_conversations(Default::default()).await.unwrap();
    let room = rooms.conversations.iter().find(|room| room.id == cid);
    let revision = Some(room.unwrap().revision);
    let payload = serde_json::from_value(payload).unwrap();
    client
        .participant_change(cid, operation, revision, payload)
        .await
        .unwrap()
}

fn loud(frame: &rvoip_core::stream::MediaFrame) -> bool {
    frame.payload.len() == 160
        && frame
            .payload
            .iter()
            .all(|b| decode(*b).unsigned_abs() > 20_000)
}

/// The longest pause between frames that carry the other person's voice.
fn longest_pause(rx: Frames) -> (CancellationToken, tokio::task::JoinHandle<(Duration, bool)>) {
    let stop = CancellationToken::new();
    let stopped = stop.clone();
    let task = tokio::spawn(async move {
        let mut rx = rx;
        let (mut last, mut longest) = (Instant::now(), Duration::ZERO);
        loop {
            let alive = tokio::select! {
                _ = stopped.cancelled() => None,
                frame = rx.recv() => Some(frame),
            };
            if alive.is_none() || alive.as_ref().is_some_and(|f| f.as_ref().is_some_and(loud)) {
                longest = longest.max(last.elapsed());
                last = Instant::now();
            }
            match alive {
                None => return (longest, true),
                Some(None) => return (longest.max(last.elapsed()), false),
                Some(Some(_)) => {}
            }
        }
    });
    (stop, task)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn people_coming_and_going_never_hang_up_on_the_browsers_in_a_call() {
    let Talk {
        f,
        cid,
        sockets,
        browsers,
        hears: [a, b],
        _tracks,
        _host,
        ..
    } = talk().await;
    let store = f.server.store.clone();
    let admin = store.authenticate(&f.admin).unwrap().credential_id;
    let mut client = CanonicalClient::open(f.client.clone()).await.unwrap();
    let command = ProvisioningCommand::Identity {
        operation_id: "newcomer".into(),
        alias: "newcomer".into(),
        kind: IdentityKind::Human,
        display_name: None,
    };
    let outcome = store.execute_provisioning(&admin, command).unwrap();
    let ProvisioningOutcome::Identity { identity_id, .. } = outcome else {
        panic!("identity outcome")
    };
    let pauses = [a, b].map(longest_pause);
    for n in 0..8 {
        let add = json!({"type":"conversation.participant.add",
            "payload":{"identity_id":identity_id,"kind":"human","role":"observer"}});
        let added = change(&mut client, &cid, &format!("add-{n}"), add).await;
        let MembershipOutcome::Participant { participant, .. } = added else {
            panic!("membership outcome")
        };
        tokio::time::sleep(Duration::from_millis(100)).await;
        let remove = json!({"type":"conversation.participant.remove",
            "payload":{"participant_id":participant.participant_id,"reason":"done"}});
        change(&mut client, &cid, &format!("remove-{n}"), remove).await;
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    tokio::time::sleep(Duration::from_millis(500)).await;
    for (stop, task) in pauses {
        stop.cancel();
        let (pause, alive) = task.await.unwrap();
        eprintln!("longest pause: {pause:?}");
        assert!(alive && pause < Duration::from_millis(500), "{pause:?}");
    }
    client.shutdown().await.unwrap();
    for browser in browsers {
        browser.leave().await;
    }
    for mut ws in sockets {
        ws.socket.close(None).await.unwrap();
    }
    f.server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_removed_person_is_cut_off_at_once_and_the_other_browser_stays() {
    let mut talk = talk().await;
    let mut client = CanonicalClient::open(talk.f.client.clone()).await.unwrap();
    let remove = json!({"type":"conversation.participant.remove",
        "payload":{"participant_id":talk.recipient,"reason":"left-the-team"}});
    change(&mut client, &talk.cid, "remove-other", remove).await;
    let removed = Instant::now();
    // A connected listener without a source keeps receiving silence. The
    // removed person's connection closes, so nothing at all arrives there.
    let [stays, gone] = &mut talk.hears;
    let closed = tokio::time::timeout(Duration::from_secs(5), async {
        let quiet = Duration::from_millis(300);
        while let Ok(Some(_)) = tokio::time::timeout(quiet, gone.recv()).await {}
        removed.elapsed() - quiet
    });
    let closed = closed.await.expect("the removed person stays connected");
    eprintln!("removed person cut off after {closed:?}");
    assert!(closed < Duration::from_secs(1), "{closed:?}");
    inaudible(stays).await;
    client.shutdown().await.unwrap();
    talk.finish().await;
}
