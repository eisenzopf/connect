//! The phone got its answer, so its key counts, whatever the server did just then.
use super::*;

pub(in super::super) const SIGNAL: &str = "received-while-busy";
pub(in super::super) const SLOW: &str = "received-beside-slow";

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_initial_sip_keys_reach_everybody_else_at_once_beside_a_slow_listener() {
    initial_selected_signal_case(
        false,
        "EdDSA",
        EndpointTransport::Telephone,
        "participant",
        false,
        Some(SLOW),
    )
    .await;
}

pub(in super::super) async fn beside_a_slow_listener(
    f: &Fixture,
    peer: &PeerSip,
    slow: &mut Peer,
    cid: &str,
) {
    let (mut free, _) = fanout::sibling(f, peer, slow, cid).await;
    let keys = ["1", "2", "3"];
    let busy = f
        .server
        .service
        .busy_tone_listener_for_test("native-session", "initial-native")
        .unwrap();
    for key in keys {
        send_key(peer, key.chars().next().unwrap()).await;
    }
    hears(&mut free, &keys).await;
    // Held until here, so nothing that the other one heard waited for it.
    drop(busy);
    hears(slow, &keys).await;
}

pub(in super::super) async fn hears(listener: &mut Peer, keys: &[&str]) {
    for key in keys {
        let frame = tokio::time::timeout(Duration::from_millis(1500), received(listener))
            .await
            .unwrap_or_else(|_| panic!("{} never got key {key}", listener.id));
        assert_eq!(frame.original()["payload"]["digits"], *key);
    }
    assert!(
        tokio::time::timeout(Duration::from_millis(250), received(listener))
            .await
            .is_err(),
        "one key arrived twice"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_initial_sip_keys_pressed_while_the_session_changes_arrive_once_and_in_order() {
    for algorithm in ["EdDSA", "ES256"] {
        initial_selected_signal_case(
            false,
            algorithm,
            EndpointTransport::Telephone,
            "participant",
            false,
            Some(SIGNAL),
        )
        .await;
    }
}

pub(in super::super) async fn exercise(f: &Fixture, peer: &PeerSip, native: &mut Peer) {
    for source in ["sip-info", "rfc4733"] {
        let service = f.server.service.clone();
        let (entered, held) = tokio::sync::oneshot::channel();
        let (release, released) = std::sync::mpsc::channel();
        let holder = tokio::task::spawn_blocking(move || {
            service
                .with_core_session_held_for_test("native-session", || {
                    entered.send(()).unwrap();
                    released.recv_timeout(Duration::from_secs(5)).unwrap();
                })
                .unwrap()
        });
        held.await.unwrap();
        if source == "sip-info" {
            let (packet, _) = send_info(peer).await;
            // The phone is told that its key arrived, during the hold.
            peer.info_response(&packet).await;
        } else {
            send_rfc(peer).await;
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        release.send(()).unwrap();
        holder.await.unwrap();
        // This one meets nothing and must not overtake the first.
        send_info(peer).await;
        for expected in [source, "sip-info"] {
            let frame = tokio::time::timeout(Duration::from_secs(5), received(native))
                .await
                .unwrap_or_else(|_| panic!("a key by {expected} was lost"));
            assert_eq!(frame.original()["payload"]["source"], expected);
            assert_eq!(frame.original()["payload"]["digits"], "5");
        }
    }
    assert!(
        tokio::time::timeout(Duration::from_millis(250), received(native))
            .await
            .is_err(),
        "one key arrived twice"
    );
    assert_eq!(peer.unique(), 1);
}

async fn received(native: &mut Peer) -> rvoip_uctp::v2::Envelope {
    loop {
        let frame = native.client.receive().await.unwrap();
        if frame.kind() == "dtmf.received" {
            return frame;
        }
    }
}
