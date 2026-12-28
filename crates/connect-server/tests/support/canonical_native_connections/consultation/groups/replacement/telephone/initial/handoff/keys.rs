//! Keys pressed on the phone, and keys sent to it, around a handoff. A key can
//! be a digit of a card number, so it follows the same audience as the sound.
use super::*;

/// One key held down on the phone, as RFC 4733 events in its audio.
struct HeldKey {
    timestamp: u32,
    sequence: u16,
    samples: u16,
}
impl HeldKey {
    async fn event(&mut self, phone: &PeerSip, first: bool, end: bool) {
        let target = phone.media_target.lock().unwrap().unwrap();
        let mut packet = vec![0x80, if first { 0x80 | 101 } else { 101 }];
        packet.extend_from_slice(&self.sequence.to_be_bytes());
        packet.extend_from_slice(&self.timestamp.to_be_bytes());
        packet.extend_from_slice(&0x1357_9bdfu32.to_be_bytes());
        packet.extend_from_slice(&[7, if end { 0x8a } else { 10 }]);
        packet.extend_from_slice(&self.samples.to_be_bytes());
        phone.media.send_to(&packet, target).await.unwrap();
        self.sequence += 1;
    }
    async fn press(phone: &PeerSip) -> Self {
        // Every key has its own time and its own packets.
        let index = phone
            .info_sequence
            .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        let mut key = Self {
            timestamp: 54_000 + index * 40_000,
            sequence: 40_000 + index as u16 * 400,
            samples: 400,
        };
        key.event(phone, true, false).await;
        key
    }
    async fn hold<T>(&mut self, phone: &PeerSip, until: impl std::future::Future<Output = T>) -> T {
        tokio::pin!(until);
        loop {
            tokio::select! { biased;
                done = &mut until => return done,
                _ = tokio::time::sleep(Duration::from_millis(50)) => {
                    self.samples += 400;
                    self.event(phone, false, false).await;
                }
            }
        }
    }
    async fn release(mut self, phone: &PeerSip) {
        self.samples += 400;
        for _ in 0..3 {
            self.event(phone, false, true).await;
        }
    }
}

/// The keys of the phone that arrived at each person, a second from now.
pub(super) async fn arrive(peers: &mut [Peer], cid: &str) -> Vec<Vec<String>> {
    tokio::time::sleep(Duration::from_secs(1)).await;
    let mut arrived = Vec::new();
    for peer in peers {
        arrived.push(received_until_now(peer, cid).await);
    }
    arrived
}

/// Read up to the answer to a question asked now. A read that is given up
/// half-way would end the connection.
pub(super) async fn received_until_now(peer: &mut Peer, cid: &str) -> Vec<String> {
    let mut keys = Vec::new();
    let scope = CommandScope {
        conversation_id: Some(cid.into()),
        ..Default::default()
    };
    let question = json!({"operation_id": format!("offer-{}", peer.id)});
    let Ok(question) = peer
        .client
        .send_value("operation.get", question, scope)
        .await
    else {
        return keys;
    };
    while let Ok(frame) = peer.client.receive().await {
        if frame.scope(rvoip_uctp::v2::Scope::Reply) == Some(question.as_str()) {
            break;
        }
        if frame.kind() == "dtmf.received" {
            let key = frame.original()["payload"]["digits"].as_str().unwrap();
            keys.push(key.to_owned());
        }
    }
    keys
}

/// The phone sends "5" in its signalling and "7" in its audio. Which of them
/// each person gets. The server drops a key that arrives while its own records
/// are held (received-dtmf.md), so the phone presses again until those who
/// should get both have them. Whatever anyone else gets stays in the answer.
pub(super) async fn pressed(
    phone: &PeerSip,
    peers: &mut [Peer],
    cid: &str,
    should: &[usize],
) -> Vec<String> {
    let mut all = vec![std::collections::BTreeSet::new(); peers.len()];
    for _ in 0..4 {
        received::send_info(phone).await;
        let mut key = HeldKey::press(phone).await;
        key.hold(phone, tokio::time::sleep(Duration::from_millis(160)))
            .await;
        key.release(phone).await;
        for (all, new) in all.iter_mut().zip(arrive(peers, cid).await) {
            all.extend(new);
        }
        if !should.is_empty() && should.iter().all(|who| all[*who].len() == 2) {
            break;
        }
    }
    all.into_iter()
        .map(|keys| keys.into_iter().collect())
        .collect()
}

/// One person sends a key to the phone. Whether the phone gets it. "Busy" says
/// that nothing was sent. An accepted key can also meet a busy moment on its way
/// out, before anything was sent, so ask twice more for one that doesn't arrive.
pub(super) async fn reaches_the_phone(
    phone: &PeerSip,
    peer: &mut Peer,
    cid: &str,
    digit: &str,
) -> bool {
    let signal = format!("Signal={digit}");
    let arrived = || {
        let info = phone.info.lock().unwrap();
        info.iter()
            .any(|packet| String::from_utf8_lossy(packet).contains(&signal))
    };
    assert!(!arrived(), "{digit} was sent before");
    let mut tries = 0;
    let mut lost = 0;
    let asked = tokio::time::Instant::now();
    loop {
        tries += 1;
        let sent = peer
            .client
            .send_native_dtmf(
                CommandScope {
                    operation_id: Some(format!("key-{digit}-{tries}")),
                    conversation_id: Some(cid.into()),
                    session_id: Some("native-session".into()),
                    connection_id: Some(peer.id.clone()),
                    expected_revision: None,
                },
                digit,
                100,
                "info",
            )
            .await;
        // Shown only when a test fails.
        println!("key {digit}: {sent:?}, try {tries}, {:?}", asked.elapsed());
        let busy = matches!(&sent, Err(error) if format!("{error:?}").contains("authority-busy"));
        if busy && asked.elapsed() < Duration::from_secs(5) {
            tokio::time::sleep(Duration::from_millis(100)).await;
            continue;
        }
        let until = tokio::time::Instant::now() + Duration::from_secs(1);
        while !arrived() && tokio::time::Instant::now() < until {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        if arrived() {
            return true;
        }
        lost += 1;
        if sent.is_err() || lost == 3 {
            return false;
        }
    }
}

/// Hand the call over while the phone holds a key down. It is pressed before
/// the switch and released after it.
pub(super) async fn held_over_the_switch(
    f: &Fixture,
    phone: &PeerSip,
    peers: &mut [Peer],
    controller: &mut CanonicalHttpClient,
    command: &TransitionCommand,
) {
    let pause = f
        .server
        .service
        .pause_canonical_handoff_recording_for_test(&command.operation_id)
        .unwrap();
    let mut key = HeldKey::press(phone).await;
    let switched = async {
        controller.transition(command.clone()).await.unwrap();
        tokio::time::timeout(Duration::from_secs(8), pause.entered())
            .await
            .unwrap();
    };
    with_live_media(peers, Some(GIVES), key.hold(phone, switched)).await;
    key.release(phone).await;
    pause.release();
}
