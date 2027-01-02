//! A server that was killed cannot hang up. The phone of that call goes on
//! sending to the sound port it had, and after the restart a new call to the
//! same carrier can get exactly that port. Nobody in the new call may hear the
//! earlier phone, and it may not hear them.
use super::*;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

/// The phone of a call that the server no longer knows. It sends 50 packets a
/// second to every port in `ports` and counts what it is sent.
struct EarlierPhone {
    heard: Arc<AtomicUsize>,
    task: tokio::task::JoinHandle<()>,
}
impl Drop for EarlierPhone {
    fn drop(&mut self) {
        self.task.abort();
    }
}
impl EarlierPhone {
    fn goes_on(media: tokio::net::UdpSocket, ports: std::ops::RangeInclusive<u16>) -> Self {
        let heard = Arc::new(AtomicUsize::new(0));
        let count = heard.clone();
        let task = tokio::spawn(async move {
            let mut tick = tokio::time::interval(Duration::from_millis(20));
            let (mut sequence, mut bytes) = (40_000u16, [0; 4096]);
            loop {
                tokio::select! {
                    _ = tick.tick() => {
                        sequence = sequence.wrapping_add(1);
                        let mut packet = vec![0x80, 0];
                        packet.extend_from_slice(&sequence.to_be_bytes());
                        packet.extend_from_slice(&(u32::from(sequence) * 160).to_be_bytes());
                        // Two calls of a carrier do not share an SSRC.
                        packet.extend_from_slice(&0x6561_726cu32.to_be_bytes());
                        packet.extend_from_slice(&marked_frame());
                        for port in ports.clone() {
                            let _ = media.send_to(&packet, ("127.0.0.1", port)).await;
                        }
                    }
                    got = media.recv_from(&mut bytes) => {
                        // A closed port answers with an error, not a packet.
                        count.fetch_add(usize::from(got.is_ok()), Ordering::Relaxed);
                    }
                }
            }
        });
        Self { heard, task }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_phone_of_a_call_before_the_restart_is_not_heard_in_a_new_call() {
    let mut host = Host::start("EdDSA").await;
    let mut route = configure_phone(&mut host, Phone::new(true).await).await;
    let call = establish_call(&host).await;
    transfer_to_phone(&host, &call, &route, "before-the-restart").await;
    let port = route.phone.server_audio().unwrap().port();

    // Few ports, so that the new call gets one that the earlier phone sends to.
    let telephone = host.config.telephone.as_mut().unwrap();
    (telephone.media_port_start, telephone.media_port_end) = (port, port + 7);
    // The new call goes to another phone at the same address.
    let phone = Phone::new(true).await;
    telephone.routes[0].policy.sip_authority = phone.address.to_string();
    host.restart().await;
    let mut before = std::mem::replace(&mut route.phone, phone);
    let silent = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let earlier = EarlierPhone::goes_on(
        std::mem::replace(&mut before.media, silent),
        port..=port + 7,
    );

    let mut call = rejoined(&host, call, "back").await;
    let (reader, _) = host.device(&host.owner.identity_id, "after-reader", &[]);
    let revision = topology_revision(&reader, &call.cid).await;
    let mut command = replace_command("after-the-restart", &call.cid, revision, &route.endpoint);
    command.connection_id = Some("back-old".into());
    let TransitionIntent::Replace {
        retained_connid, ..
    } = &mut command.intent
    else {
        unreachable!()
    };
    *retained_connid = "back-remote".into();
    let mut controller = Controller::open(&host, REPLACE_OPS).await;
    controller.http.transition(command.clone()).await.unwrap();
    // The person picks up and says nothing at first, so the server hears the
    // earlier phone before theirs. Their confirmation digits arrive all the same.
    assert!(
        route
            .phone
            .wait_for(Method::Ack, Duration::from_secs(10))
            .await
    );
    tokio::time::sleep(Duration::from_millis(500)).await;
    let done = answer_and_confirm(&route.phone, &mut controller, &command).await;
    assert_eq!(state_of(&done), "completed", "{}", shown(&done));
    let given = route.phone.server_audio().unwrap().port();
    assert!((port..=port + 7).contains(&given), "{given} is not reused");

    // While the phone is silent, its silence is what the other person gets,
    // once its last words before the switch have arrived.
    tokio::time::sleep(Duration::from_millis(300)).await;
    earlier.heard.store(0, Ordering::Relaxed);
    drain(&mut call.remote).await;
    let until = Instant::now() + Duration::from_millis(1500);
    let mut foreign = 0;
    while let Ok(Ok(bytes)) =
        tokio::time::timeout_at(until, call.remote.client.receive_native_media_datagram()).await
    {
        foreign += usize::from(pcmu_payload(&bytes).is_some_and(|(_, p, _)| audible(&p)));
    }
    assert_eq!(foreign, 0, "sound of the earlier phone in the new call");
    assert!(hears_phone(&route.phone, &mut call.remote).await > 30);
    assert!(phone_hears(&mut call.remote, &route.phone).await > 30);
    assert_eq!(
        earlier.heard.load(Ordering::Relaxed),
        0,
        "the earlier phone was sent sound of the new call"
    );
    drop(earlier);
    close(call).await;
    host.finish().await;
}
