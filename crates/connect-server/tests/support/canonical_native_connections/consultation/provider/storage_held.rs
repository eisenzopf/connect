//! Audio with an AI assistant while storage is busy with something else.
use super::*;
use connect_store::{AuthorityMode, AuthorityScope, AuthorityWait, Store};

#[derive(Clone, Copy, Debug)]
enum Held {
    Writer,
    Sql,
}

impl Held {
    /// Holds storage until `released` answers. `locked` tells when it is held.
    fn hold(
        self,
        store: &Store,
        cid: &str,
        locked: tokio::sync::oneshot::Sender<()>,
        released: std::sync::mpsc::Receiver<()>,
    ) {
        let wait = || {
            locked.send(()).unwrap();
            released.recv_timeout(Duration::from_secs(6)).unwrap();
        };
        match self {
            Self::Writer => {
                let scope = AuthorityScope::conversation(cid, AuthorityMode::Write).unwrap();
                let writer = store
                    .acquire_authority(&[scope], &AuthorityWait::new(Duration::from_secs(5)))
                    .unwrap();
                wait();
                drop(writer);
            }
            Self::Sql => store.with_exclusive_sql_held_for_test(wait).unwrap(),
        }
    }
}

/// One second of speech both ways is 50 packets each way. Three in five leaves
/// room for a slow test machine. Audio that waits for storage passes none.
pub(super) const HEARD: usize = 30;

pub(super) async fn verify(
    f: &Fixture,
    cid: &str,
    primary: &mut CanonicalClient,
    handle: u16,
    clock: tokio::time::Instant,
    sequence: &mut u32,
    to_assistant: &AtomicUsize,
) {
    for held in [Held::Writer, Held::Sql] {
        let (locked, is_locked) = tokio::sync::oneshot::channel();
        let (release, released) = std::sync::mpsc::channel();
        let (store, room) = (f.server.store.clone(), cid.to_owned());
        let holder =
            tokio::task::spawn_blocking(move || held.hold(&store, &room, locked, released));
        // Keep both people talking while the lock is being taken.
        let mut ready = std::pin::pin!(is_locked);
        while tokio::time::timeout(Duration::ZERO, &mut ready)
            .await
            .is_err()
        {
            talk(primary, handle, clock, sequence, Duration::from_millis(20)).await;
        }
        // Audio that was already on its way does not count.
        talk(primary, handle, clock, sequence, Duration::from_millis(250)).await;
        to_assistant.store(0, Ordering::SeqCst);
        let to_person = talk(primary, handle, clock, sequence, Duration::from_secs(1)).await;
        let to_assistant = to_assistant.load(Ordering::SeqCst);
        release.send(()).unwrap();
        holder.await.unwrap();
        println!("{held:?} held for 1 s: assistant heard {to_assistant}, person heard {to_person}");
        assert!(
            to_assistant >= HEARD && to_person >= HEARD,
            "{held:?} held: assistant heard {to_assistant}, person heard {to_person}"
        );
    }
}

/// The person speaks for `time`. Returns how many packets of speech they heard.
pub(super) async fn talk(
    primary: &mut CanonicalClient,
    handle: u16,
    clock: tokio::time::Instant,
    sequence: &mut u32,
    time: Duration,
) -> usize {
    use rvoip_uctp::substrate::{
        pack_rtp_datagram, unpack_rtp_datagram, RtpDatagram, RtpMediaPayload,
    };
    let mut heard = 0;
    let mut tick = tokio::time::interval(Duration::from_millis(20));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let end = tokio::time::sleep(time);
    tokio::pin!(end);
    loop {
        tokio::select! {
            _ = &mut end => return heard,
            _ = tick.tick() => {
                let speech = (0..160).map(|n| if n % 16 < 8 { 0x80 } else { 0x00 });
                let packet = pack_rtp_datagram(&RtpDatagram {
                    flags: 0,
                    stream_local_id: handle,
                    seq: *sequence,
                    rtp: RtpMediaPayload {
                        payload: speech.collect::<Vec<_>>().into(),
                        payload_type: 0,
                        sequence_number: *sequence as u16,
                        timestamp: (clock.elapsed().as_micros() * 8 / 1000) as u32,
                        ssrc: 0x4736_0001,
                    },
                });
                primary.send_native_media_datagram(&packet.unwrap()).unwrap();
                *sequence += 1;
            }
            packet = primary.receive_native_media_datagram() => {
                let packet = unpack_rtp_datagram(&packet.unwrap()).unwrap();
                heard += usize::from(packet.rtp.payload.iter().any(|b| !matches!(*b, 0xff | 0x7f)));
            }
        }
    }
}
