//! One tone for two people: one on a device and one on a phone. Core's record
//! of the call can be busy while the server prepares each delivery.
use super::*;
use connect_service::{ToneGate, ToneStop};
use rvoip_core::staged_streams::{metadata_release::ReleaseRwLock, DtmfSourceLockForTest as Lock};

#[path = "telephone_moved_authority.rs"]
mod moved_authority;

/// The moved call, with the third person now also listening on their device.
pub(super) async fn device_and_phone() -> Moved {
    let mut m = Moved::new().await;
    let person = &mut m.person;
    join_audio(
        &mut person.client,
        &m.call.cid,
        "third-offer",
        THIRD,
        "third-voice",
    )
    .await;
    wait_completed(
        &m.host,
        &person.config.credential,
        &m.call.cid,
        "third-offer",
    )
    .await;
    m
}

/// Wait for the next tone at the person's device.
pub(super) async fn next_tone(client: &mut CanonicalClient) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while receive_control(client).await.unwrap().kind() != "dtmf.received" {}
    })
    .await
    .expect("the device got its tone");
}

/// How many more tones the person's device gets until it stays quiet. This is
/// the last read: the client closes itself when a read is abandoned.
async fn tones_received(client: &mut CanonicalClient) -> usize {
    let mut count = 0;
    while let Ok(frame) =
        tokio::time::timeout(Duration::from_secs(1), receive_control(client)).await
    {
        count += usize::from(frame.unwrap().kind() == "dtmf.received");
    }
    count
}

/// Hold the call's own Core record from another thread until told to stop.
pub(super) struct Held {
    release: Option<std::sync::mpsc::Sender<()>>,
    thread: Option<std::thread::JoinHandle<()>>,
}
impl Held {
    pub(super) fn new(host: &Host) -> Self {
        let record: std::sync::Arc<ReleaseRwLock<_>> = host
            .server()
            .service
            .canonical_session_metadata_for_test(SESSION)
            .unwrap();
        let (release, stop) = std::sync::mpsc::channel();
        let (ready, started) = std::sync::mpsc::channel();
        let thread = std::thread::spawn(move || {
            let _guard = record.write().unwrap();
            ready.send(()).unwrap();
            let _ = stop.recv();
        });
        started.recv().unwrap();
        Self {
            release: Some(release),
            thread: Some(thread),
        }
    }
}
impl Drop for Held {
    fn drop(&mut self) {
        drop(self.release.take());
        self.thread.take().unwrap().join().unwrap();
    }
}

/// Both deliveries wait for the record and then send, each exactly once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_device_and_a_phone_each_get_one_tone_when_the_call_record_was_busy() {
    let mut m = device_and_phone().await;
    let held = Held::new(&m.host);
    let release = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(500)).await;
        drop(held);
    });
    assert_eq!(tone(&m.host, &mut m.call, "tone-both").await, Ok(()));
    release.await.unwrap();
    assert_eq!(tones_received(&mut m.person.client).await, 1, "device");
    assert_eq!(m.route.phone.count(Method::Info), 1, "phone");
    m.finish().await;
}

/// The wait ends with the delivery's own time limit. Nothing was written, so
/// both are recorded as not started and nothing is sent afterwards.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_call_record_that_stays_busy_ends_both_tones_as_not_started() {
    let mut m = device_and_phone().await;
    let held = Held::new(&m.host);
    let refused = tone(&m.host, &mut m.call, "tone-late").await.unwrap_err();
    drop(held);
    assert_eq!(
        refused.matches("\"disposition\":\"not_started\"").count(),
        2,
        "{refused}"
    );
    assert_eq!(tones_received(&mut m.person.client).await, 0, "device");
    assert_eq!(m.route.phone.count(Method::Info), 0, "phone");
    m.finish().await;
}

/// Several tones without any help from the test. The two deliveries of one
/// tone can also get in each other's way.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_device_and_a_phone_each_get_every_tone_once() {
    let mut m = device_and_phone().await;
    for index in 1..=8 {
        let id = format!("tone-{index}");
        assert_eq!(tone(&m.host, &mut m.call, &id).await, Ok(()), "{id}");
    }
    assert_eq!(tones_received(&mut m.person.client).await, 8, "device");
    assert_eq!(m.route.phone.count(Method::Info), 8, "phone");
    m.finish().await;
}

/// The four locks around the sender. `None` is the flow's signal lock.
const SOURCE_LOCKS: [Option<Lock>; 4] = [
    None,
    Some(Lock::Controller),
    Some(Lock::Credential),
    Some(Lock::Port),
];
fn stop_tones(m: &Moved, stop: ToneStop) -> std::sync::Arc<ToneGate> {
    m.host.server().service.stop_tones_for_test(stop).unwrap()
}

/// Core's record of the call's people is held when the server takes a key in.
/// The key waits for the release instead of being refused, and arrives once. A
/// record that stays held refuses the key in the end, and the next one works.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_key_waits_for_a_held_record_of_the_people_instead_of_being_refused() {
    let mut m = device_and_phone().await;
    let gate = stop_tones(&m, ToneStop::Capturing);
    let release = async {
        tokio::time::timeout(Duration::from_secs(5), gate.met(1))
            .await
            .expect("the key met the held record");
        gate.release();
    };
    let (sent, ()) = tokio::join!(tone(&m.host, &mut m.call, "tone-waits"), release);
    assert_eq!(sent, Ok(()));
    next_tone(&mut m.person.client).await;
    assert_eq!(m.route.phone.count(Method::Info), 1);

    let gate = stop_tones(&m, ToneStop::Capturing);
    let started = Instant::now();
    let refused = tone(&m.host, &mut m.call, "tone-refused").await;
    let waited = started.elapsed();
    gate.release();
    let refused = refused.unwrap_err();
    assert!(refused.contains("authority-busy"), "{refused}");
    assert!(waited < Duration::from_secs(1), "{waited:?}");

    assert_eq!(tone(&m.host, &mut m.call, "tone-after").await, Ok(()));
    assert_eq!(tones_received(&mut m.person.client).await, 1, "device");
    assert_eq!(m.route.phone.count(Method::Info), 2, "phone");
    m.finish().await;
}

/// Both deliveries are refused by the same held lock while they prepare. After
/// its release each sends the tone once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn each_lock_of_the_sender_can_be_busy_while_both_deliveries_prepare() {
    let mut m = device_and_phone().await;
    for (index, lock) in SOURCE_LOCKS.into_iter().enumerate() {
        let gate = stop_tones(&m, ToneStop::Preparing(lock));
        let id = format!("tone-preparing-{index}");
        let refused = async {
            tokio::time::timeout(Duration::from_secs(1), gate.met(2))
                .await
                .expect("both deliveries met the held lock");
            gate.release();
        };
        let (result, ()) = tokio::join!(tone(&m.host, &mut m.call, &id), refused);
        assert_eq!(result, Ok(()), "{lock:?}");
        next_tone(&mut m.person.client).await;
        assert_eq!(m.route.phone.count(Method::Info), index + 1, "{lock:?}");
    }
    assert_eq!(tones_received(&mut m.person.client).await, 0, "repeated");
    m.finish().await;
}

/// The lock is taken after both deliveries prepared. The writes wait for its
/// release and then happen once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn each_lock_of_the_sender_can_be_busy_before_the_first_write() {
    let mut m = device_and_phone().await;
    for (index, lock) in SOURCE_LOCKS.into_iter().enumerate() {
        let gate = stop_tones(&m, ToneStop::Writing(lock));
        let id = format!("tone-writing-{index}");
        let phone = &m.route.phone;
        let held = async {
            tokio::time::timeout(Duration::from_secs(5), gate.met(2))
                .await
                .expect("both deliveries prepared");
            tokio::time::sleep(Duration::from_millis(100)).await;
            assert_eq!(phone.count(Method::Info), index, "{lock:?}");
            gate.release();
        };
        let (result, ()) = tokio::join!(tone(&m.host, &mut m.call, &id), held);
        assert_eq!(result, Ok(()), "{lock:?}");
        next_tone(&mut m.person.client).await;
        assert_eq!(m.route.phone.count(Method::Info), index + 1, "{lock:?}");
    }
    assert_eq!(tones_received(&mut m.person.client).await, 0, "repeated");
    m.finish().await;
}

/// Both deliveries are prepared when the sender's credential is revoked.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_sender_revoked_after_preparation_sends_no_tone() {
    let mut m = device_and_phone().await;
    let gate = stop_tones(&m, ToneStop::Prepared);
    let scope = CommandScope {
        conversation_id: Some(m.call.cid.clone()),
        session_id: Some(SESSION.into()),
        connection_id: Some(REMOTE.into()),
        operation_id: Some("tone-revoked".into()),
        expected_revision: None,
    };
    {
        let send = m
            .call
            .remote
            .client
            .send_native_dtmf(scope, "5", 100, "info");
        let stopped = async {
            tokio::time::timeout(Duration::from_secs(5), gate.met(2))
                .await
                .expect("both deliveries were prepared");
            m.host.revoke(&m.call.remote_config.credential).await;
            gate.release();
        };
        let (answer, ()) = tokio::join!(send, stopped);
        observe(
            "the revoked sender's answer",
            format!("{:?}", answer.is_ok()),
        );
    }
    assert_eq!(tones_received(&mut m.person.client).await, 0, "device");
    no_tone(&m.route.phone, "revoked after preparation").await;
    m.finish().await;
}

/// Both writes wait for the sender's lock, and `end` runs meanwhile. The lock
/// is released right after it, before anything checks on a timer. Returns the
/// tones at the device and at the phone, and whether `end` had to wait for
/// the writes. A removal waits for them, because they still read the roster.
async fn ends_while_the_writes_wait(
    m: &mut Moved,
    id: &str,
    end: impl std::future::Future<Output = ()>,
) -> (usize, usize, bool) {
    let gate = stop_tones(m, ToneStop::Writing(None));
    let scope = CommandScope {
        conversation_id: Some(m.call.cid.clone()),
        session_id: Some(SESSION.into()),
        connection_id: Some(REMOTE.into()),
        operation_id: Some(id.into()),
        expected_revision: None,
    };
    let send = m
        .call
        .remote
        .client
        .send_native_dtmf(scope, "5", 100, "info");
    let ended = async {
        tokio::time::timeout(Duration::from_secs(5), gate.met(2))
            .await
            .expect("both deliveries prepared");
        tokio::pin!(end);
        let waited = tokio::time::timeout(Duration::from_millis(500), &mut end)
            .await
            .is_err();
        gate.release();
        if waited {
            end.await;
        }
        waited
    };
    let (answer, waited) = tokio::join!(send, ended);
    observe(id, answer.map(|update| shown(&update)).unwrap_or_default());
    tokio::time::sleep(Duration::from_secs(1)).await;
    let device = tones_received(&mut m.person.client).await;
    let phone = m.route.phone.count(Method::Info);
    observe(id, format!("device={device} phone={phone} waited={waited}"));
    (device, phone, waited)
}

/// The answer to the cancel has arrived before the lock is released.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_tone_cancelled_while_its_writes_wait_goes_to_nobody() {
    let mut m = device_and_phone().await;
    // Only the sender's own credential may withdraw its tone.
    let sender = m.host.http_config(&m.call.remote_config.credential);
    let mut http = CanonicalHttpClient::open(sender).await.unwrap();
    let scope = CommandScope {
        connection_id: Some(REMOTE.into()),
        operation_id: Some("cancel-the-tone".into()),
        ..source_scope(&m.call.cid)
    };
    let cancel = async {
        let reply = http
            .request_value(
                "operation.cancel",
                json!({"operation_id":"tone-cancelled"}),
                scope,
            )
            .await
            .unwrap();
        reply.ack().unwrap();
    };
    let result = ends_while_the_writes_wait(&mut m, "tone-cancelled", cancel).await;
    assert_eq!(result, (0, 0, false));
    m.finish().await;
}

/// The phone hangs up, and the server has recorded it, before the release.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_phone_that_hangs_up_while_its_write_waits_gets_no_tone() {
    let mut m = device_and_phone().await;
    let (bye, reader) = (m.route.phone.hanging_up(), m.transfer.reader.clone());
    let (cid, connection) = (m.call.cid.clone(), m.phone.clone());
    let hang_up = async {
        bye.await;
        let limit = Duration::from_secs(5);
        let left = wait_connection(&reader, &cid, &connection, "retired", limit).await;
        assert_eq!(left.map(|(state, _)| state).as_deref(), Some("retired"));
    };
    let (_, at_phone, _) = ends_while_the_writes_wait(&mut m, "tone-hung-up", hang_up).await;
    assert_eq!(at_phone, 0);
    m.finish().await;
}

/// The phone's owner is removed from the conversation before the release.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_recipient_removed_while_the_write_waits_gets_no_tone() {
    let mut m = device_and_phone().await;
    let gone = removal_of_the_owner(&m.host, &m.call);
    let (_, at_phone, _) = ends_while_the_writes_wait(&mut m, "tone-removed", gone).await;
    assert_eq!(at_phone, 0);
    m.finish().await;
}
