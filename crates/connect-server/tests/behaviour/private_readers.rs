//! Reading a conversation changes nothing. Readers are not refused by one
//! another, they are not refused while a private talk starts and ends
//! beside them, and no such change is refused or slowed because of them.
use super::private_switch_faults::{on_air, revoke, Scene};
use super::*;
use replace_support::Call;
use std::sync::atomic::AtomicBool;

const READERS: usize = 8;

/// What one reader met: its reads, those refused as busy, and its slowest.
type Met = (usize, usize, Duration);

async fn read(client: &mut CanonicalClient, cid: &str) -> Result<(), String> {
    let limit = serde_json::from_value(json!({"limit":100})).unwrap();
    match client.conversation_snapshot(cid, limit).await {
        Ok(_) => Ok(()),
        Err(error) => {
            let said = format!("{error:?}");
            assert!(
                said.contains("authority_unavailable") || said.contains("authority-busy"),
                "a read may be refused as busy and as nothing else: {said}"
            );
            eprintln!("a read was refused: {said}");
            Err(said)
        }
    }
}

async fn readers(call: &Call) -> Vec<CanonicalClient> {
    // RUST_LOG=connect_store::read_refusal=info names the place of a refusal.
    let _ = tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_writer(std::io::stderr)
        .try_init();
    let mut readers = Vec::new();
    for _ in 0..READERS {
        readers.push(CanonicalClient::open(call.observer.clone()).await.unwrap());
    }
    readers
}

/// Every reader reads without a pause until it is told to stop.
fn reading(
    readers: Vec<CanonicalClient>,
    cid: &str,
    stop: &Arc<AtomicBool>,
) -> Vec<tokio::task::JoinHandle<Met>> {
    let work = readers.into_iter().map(|mut client| {
        let (cid, stop) = (cid.to_owned(), stop.clone());
        tokio::spawn(async move {
            let mut met = (0, 0, Duration::ZERO);
            while !stop.load(Ordering::Acquire) {
                let from = Instant::now();
                met.1 += usize::from(read(&mut client, &cid).await.is_err());
                met.0 += 1;
                met.2 = met.2.max(from.elapsed());
            }
            met
        })
    });
    work.collect()
}

async fn total(work: Vec<tokio::task::JoinHandle<Met>>) -> Met {
    let mut all = (0, 0, Duration::ZERO);
    for one in work {
        let met = one.await.unwrap();
        all = (all.0 + met.0, all.1 + met.1, all.2.max(met.2));
    }
    all
}

/// Eight devices read the same conversation at the same moment, again and
/// again, while the call's sound runs and nothing is changed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn readers_of_a_call_that_nobody_changes_never_refuse_each_other() {
    const ROUNDS: usize = 200;
    let (call, mut scene) = Scene::new().await;
    let voices = scene.voices();
    on_air(&call, voices, async {
        let s = &mut scene;
        s.public(PUBLIC, "before").await;
        let mut alone = readers(&call).await;
        let mut refused_alone = 0;
        for _ in 0..ROUNDS {
            refused_alone += usize::from(read(&mut alone[0], &call.cid).await.is_err());
        }
        let gate = Arc::new(tokio::sync::Barrier::new(READERS));
        let work = alone.into_iter().map(|mut client| {
            let (gate, cid) = (gate.clone(), call.cid.clone());
            tokio::spawn(async move {
                let mut refused = 0;
                for _ in 0..ROUNDS {
                    gate.wait().await;
                    refused += usize::from(read(&mut client, &cid).await.is_err());
                }
                refused
            })
        });
        let work: Vec<_> = work.collect();
        // The call is heard all the while.
        s.public(AGAIN, "while eight read").await;
        let mut together = 0;
        for one in work {
            together += one.await.unwrap();
        }
        eprintln!(
            "readers at once: refused {refused_alone} of {ROUNDS} alone, {together} of {} together",
            ROUNDS * READERS
        );
        assert_eq!((refused_alone, together), (0, 0), "refused alone, together");
        s.public(PUBLIC, "after").await;
    })
    .await;
    scene.close(call).await;
}

/// Private talks start and end one after the other while eight devices read
/// without a pause. No read is refused, no start and no return is refused,
/// and the people are heard as the talk says.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn private_talks_come_and_go_beside_readers_and_nobody_is_refused() {
    const TALKS: usize = 10;
    let (call, mut scene) = Scene::new().await;
    let voices = scene.voices();
    on_air(&call, voices, async {
        let s = &mut scene;
        s.public(PUBLIC, "before").await;
        let stop = Arc::new(AtomicBool::new(false));
        let work = reading(readers(&call).await, &call.cid, &stop);
        let from = Instant::now();
        for talk in 0..TALKS {
            // Either answers `authority-busy` to the test if it is refused.
            let leg = s.consult(&call, &format!("consult-{talk}")).await;
            // After the return the caller hears the mark of this talk, so
            // each talk has its own.
            s.private(&leg, 0xA0 + talk as u8, "in the private talk").await;
            s.desk
                .give_back(&call, &leg, &format!("return-{talk}"))
                .await;
            s.public(if talk % 2 == 0 { AGAIN } else { PUBLIC }, "back")
                .await;
        }
        let took = from.elapsed();
        stop.store(true, Ordering::Release);
        let (reads, refused, slowest) = total(work).await;
        eprintln!(
            "beside {TALKS} private talks in {took:?}: {reads} reads, {refused} refused, slowest {slowest:?}"
        );
        assert!(reads > TALKS * READERS, "the readers read: {reads}");
        assert_eq!(refused, 0, "reads refused of {reads}");
        assert!(
            slowest < Duration::from_secs(2),
            "a read waited {slowest:?}"
        );
    })
    .await;
    scene.close(call).await;
}

/// A signed read that finds every reader of the database in use waits for
/// one, and while it waits it keeps its caller's admission. That wait is
/// short, so a revocation asked during it is not held up, and the read
/// answers busy long before the readers come back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_revocation_is_not_held_up_by_a_read_that_waits() {
    const HELD: Duration = Duration::from_millis(900);
    let (call, mut scene) = Scene::new().await;
    let voices = scene.voices();
    on_air(&call, voices, async {
        let s = &mut scene;
        s.public(PUBLIC, "before").await;
        let mut reader = readers(&call).await.pop().unwrap();
        read(&mut reader, &call.cid).await.unwrap();

        let store = call.f.server.store.clone();
        let (holding, held) = tokio::sync::oneshot::channel();
        let hold = tokio::task::spawn_blocking(move || {
            store
                .with_conversation_readers_held_for_test(|| {
                    holding.send(()).unwrap();
                    std::thread::sleep(HELD);
                })
                .unwrap();
        });
        held.await.unwrap();
        let cid = call.cid.clone();
        let reading = tokio::spawn(async move {
            let from = Instant::now();
            let limit = serde_json::from_value(json!({"limit":100})).unwrap();
            let answer = reader.conversation_snapshot(&cid, limit).await;
            (
                answer.map(drop).map_err(|e| format!("{e:?}")),
                from.elapsed(),
            )
        });
        // The read is waiting in the server now.
        tokio::time::sleep(Duration::from_millis(60)).await;
        let from = Instant::now();
        revoke(&call, &call.observer.credential).await;
        let revoked = from.elapsed();
        let (answer, read_took) = reading.await.unwrap();
        eprintln!("revoked after {revoked:?}; the read answered {answer:?} after {read_took:?}");
        assert!(answer.is_err(), "a read was answered without a reader");
        assert!(
            revoked < Duration::from_millis(400),
            "the revocation waited {revoked:?}"
        );
        assert!(
            read_took < Duration::from_millis(500),
            "the read waited {read_took:?}"
        );
        hold.await.unwrap();
        s.public(AGAIN, "after").await;
    })
    .await;
    scene.close(call).await;
}
