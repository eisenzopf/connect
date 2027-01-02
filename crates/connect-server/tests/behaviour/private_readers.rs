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

/// One live subscription of a reader: asked, and asked again from where it
/// stands, as a client renews it.
struct Subscribed {
    client: CanonicalClient,
    cid: String,
    cursor: Option<String>,
}

impl Subscribed {
    /// Ask for the subscription, or for its renewal. The answer and the
    /// time it took.
    async fn ask(&mut self) -> (Result<(), String>, Duration) {
        let mut query = json!({"live":true,"lease_seconds":30,"limit":10});
        if let Some(cursor) = &self.cursor {
            query["after"] = json!(cursor);
        }
        let from = Instant::now();
        let query = serde_json::from_value(query).unwrap();
        let answer = self.client.subscribe_conversation(&self.cid, query).await;
        let took = from.elapsed();
        match answer {
            Ok(batch) => {
                let details = batch.ack().unwrap().details.clone().unwrap();
                assert_eq!(details["resync_required"], false, "{details}");
                self.cursor = Some(details["cursor"].as_str().unwrap().to_owned());
                (Ok(()), took)
            }
            Err(error) => (Err(format!("{error:?}")), took),
        }
    }
}

/// A Session change of the call that lasts `time`, begun before this
/// returns.
async fn change_for(call: &Call, time: Duration) -> tokio::task::JoinHandle<()> {
    let (service, cid) = (call.f.server.service.clone(), call.cid.clone());
    let change = tokio::spawn(async move {
        service
            .hold_session_change_for_test(&cid, time)
            .await
            .unwrap();
    });
    tokio::time::sleep(Duration::from_millis(20)).await;
    change
}

/// A subscription asked for, and renewed, while the call is being changed
/// for a tenth of a second is served once the change is over.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_subscription_is_started_and_renewed_beside_a_short_change() {
    const CHANGE: Duration = Duration::from_millis(100);
    let (call, mut scene) = Scene::new().await;
    let voices = scene.voices();
    on_air(&call, voices, async {
        let s = &mut scene;
        s.public(PUBLIC, "before").await;
        let mut reader = Subscribed {
            client: readers(&call).await.pop().unwrap(),
            cid: call.cid.clone(),
            cursor: None,
        };
        for (talk, what) in ["the first page", "a renewal", "a second renewal"]
            .into_iter()
            .enumerate()
        {
            if talk != 0 {
                // A renewal with nothing new to read does not look at the
                // Session. A private talk leaves events after the cursor.
                let leg = s.consult(&call, &format!("consult-{talk}")).await;
                s.private(&leg, 0xA0 + talk as u8, "in the private talk")
                    .await;
                s.desk
                    .give_back(&call, &leg, &format!("return-{talk}"))
                    .await;
                s.public(AGAIN, "back").await;
            }
            let change = change_for(&call, CHANGE).await;
            let (answer, took) = reader.ask().await;
            eprintln!("{what} beside a change of {CHANGE:?}: {answer:?} after {took:?}");
            assert_eq!(answer, Ok(()), "{what}");
            assert!(
                took > Duration::from_millis(50),
                "{what} did not meet the change: {took:?}"
            );
            change.await.unwrap();
        }
        s.public(AGAIN, "after").await;
    })
    .await;
    scene.close(call).await;
}

/// A renewal waits for the end of a change where it is admitted, with
/// nothing held, for two seconds at most. One that meets a longer change is
/// refused once, then, and as busy. The subscription is as it was: a renewal
/// after the change, still inside the lease, is served from the same place.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_renewal_refused_by_a_long_change_leaves_the_subscription_as_it_was() {
    const CHANGE: Duration = Duration::from_millis(2_600);
    let (call, mut scene) = Scene::new().await;
    let voices = scene.voices();
    on_air(&call, voices, async {
        let s = &mut scene;
        s.public(PUBLIC, "before").await;
        let mut reader = Subscribed {
            client: readers(&call).await.pop().unwrap(),
            cid: call.cid.clone(),
            cursor: None,
        };
        assert_eq!(reader.ask().await.0, Ok(()), "the first page");
        let stood_at = reader.cursor.clone();
        // A renewal with nothing new to read does not look at the Session.
        // A private talk leaves events of the Session after the cursor.
        let leg = s.consult(&call, "consult-renewal").await;
        s.private(&leg, 0xA0, "in the private talk").await;
        s.desk.give_back(&call, &leg, "return-renewal").await;
        s.public(AGAIN, "back").await;

        let change = change_for(&call, CHANGE).await;
        let (answer, took) = reader.ask().await;
        eprintln!("a renewal beside a change of {CHANGE:?}: {answer:?} after {took:?}");
        let said = answer.expect_err("a renewal was served during the change");
        assert!(said.contains("authority-busy"), "{said}");
        assert!(
            took > Duration::from_millis(1_900) && took < Duration::from_millis(2_400),
            "refused after {took:?}"
        );
        change.await.unwrap();

        assert_eq!(reader.cursor, stood_at);
        let (answer, took) = reader.ask().await;
        eprintln!("the next renewal: {answer:?} after {took:?}");
        assert_eq!(answer, Ok(()), "the renewal after the change");
        s.public(AGAIN, "after").await;
    })
    .await;
    scene.close(call).await;
}

/// A read that meets a change of 300 ms is answered when the change ends.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_read_beside_a_change_is_answered_when_the_change_ends() {
    const CHANGE: Duration = Duration::from_millis(300);
    let (call, mut scene) = Scene::new().await;
    let voices = scene.voices();
    on_air(&call, voices, async {
        let s = &mut scene;
        s.public(PUBLIC, "before").await;
        let mut reader = readers(&call).await.pop().unwrap();
        let change = change_for(&call, CHANGE).await;
        let from = Instant::now();
        let answer = read(&mut reader, &call.cid).await;
        let took = from.elapsed();
        eprintln!("a read beside a change of {CHANGE:?}: {answer:?} after {took:?}");
        assert_eq!(answer, Ok(()));
        assert!(
            took >= Duration::from_millis(200),
            "answered after {took:?}"
        );
        assert!(took < Duration::from_millis(600), "answered after {took:?}");
        change.await.unwrap();
        s.public(AGAIN, "after").await;
    })
    .await;
    scene.close(call).await;
}

/// A person of a call opens the conversation's events again and again while
/// the Session starts: from the moment it exists until both people hear
/// each other. No opening is refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn events_opened_while_a_call_starts_are_never_refused() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_writer(std::io::stderr)
        .try_init();
    let stop = Arc::new(AtomicBool::new(false));
    let (told, begun) = tokio::sync::oneshot::channel();
    let started = stop.clone();
    let opening = tokio::spawn(async move {
        let (cid, person): (String, CanonicalClientConfig) = begun.await.unwrap();
        let from = Instant::now();
        let mut openers = Vec::new();
        for _ in 0..6 {
            let (cid, person, started) = (cid.clone(), person.clone(), started.clone());
            openers.push(tokio::spawn(async move {
                let client = CanonicalClient::open(person).await.unwrap();
                let mut events = Subscribed {
                    client,
                    cid,
                    cursor: None,
                };
                let (mut asked, mut refused) = (0_usize, Vec::new());
                while !started.load(Ordering::Acquire) {
                    events.cursor = None;
                    let at = from.elapsed();
                    let (answer, took) = events.ask().await;
                    asked += 1;
                    if let Err(said) = answer {
                        eprintln!(
                            "events refused {at:?} after the Session was made, after {took:?}: {said}"
                        );
                        refused.push((at, took, said));
                    }
                }
                (asked, refused)
            }));
        }
        let (mut asked, mut refused) = (0_usize, Vec::new());
        for opener in openers {
            let (more, met) = opener.await.unwrap();
            asked += more;
            refused.extend(met);
        }
        (asked, refused)
    });
    let (call, _) = replace_support::call_watched(&[], false, move |cid, person| {
        let _ = told.send((cid.to_owned(), person.clone()));
    })
    .await;
    stop.store(true, Ordering::Release);
    let (asked, refused) = opening.await.unwrap();
    eprintln!(
        "events opened {asked} times while the call started, {} refused",
        refused.len()
    );
    assert!(asked > 10, "only {asked} openings were asked");
    assert!(refused.is_empty(), "{refused:?}");
    drop(call);
}

/// A person of a call opens the conversation's events and reads it again
/// and again while the role of somebody else of the conversation is
/// changed. Each change retires what the server knows of the members until
/// it has loaded them anew. No opening and no read is refused meanwhile.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_changed_member_refuses_no_opening_and_no_read() {
    const CHANGES: u64 = 40;
    let (mut call, scene) = Scene::new().await;
    let readers = readers(&call).await;
    let stop = Arc::new(AtomicBool::new(false));
    let work: Vec<_> = readers
        .into_iter()
        .enumerate()
        .map(|(which, client)| {
            let (cid, stop) = (call.cid.clone(), stop.clone());
            tokio::spawn(async move {
                let mut events = Subscribed {
                    client,
                    cid,
                    cursor: None,
                };
                let (mut asked, mut refused) = (0_usize, Vec::new());
                while !stop.load(Ordering::Acquire) {
                    let answer = if which % 2 == 0 {
                        events.cursor = None;
                        events.ask().await.0
                    } else {
                        read(&mut events.client, &events.cid).await
                    };
                    asked += 1;
                    refused.extend(answer.err());
                }
                (asked, refused)
            })
        })
        .collect();
    let mut admin = CanonicalClient::open(call.observer.clone()).await.unwrap();
    let limit = serde_json::from_value(json!({"limit":100})).unwrap();
    let mut revision = admin
        .conversation_snapshot(&call.cid, limit)
        .await
        .unwrap()
        .revision;
    for change in 0..CHANGES {
        let role = ["observer", "consultant"][change as usize % 2];
        let update = json!({"type":"conversation.participant.update",
            "payload":{"participant_id":scene.desk.target,"role":role}});
        let changed = call
            .old
            .participant_change(
                &call.cid,
                &format!("role-{change}"),
                Some(revision),
                serde_json::from_value(update).unwrap(),
            )
            .await
            .unwrap();
        let connect_client::membership::MembershipOutcome::Participant { revision: now, .. } =
            changed
        else {
            panic!("membership outcome")
        };
        revision = now;
    }
    stop.store(true, Ordering::Release);
    let (mut asked, mut refused) = (0, Vec::new());
    for one in work {
        let (more, met) = one.await.unwrap();
        asked += more;
        refused.extend(met);
    }
    eprintln!(
        "asked {asked} times beside {CHANGES} changes, {} refused",
        refused.len()
    );
    assert!(asked > 40, "only {asked} openings and reads were asked");
    assert!(refused.is_empty(), "{refused:?}");
    scene.close(call).await;
}
