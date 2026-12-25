//! A client that knows its offer completed asks for the current state at
//! once. The server lists the connection just after that commit, so the read
//! waits for this one step and nobody else waits.
use super::*;
use std::{
    sync::mpsc::{channel, Receiver, RecvTimeoutError},
    thread,
};

type Read = Receiver<connect_protocol::Result<Vec<SnapshotItem>>>;

/// The two ways to read the current state. Each has its own handle on the
/// installation, opened before the offer because a waiting reader gives up
/// after two seconds.
struct Client {
    stores: [crate::Store; 2],
    key: String,
    cid: String,
}

fn client(f: &Fixture, member: usize) -> Client {
    let installation = f.store.require_runtime_owner().unwrap();
    let open = || {
        let limits = f.store.limits.clone();
        crate::Store::open_with_ownership(f.store.path(), limits, &installation).unwrap()
    };
    Client {
        stores: [open(), open()],
        key: f.keys[member].clone(),
        cid: f.cid.clone(),
    }
}

impl Client {
    fn read(self) -> [Read; 2] {
        let [snapshot, resync] = self.stores;
        let start = |store: crate::Store, resync: bool| {
            let (sender, read) = channel();
            let (key, cid) = (self.key.clone(), self.cid.clone());
            thread::spawn(move || {
                let page = if resync {
                    store
                        .conversation_events(&key, &cid, EventQuery::default())
                        .map(|page| page.snapshot.unwrap())
                } else {
                    store.conversation_snapshot(&key, &cid, SnapshotQuery::default())
                };
                sender.send(page.map(|page| page.items)).unwrap();
            });
            read
        };
        [start(snapshot, false), start(resync, true)]
    }
}

fn waits(read: &Read) {
    let early = read.recv_timeout(Duration::from_millis(100));
    assert!(matches!(early, Err(RecvTimeoutError::Timeout)), "{early:?}");
}

fn answer(read: Read) -> Vec<SnapshotItem> {
    read.recv_timeout(Duration::from_secs(10)).unwrap().unwrap()
}

#[tokio::test]
async fn a_reader_of_a_just_completed_offer_waits_until_its_connection_is_listed() {
    let f = ready_fixture();
    let request = f.native_request_for(1, 600, "prompt");
    let bindings = [binding("audio")];
    let mut waiting = Vec::new();
    let clients = [client(&f, 0), client(&f, 1)];
    let _offered = offer_then(&f, 1, &request, json!({}), Some(&bindings), |_| {
        waiting.extend(clients.into_iter().flat_map(Client::read));
        waiting.iter().for_each(waits);
    })
    .await;
    for read in waiting {
        let items = answer(read);
        assert_eq!(connections(&items)[0].state, "ready");
        assert_eq!(brief(&items), row("negotiated", 1));
    }
}

#[tokio::test]
async fn a_connection_that_ends_before_it_was_listed_releases_its_readers() {
    let f = ready_fixture();
    let request = f.native_request_for(1, 600, "lost");
    let mut waiting = Vec::new();
    let asking = client(&f, 0);
    let _offered = offer_then(&f, 1, &request, json!({}), None, |lease| {
        waiting.extend(asking.read());
        waiting.iter().for_each(waits);
        lease.retire();
    })
    .await;
    for read in waiting {
        assert!(connections(&answer(read)).is_empty());
    }
}

#[tokio::test]
async fn a_member_who_may_not_see_the_connection_does_not_wait_for_it() {
    let mut f = ready_fixture();
    allow_handoff(&mut f, 1);
    let mut request = f.native_request_for(1, 600, "muted");
    let crate::PeerCommand::NativeConnectionOffer(wire) = &mut request.command else {
        panic!()
    };
    let profile = "connect-handoff-preparation-v1";
    wire.offer["handoff_preparation"] = json!({ "profile": profile });
    let details = json!({"handoff_preparation":{"profile":profile,"prepared_muted":true}});
    let mut target = Vec::new();
    let (own, other) = (client(&f, 1), client(&f, 0));
    let _offered = offer_then(&f, 1, &request, details, None, |_| {
        target.extend(own.read());
        target.iter().for_each(waits);
        for read in other.read() {
            assert!(connections(&answer(read)).is_empty());
        }
    })
    .await;
    for read in target {
        assert_eq!(connections(&answer(read)).len(), 1);
    }
}

#[tokio::test]
async fn a_reader_gives_up_with_a_retryable_answer_and_a_new_read_succeeds() {
    let f = ready_fixture();
    let request = f.native_request_for(1, 600, "slow");
    let (asking, bindings) = (client(&f, 0), [binding("audio")]);
    let _offered = offer_then(&f, 1, &request, json!({}), Some(&bindings), |_| {
        let started = std::time::Instant::now();
        for read in asking.read() {
            let error = read
                .recv_timeout(Duration::from_secs(10))
                .unwrap()
                .unwrap_err();
            assert_eq!(error.code, "authority-busy");
        }
        let waited = started.elapsed();
        assert!(waited >= Duration::from_millis(1900), "{waited:?}");
    })
    .await;
    // The late listing still happened, and nothing is left waiting for it.
    assert_eq!(brief(&all(&reader(&f), 0)), row("negotiated", 1));
}

#[tokio::test]
async fn an_offer_in_another_conversation_does_not_repeat_a_waiting_read() {
    let f = ready_fixture();
    let request = f.native_request_for(1, 600, "own");
    let (asking, reads) = (client(&f, 0), Arc::new(AtomicUsize::new(0)));
    let mut waiting = None;
    let bindings = [binding("audio")];
    let _offered = offer_then(&f, 1, &request, json!({}), Some(&bindings), |lease| {
        let (sender, answered) = channel();
        let [store, _] = asking.stores;
        let (key, cid, count) = (asking.key, asking.cid, reads.clone());
        thread::spawn(move || {
            let wait = AuthorityWait::new(Duration::from_secs(10));
            let read = store.after_listing(&cid, &wait, || {
                count.fetch_add(1, Ordering::AcqRel);
                store.snapshot_once_for_test(&key, &cid)
            });
            sender.send(read.map(|page| page.items)).unwrap();
        });
        waits(&answered);
        // More than there are lock stripes, so some share the waiting one's.
        let others: Vec<_> = (0..200).map(|n| format!("another-{n}")).collect();
        lease.settle_elsewhere_for_test(&others);
        waits(&answered);
        assert_eq!(reads.load(Ordering::Acquire), 1, "it was woken for nothing");
        waiting = Some(answered);
    })
    .await;
    assert_eq!(brief(&answer(waiting.unwrap())), row("negotiated", 1));
    assert_eq!(reads.load(Ordering::Acquire), 2);
}

/// A signed client reads under a grant that its admission took. The wait
/// belongs to the admission, before the grant.
#[tokio::test]
async fn a_signed_reader_waits_before_it_is_granted_anything() {
    let f = ready_fixture();
    let request = f.native_request_for(1, 600, "signed");
    let commands = [
        crate::PeerCommand::Snapshot {
            conversation_id: f.cid.clone(),
            query: SnapshotQuery::default(),
        },
        crate::PeerCommand::Subscription(crate::PeerSubscriptionCommand {
            actor_epoch: None,
            ceiling: None,
            conversation_id: f.cid.clone(),
            query: EventQuery::default(),
            live: false,
        }),
    ];
    let mut signed = f.native_request_for(0, 600, "asking");
    let clients = commands.map(|command| {
        signed.command = command;
        let [store, _] = client(&f, 0).stores;
        (store, signed.clone())
    });
    let (key, cid) = (f.keys[0].clone(), f.cid.clone());
    let mut waiting = Vec::new();
    let bindings = [binding("audio")];
    let _offered = offer_then(&f, 1, &request, json!({}), Some(&bindings), |_| {
        for (store, request) in clients {
            let ((sender, read), key, cid) = (channel(), key.clone(), cid.clone());
            thread::spawn(move || {
                let wait = AuthorityWait::new(Duration::from_secs(5));
                let page = store
                    .admit_peer_authority(&request, &wait)
                    .and_then(|proof| match &request.command {
                        crate::PeerCommand::Snapshot { query, .. } => store
                            .conversation_snapshot_with_peer(
                                &key,
                                &cid,
                                query.clone(),
                                Some(&proof),
                            ),
                        crate::PeerCommand::Subscription(command) => store
                            .conversation_events_with_peer(&key, command, &proof)
                            .map(|page| page.snapshot.unwrap()),
                        _ => unreachable!(),
                    });
                sender.send(page.map(|page| page.items)).unwrap();
            });
            waiting.push(read);
        }
        waiting.iter().for_each(waits);
        // Nothing that would hold up the withdrawal of this reader's access.
        assert!(withdrawable(&f, 0));
    })
    .await;
    for read in waiting {
        assert_eq!(brief(&answer(read)), row("negotiated", 1));
    }
}

/// Whether a revocation of this member would get its exclusive access now.
fn withdrawable(f: &Fixture, member: usize) -> bool {
    let identity = f.store.revalidate(&f.keys[member]).unwrap().identity_id;
    let scope = crate::AuthorityScope::identity(&identity, crate::AuthorityMode::Write).unwrap();
    f.store.try_acquire_authority(&[scope]).is_ok()
}

#[tokio::test]
async fn a_waiting_read_does_not_hold_up_a_revocation() {
    let f = ready_fixture();
    let request = f.native_request_for(1, 600, "guards");
    let (asking, bindings) = (client(&f, 0), [binding("audio")]);
    let mut waiting = Vec::new();
    let _offered = offer_then(&f, 1, &request, json!({}), Some(&bindings), |_| {
        assert!(withdrawable(&f, 0), "the offer itself holds this scope");
        waiting.extend(asking.read());
        waiting.iter().for_each(waits);
        assert!(withdrawable(&f, 0));
    })
    .await;
    for read in waiting {
        assert_eq!(brief(&answer(read)), row("negotiated", 1));
    }
}

/// A grant from before the offer belongs to its caller. It cannot be released
/// for a wait, so the read is refused at once.
#[tokio::test]
async fn a_reader_with_its_own_grant_is_told_to_retry_at_once() {
    let f = ready_fixture();
    let request = f.native_request_for(1, 600, "granted");
    let mut signed = f.native_request_for(0, 600, "holding");
    signed.command = crate::PeerCommand::Snapshot {
        conversation_id: f.cid.clone(),
        query: SnapshotQuery::default(),
    };
    let wait = AuthorityWait::new(Duration::from_secs(1));
    let grant = f.store.admit_peer_authority(&signed, &wait).unwrap();
    let read = || {
        let query = SnapshotQuery::default();
        f.store
            .conversation_snapshot_with_peer(&f.keys[0], &f.cid, query, Some(&grant))
    };
    let bindings = [binding("audio")];
    let _offered = offer_then(&f, 1, &request, json!({}), Some(&bindings), |_| {
        let started = std::time::Instant::now();
        let error = read().err().unwrap();
        assert!(started.elapsed() < Duration::from_secs(1));
        assert_eq!(error.code, "authority-busy");
        assert!(error.message.contains("not listed yet"), "{error:?}");
    })
    .await;
    assert_eq!(brief(&read().unwrap().items), row("negotiated", 1));
}
