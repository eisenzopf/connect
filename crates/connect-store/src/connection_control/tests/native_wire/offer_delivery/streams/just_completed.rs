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
