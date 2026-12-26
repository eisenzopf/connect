//! Exercise the ordinary frozen snapshot, event resync and subsequent
//! page authorization against the transitional connection fixture.
use super::*;
use crate::changed_rows::Changed as _;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

fn setup() -> (Fixture, Arc<AtomicUsize>, String) {
    setup_with(|_, _| ())
}
fn setup_with(candidate: impl FnOnce(&Fixture, &str)) -> (Fixture, Arc<AtomicUsize>, String) {
    let f = Fixture::new();
    let (sid, old) = f.live_source();
    let (endpoint, device) = f.endpoint("target", 4445);
    candidate(&f, &sid);
    let target_endpoint = endpoint.clone();
    let cid = f.cid.clone();
    let pid = f.participant(0);
    let identity = f.ids[0].clone();
    let state = Arc::new(AtomicUsize::new(1));
    let read = state.clone();
    f.store
        .install_runtime_publications(
            move |key, c, s| {
                assert_eq!(c, cid);
                assert_eq!(s, sid);
                assert!(key > 0);
                let cut = |n: u64, target: &str, source: &str, alive: bool| RuntimePublication {
                    topology_revision: n + 30,
                    target: ConnectionState {
                        connection_id: target.into(),
                        session_id: s.into(),
                        participant_id: pid.clone(),
                        membership_epoch: 1,
                        endpoint_id: target_endpoint.clone(),
                        device_id: device.clone(),
                        generation: n + 1,
                        revision: 2,
                        stream_revision: Some(n + 20),
                        state: "ready".into(),
                        replaces: Some(source.into()),
                    },
                    current_identity: alive.then(|| identity.clone()),
                    claimed_candidate: read.load(Ordering::Acquire) == 5,
                };
                let cuts = match read.load(Ordering::Acquire) {
                    0 => Ok(Vec::new()),
                    1 | 5 => Ok(vec![cut(1, "second", &old, true)]),
                    2 => Ok(vec![
                        cut(1, "second", &old, false),
                        cut(2, "third", "second", true),
                    ]),
                    3 => Ok(vec![cut(1, "second", &old, false)]),
                    4 => Ok(vec![
                        cut(1, "second", &old, true),
                        cut(1, "third", "second", true),
                    ]),
                    _ => Err(Error::storage()),
                };
                cuts.map(Some)
            },
            |_, _, _| panic!("hot snapshots never read receipts"),
        )
        .unwrap();
    (f, state, endpoint)
}

fn revision(items: &[SnapshotItem]) -> u64 {
    items
        .iter()
        .find_map(|i| match i {
            SnapshotItem::Session(s) => Some(s.topology_revision),
            _ => None,
        })
        .unwrap()
}

fn states(items: &[SnapshotItem]) -> Vec<(&str, &str, u64, Option<u64>)> {
    items
        .iter()
        .filter_map(|i| match i {
            SnapshotItem::Connection(s) => Some((
                s.connection_id.as_str(),
                s.state.as_str(),
                s.generation,
                s.stream_revision,
            )),
            _ => None,
        })
        .collect()
}

fn all_pages(f: &Fixture, mut page: SnapshotPage) -> Vec<SnapshotItem> {
    let mut facts = std::mem::take(&mut page.items);
    while let Some(next) = page.next.take() {
        let p = f
            .store
            .conversation_snapshot(
                &f.keys[0],
                &f.cid,
                SnapshotQuery {
                    page: Some(next),
                    limit: Some(1),
                },
            )
            .unwrap();
        assert_eq!(p.snapshot_id, page.snapshot_id);
        assert_eq!(p.cursor, page.cursor);
        page = p;
        facts.append(&mut page.items);
    }
    facts
}

#[test]
fn a_frozen_page_is_not_spliced_with_a_subsequent_publication_or_a_stale_stream() {
    let (f, active, _) = setup();
    let first = f.snapshot(0, 1);
    active.store(2, Ordering::Release);
    let frozen = all_pages(&f, first);
    assert_eq!(revision(&frozen), 31);
    assert_eq!(
        states(&frozen),
        [
            ("source-connection", "retired", 2, None),
            ("second", "ready", 2, Some(21))
        ]
    );
    let current = f.snapshot(0, 100);
    assert_eq!(revision(&current.items), 32);
    assert_eq!(
        states(&current.items),
        [
            ("source-connection", "retired", 2, None),
            ("second", "retired", 3, None),
            ("third", "ready", 3, Some(22))
        ]
    );
    let resync = f
        .store
        .conversation_events(&f.keys[0], &f.cid, EventQuery::default())
        .unwrap()
        .snapshot
        .unwrap();
    assert_eq!(states(&resync.items), states(&current.items));
    assert_eq!(revision(&resync.items), 32);
    assert!(states(&f.snapshot(2, 100).items).is_empty());
}

#[test]
fn a_lost_successor_never_revives_the_old_endpoint_or_inherits_a_media_grant() {
    let (f, active, _) = setup();
    active.store(3, Ordering::Release);
    let page = f.snapshot(0, 100);
    assert_eq!(revision(&page.items), 31);
    assert_eq!(
        states(&page.items),
        [
            ("source-connection", "retired", 2, None),
            ("second", "retired", 3, None)
        ]
    );
    active.store(4, Ordering::Release);
    assert!(f
        .store
        .conversation_snapshot(&f.keys[0], &f.cid, SnapshotQuery::default())
        .is_err());
}

#[test]
fn the_target_must_still_be_verified_on_the_page_that_discloses_it() {
    let (f, active, endpoint) = setup();
    let first = f.snapshot(0, 1);
    assert_eq!(states(&f.snapshot(0, 100).items).len(), 2);
    crate::provisioning::endpoint_fixture::withdraw(&f.store, &f.keys[0], &endpoint);
    active.store(3, Ordering::Release);
    let frozen = all_pages(&f, first);
    assert_eq!(states(&frozen), [("source-connection", "retired", 2, None)]);
    assert_eq!(states(&f.snapshot(0, 100).items), states(&frozen));
}

#[test]
fn only_the_explicit_retired_candidate_can_transfer_its_public_id() {
    // Admit the successor's own name, then cancel it before any effect.
    let (f, active, _) = setup_with(|f, sid| {
        let request = f.offer(sid, "second", "device-target");
        let proof = f
            .store
            .admit_peer_authority(
                &request,
                &crate::AuthorityWait::new(std::time::Duration::from_secs(1)),
            )
            .unwrap();
        f.store
            .prepare_native_offer_with_peer(
                &f.keys[0],
                &proof,
                Some(connect_protocol::provisioning::EndpointTransport::Quic),
            )
            .unwrap();
        drop(proof);
        let cancelled = f
            .store
            .execute_operation_action(
                &f.keys[0],
                connect_protocol::transitions::OperationAction::Cancel {
                    operation_id: "cancel-second".into(),
                    target_operation_id: "offer-second".into(),
                    reason: None,
                },
            )
            .unwrap();
        assert_eq!(
            cancelled.state,
            connect_protocol::transitions::OperationState::Completed
        );
    });
    // An existing row, even a retired one, does not establish custody.
    let read = || {
        f.store
            .conversation_snapshot(&f.keys[0], &f.cid, SnapshotQuery::default())
    };
    assert!(read().is_err());
    active.store(5, Ordering::Release);
    let page = all_pages(&f, f.snapshot(0, 1));
    assert_eq!(states(&page).len(), 2);
    assert_eq!(
        states(&page)
            .into_iter()
            .filter(|(id, ..)| *id == "second")
            .collect::<Vec<_>>(),
        [("second", "ready", 2, Some(21))]
    );
    f.store.revise_retired_connection_for_test("second");
    assert!(
        read().is_err(),
        "a different retired generation cannot transfer"
    );
}
