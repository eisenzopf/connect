//! What a later page or a changed connection may still show. The first page
//! froze the list, and each entry is checked again before it is sent.
use super::*;

#[tokio::test]
async fn a_stream_is_not_shown_after_its_connection_stopped_being_visible() {
    let f = ready_fixture();
    let request = f.native_request_for(1, 600, "withdrawn");
    let offered = offer(&f, 1, &request, json!({}), Some(&[binding("audio")])).await;
    release(&f, &offered).await;
    assert_eq!(brief(&all(&reader(&f), 0)), row("ended", 2));
    let mut next = page(&reader(&f), &f.keys[0], None, 1);
    while connections(&next.items).is_empty() {
        next = page(&reader(&f), &f.keys[0], next.next, 1);
    }
    let endpoint = connections(&next.items)[0].endpoint_id.clone();
    // The stream is the next entry. Its connection has just been sent.
    crate::provisioning::endpoint_fixture::withdraw(&f.store, &f.admin, &endpoint);
    let last = page(&reader(&f), &f.keys[0], next.next, 100);
    assert!(streams_only(&last.items).is_empty());
}

fn streams_only(items: &[SnapshotItem]) -> Vec<&StreamState> {
    items
        .iter()
        .filter_map(|item| match item {
            SnapshotItem::Stream(stream) => Some(stream),
            _ => None,
        })
        .collect()
}

#[tokio::test]
async fn streams_belong_to_one_generation_with_a_working_data_path() {
    let f = ready_fixture();
    let request = f.native_request_for(1, 600, "generation");
    let offered = offer(&f, 1, &request, json!({}), Some(&[binding("audio")])).await;
    let current = connections(&all(&reader(&f), 0)).remove(0);
    let read = |change: &dyn Fn(&mut ConnectionState)| {
        let mut parent = current.clone();
        change(&mut parent);
        f.store.session_streams(&mut parent).unwrap().len()
    };
    assert_eq!(read(&|_| ()), 1);
    assert_eq!(read(&|c| c.generation += 1), 0, "a newer generation");
    assert_eq!(read(&|c| c.generation -= 1), 0, "an older generation");
    assert_eq!(read(&|c| c.membership_epoch += 1), 0, "a later membership");
    offered.lease.retire();
    assert_eq!(read(&|_| ()), 0, "the owner no longer holds it");
    // A reader may still hold the connection that it found just before.
    let held = offered.lease.origin();
    let streams = held.published_streams(&mut current.clone()).unwrap();
    assert!(streams.is_empty(), "the data path is gone");
}
