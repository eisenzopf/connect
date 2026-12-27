//! Arm against exact cache state, then settle before the wait is first polled.
use super::*;
use crate::sdk::worker::native_retirement_tests::install;
use std::future::Future;
use std::task::{Context, Waker};

fn owned(cache: &mut NativeCache, media: &media::Inbox, id: &str, handle: u16) -> OperationKey {
    let route = install(cache, media, id, handle);
    OperationKey {
        operation_id: "automatic".parse().unwrap(),
        command: "stream.reconcile".into(),
        scope: OperationScope {
            conversation_id: Some(route.conversation_id),
            session_id: Some(route.session_id),
            connection_id: Some(route.connection_id),
        },
    }
}

struct Pending {
    cache: std::sync::Mutex<NativeCache>,
    media: media::Inbox,
    owner: OperationKey,
    other: OperationKey,
    j: Journal,
    out: SelectionObservation,
}

impl Pending {
    fn new() -> Self {
        let (owner, parent) = Self::awaiting_parent();
        owner.receipt(&parent).publish(&owner.cache).unwrap();
        owner
    }
    fn receipt(&self, parent: &OperationKey) -> SelectorReceipt {
        remember(
            &self.cache,
            parent,
            &json!({
                "operation_id":"subscription","command_type":"stream.subscribe",
                "record_id":"opr_parent","state":"completed"
            }),
        )
        .unwrap()
        .unwrap()
    }
    fn awaiting_parent() -> (Self, OperationKey) {
        let mut entries = NativeCache::new();
        let media = media::Inbox::default();
        let owner = owned(&mut entries, &media, "first", 7);
        let other = owned(&mut entries, &media, "second", 8);
        let cache = std::sync::Mutex::new(entries);
        let parent = OperationKey {
            command: "stream.subscribe".into(),
            operation_id: "subscription".parse().unwrap(),
            scope: owner.scope.clone(),
        };
        issued(&cache, &parent).unwrap();
        let j = Journal {
            record: "opr_auto".parse().unwrap(),
            parent: "opr_parent".parse().unwrap(),
            expected: 1,
            state: OperationState::Completed,
        };
        let out = crate::sdk::selections::parse(&json!({
            "server_reconciliation":true, "subscription_record_id":"opr_parent",
            "connection_id":"first","command_type":"stream.reconcile","connection_generation":1,
            "expected_revision":1,"stream_revision":2,"resources_changed":false,"stream_bindings":null
        }), &owner).unwrap();
        (
            Self {
                cache,
                media,
                owner,
                other,
                j,
                out,
            },
            parent,
        )
    }

    fn change(&self, f: impl FnOnce(&mut NativeConnection)) {
        f(exact(&mut self.cache.lock().unwrap(), &self.owner)
            .unwrap()
            .unwrap())
    }

    fn authorizing(&self) {
        self.change(|entry| {
            entry.reconciliation = Some(NativeReconciliation {
                key: self.owner.clone(),
                expected_revision: 1,
                record_id: None,
                subscription_record_id: None,
                phase: NativeReconciliationPhase::Authorizing,
                bindings_adopted: false,
                error: None,
            });
        })
    }

    fn observe(&self) -> Option<OwnedNotified> {
        apply(&self.cache, &self.owner, &self.j, &self.out).unwrap()
    }
}

#[tokio::test(start_paused = true)]
async fn only_the_matching_failed_preparation_releases_the_parked_observation() {
    let owner = Pending::new();
    owner.change(|entry| {
        entry.prepared = Some(codecs::Prepared {
            video_epochs: Default::default(),
            key: owner.owner.clone(),
            expected: 1,
            selected: entry.selected.clone(),
            base: entry.selected.streams.clone(),
            wire_handles: entry.wire_handles.clone(),
            generations: entry.generations.clone(),
            gates: Default::default(),
            observed_revision: entry.known_revision,
        });
    });
    let mut wait = Box::pin(owner.observe().unwrap());
    codecs::failed(&owner.cache, &owner.other).unwrap();
    assert!(wait
        .as_mut()
        .poll(&mut Context::from_waker(Waker::noop()))
        .is_pending());
    let also = owner.observe().unwrap();
    codecs::failed(&owner.cache, &owner.owner).unwrap();
    tokio::time::timeout(Duration::ZERO, wait).await.unwrap();
    tokio::time::timeout(Duration::ZERO, also).await.unwrap();
    assert!(owner.observe().is_none());
    owner.change(|e| assert_eq!(e.known_revision.get(), 2));
}

#[tokio::test(start_paused = true)]
async fn recording_a_child_at_the_known_revision_wakes_only_its_connection() {
    let owner = Pending::new();
    let (wait, mut other) = {
        let mut cache = owner.cache.lock().unwrap();
        let entry = exact(&mut cache, &owner.owner).unwrap().unwrap();
        entry.observe_revision(StreamRevision::try_from(owner.out.stream_revision).unwrap());
        let wait = entry.routing_waiters.arm();
        let sibling = exact(&mut cache, &owner.other).unwrap().unwrap();
        (wait, Box::pin(sibling.routing_waiters.arm()))
    };
    assert!(owner.observe().is_none());
    tokio::time::timeout(Duration::ZERO, wait).await.unwrap();
    owner.change(|entry| {
        assert_eq!(entry.known_revision.get(), owner.out.stream_revision);
        let hint = entry.reconciliation.as_ref().unwrap();
        assert_eq!(hint.key, owner.owner);
        assert_eq!(hint.phase, NativeReconciliationPhase::Recorded);
    });
    assert!(other
        .as_mut()
        .poll(&mut Context::from_waker(Waker::noop()))
        .is_pending());
}

#[tokio::test(start_paused = true)]
async fn refusal_rechecks_the_child_and_does_not_overwrite_a_later_revision() {
    let owner = Pending::new();
    owner.authorizing();
    let held = owner.observe().unwrap();
    progress(
        &owner.cache,
        &owner.owner,
        NativeReconciliationPhase::Refused,
        None,
    );
    tokio::time::timeout(Duration::ZERO, held).await.unwrap();
    owner.authorizing();
    let held = owner.observe().unwrap();
    owner.change(|entry| entry.observe_revision(StreamRevision::try_from(3).unwrap()));
    tokio::time::timeout(Duration::ZERO, held).await.unwrap();
    assert!(owner.observe().is_none());
    owner.change(|e| assert_eq!(e.known_revision.get(), 3));
}

#[tokio::test(start_paused = true)]
async fn retiring_the_exact_connection_releases_a_wait_before_its_first_poll() {
    let owner = Pending::new();
    owner.authorizing();
    let mut held = Box::pin(owner.observe().unwrap());
    retire_native(&owner.cache, &owner.media, &owner.other).unwrap();
    assert!(held
        .as_mut()
        .poll(&mut Context::from_waker(Waker::noop()))
        .is_pending());
    let also = owner.observe().unwrap();
    retire_native(&owner.cache, &owner.media, &owner.owner).unwrap();
    tokio::time::timeout(Duration::ZERO, held).await.unwrap();
    tokio::time::timeout(Duration::ZERO, also).await.unwrap();
    assert!(owner.observe().is_none());
    let cache = owner.cache.lock().unwrap();
    let entry = &cache[owner.owner.scope.connection_id.as_ref().unwrap()];
    assert!(entry.ended);
    assert_eq!(entry.known_revision.get(), 1);
}

#[tokio::test(start_paused = true)]
async fn a_reserved_parent_does_not_grant_even_to_a_late_observer() {
    let (owner, parent) = Pending::awaiting_parent();
    let mut before = Box::pin(owner.observe().unwrap());
    let unprojected = owner.receipt(&parent);
    let mut during = Box::pin(owner.observe().unwrap());
    drop(unprojected);
    let after = owner.observe().unwrap();
    let mut cx = Context::from_waker(Waker::noop());
    assert!(before.as_mut().poll(&mut cx).is_pending());
    assert!(during.as_mut().poll(&mut cx).is_pending());
    owner.change(|entry| {
        assert!(!entry.selectors[0].completed);
        assert!(entry.reconciliation.is_none());
        assert_eq!(entry.known_revision.get(), 1);
    });
    owner.receipt(&parent).publish(&owner.cache).unwrap();
    tokio::time::timeout(Duration::ZERO, before).await.unwrap();
    tokio::time::timeout(Duration::ZERO, during).await.unwrap();
    tokio::time::timeout(Duration::ZERO, after).await.unwrap();
    assert!(owner.observe().is_none());
}

#[test]
fn invalid_parent_scope_or_revision_cannot_even_reserve_an_unissued_record() {
    let (owner, parent) = Pending::awaiting_parent();
    let update = |expected: Option<u64>, reported: u64, id: &str| {
        let frame = Envelope::from_value(json!({
            "v":2,"type":"operation.updated","id":"response","ts":chrono::Utc::now(),
            "cid":"room","sid":"session","connid":"first","in_reply_to":"read",
            "payload":{
                "operation_id":"subscription","command_type":"stream.subscribe",
                "record_id":"opr_parent","expected_revision":reported,"state":"completed","revision":2,
                "result":{
                    "connection_id":id,"command_type":"stream.subscribe","connection_generation":1,
                    "expected_revision":1,"stream_revision":2,"resources_changed":false,"stream_bindings":null
                }
            }
        })).unwrap();
        crate::sdk::worker::selections::observe(
            &owner.cache,
            &owner.media,
            &parent,
            expected,
            &frame,
        )
    };
    for (expected, reported, id) in [
        (None, 2, "first"),
        (Some(1), 2, "first"),
        (Some(2), 1, "first"),
        (None, 1, "other"),
    ] {
        assert_eq!(
            update(expected, reported, id).unwrap_err().kind,
            ErrorKind::Protocol
        );
        owner.change(|entry| {
            assert!(entry.selectors[0].record.is_none());
            assert!(!entry.selectors[0].completed);
            assert_eq!(entry.known_revision.get(), 1);
        });
        assert!(owner.observe().is_some());
    }
    update(None, 1, "first").unwrap();
    owner.change(|entry| {
        assert_eq!(entry.selectors[0].record.as_ref(), Some(&owner.j.parent));
        assert!(entry.selectors[0].completed);
        assert_eq!(entry.known_revision.get(), 2);
    });
}
