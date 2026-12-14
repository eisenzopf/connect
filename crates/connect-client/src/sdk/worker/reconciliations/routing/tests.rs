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
        drop(remember(&cache, &parent, &json!({"operation_id":"subscription","command_type":"stream.subscribe","record_id":"opr_parent","state":"completed"})).unwrap());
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
        Self {
            cache,
            media,
            owner,
            other,
            j,
            out,
        }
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
