#![allow(clippy::unwrap_used)]
use super::*;
use crate::session_runtime::{session_key, ShadowCarriers};
use connect_session_runtime::ParticipantId;
use tokio_util::sync::CancellationToken;

fn setup() -> (Arc<SessionRuntime>, SlotRef, Observation) {
    let owner = SessionRuntime::start(
        1,
        64,
        Arc::new(ShadowCarriers::default()),
        CancellationToken::new(),
    );
    let key = session_key(Some("installation"), "session").unwrap();
    let id = ConnectionId::new("runtime").unwrap();
    let slot = owner
        .project_attach(
            key,
            id.clone(),
            ParticipantId::new("party").unwrap(),
            7,
            "room",
            16,
        )
        .unwrap();
    let (generation, stay) = owner
        .read(slot, |s| {
            let a = s.attachment(&id).unwrap();
            (a.generation, a.stay)
        })
        .unwrap();
    let cut = Observation {
        topology: 16,
        runtime: id,
        generation,
        stay,
        identity: "owner".into(),
        origin: Origin::Native(Weak::new(), None),
        claimed_candidate: false,
        target: ConnectionState {
            connection_id: "public".into(),
            session_id: "session".into(),
            participant_id: "party".into(),
            membership_epoch: 7,
            endpoint_id: "endpoint".into(),
            device_id: "device".into(),
            generation: 2,
            revision: 2,
            stream_revision: Some(4),
            state: "ready".into(),
            replaces: Some("first".into()),
        },
    };
    (owner, slot, cut)
}

#[tokio::test]
async fn stopped_history_needs_the_exact_pending_native_publication_and_never_restores_access() {
    let (owner, slot, cut) = setup();
    let index = &owner.publications;
    assert!(index.stage(slot, 12, "room", "exact", cut.clone()));
    let retire = |record, target, generation| {
        index.stopped_after_seal(slot, "session", record, target, generation)
    };
    let other = ConnectionId::new("other").unwrap();
    assert!(!retire("foreign", &cut.runtime, cut.generation));
    assert!(!retire("exact", &other, cut.generation));
    assert!(!retire("exact", &cut.runtime, cut.generation + 1));
    assert!(retire("exact", &cut.runtime, cut.generation));
    assert!(!retire("exact", &cut.runtime, cut.generation));
    assert!(index.live(&owner, 12, "room", "session").is_err());
    index.committed("session", "exact");
    let history = index.live(&owner, 12, "room", "session").unwrap().unwrap();
    assert_eq!(history.len(), 1);
    assert_eq!(history[0].target.state, "stopped");
    assert!(history[0].current_identity.is_none());
    owner.close(slot).unwrap();
}

#[tokio::test]
async fn a_slow_finish_has_no_early_or_misattributed_snapshot_and_disposal_needs_its_own_ack() {
    let (owner, slot, cut) = setup();
    let index = &owner.publications;
    let snapshot = || index.live(&owner, 12, "room", "session");
    assert!(snapshot().unwrap().is_none());
    assert!(index.stage(slot, 12, "room", "exact", cut.clone()));
    assert!(!index.stage(slot, 12, "room", "duplicate", cut.clone()));
    assert!(snapshot().is_err());
    index.committed("other-session", "exact");
    index.committed("session", "other");
    assert!(snapshot().is_err());
    owner.close(slot).unwrap();
    assert!(
        snapshot().is_err(),
        "closed while the outcome is still in flight"
    );
    index.committed("session", "exact");
    assert!(snapshot().unwrap().is_none());
    assert!(index.0.lock().unwrap().slots.is_empty());
    assert!(index.0.lock().unwrap().sessions.is_empty());
}

#[tokio::test]
async fn a_failed_staged_cut_releases_only_its_exact_pending_projection() {
    let (owner, slot, mut cut) = setup();
    let index = &owner.publications;
    let snapshot = || index.live(&owner, 12, "room", "session");
    assert!(index.stage(slot, 12, "room", "earlier", cut.clone()));
    index.committed("session", "earlier");
    cut.topology = 17;
    cut.origin = Origin::Retired;
    cut.target.state = "stopped".into();
    assert!(index.stage(slot, 12, "room", "failed", cut.clone()));
    cut.topology = 18;
    assert!(index.stage(slot, 12, "room", "later", cut.clone()));
    index.discard("other", "failed");
    index.discard("session", "earlier");
    assert!(snapshot().is_err());
    index.discard("session", "failed");
    index.discard("session", "failed");
    assert!(snapshot().is_err());
    index.discard("session", "later");
    let cuts = snapshot().unwrap().unwrap();
    assert_eq!(cuts.len(), 1);
    assert_eq!(cuts[0].topology_revision, 16);

    assert!(index.stage(slot, 12, "room", "closing", cut));
    owner.close(slot).unwrap();
    assert!(snapshot().is_err());
    index.discard("session", "closing");
    assert!(snapshot().unwrap().is_none());
    assert!(index.0.lock().unwrap().slots.is_empty());
}

#[tokio::test]
async fn a_missing_physical_origin_cannot_be_replaced_by_a_matching_public_name() {
    let (owner, slot, cut) = setup();
    let index = &owner.publications;
    assert!(index.stage(slot, 12, "room", "first", cut));
    index.committed("session", "first");
    assert!(index.live(&owner, 12, "other", "session").is_err());
    assert!(index.live(&owner, 25, "room", "session").is_err());
    let first = index.live(&owner, 12, "room", "session").unwrap().unwrap();
    assert_eq!(first.len(), 1);
    assert_eq!(first[0].topology_revision, 16);
    assert!(first[0].current_identity.is_none());
    owner.close(slot).unwrap();
    assert!(index.live(&owner, 12, "room", "session").unwrap().is_none());
}

#[tokio::test]
async fn an_evicted_publication_stays_fenced_until_the_exact_finish() {
    use connect_session_runtime::{ResolveFault, RuntimeError};
    let (owner, slot, cut) = setup();
    let key = session_key(Some("installation"), "session").unwrap();
    let index = &owner.publications;
    let snapshot = || index.live(&owner, 12, "room", "session");
    assert!(index.stage(slot, 12, "room", "cut", cut));
    owner.runtime.on_resolve_for_test(|_| ResolveFault::Evict);
    assert_eq!(owner.resolve(&key), Err(RuntimeError::UnknownSession));
    assert!(snapshot().is_err());
    index.committed("session", "foreign");
    assert!(snapshot().is_err());
    index.committed("session", "cut");
    assert!(snapshot().unwrap().is_none());
    assert!(index.0.lock().unwrap().slots.is_empty());
}

#[tokio::test]
async fn telephone_commit_needs_the_exact_record_and_cannot_revive_a_retired_route() {
    let (owner, slot, mut cut) = setup();
    cut.origin = Origin::Telephone(Weak::new());
    let index = &owner.publications;
    let snapshot = || index.live(&owner, 12, "room", "session");
    assert!(index.stage(slot, 12, "room", "sip-cut", cut.clone()));
    assert!(snapshot().is_err());
    index.committed("session", "other");
    index.committed("other", "sip-cut");
    assert!(snapshot().is_err());
    assert!(index.committed("session", "sip-cut").is_none());
    let views = snapshot().unwrap().unwrap();
    assert_eq!(views.len(), 1);
    assert_eq!(views[0].target.connection_id, cut.target.connection_id);
    assert_eq!(views[0].target.replaces, cut.target.replaces);
    assert_eq!(views[0].target.stream_revision, cut.target.stream_revision);
    assert!(!views[0].claimed_candidate);
    assert!(views[0].current_identity.is_none());
    owner.close(slot).unwrap();
    assert!(snapshot().unwrap().is_none());
}

#[tokio::test]
async fn a_changed_role_retires_no_moved_device() {
    let (owner, slot, cut) = setup();
    let party = ParticipantId::new("party").unwrap();
    let role = |may_send| {
        owner
            .turn(slot, |s| {
                let effects = s.permit_for_test(
                    &party,
                    Some(connect_session_runtime::Permit {
                        epoch: 7,
                        may_send,
                        may_receive: true,
                    }),
                );
                ((), effects)
            })
            .unwrap();
        owner
            .read(slot, |s| {
                (
                    s.attachment(&cut.runtime).unwrap().generation,
                    cut.attached(s),
                )
            })
            .unwrap()
    };
    let (speaker, _) = role(true);
    let (listener, attached) = role(false);
    assert!(listener > speaker && attached);
    let (again, attached) = role(true);
    assert!(again > listener && attached);
    // Another member's device, another stay under the same connection and a
    // detached device are not this one.
    let mut earlier = cut.clone();
    earlier.stay -= 1;
    assert!(!owner.read(slot, |s| earlier.attached(s)).unwrap());
    let mut other = cut.clone();
    other.target.participant_id = "someone".into();
    assert!(!owner.read(slot, |s| other.attached(s)).unwrap());
    owner
        .turn(slot, |s| ((), s.detach_device(&cut.runtime)))
        .unwrap();
    assert!(!owner.read(slot, |s| cut.attached(s)).unwrap());
}

/// A read that met a staged cut waits for the notice of its settlement.
/// A saved outcome, a failed move and a closed Session each wake it, and
/// only the settlement of the last waiting cut of that conversation does.
#[tokio::test]
async fn every_settlement_of_a_staged_cut_wakes_a_waiting_reader() {
    use std::time::Duration;
    for ended in ["saved", "failed", "closed-then-saved"] {
        let (owner, slot, mut cut) = setup();
        let index = &owner.publications;
        // Nothing staged: a reader does not wait.
        tokio::time::timeout(Duration::from_secs(1), owner.publications_settle("room"))
            .await
            .expect("a quiet conversation was waited for");
        assert!(index.stage(slot, 12, "room", "first", cut.clone()));
        cut.topology = 17;
        assert!(index.stage(slot, 12, "room", "second", cut.clone()));
        let waiting = owner.clone();
        let reader = tokio::spawn(async move { waiting.publications_settle("room").await });
        let still_waits = || async {
            tokio::time::sleep(Duration::from_millis(50)).await;
            assert!(!reader.is_finished(), "{ended}: woken while a cut waits");
        };
        still_waits().await;
        // Another conversation's and another record's settlement, and the
        // first of two cuts, leave it waiting.
        index.committed("other-session", "second");
        index.discard("session", "unknown");
        index.committed("session", "first");
        still_waits().await;
        match ended {
            "saved" => assert!(index.committed("session", "second").is_none()),
            "failed" => index.discard("session", "second"),
            _ => {
                owner.close(slot).unwrap();
                still_waits().await;
                index.committed("session", "second");
            }
        }
        tokio::time::timeout(Duration::from_secs(1), reader)
            .await
            .unwrap_or_else(|_| panic!("{ended}: the reader was not woken"))
            .unwrap();
    }
}
