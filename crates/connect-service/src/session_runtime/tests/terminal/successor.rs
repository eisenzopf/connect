//! Owner-turn tests. Core and adapter observations are separately required
//! by the physical custodian and are deliberately not simulated here.
use super::*;
use connect_session_runtime::{connection::ConnectionState, AttachmentState};
use connect_store::ControlOrigin;

fn bind(owner: &SessionRuntime, slot: SlotRef, id: &str) -> (ControlOrigin, u64) {
    let reference = ControlOrigin {
        record_id: "move-record".into(),
        connection_id: "public-successor".into(),
        generation: 2,
        revision: 2,
        endpoint_id: "target".into(),
        device_id: "device".into(),
        predecessor: Some("first".into()),
        participant_id: "alice".into(),
        membership_epoch: 1,
    };
    owner.project_owner(c(id), &reference.connection_id, "alice-user", slot, "room");
    assert!(owner.project_origin(&c(id), slot, "room", 4, "alice-user", 1));
    let generation = owner
        .read(slot, |s| s.attachment(&c(id)).unwrap().generation)
        .unwrap();
    (reference, generation)
}

async fn moving() -> (Arc<SessionRuntime>, SlotRef, CutAttempt, CancellationToken) {
    let stop = CancellationToken::new();
    let fake = Arc::new(Fake::default());
    let owner = SessionRuntime::start(1, 64, fake.clone(), stop.clone());
    let slot = two_party(&owner);
    conversation(&owner, slot);
    owner.admit(slot, replace("move", true)).unwrap().unwrap();
    ready_all(&owner, &fake, slot, "move").await;
    eventually("physical cut issued", || {
        !fake.cuts.lock().unwrap().is_empty()
    })
    .await;
    let attempt = fake.cuts.lock().unwrap()[0].1.attempt.clone();
    (owner, slot, attempt, stop)
}

#[tokio::test]
async fn an_end_for_the_exact_moved_attachment_retires_once_and_keeps_the_public_lineage() {
    let (owner, slot, attempt, stop) = moving().await;
    owner
        .complete_cut(slot, &attempt, CutOutcome::Published)
        .unwrap()
        .unwrap();
    let (reference, generation) = bind(&owner, slot, "phone");
    let other = two_party_in(&owner, "other");
    let phone = c("phone");
    let check = |s, g, r: &ControlOrigin| owner.release_successor(s, &phone, g, r);
    assert!(check(other, generation, &reference).is_none());
    assert!(check(slot, generation + 1, &reference).is_none());
    let mut wrong = reference.clone();
    wrong.membership_epoch += 1;
    assert!(check(slot, generation, &wrong).is_none());
    wrong = reference.clone();
    wrong.connection_id = "previous".into();
    assert!(check(slot, generation, &wrong).is_none());
    wrong = reference.clone();
    wrong.predecessor = None;
    assert!(check(slot, generation, &wrong).is_none());
    assert!(owner.attached(&reference.connection_id).is_some());
    let witness = owner
        .read(slot, |s| {
            s.directed_audio_witness(&c("bob"), &phone).unwrap()
        })
        .unwrap();
    assert!(witness.current());
    let fact = check(slot, generation, &reference).unwrap();
    assert_eq!(fact.connection, c("public-successor"));
    assert_eq!(fact.replaces, Some(c("first")));
    assert_eq!(fact.endpoint.as_str(), "target");
    assert_eq!(fact.state, ConnectionState::Retired);
    assert_eq!(
        (fact.generation, fact.revision, fact.stream_revision),
        (3, 3, None)
    );
    assert!(!witness.current());
    assert!(owner.attached(&reference.connection_id).is_none());
    assert!(check(slot, generation, &reference).is_none());
    assert_eq!(
        owner
            .read(other, |s| s.attachment(&phone).unwrap().state.clone())
            .unwrap(),
        AttachmentState::Active
    );
    stop.cancel();
}

#[tokio::test]
async fn a_physical_detach_during_another_cut_is_not_a_positive_end() {
    let (owner, slot, attempt, stop) = moving().await;
    let (reference, generation) = bind(&owner, slot, "laptop");
    assert!(owner
        .release_successor(slot, &c("laptop"), generation, &reference)
        .is_none());
    assert!(!owner
        .read(slot, |s| s.attachment(&c("laptop")).unwrap().sends)
        .unwrap());
    owner
        .complete_cut(slot, &attempt, CutOutcome::Unpublished)
        .unwrap()
        .unwrap();
    assert!(owner
        .release_successor(slot, &c("laptop"), generation, &reference)
        .is_none());
    stop.cancel();
}
