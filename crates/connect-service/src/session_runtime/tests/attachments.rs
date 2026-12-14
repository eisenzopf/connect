use super::*;
use connect_session_runtime::{AttachmentState, Permit};

fn install(owner: &SessionRuntime, name: &str, epoch: u64) -> Result<(SlotRef, u64), ProjectError> {
    owner.project_attachment(Attachment {
        key: key("session"),
        connection: c(name),
        participant: p(name),
        membership_epoch: epoch,
        conversation: "room",
        public: name,
        identity: name,
        topology_revision: 1,
        role: "speaker",
    })
}

fn linked(owner: &SessionRuntime) -> (SlotRef, u64) {
    let (slot, generation) = install(owner, "alice", 3).unwrap();
    let (other, _) = install(owner, "bob", 5).unwrap();
    assert_eq!(slot, other);
    assert!(owner.project_origin(&c("alice"), slot, "room", 81, "caller", 3));
    owner
        .project_programme(
            slot,
            &c("alice"),
            &[(c("bob"), TrackId::new("audio").unwrap())],
        )
        .unwrap()
        .unwrap();
    (slot, generation)
}

fn intact(owner: &SessionRuntime, slot: SlotRef) {
    let id = c("alice");
    let attached = owner.attached("alice").unwrap();
    assert_eq!(attached.slot, slot);
    assert_eq!(attached.membership_epoch, Some(3));
    assert_eq!(attached.conversation_k, Some(81));
    assert_eq!(attached.initiator.as_deref(), Some("caller"));
    assert_eq!(owner.role_of(&id).as_deref(), Some("speaker"));
    owner
        .read(slot, |s| {
            assert_eq!(s.attachment(&id).unwrap().state, AttachmentState::Active);
            assert!(s.directed_audio_generation(&c("bob"), &id).is_some());
        })
        .unwrap();
}

#[tokio::test]
async fn stale_detach_cannot_clear_a_reused_session_and_its_authority() {
    let stop = CancellationToken::new();
    let owner = SessionRuntime::start(1, 64, Arc::new(Fake::default()), stop.clone());
    let (old, a) = linked(&owner);
    owner.close(old).unwrap();
    assert!(owner.attached("alice").is_none());
    assert!(owner.role_of(&c("alice")).is_none());
    let (slot, b) = linked(&owner);
    assert_ne!(slot, old);
    assert_eq!(a, b, "the attachment sequence starts over in a reused slot");
    assert_eq!(
        owner.project_disconnect(old, &c("alice"), a),
        Err(RuntimeError::Stale)
    );
    assert_eq!(
        owner.project_detach(old, &c("alice")),
        Err(RuntimeError::Stale)
    );
    assert!(!owner.project_role_revision_at(&c("alice"), "room", 4, "observer", Some((old, a))));
    assert_eq!(owner.read(slot, |s| s.topology_revision()).unwrap(), 1);
    intact(&owner, slot);
    owner.project_disconnect(slot, &c("alice"), b).unwrap();
    assert!(owner.attached("alice").is_none());
    assert!(owner.role_of(&c("alice")).is_none());
    assert_eq!(owner.read(slot, |s| s.edges().count()).unwrap(), 0);
    assert_eq!(
        install(&owner, "alice", 3),
        Err(ProjectError::Refused(MoveError::Conflict))
    );
    stop.cancel();
}

#[tokio::test]
async fn prior_same_slot_generation_cannot_remove_restored_attachment_or_its_routes() {
    let stop = CancellationToken::new();
    let owner = SessionRuntime::start(1, 64, Arc::new(Fake::default()), stop.clone());
    let (slot, original) = linked(&owner);
    assert_eq!(install(&owner, "alice", 3).unwrap(), (slot, original));
    assert_eq!(
        install(&owner, "alice", 4),
        Err(ProjectError::Refused(MoveError::Conflict))
    );
    intact(&owner, slot);
    let next = owner
        .turn(slot, |s| {
            let mut effects = s.permit_for_test(
                &p("alice"),
                Some(Permit {
                    epoch: 3,
                    may_send: false,
                    may_receive: true,
                }),
            );
            effects.extend(s.permit_for_test(
                &p("alice"),
                Some(Permit {
                    epoch: 3,
                    may_send: true,
                    may_receive: true,
                }),
            ));
            (s.attachment(&c("alice")).unwrap().generation, effects)
        })
        .unwrap();
    assert_ne!(next, original);
    assert_eq!(
        owner.project_disconnect(slot, &c("alice"), original),
        Err(RuntimeError::Stale)
    );
    assert!(!owner.project_role_revision_at(
        &c("alice"),
        "room",
        4,
        "observer",
        Some((slot, original))
    ));
    assert_eq!(owner.read(slot, |s| s.topology_revision()).unwrap(), 1);
    intact(&owner, slot);
    owner.project_disconnect(slot, &c("alice"), next).unwrap();
    assert!(owner.attached("alice").is_none());
    stop.cancel();
}
