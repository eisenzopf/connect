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

fn registered(
    owner: &SessionRuntime,
    id: &str,
    role: &str,
    bound: &std::sync::OnceLock<Arc<NativeAttachment>>,
) -> Result<(SlotRef, u64), ProjectError> {
    owner.project_bound_attachment(
        Attachment {
            key: key("room-session"),
            connection: c(id),
            participant: p(id),
            membership_epoch: 1,
            conversation: "room",
            public: id,
            identity: id,
            topology_revision: 1,
            role,
        },
        Some(bound),
    )
}

#[tokio::test]
async fn settled_observer_role_advances_only_the_captured_physical_generation() {
    let stop = CancellationToken::new();
    let owner = SessionRuntime::start(1, 64, Arc::new(ShadowCarriers::default()), stop.clone());
    let (agent, peer) = (Default::default(), Default::default());
    let (slot, before) = registered(&owner, "agent", "speaker", &agent).unwrap();
    let (_, unchanged) = registered(&owner, "caller", "member", &peer).unwrap();
    let prior = owner.capture_role_bindings(slot, "agent");
    let after = owner
        .turn(slot, |s| {
            let mut effects = s.project_topology("room", 2).unwrap();
            effects.extend(s.permit_for_test(
                &p("agent"),
                Some(connect_session_runtime::Permit {
                    epoch: 1,
                    may_send: false,
                    may_receive: true,
                }),
            ));
            (s.attachment(&c("agent")).unwrap().generation, effects)
        })
        .unwrap();
    assert_ne!(before, after);
    owner.publish_role_bindings(slot, 1, "agent", "observer", prior.clone());
    assert_eq!(agent.get().unwrap().snapshot(), (slot, before));
    owner.publish_role_bindings(slot, 2, "agent", "observer", prior);
    assert_eq!(agent.get().unwrap().snapshot(), (slot, after));
    assert_eq!(owner.role_of(&c("agent")).as_deref(), Some("observer"));
    assert_eq!(peer.get().unwrap().snapshot(), (slot, unchanged));
    assert!(!owner.project_role_revision_at(
        &c("agent"),
        "room",
        3,
        "speaker",
        Some((slot, before))
    ));
    stop.cancel();
}

#[tokio::test]
async fn published_handoff_rebinds_only_the_same_native_attachments() {
    use super::super::shadow_replace::{Decision, ShadowReplace};
    use connect_session_runtime::{Disposition, RoleScope};
    let stop = CancellationToken::new();
    let owner = SessionRuntime::start(1, 64, Arc::new(ShadowCarriers::default()), stop.clone());
    let (outgoing, incoming, retained) =
        (Default::default(), Default::default(), Default::default());
    let (slot, before) = registered(&owner, "agent", "speaker", &outgoing).unwrap();
    let (_, private) = registered(&owner, "candidate", "consultant", &incoming).unwrap();
    let (_, unchanged) = registered(&owner, "caller", "member", &retained).unwrap();
    let audio = TrackId::new("audio").unwrap();
    for (a, b) in [("agent", "caller"), ("caller", "agent")] {
        owner
            .project_programme(slot, &c(a), &[(c(b), audio.clone())])
            .unwrap()
            .unwrap();
    }
    let shadow = ShadowReplace::follow_transfer(
        &owner,
        Some("tenant"),
        "room-session",
        "handoff",
        "agent",
        "candidate",
        Disposition::Observe,
        RoleScope::Session,
    )
    .unwrap();
    assert_eq!(shadow.decide(), Decision::Cut);
    shadow.store_began_commit();
    let observer = outgoing.get().unwrap();
    let speaker = incoming.get().unwrap();
    assert_eq!(observer.snapshot(), (slot, before));
    assert_eq!(speaker.snapshot(), (slot, private));
    shadow.settle_handoff([
        ("agent", 1, Some("observer".into())),
        ("candidate", 1, Some("speaker".into())),
    ]);
    assert_eq!(retained.get().unwrap().snapshot(), (slot, unchanged));
    for (id, binding, role, sends) in [
        ("agent", observer, "observer", false),
        ("candidate", speaker, "speaker", true),
    ] {
        assert_eq!(owner.role_of(&c(id)).as_deref(), Some(role));
        let current = owner
            .read(slot, |s| s.attachment(&c(id)).cloned())
            .unwrap()
            .unwrap();
        assert_eq!(current.state, AttachmentState::Active);
        assert_eq!(current.sends, sends);
        assert_eq!(binding.snapshot(), (slot, current.generation));
        assert_ne!(binding.registered, current.generation);
        assert_eq!(
            owner.project_disconnect(slot, &c(id), binding.registered),
            Err(RuntimeError::Stale)
        );
    }
    owner.disconnect_native(&c("agent"), observer).unwrap();
    assert!(owner.attached("agent").is_none());
    assert!(owner.attached("candidate").is_some());
    assert!(owner
        .read(slot, |s| s
            .directed_audio_generation(&c("candidate"), &c("caller"))
            .is_some())
        .unwrap());
    owner.disconnect_native(&c("candidate"), speaker).unwrap();
    stop.cancel();
}

#[tokio::test]
async fn duplicate_native_id_cannot_inherit_a_binding_or_detach_its_successor() {
    let stop = CancellationToken::new();
    let owner = SessionRuntime::start(1, 64, Arc::new(Fake::default()), stop.clone());
    let (first, next) = (Default::default(), Default::default());
    let (old_slot, g) = registered(&owner, "alice", "speaker", &first).unwrap();
    assert_eq!(
        registered(&owner, "alice", "speaker", &next),
        Err(ProjectError::Refused(MoveError::Conflict))
    );
    assert!(next.get().is_none());
    owner.close(old_slot).unwrap();
    let (new_slot, fresh) = registered(&owner, "alice", "speaker", &next).unwrap();
    assert_ne!(old_slot, new_slot);
    assert_eq!(g, fresh);
    assert_eq!(
        owner.disconnect_native(&c("alice"), first.get().unwrap()),
        Err(RuntimeError::Stale)
    );
    let impostor = NativeAttachment::new(new_slot, fresh);
    assert_eq!(
        owner.disconnect_native(&c("alice"), &impostor),
        Err(RuntimeError::Stale)
    );
    assert_eq!(owner.attached("alice").unwrap().slot, new_slot);
    owner
        .disconnect_native(&c("alice"), next.get().unwrap())
        .unwrap();
    assert!(owner.attached("alice").is_none());
    stop.cancel();
}

#[tokio::test]
async fn leave_handoff_only_keeps_the_outgoing_binding_for_physical_disconnect() {
    use super::super::shadow_replace::{Decision, ShadowReplace};
    use connect_session_runtime::{Disposition, RoleScope};
    let stop = CancellationToken::new();
    let owner = SessionRuntime::start(1, 64, Arc::new(ShadowCarriers::default()), stop.clone());
    let (outgoing, incoming) = (Default::default(), Default::default());
    let (slot, before) = registered(&owner, "agent", "speaker", &outgoing).unwrap();
    registered(&owner, "candidate", "consultant", &incoming).unwrap();
    let shadow = ShadowReplace::follow_transfer(
        &owner,
        Some("tenant"),
        "room-session",
        "handoff",
        "agent",
        "candidate",
        Disposition::Leave,
        RoleScope::Session,
    )
    .unwrap();
    assert_eq!(shadow.decide(), Decision::Cut);
    shadow.store_began_commit();
    shadow.settle_handoff([("agent", 1, None), ("candidate", 1, Some("speaker".into()))]);
    let agent = c("agent");
    assert!(owner.role_of(&agent).is_none());
    let routes = owner.route_view(slot).unwrap().current();
    assert!(routes.fences_send("agent") && routes.fences_receive("agent"));
    assert_eq!(
        owner.project_disconnect(slot, &agent, before),
        Err(RuntimeError::Stale)
    );
    owner
        .disconnect_native(&agent, outgoing.get().unwrap())
        .unwrap();
    assert!(owner.attached("agent").is_none());
    assert!(owner.attached("candidate").is_some());
    stop.cancel();
}

#[tokio::test(start_paused = true)]
async fn installed_target_withdrawal_survives_setup_release_and_leaves_the_old_drain_alone() {
    for drain in [true, false] {
        let stop = CancellationToken::new();
        let owner = SessionRuntime::start(1, 64, Arc::new(Fake::default()), stop.clone());
        let slot = two_party(&owner);
        let target = c("phone");
        let id = o("moved");
        let mut request = replace("moved", true);
        request.drain = drain.then_some(DrainPolicy { duration: 60_000 });
        let at = owner.now();
        let (generation, receipt, old) = owner
            .turn(slot, |s| {
                s.admit(request).unwrap();
                let effects = s.reserved(&id);
                let [Effect::Prepare {
                    generation,
                    required,
                    ..
                }] = effects.as_slice()
                else {
                    panic!()
                };
                for track in required {
                    s.observe_ready(&id, track, *generation);
                }
                let plan = s.begin_cut(&id, at).unwrap();
                s.complete_cut(&plan.attempt, CutOutcome::Published, at)
                    .unwrap();
                (
                    (
                        s.attachment(&target).unwrap().generation,
                        s.receipt(&id).unwrap().clone(),
                        s.attachment(&c("laptop")).unwrap().clone(),
                    ),
                    Vec::new(),
                )
            })
            .unwrap();
        let binding = NativeAttachment::successor(slot, generation, id.clone());
        owner.project_bound_owner(
            target.clone(),
            "phone",
            "alice",
            slot,
            "room",
            Some(binding.clone()),
        );
        let stale = NativeAttachment::successor(slot, generation, id.clone());
        assert_eq!(
            owner.withdraw_installed_target(&target, &stale),
            Err(RuntimeError::Stale)
        );
        assert!(!owner.read(slot, |s| s.is_fenced(&target)).unwrap());
        owner.withdraw_installed_target(&target, &binding).unwrap();
        // A delayed result still belongs to the original switch, while
        // ordinary authority must use the new, fenced generation.
        assert_ne!(binding.snapshot().1, generation);
        assert_eq!(binding.publication_generation(slot, &id), Some(generation));
        assert_eq!(binding.publication_generation(slot, &o("different")), None);
        let other = owner.open(key("other")).unwrap();
        assert_eq!(binding.publication_generation(other, &id), None);
        assert_eq!(
            NativeAttachment::new(slot, generation).publication_generation(slot, &id),
            None
        );
        owner
            .read(slot, |s| {
                assert_eq!(
                    s.move_transition(&id),
                    Some("ORCH-REPLACE/withdraw-after-cut")
                );
                assert_eq!(s.receipt(&id), Some(&receipt));
                assert_eq!(s.attachment(&c("laptop")), Some(&old));
                assert_eq!(matches!(old.state, AttachmentState::ReceiveOnly(_)), drain);
                assert!(s.is_fenced(&target));
                assert_eq!(
                    s.attachment(&target).unwrap().state,
                    AttachmentState::Retired
                );
                assert_eq!(
                    binding.snapshot().1,
                    s.attachment(&target).unwrap().generation
                );
            })
            .unwrap();
        owner.disconnect_native(&target, &binding).unwrap();
        assert!(owner.attached("phone").is_none());
        stop.cancel();
    }
}

#[tokio::test]
async fn only_the_registered_physical_owner_can_unlink_a_late_fenced_retirement() {
    let stop = CancellationToken::new();
    let owner = SessionRuntime::start(1, 64, Arc::new(Fake::default()), stop.clone());
    let registration = Default::default();
    let (slot, before) = registered(&owner, "alice", "speaker", &registration).unwrap();
    let connection = c("alice");
    let bound = registration.get().unwrap();
    let retired = owner
        .turn(slot, |s| {
            let effects = s.fence_connection(&connection);
            let attachment = s.attachment(&connection).unwrap();
            assert_eq!(attachment.state, AttachmentState::Retired);
            (attachment.generation, effects)
        })
        .unwrap();
    assert_ne!(retired, before);
    assert_eq!(
        owner.project_disconnect(slot, &connection, before),
        Err(RuntimeError::Stale)
    );
    let foreign = NativeAttachment::new(slot, retired);
    assert_eq!(
        owner.disconnect_native(&connection, &foreign),
        Err(RuntimeError::Stale)
    );
    assert!(owner.attached("alice").is_some());
    owner.disconnect_native(&connection, bound).unwrap();
    assert!(owner.attached("alice").is_none());
    assert_eq!(
        owner.disconnect_native(&connection, bound),
        Err(RuntimeError::Stale)
    );
    stop.cancel();
}
