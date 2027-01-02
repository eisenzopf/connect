use super::super::shadow_replace::{Decision, ShadowReplace};
use super::*;
use connect_session_runtime::{Disposition, ParticipantId, RoleScope, SessionId, TenantId};

#[tokio::test]
async fn revoked_handoff_still_unlinks_the_observer_or_departing_agent() {
    for (disposition, role) in [
        (Disposition::Observe, Some("observer")),
        (Disposition::Leave, None),
    ] {
        for detached in [false, true] {
            let stop = CancellationToken::new();
            let owner =
                SessionRuntime::start(1, 64, Arc::new(ShadowCarriers::default()), stop.clone());
            let register = |id: &str, role: &str| {
                let bound = std::sync::OnceLock::new();
                owner
                    .project_bound_attachment(
                        Attachment {
                            key: SessionKey {
                                tenant: TenantId::new("tenant").unwrap(),
                                session: SessionId::new("room-session").unwrap(),
                            },
                            connection: ConnectionId::new(id).unwrap(),
                            participant: ParticipantId::new(id).unwrap(),
                            membership_epoch: 1,
                            conversation: "room",
                            public: id,
                            identity: id,
                            topology_revision: 1,
                            role,
                        },
                        Some(&bound),
                    )
                    .unwrap();
                bound.into_inner().unwrap()
            };
            let outgoing = register("agent", "speaker");
            let incoming = register("candidate", "consultant");
            let slot = outgoing.slot;
            let agent = ConnectionId::new("agent").unwrap();
            let candidate = ConnectionId::new("candidate").unwrap();
            let shadow = ShadowReplace::follow_transfer(
                &owner,
                Some("tenant"),
                "room-session",
                "handoff",
                "agent",
                "candidate",
                disposition,
                RoleScope::Session,
            )
            .unwrap();
            assert_eq!(shadow.decide(), Decision::Cut);
            shadow.store_began_commit();
            assert!(incoming.matches_cut(slot, incoming.registered, Some(&incoming)));
            assert!(!incoming.matches_cut(slot, incoming.registered, None));
            if detached {
                owner.disconnect_native(&candidate, &incoming).unwrap();
                let generation = owner
                    .read(slot, |s| s.attachment(&candidate).unwrap().generation)
                    .unwrap();
                assert_ne!(generation, incoming.registered);
                assert!(incoming.matches_cut(slot, generation, None));
                assert!(!incoming.matches_cut(slot, incoming.registered, None));
                assert!(!incoming.matches_cut(
                    slot,
                    generation,
                    Some(&NativeAttachment::new(slot, generation))
                ));
            }
            owner
                .turn(slot, |s| ((), s.fence_connection(&candidate)))
                .unwrap();
            shadow.settle_handoff([
                ("agent", 1, role.map(String::from)),
                ("candidate", 1, Some("speaker".into())),
            ]);
            assert!(owner
                .read(slot, |s| matches!(
                    s.phase(&OriginalId::new("handoff").unwrap()),
                    Some(connect_session_runtime::MovePhase::Alone {
                        retired: connect_session_runtime::RetireReason::Revoked,
                        ..
                    })
                ))
                .unwrap());
            assert_ne!(owner.role_of(&candidate).as_deref(), Some("speaker"));
            assert_eq!(owner.role_of(&agent).as_deref(), role);
            assert_ne!(outgoing.snapshot().1, outgoing.registered);
            assert_eq!(
                owner.project_disconnect(slot, &agent, outgoing.registered),
                Err(RuntimeError::Stale)
            );
            owner.disconnect_native(&agent, &outgoing).unwrap();
            assert!(owner.attached("agent").is_none());
            if !detached {
                owner.disconnect_native(&candidate, &incoming).unwrap();
            }
            assert!(owner.attached("candidate").is_none());
            stop.cancel();
        }
    }
}
