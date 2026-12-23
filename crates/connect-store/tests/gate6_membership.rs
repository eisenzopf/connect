//! Public Store membership, current audience, retry and recovery behavior.
//! The companion `--lib membership::guarded_fixture_tests` suite uses the Store's
//! scoped writer for synthetic facts that public commands cannot generate.
#![allow(clippy::unwrap_used)]
use connect_protocol::{membership::*, provisioning::IdentityKind, Limits, Operation, Outcome};
use connect_store::{Scope, Store};
use rusqlite::{params, Connection};
use std::sync::{Arc, Barrier};
#[path = "common/membership.rs"]
mod common;
use common::Fixture;

#[test]
fn late_join_requires_explicit_share_and_revocation_removes_every_projection() {
    let f = Fixture::new();
    let old = f.send(0, "old", "BEFORE-JOIN");
    let carol = f.join(2, "join-carol");
    assert!(f.history(2).is_empty());
    assert!(f.context(2).items.is_empty());
    assert_eq!(f.context(2).omitted, 0);
    assert_eq!(
        f.store
            .authorize_content(&f.keys[2], &f.cid, &f.source(ContentKind::Message, &old))
            .unwrap_err()
            .code,
        "forbidden"
    );
    let original: u64 = f
        .c()
        .query_row(
            "SELECT COUNT(*) FROM message_audiences WHERE message_id=?1",
            [&old],
            |r| r.get(0),
        )
        .unwrap();
    let sharing = f.share(
        "share",
        vec![f.source(ContentKind::Message, &old)],
        &carol.participant_id,
    );
    assert_eq!(f.history(2)[0].id, old);
    assert_eq!(f.context(2).items[0].body, "BEFORE-JOIN");
    assert_eq!(
        f.c()
            .query_row(
                "SELECT COUNT(*) FROM message_audiences WHERE message_id=?1",
                [&old],
                |r| r.get::<_, u64>(0)
            )
            .unwrap(),
        original
    );
    f.apply(
        0,
        "revoke",
        MembershipAction::RevokeHistoryShare {
            sharing_id: sharing,
        },
    );
    assert!(f.history(2).is_empty());
    let view = f.context(2);
    assert!(view.items.is_empty());
    assert_eq!(view.omitted, 0);
    f.send(0, "new", "AFTER-JOIN");
    assert_eq!(
        f.history(2)
            .iter()
            .map(|m| m.body.as_str())
            .collect::<Vec<_>>(),
        vec!["AFTER-JOIN"]
    );
}

#[test]
fn removal_and_readmission_fence_old_resources_receipts_and_journal_epochs() {
    let f = Fixture::new();
    let old = f.send(1, "bob-old", "OLD-EPOCH");
    let bob = f.member(1);
    f.apply(
        0,
        "remove",
        MembershipAction::Remove {
            participant_id: bob.participant_id.clone(),
            reason: None,
        },
    );
    for op in [
        Operation::History {
            conversation_id: f.cid.clone(),
            after: None,
            limit: 100,
        },
        Operation::ContextView {
            conversation_id: f.cid.clone(),
            limit: 100,
        },
        Operation::RequestStatus {
            request_id: "bob-old".into(),
        },
        Operation::Send {
            request_id: "bob-old".into(),
            conversation_id: f.cid.clone(),
            message: connect_protocol::messages::MessageDraft::text_all("OLD-EPOCH"),
        },
    ] {
        assert_eq!(
            f.store.execute(&f.keys[1], &op).unwrap_err().code,
            "forbidden"
        );
    }
    let next = f.join(1, "rejoin");
    assert_eq!(next.participant_id, bob.participant_id);
    assert_eq!(next.membership_epoch, 2);
    assert!(f.history(1).is_empty());
    assert!(f.context(1).items.is_empty());
    assert!(f
        .store
        .authorize_content(&f.keys[1], &f.cid, &f.source(ContentKind::Message, &old))
        .is_err());
    assert!(f
        .store
        .execute(
            &f.keys[1],
            &Operation::RequestStatus {
                request_id: "bob-old".into()
            }
        )
        .is_err());
    f.send(1, "fresh", "NEW-EPOCH");
    assert_eq!(f.history(1).len(), 1);
}

#[test]
fn roles_do_not_grant_scope_or_rewrite_session_snapshots() {
    let f = Fixture::new();
    let session = f.session("voice", 1);
    let bob = f.member(1);
    let original_role: String = f.c().query_row(
        "SELECT role FROM session_participants WHERE session_id=?1 AND conversation_id=?2 AND participant_id=?3 AND membership_epoch=1 AND state='present'",
        params![session.id,f.cid,bob.participant_id], |r| r.get(0),
    ).unwrap();
    assert_ne!(original_role, "admin");
    f.apply(
        0,
        "promote-label",
        MembershipAction::UpdateRole {
            participant_id: bob.participant_id.clone(),
            role: "admin".into(),
        },
    );
    assert_eq!(f.member(1).role, "admin");
    assert_eq!(
        f.c()
            .query_row(
                "SELECT role FROM session_participants WHERE session_id=?1 AND participant_id=?2 AND membership_epoch=1",
                params![session.id,bob.participant_id],
                |r| r.get::<_, String>(0)
            )
            .unwrap(),
        original_role
    );
    let key = f
        .store
        .issue(
            &f.ids[1],
            Scope {
                operations: vec!["history".into()],
                recipients: vec!["*".into()],
            },
            chrono::Utc::now().timestamp() + 600,
        )
        .unwrap();
    let denied = f.request(
        "role-isnt-scope",
        MembershipAction::Remove {
            participant_id: f.member(0).participant_id,
            reason: None,
        },
    );
    assert_eq!(
        f.store
            .execute_membership(&key.id, denied)
            .unwrap_err()
            .code,
        "forbidden"
    );
}

#[test]
fn invitation_target_cancellation_expiry_and_removing_inviter_are_authoritative() {
    let f = Fixture::new();
    let invitation = f.invite(2, "invite");
    let request = f.request(
        "join",
        MembershipAction::Join {
            invitation_id: invitation.clone(),
        },
    );
    assert_eq!(
        f.store
            .execute_membership(&f.keys[3], request.clone())
            .unwrap_err()
            .code,
        "forbidden"
    );
    assert_eq!(
        f.store
            .membership_invitations(&f.keys[2], None, 10)
            .unwrap()
            .invitations
            .len(),
        1
    );
    assert!(f
        .store
        .membership_invitations(&f.keys[3], None, 10)
        .unwrap()
        .invitations
        .is_empty());
    f.apply(
        2,
        "decline",
        MembershipAction::Decline {
            invitation_id: invitation.clone(),
        },
    );
    assert!(f.store.execute_membership(&f.keys[2], request).is_err());
    let expires_at = chrono::Utc::now().timestamp() + 2;
    let MembershipOutcome::Invitation { invitation, .. } = f.apply(
        0,
        "second",
        MembershipAction::Invite {
            identity_id: f.ids[2].clone(),
            kind: IdentityKind::Human,
            role: "member".into(),
            expires_at,
        },
    ) else {
        panic!("invitation")
    };
    let pending = invitation.invitation_id;
    while chrono::Utc::now().timestamp() < expires_at {
        std::thread::sleep(std::time::Duration::from_millis(25));
    }
    assert!(f
        .store
        .membership_invitations(&f.keys[2], None, 10)
        .unwrap()
        .invitations
        .is_empty());
    assert!(f
        .store
        .execute_membership(
            &f.keys[2],
            f.request(
                "expired",
                MembershipAction::Join {
                    invitation_id: pending
                }
            )
        )
        .is_err());
    let fresh = f.invite(2, "third");
    // An ordinary member cannot eject the creator who sent the invitation.
    let remove = f.request(
        "remove-inviter",
        MembershipAction::Remove {
            participant_id: f.member(0).participant_id,
            reason: None,
        },
    );
    let before = f.revision();
    assert_eq!(
        f.store
            .execute_membership(&f.keys[1], remove)
            .unwrap_err()
            .code,
        "forbidden"
    );
    assert_eq!(f.revision(), before);
    assert!(f.member(0).active);
    f.apply(0, "inviter-leaves", MembershipAction::Leave {});
    assert!(f
        .store
        .execute_membership(
            &f.keys[2],
            f.request(
                "stale-invite",
                MembershipAction::Join {
                    invitation_id: fresh
                }
            )
        )
        .is_err());
}

#[test]
fn membership_receipts_replay_current_state_conflict_on_intent_and_rollback_atomically() {
    let f = Fixture::new();
    let request = f.request(
        "intent",
        MembershipAction::Invite {
            identity_id: f.ids[2].clone(),
            kind: IdentityKind::Human,
            role: "guest".into(),
            expires_at: chrono::Utc::now().timestamp() + 600,
        },
    );
    f.c().execute_batch("CREATE TRIGGER deny_membership_receipt BEFORE INSERT ON operations BEGIN SELECT RAISE(ABORT,'fixture disk rejection'); END").unwrap();
    let before = f.revision();
    assert_eq!(
        f.store
            .execute_membership(&f.keys[0], request.clone())
            .unwrap_err()
            .code,
        "storage-unavailable"
    );
    assert_eq!(f.revision(), before);
    assert_eq!(
        f.c()
            .query_row("SELECT COUNT(*) FROM membership_invitations", [], |r| r
                .get::<_, u64>(0))
            .unwrap(),
        0
    );
    f.c()
        .execute_batch("DROP TRIGGER deny_membership_receipt")
        .unwrap();
    let first = f
        .store
        .execute_membership(&f.keys[0], request.clone())
        .unwrap();
    assert_eq!(
        f.store
            .execute_membership(&f.keys[0], request.clone())
            .unwrap(),
        first
    );
    let mut changed = request.clone();
    if let MembershipAction::Invite { role, .. } = &mut changed.change {
        *role = "changed".into();
    }
    assert_eq!(
        f.store
            .execute_membership(&f.keys[0], changed)
            .unwrap_err()
            .code,
        "conflict"
    );
    let MembershipOutcome::Invitation { invitation, .. } = first else {
        panic!("invitation")
    };
    f.apply(
        0,
        "cancel",
        MembershipAction::CancelInvitation {
            invitation_id: invitation.invitation_id,
        },
    );
    let MembershipOutcome::Invitation { invitation, .. } =
        f.store.execute_membership(&f.keys[0], request).unwrap()
    else {
        panic!("receipt")
    };
    assert_eq!(invitation.state, "cancelled");
}

#[test]
fn concurrent_handles_serialize_expected_membership_revision() {
    let f = Fixture::new();
    let second = Arc::new(Store::open_owned_for_test(f.store.path(), Limits::default()).unwrap());
    let barrier = Arc::new(Barrier::new(2));
    let requests = [
        f.request(
            "race-1",
            MembershipAction::UpdateRole {
                participant_id: f.member(1).participant_id,
                role: "first".into(),
            },
        ),
        f.request(
            "race-2",
            MembershipAction::UpdateRole {
                participant_id: f.member(1).participant_id,
                role: "second".into(),
            },
        ),
    ];
    let handles = [f.store.clone(), second]
        .into_iter()
        .zip(requests)
        .map(|(store, request)| {
            let b = barrier.clone();
            let key = f.keys[0].clone();
            std::thread::spawn(move || {
                b.wait();
                store.execute_membership(&key, request)
            })
        })
        .collect::<Vec<_>>();
    let outcomes = handles
        .into_iter()
        .map(|h| h.join().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(outcomes.iter().filter(|r| r.is_ok()).count(), 1);
    assert_eq!(
        outcomes
            .iter()
            .filter_map(|r| r.as_ref().err())
            .next()
            .unwrap()
            .code,
        "conflict"
    );
}

#[test]
fn queued_provider_dispatch_rechecks_original_epoch_after_removal_and_readmission() {
    for who in [0, 1] {
        let f = Fixture::new();
        let operator = f
            .store
            .issue(
                &f.ids[0],
                Scope::operator(),
                chrono::Utc::now().timestamp() + 600,
            )
            .unwrap();
        f.store
            .configure_route(
                &operator.id,
                &connect_store::Route {
                    id: "vapi".into(),
                    identity_id: f.ids[1].clone(),
                    credential_id: f.keys[1].clone(),
                    conversation_id: f.cid.clone(),
                    connector: "vapi".into(),
                    target: "12345678-1234-1234-1234-123456789012".into(),
                    source: None,
                    enabled: true,
                    incoming_to: connect_protocol::messages::MessageAudience::all(),
                },
            )
            .unwrap();
        f.send(0, "queued", "DO-NOT-DISPATCH");
        let removed = f.member(who);
        // The creator removes the member, or withdraws from the room.
        f.apply(
            0,
            "remove",
            MembershipAction::Remove {
                participant_id: removed.participant_id,
                reason: None,
            },
        );
        let inviter = 1 - who;
        let MembershipOutcome::Invitation { invitation, .. } = f.apply(
            inviter,
            "invite-back",
            MembershipAction::Invite {
                identity_id: f.ids[who].clone(),
                kind: IdentityKind::Human,
                role: "agent".into(),
                expires_at: chrono::Utc::now().timestamp() + 600,
            },
        ) else {
            panic!("invite")
        };
        f.apply(
            who,
            "join-back",
            MembershipAction::Join {
                invitation_id: invitation.invitation_id,
            },
        );
        assert!(f.store.claim_provider_job().unwrap().is_none());
        assert_eq!(
            f.c()
                .query_row("SELECT state FROM provider_jobs", [], |r| r
                    .get::<_, String>(0))
                .unwrap(),
            "cancelled"
        );
        assert_eq!(
            f.c()
                .query_row("SELECT COUNT(*) FROM context_deliveries", [], |r| r
                    .get::<_, u64>(0))
                .unwrap(),
            0
        );
    }
}

#[test]
fn membership_sharing_backup_preserves_policy_and_schema20_is_refused_unchanged() {
    let f = Fixture::new();
    let source = f.send(0, "fact", "RESTORED-FACT");
    let carol = f.join(2, "join");
    let share = f.share(
        "share",
        vec![f.source(ContentKind::Message, &source)],
        &carol.participant_id,
    );
    let backup = f._dir.path().join("backup.sqlite3");
    let before = f.store.backup(&backup).unwrap();
    assert_eq!(Store::inspect_snapshot(&backup).unwrap(), before);
    let restored_path = f._dir.path().join("restored.sqlite3");
    std::fs::copy(&backup, &restored_path).unwrap();
    let restored = Store::open_owned_for_test(&restored_path, Limits::default()).unwrap();
    assert!(restored
        .authorize_content(&f.keys[2], &f.cid, &f.source(ContentKind::Message, &source))
        .is_ok());
    restored
        .execute_membership(
            &f.keys[0],
            f.request(
                "revoke-restored",
                MembershipAction::RevokeHistoryShare { sharing_id: share },
            ),
        )
        .unwrap();
    assert_ne!(
        Store::inspect_snapshot(&restored_path).unwrap().digest,
        before.digest
    );
    assert!(restored
        .authorize_content(&f.keys[2], &f.cid, &f.source(ContentKind::Message, &source))
        .is_err());
    let previous = f._dir.path().join("schema20.sqlite3");
    std::fs::copy(&backup, &previous).unwrap();
    let old = Connection::open(&previous).unwrap();
    old.execute_batch("PRAGMA journal_mode=DELETE;PRAGMA user_version=20")
        .unwrap();
    drop(old);
    let bytes = std::fs::read(&previous).unwrap();
    assert_eq!(
        Store::open_owned_for_test(&previous, Limits::default())
            .err()
            .unwrap()
            .code,
        "unsupported-schema"
    );
    assert_eq!(std::fs::read(&previous).unwrap(), bytes);
}

#[test]
fn expiry_during_membership_lock_wait_creates_no_invitation_receipt_or_event() {
    let f = Fixture::new();
    let expires = chrono::Utc::now().timestamp() + 2;
    let key = f
        .store
        .issue(&f.ids[0], Scope::collaboration(vec!["*".into()]), expires)
        .unwrap();
    let request = f.request(
        "expiry",
        MembershipAction::Invite {
            identity_id: f.ids[2].clone(),
            kind: IdentityKind::Human,
            role: "member".into(),
            expires_at: expires + 600,
        },
    );
    let before = Store::inspect_snapshot(f.store.path()).unwrap();
    let c = f.c();
    c.execute_batch("BEGIN IMMEDIATE").unwrap();
    let store = f.store.clone();
    let running = std::thread::spawn(move || store.execute_membership(&key.id, request));
    while chrono::Utc::now().timestamp() < expires {
        std::thread::sleep(std::time::Duration::from_millis(25));
    }
    c.execute_batch("COMMIT").unwrap();
    assert_eq!(running.join().unwrap().unwrap_err().code, "unauthorized");
    assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
}

#[test]
fn voice_context_honors_the_configured_delegate_credential_ceiling() {
    let f = Fixture::new();
    let session = f.session("voice", 1);
    f.send(0, "owner-fact", "OWNER-FACT");
    f.send(1, "peer-fact", "PEER-FACT");
    let admin = f
        .store
        .issue(
            &f.ids[0],
            Scope::operator(),
            chrono::Utc::now().timestamp() + 600,
        )
        .unwrap();
    let delegate = f
        .store
        .issue(
            &f.ids[1],
            Scope::communications(vec![]),
            chrono::Utc::now().timestamp() + 600,
        )
        .unwrap();
    f.store
        .configure_route(
            &admin.id,
            &connect_store::Route {
                id: "vapi".into(),
                identity_id: f.ids[1].clone(),
                credential_id: delegate.id.clone(),
                conversation_id: f.cid.clone(),
                connector: "vapi".into(),
                target: "12345678-1234-1234-1234-123456789012".into(),
                source: None,
                enabled: true,
                incoming_to: connect_protocol::messages::MessageAudience::all(),
            },
        )
        .unwrap();
    let selected = f
        .store
        .prepare_vapi_session_context(&f.keys[0], &session.id)
        .unwrap();
    assert!(!selected.json.contains("OWNER-FACT"));
    assert!(selected.json.contains("PEER-FACT"));
    let view = f
        .store
        .context_for_session(&f.keys[0], &session.id)
        .unwrap();
    assert_eq!(view.omitted, 0);
    assert_eq!(view.items.len(), 1);
    f.store
        .revalidate_vapi_session_context(&f.keys[0], &session.id, &selected.delivery_id)
        .unwrap();
    f.store
        .revoke(&f.store.authenticate(&admin.token).unwrap(), &delegate.id)
        .unwrap();
    assert!(f
        .store
        .revalidate_vapi_session_context(&f.keys[0], &session.id, &selected.delivery_id)
        .is_err());
}

#[test]
fn queued_voice_and_sip_effects_are_not_restored_by_readmission_and_history_sharing() {
    for (sip, claimed, who) in [
        (false, false, 0),
        (false, true, 0),
        (false, false, 1),
        (false, true, 1),
        (true, false, 0),
        (true, true, 0),
        (true, false, 1),
        (true, true, 1),
    ] {
        let f = Fixture::new();
        let admin = f
            .store
            .issue(
                &f.ids[0],
                Scope::operator(),
                chrono::Utc::now().timestamp() + 600,
            )
            .unwrap();
        let mut voice_job = None;
        let mut sip_job = None;
        let source = if sip {
            let s = f.session("voice", 1);
            let Outcome::SipLeg(leg) = f
                .store
                .execute(
                    &f.keys[0],
                    &Operation::SipDial {
                        request_id: "dial".into(),
                        conversation_id: f.cid.clone(),
                        session_id: s.id,
                        destination: "sip:fixture@127.0.0.1:5099".into(),
                    },
                )
                .unwrap()
            else {
                panic!("leg")
            };
            if claimed {
                sip_job = f.store.claim_sip_leg_job().unwrap();
                assert!(sip_job.is_some());
            }
            f.source(ContentKind::SipLeg, &leg.id)
        } else {
            f.store
                .configure_voice_route(
                    &admin.id,
                    &connect_store::VoiceRoute {
                        id: "voice".into(),
                        conversation_id: f.cid.clone(),
                        identity_id: f.ids[1].clone(),
                        assistant_id: "12345678-1234-1234-1234-123456789012".into(),
                        phone_number_id: "12345678-1234-1234-1234-123456789013".into(),
                        destinations: vec!["+15555550101".into()],
                        enabled: true,
                    },
                )
                .unwrap();
            let Outcome::Call(call) = f
                .store
                .execute(
                    &f.keys[0],
                    &Operation::CallStart {
                        request_id: "dial".into(),
                        conversation_id: f.cid.clone(),
                        route_id: "voice".into(),
                        destination: "+15555550101".into(),
                    },
                )
                .unwrap()
            else {
                panic!("call")
            };
            if claimed {
                voice_job = f.store.claim_voice_job().unwrap();
                assert!(voice_job.is_some());
            }
            f.source(ContentKind::Call, &call.id)
        };
        let inviter = 1 - who;
        // The creator removes the member, or withdraws from the room.
        f.apply(
            0,
            "remove",
            MembershipAction::Remove {
                participant_id: f.member(who).participant_id,
                reason: None,
            },
        );
        let MembershipOutcome::Invitation { invitation, .. } = f.apply(
            inviter,
            "invite-back",
            MembershipAction::Invite {
                identity_id: f.ids[who].clone(),
                kind: IdentityKind::Human,
                role: "member".into(),
                expires_at: chrono::Utc::now().timestamp() + 600,
            },
        ) else {
            panic!("invite")
        };
        let MembershipOutcome::Participant { participant, .. } = f.apply(
            who,
            "readmit",
            MembershipAction::Join {
                invitation_id: invitation.invitation_id,
            },
        ) else {
            panic!("participant")
        };
        f.apply(
            inviter,
            "history",
            MembershipAction::ShareHistory {
                resources: vec![source.clone()],
                participants: vec![participant.participant_id],
                provenance: "Historical metadata only".into(),
            },
        );
        assert!(f
            .store
            .authorize_content(&f.keys[who], &f.cid, &source)
            .is_ok());
        if let Some(job) = voice_job {
            assert!(!f.store.begin_voice_dispatch(&job).unwrap().is_some());
        } else if let Some(job) = sip_job {
            assert!(!f.store.sip_dispatch_allowed(&job).unwrap());
        } else if sip {
            assert!(f.store.claim_sip_leg_job().unwrap().is_none());
        } else {
            assert!(f.store.claim_voice_job().unwrap().is_none());
        }
    }
}

#[test]
fn history_journal_fanout_preserves_each_selected_target_and_source_in_order() {
    let f = Fixture::new();
    let first = f.send(0, "first", "ONE");
    let second = f.send(1, "second", "TWO");
    let session = f.session("history-session", 1);
    let mut targets = vec![
        (f.join(3, "last").participant_id, f.ids[3].as_str()),
        (f.join(2, "third").participant_id, f.ids[2].as_str()),
    ];
    let mut resources = vec![
        f.source(ContentKind::Session, &session.id),
        f.source(ContentKind::Message, &second),
        f.source(ContentKind::Message, &first),
    ];
    let request = f.request(
        "multi-share",
        MembershipAction::ShareHistory {
            resources: resources.clone(),
            participants: targets.iter().map(|(id, _)| id.clone()).collect(),
            provenance: "deliberate multi-source history".into(),
        },
    );
    let first_receipt = f
        .store
        .execute_membership(&f.keys[0], request.clone())
        .unwrap();
    assert_eq!(
        f.store.execute_membership(&f.keys[0], request).unwrap(),
        first_receipt
    );
    targets.sort();
    resources.sort();
    let expected: Vec<_> = targets
        .iter()
        .flat_map(|(_, recipient)| {
            resources
                .iter()
                .map(move |r| (recipient.to_string(), r.id.clone()))
        })
        .collect();
    let c = f.c();
    let mut query = c.prepare(
        "SELECT recipient,json_extract(data_json,'$.source_id'),kind,message_id,session_json FROM journal
         WHERE conversation_id=?1 AND kind IN ('history_shared','session_history_shared') ORDER BY sequence"
    ).unwrap();
    let mut facts = vec![];
    let mut rows = query.query([&f.cid]).unwrap();
    while let Some(row) = rows.next().unwrap() {
        let recipient: String = row.get(0).unwrap();
        let source: String = row.get(1).unwrap();
        let kind: String = row.get(2).unwrap();
        let message_id: Option<String> = row.get(3).unwrap();
        let body: Option<String> = row.get(4).unwrap();
        if kind == "session_history_shared" {
            let snapshot: connect_protocol::Session = serde_json::from_str(&body.unwrap()).unwrap();
            assert_eq!(snapshot.id, source);
            assert!(message_id.is_none());
        } else {
            assert_eq!(message_id.as_deref(), Some(source.as_str()));
            assert!(body.is_none());
        }
        facts.push((recipient, source));
    }
    assert_eq!(facts, expected);
}
