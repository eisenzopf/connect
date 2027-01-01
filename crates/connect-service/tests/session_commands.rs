//! The Session commands of the Store's own interface, decided by the Session
//! owner that a server installs. The Store hands each command to that owner,
//! so only these tests, and not the Store's own, show what a caller is told.
#![allow(clippy::unwrap_used)]
use connect_protocol::{
    events::*, provisioning::*, session_control::*, Limits, Operation, Outcome,
};
use connect_store::{Scope, Store};
use serde_json::json;
use std::sync::Arc;

#[path = "support/session_host.rs"]
mod session_host;

fn now() -> i64 {
    chrono::Utc::now().timestamp()
}
struct Fixture {
    // Dropped first: the workers stop before the Store closes.
    host: session_host::SessionHost,
    dir: tempfile::TempDir,
    store: Arc<Store>,
    ids: Vec<String>,
    admin: String,
    keys: Vec<String>,
    pids: Vec<String>,
    cid: String,
}
impl Fixture {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(
            Store::initialize(&dir.path().join("state.sqlite3"), Limits::default()).unwrap(),
        );
        let host = session_host::SessionHost::start(&store);
        let owner = store.create_identity("host").unwrap().id;
        let admin = store
            .issue(&owner, Scope::operator(), now() + 3600)
            .unwrap();
        let mut ids = vec![owner];
        for (index, kind) in [
            IdentityKind::Ai,
            IdentityKind::External,
            IdentityKind::Human,
        ]
        .into_iter()
        .enumerate()
        {
            let ProvisioningOutcome::Identity { identity_id, .. } = store
                .execute_provisioning(
                    &admin.id,
                    ProvisioningCommand::Identity {
                        operation_id: format!("identity-{index}"),
                        alias: format!("session-party-{index}"),
                        kind,
                        display_name: None,
                    },
                )
                .unwrap()
            else {
                panic!()
            };
            ids.push(identity_id);
        }
        let keys: Vec<_> = ids
            .iter()
            .map(|id| {
                store
                    .issue(id, Scope::collaboration(vec!["*".into()]), now() + 3600)
                    .unwrap()
                    .id
            })
            .collect();
        let Outcome::Conversation(conv) = store
            .execute(
                &keys[0],
                &Operation::Create {
                    request_id: "room".into(),
                    request: connect_protocol::conversations::CreateRequest::persistent(
                        ids[1..].to_vec(),
                    ),
                },
            )
            .unwrap()
        else {
            panic!()
        };
        let members = store
            .membership_snapshot(&keys[0], &conv.id)
            .unwrap()
            .participants;
        let pids = ids
            .iter()
            .map(|id| {
                members
                    .iter()
                    .find(|p| &p.identity_id == id)
                    .unwrap()
                    .participant_id
                    .clone()
            })
            .collect();
        Self {
            host,
            dir,
            store,
            ids,
            admin: admin.id,
            keys,
            pids,
            cid: conv.id,
        }
    }
    /// Lose the serving process and start it again on the same installation.
    fn restart(&mut self) {
        let path = self.store.path().to_owned();
        let empty = tempfile::tempdir().unwrap();
        let other = Arc::new(
            Store::initialize(&empty.path().join("state.sqlite3"), Limits::default()).unwrap(),
        );
        let idle = session_host::SessionHost::start(&other);
        std::mem::replace(&mut self.host, idle).lose();
        drop(std::mem::replace(&mut self.store, other));
        self.store = Arc::new(Store::open(&path, Limits::default()).unwrap());
        self.host = session_host::SessionHost::start(&self.store);
    }
    fn cursor(&self) -> String {
        self.store
            .conversation_snapshot(&self.keys[0], &self.cid, SnapshotQuery::default())
            .unwrap()
            .cursor
    }
    /// The ends that the host of the room reads after `cursor`.
    fn ended(&self, cursor: &str) -> Vec<SessionEnded> {
        self.store
            .conversation_events(
                &self.keys[0],
                &self.cid,
                EventQuery {
                    after: Some(cursor.into()),
                    ..Default::default()
                },
            )
            .unwrap()
            .events
            .into_iter()
            .filter_map(|e| match e.data {
                JournalData::SessionEnded(fact) => Some(fact),
                _ => None,
            })
            .collect()
    }
    fn request(&self, id: &str, expected: Option<u64>, action: Action) -> Request {
        Request {
            operation_id: id.into(),
            conversation_id: self.cid.clone(),
            session_id: "main-session".into(),
            by_participant: None,
            expected_revision: expected,
            action,
        }
    }
    fn invite(&self) -> Request {
        self.request(
            "invite",
            None,
            Action::Invite {
                participants: self.pids[1..].to_vec(),
                medium: "voice".into(),
                intent: "conference".into(),
                capabilities: json!({"audio":["opus","g.711-mu"],"video":["vp8"]}),
            },
        )
    }
    fn apply(&self, actor: usize, request: Request) -> Outcome {
        self.store
            .execute(&self.keys[actor], &Operation::SessionControl { request })
            .unwrap()
    }
    fn accept(&self, actor: usize, revision: u64) -> Outcome {
        self.apply(
            actor,
            self.request(
                &format!("accept-{actor}"),
                Some(revision),
                Action::Accept {
                    capabilities: if actor == 2 {
                        json!({"audio":["g.711-mu"]})
                    } else {
                        json!({"audio":["opus"],"video":["vp8"]})
                    },
                },
            ),
        )
    }
}
impl Fixture {
    /// Leave a login valid and change only what it may do.
    fn allow_only(&self, actor: usize, key: &str, operations: &[String]) {
        let admin = self.store.revalidate(&self.admin).unwrap();
        self.store
            .set_credential_operations_for_test(&admin, &self.ids[actor], key, operations)
            .unwrap();
    }
    /// Refuse the notice for the second reader of every saved fact, while
    /// `run` runs. The fact and the first notice are written by then.
    fn second_notice_fails<T>(&self, run: impl FnOnce() -> T) -> T {
        let c = rusqlite::Connection::open(self.store.path()).unwrap();
        c.busy_timeout(std::time::Duration::from_secs(10)).unwrap();
        c.execute_batch(
            "CREATE TRIGGER refuse_second_notice AFTER INSERT ON durable_journal_deliveries
             WHEN (SELECT count(*) FROM durable_journal_deliveries WHERE seq=NEW.seq)=2
             BEGIN SELECT RAISE(ABORT,'injected notice failure'); END;",
        )
        .unwrap();
        let value = run();
        c.execute_batch("DROP TRIGGER refuse_second_notice")
            .unwrap();
        value
    }
}
fn result(outcome: Outcome) -> ControlOutcome {
    let Outcome::SessionControl(value) = outcome else {
        panic!("Session control receipt")
    };
    value
}

#[test]
fn solo_session_keeps_one_original_participant_and_can_grow_without_rewriting_replay() {
    let f = Fixture::new();
    let mut invite = f.invite();
    let Action::Invite { participants, .. } = &mut invite.action else {
        unreachable!()
    };
    participants.clear();
    let created = f.apply(0, invite.clone());
    let original = result(created.clone());
    assert_eq!(original.session.state, "accepted");
    assert_eq!(original.session.topology_revision, 0);
    let appearances = f
        .store
        .session_presence(&f.keys[0], &f.cid, "main-session")
        .unwrap();
    assert_eq!(appearances.len(), 1);
    assert_eq!(appearances[0].participant_id, f.pids[0]);
    assert_eq!(appearances[0].state, "present");
    assert!(f
        .store
        .session_view(&f.keys[1], &f.cid, "main-session")
        .is_err());
    let c = rusqlite::Connection::open(f.store.path()).unwrap();
    let invitations: u64 = c
        .query_row("SELECT count(*) FROM sqlite_schema WHERE type='table' AND name='session_invitation_sources'", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(invitations, 0, "the old invitation table must not exist");
    drop(c);
    assert_eq!(f.apply(0, invite.clone()), created);

    // Empty recipients mean initial solo admission, never a fresh topology
    // mutation on an existing Session. Replay still recovers the original.
    let mut empty_existing = invite.clone();
    empty_existing.operation_id = "empty-existing".into();
    empty_existing.expected_revision = Some(0);
    let before = Store::inspect_snapshot(f.store.path()).unwrap();
    assert!(f
        .store
        .execute(
            &f.keys[0],
            &Operation::SessionControl {
                request: empty_existing
            }
        )
        .is_err());
    assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);

    let mut add = f.invite();
    add.operation_id = "grow-solo".into();
    add.expected_revision = Some(0);
    let Action::Invite { participants, .. } = &mut add.action else {
        unreachable!()
    };
    *participants = vec![f.pids[1].clone()];
    assert_eq!(result(f.apply(0, add)).session.topology_revision, 1);
    assert_eq!(result(f.accept(1, 1)).session.topology_revision, 2);
    let appearances = f
        .store
        .session_presence(&f.keys[1], &f.cid, "main-session")
        .unwrap();
    assert_eq!(appearances.len(), 2);
    assert!(appearances.iter().all(|p| p.state == "present"));
    assert_eq!(f.apply(0, invite.clone()), created);

    let path = f.store.path().to_owned();
    let keys = f.keys.clone();
    let cid = f.cid.clone();
    drop((f.host, f.store));
    let reopened = Arc::new(Store::open(&path, Limits::default()).unwrap());
    let _host = session_host::SessionHost::start(&reopened);
    assert_eq!(
        reopened
            .execute(
                &keys[0],
                &Operation::SessionControl {
                    request: invite.clone()
                }
            )
            .unwrap(),
        created
    );
    assert_eq!(
        reopened
            .session_view(&keys[0], &cid, "main-session")
            .unwrap()
            .topology_revision,
        2
    );
    let end = Request {
        operation_id: "end-grown-solo".into(),
        conversation_id: cid.clone(),
        session_id: "main-session".into(),
        by_participant: None,
        expected_revision: Some(2),
        action: Action::End {
            reason_code: 200,
            reason: "finished".into(),
        },
    };
    assert_eq!(
        result(
            reopened
                .execute(&keys[1], &Operation::SessionControl { request: end })
                .unwrap()
        )
        .session
        .state,
        "ended"
    );
    assert_eq!(
        reopened
            .execute(
                &keys[0],
                &Operation::SessionControl {
                    request: invite.clone()
                }
            )
            .unwrap(),
        created
    );
    invite.operation_id = "cannot-reopen-ended-solo".into();
    invite.expected_revision = Some(3);
    assert!(reopened
        .execute(&keys[0], &Operation::SessionControl { request: invite })
        .is_err());
    assert_eq!(
        reopened
            .session_view(&keys[0], &cid, "main-session")
            .unwrap()
            .state,
        "ended"
    );
}
#[test]
fn public_session_invite_accept_leave_role_and_end_keep_general_presence_and_main_id() {
    let f = Fixture::new();
    let invite = f.invite();
    let created = f.apply(0, invite.clone());
    assert_eq!(f.apply(0, invite.clone()), created);
    assert_eq!(result(created).session.topology_revision, 0);
    for actor in 1..4 {
        assert_eq!(
            result(f.accept(actor, (actor - 1) as u64))
                .session
                .topology_revision,
            actor as u64
        );
    }
    let before = f
        .store
        .session_view(&f.keys[0], &f.cid, "main-session")
        .unwrap();
    assert!(before.is_main);
    assert_eq!(before.state, "accepted");
    let appearances = f
        .store
        .session_presence(&f.keys[0], &f.cid, "main-session")
        .unwrap();
    assert_eq!(appearances.len(), 4);
    assert!(appearances.iter().all(|p| p.state == "present"));
    let role = f.request(
        "role",
        Some(3),
        Action::Role {
            participant_id: f.pids[3].clone(),
            role: "observer".into(),
        },
    );
    let changed = result(f.apply(0, role));
    assert_eq!(changed.session.topology_revision, 4);
    let no_right = f.request(
        "role-label-is-not-authority",
        Some(4),
        Action::Role {
            participant_id: f.pids[0].clone(),
            role: "observer".into(),
        },
    );
    assert_eq!(
        f.store
            .execute(&f.keys[3], &Operation::SessionControl { request: no_right })
            .unwrap_err()
            .code,
        "forbidden"
    );
    let leave = f.request(
        "leave-third",
        Some(4),
        Action::Leave {
            participant_id: f.pids[2].clone(),
        },
    );
    let left = f.apply(2, leave.clone());
    assert_eq!(f.apply(2, leave), left);
    assert!(f
        .store
        .authorize_session_binding(&f.keys[2], "main-session")
        .is_err());
    for actor in [0, 1, 3] {
        f.store
            .authorize_session_binding(&f.keys[actor], "main-session")
            .unwrap();
    }
    assert_eq!(
        f.store
            .session_view(&f.keys[1], &f.cid, "main-session")
            .unwrap()
            .state,
        "accepted"
    );
    let ended = result(f.apply(
        0,
        f.request(
            "end",
            Some(5),
            Action::End {
                reason_code: 42,
                reason: "finished".into(),
            },
        ),
    ));
    assert_eq!(ended.session.state, "ended");
    assert!(ended.session.is_main);
    for key in &f.keys {
        assert!(f
            .store
            .authorize_session_binding(key, "main-session")
            .is_err());
    }
    f.store
        .send_message_as(
            &f.keys[0],
            "conversation-survives",
            &f.cid,
            None,
            connect_protocol::messages::MessageDraft::text_all("still here"),
        )
        .unwrap();
}
#[test]
fn existing_session_invitation_adds_only_explicit_participants_and_reject_does_not_end_others() {
    let f = Fixture::new();
    let mut initial = f.invite();
    if let Action::Invite { participants, .. } = &mut initial.action {
        participants.truncate(1);
    }
    f.apply(0, initial);
    f.accept(1, 0);
    assert!(f
        .store
        .session_view(&f.keys[2], &f.cid, "main-session")
        .is_err());
    let mut invitation = f.invite();
    invitation.operation_id = "invite-additional".into();
    invitation.expected_revision = Some(1);
    if let Action::Invite { participants, .. } = &mut invitation.action {
        *participants = f.pids[2..].to_vec();
    }
    let receipt = f.apply(0, invitation.clone());
    assert_eq!(f.apply(0, invitation), receipt);
    assert_eq!(
        f.store
            .session_presence(&f.keys[0], &f.cid, "main-session")
            .unwrap()
            .iter()
            .filter(|p| p.state == "invited")
            .count(),
        2
    );
    let decline = f.request(
        "reject-third",
        Some(2),
        Action::Reject {
            reason_code: 7,
            reason: "unavailable".into(),
        },
    );
    let Outcome::SessionDecision(decision) = f.apply(2, decline.clone()) else {
        panic!()
    };
    assert_eq!(decision.state, "rejected");
    assert_eq!(f.apply(2, decline), Outcome::SessionDecision(decision));
    assert_eq!(
        f.store
            .session_view(&f.keys[1], &f.cid, "main-session")
            .unwrap()
            .state,
        "accepted"
    );
    f.accept(3, 3);
    f.store
        .authorize_session_binding(&f.keys[3], "main-session")
        .unwrap();
}
#[test]
fn camera_mismatch_stale_revision_spoof_and_changed_intent_preserve_existing_session() {
    let f = Fixture::new();
    let invitation = f.invite();
    f.apply(0, invitation.clone());
    f.accept(2, 0);
    let camera = f.request(
        "unsupported-camera",
        Some(1),
        Action::Upgrade {
            media: vec!["video".into()],
        },
    );
    assert_eq!(
        f.store
            .execute(&f.keys[2], &Operation::SessionControl { request: camera })
            .unwrap_err()
            .code,
        "unsupported-feature"
    );
    let current = f
        .store
        .session_view(&f.keys[0], &f.cid, "main-session")
        .unwrap();
    assert_eq!(current.media, ["audio"]);
    assert_eq!(current.topology_revision, 1);
    let stale = f.request(
        "stale-end",
        Some(0),
        Action::End {
            reason_code: 0,
            reason: "stale".into(),
        },
    );
    assert_eq!(
        f.store
            .execute(&f.keys[0], &Operation::SessionControl { request: stale })
            .unwrap_err()
            .code,
        "conflict"
    );
    let before = Store::inspect_snapshot(f.store.path()).unwrap();
    let mut spoof = f.request(
        "spoof",
        Some(1),
        Action::Accept {
            capabilities: json!({"audio":["opus"]}),
        },
    );
    spoof.by_participant = Some(f.pids[1].clone());
    assert_eq!(
        f.store
            .execute(&f.keys[3], &Operation::SessionControl { request: spoof })
            .unwrap_err()
            .code,
        "forbidden"
    );
    assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
    let mut changed = invitation;
    if let Action::Invite { intent, .. } = &mut changed.action {
        *intent = "different".into();
    }
    assert_eq!(
        f.store
            .execute(&f.keys[0], &Operation::SessionControl { request: changed })
            .unwrap_err()
            .code,
        "conflict"
    );
    assert_eq!(
        f.store
            .session_view(&f.keys[0], &f.cid, "main-session")
            .unwrap(),
        current
    );
}
#[test]
fn current_recipient_ceiling_cannot_end_other_participants_and_unknown_codecs_do_not_admit() {
    let f = Fixture::new();
    let mut unknown = f.invite();
    unknown.operation_id = "unknown-codec".into();
    if let Action::Invite { capabilities, .. } = &mut unknown.action {
        *capabilities = json!({"audio":["uninstalled-codec"]});
    }
    assert_eq!(
        f.store
            .execute(&f.keys[0], &Operation::SessionControl { request: unknown })
            .unwrap_err()
            .code,
        "unsupported-feature"
    );
    assert!(f
        .store
        .session_view(&f.keys[0], &f.cid, "main-session")
        .is_err());
    f.apply(0, f.invite());
    f.accept(1, 0);
    let limited = f
        .store
        .issue(
            &f.ids[0],
            Scope {
                operations: vec!["session.end".into()],
                recipients: vec![f.ids[1].clone()],
            },
            now() + 600,
        )
        .unwrap();
    let before = Store::inspect_snapshot(f.store.path()).unwrap();
    assert_eq!(
        f.store
            .execute(
                &limited.id,
                &Operation::SessionControl {
                    request: f.request(
                        "bounded-end",
                        Some(1),
                        Action::End {
                            reason_code: 0,
                            reason: "not authorized for everyone".into()
                        }
                    )
                }
            )
            .unwrap_err()
            .code,
        "forbidden"
    );
    assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
    assert_eq!(
        f.store
            .session_view(&f.keys[1], &f.cid, "main-session")
            .unwrap()
            .state,
        "accepted"
    );
}

#[test]
fn parallel_sessions_keep_main_identity_and_roles_while_unconnected_capabilities_change() {
    let f = Fixture::new();
    let first = result(f.apply(0, f.invite()));
    assert!(first.session.is_main);
    let original_role = f
        .store
        .membership_snapshot(&f.keys[0], &f.cid)
        .unwrap()
        .participants
        .into_iter()
        .find(|p| p.participant_id == f.pids[1])
        .unwrap()
        .role;
    let mut other = f.invite();
    other.operation_id = "parallel-invite".into();
    other.session_id = "parallel-session".into();
    let parallel = result(f.apply(0, other));
    assert!(!parallel.session.is_main);
    let mut accept = f.request(
        "parallel-accept",
        Some(0),
        Action::Accept {
            capabilities: json!({"audio":["opus"]}),
        },
    );
    accept.session_id = "parallel-session".into();
    f.apply(1, accept);
    // The owner's rule book has no role change, upgrade or codec change for a
    // Session that nobody accepted yet.
    let early = f.request(
        "main-role-too-early",
        Some(0),
        Action::Role {
            participant_id: f.pids[1].clone(),
            role: "speaker".into(),
        },
    );
    assert_eq!(
        f.store
            .execute(&f.keys[0], &Operation::SessionControl { request: early })
            .unwrap_err()
            .code,
        "conflict"
    );
    f.accept(1, 0);
    f.apply(
        0,
        f.request(
            "main-role",
            Some(1),
            Action::Role {
                participant_id: f.pids[1].clone(),
                role: "speaker".into(),
            },
        ),
    );
    let upgraded = result(f.apply(
        0,
        f.request(
            "unconnected-upgrade",
            Some(2),
            Action::Upgrade {
                media: vec!["video".into()],
            },
        ),
    ));
    assert_eq!(upgraded.session.media, ["audio", "video"]);
    assert_eq!(upgraded.session.state, "accepted");
    let codecs = result(f.apply(
        0,
        f.request(
            "unconnected-codecs",
            Some(3),
            Action::Renegotiate {
                codec_preferences: vec!["opus".into()],
            },
        ),
    ));
    assert_eq!(codecs.session.codec_preferences, ["opus"]);
    assert_eq!(
        codecs.session.capabilities_offer.as_ref().unwrap()["video"],
        json!(["vp8"])
    );
    assert_eq!(
        f.store
            .session_presence(&f.keys[0], &f.cid, "parallel-session")
            .unwrap()
            .into_iter()
            .find(|p| p.participant_id == f.pids[1])
            .unwrap()
            .role,
        "participant"
    );
    assert_eq!(
        f.store
            .membership_snapshot(&f.keys[0], &f.cid)
            .unwrap()
            .participants
            .into_iter()
            .find(|p| p.participant_id == f.pids[1])
            .unwrap()
            .role,
        original_role
    );
    f.apply(
        0,
        f.request(
            "end-main-only",
            Some(4),
            Action::End {
                reason_code: 0,
                reason: "main ended".into(),
            },
        ),
    );
    let parallel = f
        .store
        .session_view(&f.keys[1], &f.cid, "parallel-session")
        .unwrap();
    assert_eq!(parallel.state, "accepted");
    assert_eq!(parallel.media, ["audio"]);
    assert!(!parallel.is_main);
    let mut replacement = f.invite();
    replacement.operation_id = "new-main".into();
    replacement.session_id = "new-main-session".into();
    let created = result(f.apply(0, replacement));
    assert!(created.session.is_main);
    assert!(
        !f.store
            .session_view(&f.keys[0], &f.cid, "main-session")
            .unwrap()
            .is_main
    );
}

#[test]
fn mixed_session_can_accept_explicit_screen_without_claiming_audio_or_camera_support() {
    let f = Fixture::new();
    let mut invite = f.invite();
    let Action::Invite {
        medium,
        capabilities,
        ..
    } = &mut invite.action
    else {
        panic!()
    };
    *medium = "mixed".into();
    *capabilities = json!({"screen":["vp8"]});
    f.apply(0, invite);
    let accepted = result(f.apply(
        1,
        f.request(
            "screen-only-accept",
            Some(0),
            Action::Accept {
                capabilities: json!({"screen":["vp8"]}),
            },
        ),
    ));
    assert_eq!(accepted.session.state, "accepted");
    assert_eq!(
        accepted.session.media,
        vec!["audio", "data", "screen", "video"]
    );
    assert_eq!(
        accepted.session.capabilities_offer,
        Some(json!({"screen":["vp8"]}))
    );
}

#[test]
fn canonical_session_context_retains_observed_outcomes_and_source_attribution() {
    let f = Fixture::new();
    let invited = result(f.apply(0, f.invite())).session;
    let mut observed = vec![invited.clone()];
    for actor in 1..4 {
        observed.push(result(f.accept(actor, (actor - 1) as u64)).session);
    }
    let ended = result(f.apply(
        0,
        f.request(
            "end-context-call",
            Some(3),
            Action::End {
                reason_code: 200,
                reason: "completed conversation".into(),
            },
        ),
    ))
    .session;
    let Outcome::ContextView(view) = f
        .store
        .execute(
            &f.keys[0],
            &Operation::ContextView {
                conversation_id: f.cid.clone(),
                limit: 100,
            },
        )
        .unwrap()
    else {
        panic!("context view")
    };
    let outcomes: Vec<_> = view
        .items
        .iter()
        .filter(|v| v.kind == "session_control")
        .collect();
    assert_eq!(outcomes.len(), 5);
    assert!(outcomes.iter().all(|v| v.source_id == "main-session"
        && v.actor_id == f.ids[0]
        && v.sequence <= view.watermark));
    let snapshots: Vec<SessionView> = outcomes
        .iter()
        .map(|v| serde_json::from_str(&v.body).unwrap())
        .collect();
    assert_eq!(snapshots[0], invited);
    assert_eq!(snapshots.last().unwrap(), &ended);
    observed.push(ended.clone());
    assert_eq!(
        snapshots, observed,
        "later state must not rewrite earlier outcomes"
    );
    assert_eq!(snapshots[0].state, "invited");
    assert_eq!(snapshots.last().unwrap().state, "ended");
    assert_eq!(view.omitted, 0);
    let Outcome::ContextView(tail) = f
        .store
        .execute(
            &f.keys[0],
            &Operation::ContextView {
                conversation_id: f.cid.clone(),
                limit: 2,
            },
        )
        .unwrap()
    else {
        panic!("context tail")
    };
    assert_eq!(tail.items.len(), 2);
    assert_eq!(tail.omitted, 3);
    assert_eq!(tail.watermark, view.watermark);
    let path = f.dir.path().join("state.sqlite3");
    drop((f.host, f.store));
    let reopened = Arc::new(Store::open(&path, Limits::default()).unwrap());
    let _host = session_host::SessionHost::start(&reopened);
    let Outcome::ContextView(after_restart) = reopened
        .execute(
            &f.keys[0],
            &Operation::ContextView {
                conversation_id: f.cid.clone(),
                limit: 100,
            },
        )
        .unwrap()
    else {
        panic!("context after restart")
    };
    assert_eq!(
        after_restart, view,
        "restart must retain attributed prior outcomes"
    );
}

#[test]
fn ordinary_session_context_keeps_invite_accept_history_and_admits_its_exact_delivery() {
    let f = Fixture::new();
    let Outcome::Session(invited) = f
        .store
        .execute(
            &f.keys[0],
            &Operation::SessionInvite {
                request_id: "context-invite-history".into(),
                conversation_id: f.cid.clone(),
                participant_id: f.ids[1].clone(),
                media: vec!["audio".into()],
            },
        )
        .unwrap()
    else {
        panic!("invited Session")
    };
    let Outcome::Session(accepted) = f
        .store
        .execute(
            &f.keys[1],
            &Operation::SessionAccept {
                request_id: "context-accept-history".into(),
                conversation_id: f.cid.clone(),
                session_id: invited.id.clone(),
            },
        )
        .unwrap()
    else {
        panic!("accepted Session")
    };
    let view = f
        .store
        .context_for_session(&f.keys[0], &invited.id)
        .unwrap();
    let snapshots: Vec<(String, Vec<String>, String)> = view
        .items
        .iter()
        .filter(|item| item.source_id == invited.id)
        .map(|item| {
            let session: connect_protocol::session_control::SessionView =
                serde_json::from_str(&item.body).unwrap();
            (session.id, session.media, session.state)
        })
        .collect();
    assert_eq!(
        snapshots,
        [&invited, &accepted].map(|s| (s.id.clone(), s.media.clone(), s.state.clone()))
    );
    let deliver = |view: &connect_protocol::ContextView| {
        f.store
            .begin_context_delivery(&f.keys[0], &invited.id, "vapi", view)
    };
    assert!(deliver(&view).is_ok());
    let mut forged = view.clone();
    forged.items[0].body = forged.items[1].body.clone();
    assert_eq!(deliver(&forged).unwrap_err().code, "forbidden");
}

#[test]
fn terminal_record_intent_preserves_each_explicit_numeric_reason_code() {
    for (kind, code) in [("cancel", 487), ("reject", 486), ("end", 200)] {
        let f = Fixture::new();
        let mut invite = f.invite();
        if let Action::Invite { participants, .. } = &mut invite.action {
            *participants = vec![f.pids[1].clone()];
        }
        f.apply(0, invite);
        let (actor, action) = match kind {
            "cancel" => (
                0,
                Action::Cancel {
                    reason_code: code,
                    reason: "original numeric reason".into(),
                },
            ),
            "reject" => (
                1,
                Action::Reject {
                    reason_code: code,
                    reason: "original numeric reason".into(),
                },
            ),
            _ => {
                f.accept(1, 0);
                (
                    0,
                    Action::End {
                        reason_code: code,
                        reason: "original numeric reason".into(),
                    },
                )
            }
        };
        let revision = f
            .store
            .session_view(&f.keys[0], &f.cid, "main-session")
            .unwrap()
            .topology_revision;
        f.apply(actor, f.request("terminal", Some(revision), action));
        let pending = f.store.pending_record_intents(32).unwrap();
        assert_eq!(pending.len(), 1, "{kind}");
        let mut value = None;
        f.store
            .finalize_record_intent(&pending[0], |intent| {
                value = intent.snapshot["reason_code"].as_u64();
                Err(connect_protocol::Error::forbidden())
            })
            .unwrap_err();
        assert_eq!(value, Some(code), "{kind}");
    }
}

#[test]
fn identity_invitation_resolves_current_participants_without_rewriting_original_intent() {
    let f = Fixture::new();
    let mut request = f.invite();
    if let Action::Invite { participants, .. } = &mut request.action {
        *participants = vec![f.ids[1].clone(), f.pids[2].clone()];
    }
    let first = f.apply(0, request.clone());
    assert_eq!(f.apply(0, request.clone()), first);
    let presence = f
        .store
        .session_presence(&f.keys[0], &f.cid, "main-session")
        .unwrap();
    let targets = presence
        .iter()
        .filter(|p| p.state == "invited")
        .map(|p| p.participant_id.clone())
        .collect::<std::collections::BTreeSet<_>>();
    assert_eq!(
        targets,
        std::collections::BTreeSet::from([f.pids[1].clone(), f.pids[2].clone()])
    );
    let mut alias = request.clone();
    if let Action::Invite { participants, .. } = &mut alias.action {
        participants[0] = f.pids[1].clone();
    }
    assert_eq!(
        f.store
            .execute(&f.keys[0], &Operation::SessionControl { request: alias })
            .unwrap_err()
            .code,
        "conflict"
    );
    assert_eq!(result(f.accept(1, 0)).session.state, "accepted");
    assert_eq!(f.apply(0, request), first);
}
#[test]
fn identity_invitation_cannot_join_unadmitted_members_or_bypass_recipient_ceilings() {
    let f = Fixture::new();
    let outside = f.store.create_identity("not-admitted").unwrap().id;
    let limited = f
        .store
        .issue(
            &f.ids[0],
            Scope::collaboration(vec![f.ids[0].clone()]),
            now() + 300,
        )
        .unwrap();
    for (token, target) in [(&f.keys[0], outside), (&limited.id, f.ids[1].clone())] {
        let mut request = f.invite();
        if let Action::Invite { participants, .. } = &mut request.action {
            *participants = vec![target];
        }
        let before = Store::inspect_snapshot(f.store.path()).unwrap();
        assert_eq!(
            f.store
                .execute(token, &Operation::SessionControl { request })
                .unwrap_err()
                .code,
            "forbidden"
        );
        assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
    }
}
#[test]
fn invitation_aliases_cannot_duplicate_a_participant_or_assert_the_caller() {
    let f = Fixture::new();
    for (targets, code) in [
        (vec![f.ids[1].clone(), f.pids[1].clone()], "invalid-request"),
        (vec![f.ids[0].clone()], "forbidden"),
    ] {
        let mut request = f.invite();
        if let Action::Invite { participants, .. } = &mut request.action {
            *participants = targets;
        }
        let before = Store::inspect_snapshot(f.store.path()).unwrap();
        assert_eq!(
            f.store
                .execute(&f.keys[0], &Operation::SessionControl { request })
                .unwrap_err()
                .code,
            code
        );
        assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
    }
}

/// Every target is authorized before a repeated name is looked at, so the
/// answer never tells the issuer that only the repeat was wrong.
#[test]
fn a_repeated_invitee_beside_a_target_out_of_reach_is_forbidden() {
    let f = Fixture::new();
    // Names are checked in sorted order, identities before participants. The
    // target out of reach has the later participant ID, so it is checked last.
    let (near, far) = if f.pids[1] < f.pids[2] {
        (1, 2)
    } else {
        (2, 1)
    };
    let limited = f
        .store
        .issue(
            &f.ids[0],
            Scope::collaboration(vec![f.ids[0].clone(), f.ids[near].clone()]),
            now() + 300,
        )
        .unwrap()
        .id;
    let (one, alias, out) = (&f.ids[near], &f.pids[near], &f.pids[far]);
    for (targets, code) in [
        (vec![one, alias], "invalid-request"),
        (vec![one, alias, out], "forbidden"),
        (vec![one, out, alias], "forbidden"),
        (vec![out, one, alias], "forbidden"),
    ] {
        let mut request = f.invite();
        if let Action::Invite { participants, .. } = &mut request.action {
            *participants = targets.into_iter().cloned().collect();
        }
        let before = Store::inspect_snapshot(f.store.path()).unwrap();
        assert_eq!(
            f.store
                .execute(&limited, &Operation::SessionControl { request })
                .unwrap_err()
                .code,
            code
        );
        assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
    }
}

#[test]
fn identity_invitation_uses_only_current_membership_epoch_after_readmission() {
    use connect_protocol::membership::{MembershipAction, MembershipRequest};
    let f = Fixture::new();
    let snapshot = f.store.membership_snapshot(&f.keys[0], &f.cid).unwrap();
    let original = snapshot
        .participants
        .iter()
        .find(|p| p.identity_id == f.ids[1])
        .unwrap()
        .clone();
    f.store
        .execute_membership(
            &f.keys[0],
            MembershipRequest {
                operation_id: "remove-invite-target".into(),
                conversation_id: f.cid.clone(),
                expected_revision: snapshot.revision,
                change: MembershipAction::Remove {
                    participant_id: f.pids[1].clone(),
                    reason: Some("removed before invitation".into()),
                },
            },
        )
        .unwrap();
    for target in [&f.ids[1], &f.pids[1]] {
        let mut request = f.invite();
        if let Action::Invite { participants, .. } = &mut request.action {
            *participants = vec![target.clone()];
        }
        let before = Store::inspect_snapshot(f.store.path()).unwrap();
        assert_eq!(
            f.store
                .execute(&f.keys[0], &Operation::SessionControl { request })
                .unwrap_err()
                .code,
            "forbidden"
        );
        assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
    }
    let snapshot = f.store.membership_snapshot(&f.keys[0], &f.cid).unwrap();
    f.store
        .execute_membership(
            &f.keys[0],
            MembershipRequest {
                operation_id: "readmit-invite-target".into(),
                conversation_id: f.cid.clone(),
                expected_revision: snapshot.revision,
                change: MembershipAction::Add {
                    identity_id: f.ids[1].clone(),
                    kind: IdentityKind::Ai,
                    role: "participant".into(),
                },
            },
        )
        .unwrap();
    let mut request = f.invite();
    if let Action::Invite { participants, .. } = &mut request.action {
        *participants = vec![f.ids[1].clone()];
    }
    f.apply(0, request);
    let presence = f
        .store
        .session_presence(&f.keys[0], &f.cid, "main-session")
        .unwrap();
    let target = presence
        .iter()
        .find(|p| p.participant_id == original.participant_id)
        .unwrap();
    assert_eq!(target.state, "invited");
    assert_eq!(target.membership_epoch, original.membership_epoch + 1);
}

#[test]
fn terminal_session_journal_keeps_original_metadata_for_each_authorized_recipient() {
    let f = Fixture::new();
    f.apply(0, f.invite());
    f.accept(1, 0);
    let cursors = f
        .keys
        .iter()
        .map(|key| {
            f.store
                .conversation_snapshot(key, &f.cid, SnapshotQuery::default())
                .unwrap()
                .cursor
        })
        .collect::<Vec<_>>();
    let closed = result(f.apply(
        0,
        f.request(
            "end-original-terminal",
            Some(1),
            Action::End {
                reason_code: 488,
                reason: "session-finished".into(),
            },
        ),
    ));
    let mut facts = Vec::new();
    for (key, cursor) in f.keys.iter().zip(&cursors) {
        let page = f
            .store
            .conversation_events(
                key,
                &f.cid,
                EventQuery {
                    after: Some(cursor.clone()),
                    ..Default::default()
                },
            )
            .unwrap();
        let values = page
            .events
            .iter()
            .filter_map(|e| {
                if let JournalData::SessionEnded(fact) = &e.data {
                    assert!(fact.ended_at <= e.observed_at);
                    Some(fact.clone())
                } else {
                    None
                }
            })
            .collect::<Vec<_>>();
        assert_eq!(values.len(), 1);
        let fact = values[0].clone();
        assert_eq!(fact.session, closed.session);
        assert_eq!(fact.by_participant.as_deref(), Some(f.pids[0].as_str()));
        assert_eq!(fact.by_membership_epoch, Some(1));
        assert_eq!(fact.reason_code, 488);
        assert_eq!(fact.reason, "session-finished");
        facts.push(fact);
    }
    assert!(facts.windows(2).all(|p| p[0] == p[1]));
    // What happens in the Conversation afterwards does not rewrite it.
    let mut next = f.invite();
    next.operation_id = "invite-after-the-end".into();
    next.session_id = "later-session".into();
    f.apply(0, next);
    let page = f
        .store
        .conversation_events(
            &f.keys[0],
            &f.cid,
            EventQuery {
                after: Some(cursors[0].clone()),
                ..Default::default()
            },
        )
        .unwrap();
    assert!(page
        .events
        .iter()
        .any(|e| matches!(&e.data,JournalData::SessionEnded(fact)if fact==&facts[0])));
    let reread = || {
        f.store.conversation_events(
            &f.keys[1],
            &f.cid,
            EventQuery {
                after: Some(cursors[1].clone()),
                ..Default::default()
            },
        )
    };
    // A login that still lives, but may no longer read the Conversation,
    // does not get the end it was sent. A withdrawn one gets nothing either.
    f.allow_only(1, &f.keys[1], &["session_get".into()]);
    assert!(f.store.revalidate(&f.keys[1]).is_ok());
    assert_eq!(reread().unwrap_err().code, "forbidden");
    f.store
        .revoke(&f.store.revalidate(&f.admin).unwrap(), &f.keys[1])
        .unwrap();
    assert_eq!(reread().unwrap_err().code, "unauthorized");
}

#[test]
fn current_session_participant_can_end_with_only_named_permission_and_replay_requires_current_rights(
) {
    let f = Fixture::new();
    let start = f.cursor();
    f.apply(0, f.invite());
    f.accept(1, 0);
    let end = f.request(
        "participant-end",
        Some(1),
        Action::End {
            reason_code: 200,
            reason: "normal-clearing".into(),
        },
    );
    let issue = |operations: Vec<String>, recipients: Vec<String>| {
        f.store
            .issue(
                &f.ids[1],
                Scope {
                    operations,
                    recipients,
                },
                now() + 3600,
            )
            .unwrap()
            .id
    };
    let missing = issue(vec!["session_get".into()], vec!["*".into()]);
    assert_eq!(
        f.store
            .execute(
                &missing,
                &Operation::SessionControl {
                    request: end.clone()
                }
            )
            .unwrap_err()
            .code,
        "forbidden"
    );
    let narrow = issue(vec!["session.end".into()], vec![f.ids[1].clone()]);
    assert_eq!(
        f.store
            .execute(
                &narrow,
                &Operation::SessionControl {
                    request: end.clone()
                }
            )
            .unwrap_err()
            .code,
        "forbidden"
    );
    let key = issue(vec!["session.end".into()], vec!["*".into()]);
    let mut spoofed = end.clone();
    spoofed.by_participant = Some(f.pids[0].clone());
    assert_eq!(
        f.store
            .execute(&key, &Operation::SessionControl { request: spoofed })
            .unwrap_err()
            .code,
        "forbidden"
    );
    let original = f
        .store
        .execute(
            &key,
            &Operation::SessionControl {
                request: end.clone(),
            },
        )
        .unwrap();
    assert_eq!(result(original.clone()).session.state, "ended");
    assert_eq!(
        f.store
            .execute(
                &key,
                &Operation::SessionControl {
                    request: end.clone()
                }
            )
            .unwrap(),
        original
    );
    assert_eq!(f.ended(&start).len(), 1);
    // The repeat asks for today's rights. A login that lives on without the
    // right to end is refused, and so is a withdrawn one.
    let repeat = || {
        f.store
            .execute(
                &key,
                &Operation::SessionControl {
                    request: end.clone(),
                },
            )
            .unwrap_err()
            .code
    };
    f.allow_only(1, &key, &["session_get".into()]);
    assert!(f.store.revalidate(&key).is_ok());
    assert_eq!(repeat(), "forbidden");
    f.store
        .revoke(&f.store.revalidate(&f.admin).unwrap(), &key)
        .unwrap();
    assert_eq!(repeat(), "unauthorized");
}

#[test]
fn invitation_or_departed_session_presence_does_not_grant_whole_session_end() {
    let f = Fixture::new();
    let mut invite = f.invite();
    if let Action::Invite { participants, .. } = &mut invite.action {
        *participants = vec![f.pids[1].clone()];
    }
    f.apply(0, invite);
    let end = f.request(
        "presence-required-end",
        Some(0),
        Action::End {
            reason_code: 200,
            reason: "normal-clearing".into(),
        },
    );
    for actor in [1, 2, 3] {
        assert_eq!(
            f.store
                .execute(
                    &f.keys[actor],
                    &Operation::SessionControl {
                        request: end.clone()
                    }
                )
                .unwrap_err()
                .code,
            "forbidden"
        );
    }
    f.accept(1, 0);
    f.apply(
        1,
        f.request(
            "leave-before-end",
            Some(1),
            Action::Leave {
                participant_id: f.pids[1].clone(),
            },
        ),
    );
    let mut end = end;
    end.expected_revision = Some(2);
    assert_eq!(
        f.store
            .execute(&f.keys[1], &Operation::SessionControl { request: end })
            .unwrap_err()
            .code,
        "forbidden"
    );
    assert_eq!(
        f.store
            .session_view(&f.keys[0], &f.cid, "main-session")
            .unwrap()
            .state,
        "accepted"
    );
}

#[test]
fn cancellation_requires_unaccepted_session_and_preserves_pending_invitees_after_acceptance() {
    let f = Fixture::new();
    let invited = result(f.apply(0, f.invite()));
    let cancel = f.request(
        "cancel-before-accept",
        None,
        Action::Cancel {
            reason_code: 487,
            reason: "request-cancelled".into(),
        },
    );
    let cancelled = f.apply(0, cancel.clone());
    let Outcome::SessionDecision(decision) = &cancelled else {
        panic!("cancellation receipt")
    };
    assert_eq!(decision.state, "cancelled");
    assert_eq!(f.apply(0, cancel), cancelled);
    assert_eq!(decision.revision, invited.session.topology_revision + 1);
    assert_eq!(
        f.store
            .execute(
                &f.keys[1],
                &Operation::SessionControl {
                    request: f.request(
                        "late-accept",
                        Some(1),
                        Action::Accept {
                            capabilities: json!({"audio":["opus"]})
                        }
                    ),
                }
            )
            .unwrap_err()
            .code,
        "conflict"
    );

    let f = Fixture::new();
    f.apply(0, f.invite());
    let accepted = result(f.accept(1, 0));
    let presence = f
        .store
        .session_presence(&f.keys[0], &f.cid, "main-session")
        .unwrap();
    assert!(presence
        .iter()
        .any(|p| p.participant_id == f.pids[2] && p.state == "invited"));
    let cancel = f.request(
        "cancel-after-accept",
        Some(accepted.session.topology_revision),
        Action::Cancel {
            reason_code: 487,
            reason: "request-cancelled".into(),
        },
    );
    assert_eq!(
        f.store
            .execute(&f.keys[0], &Operation::SessionControl { request: cancel })
            .unwrap_err()
            .code,
        "conflict"
    );
    assert_eq!(
        f.store
            .session_view(&f.keys[0], &f.cid, "main-session")
            .unwrap(),
        accepted.session
    );
    assert_eq!(
        f.store
            .session_presence(&f.keys[0], &f.cid, "main-session")
            .unwrap(),
        presence
    );
    let ended = result(f.apply(
        0,
        f.request(
            "end-after-accept",
            Some(accepted.session.topology_revision),
            Action::End {
                reason_code: 200,
                reason: "normal-clear".into(),
            },
        ),
    ));
    assert_eq!(ended.session.state, "ended");
}

#[test]
fn canonical_session_context_delivery_validates_the_exact_historical_journal_body() {
    let f = Fixture::new();
    // A context is delivered to the one other person of a call.
    let mut invite = f.invite();
    if let Action::Invite { participants, .. } = &mut invite.action {
        *participants = vec![f.pids[1].clone()];
    }
    f.apply(0, invite);
    f.accept(1, 0);
    let Outcome::ContextView(view) = f
        .store
        .execute(
            &f.keys[0],
            &Operation::ContextView {
                conversation_id: f.cid.clone(),
                limit: 100,
            },
        )
        .unwrap()
    else {
        panic!("context view")
    };
    assert_eq!(view.items.len(), 2);
    let deliver = |view: &connect_protocol::ContextView| {
        f.store
            .begin_context_delivery(&f.keys[0], "main-session", "vapi", view)
    };
    let mut forged = view.clone();
    let old: serde_json::Value = serde_json::from_str(&forged.items[0].body).unwrap();
    assert_eq!(old["state"], "invited");
    forged.items[0].body = forged.items[1].body.clone();
    assert_eq!(deliver(&forged).unwrap_err().code, "forbidden");
    let mut wrong_source = view.clone();
    wrong_source.items[0].source_id = "unrelated-session".into();
    assert!(deliver(&wrong_source).is_err());
    let mut relabeled = view.clone();
    relabeled.items[0].kind = "session_ready".into();
    relabeled.items[0].body = {
        let Outcome::Session(session) = f
            .store
            .execute(
                &f.keys[0],
                &Operation::SessionGet {
                    conversation_id: f.cid.clone(),
                    session_id: "main-session".into(),
                },
            )
            .unwrap()
        else {
            panic!("session")
        };
        serde_json::to_string(&session).unwrap()
    };
    assert_eq!(deliver(&relabeled).unwrap_err().code, "forbidden");
    let receipt = deliver(&view).unwrap();
    // The delivery is recorded for the person who made it.
    let Outcome::ContextDeliveries(page) = f
        .store
        .execute(
            &f.keys[0],
            &Operation::ContextDeliveries {
                conversation_id: f.cid.clone(),
                before: None,
                limit: 10,
            },
        )
        .unwrap()
    else {
        panic!("deliveries")
    };
    let [saved] = &page.deliveries[..] else {
        panic!("one delivery")
    };
    assert_eq!(
        (
            &saved.id,
            saved.session_id.as_deref(),
            &*saved.provider,
            saved.watermark
        ),
        (&receipt, Some("main-session"), "vapi", view.watermark)
    );
}

/// The person who reads the context and the one it is meant for must both be
/// allowed to see an item, and a hidden one is not counted either.
#[test]
fn canonical_session_context_filters_both_principals_before_limits_and_omissions() {
    let f = Fixture::new();
    let only = |who: usize, operation: &str, session: &str| {
        let mut request = f.invite();
        request.operation_id = operation.into();
        request.session_id = session.into();
        request.action = Action::Invite {
            participants: vec![f.pids[who].clone()],
            medium: "voice".into(),
            intent: "private consultation".into(),
            capabilities: json!({"audio":["opus"]}),
        };
        f.apply(0, request);
    };
    only(1, "invite", "main-session");
    only(3, "private-context-session", "owner-human-only");
    let seen = |key: &str, limit| {
        let Outcome::ContextView(view) = f
            .store
            .execute(
                key,
                &Operation::ContextView {
                    conversation_id: f.cid.clone(),
                    limit,
                },
            )
            .unwrap()
        else {
            panic!("context view")
        };
        let ids = view.items.into_iter().map(|i| i.source_id);
        (ids.collect::<Vec<_>>(), view.omitted)
    };
    // The owner of the room sees both calls and learns what a limit leaves out.
    assert_eq!(
        seen(&f.keys[0], 100),
        (vec!["main-session".into(), "owner-human-only".into()], 0)
    );
    assert_eq!(seen(&f.keys[0], 1), (vec!["owner-human-only".into()], 1));
    // The later private call neither fills the limit nor shows in the count.
    assert_eq!(seen(&f.keys[1], 1), (vec!["main-session".into()], 0));
    f.accept(1, 0);
    let shared = f
        .store
        .context_for_session(&f.keys[0], "main-session")
        .unwrap();
    assert_eq!(shared.items.len(), 2, "the invitation and the acceptance");
    assert!(shared.items.iter().all(|i| i.source_id == "main-session"));
    assert_eq!(shared.omitted, 0);
    let narrow = f
        .store
        .issue(
            &f.ids[1],
            Scope::collaboration(vec![f.ids[1].clone()]),
            now() + 3600,
        )
        .unwrap();
    assert_eq!(seen(&narrow.id, 1), (vec![], 0));
    // What the owner hands to an assistant is also limited by the login of
    // the assistant's own route. With the narrow one nothing is left, and
    // nothing is counted, although the owner may see both calls.
    f.store
        .configure_route(
            &f.admin,
            &connect_store::Route {
                id: "assistant".into(),
                identity_id: f.ids[1].clone(),
                credential_id: narrow.id,
                conversation_id: f.cid.clone(),
                connector: "vapi".into(),
                target: uuid::Uuid::new_v4().to_string(),
                source: None,
                enabled: true,
                incoming_to: connect_protocol::messages::MessageAudience::All(
                    connect_protocol::messages::AllAudience::All,
                ),
            },
        )
        .unwrap();
    let handed = f
        .store
        .context_for_session(&f.keys[0], "main-session")
        .unwrap();
    assert!(handed.items.is_empty());
    assert_eq!(handed.omitted, 0);
}

#[test]
fn fresh_end_after_activation_distinguishes_authorized_conflict_from_denial() {
    let f = Fixture::new();
    f.apply(0, f.invite());
    f.accept(1, 0);
    let mut command = f.request(
        "original",
        Some(1),
        Action::End {
            reason_code: 200,
            reason: "finished".into(),
        },
    );
    f.apply(1, command.clone());
    command.operation_id = "second-end".into();
    command.expected_revision = Some(2);
    let refused = |actor: usize, request: &Request| {
        f.store
            .execute(
                &f.keys[actor],
                &Operation::SessionControl {
                    request: request.clone(),
                },
            )
            .expect_err("cannot reopen an ended Session")
            .code
    };
    assert_eq!(refused(1, &command), "forbidden");
    assert_eq!(refused(0, &command), "conflict");
    command.by_participant = Some(f.pids[1].clone());
    assert_eq!(refused(0, &command), "forbidden");
    command.by_participant = None;
    command.session_id = "unknown-session".into();
    assert_eq!(refused(0, &command), "forbidden");
}

/// A refused end leaves the call as it is. A failed save is shown by
/// `refused_signal_rolls_back_end_acceptance_and_allows_the_same_id`.
#[test]
fn a_stale_end_never_consumes_the_live_roster() {
    let f = Fixture::new();
    f.apply(0, f.invite());
    f.accept(1, 0);
    let key = f
        .store
        .issue(
            &f.ids[1],
            Scope {
                operations: vec!["session.end".into()],
                recipients: vec!["*".into()],
            },
            now() + 3600,
        )
        .unwrap()
        .id;
    let end = |id: &str, revision, reason: &str| {
        f.request(
            id,
            Some(revision),
            Action::End {
                reason_code: 200,
                reason: reason.into(),
            },
        )
    };
    let apply = |request| {
        f.store
            .execute(&key, &Operation::SessionControl { request })
    };
    let view = || {
        f.store
            .session_view(&f.keys[0], &f.cid, "main-session")
            .unwrap()
    };
    let before = view();
    assert_eq!(
        apply(end("stale-end", 0, "cleared")).unwrap_err().code,
        "conflict"
    );
    assert_eq!(view(), before);
    let original = apply(end("end", 1, "cleared")).unwrap();
    assert_eq!(result(original.clone()).session.state, "ended");
    assert_eq!(apply(end("end", 1, "cleared")).unwrap(), original);
    assert_eq!(
        apply(end("end", 1, "changed")).unwrap_err().code,
        "conflict"
    );
}

/// An accept as an assistant's own work would watch it.
fn accept_join(f: &Fixture, id: &str, revision: u64) -> Request {
    f.request(
        id,
        Some(revision),
        Action::Accept {
            capabilities: json!({"audio":["opus"]}),
        },
    )
}
fn departed(join: &connect_store::AssistantJoin) -> connect_protocol::Result<()> {
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap()
        .block_on(async {
            tokio::time::timeout(std::time::Duration::from_secs(5), join.departed())
                .await
                .unwrap()
        })
}

#[test]
fn assistant_join_is_single_use_and_old_appearances_cannot_claim_a_rejoin() {
    use connect_protocol::membership::{MembershipAction, MembershipRequest};
    let f = Fixture::new();
    f.apply(0, f.invite());
    let actor = f.store.revalidate(&f.keys[1]).unwrap();
    let first = accept_join(&f, "first", 0);
    let observe = |request| f.store.assistant_join(&actor, request).unwrap();
    assert!(observe(&first).is_none());
    let original = f.apply(1, first.clone());
    let join = observe(&first).unwrap();
    assert!(join.claim());
    assert_eq!(original, f.apply(1, first.clone()));
    assert!(!observe(&first).unwrap().claim());
    let mut wrong = first.clone();
    wrong.by_participant = Some(f.pids[2].clone());
    assert!(observe(&wrong).is_none());
    f.accept(2, 1);
    assert!(Arc::ptr_eq(&join, &observe(&first).unwrap()));
    let leave = |revision| {
        f.request(
            "leave",
            Some(revision),
            Action::Leave {
                participant_id: f.pids[1].clone(),
            },
        )
    };
    let invalid = f
        .store
        .execute(&f.keys[1], &Operation::SessionControl { request: leave(1) });
    assert_eq!(invalid.unwrap_err().code, "conflict");
    assert!(Arc::ptr_eq(&join, &observe(&first).unwrap()));
    let mut leave = leave(2);
    leave.operation_id = "leave-current".into();
    f.apply(1, leave);
    assert!(observe(&first).is_none());
    let mut next = f.request("again", Some(3), f.invite().action);
    if let Action::Invite { participants, .. } = &mut next.action {
        *participants = vec![f.pids[1].clone()];
    }
    f.apply(0, next);
    let second = accept_join(&f, "second", 4);
    f.apply(1, second.clone());
    // First poll after the rejoin must still see the exact earlier leave.
    departed(&join).unwrap();
    assert!(observe(&first).is_none());
    let active = observe(&second).unwrap();
    assert_eq!(join.epoch(), active.epoch());
    assert_ne!(join.job_id(), active.job_id());
    assert!(active.claim() && !join.claim());

    // An administrative removal with the credential still valid is a loss
    // of membership, not a clean Session leave.
    let rev = f
        .store
        .membership_snapshot(&f.keys[0], &f.cid)
        .unwrap()
        .revision;
    f.store
        .execute_membership(
            &f.keys[0],
            MembershipRequest {
                operation_id: "remove".into(),
                conversation_id: f.cid.clone(),
                expected_revision: rev,
                change: MembershipAction::Remove {
                    participant_id: f.pids[1].clone(),
                    reason: None,
                },
            },
        )
        .unwrap();
    assert_eq!(departed(&active).unwrap_err().code, "forbidden");
    assert!(f.store.revalidate(&f.keys[1]).is_ok());
    assert!(observe(&second).is_none());
}

#[test]
fn assistant_join_is_never_reconstructed_from_a_historical_accept() {
    let mut f = Fixture::new();
    f.apply(0, f.invite());
    let request = accept_join(&f, "accepted", 0);
    f.apply(1, request.clone());
    {
        let actor = f.store.revalidate(&f.keys[1]).unwrap();
        assert!(f.store.assistant_join(&actor, &request).unwrap().is_some());
    }
    f.restart();
    let actor = f.store.revalidate(&f.keys[1]).unwrap();
    assert!(f.store.assistant_join(&actor, &request).unwrap().is_none());
    // Absence of a job or a cold directory alone cannot displace a live
    // admission. Reentry requires a journaled departure of that appearance.
    let mut next = f.request("again", Some(1), f.invite().action);
    if let Action::Invite { participants, .. } = &mut next.action {
        *participants = vec![f.pids[1].clone()];
    }
    assert_eq!(
        f.store
            .execute(&f.keys[0], &Operation::SessionControl { request: next })
            .unwrap_err()
            .code,
        "conflict"
    );
}

/// Everybody in the room reads a membership change and a Session command once
/// and in the same order. Only the person who gave a command reads its name.
#[test]
fn journal_fanout_keeps_recipient_order_correlation_and_atomicity() {
    use connect_protocol::membership::{MembershipAction, MembershipRequest};
    let f = Fixture::new();
    let cursors: Vec<_> = f
        .keys
        .iter()
        .map(|key| {
            f.store
                .conversation_snapshot(key, &f.cid, SnapshotQuery::default())
                .unwrap()
                .cursor
        })
        .collect();
    let remove = MembershipRequest {
        operation_id: "fanout-remove".into(),
        conversation_id: f.cid.clone(),
        expected_revision: 0,
        change: MembershipAction::Remove {
            participant_id: f.pids[3].clone(),
            reason: None,
        },
    };
    let unread = |step: &str| {
        for (actor, cursor) in cursors.iter().enumerate() {
            let page = f.store.conversation_events(
                &f.keys[actor],
                &f.cid,
                EventQuery {
                    after: Some(cursor.clone()),
                    ..Default::default()
                },
            );
            assert!(page.unwrap().events.is_empty(), "{step}: person {actor}");
        }
    };
    // The save fails at the second reader. Then the first reads nothing
    // either, and the same command works once saving works again.
    let failed = f.second_notice_fails(|| f.store.execute_membership(&f.keys[0], remove.clone()));
    assert_eq!(failed.unwrap_err().code, "storage-unavailable");
    unread("removal");
    let outcome = f
        .store
        .execute_membership(&f.keys[0], remove.clone())
        .unwrap();
    assert_eq!(
        f.store.execute_membership(&f.keys[0], remove).unwrap(),
        outcome
    );
    let mut invite = f.invite();
    let Action::Invite { participants, .. } = &mut invite.action else {
        unreachable!()
    };
    participants.retain(|p| p != &f.pids[3]);
    let read = |actor: usize| {
        f.store
            .conversation_events(
                &f.keys[actor],
                &f.cid,
                EventQuery {
                    after: Some(cursors[actor].clone()),
                    ..Default::default()
                },
            )
            .unwrap()
            .events
            .len()
    };
    let failed = f.second_notice_fails(|| {
        f.store.execute(
            &f.keys[0],
            &Operation::SessionControl {
                request: invite.clone(),
            },
        )
    });
    assert_eq!(failed.unwrap_err().code, "unavailable");
    for actor in 0..3 {
        assert_eq!(read(actor), 1, "person {actor} reads only the removal");
    }
    let outcome = f.apply(0, invite.clone());
    assert_eq!(f.apply(0, invite), outcome);

    let mut seen = std::collections::BTreeSet::new();
    for actor in 0..3 {
        let events = f
            .store
            .conversation_events(
                &f.keys[actor],
                &f.cid,
                EventQuery {
                    after: Some(cursors[actor].clone()),
                    ..Default::default()
                },
            )
            .unwrap()
            .events;
        let facts: Vec<_> = events
            .iter()
            .map(|e| {
                (
                    e.kind.as_str(),
                    e.operation_id.as_deref(),
                    e.source.correlation_id.as_str(),
                )
            })
            .collect();
        let own = |name| (actor == 0).then_some(name);
        assert_eq!(
            facts,
            [
                (
                    "conversation_participant_removed",
                    own("fanout-remove"),
                    f.cid.as_str()
                ),
                ("session_control", own("invite"), "main-session"),
            ],
            "person {actor}"
        );
        for event in events {
            assert!(seen.insert(event.event_id), "one event for each reader");
        }
    }
    assert!(f
        .store
        .conversation_events(
            &f.keys[3],
            &f.cid,
            EventQuery {
                after: Some(cursors[3].clone()),
                ..Default::default()
            },
        )
        .is_err());
}
