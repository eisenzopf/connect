#![allow(clippy::unwrap_used)]
use super::*;
use crate::changed_rows::Changed as _;
use connect_protocol::Limits;
use serde_json::json;
struct Fixture {
    _dir: tempfile::TempDir,
    store: Store,
    room: crate::records::fixture::Room,
    owner: String,
    credential: String,
    uuid: String,
    _history: std::sync::Arc<dyn crate::RuntimeSessionMedia>,
}
impl Fixture {
    fn new(private: bool) -> Self {
        Self::sealed(private, 0, "connect-session-metadata-v1")
    }
    fn sealed(private: bool, lost: u64, policy: &str) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let store =
            Store::initialize_owned_for_test(&dir.path().join("state.sqlite3"), Limits::default())
                .unwrap();
        Self::in_store(dir, store, private, true, lost, policy)
    }
    /// The peer was in the call's private part only, never in the Session.
    fn peer_outside_the_session() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let store =
            Store::initialize_owned_for_test(&dir.path().join("state.sqlite3"), Limits::default())
                .unwrap();
        Self::in_store(dir, store, true, false, 0, "connect-session-metadata-v1")
    }
    /// No command opens a second tenant, so it was there before the owner.
    fn beside_another_tenant() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.sqlite3");
        let older = Store::initialize(&path, Limits::default()).unwrap();
        older
            .connection()
            .unwrap()
            .execute_batch(
                "INSERT INTO tenants(id) VALUES('tnt_other');
                 INSERT INTO identities(id,alias,capabilities,tenant_id)
                 VALUES('id_other','other-tenant','[]','tnt_other');",
            )
            .unwrap();
        drop(older);
        let store = Store::open_owned_for_test(&path, Limits::default()).unwrap();
        Self::in_store(dir, store, true, true, 0, "connect-session-metadata-v1")
    }
    fn in_store(
        dir: tempfile::TempDir,
        store: Store,
        private: bool,
        peer_in_session: bool,
        lost: u64,
        policy: &str,
    ) -> Self {
        let room = crate::records::fixture::Room::new(&store);
        let uuid = room.pending(&store).uuid;
        let mut rules = vec![
            json!({"id":"document","target":{"kind":"document"},"metadata_retention":{"kind":"until-deleted"}}),
            json!({"id":"session.outcome","target":{"kind":"analysis","index":0}}),
            json!({"id":"session.capture","target":{"kind":"analysis","index":1}}),
            json!({"id":"appearance.0","target":{"kind":"party","index":0}}),
            json!({"id":"appearance.1","target":{"kind":"party","index":1}}),
        ];
        let mut epochs = room.epochs();
        epochs.retain(|epoch| peer_in_session || epoch.participant_id != room.b);
        if private {
            rules.push(json!({"id":"connection.0"}));
            epochs.push(RecordSourceEpoch {
                source_group: "connection.0".into(),
                participant_id: room.b.clone(),
                membership_epoch: 1,
            });
        }
        assert!(store
            .finalize_record_intent(&uuid, |intent| Ok((
                sealed(&intent.uuid, &room, &rules, lost, policy),
                epochs
            )))
            .unwrap());
        Self {
            _dir: dir,
            _history: store.empty_session_history_for_test(),
            owner: room.owner.clone(),
            credential: room.key.clone(),
            store,
            room,
            uuid,
        }
    }
    fn cid(&self) -> &str {
        &self.room.scope.conversation_id
    }
    /// The peer leaves the conversation and comes back as a new member.
    fn peer_rejoins(&self) -> String {
        use connect_protocol::membership::{MembershipAction, MembershipRequest};
        let key = self
            .store
            .issue(
                &self.room.peer,
                crate::Scope::operator(),
                crate::now() + 3600,
            )
            .unwrap()
            .id;
        assert!(self.sources(&key).is_ok());
        // Both answers name the people as they were when the call ended.
        let mut call = vec![
            self.room.roster(&self.store, "ended", "finished"),
            self.room.roster(&self.store, "ended", "finished"),
        ];
        for (operation_id, change) in [
            (
                "peer-leaves",
                MembershipAction::Remove {
                    participant_id: self.room.b.clone(),
                    reason: None,
                },
            ),
            (
                "peer-returns",
                MembershipAction::Add {
                    identity_id: self.room.peer.clone(),
                    kind: connect_protocol::provisioning::IdentityKind::Human,
                    role: "participant".into(),
                },
            ),
        ] {
            self.store
                .execute_membership(
                    &self.credential,
                    MembershipRequest {
                        operation_id: operation_id.into(),
                        conversation_id: self.cid().into(),
                        expected_revision: self
                            .store
                            .membership_snapshot(&self.credential, self.cid())
                            .unwrap()
                            .revision,
                        change,
                    },
                )
                .unwrap();
            self.room
                .tell_again(&self.store, call.pop().unwrap(), &self.room.b);
        }
        let c = self.store.connection().unwrap();
        let back = crate::audience::member(&c, &self.room.peer, self.cid(), true).unwrap();
        assert!(back.membership_epoch > 1);
        drop(c);
        key
    }
    fn query(&self) -> RecordFetchIntent {
        RecordFetchIntent {
            conversation_id: self.cid().into(),
            session_id: "sess_record".into(),
            uuid: Some(self.uuid.clone()),
            url: None,
        }
    }
    fn sources(&self, credential: &str) -> Result<BTreeSet<String>> {
        let c = self.store.connection()?;
        let actor = crate::identity::actor_from_connection(&c, credential)?;
        Ok(policy(&c, &actor, &self.query())?
            .ok_or_else(Error::forbidden)?
            .sources)
    }
}
/// The finished record of the fixture's call, with `lost` connections missing.
fn sealed(
    uuid: &str,
    room: &crate::records::fixture::Room,
    rules: &[serde_json::Value],
    lost: u64,
    policy: &str,
) -> RecordBytes {
    let body = json!({
        "uuid":uuid,
        "parties":[{"connect_participant_id":room.a},{"connect_participant_id":room.b}],
        "analysis":[
            {"body":{"state":"ended"}},
            {"body":{"appearance_omissions":0,"connection_omissions":lost,"audience_omissions":0}},
        ],
    });
    RecordBytes {
        uuid: uuid.into(),
        body: serde_json::to_vec(&body).unwrap(),
        manifest: serde_json::to_vec(&json!({"policy":policy,"sources":rules})).unwrap(),
    }
}
#[test]
fn source_policy_applies_subject_ceiling_and_hides_private_lineage_and_diagnostics() {
    let f = Fixture::new(true);
    let full = f.sources(&f.credential).unwrap();
    assert!(full.contains("appearance.1"));
    assert!(!full.contains("connection.0"));
    assert!(!full.contains("session.capture"));
    let key = f
        .store
        .issue(
            &f.owner,
            crate::Scope {
                operations: vec!["record_get".into()],
                recipients: vec![],
            },
            crate::now() + 3600,
        )
        .unwrap();
    let masked = f.sources(&key.id).unwrap();
    assert!(masked.contains("document"));
    assert!(masked.contains("session.outcome"));
    assert!(masked.contains("appearance.0"));
    assert!(!masked.contains("appearance.1"));
    assert!(!masked.contains("connection.0"));
    assert!(!masked.contains("session.capture"));
}
/// Being named by one private source of a record is no share of its Session.
#[test]
fn a_person_without_a_share_of_the_session_reads_no_source() {
    let peer_key = |f: &Fixture| {
        f.store
            .issue(&f.room.peer, crate::Scope::operator(), crate::now() + 3600)
            .unwrap()
            .id
    };
    let f = Fixture::new(true);
    assert!(f.sources(&peer_key(&f)).unwrap().contains("document"));
    let f = Fixture::peer_outside_the_session();
    let refused = f.sources(&peer_key(&f)).unwrap_err();
    assert_eq!(refused.code, "forbidden", "{refused:?}");
    // The other person's share is their own.
    assert!(f.sources(&f.credential).unwrap().contains("document"));
}
#[test]
fn only_complete_authorized_zero_omission_metadata_exposes_capture_diagnostics() {
    let f = Fixture::new(false);
    assert!(f
        .sources(&f.credential)
        .unwrap()
        .contains("session.capture"));
    // The same record, but the call lost seven connections of its history.
    let f = Fixture::sealed(false, 7, "connect-session-metadata-v1");
    assert!(!f
        .sources(&f.credential)
        .unwrap()
        .contains("session.capture"));
}
#[test]
fn rejoined_membership_and_foreign_scope_cannot_borrow_original_record_epoch() {
    let f = Fixture::new(false);
    let peer = f.peer_rejoins();
    assert!(f.sources(&peer).is_err());
    let c = f.store.connection().unwrap();
    let actor = crate::identity::actor_from_connection(&c, &f.credential).unwrap();
    let mut wrong = f.query();
    wrong.session_id = "foreign_session".into();
    assert!(origin(&c, &actor, &wrong).is_err());
}

fn records_page(
    f: &Fixture,
    credential: &str,
    page: Option<String>,
    limit: u32,
) -> connect_protocol::events::SnapshotPage {
    f.store
        .conversation_snapshot(
            credential,
            f.cid(),
            connect_protocol::events::SnapshotQuery {
                page,
                limit: Some(limit),
            },
        )
        .unwrap()
}
#[test]
fn discovery_requires_explicit_record_permission_and_omits_private_topology_and_digests() {
    use connect_protocol::events::{RecordAvailability, SnapshotItem};
    let f = Fixture::new(true);
    let key = f
        .store
        .issue(
            &f.owner,
            crate::Scope {
                operations: vec!["conversation.get".into(), "record_get".into()],
                recipients: vec![],
            },
            crate::now() + 300,
        )
        .unwrap();
    let page = records_page(&f, &key.id, None, 100);
    assert!(page.items.iter().any(|i|matches!(i,SnapshotItem::Record(RecordAvailability::Ready {uuid,revision:1,..}) if uuid==&f.uuid)));
    assert!(!page.items.iter().any(|i| matches!(
        i,
        SnapshotItem::Session(_)
            | SnapshotItem::Connection(_)
            | SnapshotItem::SessionParticipant(_)
    )));
    let encoded = serde_json::to_string(&page).unwrap();
    assert!(
        !encoded.contains("sha512-")
            && !encoded.contains("connect:vcon/")
            && !encoded.contains(f.room.b.as_str())
    );
    let absent = f
        .store
        .issue(
            &f.owner,
            crate::Scope {
                operations: vec!["conversation.get".into()],
                recipients: vec!["*".into()],
            },
            crate::now() + 300,
        )
        .unwrap();
    assert!(!records_page(&f, &absent.id, None, 100)
        .items
        .iter()
        .any(|i| matches!(i, SnapshotItem::Record(_))));
}
#[test]
fn cached_discovery_rechecks_deletion_and_fresh_snapshot_explains_unavailability() {
    use connect_protocol::events::{RecordAvailability, SnapshotItem};
    let f = Fixture::new(false);
    let page = records_page(&f, &f.credential, None, 1);
    let next = page.next.unwrap();
    let scope = RecordScope {
        tenant_id: "tnt_default".into(),
        conversation_id: f.cid().into(),
        session_id: "sess_record".into(),
    };
    let h = f
        .store
        .list_records("tnt_default", f.cid(), Some("sess_record"))
        .unwrap()
        .pop()
        .unwrap();
    f.store
        .mutate_record(
            &scope,
            "delete-for-discovery",
            RecordMutationKind::Delete,
            "delete-v1",
            &h,
            |_| Ok(None),
        )
        .unwrap();
    let mut next = Some(next);
    while let Some(token) = next {
        let page = records_page(&f, &f.credential, Some(token), 1);
        assert!(!page
            .items
            .iter()
            .any(|i| matches!(i, SnapshotItem::Record(RecordAvailability::Ready { .. }))));
        next = page.next;
    }
    assert!(records_page(&f,&f.credential,None,100).items.iter().any(|i|matches!(i,SnapshotItem::Record(RecordAvailability::Unavailable {session_id}) if session_id=="sess_record")));
    let c = f.store.connection().unwrap();
    let actor = crate::identity::actor_from_connection(&c, &f.credential).unwrap();
    assert!(availability(&c, &actor, f.cid(), "sess_record")
        .unwrap()
        .is_some());
}
#[test]
fn discovery_disappears_after_rejoined_membership() {
    let f = Fixture::new(false);
    let found = |credential: &str| {
        let c = f.store.connection().unwrap();
        let actor = crate::identity::actor_from_connection(&c, credential).unwrap();
        availability(&c, &actor, f.cid(), "sess_record").unwrap()
    };
    let before = f
        .store
        .issue(&f.room.peer, crate::Scope::operator(), crate::now() + 300)
        .unwrap()
        .id;
    assert!(found(&before).is_some());
    let peer = f.peer_rejoins();
    assert!(found(&before).is_none() && found(&peer).is_none());
    assert!(found(&f.credential).is_some());
}

#[test]
fn bearer_record_policy_reuses_only_original_complete_owned_read_authority() {
    let f = Fixture::new(false);
    let wait = crate::AuthorityWait::new(std::time::Duration::from_secs(1));
    let partial = f
        .store
        .acquire_authority(
            &[AuthorityScope::conversation(f.cid(), AuthorityMode::Read).unwrap()],
            &wait,
        )
        .unwrap();
    assert!(f
        .store
        .record_read_policy(&partial, &f.credential, &f.query())
        .is_err());
    drop(partial);
    let held = f
        .store
        .read_authority(&f.credential, Some(f.cid()), &wait)
        .unwrap();
    let (origin, policy) = f
        .store
        .record_read_policy(&held, &f.credential, &f.query())
        .unwrap();
    assert_eq!(origin.viewer.participant(), Some((f.room.a.as_str(), 1)));
    assert!(policy.is_some());
    let other = Fixture::new(false);
    assert!(other
        .store
        .record_read_policy(&held, &other.credential, &other.query())
        .is_err());
}

fn role_command(
    identity: &str,
    operation: &str,
    expected: Option<u64>,
    private_sources: bool,
    active: bool,
) -> connect_protocol::provisioning::ProvisioningCommand {
    connect_protocol::provisioning::ProvisioningCommand::RecordReadRole {
        operation_id: operation.into(),
        identity_id: identity.into(),
        role: "auditor".into(),
        private_sources,
        active,
        expected_revision: expected,
    }
}
#[test]
fn independent_tenant_role_is_explicit_source_filtered_and_never_membership_or_erasure() {
    let f = Fixture::new(true);
    let outsider = f.store.create_identity("record-auditor").unwrap().id;
    let key = f
        .store
        .issue(
            &outsider,
            crate::Scope {
                operations: vec![
                    "record_get".into(),
                    "record_redact".into(),
                    "record_delete".into(),
                ],
                recipients: vec!["*".into()],
            },
            crate::now() + 300,
        )
        .unwrap();
    assert!(f.sources(&key.id).is_err());
    f.store
        .execute_provisioning(
            &f.credential,
            role_command(&outsider, "role-shared", None, false, true),
        )
        .unwrap();
    let shared = f.sources(&key.id).unwrap();
    assert!(shared.contains("document") && shared.contains("appearance.1"));
    assert!(!shared.contains("connection.0"));
    f.store
        .execute_provisioning(
            &f.credential,
            role_command(&outsider, "role-private", Some(1), true, true),
        )
        .unwrap();
    assert!(f.sources(&key.id).unwrap().contains("connection.0"));
    let narrow = f
        .store
        .issue(
            &outsider,
            crate::Scope {
                operations: vec!["record_get".into()],
                recipients: vec![],
            },
            crate::now() + 300,
        )
        .unwrap();
    let selected = f.sources(&narrow.id).unwrap();
    assert!(selected.contains("session.outcome"));
    assert!(!selected.contains("connection.0") && !selected.contains("appearance.0"));
    let wrong_scope = f
        .store
        .issue(
            &outsider,
            crate::Scope {
                operations: vec!["health".into()],
                recipients: vec!["*".into()],
            },
            crate::now() + 300,
        )
        .unwrap();
    assert!(f.sources(&wrong_scope.id).is_err());
    let mutation = connect_protocol::record_mutations::Request {
        operation_id: "tenant-read-is-not-erasure".into(),
        conversation_id: f.cid().into(),
        session_id: "sess_record".into(),
        uuid: f.uuid.clone(),
        expected_revision: 1,
        action: connect_protocol::record_mutations::Action::Delete,
    };
    assert!(f
        .store
        .mutate_authorized_record(&key.id, &mutation, |_, _, _| panic!(
            "read role cannot erase"
        ))
        .is_err());
    let c = f.store.connection().unwrap();
    assert_eq!(
        c.query_row(
            "SELECT count(*) FROM participants WHERE identity_id=?1",
            [&outsider],
            |r| r.get::<_, u64>(0)
        )
        .unwrap(),
        0
    );
    let actor = crate::identity::actor_from_connection(&c, &key.id).unwrap();
    let snapshot = policy(&c, &actor, &f.query()).unwrap().unwrap();
    assert!(matches!(
        snapshot.binding.viewer,
        RecordViewer::TenantRole {
            revision: 2,
            private_sources: true,
            ..
        }
    ));
    let mut forged = snapshot.binding;
    forged.viewer = RecordViewer::Participant {
        participant_id: f.room.a.clone(),
        membership_epoch: 1,
    };
    assert!(sources(&c, &actor, &f.query(), &forged).is_err());
}
#[test]
fn tenant_role_cas_replay_revocation_recovery_and_cross_tenant_refusal() {
    use connect_protocol::provisioning::ProvisioningOutcome;
    let mut f = Fixture::beside_another_tenant();
    let identity = f.store.create_identity("role-owner").unwrap().id;
    let key = f
        .store
        .issue(
            &identity,
            crate::Scope {
                operations: vec!["record_get".into()],
                recipients: vec!["*".into()],
            },
            crate::now() + 300,
        )
        .unwrap();
    let create = role_command(&identity, "create-role", None, true, true);
    f.store
        .execute_provisioning(&f.credential, create.clone())
        .unwrap();
    assert!(f
        .store
        .execute_provisioning(
            &key.id,
            role_command(&identity, "self-promote-role", Some(1), true, true)
        )
        .is_err());
    assert!(f
        .store
        .execute_provisioning(
            &f.credential,
            role_command(&identity, "wrong-role-revision", Some(0), true, false)
        )
        .is_err());
    f.store
        .execute_provisioning(
            &f.credential,
            role_command(&identity, "revoke-role", Some(1), true, false),
        )
        .unwrap();
    assert!(f.sources(&key.id).is_err());
    let replay = f.store.execute_provisioning(&f.credential, create).unwrap();
    assert!(matches!(
        replay,
        ProvisioningOutcome::RecordReadRole {
            active: false,
            revision: 2,
            ..
        }
    ));
    f.store = f.store.reopened_for_test();
    f._history = f.store.empty_session_history_for_test();
    f.room.publish(&f.store, true);
    assert!(f.sources(&key.id).is_err());
    assert!(f
        .store
        .execute_provisioning(
            &f.credential,
            role_command(&identity, "reactivate-role", Some(2), false, true)
        )
        .is_ok());
    assert!(!f.sources(&key.id).unwrap().contains("connection.0"));
    let other = f
        .store
        .issue("id_other", crate::Scope::operator(), crate::now() + 300)
        .unwrap()
        .id;
    let connect_protocol::Outcome::Conversation(room) = f
        .store
        .execute(
            &other,
            &connect_protocol::Operation::Create {
                request_id: "other-room".into(),
                request: connect_protocol::conversations::CreateRequest::persistent(vec![]),
            },
        )
        .unwrap()
    else {
        panic!("room")
    };
    let c = f.store.connection().unwrap();
    let actor = crate::identity::actor_from_connection(&c, &key.id).unwrap();
    let mut foreign = f.query();
    foreign.conversation_id = room.id;
    foreign.session_id = "sess_other".into();
    assert!(origin(&c, &actor, &foreign).is_err());
    drop(c);
    assert!(f
        .store
        .execute_provisioning(
            &f.credential,
            role_command("id_other", "foreign-role", None, true, true)
        )
        .is_err());
}
#[test]
fn queued_role_revocation_waits_for_original_read_and_policy_does_not_reenter_guard() {
    let f = Fixture::new(true);
    let identity = f.store.create_identity("held-role").unwrap().id;
    let key = f
        .store
        .issue(
            &identity,
            crate::Scope {
                operations: vec!["record_get".into()],
                recipients: vec!["*".into()],
            },
            crate::now() + 300,
        )
        .unwrap();
    f.store
        .execute_provisioning(
            &f.credential,
            role_command(&identity, "held-role-create", None, true, true),
        )
        .unwrap();
    let held = f
        .store
        .record_read_authority(
            &key.id,
            &f.query(),
            &AuthorityWait::new(Duration::from_secs(2)),
        )
        .unwrap();
    std::thread::scope(|scope| {
        let (sender, receiver) = std::sync::mpsc::channel();
        let identity = &identity;
        let store = &f.store;
        let admin = &f.credential;
        let task = scope.spawn(move || {
            let result = store.execute_provisioning(
                admin,
                role_command(identity, "held-role-revoke", Some(1), true, false),
            );
            sender.send(result).unwrap();
        });
        assert!(receiver.recv_timeout(Duration::from_millis(100)).is_err());
        let (_, policy) = f
            .store
            .record_read_policy(&held, &key.id, &f.query())
            .unwrap();
        assert!(policy.unwrap().sources.contains("connection.0"));
        drop(held);
        assert!(receiver
            .recv_timeout(Duration::from_secs(2))
            .unwrap()
            .is_ok());
        task.join().unwrap();
    });
    assert!(f.sources(&key.id).is_err());
}

#[test]
fn shared_tenant_role_preserves_member_sources_and_full_read_role_does_not_elevate_member_erasure()
{
    let f = Fixture::new(true);
    let peer = f.room.peer.clone();
    let peer_key = f
        .store
        .issue(
            &peer,
            crate::Scope {
                operations: vec!["record_get".into()],
                recipients: vec!["*".into()],
            },
            crate::now() + 300,
        )
        .unwrap();
    assert!(f.sources(&peer_key.id).unwrap().contains("connection.0"));
    f.store
        .execute_provisioning(
            &f.credential,
            role_command(&peer, "member-shared-role", None, false, true),
        )
        .unwrap();
    assert!(f.sources(&peer_key.id).unwrap().contains("connection.0"));
    let c = f.store.connection().unwrap();
    let actor = crate::identity::actor_from_connection(&c, &peer_key.id).unwrap();
    assert!(matches!(
        origin(&c, &actor, &f.query()).unwrap().viewer,
        RecordViewer::Participant { .. }
    ));
    drop(c);
    f.store
        .execute_provisioning(
            &f.credential,
            role_command(&f.owner, "member-full-role", None, true, true),
        )
        .unwrap();
    let key = f
        .store
        .issue(
            &f.owner,
            crate::Scope {
                operations: vec!["record_get".into(), "record_delete".into()],
                recipients: vec!["*".into()],
            },
            crate::now() + 300,
        )
        .unwrap();
    assert!(f.sources(&key.id).unwrap().contains("connection.0"));
    let deletion = connect_protocol::record_mutations::Request {
        operation_id: "full-role-not-member-erasure".into(),
        conversation_id: f.cid().into(),
        session_id: "sess_record".into(),
        uuid: f.uuid.clone(),
        expected_revision: 1,
        action: connect_protocol::record_mutations::Action::Delete,
    };
    assert!(
        matches!(f.store.mutate_authorized_record(&key.id,&deletion,|_,_,_|Ok(None)),Err(e) if e.code=="forbidden")
    );
}

#[test]
fn readiness_captures_original_epochs_and_current_record_policy_without_bytes_or_a_grant() {
    let f = Fixture::new(true);
    let c = f.store.connection().unwrap();
    let actor = crate::identity::actor_from_connection(&c, &f.credential).unwrap();
    let query = f.query();
    crate::records::readiness::scopes(&c, &actor, &query).unwrap();
    let (fact, audience) =
        crate::records::readiness::stored(&c, f.cid(), "sess_record", &f.uuid).unwrap();
    assert!(matches!(
        fact,
        connect_protocol::events::RecordAvailability::Ready { revision: 1, .. }
    ));
    assert_eq!(audience.len(), 2);
    drop(c);
    assert_eq!(f.store.record_ready_notices(0).unwrap().len(), 1);
    assert!(!f
        .store
        .finalize_record_intent(&f.uuid, |_| panic!(
            "original ready outcome cannot be rebuilt"
        ))
        .unwrap());
    assert_eq!(f.store.record_ready_notices(0).unwrap().len(), 1);
    let no_read = f
        .store
        .issue(
            &f.owner,
            crate::Scope {
                operations: vec!["session_get".into()],
                recipients: vec!["*".into()],
            },
            crate::now() + 600,
        )
        .unwrap();
    let c = f.store.connection().unwrap();
    let actor = crate::identity::actor_from_connection(&c, &no_read.id).unwrap();
    assert_eq!(
        crate::records::readiness::scopes(&c, &actor, &query)
            .unwrap_err()
            .code,
        "forbidden"
    );
}
#[test]
fn readiness_refuses_removed_and_readmitted_recipient_and_retains_original_epoch() {
    let f = Fixture::new(false);
    let peer = f.peer_rejoins();
    let c = f.store.connection().unwrap();
    let actor = crate::identity::actor_from_connection(&c, &peer).unwrap();
    assert!(crate::records::readiness::scopes(&c, &actor, &f.query()).is_err());
    let (_, members) =
        crate::records::readiness::stored(&c, f.cid(), "sess_record", &f.uuid).unwrap();
    assert!(members
        .iter()
        .any(|(_, pid, epoch)| *pid == f.room.b && *epoch == 1));
}
#[test]
fn readiness_refuses_stale_revision_deleted_content_foreign_scope_and_unavailable_sources() {
    let ready = |f: &Fixture, query: &RecordFetchIntent| {
        let c = f.store.connection().unwrap();
        let actor = crate::identity::actor_from_connection(&c, &f.credential).unwrap();
        crate::records::readiness::scopes(&c, &actor, query).is_ok()
    };
    for change in ["redacted", "deleted", "foreign session", "unknown policy"] {
        let policy = if change == "unknown policy" {
            "unavailable-policy"
        } else {
            "connect-session-metadata-v1"
        };
        let f = Fixture::sealed(false, 0, policy);
        let mut query = f.query();
        assert_eq!(ready(&f, &query), change != "unknown policy", "{change}");
        let mutate = |kind, next: fn(&RecordBytes) -> Option<RecordBytes>| {
            let latest = f
                .store
                .list_records("tnt_default", f.cid(), Some("sess_record"))
                .unwrap()
                .pop()
                .unwrap();
            f.store
                .mutate_record(&f.room.scope, change, kind, "v1", &latest, |old| {
                    Ok(next(old))
                })
                .unwrap();
        };
        match change {
            "redacted" => mutate(RecordMutationKind::Redact, |old| {
                let mut next = old.clone();
                let mut body: serde_json::Value = serde_json::from_slice(&next.body).unwrap();
                body["analysis"][0]["body"] = json!({"unavailable":"redacted"});
                next.body = serde_json::to_vec(&body).unwrap();
                Some(next)
            }),
            "deleted" => mutate(RecordMutationKind::Delete, |_| None),
            "foreign session" => query.session_id = "foreign-session".into(),
            _ => {}
        }
        assert!(!ready(&f, &query), "{change}");
    }
}

#[test]
fn readiness_document_cutoff_and_unavailable_metadata_refuse_before_retention_worker_mutates_bytes()
{
    for change in 0..3 {
        // Store three independently authorized originals. Changing a manifest
        // after sealing would test corruption instead of readiness policy.
        let dir = tempfile::tempdir().unwrap();
        let store =
            Store::initialize_owned_for_test(&dir.path().join("db.sqlite3"), Limits::default())
                .unwrap();
        let room = crate::records::fixture::Room::new(&store);
        let original = room.pending(&store);
        let until = crate::now() + if change == 1 { -1 } else { 30 };
        let mut manifest = json!({"policy":"connect-session-metadata-v1","sources":[
            {"id":"document","target":{"kind":"document"},"metadata_retention":{"kind":"until","until":chrono::DateTime::from_timestamp(until,0).unwrap()}},
            {"id":"session.outcome"},{"id":"session.capture"},{"id":"appearance.0","target":{"kind":"party","index":0}},{"id":"appearance.1","target":{"kind":"party","index":1}}]});
        if change == 2 {
            manifest["sources"][0]["state"] = json!("metadata-unavailable");
        }
        assert!(store.finalize_record_intent(&original.uuid,|i| {
            let body=json!({"uuid":i.uuid,"parties":[{"connect_participant_id":room.a},{"connect_participant_id":room.b}],"analysis":[{"body":{"state":"ended"}},{"body":{"appearance_omissions":0,"connection_omissions":0,"audience_omissions":0}}]});
            Ok((RecordBytes{uuid:i.uuid.clone(),body:serde_json::to_vec(&body).unwrap(),manifest:serde_json::to_vec(&manifest).unwrap()},room.epochs()))
        }).unwrap());
        let query = RecordFetchIntent {
            conversation_id: room.scope.conversation_id,
            session_id: room.scope.session_id,
            uuid: Some(original.uuid.clone()),
            url: None,
        };
        let c = store.connection().unwrap();
        let actor = crate::identity::actor_from_connection(&c, &room.key).unwrap();
        if change == 0 {
            assert_eq!(
                crate::records::readiness::expiry(&c, &query).unwrap(),
                Some(until)
            );
            crate::records::readiness::scopes(&c, &actor, &query).unwrap();
        } else {
            assert!(crate::records::readiness::scopes(&c, &actor, &query).is_err());
        }
        assert_eq!(
            crate::records::objects::current(&c, &original.uuid)
                .unwrap()
                .unwrap()
                .handle
                .revision,
            1
        );
    }
}

#[test]
fn snapshot_scope_plan_preserves_record_only_visibility_without_session_permission() {
    let f = Fixture::new(true);
    let credential = f
        .store
        .issue(
            &f.owner,
            crate::Scope {
                operations: vec!["conversation.get".into(), "record_get".into()],
                recipients: vec![],
            },
            crate::now() + 300,
        )
        .unwrap();
    let items =
        crate::events::assert_snapshot_scope_plan_for_test(&f.store, &credential.id, f.cid());
    assert!(items.iter().any(|item| matches!(item,
        connect_protocol::events::SnapshotItem::Record(
            connect_protocol::events::RecordAvailability::Ready { uuid, .. }
        ) if uuid == &f.uuid)));
    assert!(!items.iter().any(|item| matches!(
        item,
        connect_protocol::events::SnapshotItem::Session(_)
            | connect_protocol::events::SnapshotItem::Connection(_)
            | connect_protocol::events::SnapshotItem::SessionParticipant(_)
    )));
}
