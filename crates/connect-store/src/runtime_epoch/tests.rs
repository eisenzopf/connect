#![allow(clippy::unwrap_used)]
use crate::{AuthorityMode, AuthorityScope, AuthorityWait, Scope, Store};
use connect_protocol::{Limits, Result};
use rusqlite::params;
use std::{ops::Range, time::Duration};
struct Fixture {
    dir: tempfile::TempDir,
    store: Store,
    identity: String,
    peer: String,
    keys: [String; 2],
}
impl Fixture {
    fn new(count: usize) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let limits = Limits {
            connections: Limits::default().connections.max(2 * count),
            ..Default::default()
        };
        let store = Store::initialize(&dir.path().join("state.sqlite3"), limits).unwrap();
        let identity = store.create_identity("owner").unwrap().id;
        let peer = store.create_identity("peer").unwrap().id;
        let keys = [&identity, &peer].map(|id| {
            store
                .issue(id, Scope::operator(), crate::now() + 600)
                .unwrap()
                .id
        });
        {
            let scope = AuthorityScope::identity(&identity, AuthorityMode::Write).unwrap();
            let mut c = Self::writer(&store, &[scope]);
            let tx = c.transaction().unwrap();
            tx.execute("INSERT INTO devices(id,identity_id,tenant_id,kind,platform) VALUES('epoch-device',?1,'tnt_default','fixture','fixture')", [&identity]).unwrap();
            tx.execute("INSERT INTO endpoints(id,identity_id,tenant_id,device_id,transport,address,capabilities_json,verification_state,verification_evidence,verified_at) VALUES('epoch-endpoint',?1,'tnt_default','epoch-device','webrtc','fixture-address','[\"audio\",\"video\"]','verified','fixture-proof',?2)", params![identity,crate::now()]).unwrap();
            tx.commit().unwrap();
        }
        // Bound synthetic seeding work separately from actual startup's
        // production admission. This fixture still writes all 1,030 rows.
        const FIXTURE_SEED_BATCH: usize = 16;
        for index in (0..count).step_by(FIXTURE_SEED_BATCH) {
            let rows = index..(index + FIXTURE_SEED_BATCH).min(count);
            let scopes = Self::conversations(rows.clone());
            let mut c = Self::writer(&store, &scopes);
            let tx = c.transaction().unwrap();
            for n in rows {
                let cid = format!("epoch-conversation-{n:04}");
                let sid = format!("epoch-session-{n:04}");
                let conn = format!("epoch-connection-{n:04}");
                let part = format!("epoch-participant-{n:04}");
                tx.execute("INSERT INTO conversations(id) VALUES(?1)", [&cid])
                    .unwrap();
                tx.execute("INSERT INTO participants(conversation_id,identity_id,participant_id) VALUES(?1,?2,?3),(?1,?4,?5)", params![cid,identity,part,peer,format!("epoch-peer-{n:04}")]).unwrap();
                tx.execute("INSERT INTO connections(id,session_id,participant_id,membership_epoch,identity_id,tenant_id,endpoint_id,generation,state,observed_runtime_id,observed_at,readiness_json) VALUES(?1,?2,?3,1,?4,'tnt_default','epoch-endpoint',4,'active','old-runtime',100,'{\"ingress\":true,\"egress\":true}')", params![conn,sid,part,identity]).unwrap();
            }
            tx.commit().unwrap();
        }
        Self {
            dir,
            store,
            identity,
            peer,
            keys,
        }
    }

    fn reopen(self) -> Self {
        let path = self.store.path().to_owned();
        let epoch = self.store.runtime_epoch().to_owned();
        let limits = self.store.limits().clone();
        drop(self.store);
        let store = Store::open(&path, limits).unwrap();
        assert_ne!(store.runtime_epoch(), epoch);
        Self { store, ..self }
    }

    // Model the confirmed roster the Session owner publishes on replay.
    // Readiness requires new sockets and cannot be restored from that roster.
    fn publish(&self, count: usize, attach: bool) {
        self.store.load_runtime_memberships().unwrap();
        let owner = self.store.require_runtime_owner().unwrap();
        for n in 0..count {
            let cid = format!("epoch-conversation-{n:04}");
            let sid = format!("epoch-session-{n:04}");
            self.publish_one(cid, &sid);
            assert_eq!(
                owner.memberships.routed_session(&sid).unwrap().state,
                "accepted"
            );
            for (i, key) in self.keys.iter().enumerate() {
                let socket = format!("epoch-socket-{n:04}-{i}");
                if attach {
                    let bound = self
                        .store
                        .bind_session_connection(key, &sid, &socket)
                        .unwrap();
                    assert_eq!(bound.state, "ready");
                } else {
                    assert!(self
                        .store
                        .unbind_session_connection(&socket)
                        .unwrap()
                        .is_none());
                }
            }
        }
    }

    fn publish_one(&self, cid: String, sid: &str) {
        let c = self.store.connection().unwrap();
        let (conversation_k, conversation_revision, tenant) = c
            .query_row(
                "SELECT conversation_k,revision,tenant_id FROM conversations WHERE id=?1",
                [&cid],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .unwrap();
        let members = [&self.identity, &self.peer]
            .into_iter()
            .map(|id| crate::RuntimeRosterMember {
                member: crate::audience::member(&c, id, &cid, true).unwrap(),
                state: "present".into(),
                role: "participant".into(),
                invitation: None,
                accepted: None,
            })
            .collect();
        drop(c);
        self.store
            .publish_runtime_roster(crate::RuntimeRoster {
                closed: false,
                codec_policy: None,
                record_retention: None,
                terminal_reason_code: None,
                record_connections: Vec::new(),
                counterpart_identity: self.peer.clone(),
                session: connect_protocol::session_control::SessionView {
                    id: sid.to_owned(),
                    conversation_id: cid,
                    state: "accepted".into(),
                    media: vec!["audio".into(), "video".into()],
                    intent: None,
                    capabilities_offer: None,
                    codec_preferences: Vec::new(),
                    is_main: true,
                    revision: 2,
                    topology_revision: 1,
                    created_at: 100,
                    updated_at: 100,
                    ended_reason: None,
                },
                reconnect_deadline: None,
                initiator_identity: self.identity.clone(),
                conversation_k,
                conversation_revision,
                tenant,
                members,
            })
            .unwrap();
    }

    fn conversations(rows: Range<usize>) -> Vec<AuthorityScope> {
        rows.map(|n| {
            AuthorityScope::conversation(
                &format!("epoch-conversation-{n:04}"),
                AuthorityMode::Write,
            )
            .unwrap()
        })
        .collect()
    }
    fn writer<'a>(
        store: &'a Store,
        scopes: &[AuthorityScope],
    ) -> crate::installation_ownership::ConnectionGuard<'a> {
        // Synthetic setup creates cold scope files, independently of the
        // production startup operation and its unchanged admission deadline.
        let began = std::time::Instant::now();
        let guard = store
            .acquire_authority(scopes, &AuthorityWait::new(Duration::from_secs(10)))
            .unwrap_or_else(|error| {
                panic!(
                    "fixture writer for {} scopes after {:?}: {error}",
                    scopes.len(),
                    began.elapsed()
                )
            });
        store.connection_with_authority(&guard).unwrap()
    }
    fn change(&self, rows: Range<usize>) -> crate::installation_ownership::ConnectionGuard<'_> {
        Self::writer(&self.store, &Self::conversations(rows))
    }
}
fn blocked<T: Send>(
    f: &Fixture,
    scope: AuthorityScope,
    write_scope: AuthorityScope,
    write: impl FnOnce() -> Result<T> + Send,
) -> T {
    let read = f
        .store
        .acquire_authority(&[scope], &AuthorityWait::new(Duration::from_secs(1)))
        .unwrap();
    let before = Store::inspect_snapshot(f.store.path()).unwrap();
    std::thread::scope(|threads| {
        let writer = threads.spawn(write);
        crate::authority_fences::test_wait_for_writer(&f.store, &write_scope);
        assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
        drop(read);
        writer.join().unwrap().unwrap()
    })
}
#[test]
fn owned_connection_epoch_waits_for_delivery_and_never_revives_unknown_or_terminal_state() {
    let f = Fixture::new(4);
    {
        let c = f.change(1..4);
        c.execute(
            "UPDATE connections SET observed_runtime_id=?1 WHERE id='epoch-connection-0001'",
            [f.store.runtime_epoch()],
        )
        .unwrap();
        c.execute(
            "UPDATE connections SET state='retired' WHERE id='epoch-connection-0002'",
            [],
        )
        .unwrap();
        c.execute(
            "UPDATE connections SET state='unknown' WHERE id='epoch-connection-0003'",
            [],
        )
        .unwrap();
    }
    let count = blocked(
        &f,
        AuthorityScope::identity(&f.identity, AuthorityMode::Read).unwrap(),
        AuthorityScope::identity(&f.identity, AuthorityMode::Write).unwrap(),
        || f.store.fence_unobserved_connections(1000),
    );
    assert_eq!(count, 1);
    assert_eq!(f.store.fence_unobserved_connections(1000).unwrap(), 0);
    let c = f.store.connection().unwrap();
    let row:(String,u64,Option<String>,Option<String>) = c.query_row("SELECT state,generation,observed_runtime_id,readiness_json FROM connections WHERE id='epoch-connection-0000'", [], |r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))).unwrap();
    assert_eq!(row, ("interrupted".into(), 5, None, None));
    for (id, expected) in [("0001", "active"), ("0002", "retired"), ("0003", "unknown")] {
        let (state, generation): (String, u64) = c
            .query_row(
                "SELECT state,generation FROM connections WHERE id=?1",
                [format!("epoch-connection-{id}")],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!((state.as_str(), generation), (expected, 4));
    }
}
#[test]
fn journal_only_appearance_fences_the_previous_connection_before_writer_activation() {
    use connect_protocol::{conversations::CreateRequest, Operation, Outcome};
    let f = Fixture::new(0);
    let writer = crate::artifacts::bind_test_writer(&f.store, &[&f.identity, &f.peer]);
    let Outcome::Conversation(room) = f
        .store
        .execute(
            &f.keys[0],
            &Operation::Create {
                request_id: "journal-room".into(),
                request: CreateRequest::persistent(vec![f.peer.clone()]),
            },
        )
        .unwrap()
    else {
        panic!("expected a conversation")
    };
    f.store.load_runtime_memberships().unwrap();
    f.publish_one(room.id.clone(), "journal-session");
    let participant = {
        let scopes = [
            AuthorityScope::conversation(&room.id, AuthorityMode::Write).unwrap(),
            AuthorityScope::identity(&f.identity, AuthorityMode::Write).unwrap(),
        ];
        let mut c = Fixture::writer(&f.store, &scopes);
        let tx = c.transaction().unwrap();
        let appearance = crate::audience::member(&tx, &f.identity, &room.id, true).unwrap();
        assert_eq!(
            tx.query_row(
                "SELECT count(*) FROM main.participants WHERE conversation_id=?1",
                [&room.id],
                |r| r.get::<_, u64>(0)
            )
            .unwrap(),
            0
        );
        // Reproduce the pre-cutover schema inside this fixture transaction.
        // The old owner had both the journal appearance and its live roster.
        // Keep all Store writer proofs and restore the seal before COMMIT.
        let seal: String = tx.query_row(
            "SELECT sql FROM main.sqlite_schema WHERE type='trigger' AND name='retired_connections_create_v1'",
            [], |r| r.get(0),
        ).unwrap();
        tx.execute_batch("DROP TRIGGER retired_connections_create_v1")
            .unwrap();
        tx.execute(r#"INSERT INTO connections(id,session_id,participant_id,membership_epoch,identity_id,tenant_id,endpoint_id,generation,state,observed_runtime_id,observed_at,readiness_json)
            VALUES('journal-connection','journal-session',?1,?2,?3,'tnt_default','epoch-endpoint',4,'active',?4,100,'{"ingress":true,"egress":true}')"#,
            params![appearance.participant_id,appearance.membership_epoch,f.identity,f.store.runtime_epoch()]).unwrap();
        tx.execute_batch(&seal).unwrap();
        tx.commit().unwrap();
        appearance
    };
    drop(writer);
    let f = f.reopen();
    let owner = f.store.require_runtime_owner().unwrap();
    assert!(owner
        .deferred_connection_fence
        .load(std::sync::atomic::Ordering::Acquire));
    let writer = crate::artifacts::bind_test_writer(&f.store, &[]);
    assert!(!owner
        .deferred_connection_fence
        .load(std::sync::atomic::Ordering::Acquire));
    let grants = &owner.session_writer.get().unwrap().grants;
    assert!(grants
        .connection_fence_room(
            &participant.participant_id,
            &f.peer,
            participant.membership_epoch
        )
        .is_err());
    assert!(grants
        .connection_fence_room(
            &participant.participant_id,
            &f.identity,
            participant.membership_epoch + 1
        )
        .is_err());
    f.store.bind_session_writer(&writer).unwrap();
    assert_eq!(f.store.fence_unobserved_connections(1000).unwrap(), 0);
    let c = f.store.connection().unwrap();
    // Mount must have closed the old namespace again.
    let refusal = c
        .execute("INSERT INTO connections(id) VALUES('late-connection')", [])
        .unwrap_err();
    assert!(refusal
        .to_string()
        .contains("connection names have moved to the journal"));
    let row: (String,u64,bool) = c.query_row(
        "SELECT state,generation,observed_runtime_id IS NULL AND observed_at IS NULL AND readiness_json IS NULL
           FROM connections WHERE id='journal-connection'", [],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?))
    ).unwrap();
    assert_eq!(row, ("interrupted".into(), 5, true));
    let physical = &owner
        .session_writer
        .get()
        .unwrap()
        .originals
        .routing
        .physical;
    let rows = physical
        .connections(&c, "journal-session", Some("journal-connection"))
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0.state, "interrupted");
    assert_eq!(rows[0].0.generation, 5);
    assert_eq!(rows[0].0.stream_revision, None);
}

#[test]
fn owned_video_reconciliation_waits_for_conversation_and_is_idempotent() {
    let f = Fixture::new(1);
    f.publish(1, true);
    let count = blocked(
        &f,
        AuthorityScope::conversation("epoch-conversation-0000", AuthorityMode::Read).unwrap(),
        AuthorityScope::conversation("epoch-conversation-0000", AuthorityMode::Write).unwrap(),
        || f.store.fence_unobserved_connections(1000),
    );
    assert_eq!(count, 1);
    assert_eq!(f.store.fence_unobserved_connections(1000).unwrap(), 0);
    let f = f.reopen();
    f.publish(1, false);
    assert_eq!(
        f.store.reconcile_interrupted_video_connections().unwrap(),
        0
    );
    let session = f
        .store
        .bind_session_connection(&f.keys[0], "epoch-session-0000", "fresh")
        .unwrap();
    assert_eq!(session.state, "ready");
    assert_eq!(
        f.store.reconcile_interrupted_video_connections().unwrap(),
        0
    );
    let detached = f.store.unbind_session_connection("fresh").unwrap().unwrap();
    assert_eq!(detached.state, "accepted");
}
#[test]
fn bounded_startup_drains_1030_connection_and_video_scopes_under_owned_runtime() {
    let f = Fixture::new(1030);
    f.publish(1030, true);
    let (ids, guard) = f
        .store
        .startup_batch(crate::startup_authority::Kind::ConnectionEpoch, 1000)
        .unwrap();
    assert_eq!(ids.len(), 63);
    let mut scopes = Fixture::conversations(0..63);
    scopes.push(AuthorityScope::identity(&f.identity, AuthorityMode::Write).unwrap());
    assert!(guard.covers(&scopes));
    assert!(!guard.covers(&Fixture::conversations(63..64)));
    drop(guard);
    let f = f.reopen();
    assert_eq!(f.store.fence_unobserved_connections(1000).unwrap(), 0);
    assert_eq!(
        f.store.reconcile_interrupted_video_connections().unwrap(),
        0
    );
    // Two original socket names per Session, none inherited by the new owner.
    f.publish(1030, false);
    let c = f.store.connection().unwrap();
    assert_eq!(
        c.query_row(
            "SELECT COUNT(*) FROM connections WHERE state='interrupted' AND generation=5",
            [],
            |r| r.get::<_, usize>(0)
        )
        .unwrap(),
        1030
    );
    assert_eq!(
        c.query_row(
            "SELECT COUNT(*) FROM journal WHERE kind='session_interrupted'",
            [],
            |r| r.get::<_, usize>(0)
        )
        .unwrap(),
        0,
        "socket loss cannot create a durable Session transition",
    );
    assert_eq!(
        c.query_row("SELECT COUNT(*) FROM pragma_foreign_key_check", [], |r| {
            r.get::<_, usize>(0)
        })
        .unwrap(),
        0
    );
}
#[test]
fn startup_batch_never_substitutes_newly_eligible_ids_after_admission() {
    let f = Fixture::new(2);
    let kind = crate::startup_authority::Kind::ConnectionEpoch;
    f.change(0..1)
        .execute(
            "UPDATE connections SET observed_runtime_id=?1 WHERE id='epoch-connection-0000'",
            [f.store.runtime_epoch()],
        )
        .unwrap();
    let (ids, guard) = f.store.startup_batch(kind, 1000).unwrap();
    assert_eq!(ids, vec!["epoch-connection-0001"]);
    f.change(0..1).execute(
        "UPDATE connections SET observed_runtime_id='old-runtime' WHERE id='epoch-connection-0000'",
        [],
    )
    .unwrap();
    let mut c = f.store.connection_with_authority(&guard).unwrap();
    let tx = c
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .unwrap();
    let selected = f.store.startup_rows(&tx, kind, &ids, &guard).unwrap();
    assert_eq!(selected.len(), 1);
    assert_eq!(selected[0].id, ids[0]);
    assert!(!guard.covers(&[AuthorityScope::conversation(
        "epoch-conversation-0000",
        AuthorityMode::Write
    )
    .unwrap()]));
    tx.rollback().unwrap();
    drop(c);
    drop(guard);
    assert_eq!(f.store.fence_unobserved_connections(1000).unwrap(), 2);
}
#[test]
fn administration_open_cannot_run_epoch_video_or_global_worker_startup() {
    let f = Fixture::new(1);
    let admin = Store::open_administration(f.store.path(), Limits::default()).unwrap();
    let before = Store::inspect_snapshot(f.store.path()).unwrap();
    assert_eq!(
        admin.fence_unobserved_connections(1000).unwrap_err().code,
        "forbidden"
    );
    assert_eq!(
        admin
            .reconcile_interrupted_video_connections()
            .unwrap_err()
            .code,
        "forbidden"
    );
    assert_eq!(
        admin.fence_transition_workers(1000).unwrap_err().code,
        "forbidden"
    );
    assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
}

#[test]
fn new_owner_in_same_process_and_restored_copy_require_fresh_connection_observations() {
    let Fixture { dir, store, .. } = Fixture::new(1);
    let epoch = store.runtime_epoch().to_owned();
    let backup = dir.path().join("copy.sqlite3");
    store.backup(&backup).unwrap();
    let copy = Store::open(&backup, Limits::default()).unwrap();
    assert_ne!(copy.runtime_epoch(), epoch);
    assert_eq!(
        copy.connection()
            .unwrap()
            .query_row("SELECT state FROM connections", [], |r| r
                .get::<_, String>(0))
            .unwrap(),
        "interrupted"
    );
    assert_eq!(
        store
            .connection()
            .unwrap()
            .query_row("SELECT state FROM connections", [], |r| r
                .get::<_, String>(0))
            .unwrap(),
        "active"
    );
    let path = store.path().to_owned();
    drop(store);
    let next = Store::open(&path, Limits::default()).unwrap();
    assert_ne!(next.runtime_epoch(), epoch);
    let row: (String, u64, Option<String>) = next
        .connection()
        .unwrap()
        .query_row(
            "SELECT state,generation,observed_runtime_id FROM connections",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .unwrap();
    assert_eq!(row, ("interrupted".into(), 5, None));
}

#[test]
fn mounted_prior_slots_honor_fence_unknown_rollback_and_retirement_without_sql() {
    use crate::connection_control::occupied_connections;
    use crate::transitions::private_execution::sip::session_unknown;
    thread_local! {
        static STATEMENTS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    }
    let f = Fixture::new(2);
    f.change(0..1)
        .execute(
            "UPDATE connections SET state='unknown' WHERE id='epoch-connection-0000'",
            [],
        )
        .unwrap();
    // Startup fences the second connection. The unresolved first one must
    // still charge capacity and block only its own Session.
    let f = f.reopen();
    let writer = crate::artifacts::bind_test_writer(&f.store, &[&f.identity, &f.peer]);
    let check = |store: &Store, unknown: bool| {
        let mut c = store.connection().unwrap();
        STATEMENTS.set(0);
        c.trace(Some(|_| STATEMENTS.set(STATEMENTS.get() + 1)));
        assert_eq!(occupied_connections(&c).unwrap(), usize::from(unknown));
        // Public initial telephone reservations charge the interrupted
        // sibling until explicit retirement. Ordinary admission does not.
        assert_eq!(
            crate::transitions::native_command::initial_telephone_slots(&c).unwrap(),
            1 + usize::from(unknown)
        );
        assert_eq!(session_unknown(&c, "epoch-session-0000").unwrap(), unknown);
        assert!(!session_unknown(&c, "epoch-session-0001").unwrap());
        assert!(!session_unknown(&c, "absent").unwrap());
        c.trace(None);
        assert_eq!(STATEMENTS.get(), 0);
    };
    check(&f.store, true);
    let retire = "UPDATE connections SET state='retired' WHERE id='epoch-connection-0000'";
    {
        let mut c = f.change(0..1);
        let tx = c.transaction().unwrap();
        let mark = f.store.authority_writer_boundary.operation_mark().unwrap();
        tx.execute_batch("SAVEPOINT prior_slot").unwrap();
        assert_eq!(tx.execute(retire, []).unwrap(), 1);
        assert_eq!(occupied_connections(&tx).unwrap(), 0);
        assert!(!session_unknown(&tx, "epoch-session-0000").unwrap());
        tx.execute_batch("ROLLBACK TO prior_slot; RELEASE prior_slot")
            .unwrap();
        f.store
            .authority_writer_boundary
            .restore_operations(mark)
            .unwrap();
        assert_eq!(occupied_connections(&tx).unwrap(), 1);
        assert!(session_unknown(&tx, "epoch-session-0000").unwrap());
        assert_eq!(tx.execute(retire, []).unwrap(), 1);
        assert_eq!(occupied_connections(&tx).unwrap(), 0);
        tx.rollback().unwrap();
    }
    check(&f.store, true);
    assert_eq!(f.change(0..1).execute(retire, []).unwrap(), 1);
    check(&f.store, false);
    drop(writer);
    let f = f.reopen();
    let _writer = crate::artifacts::bind_test_writer(&f.store, &[]);
    check(&f.store, false);
}
