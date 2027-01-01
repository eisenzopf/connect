#![allow(clippy::unwrap_used)]
use super::*;
use crate::changed_rows::Changed as _;
mod continuation;
mod mixed_order;
mod roster;
use crate::{AuthorityMode, AuthorityScope, Scope};
use connect_protocol::{membership::*, messages::*, Limits, Operation, Outcome};
struct Fixture {
    // Keep the installed Session reader alive for the entire cursor lifetime.
    session_host: std::sync::OnceLock<crate::connection_control::TaskSessionHost>,
    // A signed offer stays live only while its registration lease is held.
    offers: std::sync::Mutex<Vec<crate::SessionOfferLease>>,
    dir: tempfile::TempDir,
    store: Store,
    ids: Vec<String>,
    keys: Vec<String>,
    cid: String,
}
impl Fixture {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let store =
            Store::initialize_owned_for_test(&dir.path().join("state.sqlite3"), Limits::default())
                .unwrap();
        let f = Self::from_store(dir, store);
        // Creation has already appended durable facts. The mounted history
        // reader must participate even before the first Session starts.
        f.session_host
            .get_or_init(|| f.store.session_host_for_test());
        f
    }

    fn from_store(dir: tempfile::TempDir, store: Store) -> Self {
        let mut ids = vec![];
        let mut keys = vec![];
        for alias in ["alice", "bob", "carol"] {
            let id = store.create_identity(alias).unwrap().id;
            keys.push(
                store
                    .issue(&id, Scope::operator(), crate::now() + 3600)
                    .unwrap()
                    .id,
            );
            ids.push(id);
        }
        let Outcome::Conversation(conv) = store
            .execute(
                &keys[0],
                &Operation::Create {
                    request_id: "create".into(),
                    request: connect_protocol::conversations::CreateRequest::persistent(
                        ids[1..].to_vec(),
                    ),
                },
            )
            .unwrap()
        else {
            panic!()
        };
        // Operator snapshots include session_get. Install the same empty
        // in-memory directory a running service has before its first opening.
        store.load_runtime_memberships().unwrap();
        Self {
            session_host: Default::default(),
            offers: Default::default(),
            dir,
            store,
            ids,
            keys,
            cid: conv.id,
        }
    }
    /// The same members in a room the installation closes when it is idle.
    /// The Store settles no explicit close: the Conversation owner does.
    fn brief(mut self, clock: &crate::test_clock::Clock, at: i64) -> Self {
        clock.set(at);
        self.cid = self.brief_room("brief-room", 10);
        self
    }
    fn brief_room(&self, id: &str, idle: u64) -> String {
        let mut request =
            connect_protocol::conversations::CreateRequest::persistent(self.ids[1..].to_vec());
        request.policy = connect_protocol::conversations::ConversationPolicy::Ephemeral;
        request.idle_close_secs = Some(idle);
        let Outcome::Conversation(room) = self
            .store
            .execute(
                &self.keys[0],
                &Operation::Create {
                    request_id: id.into(),
                    request,
                },
            )
            .unwrap()
        else {
            panic!("conversation")
        };
        room.id
    }
    fn closures(&self, cid: &str) -> u64 {
        let c = self.store.connection().unwrap();
        let room = crate::membership::journal::room(&c, cid).unwrap().key;
        c.query_row(
            "SELECT COUNT(*) FROM durable_journal_facts
             WHERE conversation_k=?1 AND CAST(body AS TEXT) LIKE '{\"expiry\":%'",
            [room],
            |r| r.get(0),
        )
        .unwrap()
    }
    fn snapshot(&self, n: usize, limit: u32) -> SnapshotPage {
        self.store
            .conversation_snapshot(
                &self.keys[n],
                &self.cid,
                SnapshotQuery {
                    page: None,
                    limit: Some(limit),
                },
            )
            .unwrap()
    }
    fn events(&self, n: usize, cursor: &str, limit: u32) -> EventPage {
        self.store
            .conversation_events(
                &self.keys[n],
                &self.cid,
                EventQuery {
                    after: Some(cursor.into()),
                    limit: Some(limit),
                    ..Default::default()
                },
            )
            .unwrap()
    }
    fn participant(&self, n: usize) -> String {
        self.store
            .membership_snapshot(&self.keys[0], &self.cid)
            .unwrap()
            .participants
            .into_iter()
            .find(|p| p.identity_id == self.ids[n])
            .unwrap()
            .participant_id
    }
    fn change_member(&self, by: usize, id: &str, change: MembershipAction) {
        let current = self
            .store
            .membership_snapshot(&self.keys[by], &self.cid)
            .unwrap();
        self.store
            .execute_membership(
                &self.keys[by],
                MembershipRequest {
                    operation_id: id.into(),
                    conversation_id: self.cid.clone(),
                    expected_revision: current.revision,
                    change,
                },
            )
            .unwrap();
    }
    fn roster(&self, sid: &str) -> crate::RuntimeRoster {
        self.session_host
            .get()
            .unwrap()
            .roster_before_removal(&self.keys[0], &self.cid, sid)
    }
    /// The Session owner answers a member change with its next roster.
    fn publish_next(&self, mut roster: crate::RuntimeRoster) {
        roster.conversation_revision = self
            .store
            .membership_snapshot(&self.keys[0], &self.cid)
            .unwrap()
            .revision;
        roster.session.revision += 1;
        roster.session.topology_revision += 1;
        self.store.publish_runtime_roster(roster).unwrap();
    }
    fn conversation_fixture_writer(&self) -> crate::installation_ownership::ConnectionGuard<'_> {
        let scope = AuthorityScope::conversation(&self.cid, AuthorityMode::Write).unwrap();
        let writer = self.store.try_acquire_authority(&[scope]).unwrap();
        self.store.connection_with_authority(&writer).unwrap()
    }

    fn send(&self, id: &str, to: usize, body: &str) {
        self.store
            .execute(
                &self.keys[0],
                &Operation::Send {
                    request_id: id.into(),
                    conversation_id: self.cid.clone(),
                    message: MessageDraft::text(
                        MessageAudience::Participants(vec![self.participant(to)]),
                        body,
                    ),
                },
            )
            .unwrap();
    }
}
#[test]
fn snapshot_pages_freeze_one_revision_and_watermark_while_new_facts_catch_up() {
    let f = Fixture::new();
    let first = f.snapshot(1, 1);
    let mut next = first.next.clone();
    let mut items = first.items.clone();
    f.store
        .execute_membership(
            &f.keys[0],
            MembershipRequest {
                operation_id: "role".into(),
                conversation_id: f.cid.clone(),
                expected_revision: 0,
                change: MembershipAction::UpdateRole {
                    participant_id: f.participant(2),
                    role: "observer".into(),
                },
            },
        )
        .unwrap();
    while let Some(token) = next {
        let page = f
            .store
            .conversation_snapshot(
                &f.keys[1],
                &f.cid,
                SnapshotQuery {
                    page: Some(token),
                    limit: Some(1),
                },
            )
            .unwrap();
        assert_eq!(page.snapshot_id, first.snapshot_id);
        assert_eq!(page.revision, 0);
        assert_eq!(page.cursor, first.cursor);
        items.extend(page.items);
        next = page.next;
    }
    assert_eq!(items.len(), 4);
    assert!(items.iter().any(|i|matches!(i,SnapshotItem::Participant(m) if m.identity_id==f.ids[2] && m.role=="participant")));
    let events = f.events(1, &first.cursor, 1);
    assert_eq!(events.events.len(), 1);
    assert!(!events.has_more);
    assert!(
        matches!(&events.events[0].data,JournalData::Membership{role:Some(role),..}if role=="observer")
    );
    assert_eq!(events.events[0].revision, 1);
    assert!(events.events[0].observed_at > 0);
    assert_eq!(
        f.events(1, &first.cursor, 1).events[0].event_id,
        events.events[0].event_id
    );
    assert!(f.events(1, &events.cursor, 1).events.is_empty());
    assert_eq!(f.snapshot(1, 1).revision, 1);
}
#[test]
fn private_audiences_and_current_recipient_ceilings_are_filtered_before_page_limits() {
    let f = Fixture::new();
    let first = f.snapshot(1, 1);
    f.send("private", 2, "hidden");
    f.send("visible", 1, "for bob");
    f.send("last-private", 2, "also hidden");
    let page = f.events(1, &first.cursor, 1);
    assert_eq!(page.events.len(), 1);
    assert!(!page.has_more);
    assert!(matches!(&page.events[0].data,JournalData::Message(m)if m.body=="for bob"));
    let narrow = f
        .store
        .issue(
            &f.ids[1],
            Scope {
                operations: vec!["conversation.subscribe".into(), "history".into()],
                recipients: vec![f.ids[2].clone()],
            },
            crate::now() + 300,
        )
        .unwrap();
    let query = |cursor| EventQuery {
        after: Some(cursor),
        limit: Some(1),
        ..Default::default()
    };
    assert_eq!(
        f.store
            .conversation_events(&narrow.id, &f.cid, query(first.cursor.clone()))
            .unwrap_err()
            .code,
        "forbidden",
        "a scope change requires a new authorized snapshot"
    );
    let limited = f
        .store
        .issue(
            &f.ids[1],
            Scope {
                operations: vec![
                    "conversation.get".into(),
                    "conversation.subscribe".into(),
                    "history".into(),
                ],
                recipients: vec![f.ids[2].clone()],
            },
            crate::now() + 300,
        )
        .unwrap();
    let reset = f
        .store
        .conversation_events(&limited.id, &f.cid, query(first.cursor))
        .unwrap();
    assert!(reset.resync_required && reset.snapshot.is_some() && reset.lease.is_none());
    f.send("also-visible", 1, "for bob only");
    let denied = f
        .store
        .conversation_events(&limited.id, &f.cid, query(reset.cursor))
        .unwrap();
    assert!(!denied.resync_required);
    assert!(denied.events.is_empty());
    assert!(!denied.has_more);
    assert_ne!(page.cursor, denied.cursor); // AEAD nonces expose no sequence/count.
    assert!(page.cursor.starts_with("ev1_"));
}
#[test]
fn queued_snapshot_pages_recheck_revocation_membership_epochs_and_hidden_items() {
    let f = Fixture::new();
    let first = f.snapshot(1, 1);
    let carol = f.participant(2);
    f.store
        .execute_membership(
            &f.keys[0],
            MembershipRequest {
                operation_id: "remove".into(),
                conversation_id: f.cid.clone(),
                expected_revision: 0,
                change: MembershipAction::Remove {
                    participant_id: carol,
                    reason: None,
                },
            },
        )
        .unwrap();
    let page = f
        .store
        .conversation_snapshot(
            &f.keys[1],
            &f.cid,
            SnapshotQuery {
                page: first.next.clone(),
                limit: Some(100),
            },
        )
        .unwrap();
    assert!(!page
        .items
        .iter()
        .any(|i| matches!(i,SnapshotItem::Participant(m)if m.identity_id==f.ids[2])));
    assert!(!page.has_more);
    f.store
        .execute_provisioning(
            &f.keys[0],
            connect_protocol::provisioning::ProvisioningCommand::RevokeCredential {
                operation_id: "snapshot-revoke-current-bob".into(),
                credential_id: f.keys[1].clone(),
            },
        )
        .unwrap();
    assert_eq!(
        f.store
            .conversation_snapshot(
                &f.keys[1],
                &f.cid,
                SnapshotQuery {
                    page: first.next,
                    limit: Some(1)
                }
            )
            .unwrap_err()
            .code,
        "unauthorized"
    );
    let alice = f.snapshot(0, 1);
    let before_epoch = f.store.membership_snapshot(&f.keys[0], &f.cid).unwrap();
    let old_epoch = before_epoch
        .participants
        .iter()
        .find(|p| p.identity_id == f.ids[0])
        .unwrap()
        .membership_epoch;
    f.store
        .execute_membership(
            &f.keys[0],
            MembershipRequest {
                operation_id: "snapshot-alice-real-leave".into(),
                conversation_id: f.cid.clone(),
                expected_revision: before_epoch.revision,
                change: MembershipAction::Leave {},
            },
        )
        .unwrap();
    // The unchanged actual operator credential may manage membership after
    // leaving; no new credential/scope or synthetic membership row is used.
    let left_revision = crate::membership::journal::room(&f.store.connection().unwrap(), &f.cid)
        .unwrap()
        .revision;
    f.store
        .execute_membership(
            &f.keys[0],
            MembershipRequest {
                operation_id: "snapshot-alice-real-rejoin".into(),
                conversation_id: f.cid.clone(),
                expected_revision: left_revision,
                change: MembershipAction::Add {
                    identity_id: f.ids[0].clone(),
                    kind: connect_protocol::provisioning::IdentityKind::Human,
                    role: "participant".into(),
                },
            },
        )
        .unwrap();
    let current = f.store.membership_snapshot(&f.keys[0], &f.cid).unwrap();
    assert!(
        current
            .participants
            .iter()
            .find(|p| p.identity_id == f.ids[0])
            .unwrap()
            .membership_epoch
            > old_epoch
    );
    assert_eq!(
        f.store
            .conversation_snapshot(
                &f.keys[0],
                &f.cid,
                SnapshotQuery {
                    page: alice.next,
                    limit: Some(1)
                }
            )
            .unwrap_err()
            .code,
        "forbidden"
    );
    assert_eq!(
        f.store
            .conversation_events(
                &f.keys[0],
                &f.cid,
                EventQuery {
                    after: Some(alice.cursor),
                    ..Default::default()
                }
            )
            .unwrap_err()
            .code,
        "forbidden"
    );
}
#[test]
fn durable_retention_gaps_resync_but_filtered_gaps_and_duplicate_reads_do_not() {
    let f = Fixture::new();
    let first = f.snapshot(1, 1);
    f.send("message", 1, "hello");
    assert!(!f.events(1, &first.cursor, 1).resync_required);
    // Facts are never pruned; only an aged ordinary event is.
    crate::journal_append::append(
        &f.store.connection().unwrap(),
        crate::journal_append::JournalRow {
            observed_at: Some(1),
            ..crate::journal_append::JournalRow::new(
                "aged-event",
                &f.ids[1],
                &f.cid,
                "conversation_created",
            )
        },
    )
    .unwrap();
    assert!(
        f.store
            .prune_conversation_journal(crate::now() - 30 * 86400, 1000)
            .unwrap()
            > 0
    );
    let gap = f.events(1, &first.cursor, 1);
    assert!(gap.resync_required);
    assert!(gap.snapshot.is_some());
    assert!(gap.events.is_empty());
    assert!(!f.events(1, &gap.cursor, 1).resync_required);
    assert_eq!(
        f.store
            .prune_conversation_journal(crate::now(), 1)
            .unwrap_err()
            .code,
        "invalid-request"
    );
}
#[test]
fn runtime_history_retention_prunes_with_conversation_reader_held() {
    use crate::{AuthorityMode, AuthorityScope};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("ephemeral-state");
    let owner = Store::acquire_ephemeral_ownership(&path).unwrap();
    let store = Store::initialize_ephemeral(&path, Limits::default(), &owner).unwrap();
    crate::records::fixture::own_ephemeral(&store);
    let f = Fixture::from_store(dir, store);
    let _history = f.store.empty_session_history_for_test();
    let cursor = f.snapshot(0, 1).cursor;
    let before = crate::now() - 3600;
    let write = AuthorityScope::conversation(&f.cid, AuthorityMode::Write).unwrap();
    let proof = f.store.try_acquire_authority(&[write]).unwrap();
    {
        let c = f.store.connection_with_authority(&proof).unwrap();
        for (id, observed_at) in [
            ("old-origin", before - 1),
            ("old-reply", before - 1),
            ("eligible", before),
            ("recent", before + 1),
        ] {
            crate::journal_append::append(
                &c,
                crate::journal_append::JournalRow {
                    observed_at: Some(observed_at),
                    ..crate::journal_append::JournalRow::new(
                        id,
                        &f.ids[0],
                        &f.cid,
                        "conversation_changed",
                    )
                },
            )
            .unwrap();
        }
        // Dependencies a prior installation recorded. Their grant and room
        // are owner-issued here, so no SQL parent row exists for them.
        c.execute_batch("PRAGMA foreign_keys=OFF").unwrap();
        c.execute(
            "INSERT INTO tasks(id,owner_id,credential_id,conversation_id,scope_json,state,
                               revision,expires_at,initiating_event_id,created_at,updated_at)
             VALUES('task',?1,?2,?3,'{}','running',0,?4,'old-origin',?5,?5)",
            rusqlite::params![f.ids[0], f.keys[0], f.cid, before + 7200, before],
        )
        .unwrap();
        c.execute(
            "INSERT INTO task_replies(event_id,task_id) VALUES('old-reply','task')",
            [],
        )
        .unwrap();
        c.execute_batch("PRAGMA foreign_keys=ON").unwrap();
    }
    drop(proof);
    let read = AuthorityScope::conversation(&f.cid, AuthorityMode::Read).unwrap();
    let held = f.store.try_acquire_authority(&[read]).unwrap();
    {
        let mut c = f.store.try_connection().unwrap();
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .unwrap();
        let (rows, permit) = f
            .store
            .authority_writer_boundary
            .capture_journal_retention(&f.store, &tx, before, 1)
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert!(tx
            .execute("DELETE FROM journal WHERE id='recent'", [])
            .is_err());
        tx.execute("DELETE FROM journal WHERE sequence=?1", [rows[0]])
            .changed();
        tx.execute_batch("ROLLBACK").unwrap();
        assert!(tx
            .execute("DELETE FROM journal WHERE sequence=?1", [rows[0]])
            .is_err());
        drop(permit);
    }
    let mut history = crate::RuntimeHistoryCursor::default();
    // Both old dependencies occupy their own scan window. The third page
    // reclaims the eligible event and atomically advances the cursor floor.
    for _ in 0..3 {
        let started = crate::now();
        let next = f
            .store
            .sweep_runtime_history_at(&mut history, before, 1)
            .unwrap();
        // A full page asks for the next one at once.
        assert!(next.is_some_and(|at| (started..=crate::now()).contains(&at)));
    }
    assert_eq!(f.store.prune_journal_before(before, 1).unwrap(), 0);
    {
        let c = f.store.connection().unwrap();
        // General SQL still cannot use the history exception after the sweep.
        assert!(c
            .execute("DELETE FROM journal WHERE id='recent'", [])
            .is_err());
        for id in ["old-origin", "old-reply", "recent"] {
            assert!(c
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM journal WHERE id=?1)",
                    [id],
                    |r| r.get::<_, bool>(0),
                )
                .unwrap());
        }
        assert!(!c
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM journal WHERE id='eligible')",
                [],
                |r| r.get::<_, bool>(0),
            )
            .unwrap());
    }
    // With nothing left to scan, the next sweep waits for the exact second
    // the oldest younger row reaches the minimum age.
    let mut rest = crate::RuntimeHistoryCursor::default();
    assert_eq!(
        f.store
            .sweep_runtime_history_at(&mut rest, before, 128)
            .unwrap(),
        Some(before + 1 + crate::RuntimeHistoryCursor::MINIMUM_AGE)
    );
    drop(held);
    let page = f.events(0, &cursor, 1);
    assert!(page.resync_required);
    assert!(page.snapshot.is_some());
    assert!(!f.events(0, &page.cursor, 1).resync_required);
}

#[test]
fn runtime_history_retention_reuses_pages_across_one_hour_boundaries() {
    use crate::{AuthorityMode, AuthorityScope};

    const ROWS_PER_WAVE: u32 = 256;
    const PAGE_SIZE: u32 = 128;
    const WAVES: i64 = 6;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("ephemeral-state");
    let owner = Store::acquire_ephemeral_ownership(&path).unwrap();
    let store = Store::initialize_ephemeral(&path, Limits::default(), &owner).unwrap();
    crate::records::fixture::own_ephemeral(&store);
    let f = Fixture::from_store(dir, store);
    let clock_end = crate::now();
    let oldest = clock_end - (WAVES + 1) * 3600;
    let payload = serde_json::json!({ "fixture": "payload".repeat(1100) }).to_string();
    let mut history = crate::RuntimeHistoryCursor::default();
    let mut peak_pages = Vec::new();
    for wave in 0..WAVES {
        let timestamp = oldest + wave * 3600;
        {
            let write = AuthorityScope::conversation(&f.cid, AuthorityMode::Write).unwrap();
            let proof = f.store.try_acquire_authority(&[write]).unwrap();
            let mut c = f.store.connection_with_authority(&proof).unwrap();
            let tx = c.transaction().unwrap();
            {
                let rows: Vec<_> = (0..ROWS_PER_WAVE)
                    .map(|row| crate::journal_append::JournalRow {
                        observed_at: Some(timestamp),
                        data_json: Some(payload.to_string()),
                        ..crate::journal_append::JournalRow::new(
                            format!("wave-{wave}-{row}"),
                            &f.ids[0],
                            &f.cid,
                            "conversation_changed",
                        )
                    })
                    .collect();
                crate::journal_append::append_all(&tx, &rows).unwrap();
            }
            tx.commit().unwrap();
        }
        let count = || -> u32 {
            f.store
                .connection()
                .unwrap()
                .query_row(
                    "SELECT COUNT(*) FROM journal WHERE observed_at=?1",
                    [timestamp],
                    |r| r.get(0),
                )
                .unwrap()
        };
        f.store
            .sweep_runtime_history_at(&mut history, timestamp - 1, PAGE_SIZE)
            .unwrap();
        assert_eq!(count(), ROWS_PER_WAVE);
        if wave == 0 {
            let reader = f.store.session_readers.lifecycle().unwrap();
            reader.execute_batch("BEGIN").unwrap();
            let snapshot_count: u32 = reader
                .query_row(
                    "SELECT COUNT(*) FROM journal WHERE observed_at=?1",
                    [timestamp],
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(snapshot_count, ROWS_PER_WAVE);
            let refusal = f
                .store
                .sweep_runtime_history_at(&mut history, timestamp, PAGE_SIZE)
                .unwrap_err();
            assert_eq!(refusal.code, "authority-busy");
            reader.execute_batch("ROLLBACK").unwrap();
            assert_eq!(count(), ROWS_PER_WAVE);
        }
        f.store
            .sweep_runtime_history_at(&mut history, timestamp, PAGE_SIZE)
            .unwrap();
        assert_eq!(count(), ROWS_PER_WAVE - PAGE_SIZE);
        f.store
            .sweep_runtime_history_at(&mut history, timestamp, PAGE_SIZE)
            .unwrap();
        assert_eq!(count(), 0);
        // A final empty window wraps the scan without revisiting old payload.
        f.store
            .sweep_runtime_history_at(&mut history, timestamp, PAGE_SIZE)
            .unwrap();
        let c = f.store.connection().unwrap();
        let pages: u32 = c
            .pragma_query_value(None, "page_count", |r| r.get(0))
            .unwrap();
        let reusable: u32 = c
            .pragma_query_value(None, "freelist_count", |r| r.get(0))
            .unwrap();
        assert!(
            reusable >= ROWS_PER_WAVE,
            "wave {wave}: {reusable} reusable pages"
        );
        peak_pages.push(pages);
    }
    let peak = peak_pages[2..].iter().max().unwrap();
    let warm = peak_pages[2..].iter().min().unwrap();
    assert!(
        peak - warm <= 8,
        "SQLite allocation failed to stabilize: {peak_pages:?}"
    );
    eprintln!("SQLite page count after each retained wave: {peak_pages:?}");
    f.store.integrity_check().unwrap();
}

#[test]
fn eviction_and_restart_invalidate_bounded_snapshots_without_pinning_database_state() {
    let f = Fixture::new();
    let first = f.snapshot(0, 1);
    let _ = f.snapshot(0, 1);
    let _ = f.snapshot(0, 1);
    assert_eq!(f.store.events.snapshots.lock().unwrap().len(), 2);
    assert_eq!(
        f.store
            .conversation_snapshot(
                &f.keys[0],
                &f.cid,
                SnapshotQuery {
                    page: first.next,
                    limit: Some(1)
                }
            )
            .unwrap_err()
            .code,
        "resync-required"
    );
    let fresh = f.snapshot(0, 1);
    let reopened =
        Store::open_owned_for_test(&f.dir.path().join("state.sqlite3"), Limits::default()).unwrap();
    assert_eq!(
        reopened
            .conversation_snapshot(
                &f.keys[0],
                &f.cid,
                SnapshotQuery {
                    page: fresh.next,
                    limit: Some(1)
                }
            )
            .unwrap_err()
            .code,
        "resync-required"
    );
    assert!(
        !reopened
            .conversation_events(
                &f.keys[0],
                &f.cid,
                EventQuery {
                    after: Some(fresh.cursor),
                    ..Default::default()
                }
            )
            .unwrap()
            .resync_required
    );
}
#[test]
fn subscription_lease_expires_explicitly_and_resuming_with_a_fresh_exchange_is_bounded() {
    let f = Fixture::new();
    let first = f.snapshot(1, 1);
    let page = f
        .store
        .conversation_events(
            &f.keys[1],
            &f.cid,
            EventQuery {
                after: Some(first.cursor),
                lease_seconds: Some(1),
                ..Default::default()
            },
        )
        .unwrap();
    assert!(page.expires_at.unwrap() <= crate::now() + 1);
    std::thread::sleep(std::time::Duration::from_millis(1100));
    let resumed = f
        .store
        .conversation_events(
            &f.keys[1],
            &f.cid,
            EventQuery {
                after: Some(page.cursor),
                lease: page.lease,
                ..Default::default()
            },
        )
        .unwrap();
    assert!(resumed.resync_required);
    assert!(resumed.lease.is_none());
    assert!(resumed.snapshot.is_some());
    let fresh = f
        .store
        .conversation_events(
            &f.keys[1],
            &f.cid,
            EventQuery {
                after: Some(resumed.cursor),
                ..Default::default()
            },
        )
        .unwrap();
    assert!(!fresh.resync_required);
    assert!(fresh.lease.is_some());
}
#[test]
fn encrypted_cursors_reject_cross_identity_conversation_purpose_and_tampering() {
    let f = Fixture::new();
    let first = f.snapshot(0, 1);
    assert_eq!(
        f.store
            .conversation_events(
                &f.keys[1],
                &f.cid,
                EventQuery {
                    after: Some(first.cursor.clone()),
                    ..Default::default()
                }
            )
            .unwrap_err()
            .code,
        "forbidden"
    );
    let mut corrupt = first.cursor.clone().into_bytes();
    corrupt[12] = if corrupt[12] == b'a' { b'b' } else { b'a' };
    assert_eq!(
        f.events_error(&String::from_utf8(corrupt).unwrap()),
        "invalid-request"
    );
    assert_eq!(
        f.events_error(first.next.as_deref().unwrap()),
        "invalid-request"
    );
}
impl Fixture {
    fn events_error(&self, token: &str) -> String {
        self.store
            .conversation_events(
                &self.keys[0],
                &self.cid,
                EventQuery {
                    after: Some(token.into()),
                    ..Default::default()
                },
            )
            .unwrap_err()
            .code
    }
}

impl Fixture {
    /// Alice and Bob are present in one Session of the installed host.
    fn live_session(&self) -> String {
        self.session_host
            .get_or_init(|| self.store.session_host_for_test());
        let Outcome::Session(session) = self
            .store
            .execute(
                &self.keys[0],
                &Operation::SessionInvite {
                    request_id: "invite".into(),
                    conversation_id: self.cid.clone(),
                    participant_id: self.ids[1].clone(),
                    media: vec!["audio".into()],
                },
            )
            .unwrap()
        else {
            panic!()
        };
        self.store
            .execute(
                &self.keys[1],
                &Operation::SessionAccept {
                    request_id: "accept".into(),
                    conversation_id: self.cid.clone(),
                    session_id: session.id.clone(),
                },
            )
            .unwrap();
        session.id
    }
    /// Alice's verified endpoint and its device, issued by the owner.
    fn endpoint(&self, name: &str, port: u16) -> (String, String) {
        let endpoint = crate::provisioning::endpoint_fixture::verified(
            &self.store,
            &self.keys[0],
            &self.ids[0],
            name,
            "fixture",
            connect_protocol::provisioning::EndpointTransport::Quic,
            &format!("quic://localhost:{port}"),
        );
        (endpoint, format!("device-{name}"))
    }
    /// Alice's signed native offer from that device.
    fn offer(&self, sid: &str, connection: &str, device: &str) -> crate::PeerAuthorityRequest {
        use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
        let key = format!("key-{connection}");
        let public = ed25519_dalek::SigningKey::from_bytes(&rand::random())
            .verifying_key()
            .to_bytes();
        self.store
            .execute_provisioning(
                &self.keys[0],
                connect_protocol::provisioning::ProvisioningCommand::SigningKey {
                    operation_id: format!("enroll-{key}"),
                    identity_id: self.ids[0].clone(),
                    credential_id: self.keys[0].clone(),
                    device_id: device.into(),
                    key_id: key.clone(),
                    algorithm: connect_protocol::provisioning::SigningAlgorithm::EdDSA,
                    public_key: URL_SAFE_NO_PAD.encode(public),
                    not_before: crate::now() - 1,
                    expires_at: crate::now() + 300,
                    expected_revision: None,
                },
            )
            .unwrap();
        crate::PeerAuthorityRequest {
            credentials: vec![self.keys[0].clone()],
            device: crate::PeerDeviceClaim {
                id: device.into(),
                kind: "fixture".into(),
                platform: "isolated-fixture".into(),
            },
            key_id: key,
            algorithm: "EdDSA".into(),
            command: crate::PeerCommand::NativeConnectionOffer(self.intent(sid, connection)),
        }
    }
    fn intent(
        &self,
        sid: &str,
        connection: &str,
    ) -> connect_protocol::connection_control::OfferIntent {
        connect_protocol::connection_control::OfferIntent {
            operation_id: format!("offer-{connection}"),
            conversation_id: self.cid.clone(),
            session_id: sid.into(),
            connection_id: connection.into(),
            by_participant: Some(self.participant(0)),
            expected_revision: None,
            offer: serde_json::json!({
                "substrate":"quic", "capabilities":{},
                "streams_offered":[{"id":"audio","kind":"audio",
                    "direction":"sendrecv","codec_preferences":["opus"]}]
            }),
        }
    }
    /// One registered, ready connection held by the Session owner. The
    /// controlled observation is not a claim of physical media readiness.
    fn live_source(&self) -> (String, String) {
        let sid = self.live_session();
        let connection = "source-connection";
        let (_, device) = self.endpoint("source", 4444);
        let request = self.offer(&sid, connection, &device);
        let lease = std::thread::scope(|scope| {
            scope
                .spawn(|| {
                    tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .build()
                        .unwrap()
                        .block_on(
                            self.store
                                .register_offer_for_test(&self.keys[0], &request, true),
                        )
                })
                .join()
                .unwrap()
        });
        assert_eq!(lease.origin().generation(), 1);
        self.offers.lock().unwrap().push(lease);
        (sid, connection.into())
    }
    /// One admitted preparation, the installed source a base capture reads.
    fn prepared_source(&self) -> (String, String) {
        let sid = self.live_session();
        let (endpoint, _) = self.endpoint("source", 4444);
        let mut intent = self.intent(&sid, "source-connection");
        intent.expected_revision = Some(0);
        let request = connect_protocol::connection_control::PrepareRequest::new(intent, endpoint);
        let Outcome::ConnectionPrepared(value) = self
            .store
            .execute(&self.keys[0], &Operation::ConnectionPrepare { request })
            .unwrap()
        else {
            panic!("prepared connection")
        };
        (sid, value.connection_id)
    }
    fn live_observation() -> (Self, String, String, impl Sized) {
        let (store, dir, host, keys, cid, connection, leases) =
            Store::observation_fixture_for_test();
        let ids = keys
            .iter()
            .map(|key| store.revalidate(key).unwrap().identity_id)
            .collect();
        let fixture = Self {
            session_host: host.into(),
            offers: Default::default(),
            dir,
            store,
            ids,
            keys,
            cid,
        };
        (fixture, "session".into(), connection, leases)
    }
    fn source(&self, connection: &str) -> crate::SessionObservationSource {
        self.store
            .bind_session_observation_source(
                &self.keys[0],
                connection,
                "fixture",
                "provider-call",
                &[self.participant(0)],
                ObservationCapabilities {
                    transcript: true,
                    speech: false,
                    actions: vec!["request-assistance".into()],
                },
            )
            .unwrap()
    }
    fn transcript(text: &str) -> ObservationDraft {
        ObservationDraft::Transcript {
            text: text.into(),
            completeness: TranscriptCompleteness::Interim,
            turn_id: Some("turn-one".into()),
            fragment_id: Some("fragment-one".into()),
        }
    }
    fn observations(&self, n: usize, sid: &str, after: Option<String>) -> ObservationPage {
        self.store
            .session_observations(
                &self.keys[n],
                &self.cid,
                sid,
                ObservationQuery {
                    after,
                    limit: Some(100),
                    ..Default::default()
                },
            )
            .unwrap()
    }
}
#[test]
fn transient_sources_bind_scope_provenance_private_audience_and_declared_capabilities() {
    let (f, sid, connection, _leases) = Fixture::live_observation();
    let source = f.source(&connection);
    let data = Fixture::transcript("private words");
    assert!(!format!("{data:?}").contains("private words"));
    let id = f
        .store
        .publish_session_observation(&source, "fragment", data.clone())
        .unwrap();
    let same_source = f.source(&connection);
    assert_eq!(
        id,
        f.store
            .publish_session_observation(&same_source, "fragment", data)
            .unwrap()
    );
    assert_eq!(
        f.store
            .publish_session_observation(&source, "fragment", Fixture::transcript("changed"))
            .unwrap_err()
            .code,
        "conflict"
    );
    assert_eq!(
        f.store
            .publish_session_observation(
                &source,
                "speech",
                ObservationDraft::Speech {
                    state: SpeechState::Started,
                    turn_id: None
                }
            )
            .unwrap_err()
            .code,
        "unsupported-capability"
    );
    let action = ObservationDraft::ActionRequest {
        action: "request-assistance".into(),
        provider_tool_call_id: "tool-one".into(),
        arguments: serde_json::json!({"untrusted":"proposal"}),
        turn_id: None,
    };
    let before: u32 = f
        .store
        .connection()
        .unwrap()
        .query_row("SELECT COUNT(*) FROM operations", [], |r| r.get(0))
        .unwrap();
    f.store
        .publish_session_observation(&source, "action", action)
        .unwrap();
    let alice = f.observations(0, &sid, None);
    assert_eq!(alice.observations.len(), 2);
    assert_eq!(alice.routes.len(), 1);
    assert!(!alice.routes[0].capabilities.speech);
    assert_eq!(alice.observations[0].connection_id, connection);
    assert_eq!(alice.observations[0].generation, 1);
    assert_eq!(alice.observations[0].source.correlation_id, "provider-call");
    let bob = f.observations(1, &sid, None);
    assert!(bob.observations.is_empty());
    assert!(bob.routes.is_empty());
    let after: u32 = f
        .store
        .connection()
        .unwrap()
        .query_row("SELECT COUNT(*) FROM operations", [], |r| r.get(0))
        .unwrap();
    assert_eq!(
        before, after,
        "an action proposal cannot execute an operation"
    );
    assert!(serde_json::from_value::<ObservationDraft>(serde_json::json!({"kind":"speech","state":"started","turn_id":null,"connection_id":"forged"})).is_err());
}
#[test]
fn slow_observation_consumers_resync_with_bounded_memory_without_private_gap_counts() {
    let (f, sid, connection, _leases) = Fixture::live_observation();
    let source = f.source(&connection);
    let alice = f.observations(0, &sid, None);
    let bob = f.observations(1, &sid, None);
    for n in 0..300 {
        f.store
            .publish_session_observation(
                &source,
                &format!("fragment-{n}"),
                Fixture::transcript(&format!("words-{n}")),
            )
            .unwrap();
    }
    {
        let buffer = f.store.events.observations.lock().unwrap();
        let (references, bytes) = buffer.occupancy();
        assert_eq!(references, 256);
        assert!(bytes <= 2 * 1024 * 1024);
    }
    let page = f.observations(0, &sid, Some(alice.cursor));
    assert!(page.resync_required);
    assert_eq!(page.observations.len(), 100);
    assert!(page.has_more);
    let second = f.observations(0, &sid, Some(page.cursor));
    assert!(!second.resync_required);
    assert_eq!(second.observations.len(), 100);
    assert!(second.has_more);
    let third = f.observations(0, &sid, Some(second.cursor));
    assert_eq!(third.observations.len(), 56);
    assert!(!third.has_more);
    let hidden = f.observations(1, &sid, Some(bob.cursor));
    assert!(!hidden.resync_required);
    assert!(hidden.observations.is_empty());
    assert!(!hidden.has_more);
}
#[test]
fn queued_observations_and_old_publishers_fail_after_connection_generation_or_credential_changes() {
    let (f, sid, connection, _leases) = Fixture::live_observation();
    let source = f.source(&connection);
    f.store
        .publish_session_observation(&source, "before", Fixture::transcript("before replacement"))
        .unwrap();
    f.store.advance_observation_generation_for_test(&connection);
    assert_eq!(
        f.store
            .publish_session_observation(&source, "late", Fixture::transcript("stale callback"))
            .unwrap_err()
            .code,
        "forbidden"
    );
    assert!(f.observations(0, &sid, None).observations.is_empty());
    let replacement = f.source(&connection);
    f.store
        .publish_session_observation(&replacement, "after", Fixture::transcript("fresh"))
        .unwrap();
    let fresh = f.observations(0, &sid, None);
    assert_eq!(fresh.observations.len(), 1);
    assert_eq!(fresh.observations[0].generation, 2);
    let operator = f.store.revalidate(&f.keys[0]).unwrap();
    f.store.revoke(&operator, &f.keys[0]).unwrap();
    assert_eq!(
        f.store
            .publish_session_observation(&replacement, "revoked", Fixture::transcript("no"))
            .unwrap_err()
            .code,
        "forbidden"
    );
    assert!(f.observations(1, &sid, None).observations.is_empty());
}

#[test]
fn operation_progress_preserves_original_fact_state_and_is_not_a_public_room_event() {
    use connect_protocol::transitions::*;
    let f = Fixture::new();
    let sid = f.live_session();
    let (_, device) = f.endpoint("source", 4444);
    let request = f.offer(&sid, "source-connection", &device);
    let alice = f.snapshot(0, 100);
    let bob = f.snapshot(1, 100);
    let proof = f
        .store
        .admit_peer_authority(
            &request,
            &crate::AuthorityWait::new(std::time::Duration::from_secs(1)),
        )
        .unwrap();
    f.store
        .prepare_native_offer_with_peer(
            &f.keys[0],
            &proof,
            Some(connect_protocol::provisioning::EndpointTransport::Quic),
        )
        .unwrap();
    let _attempt = f
        .store
        .begin_native_offer_with_peer(&f.keys[0], &proof)
        .unwrap()
        .unwrap();
    drop(proof);
    f.store
        .execute_operation_action(
            &f.keys[0],
            OperationAction::Cancel {
                operation_id: "cancel-offer".into(),
                target_operation_id: "offer-source-connection".into(),
                reason: None,
            },
        )
        .unwrap();
    let page = f.events(0, &alice.cursor, 100);
    let states = page
        .events
        .iter()
        .filter_map(|event| match &event.data {
            JournalData::Operation {
                operation_id,
                state,
                ..
            } => Some((operation_id.as_str(), *state)),
            _ => None,
        })
        .collect::<Vec<_>>();
    // Each fact keeps the state it recorded. The later attempt and the
    // cancellation do not relabel the admission.
    assert_eq!(
        states,
        vec![
            ("offer-source-connection", OperationState::Accepted),
            ("offer-source-connection", OperationState::Preparing),
            ("cancel-offer", OperationState::Completed),
        ]
    );
    // Bob sees that a public Connection changed, never whose operation did it.
    let theirs = f.events(1, &bob.cursor, 100).events;
    assert!(
        theirs.iter().all(|event| event.operation_id.is_none()
            && matches!(
                event.data,
                JournalData::ConnectionPrepared(_) | JournalData::ConnectionRetired(_)
            )),
        "{theirs:?}"
    );
    let snapshot = f.snapshot(0, 100);
    assert!(snapshot.items.iter().any(|item|matches!(item,SnapshotItem::Operation(record)if record.operation_id=="offer-source-connection"&&record.cancel_requested)));
    assert!(snapshot
        .items
        .iter()
        .any(|item| matches!(item, SnapshotItem::SessionParticipant(_))));
    assert_eq!(alice.cursor.len(), page.cursor.len());
}

#[test]
fn conversation_close_records_its_real_revision_and_failed_mutations_leave_no_context() {
    let at = crate::now();
    let clock = crate::test_clock::Clock::at(at);
    let f = Fixture::new().brief(&clock, at);
    let first = f.snapshot(0, 100);
    assert_eq!(first.revision, 0);
    clock.set(at + 10);
    assert_eq!(
        f.store.check_idle_conversation(&f.cid).unwrap(),
        crate::IdleDecision::Closed
    );
    let page = f.events(0, &first.cursor, 100);
    assert_eq!(page.events.len(), 1);
    assert_eq!(page.events[0].revision, 1);
    assert_eq!(page.events[0].kind, "conversation_closed");
    // No one asked for this close, so it names no one's operation.
    assert_eq!(page.events[0].operation_id, None);
    assert_eq!(f.snapshot(0, 100).revision, 1);
    assert!(f
        .store
        .execute(
            &f.keys[0],
            &Operation::Send {
                request_id: "after-close".into(),
                conversation_id: f.cid.clone(),
                message: MessageDraft::text_all("denied")
            }
        )
        .is_err());
    assert_eq!(
        f.store
            .connection()
            .unwrap()
            .query_row("SELECT COUNT(*) FROM journal_context", [], |r| r
                .get::<_, u32>(0))
            .unwrap(),
        0
    );
}

#[test]
fn artifact_and_receipt_events_use_original_resource_versions_and_real_provenance() {
    use connect_protocol::receipts::ClientReceiptState;
    let f = Fixture::new();
    let start = f.snapshot(1, 100);
    let Outcome::Artifact(file) = f
        .store
        .execute(
            &f.keys[0],
            &Operation::ArtifactBegin {
                request_id: "file".into(),
                conversation_id: f.cid.clone(),
                to: MessageAudience::all(),
                name: "test.txt".into(),
                media_type: "text/plain".into(),
                size: 3,
                sha256: hex::encode(Sha256::digest(b"abc")),
                expires_at: None,
            },
        )
        .unwrap()
    else {
        panic!()
    };
    f.store
        .execute(
            &f.keys[0],
            &Operation::ArtifactAppend {
                request_id: "chunk".into(),
                conversation_id: f.cid.clone(),
                artifact_id: file.id.clone(),
                offset: 0,
                data: "YWJj".into(),
            },
        )
        .unwrap();
    f.store
        .execute(
            &f.keys[0],
            &Operation::ArtifactFinish {
                request_id: "finish".into(),
                conversation_id: f.cid.clone(),
                artifact_id: file.id.clone(),
            },
        )
        .unwrap();
    f.send("text", 1, "receipt source");
    let Outcome::History { messages, .. } = f
        .store
        .execute(
            &f.keys[1],
            &Operation::History {
                conversation_id: f.cid.clone(),
                after: None,
                limit: 100,
            },
        )
        .unwrap()
    else {
        panic!("history")
    };
    let message = messages
        .iter()
        .find(|m| m.body == "receipt source")
        .unwrap()
        .id
        .clone();
    f.store
        .execute(
            &f.keys[1],
            &Operation::MessageReceipt {
                request_id: "delivered".into(),
                conversation_id: f.cid.clone(),
                message_id: message.clone(),
                state: ClientReceiptState::Delivered,
            },
        )
        .unwrap();
    f.store
        .execute(
            &f.keys[1],
            &Operation::ReceiptPreferencesSet {
                request_id: "opt-in".into(),
                conversation_id: f.cid.clone(),
                delivery: true,
                read: true,
            },
        )
        .unwrap();
    f.store
        .execute(
            &f.keys[1],
            &Operation::MessageReceipt {
                request_id: "read".into(),
                conversation_id: f.cid.clone(),
                message_id: message,
                state: ClientReceiptState::Read,
            },
        )
        .unwrap();
    let page = f.events(1, &start.cursor, 100);
    assert_eq!(
        page.events
            .iter()
            .filter(|event| matches!(&event.data,JournalData::Artifact(a)if a.id==file.id))
            .map(|event| event.revision)
            .collect::<Vec<_>>(),
        // Begin (1) and the chunk (2) are the uploader's private facts.
        vec![3]
    );
    let receipts = page
        .events
        .iter()
        .filter(|event| matches!(event.data, JournalData::Receipt(_)))
        .collect::<Vec<_>>();
    assert_eq!(
        receipts
            .iter()
            .map(|event| event.revision)
            .collect::<Vec<_>>(),
        // A report's version is its rank: delivered (4), then read (5).
        vec![4, 5]
    );
    // The journal is the event's source. Who reported it, and that a client
    // did, stay in the report itself.
    assert!(receipts.iter().all(|event| {
        let JournalData::Receipt(report) = &event.data else {
            return false;
        };
        event.source.kind == "connect-message"
            && event.source.correlation_id == event.event_id
            && report.provenance == "client_reported"
            && report.participant_id == f.participant(1)
    }));
}
#[test]
fn encoded_event_pages_resume_every_escaped_message_without_exceeding_the_byte_budget() {
    let f = Fixture::new();
    let start = f.snapshot(1, 1);
    for n in 0..20 {
        f.send(&format!("large-{n}"), 1, &"\n".repeat(16000));
    }
    let mut cursor = start.cursor;
    let mut ids = std::collections::HashSet::new();
    let mut pages = 0;
    loop {
        let page = f.events(1, &cursor, 100);
        assert!(serde_json::to_vec(&page).unwrap().len() <= connect_protocol::MAX_PAGE_BYTES);
        assert!(!page.events.is_empty());
        for event in &page.events {
            assert!(ids.insert(event.event_id.clone()));
        }
        pages += 1;
        cursor = page.cursor;
        if !page.has_more {
            break;
        }
    }
    assert!(pages > 1);
    assert_eq!(ids.len(), 20);
    assert!(f.events(1, &cursor, 100).events.is_empty());
}
#[test]
fn backup_preserves_retention_floors_and_cursors_newer_than_restored_state_require_resync() {
    let f = Fixture::new();
    let start = f.snapshot(1, 1);
    let backup = f.dir.path().join("before.sqlite3");
    f.store.backup(&backup).unwrap();
    f.send("later", 1, "not in backup");
    let future = f.events(1, &start.cursor, 1).cursor;
    let restored = Store::open_owned_for_test(&backup, Limits::default()).unwrap();
    let _restored_host = restored.session_host_for_test();
    let lost = restored
        .conversation_events(
            &f.keys[1],
            &f.cid,
            EventQuery {
                after: Some(future),
                ..Default::default()
            },
        )
        .unwrap();
    assert!(lost.resync_required);
    assert!(lost.snapshot.is_some());
    {
        let c = f.store.connection().unwrap();
        crate::journal_append::append(
            &c,
            crate::journal_append::JournalRow {
                observed_at: Some(1),
                ..crate::journal_append::JournalRow::new(
                    "historical-fixture",
                    &f.ids[1],
                    &f.cid,
                    "conversation_created",
                )
            },
        )
        .unwrap();
    }
    assert_eq!(
        f.store
            .prune_conversation_journal(crate::now() - 30 * 86400, 1000)
            .unwrap(),
        1
    );
    let after = f.dir.path().join("after.sqlite3");
    let manifest = f.store.backup(&after).unwrap();
    assert_eq!(Store::inspect_snapshot(&after).unwrap(), manifest);
    let restored = Store::open_owned_for_test(&after, Limits::default()).unwrap();
    let _restored_host = restored.session_host_for_test();
    assert!(
        restored
            .conversation_events(
                &f.keys[1],
                &f.cid,
                EventQuery {
                    after: Some(start.cursor),
                    ..Default::default()
                }
            )
            .unwrap()
            .resync_required
    );
}
#[test]
fn identity_churn_cannot_pin_more_than_the_global_snapshot_slot_budget() {
    let f = Fixture::new();
    let oldest = f.snapshot(0, 1);
    for n in 0..35 {
        let identity = f.store.create_identity(&format!("reader-{n}")).unwrap().id;
        let key = f
            .store
            .issue(&identity, crate::Scope::operator(), crate::now() + 300)
            .unwrap()
            .id;
        let Outcome::Conversation(room) = f
            .store
            .execute(
                &key,
                &Operation::Create {
                    request_id: "create".into(),
                    request: connect_protocol::conversations::CreateRequest::persistent(vec![f
                        .ids[1]
                        .clone()]),
                },
            )
            .unwrap()
        else {
            panic!()
        };
        f.store
            .conversation_snapshot(
                &key,
                &room.id,
                SnapshotQuery {
                    limit: Some(1),
                    ..Default::default()
                },
            )
            .unwrap();
    }
    assert_eq!(f.store.events.snapshots.lock().unwrap().len(), 32);
    assert_eq!(
        f.store
            .conversation_snapshot(
                &f.keys[0],
                &f.cid,
                SnapshotQuery {
                    page: oldest.next,
                    limit: Some(1)
                }
            )
            .unwrap_err()
            .code,
        "resync-required"
    );
}

#[test]
fn speech_observations_are_explicit_and_membership_readmission_cannot_reopen_a_frozen_route() {
    let (f, sid, connection, _leases) = Fixture::live_observation();
    let alice = f.participant(0);
    let bob = f.participant(1);
    let source = f
        .store
        .bind_session_observation_source(
            &f.keys[0],
            &connection,
            "fixture",
            "speech-route",
            &[alice, bob.clone()],
            ObservationCapabilities {
                transcript: false,
                speech: true,
                actions: vec![],
            },
        )
        .unwrap();
    for (id, state) in [
        ("start", SpeechState::Started),
        ("stop", SpeechState::Stopped),
    ] {
        f.store
            .publish_session_observation(
                &source,
                id,
                ObservationDraft::Speech {
                    state,
                    turn_id: Some("turn-one".into()),
                },
            )
            .unwrap();
    }
    let before = f.observations(1, &sid, None);
    assert_eq!(before.observations.len(), 2);
    assert!(before.routes[0].capabilities.speech);
    assert!(matches!(
        before.observations[1].data,
        ObservationDraft::Speech {
            state: SpeechState::Stopped,
            ..
        }
    ));
    let frozen = f
        .store
        .membership_snapshot(&f.keys[0], &f.cid)
        .unwrap()
        .participants
        .into_iter()
        .find(|p| p.participant_id == bob)
        .unwrap();
    let mut roster = f.roster(&sid);
    f.change_member(
        0,
        "remove-bob",
        MembershipAction::Remove {
            participant_id: bob.clone(),
            reason: None,
        },
    );
    f.change_member(
        0,
        "readmit-bob",
        MembershipAction::Add {
            identity_id: f.ids[1].clone(),
            kind: frozen.kind,
            role: "participant".into(),
        },
    );
    let current = f
        .store
        .membership_snapshot(&f.keys[1], &f.cid)
        .unwrap()
        .participants
        .into_iter()
        .find(|p| p.identity_id == f.ids[1])
        .unwrap();
    assert!(current.membership_epoch > frozen.membership_epoch);
    // Bob also rejoins the Session. Only the frozen route's own audience can
    // now keep them from its observations.
    roster
        .members
        .iter_mut()
        .find(|m| m.member.identity_id == f.ids[1])
        .unwrap()
        .member = current;
    f.publish_next(roster);
    assert_eq!(
        f.store
            .session_observations(
                &f.keys[1],
                &f.cid,
                &sid,
                ObservationQuery {
                    after: Some(before.cursor),
                    ..Default::default()
                }
            )
            .unwrap_err()
            .code,
        "forbidden"
    );
    let after = f.observations(1, &sid, None);
    assert!(after.observations.is_empty());
    assert!(after.routes.is_empty());
    f.store
        .publish_session_observation(
            &source,
            "later",
            ObservationDraft::Speech {
                state: SpeechState::Started,
                turn_id: Some("turn-two".into()),
            },
        )
        .unwrap();
    assert!(f.observations(1, &sid, None).observations.is_empty());
}

fn agent_data(sequence: u64, content: AgentObservationContent) -> AgentObservation {
    AgentObservation {
        local_sequence: sequence,
        capture_complete: false,
        missing_before: None,
        provider_session_id: Some("provider reference: data only".into()),
        provider_event_id: Some("repeated provider event".into()),
        captured_at: crate::now(),
        content,
    }
}
#[test]
fn agent_wire_preserves_large_partial_role_and_repeated_provider_ids_without_operations() {
    let (f, sid, connection, _leases) = Fixture::live_observation();
    let source = f.source(&connection);
    let before: u64 = f
        .store
        .connection()
        .unwrap()
        .query_row("SELECT COUNT(*) FROM operations", [], |r| r.get(0))
        .unwrap();
    for sequence in 1..=2 {
        let observation = agent_data(
            sequence,
            AgentObservationContent::Transcript {
                text: Some("\"".repeat(12_000)),
                speaker_role: Some(AgentSpeakerRole::User),
                completeness: AgentCompleteness::Partial,
            },
        );
        observation.validate().unwrap();
        let data = ObservationDraft::Agent { observation };
        assert!(serde_json::to_vec(&data).unwrap().len() > 16 * 1024);
        assert!(!format!("{data:?}").contains("provider reference"));
        f.store
            .publish_session_observation(&source, &format!("frame-{sequence}"), data)
            .unwrap();
    }
    let page = f.observations(0, &sid, None);
    assert_eq!(page.observations.len(), 2);
    assert_ne!(
        page.observations[0].observation_id,
        page.observations[1].observation_id
    );
    for entry in &page.observations {
        assert_eq!(entry.participant_id, f.participant(0));
        let ObservationDraft::Agent { observation } = &entry.data else {
            panic!()
        };
        assert_eq!(
            observation.provider_event_id.as_deref(),
            Some("repeated provider event")
        );
        assert!(!observation.capture_complete);
    }
    assert!(f.observations(1, &sid, None).observations.is_empty());
    assert_eq!(
        before,
        f.store
            .connection()
            .unwrap()
            .query_row("SELECT COUNT(*) FROM operations", [], |r| r
                .get::<_, u64>(0))
            .unwrap()
    );
}
#[test]
fn agent_capabilities_and_reported_results_do_not_execute_or_confirm_effects() {
    let (f, sid, connection, _leases) = Fixture::live_observation();
    let source = f.source(&connection);
    for content in [
        AgentObservationContent::Speech {
            state: Some("started".into()),
            speaker_role: None,
            turn: None,
            completeness: AgentCompleteness::Final,
        },
        AgentObservationContent::Action {
            name: Some("not-declared".into()),
            call_id: None,
            phase: AgentActionPhase::Requested,
            arguments: Some(serde_json::json!({"task_id":"forged"})),
            result: None,
            completeness: AgentCompleteness::Final,
        },
    ] {
        assert_eq!(
            f.store
                .publish_session_observation(
                    &source,
                    "unsupported",
                    ObservationDraft::Agent {
                        observation: agent_data(1, content)
                    }
                )
                .unwrap_err()
                .code,
            "unsupported-capability"
        );
    }
    let body = agent_data(
        2,
        AgentObservationContent::Action {
            name: None,
            call_id: Some("call data".into()),
            phase: AgentActionPhase::ResultObserved,
            arguments: None,
            result: Some(serde_json::json!({"completed":true,"task_id":"forged"})),
            completeness: AgentCompleteness::Final,
        },
    );
    f.store
        .publish_session_observation(
            &source,
            "result-data",
            ObservationDraft::Agent { observation: body },
        )
        .unwrap();
    assert_eq!(f.observations(0, &sid, None).observations.len(), 1);
    assert_eq!(
        f.store
            .connection()
            .unwrap()
            .query_row("SELECT COUNT(*) FROM operation_effects", [], |r| r
                .get::<_, u64>(0))
            .unwrap(),
        0
    );
}
#[test]
fn agent_metadata_rejects_forged_bindings_incomplete_gaps_and_oversized_encoded_content() {
    let valid = agent_data(
        4,
        AgentObservationContent::Transcript {
            text: None,
            speaker_role: None,
            completeness: AgentCompleteness::Unavailable,
        },
    );
    valid.validate().unwrap();
    for bad in [0, MAX_AGENT_SEQUENCE + 1] {
        let mut o = valid.clone();
        o.local_sequence = bad;
        assert!(o.validate().is_err());
    }
    let mut gap = valid.clone();
    gap.missing_before = Some(AgentObservationGap {
        first_sequence: 1,
        last_sequence: 3,
        observations: 3,
    });
    gap.validate().unwrap();
    gap.missing_before.as_mut().unwrap().observations = 2;
    assert!(gap.validate().is_err());
    let mut complete = valid.clone();
    complete.capture_complete = true;
    assert!(complete.validate().is_err());
    for reference in ["é".repeat(257), "\u{0085}".into(), " ".into()] {
        let mut o = valid.clone();
        o.provider_event_id = Some(reference);
        assert!(o.validate().is_err());
    }
    let mut large = valid.clone();
    large.content = AgentObservationContent::Transcript {
        text: Some("\"".repeat(34_000)),
        speaker_role: None,
        completeness: AgentCompleteness::Partial,
    };
    assert_eq!(large.validate().unwrap_err().code, "capacity-exceeded");
    let mut forged = serde_json::to_value(valid).unwrap();
    forged["participant_id"] = serde_json::json!("forged-human");
    assert!(serde_json::from_value::<AgentObservation>(forged).is_err());
}

#[test]
fn committed_conversation_closure_is_original_immutable_and_scoped_for_each_recipient() {
    let at = crate::now();
    let clock = crate::test_clock::Clock::at(at);
    let f = Fixture::new().brief(&clock, at);
    let cursors = (0..3)
        .map(|n| f.snapshot(n, 100).cursor)
        .collect::<Vec<_>>();
    clock.set(at + 10);
    assert_eq!(
        f.store.check_idle_conversation(&f.cid).unwrap(),
        crate::IdleDecision::Closed
    );
    let closed = crate::membership::journal::room(&f.store.connection().unwrap(), &f.cid).unwrap();
    let mut facts = Vec::new();
    for (n, cursor) in cursors.iter().enumerate() {
        let page = f.events(n, cursor, 100);
        let events = page
            .events
            .iter()
            .filter(|e| e.kind == "conversation_closed")
            .collect::<Vec<_>>();
        assert_eq!(events.len(), 1);
        let JournalData::ConversationClosed(fact) = &events[0].data else {
            panic!()
        };
        assert_eq!(fact.conversation_id, f.cid);
        assert_eq!(events[0].source.correlation_id, f.cid);
        assert_eq!(
            f.events(n, cursor, 100)
                .events
                .iter()
                .map(|e| (&e.event_id, &e.source.correlation_id))
                .collect::<Vec<_>>(),
            page.events
                .iter()
                .map(|e| (&e.event_id, &e.source.correlation_id))
                .collect::<Vec<_>>(),
            "a second read names the same facts"
        );
        assert_eq!(fact.reason_code, 0);
        assert_eq!(fact.reason, "idle timeout");
        assert_eq!(Some(fact.closed_at), closed.closed_at);
        assert!(fact.closed_at <= events[0].observed_at);
        facts.push(fact.clone());
    }
    assert!(facts.windows(2).all(|p| p[0] == p[1]));
    let c = f.store.connection().unwrap();
    assert!(c
        .execute(
            "UPDATE conversations SET reason='changed' WHERE id=?1",
            [&f.cid]
        )
        .is_err());
    assert!(c
        .execute("UPDATE conversations SET closed=0 WHERE id=?1", [&f.cid])
        .is_err());
    drop(c);
    f.store
        .set_credential_operations_for_test(
            &f.store.revalidate(&f.keys[0]).unwrap(),
            &f.ids[1],
            &f.keys[1],
            &["conversation.subscribe".into()],
        )
        .unwrap();
    // Neither a refused edit, a repeated check nor a narrower grant rewrites
    // or repeats the one original.
    assert_eq!(
        f.store.check_idle_conversation(&f.cid).unwrap(),
        crate::IdleDecision::Inactive
    );
    assert_eq!(f.closures(&f.cid), 1);
    for n in [0, 2] {
        let page = f.events(n, &cursors[n], 100);
        assert!(page.events.iter().any(
            |e| matches!(&e.data, JournalData::ConversationClosed(fact) if *fact == facts[0])
        ));
    }
    match f.store.conversation_events(
        &f.keys[1],
        &f.cid,
        EventQuery {
            after: Some(cursors[1].clone()),
            limit: Some(100),
            ..Default::default()
        },
    ) {
        Ok(page) => assert!(!page.events.iter().any(|e| e.kind == "conversation_closed")),
        Err(e) => assert_eq!(e.code, "forbidden"),
    }
}

#[test]
fn source_scope_plan_matches_visible_topology_without_rendering_connection_children() {
    let f = Fixture::new();
    let (sid, _) = f.prepared_source();
    let items = assert_snapshot_scope_plan_for_test(&f.store, &f.keys[0], &f.cid);
    assert!(items
        .iter()
        .any(|item| matches!(item, SnapshotItem::Session(_))));
    assert!(items.iter().any(|item| matches!(item,
        SnapshotItem::Connection(value) if value.connection_id == "source-connection")));
    let restricted = f
        .store
        .issue(
            &f.ids[0],
            Scope {
                operations: vec!["conversation.get".into()],
                recipients: vec![],
            },
            crate::now() + 300,
        )
        .unwrap();
    let items = assert_snapshot_scope_plan_for_test(&f.store, &restricted.id, &f.cid);
    assert!(!items.iter().any(|item| matches!(
        item,
        SnapshotItem::Session(_) | SnapshotItem::Connection(_) | SnapshotItem::Operation(_)
    )));
    assert!(!items.iter().any(|item| matches!(item,
        SnapshotItem::Participant(member) if member.identity_id == f.ids[1])));
    let mut roster = f.roster(&sid);
    f.change_member(
        0,
        "remove-bob",
        MembershipAction::Remove {
            participant_id: f.participant(1),
            reason: None,
        },
    );
    roster.members.retain(|m| m.member.identity_id != f.ids[1]);
    f.publish_next(roster);
    let items = assert_snapshot_scope_plan_for_test(&f.store, &f.keys[0], &f.cid);
    assert!(!items.iter().any(|item| matches!(item,
        SnapshotItem::Participant(member) if member.identity_id == f.ids[1])));
}

#[test]
fn source_scope_planning_keeps_the_snapshot_byte_bound_without_rendering_children() {
    let f = Fixture::new();
    // Trusted synthetic Session rosters exercise the actual snapshot bound. A source-only
    // budget is conservative: a valid full snapshot is always valid for planning.
    for (size, fits) in [
        (MAX_SNAPSHOT_BYTES - 65536, true),
        (MAX_SNAPSHOT_BYTES, false),
    ] {
        let mut roster = event_roster(&f, "session-bound");
        roster.session.media = vec!["a".repeat(size)];
        f.store.publish_runtime_roster(roster).unwrap();
        let c = f.store.connection().unwrap();
        let actor = actor_from_connection(&c, &f.keys[0]).unwrap();
        let before = snapshot_capture_count();
        let planned = admission::snapshot_scopes(
            &c,
            &actor,
            &f.cid,
            &SnapshotQuery {
                page: None,
                limit: Some(100),
            },
            &f.store,
        );
        assert_eq!(snapshot_capture_count(), before);
        let captured = snapshots::capture(&c, &actor, &f.cid);
        if fits {
            let actual =
                admission::snapshot_projection_scopes(&c, &actor, &f.cid, &captured.unwrap().1)
                    .unwrap();
            assert!(planned.unwrap() == actual);
        } else {
            assert_eq!(planned.err().unwrap().code, "capacity-exceeded");
            assert_eq!(captured.unwrap_err().code, "capacity-exceeded");
        }
    }
}

#[test]
fn idle_expiry_drains_original_read_and_commits_one_closure_without_touching_persistent_room() {
    let at = crate::now();
    let clock = crate::test_clock::Clock::at(at);
    let f = Fixture::new();
    let room = f.brief_room("idle-boundary", 1);
    clock.set(at + 10);
    let read = f
        .store
        .try_acquire_authority(&[crate::AuthorityScope::conversation(
            &room,
            crate::AuthorityMode::Read,
        )
        .unwrap()])
        .unwrap();
    // The sweep never waits: a reader leaves the room open. The idle lane
    // keeps that one refused scope and resumes on the reader's release.
    assert_eq!(f.store.expire_idle_conversations(1).unwrap(), 0);
    assert_eq!(f.closures(&room), 0);
    let mut pending = None;
    assert_eq!(
        f.store
            .check_idle_conversation_waiting(&room, &mut pending)
            .unwrap(),
        crate::IdleDecision::Blocked
    );
    let mut admission = pending.take().expect("the refused writer is kept");
    let scope = crate::AuthorityScope::conversation(&room, crate::AuthorityMode::Write).unwrap();
    std::thread::scope(|threads| {
        let owner = threads.spawn(move || {
            admission.wait_for_release().unwrap();
            admission
        });
        crate::authority_fences::test_wait_for_writer(&f.store, &scope);
        let blocked = !owner.is_finished();
        drop(read);
        pending = Some(owner.join().unwrap());
        assert!(
            blocked,
            "idle policy must drain the original conversation reader"
        );
    });
    assert_eq!(f.closures(&room), 0);
    assert_eq!(
        f.store
            .check_idle_conversation_waiting(&room, &mut pending)
            .unwrap(),
        crate::IdleDecision::Closed
    );
    assert_eq!(f.store.expire_idle_conversations(1).unwrap(), 0);
    assert_eq!(f.closures(&room), 1);
    let c = f.store.connection().unwrap();
    assert!(crate::membership::journal::room(&c, &room).unwrap().closed);
    let persistent_closed = crate::membership::journal::room(&c, &f.cid).unwrap().closed;
    assert!(!persistent_closed);
}

#[test]
fn owned_initial_snapshot_page_survives_same_identity_eviction_but_continuation_resyncs() {
    let f = Fixture::new();
    let baseline = f.snapshot(0, 1);
    assert!(baseline.has_more && baseline.next.is_some());
    let (entered, observed) = std::sync::mpsc::sync_channel(1);
    let (release, resumed) = std::sync::mpsc::sync_channel(1);
    let released = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let released_in_worker = released.clone();
    let (original_id, evicted_while_parked, quota_entries, competitors, original) =
        std::thread::scope(|workers| {
            let worker = workers.spawn(|| {
                super::snapshot_test_probe::with_cache_inserted(
                    move |id| {
                        let _ = entered.send(id.to_owned());
                        let signalled = resumed
                            .recv_timeout(std::time::Duration::from_secs(5))
                            .is_ok();
                        released_in_worker.store(signalled, std::sync::atomic::Ordering::Release);
                    },
                    || {
                        f.store.conversation_snapshot(
                            &f.keys[0],
                            &f.cid,
                            SnapshotQuery {
                                page: None,
                                limit: Some(1),
                            },
                        )
                    },
                )
            });
            let original_id = observed
                .recv_timeout(std::time::Duration::from_secs(1))
                .ok();
            let competitors = if original_id.is_some() {
                (0..2)
                    .map(|_| {
                        f.store.conversation_snapshot(
                            &f.keys[0],
                            &f.cid,
                            SnapshotQuery {
                                page: None,
                                limit: Some(1),
                            },
                        )
                    })
                    .collect::<Vec<_>>()
            } else {
                Vec::new()
            };
            let (evicted, entries) = {
                let cache = f.store.events.snapshots.lock().unwrap();
                (
                    original_id
                        .as_ref()
                        .is_some_and(|id| !cache.contains_key(id)),
                    cache.len(),
                )
            };
            // Always release and join the SAME original capture before oracles.
            let _ = release.send(());
            (
                original_id,
                evicted,
                entries,
                competitors,
                worker.join().unwrap(),
            )
        });
    let original_ok = original.is_ok();
    // Only an actual returned first page can supply a genuine continuation.
    // On the old condition the first call resyncs; no token is manufactured.
    let continuation_code = original.as_ref().ok().map(|page| {
        assert_eq!(Some(&page.snapshot_id), original_id.as_ref());
        assert_eq!(page.items, baseline.items);
        f.store
            .conversation_snapshot(
                &f.keys[0],
                &f.cid,
                SnapshotQuery {
                    page: Some(page.next.clone().expect("actual first-page continuation")),
                    limit: Some(1),
                },
            )
            .unwrap_err()
            .code
    });
    assert!(
        original_id.is_some(),
        "original cache insertion was not observed"
    );
    assert!(
        released.load(std::sync::atomic::Ordering::Acquire),
        "original capture did not wait for its actual release"
    );
    assert_eq!(competitors.len(), 2);
    for result in competitors {
        let page = result.unwrap();
        assert_ne!(Some(&page.snapshot_id), original_id.as_ref());
        assert_eq!(page.items, baseline.items);
    }
    assert!(
        evicted_while_parked,
        "two lawful current captures must evict the paused entry"
    );
    assert_eq!(
        quota_entries, 2,
        "original identity quota remains exactly two"
    );
    if let Some(code) = &continuation_code {
        assert_eq!(code, "resync-required");
    }
    eprintln!("snapshot-first-page causal entered=true original_joined=true released=true evicted=true quota_entries={quota_entries} initial_ok={original_ok} initial_code={} continuation_checked={}",
        original.as_ref().err().map(|error| error.code.as_str()).unwrap_or("ok"), continuation_code.is_some());
    assert!(
        original_ok,
        "the initial page lost its own captured entry before first lookup"
    );
}

#[test]
fn every_new_snapshot_captures_once_and_observes_runtime_publication() {
    let f = Fixture::new();
    let capture = || {
        let before = snapshot_capture_count();
        let page = f.snapshot(1, 100);
        assert_eq!(snapshot_capture_count() - before, 1);
        page
    };
    let first = capture();
    let old = capture();
    assert_eq!(first.items, old.items);
    assert_ne!(first.snapshot_id, old.snapshot_id);
    let shows = |page: &SnapshotPage| {
        page.items
            .iter()
            .any(|item| matches!(item, SnapshotItem::Session(value) if value.id == "fresh"))
    };
    assert!(!shows(&old));

    // A runtime publication can change topology without a SQL commit.
    f.store
        .publish_runtime_roster(event_roster(&f, "fresh"))
        .unwrap();
    assert!(shows(&capture()));
    f.store.withdraw_runtime_roster("fresh").unwrap();
    assert!(!shows(&capture()));
}

mod publications;

#[test]
fn changed_ceiling_on_a_valid_lease_resyncs_but_wrong_credential_is_denied() {
    let f = Fixture::new();
    let first = f
        .store
        .conversation_events(&f.keys[1], &f.cid, EventQuery::default())
        .unwrap();
    let c = f.store.connection().unwrap();
    let mut lease: Lease = cursor::open(&c, first.lease.as_deref().unwrap()).unwrap();
    let mut pos: Position = cursor::open(&c, &first.cursor).unwrap();
    lease.ceiling = "previous".into();
    pos.ceiling = lease.ceiling.clone();
    let request = |lease: &Lease| EventQuery {
        after: Some(cursor::seal(&c, &pos).unwrap()),
        lease: Some(cursor::seal(&c, lease).unwrap()),
        ..Default::default()
    };
    let same = request(&lease);
    let lease_only = EventQuery {
        after: Some(first.cursor),
        ..request(&lease)
    };
    lease.credential = f.keys[0].clone();
    let changed = request(&lease);
    drop(c);
    for query in [same, lease_only] {
        let reset = f
            .store
            .conversation_events(&f.keys[1], &f.cid, query)
            .unwrap();
        assert!(reset.resync_required && reset.lease.is_none());
        assert!(reset.snapshot.is_some() && reset.events.is_empty());
    }
    assert_eq!(
        f.store
            .conversation_events(&f.keys[1], &f.cid, changed)
            .unwrap_err()
            .code,
        "forbidden"
    );
}

#[test]
fn held_event_page_reads_one_prefix_and_derives_one_key_for_all_cursors() {
    thread_local! {
        static READS: std::cell::Cell<[usize;3]> = const { std::cell::Cell::new([0;3]) };
    }
    fn trace(sql: &str) {
        let mut reads = READS.get();
        if sql.contains(" FROM visible_journal WHERE recipient=") {
            reads[0] += 1;
        }
        if sql.contains("SELECT id,cursor_key FROM installation") {
            reads[1] += 1;
        }
        if sql.contains("SELECT source_owner FROM visible_journal")
            || sql.contains("SELECT COALESCE(json_extract(data_json,")
        {
            reads[2] += 1;
        }
        READS.set(reads);
    }
    let f = Fixture::new();
    let first = f
        .store
        .conversation_events(&f.keys[1], &f.cid, EventQuery::default())
        .unwrap();
    f.send("first", 1, "one");
    f.send("hidden", 2, "private");
    f.send("second", 1, "two");
    let query = EventQuery {
        after: Some(first.cursor),
        lease: first.lease,
        limit: Some(2),
        ..Default::default()
    };
    let scopes = {
        let c = f.store.connection().unwrap();
        let actor = actor_from_connection(&c, &f.keys[1]).unwrap();
        admission::event_scopes(&c, &actor, &f.cid, &query, &f.store).unwrap()
    };
    let held = f.store.try_acquire_authority(&scopes).unwrap();
    f.store.connection().unwrap().trace(Some(trace));
    READS.set([0; 3]);
    let keys = crate::cursor::EVENT_KEYS.get();
    let page = f
        .store
        .conversation_events_with_authority(&f.keys[1], &f.cid, query, &held)
        .unwrap();
    let reads = READS.get();
    f.store.connection().unwrap().trace(None);
    assert_eq!(crate::cursor::EVENT_KEYS.get() - keys, 1);
    assert_eq!(
        reads,
        [0, 0, 0],
        "a mounted page must use its owner and cursor key"
    );
    drop(held);
    assert_eq!(page.events.len(), 2);
    assert!(!page.has_more);
    assert!(matches!(&page.events[0].data,JournalData::Message(m) if m.body=="one"));
    assert!(matches!(&page.events[1].data,JournalData::Message(m) if m.body=="two"));
    // The last event and the page can end at the same rank. They must
    // never share ciphertext, even when sealed with the same derived key.
    assert_ne!(page.events[1].cursor, page.cursor);
    assert_ne!(page.lease.as_deref(), Some(page.cursor.as_str()));
    let resumed = f.events(1, &page.events[0].cursor, 2);
    assert_eq!(resumed.events.len(), 1);
    assert_eq!(resumed.events[0].event_id, page.events[1].event_id);
    assert_ne!(resumed.events[0].cursor, page.events[1].cursor);
}

#[test]
fn event_snapshot_and_expired_lease_each_capture_one_fresh_topology() {
    let f = Fixture::new();
    let before = snapshot_capture_count();
    let first = f
        .store
        .conversation_events(&f.keys[1], &f.cid, EventQuery::default())
        .unwrap();
    assert_eq!(snapshot_capture_count() - before, 1);
    let expired = {
        let c = f.store.connection().unwrap();
        let mut lease: Lease = cursor::open(&c, first.lease.as_deref().unwrap()).unwrap();
        lease.expires_at = crate::now();
        cursor::seal(&c, &lease).unwrap()
    };
    f.send("after-lease", 1, "needs resync");
    let before = snapshot_capture_count();
    let reset = f
        .store
        .conversation_events(
            &f.keys[1],
            &f.cid,
            EventQuery {
                after: Some(first.cursor),
                lease: Some(expired),
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(snapshot_capture_count() - before, 1);
    assert!(reset.resync_required && reset.lease.is_none() && reset.events.is_empty());
    assert_ne!(
        first.snapshot.unwrap().snapshot_id,
        reset.snapshot.unwrap().snapshot_id
    );
    let fresh = f.events(1, &reset.cursor, 1);
    assert!(fresh.events.is_empty() && fresh.lease.is_some() && !fresh.resync_required);
}

#[test]
fn bound_event_page_rejects_changed_appearance_ceiling_and_revocation() {
    let f = Fixture::new();
    let first = f
        .store
        .conversation_events(&f.keys[1], &f.cid, EventQuery::default())
        .unwrap();
    let query = EventQuery {
        after: Some(first.cursor),
        lease: first.lease,
        ..Default::default()
    };
    {
        let c = f.store.connection().unwrap();
        let a = actor_from_connection(&c, &f.keys[1]).unwrap();
        let m = audience::member(&c, &a.identity_id, &f.cid, true).unwrap();
        let mut bound = crate::PeerSubscriptionCommand {
            actor_epoch: Some((m.participant_id, m.membership_epoch)),
            ceiling: Some(scope(&a).unwrap()),
            query: query.clone(),
            conversation_id: f.cid.clone(),
            live: true,
        };
        let prepare = |command: &crate::PeerSubscriptionCommand| {
            admission::prepare(
                &c,
                &a,
                &f.cid,
                &query,
                &f.store,
                &cursor::EventKey::new(&c),
                Some(command),
            )
            .map(|_| ())
        };
        prepare(&bound).unwrap();
        bound.actor_epoch.as_mut().unwrap().1 += 1;
        assert_eq!(prepare(&bound).unwrap_err().code, "forbidden");
        bound.actor_epoch.as_mut().unwrap().1 -= 1;
        bound.ceiling = Some("crossed".into());
        assert_eq!(prepare(&bound).unwrap_err().code, "forbidden");
    }
    let narrow = f
        .store
        .try_acquire_authority(&[
            AuthorityScope::identity(&f.ids[1], AuthorityMode::Read).unwrap(),
            AuthorityScope::conversation(&f.cid, AuthorityMode::Read).unwrap(),
        ])
        .unwrap();
    assert_eq!(
        f.store
            .conversation_events_with_authority(&f.keys[1], &f.cid, query.clone(), &narrow)
            .unwrap_err()
            .code,
        "authority-busy"
    );
    drop(narrow);
    f.store
        .execute_provisioning(
            &f.keys[0],
            connect_protocol::provisioning::ProvisioningCommand::RevokeCredential {
                operation_id: "event-revoke-bob".into(),
                credential_id: f.keys[1].clone(),
            },
        )
        .unwrap();
    assert_eq!(
        f.store
            .conversation_events(&f.keys[1], &f.cid, query)
            .unwrap_err()
            .code,
        "unauthorized"
    );
}

fn event_roster(f: &Fixture, sid: &str) -> crate::RuntimeRoster {
    let c = f.store.connection().unwrap();
    let (conversation_k, tenant) = c
        .query_row(
            "SELECT conversation_k,tenant_id FROM conversations WHERE id=?1",
            [&f.cid],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    crate::RuntimeRoster {
        closed: false,
        codec_policy: None,
        record_retention: None,
        terminal_reason_code: None,
        record_connections: vec![],
        counterpart_identity: f.ids[1].clone(),
        session: connect_protocol::session_control::SessionView {
            id: sid.into(),
            conversation_id: f.cid.clone(),
            state: "accepted".into(),
            media: vec!["audio".into()],
            intent: None,
            capabilities_offer: None,
            codec_preferences: vec![],
            is_main: false,
            revision: 1,
            topology_revision: 1,
            created_at: crate::now(),
            updated_at: crate::now(),
            ended_reason: None,
        },
        reconnect_deadline: None,
        initiator_identity: f.ids[0].clone(),
        conversation_k,
        conversation_revision: 0,
        tenant,
        members: f.ids[..2]
            .iter()
            .map(|id| crate::RuntimeRosterMember {
                invitation: None,
                member: audience::member(&c, id, &f.cid, true).unwrap(),
                state: "present".into(),
                role: "participant".into(),
                accepted: None,
            })
            .collect(),
    }
}

#[test]
fn message_catch_up_ignores_unrelated_suspended_sessions_but_topology_does_not() {
    use crate::media_authorization::established::Key;
    let f = Fixture::new();
    let first = f
        .store
        .conversation_events(&f.keys[1], &f.cid, EventQuery::default())
        .unwrap();
    f.send("catch-up", 1, "unaffected");
    f.store
        .publish_runtime_roster(event_roster(&f, "changing"))
        .unwrap();
    let owner = f.store.require_runtime_owner().unwrap();
    let sessions = &owner.memberships;
    let mut pending = Default::default();
    sessions
        .suspend(
            &[Key::new("conversation", &f.cid, None)].into(),
            &mut pending,
        )
        .unwrap();
    assert_eq!(pending.len(), 1);
    assert!(sessions.snapshot_sessions(&f.cid).is_err());
    let page = f.events(1, &first.cursor, 2);
    assert!(
        matches!(page.events.as_slice(), [e] if matches!(&e.data, JournalData::Message(m) if m.body == "unaffected"))
    );
    assert!(f.events(1, &page.cursor, 2).events.is_empty());
}

#[test]
fn suspended_topology_refuses_snapshot_and_events_after_one_admission() {
    use crate::{identity::lookup::actor_reads, media_authorization::established::Key};
    thread_local! {
        static READS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    }
    fn trace(sql: &str) {
        if sql.contains("SELECT c.id,c.identity_id,c.operations,c.recipients,c.expires_at,") {
            READS.set(READS.get() + 1);
        }
    }

    let f = Fixture::new();
    f.store
        .publish_runtime_roster(event_roster(&f, "blocked"))
        .unwrap();
    let owner = f.store.require_runtime_owner().unwrap();
    let sessions = &owner.memberships;
    let captured = sessions.event_read().unwrap();
    assert_eq!(sessions.snapshot_sessions(&f.cid).unwrap().len(), 1);
    let mut pending = Default::default();
    sessions
        .suspend(
            &[Key::new("conversation", &f.cid, None)].into(),
            &mut pending,
        )
        .unwrap();
    assert_eq!(pending.len(), 1);
    assert_sources_changed(&captured.verify().unwrap_err());
    drop(captured);
    let refusal = sessions.snapshot_sessions(&f.cid).err().unwrap();
    assert_eq!(refusal.code, "authority-busy");
    // No generation was captured. A standing suspension alone is not a
    // change across a page and does not authorize an immediate new plan.
    // A reader waits until the writer has settled and the owner published.
    assert_eq!(
        crate::ReadRefusal::of(&refusal),
        Some(crate::ReadRefusal::RosterChanging)
    );
    use std::future::Future;
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    let mut settles = std::pin::pin!(f.store.rosters_settle(&f.cid));
    assert!(settles.as_mut().poll(&mut cx).is_pending());

    // Keep the same ticket suspended. Count real actor lookups, independent
    // of wall-clock speed, and require the original refusal, not a timeout.
    let before = snapshot_capture_count();
    f.store
        .snapshot_reader
        .take(None)
        .unwrap()
        .trace(Some(trace));
    READS.set(0);
    let admissions = actor_reads();
    let snapshot = f
        .store
        .conversation_snapshot(&f.keys[1], &f.cid, SnapshotQuery::default());
    f.store.snapshot_reader.take(None).unwrap().trace(None);
    assert_eq!(snapshot.unwrap_err(), refusal);
    assert_eq!(actor_reads() - admissions, 1);
    assert_eq!(READS.get(), 0, "mounted admission ran a credential SELECT");

    f.store.connection().unwrap().trace(Some(trace));
    READS.set(0);
    let admissions = actor_reads();
    let events = f
        .store
        .conversation_events(&f.keys[1], &f.cid, EventQuery::default());
    f.store.connection().unwrap().trace(None);
    assert_eq!(events.unwrap_err(), refusal);
    assert_eq!(actor_reads() - admissions, 1);
    assert_eq!(READS.get(), 0, "mounted admission ran a credential SELECT");
    assert_eq!(snapshot_capture_count(), before);
    assert!(f.store.events.snapshots.lock().unwrap().is_empty());

    // After settlement and publication, a new request can see the roster.
    assert!(settles.as_mut().poll(&mut cx).is_pending());
    sessions.settle(&f.store.connection().unwrap(), pending, true);
    f.store
        .publish_runtime_roster(event_roster(&f, "blocked"))
        .unwrap();
    assert_eq!(settles.as_mut().poll(&mut cx), std::task::Poll::Ready(true));
    assert!(f
        .snapshot(1, 100)
        .items
        .iter()
        .any(|item| matches!(item, SnapshotItem::Session(s) if s.id == "blocked")));
}

fn assert_sources_changed(error: &connect_protocol::Error) {
    assert_eq!(error.code, "authority-busy");
    assert_eq!(
        crate::ReadRefusal::of(error),
        Some(crate::ReadRefusal::SourcesChanged)
    );
}

#[test]
fn event_read_tracks_the_actual_session_even_if_it_is_withdrawn_and_republished() {
    let f = Fixture::new();
    let owner = f.store.require_runtime_owner().unwrap();
    let sessions = &owner.memberships;
    f.store
        .publish_runtime_roster(event_roster(&f, "watched"))
        .unwrap();
    let read = sessions.event_read().unwrap();
    assert!(sessions
        .session_access(&f.cid, "watched", None)
        .unwrap()
        .is_some());
    f.store
        .publish_runtime_roster(event_roster(&f, "unrelated"))
        .unwrap();
    read.verify().unwrap();
    f.store.withdraw_runtime_roster("watched").unwrap();
    f.store
        .publish_runtime_roster(event_roster(&f, "watched"))
        .unwrap();
    assert_sources_changed(&read.verify().unwrap_err());
    drop(read);
    let read = sessions.event_read().unwrap();
    assert!(sessions
        .session_access(&f.cid, "missing", None)
        .unwrap()
        .is_none());
    f.store
        .publish_runtime_roster(event_roster(&f, "missing"))
        .unwrap();
    assert_sources_changed(&read.verify().unwrap_err());
}

#[test]
fn event_snapshot_rejects_an_opening_after_capture_and_releases_its_read() {
    let f = std::sync::Arc::new(Fixture::new());
    let query = EventQuery::default();
    let scopes = {
        let c = f.store.connection().unwrap();
        let actor = actor_from_connection(&c, &f.keys[1]).unwrap();
        admission::event_scopes(&c, &actor, &f.cid, &query, &f.store).unwrap()
    };
    let held = f.store.try_acquire_authority(&scopes).unwrap();
    let next = event_roster(&f, "appeared");
    let publisher = f.clone();
    let before = snapshot_capture_count();
    let err = snapshot_test_probe::with_before_validation(
        move || publisher.store.publish_runtime_roster(next).unwrap(),
        || {
            f.store
                .conversation_events_with_authority(&f.keys[1], &f.cid, query, &held)
        },
    )
    .unwrap_err();
    assert_sources_changed(&err);
    assert_eq!(snapshot_capture_count() - before, 1);
    assert!(f.store.events.snapshots.lock().unwrap().is_empty());
    drop(held);
    let page = f
        .store
        .conversation_events(&f.keys[1], &f.cid, EventQuery::default())
        .unwrap();
    assert!(page
        .snapshot
        .unwrap()
        .items
        .iter()
        .any(|item| matches!(item, SnapshotItem::Session(s) if s.id == "appeared")));
}

#[test]
fn snapshot_replans_after_same_size_roster_republication_before_validation() {
    let f = std::sync::Arc::new(Fixture::new());
    f.store
        .publish_runtime_roster(event_roster(&f, "watched"))
        .unwrap();
    let mut newer = event_roster(&f, "watched");
    newer.session.revision += 1;
    let revision = newer.session.revision;
    let publisher = f.clone();
    let before = snapshot_capture_count();
    // The Session and its participants stay in place. Only the generation
    // consulted by the frozen page has changed at final verification.
    let error = snapshot_test_probe::with_checkpoint(
        move || publisher.store.publish_runtime_roster(newer).unwrap(),
        || {
            f.store.conversation_snapshot(
                &f.keys[1],
                &f.cid,
                SnapshotQuery {
                    page: None,
                    limit: Some(1),
                },
            )
        },
    )
    .unwrap_err();
    assert_sources_changed(&error);
    assert_eq!(snapshot_capture_count() - before, 1);
    assert!(f.store.events.snapshots.lock().unwrap().is_empty());

    // The caller asks again under fresh authority. No item or cursor from
    // the rejected page may substitute for this generation.
    let fresh = f.snapshot(1, 100);
    assert_eq!(snapshot_capture_count() - before, 2);
    let revisions: Vec<_> = fresh
        .items
        .iter()
        .filter_map(|item| match item {
            SnapshotItem::Session(s) if s.id == "watched" => Some(s.revision),
            _ => None,
        })
        .collect();
    assert_eq!(revisions, vec![revision]);
}

#[test]
fn standalone_snapshot_refuses_a_session_withdrawn_after_the_final_actor_read() {
    let f = std::sync::Arc::new(Fixture::new());
    f.store
        .publish_runtime_roster(event_roster(&f, "withdrawn"))
        .unwrap();
    let publisher = f.clone();
    let before = snapshot_capture_count();
    let error = snapshot_test_probe::with_checkpoint(
        move || {
            publisher
                .store
                .withdraw_runtime_roster("withdrawn")
                .unwrap()
        },
        || {
            f.store.conversation_snapshot(
                &f.keys[1],
                &f.cid,
                SnapshotQuery {
                    page: None,
                    limit: Some(1),
                },
            )
        },
    )
    .unwrap_err();
    assert_sources_changed(&error);
    assert_eq!(snapshot_capture_count() - before, 1);
    assert!(f.store.events.snapshots.lock().unwrap().is_empty());
    let current = f.snapshot(1, 100);
    assert!(!current
        .items
        .iter()
        .any(|item| matches!(item, SnapshotItem::Session(s) if s.id == "withdrawn")));
}

#[test]
fn a_session_reader_retries_while_its_roster_is_republished_but_a_refusal_stays_final() {
    use crate::media_authorization::established::Key;
    let f = Fixture::new();
    let member = |change, operation: &str| {
        let expected_revision = f
            .store
            .membership_snapshot(&f.keys[0], &f.cid)
            .unwrap()
            .revision;
        f.store
            .execute_membership(
                &f.keys[0],
                MembershipRequest {
                    operation_id: operation.into(),
                    conversation_id: f.cid.clone(),
                    expected_revision,
                    change,
                },
            )
            .unwrap()
    };
    let read = |n: usize, cid: &str| {
        let c = f.store.connection().unwrap();
        let actor = actor_from_connection(&c, &f.keys[n]).unwrap();
        audience::require(&c, &actor, cid, ContentKind::Session, "moving").map_err(|e| e.code)
    };
    let record = |n: usize| {
        let c = f.store.connection().unwrap();
        let actor = actor_from_connection(&c, &f.keys[n]).unwrap();
        let intent = crate::records::RecordFetchIntent {
            conversation_id: f.cid.clone(),
            session_id: "moving".into(),
            uuid: Some(uuid::Uuid::new_v4().to_string()),
            url: None,
        };
        crate::records::read::participant_mutation_origin(&c, &actor, &intent)
            .map(|_| ())
            .map_err(|e| e.code)
    };
    let busy = Err("authority-busy".to_string());
    let refused = Err("forbidden".to_string());
    let owner = f.store.require_runtime_owner().unwrap();
    // A confirmed membership change withdraws the roster and leaves no ticket.
    let withdraw = || {
        let mut pending = Default::default();
        owner
            .memberships
            .suspend(
                &[Key::new("conversation", &f.cid, None)].into(),
                &mut pending,
            )
            .unwrap();
        owner
            .memberships
            .settle(&f.store.connection().unwrap(), pending, true);
    };

    f.store
        .publish_runtime_roster(event_roster(&f, "moving"))
        .unwrap();
    assert_eq!(read(1, &f.cid), Ok(()));
    assert_eq!(read(2, &f.cid), refused);
    withdraw();
    // Alice and Bob belong to the Session. Carol belongs only to the
    // Conversation, so waiting could not help Carol.
    assert_eq!(read(0, &f.cid), busy);
    assert_eq!(read(1, &f.cid), busy);
    assert_eq!(read(2, &f.cid), refused);
    assert_eq!(record(1), busy);
    assert_eq!(record(2), refused);
    {
        let c = f.store.connection().unwrap();
        let tenant = |cid: &str| audience::session_tenant(&c, cid, "moving").map_err(|e| e.code);
        assert_eq!(tenant(&f.cid), Err("authority-busy".into()));
        assert_eq!(tenant("another-conversation"), Err("forbidden".into()));
    }
    {
        let c = f.store.connection().unwrap();
        let owner = |cid: &str| {
            audience::source_owner(&c, cid, ContentKind::Session, "moving").map_err(|e| e.code)
        };
        assert_eq!(owner(&f.cid), Err("authority-busy".into()));
        assert_eq!(owner("another-conversation"), Err("forbidden".into()));
    }
    f.store
        .publish_runtime_roster(event_roster(&f, "moving"))
        .unwrap();
    assert_eq!(read(1, &f.cid), Ok(()));
    assert_eq!(record(1), Ok(()));

    // A current history share is also worth waiting for. A revoked one is not.
    let MembershipOutcome::Sharing { sharing_id, .. } = member(
        MembershipAction::ShareHistory {
            resources: vec![ContentRef {
                kind: ContentKind::Session,
                id: "moving".into(),
            }],
            participants: vec![f.participant(2)],
            provenance: "Explicit test consent".into(),
        },
        "share",
    ) else {
        panic!("sharing")
    };
    f.store
        .publish_runtime_roster(event_roster(&f, "moving"))
        .unwrap();
    assert_eq!(read(2, &f.cid), Ok(()));
    withdraw();
    assert_eq!(read(2, &f.cid), busy);
    f.store
        .publish_runtime_roster(event_roster(&f, "moving"))
        .unwrap();
    member(
        MembershipAction::RevokeHistoryShare { sharing_id },
        "unshare",
    );
    withdraw();
    assert_eq!(read(2, &f.cid), refused);
    f.store
        .publish_runtime_roster(event_roster(&f, "moving"))
        .unwrap();

    // The withdrawn roster still names Bob, but Bob is no longer a member.
    member(
        MembershipAction::Remove {
            participant_id: f.participant(1),
            reason: None,
        },
        "remove",
    );
    withdraw();
    assert_eq!(read(0, &f.cid), busy);
    assert_eq!(read(1, &f.cid), refused);
    assert_eq!(record(0), busy);
    assert_eq!(record(1), refused);
}
