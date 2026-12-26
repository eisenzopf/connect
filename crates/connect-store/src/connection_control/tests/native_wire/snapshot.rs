//! A signed Store offer and its controlled readiness observation. No physical
//! media claim. A frozen page must still authorize both parent and stream.
use super::*;
use connect_protocol::events::{SnapshotItem, SnapshotQuery};

#[test]
fn installed_snapshot_pages_follow_ready_connection_and_its_endpoint_withdrawal() {
    // The installed public QUIC path belongs to the Session service. Use
    // a journal-backed WebRTC preparation for this physical Store snapshot.
    let (f, connection) = Fixture::snapshot_room(&super::webrtc_ice::offer(1, "snapshot"));
    let id = connection.as_str();
    // The combined reader sees the journal-backed registration. There must
    // still be no materialization in the legacy connection table.
    assert_eq!(f.count("connections"), 1);
    assert_eq!(
        f.store
            .connection()
            .unwrap()
            .query_row("SELECT count(*) FROM main.connections", [], |r| r
                .get::<_, usize>(0))
            .unwrap(),
        0
    );
    assert_eq!(f.count("native_stream_snapshots"), 0);
    let page = |token| {
        f.store
            .conversation_snapshot(
                &f.keys[1],
                &f.cid,
                SnapshotQuery {
                    page: token,
                    limit: Some(1),
                },
            )
            .unwrap()
    };
    let read = |mut token: Option<String>| {
        let mut connections = 0;
        let mut streams = 0;
        loop {
            let response = page(token);
            for item in response.items {
                match item {
                    SnapshotItem::Connection(row) if row.connection_id == id => {
                        assert_eq!(row.state, "ready");
                        assert_eq!(row.endpoint_id, f.endpoints[0]);
                        assert_eq!(row.device_id, "device-0");
                        assert_eq!(row.participant_id, f.pids[0]);
                        assert_eq!((row.membership_epoch, row.generation), (1, 1));
                        assert_eq!(row.stream_revision, Some(1));
                        connections += 1;
                    }
                    SnapshotItem::Stream(row) if row.connection_id.as_deref() == Some(id) => {
                        assert_eq!(row.participant_id, f.pids[0]);
                        assert_eq!(row.stream_id, "audio");
                        assert_eq!(row.medium, "audio");
                        streams += 1;
                    }
                    _ => {}
                }
            }
            token = response.next;
            if token.is_none() {
                return (connections, streams);
            }
        }
    };
    thread_local! {
        static LEGACY_DISCOVERY: std::cell::Cell<u32> = const { std::cell::Cell::new(0) };
    }
    fn trace(sql: &str) {
        if [
            "SELECT created_at,record_id FROM operations",
            "SELECT session_id FROM session_record_intents",
            "SELECT id FROM provider_session_voice WHERE json_extract",
        ]
        .iter()
        .any(|prefix| sql.trim_start().starts_with(*prefix))
        {
            LEGACY_DISCOVERY.set(LEGACY_DISCOVERY.get() + 1);
        }
    }
    LEGACY_DISCOVERY.set(0);
    f.store.connection().unwrap().trace(Some(trace));
    assert_eq!(read(None), (1, 1));
    assert_eq!(LEGACY_DISCOVERY.get(), 0);
    f.store.connection().unwrap().trace(None);
    let directory = f.store.endpoint_directory().unwrap();
    let verified = directory.verified(&f.endpoints[0]).unwrap();
    assert_eq!(verified.revision, 1);
    assert!(!verified.withdrawn());
    let continuation = page(None).next.unwrap();
    f.store
        .execute_provisioning(
            &f.admin,
            ProvisioningCommand::RevokeEndpoint {
                operation_id: "withdraw-snapshot-endpoint".into(),
                endpoint_id: f.endpoints[0].clone(),
                expected_revision: 1,
            },
        )
        .unwrap();
    // The original held verification and a fresh lookup both lose access.
    assert!(verified.withdrawn());
    assert!(directory.verified(&f.endpoints[0]).is_none());
    assert_eq!(read(Some(continuation)), (0, 0));
    assert_eq!(read(None), (0, 0));
    let c = f.store.connection().unwrap();
    assert!(crate::connection_control::preparation::endpoint(&c, "absent-in-directory").is_err());
    let (parents, withdrawals): (u64, u64) = c
        .query_row(
            "SELECT (SELECT count(*) FROM main.endpoints WHERE id=?1),
                    (SELECT count(*) FROM durable_journal_facts
                     WHERE subject_kind=?2 AND mutation_id='withdraw-snapshot-endpoint')",
            rusqlite::params![
                &f.endpoints[0],
                connect_durable::session_journal::SUBJECT_PROVISIONING
            ],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!((parents, withdrawals), (0, 1));
}
