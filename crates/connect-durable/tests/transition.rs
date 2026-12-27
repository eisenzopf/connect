//! Even a job that overlooks a transition error cannot commit an outcome
//! without the matching entries. This exercises a real SQLite rollback and
//! the typed callback registered once at open.
mod common;
use common::*;
use connect_durable::*;
use rusqlite::Connection;

fn registered() -> Config {
    Config {
        transition_journal: Some(TransitionJournal::new(
            |sql| {
                sql.execute_batch("CREATE TABLE IF NOT EXISTS events(id INTEGER PRIMARY KEY)")
                    .is_ok()
            },
            |_, _| Ok(None),
            |sql, entries: &[i64]| {
                let mut rows = 0;
                for id in entries {
                    rows += sql
                        .execute("INSERT OR IGNORE INTO events(id) VALUES(?1)", [id])
                        .map_err(|_| Error::Storage)?;
                }
                Ok(rows)
            },
            std::mem::size_of_val,
        )),
        ..metered()
    }
}

#[tokio::test]
async fn ignored_partial_journal_and_wrong_type_errors_poison_the_whole_job() {
    let path = db("partial-append");
    let durable = Durable::open(&path, registered()).expect("open");
    let fx = fixture(&durable).await;
    let handle = std::sync::Arc::new(accept(&durable, fx, "op-1").await);
    let failed = handle.clone();
    let partial = durable
        .write(move |tx| {
            tx.finish_kept(&failed, Outcome::Succeeded(None))?;
            // First row inserted, second row refused as a duplicate.
            let _ = tx.append_transition_journal(&[2_i64, 2]);
            Ok(())
        })
        .await;
    assert!(matches!(
        partial,
        Err(Error::Conflict("journal ID already in use"))
    ));
    assert_eq!(count(&path, "events"), 0);
    let failed = handle.clone();
    let wrong_type = durable
        .write(move |tx| {
            tx.finish_kept(&failed, Outcome::Succeeded(None))?;
            let _ = tx.append_transition_journal(&[1_u64]);
            Ok(())
        })
        .await;
    assert!(matches!(wrong_type, Err(Error::Invalid(_))));
    assert_eq!(count(&path, "events"), 0);
    let original = durable
        .read(move |r| r.operation(fx.owner, b"op-1"))
        .await
        .expect("read")
        .value
        .expect("record");
    assert_eq!(original.state, OperationState::Accepted);
    durable
        .write(move |tx| {
            tx.finish_kept(&handle, Outcome::Succeeded(None))?;
            tx.append_transition_journal(&[2_i64, 3])
        })
        .await
        .expect("retry with same operation");
    assert_eq!(count(&path, "events"), 2);
    assert_eq!(durable.counters().journal_events, 0);
}

#[test]
fn incompatible_owed_journal_schema_is_explicitly_refused_without_mutation() {
    let path = db("old-schema");
    let db = Connection::open(&path).expect("open");
    db.execute_batch(include_str!("../migrations/001_durable.sql"))
        .expect("original schema");
    db.execute_batch(
        "INSERT INTO durable_schema(version,applied_at) VALUES(2,1);
            CREATE TABLE durable_owed_journal(id INTEGER PRIMARY KEY);
            INSERT INTO durable_owed_journal VALUES(17);",
    )
    .expect("old outstanding journal");
    drop(db);
    let result = Durable::open(&path, metered());
    assert!(matches!(
        result,
        Err(Error::Invalid("incompatible durable journal schema"))
    ));
    assert_eq!(count(&path, "durable_owed_journal"), 1);
    assert_eq!(count(&path, "durable_schema"), 1);
}

#[tokio::test]
async fn a_restarted_status_and_replay_retain_the_source_and_actual_times() {
    let path = db("persisted-address");
    let durable = open(&path);
    let fx = fixture(&durable).await;
    let source = OperationSource {
        conversation_id: "conv".into(),
        session_id: "session".into(),
        connection_id: Some("conn".into()),
        expected_revision: Some(25),
        authority: Some(OperationAuthority::Replacement(ReplacementAuthority {
            private_consultation: None,
            transport: Some(ReplacementTransport::Native),
            actor_participant_id: "part-owner".into(),
            actor_epoch: 5,
            initiator_identity: "initiator".into(),
            retained_identity: "retained".into(),
            source_connection_id: "conn".into(),
            retained_connection_id: "other".into(),
            candidate_connection_id: Some("candidate".into()),
            video: None,
        })),
    };
    let intended = source.clone();
    let accept = durable
        .write(move |tx| {
            tx.accept_with_source(
                AcceptIntent {
                    journal: Some(52),
                    expires_at: Some(1_915_379_200_999),
                    ..intent(fx, b"op-source")
                },
                Some(&intended),
            )
            .map(accepted)
        })
        .await
        .expect("accept once");
    assert_eq!(accept.cost.data_statements(), 1);
    let mut handle = accept.value;
    let created = handle.accepted_at();
    let done = durable
        .write(move |tx| {
            let effect = tx.begin_effect(
                &mut handle,
                EffectIntent {
                    provider: Provider::DeviceSignal,
                    provider_ref: None,
                },
            )?;
            tx.settle_effect(effect, Settlement::Confirmed, None)?;
            tx.finish(handle, Outcome::Succeeded(Some(b"ok")))
        })
        .await
        .expect("finish")
        .value;
    assert_eq!(done.accepted_at, created);
    assert_eq!(done.accepted_revision, 1);
    assert_eq!(Some(done.updated_at), done.finished_at);
    assert!(done.updated_at >= created);
    assert_eq!(done.expires_at, Some(1_915_379_200_999));
    assert_eq!(done.source.as_deref(), Some(&source));
    durable.close();

    let durable = open(&path);
    let found = durable
        .read(move |reads| reads.operation(fx.owner, b"op-source"))
        .await
        .expect("status after restart");
    assert_eq!(found.cost.data_statements(), 1);
    assert_eq!(found.value.as_ref(), Some(&done));
    let changed = OperationSource {
        expected_revision: Some(26),
        ..source.clone()
    };
    let mismatch = durable
        .write(move |tx| {
            tx.accept_with_source(
                AcceptIntent {
                    journal: Some(52),
                    ..intent(fx, b"op-source")
                },
                Some(&changed),
            )
        })
        .await;
    assert!(matches!(mismatch, Err(Error::Conflict(_))));
    let replay = durable
        .write(move |tx| {
            tx.accept_with_source(
                AcceptIntent {
                    journal: Some(52),
                    ..intent(fx, b"op-source")
                },
                Some(&source),
            )
        })
        .await
        .expect("replay")
        .value;
    let Accept::Replay(record) = replay else {
        panic!("replay accepted twice")
    };
    assert_eq!(record, done);
}

#[tokio::test]
async fn another_installation_or_secret_cannot_reinterpret_an_existing_operation() {
    let path = db("installation");
    let durable = open(&path);
    let fx = fixture(&durable).await;
    let handle = accept(&durable, fx, "op-address").await;
    let id = durable.ids().encode(handle.op());
    let counters = durable.counters();
    durable.close();
    let binding = installation_fingerprint(&path)
        .expect("read bound secret")
        .expect("existing fingerprint");
    for config in [
        Config {
            installation_id: [21; 16],
            ..metered()
        },
        Config {
            id_secret: [23; 32],
            ..metered()
        },
    ] {
        let refused = Durable::open(&path, config);
        assert!(matches!(
            refused,
            Err(Error::Invalid("installation does not match durable state"))
        ));
        assert_eq!(
            installation_fingerprint(&path).expect("read original fingerprint"),
            Some(binding)
        );
    }
    let durable = open(&path);
    assert_eq!(durable.ids().encode(handle.op()), id);
    assert_eq!(durable.counters(), counters);
    assert!(durable
        .read(move |r| r.principal_id(fx.owner))
        .await
        .expect("mapped owner")
        .value
        .is_some());
}

#[test]
fn a_file_path_or_extra_uri_parameter_cannot_be_opened_as_an_ephemeral_database() {
    for uri in [
        "state.sqlite3",
        "file:/connect-abcdefgh?vfs=memdb",
        "file:/connect-0123456789abcdef0123456789abcdef?vfs=memdb&mode=rwc",
    ] {
        assert!(matches!(
            Durable::open_ephemeral(uri, metered(), ()),
            Err(Error::Invalid("invalid ephemeral database name"))
        ));
    }
}

#[tokio::test]
async fn large_journal_entries_stop_the_group_at_the_actual_binding_size() {
    let config = Config {
        transition_journal: Some(TransitionJournal::new(
            |sql| sql.execute_batch("CREATE TABLE events(body BLOB)").is_ok(),
            |_, _| Ok(None),
            |sql, entries: &[Vec<u8>]| {
                sql.execute("INSERT INTO events VALUES(?1)", [&entries[0]])
                    .map_err(|_| Error::Storage)
            },
            Vec::len,
        )),
        group_bytes: 2048,
        ..metered()
    };
    let db_path = db("group-body");
    let worker = Durable::open(&db_path, config).expect("open metered worker");
    let (release, blocker) = running_blocker(&worker);
    let jobs: Vec<_> = (0..4)
        .map(|_| {
            worker
                .try_write(|tx| tx.append_transition_journal(&[vec![8u8; 4096]]))
                .expect("enqueue large entry")
        })
        .collect();
    release.send(()).expect("release worker");
    assert_eq!(blocker.wait().await.expect("blocker committed").group, 1);
    for job in jobs {
        assert_eq!(job.wait().await.expect("large entry committed").group, 1);
    }
    assert_eq!(count(&db_path, "events"), 4);
}

#[test]
fn immediate_same_process_reopens_get_distinct_default_owner_epochs() {
    let epochs = (0..64)
        .map(|_| Config::default().owner_epoch)
        .collect::<Vec<_>>();
    assert!(epochs.windows(2).all(|pair| pair[1] > pair[0]));
}

#[tokio::test]
async fn immutable_authority_is_bounded_and_corrupt_membership_is_never_a_missing_grant() {
    let path = db("authority");
    let durable = open(&path);
    let fx = fixture(&durable).await;
    let source = OperationSource {
        conversation_id: "conversation".into(),
        session_id: "session".into(),
        connection_id: Some("source".into()),
        expected_revision: Some(7),
        authority: Some(OperationAuthority::Replacement(ReplacementAuthority {
            private_consultation: None,
            transport: Some(ReplacementTransport::Native),
            actor_participant_id: "participant".into(),
            actor_epoch: 4,
            initiator_identity: "initiator".into(),
            retained_identity: "retained".into(),
            source_connection_id: "source".into(),
            retained_connection_id: "peer".into(),
            candidate_connection_id: None,
            video: None,
        })),
    };
    for variant in 0..5 {
        let mut invalid = source.clone();
        let OperationAuthority::Replacement(scope) =
            invalid.authority.as_mut().expect("original scope")
        else {
            panic!("wrong command")
        };
        match variant {
            0 => scope.actor_epoch = 0,
            1 => scope.actor_participant_id.clear(),
            2 => scope.source_connection_id = "another".into(),
            3 => scope.candidate_connection_id = Some("peer".into()),
            _ => scope.retained_identity = "i".repeat(257),
        }
        let result = durable
            .write(move |tx| tx.accept_with_source(intent(fx, b"bound"), Some(&invalid)))
            .await;
        assert!(matches!(result, Err(Error::Invalid(_))), "{result:?}");
    }
    assert_eq!(count(&path, "durable_operations"), 0);
    let accepted_source = source.clone();
    let operation = durable
        .write(move |tx| {
            tx.accept_with_source(intent(fx, b"bound"), Some(&accepted_source))
                .map(accepted)
        })
        .await
        .expect("accept with authority");
    assert_eq!(operation.cost.data_statements(), 1);
    let mut changed = source.clone();
    let Some(OperationAuthority::Replacement(authority)) = changed.authority.as_mut() else {
        panic!("stored authority")
    };
    authority.actor_epoch += 1;
    let replay = durable
        .write(move |tx| tx.accept_with_source(intent(fx, b"bound"), Some(&changed)))
        .await;
    assert!(matches!(replay, Err(Error::Conflict(_))));
    let stored = durable
        .read(move |reads| reads.operation(fx.owner, b"bound"))
        .await
        .expect("read accepted source")
        .value
        .expect("accepted record");
    assert_eq!(stored.source.as_deref(), Some(&source));
    let key = stored.op;
    // Corrupt a test copy directly. The ordinary reader and the startup
    // projection must both fail rather than treating partial authority as
    // the absence of authority.
    let db = Connection::open(&path).expect("open corruptible copy");
    for (malform, restore) in [
        ("command=1", "command=2"),
        ("accepted_revision=0", "accepted_revision=1"),
        ("accepted_revision=2", "accepted_revision=1"),
        ("code=2", "code=NULL"),
        ("session_id=''", "session_id='session'"),
        ("conversation_id=NULL", "conversation_id='conversation'"),
        ("connection_id=''", "connection_id='source'"),
        (
            "actor_participant_id=NULL",
            "actor_participant_id='participant'",
        ),
    ] {
        let update = |columns: &str| {
            assert_eq!(
                db.execute(
                    &format!("UPDATE durable_operations SET {columns} WHERE op_k=?1"),
                    [key.get()],
                )
                .expect("change one source field"),
                1,
            );
        };
        update(malform);
        assert!(
            matches!(
                durable.read(move |r| r.operation_by_key(key)).await,
                Err(Error::Storage)
            ),
            "stored projection accepted {malform}"
        );
        assert!(
            matches!(
                durable.read(|r| r.unfinished_operations()).await,
                Err(Error::Storage)
            ),
            "startup projection accepted {malform}"
        );
        update(restore);
        assert_eq!(
            durable
                .read(move |r| r.operation_by_key(key))
                .await
                .expect("read restored source")
                .value
                .as_ref(),
            Some(&stored)
        );
    }
}

#[test]
fn recovery_reads_the_ordered_open_index_without_a_temporary_sort() {
    let path = db("recovery-index");
    open(&path).close();
    let c = Connection::open(&path).expect("open index fixture");
    let mut plan = c.prepare(
        "EXPLAIN QUERY PLAN SELECT * FROM durable_operations o INDEXED BY durable_operations_open
         WHERE o.state=6 OR o.state<=2 ORDER BY o.op_k",
    ).expect("explain recovery query");
    let details = plan
        .query_map([], |row| row.get::<_, String>(3))
        .expect("read plan")
        .collect::<rusqlite::Result<Vec<_>>>()
        .expect("collect plan");
    assert!(
        details
            .iter()
            .any(|s| s.contains("USING INDEX durable_operations_open")),
        "{details:?}"
    );
    assert!(
        !details.iter().any(|s| s.contains("TEMP B-TREE")),
        "{details:?}"
    );
}
