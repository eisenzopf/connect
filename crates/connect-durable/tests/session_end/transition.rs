//! Exercise a borrowed writer with real SQLite rollback and a second
//! connection to the same file. The production guard belongs to Store.
use super::*;
use rusqlite::Connection;
use std::sync::{Mutex, Weak};

struct Projection {
    connection: Mutex<Connection>,
    writer: Weak<Durable>,
}

fn config() -> Config {
    let journal = TransitionJournal::new(
        |db| {
            db.execute_batch(
            "CREATE TABLE IF NOT EXISTS projected(id TEXT PRIMARY KEY, terminal INTEGER NOT NULL);
             INSERT OR IGNORE INTO projected VALUES('session',0);
             CREATE TABLE IF NOT EXISTS events(id INTEGER PRIMARY KEY);"
        ).is_ok()
        },
        |_, _| Ok(None),
        |db, entries: &[i64]| {
            let mut count = 0;
            for item in entries {
                count += db
                    .execute("INSERT INTO events VALUES(?1)", [item])
                    .map_err(|_| Error::Storage)?;
            }
            Ok(count)
        },
        std::mem::size_of_val,
    )
    .with_session_end(
        |p: &Projection, writer, run| {
            if !p.writer.ptr_eq(writer) {
                return Err(Error::Forbidden("other writer"));
            }
            let conn = p.connection.try_lock().map_err(|_| Error::Busy)?;
            assert!(conn.is_autocommit());
            run(&conn);
            assert!(conn.is_autocommit());
            Ok(())
        },
        |_, db, handle| {
            assert!(!db.is_autocommit());
            let original = handle.control().unwrap();
            assert_eq!(original.command, Command::SessionEnd);
            let rows = db
                .execute(
                    "UPDATE projected SET terminal=1 WHERE id=?1 AND terminal=0",
                    [&original.source.session_id],
                )
                .map_err(|_| Error::Storage)?;
            if rows != 1 {
                return Err(Error::Conflict("already terminal"));
            }
            Ok(b"released".to_vec())
        },
    );
    Config {
        transition_journal: Some(journal),
        ..metered()
    }
}

fn visible(p: &Projection) -> (i64, i64) {
    p.connection
        .lock()
        .unwrap()
        .query_row(
            "SELECT terminal,(SELECT COUNT(*) FROM events) FROM projected",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap()
}

#[tokio::test]
async fn only_the_bound_projection_and_journal_can_commit_the_original() {
    let file = db("guarded-end");
    let d = Arc::new(Durable::open(&file, config()).unwrap());
    let (handle, effect) = begin(&d, fixture(&d).await).await;
    let signal = d.control_signal(&handle, effect).unwrap();
    let other = Arc::new(open(&db("different")));
    let wrong = Arc::new(Projection {
        writer: Arc::downgrade(&other),
        connection: Mutex::new(Connection::open(&file).unwrap()),
    });
    assert!(matches!(
        d.finish_session_end(handle.clone(), &signal, wrong.clone(), |_| Ok(1i64))
            .await,
        Err(Error::Forbidden(_))
    ));
    assert_eq!(visible(&wrong), (0, 0));
    let store = Arc::new(Projection {
        writer: Arc::downgrade(&d),
        connection: Mutex::new(Connection::open(&file).unwrap()),
    });
    // The Store projection ran, but the event was refused in that same job.
    let failed = d
        .finish_session_end(handle.clone(), &signal, store.clone(), |_| {
            Err::<i64, _>(Error::Storage)
        })
        .await;
    assert!(matches!(failed, Err(Error::Storage)));
    assert_eq!(visible(&store), (0, 0));
    let op = handle.op();
    d.read(move |r| {
        assert_eq!(
            r.operation_by_key(op)?.unwrap().state,
            OperationState::Committing
        );
        assert_eq!(r.effect(effect)?.unwrap().state, EffectState::Submitting);
        Ok(())
    })
    .await
    .unwrap();
    let (row, mut proof) = d
        .finish_session_end(handle.clone(), &signal, store.clone(), |row| {
            Ok(row.op.get())
        })
        .await
        .unwrap();
    proof.consume(&signal, &row).unwrap();
    assert_eq!(visible(&store), (1, 1));
    assert_eq!(row.state, OperationState::Succeeded);
    assert!(d
        .finish_session_end(handle, &signal, store.clone(), |_| Ok(2i64))
        .await
        .is_err());
    assert_eq!(visible(&store), (1, 1));
    // The next queued job is back on the ordinary connection.
    let replay = d
        .read(move |r| r.operation_by_key(op))
        .await
        .unwrap()
        .value
        .unwrap();
    assert_eq!(replay, row);
}
