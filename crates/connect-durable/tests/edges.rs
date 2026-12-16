//! Edges the adversarial v3c review found untested: a reused session key,
//! the two membership read helpers, period report arithmetic, partial-zero
//! config, keyspace exhaustion, and the bytes a block reservation and a
//! session bind toward the group cap.
mod common;
use common::*;
use connect_durable::*;

/// A second tenant with its own principal, conversation and session, keyed
/// from blocks `fx` already reserved.
async fn other_tenant(durable: &Durable, fx: Fixture) -> Fixture {
    let owner = provisioned(durable, "tenant-2", "identity-2").await;
    let (conversation, session) = (fx.new_conversation_key(), fx.new_session_key());
    durable
        .write(move |tx| {
            let tenant = owner.tenant();
            let conversation = tx.new_conversation(tenant, conversation)?;
            let session = tx.new_session(conversation, session)?;
            Ok(Fixture {
                tenant,
                owner,
                conversation,
                session,
                blocks: fx.blocks,
            })
        })
        .await
        .expect("second tenant")
        .value
}

fn members(principals: &[PrincipalKey]) -> Vec<Recipient> {
    principals
        .iter()
        .map(|p| Recipient {
            recipient: *p,
            epoch: Some(1),
            membership: Some(Membership { epoch: 1 }),
        })
        .collect()
}

async fn append_n(durable: &Durable, fx: Fixture, recipients: Vec<Recipient>, n: usize) {
    for _ in 0..n {
        let recipients = recipients.clone();
        durable
            .write(move |tx| {
                tx.append(&event(fx, EventKind::ConnectionReplaced, None, &recipients))
            })
            .await
            .expect("append");
    }
}

#[tokio::test]
async fn a_reused_session_key_is_a_conflict_in_any_conversation() {
    let path = db("edge-session-key");
    let durable = open(&path);
    let fx = fixture(&durable).await;
    let error = durable
        .write(move |tx| tx.new_session(fx.conversation, fx.session))
        .await
        .expect_err("same conversation");
    assert_eq!(error, Error::Conflict("session key is already used"));
    let elsewhere = fx.new_conversation_key();
    let error = durable
        .write(move |tx| {
            tx.new_conversation(fx.tenant, elsewhere)?;
            tx.new_session(elsewhere, fx.session)
        })
        .await
        .expect_err("another conversation");
    assert_eq!(error, Error::Conflict("session key is already used"));
    assert_eq!(rusqlite::Connection::open(&path).unwrap().query_row(
        "SELECT count(*) FROM durable_journal_facts WHERE subject_kind=19 AND session_k IS NOT NULL",
        [],|r|r.get::<_,i64>(0)).unwrap(),1);
    // The refusal is the job's own: a fresh key still works afterwards.
    let fresh = fx.new_session_key();
    let opened = durable
        .write(move |tx| tx.new_session(fx.conversation, fresh))
        .await
        .expect("fresh key")
        .value;
    assert_eq!(opened, fresh);
}

#[tokio::test]
async fn reads_name_the_sessions_conversation_and_the_conversations_tenant() {
    let durable = open(&db("edge-reads"));
    let fx = fixture(&durable).await;
    let other = other_tenant(&durable, fx).await;
    assert_ne!(other.tenant, fx.tenant);
    let (never_session, never_conversation) = (fx.new_session_key(), fx.new_conversation_key());
    let found = durable
        .read(move |r| {
            Ok((
                r.session_conversation(fx.session)?,
                r.session_conversation(other.session)?,
                r.session_conversation(never_session)?,
                r.conversation_tenant(fx.conversation)?,
                r.conversation_tenant(other.conversation)?,
                r.conversation_tenant(never_conversation)?,
            ))
        })
        .await
        .expect("reads")
        .value;
    assert_eq!(
        found,
        (
            Some(fx.conversation),
            Some(other.conversation),
            None,
            Some(fx.tenant),
            Some(other.tenant),
            None,
        )
    );
}

/// Events and deliveries differ (several recipients), two tenants share
/// the first period, and the second drop is measured from the first drop's
/// bounds, not from zero.
#[tokio::test]
async fn period_reports_count_events_deliveries_and_tenants_from_each_bound() {
    let path = db("edge-reports");
    let durable = open(&path);
    let fx = fixture(&durable).await;
    let other = other_tenant(&durable, fx).await;
    let mut ones = vec![fx.owner];
    ones.extend(principals(&durable, fx, "one", 1).await);
    let mut twos = vec![other.owner];
    twos.extend(principals(&durable, other, "two", 2).await);

    // Period 1: 3 events x 2 recipients + 2 events x 3 recipients.
    append_n(&durable, fx, members(&ones), 3).await;
    append_n(&durable, other, members(&twos), 2).await;
    let first = durable.close_period().await.expect("close 1");
    assert_eq!(
        (
            first.period,
            first.events,
            first.deliveries,
            first.tenant_rows
        ),
        (1, 5, 12, 2)
    );
    // Period 2 starts at sequence 6: 4 events x 1 recipient, one tenant.
    append_n(&durable, fx, members(&ones[..1]), 4).await;
    let second = durable.close_period().await.expect("close 2");
    assert_eq!(
        (
            second.period,
            second.events,
            second.deliveries,
            second.tenant_rows
        ),
        (2, 4, 4, 1)
    );
    // An empty period reports zeros, not the previous period's figures.
    let empty = durable.close_period().await.expect("close 3");
    assert_eq!(
        (
            empty.period,
            empty.events,
            empty.deliveries,
            empty.tenant_rows
        ),
        (3, 0, 0, 0)
    );

    let dropped = durable.drop_period(1).await.expect("drop 1");
    assert_eq!(
        (
            dropped.period,
            dropped.events,
            dropped.deliveries,
            dropped.tenant_rows
        ),
        (1, 5, 12, 2)
    );
    let dropped = durable.drop_period(2).await.expect("drop 2");
    assert_eq!(
        (
            dropped.period,
            dropped.events,
            dropped.deliveries,
            dropped.tenant_rows
        ),
        (2, 4, 4, 1)
    );
    let dropped = durable.drop_period(3).await.expect("drop 3");
    assert_eq!(
        (dropped.events, dropped.deliveries, dropped.tenant_rows),
        (0, 0, 0)
    );
}

#[test]
fn each_zero_capacity_is_refused_on_its_own() {
    let zeroed = [
        Config {
            queue: 0,
            ..metered()
        },
        Config {
            group_jobs: 0,
            ..metered()
        },
        Config {
            group_bytes: 0,
            ..metered()
        },
    ];
    for (i, config) in zeroed.into_iter().enumerate() {
        let refused = Durable::open(&db("edge-zero"), config).err();
        assert_eq!(
            refused,
            Some(Error::Invalid("queue and group capacities")),
            "capacity {i} alone at zero"
        );
    }
    let smallest = Config {
        queue: 1,
        group_jobs: 1,
        group_bytes: 1,
        ..metered()
    };
    Durable::open(&db("edge-one"), smallest)
        .expect("1 is enough for each")
        .close();
}

/// The last block below `i64::MAX >> BLOCK_BITS` is handed out, the one
/// after it is refused before any statement, and the refusal survives a
/// reopen.
#[tokio::test]
async fn the_last_block_of_a_keyspace_is_reserved_and_the_next_is_refused() {
    let path = db("edge-keyspace");
    let durable = open(&path);
    fixture(&durable).await;
    durable.close();
    let last = (i64::MAX >> BLOCK_BITS) - 1;
    rusqlite::Connection::open(&path)
        .expect("side")
        .execute(
            "INSERT INTO durable_key_blocks(kind,block,reserved_at) VALUES(?1,?2,1)",
            rusqlite::params![KeyKind::Call.code(), last - 1],
        )
        .expect("near the end");
    let durable = open(&path);
    let block = durable
        .write(|tx| tx.reserve_block(KeyKind::Call))
        .await
        .expect("the last block")
        .value;
    assert_eq!(block.block, last);
    assert!(
        block.first() > 0 && block.end() > block.first(),
        "no overflow"
    );
    let refused = durable
        .write(|tx| Ok(tx.reserve_block(KeyKind::Call)))
        .await
        .expect("job");
    assert_eq!(refused.value, Err(Error::Invalid("keyspace exhausted")));
    assert_eq!(refused.cost.data_statements(), 0);
    // Other keyspaces are unaffected.
    durable
        .write(|tx| tx.reserve_block(KeyKind::Session))
        .await
        .expect("session keyspace");
    durable.close();
    let durable = open(&path);
    let refused = durable
        .write(|tx| tx.reserve_block(KeyKind::Call))
        .await
        .expect_err("still exhausted");
    assert_eq!(refused, Error::Invalid("keyspace exhausted"));
}

/// Queue `jobs` behind a running blocker so they drain as one batch, and
/// return each job's group size.
async fn group_sizes<F>(durable: &Durable, jobs: usize, job: F) -> Vec<usize>
where
    F: Fn(usize) -> Box<dyn FnOnce(&mut Tx<'_>) -> Result<()> + Send> + Copy,
{
    let (hold, blocker) = running_blocker(durable);
    let pending: Vec<_> = (0..jobs)
        .map(|n| {
            let body = job(n);
            durable.try_write(move |tx| body(tx)).expect("queued")
        })
        .collect();
    hold.send(()).expect("release");
    assert_eq!(blocker.wait().await.expect("blocker").group, 1);
    let mut sizes = Vec::new();
    for job in pending {
        sizes.push(job.wait().await.expect("job").group);
    }
    sizes
}

/// A block reservation binds 24 bytes. Session binds now charge their
/// complete journal fact. Exercise both the single and paired cuts.
#[tokio::test]
async fn reservations_and_sessions_bind_their_bytes_toward_the_group_cap() {
    let path = db("edge-bytes");
    let durable = Durable::open(
        &path,
        Config {
            group_bytes: 24,
            ..metered()
        },
    )
    .expect("open");
    let fx = fixture(&durable).await;
    let reservations = group_sizes(&durable, 3, |_| {
        Box::new(|tx: &mut Tx<'_>| tx.reserve_block(KeyKind::Call).map(|_| ()))
    })
    .await;
    assert_eq!(reservations, vec![1, 1, 1]);
    let base = fixture_tip(&durable, fx).await;
    let bind = durable
        .read(move |r| r.session_recovery(base - 1, 1))
        .await
        .unwrap()
        .value;
    let bytes = bind[0].fact.append_bytes();
    assert!(bytes > 24);
    durable.close();
    let durable = Durable::open(
        &db("edge-bind-bytes"),
        Config {
            group_bytes: 2 * bytes,
            ..metered()
        },
    )
    .unwrap();
    let fx = fixture(&durable).await;
    let base = fixture_tip(&durable, fx).await;
    // Keys and private names have the same encoded width as the fixture bind.
    let sessions = group_sizes(&durable, 4, move |_| {
        let key = fx.new_session_key();
        Box::new(move |tx: &mut Tx<'_>| tx.new_session(fx.conversation, key).map(|_| ()))
    })
    .await;
    assert_eq!(sessions, vec![2, 2, 2, 2]);
    let facts = durable
        .read(move |r| r.session_recovery(base, 5))
        .await
        .unwrap()
        .value;
    assert_eq!(facts.len(), 4);
    assert!(facts.iter().all(|entry| entry.fact.append_bytes() == bytes));
}
