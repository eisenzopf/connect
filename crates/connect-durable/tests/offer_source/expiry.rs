//! Explicit library maintenance. A retired name proves neither its old
//! result nor a current grant for the corresponding public operation.
use super::*;
use connect_durable::session_journal::{verify_expiry, Phase};

const CASES: [(Command, &str); 7] = [
    (Command::ConnectionOffer, "offer"),
    (Command::ConnectionUpdate, "update"),
    (Command::ConnectionEnd, "end"),
    (Command::CapabilityAdvertise, "advertise"),
    (Command::StreamSubscribe, "subscribe"),
    (Command::StreamUnsubscribe, "unsubscribe"),
    (Command::SessionEnd, "session-end"),
];

fn admit(
    tx: &mut Tx<'_>,
    fx: Fixture,
    command: Command,
    id: &str,
    digest: &[u8; 32],
) -> Result<Accept> {
    let mut scope = source(5);
    // The operation ID is principal-scoped, but a public connection name
    // is exclusive across principals. Give each caller its own appearance.
    scope.connection_id = Some(format!("native-{}", fx.owner.get()));
    let mut actor = scope.offer().unwrap().clone();
    actor.actor_participant_id = format!("member-{}", fx.owner.get());
    scope.authority = Some(match command {
        Command::ConnectionOffer => OperationAuthority::Offer(actor),
        Command::ConnectionUpdate => OperationAuthority::Update(actor),
        Command::ConnectionEnd => OperationAuthority::End(actor),
        Command::CapabilityAdvertise => OperationAuthority::Advertise(actor),
        Command::StreamSubscribe => OperationAuthority::Subscribe(actor),
        Command::StreamUnsubscribe => OperationAuthority::Unsubscribe(actor),
        Command::SessionEnd => {
            scope.connection_id = None;
            OperationAuthority::SessionEnd(actor)
        }
        _ => panic!("unsupported test command"),
    });
    tx.accept_with_source(
        AcceptIntent {
            command,
            operation_id: id.as_bytes(),
            digest,
            terminal_reserve: (command == Command::ConnectionOffer).then_some(2),
            expires_at: Some(i64::MAX),
            ..original(fx)
        },
        Some(&scope),
    )
}

async fn check_retired(d: &Durable, fx: Fixture, command: Command, id: &'static str, op: OpKey) {
    assert!(matches!(
        d.write(move |tx| admit(tx, fx, command, id, &DIGEST)).await,
        Err(Error::Gone)
    ));
    let other = if command == Command::ConnectionOffer {
        Command::ConnectionUpdate
    } else {
        Command::ConnectionOffer
    };
    for (verb, digest) in [(command, OTHER_DIGEST), (other, DIGEST)] {
        assert!(matches!(
            d.write(move |tx| admit(tx, fx, verb, id, &digest)).await,
            Err(Error::Conflict(_))
        ));
    }
    assert!(d
        .expired_replacement(fx.owner, id.as_bytes())
        .unwrap()
        .is_none());
    let fact = d
        .read(move |r| {
            assert!(r.operation(fx.owner, id.as_bytes())?.is_none());
            r.session_original(fx.tenant.get(), fx.owner.get(), id)
        })
        .await
        .unwrap()
        .value
        .unwrap()
        .fact;
    verify_expiry(&fact).unwrap();
    assert_eq!(fact.subject_k, op.get());
    assert_eq!(fact.body, [1, command.code() as u8]);
    assert_eq!(
        fact.phase,
        Phase::Immediate {
            mutation_id: id.to_owned(),
            digest: DIGEST,
        }
    );
}

#[tokio::test]
async fn both_explicit_purges_keep_scoped_non_replacement_digests_across_reopen() {
    for range in [false, true] {
        let path = db("typed-expiry");
        let mut d = open(&path);
        let fx = fixture(&d).await;
        let base = fixture_tip(&d, fx).await;
        let peer = Fixture {
            owner: principals(&d, fx, "other", 1).await[0],
            ..fx
        };
        let mut originals = Vec::new();
        for (command, id) in CASES {
            let handle = d
                .write(move |tx| admit(tx, fx, command, id, &DIGEST).map(accepted))
                .await
                .unwrap()
                .value;
            originals.push((command, id, handle.op()));
            d.write(move |tx| tx.finish(handle, Outcome::Cancelled(Some(b"private result"))))
                .await
                .unwrap();
        }
        d.close_period().await.unwrap();
        // The same logical name belongs to a different principal in the
        // next period. Even an unbounded explicit range must leave it alone.
        let sibling = d
            .write(move |tx| {
                admit(tx, peer, Command::ConnectionOffer, "offer", &OTHER_DIGEST).map(accepted)
            })
            .await
            .unwrap()
            .value;
        let saved = d
            .write(move |tx| tx.finish(sibling, Outcome::Cancelled(None)))
            .await
            .unwrap()
            .value;
        assert_eq!(
            count(&path, "durable_operation_outcomes"),
            CASES.len() as i64
        );
        let started = std::time::Instant::now();
        let report = if range {
            d.purge_operation_range(1, i64::MAX, i64::MAX)
                .await
                .unwrap()
        } else {
            d.purge_operations(i64::MAX, CASES.len()).await.unwrap()
        };
        println!(
            "typed expiry including outcome removal, range={range} elapsed={:?} cost={:?}",
            started.elapsed(),
            report.cost
        );
        assert_eq!((report.removed, report.batches), (CASES.len() as i64, 1));
        // Legacy operation and outcome deletes plus one private fact batch.
        assert_eq!(report.cost.data_statements(), 3);
        for reopen in [false, true] {
            if reopen {
                d.close();
                d = open(&path);
            }
            for &(command, id, op) in &originals {
                check_retired(&d, fx, command, id, op).await;
            }
            let replay = d
                .write(move |tx| admit(tx, peer, Command::ConnectionOffer, "offer", &OTHER_DIGEST))
                .await
                .unwrap();
            assert!(matches!(replay.value, Accept::Replay(row) if row == saved));
            assert_eq!(d.counters().live_operations, 1);
            assert_eq!(count(&path, "durable_operation_outcomes"), 0);
            assert_eq!(
                count(&path, "durable_journal_facts"),
                base + CASES.len() as i64
            );
        }
        d.close();
    }
}
