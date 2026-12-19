//! Statement and VM-step budgets for every write, counted by SQLite's trace
//! hook and a progress handler with period 1 on the worker connection. Each
//! measured job is a lone job (BEGIN IMMEDIATE ... COMMIT, counted in its
//! cost) after a warm-up, so the numbers are steady-state.
mod common;
use common::*;
use connect_durable::*;

fn report(name: &str, cost: Cost) {
    println!(
        "budget {name}: data_statements={} control_statements={} vm_steps={}",
        cost.data_statements(),
        cost.control_statements,
        cost.vm_steps
    );
}

/// Exactly `data` data statements, one transaction, at most `vm_steps`.
fn exact(name: &str, cost: Cost, data: u64, vm_steps: u64) {
    report(name, cost);
    assert_eq!(cost.data_statements(), data, "{name}: {cost:?}");
    assert_eq!(cost.control_statements, 2, "{name}: BEGIN and COMMIT");
    assert!(
        cost.vm_steps <= vm_steps,
        "{name}: {cost:?} over {vm_steps}"
    );
}

/// VM-step ceilings: the steps measured December 13, 2026 (debug build,
/// BEGIN and COMMIT included) plus about 25 percent.
mod steps {
    pub const TENANT_PROVISION: u64 = 37;
    pub const PRINCIPAL_PROVISION: u64 = 40;
    pub const BLOCK_RESERVE: u64 = 34;
    pub const CONVERSATION_NEW: u64 = 30;
    pub const SESSION_NEW: u64 = 28;
    pub const ACCEPT: u64 = 92;
    pub const ACCEPT_DUPLICATE: u64 = 109;
    pub const FINISH: u64 = 159;
    pub const FINISH_PAYLOAD: u64 = 177;
    pub const REPLACE_ACCEPT: u64 = 92;
    pub const REPLACE_FINISH: u64 = 234;
    pub const EFFECT_BEGIN: u64 = 144;
    pub const EFFECT_SETTLE: u64 = 98;
    pub const CLOSE: u64 = 168;
    pub const RECONCILE: u64 = 163;
    pub const APPEND_1: u64 = 85;
    pub const APPEND_16: u64 = 412;
    pub const APPEND_256: u64 = 5512;
    pub const CALL_ANSWERED: u64 = 47;
    pub const CALL_ENDED: u64 = 30;
    pub const MEMBER_READMIT: u64 = 102;
    pub const MEMBER_ADMIT: u64 = 74;
    pub const MEMBER_DEPART: u64 = 83;
    pub const MEMBER_ROLE: u64 = 83;
    pub const INVITATION_ISSUE: u64 = 77;
    pub const INVITATION_CLOSE: u64 = 85;
    pub const LOAD: u64 = 55;
    pub const PURGE_2_BATCHES: u64 = 4889;
    pub const PERIOD_CLOSE: u64 = 583;
    pub const PERIOD_DROP: u64 = 373;
}

async fn cost<R: Send + 'static>(
    durable: &Durable,
    body: impl for<'t, 'c> FnOnce(&'t mut Tx<'c>) -> Result<R> + Send + 'static,
) -> (R, Cost) {
    let done = durable.write(body).await.expect("write");
    (done.value, done.cost)
}

/// The runtime-owned replace whose journal is connect-store's (boundary
/// entry 6): the accept INSERT carries the conversation the Session owner
/// named (still 1 statement, no lookup, no interning), and the finish is the
/// one UPDATE. Nothing is owed and nothing is cleared afterwards: the
/// service appends the journal entries inside the finish's own transaction
/// ([`Tx::transition_journal`]), so the only addition to the finish is that
/// append (measured in connect-service, where connect-store's writer runs).
#[tokio::test]
async fn runtime_replace_accept_carries_its_conversation_and_finish_owes_nothing() {
    let path = db("budget-conversation");
    // The key references connect-store's conversations.conversation_key: a
    // stand-in parent row for key 41 in the stand-in table (common::db).
    rusqlite::Connection::open(&path)
        .unwrap()
        .execute_batch("INSERT INTO conversations VALUES(41);")
        .unwrap();
    let durable = open(&path);
    let fx = fixture(&durable).await;
    let mut measured = (Cost::default(), Cost::default());
    for round in 0..3 {
        let id = format!("op-{round}").into_bytes();
        let (handle, accept) = cost(&durable, move |tx| {
            let mut intent = intent(fx, &id);
            intent.journal = Some(41);
            tx.accept(intent).map(accepted)
        })
        .await;
        let (record, finish) = cost(&durable, move |tx| {
            tx.finish_kept(&handle, Outcome::Cancelled(None))
        })
        .await;
        assert_eq!(record.journal, Some(41));
        measured = (accept, finish);
    }
    exact(
        "replace.accept (with conversation key)",
        measured.0,
        1,
        steps::REPLACE_ACCEPT,
    );
    exact("replace.finish (runtime)", measured.1, 1, steps::FINISH);
    // Counter: a key that cannot be a rowid is refused before any
    // statement.
    let refused = durable
        .write(move |tx| {
            let mut intent = intent(fx, b"op-zero");
            intent.journal = Some(0);
            tx.accept(intent).map(|_| ())
        })
        .await;
    assert!(matches!(refused, Err(Error::Invalid(_))), "{refused:?}");
    // Counter: a key that names no conversation is refused by the foreign
    // key, and nothing is accepted.
    let missing = durable
        .write(move |tx| {
            let mut intent = intent(fx, b"op-missing");
            intent.journal = Some(42);
            tx.accept(intent).map(|_| ())
        })
        .await;
    assert!(missing.is_err(), "{missing:?}");
    let raw = rusqlite::Connection::open(&path).unwrap();
    let kept: i64 = raw
        .query_row(
            "SELECT count(*) FROM durable_operations WHERE journal_conversation_k=42",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(kept, 0);
}

/// A native connection.replace: accept (1 statement), then finish with its
/// journal fact (1 + 2). Four data statements in two transactions.
#[tokio::test]
async fn replace_is_four_statements() {
    let durable = open(&db("budget-replace"));
    let fx = fixture(&durable).await;
    let mut measured = (Cost::default(), Cost::default());
    for round in 0..3 {
        let id = format!("op-{round}").into_bytes();
        let (handle, accept) =
            cost(&durable, move |tx| tx.accept(intent(fx, &id)).map(accepted)).await;
        let (_, finish) = cost(&durable, move |tx| {
            let link = handle.link();
            let r = [member(fx)];
            tx.append(&event(fx, EventKind::OperationCompleted, Some(&link), &r))?;
            tx.finish(handle, Outcome::Succeeded(None))
        })
        .await;
        measured = (accept, finish);
    }
    exact("replace.accept", measured.0, 1, steps::REPLACE_ACCEPT);
    exact(
        "replace.finish_with_journal",
        measured.1,
        3,
        steps::REPLACE_FINISH,
    );
    let total = measured.0 + measured.1;
    report("replace.total", total);
    assert_eq!(total.data_statements(), 4);
}

#[tokio::test]
async fn every_write_has_a_measured_budget() {
    let durable = open(&db("budget-writes"));
    let fx = fixture(&durable).await;
    let audience = principals(&durable, fx, "viewer", 256).await;
    let members = principals(&durable, fx, "member", 3).await;
    // Warm every statement once.
    for round in 0..3u32 {
        let last = round == 2;
        // Provisioning (rare, never per call).
        let name = format!("tenant-new-{round}");
        let (_, c) = cost(&durable, move |tx| tx.provision_tenant(&name)).await;
        if last {
            exact("provision.tenant", c, 1, steps::TENANT_PROVISION);
        }
        let name = format!("principal-{round}");
        let (_, c) = cost(&durable, move |tx| tx.provision_principal(fx.tenant, &name)).await;
        if last {
            exact("provision.principal", c, 1, steps::PRINCIPAL_PROVISION);
        }
        // Runtime keys: one block reservation per 2^20 keys.
        let (_, c) = cost(&durable, |tx| tx.reserve_block(KeyKind::Call)).await;
        if last {
            exact(
                "key_block.reserve (once per 2^20 keys)",
                c,
                1,
                steps::BLOCK_RESERVE,
            );
        }
        let key = fx.new_conversation_key();
        let (conversation, c) = cost(&durable, move |tx| tx.new_conversation(fx.tenant, key)).await;
        if last {
            exact("conversation.new", c, 1, steps::CONVERSATION_NEW);
        }
        let key = fx.new_session_key();
        let (_, c) = cost(&durable, move |tx| tx.new_session(conversation, key)).await;
        if last {
            exact("session.new (SessionOpened)", c, 1, steps::SESSION_NEW);
        }

        // Operations.
        let id = format!("op-{round}").into_bytes();
        let dup = id.clone();
        let (handle, c) = cost(&durable, move |tx| tx.accept(intent(fx, &id)).map(accepted)).await;
        if last {
            exact("operation.accept", c, 1, steps::ACCEPT);
        }
        let (_, c) = cost(&durable, move |tx| tx.accept(intent(fx, &dup)).map(|_| ())).await;
        if last {
            exact(
                "operation.accept_duplicate (window missed; 0 writes)",
                c,
                2,
                steps::ACCEPT_DUPLICATE,
            );
        }
        let (_, c) = cost(&durable, move |tx| {
            tx.finish(handle, Outcome::Succeeded(None))
        })
        .await;
        if last {
            exact("operation.finish", c, 1, steps::FINISH);
        }
        let id = format!("op-payload-{round}").into_bytes();
        let handle = durable
            .write(move |tx| tx.accept(intent(fx, &id)).map(accepted))
            .await
            .expect("accept")
            .value;
        let (_, c) = cost(&durable, move |tx| {
            tx.finish(handle, Outcome::Cancelled(Some(b"c-1,c-2")))
        })
        .await;
        if last {
            exact(
                "operation.finish_with_payload (cancelled)",
                c,
                2,
                steps::FINISH_PAYLOAD,
            );
        }

        // External effects, close-out, reconciliation.
        let id = format!("op-effect-{round}").into_bytes();
        let mut handle = durable
            .write(move |tx| tx.accept(intent(fx, &id)).map(accepted))
            .await
            .expect("accept")
            .value;
        let ((effect, handle), c) = cost(&durable, move |tx| {
            let effect = tx.begin_effect(
                &mut handle,
                EffectIntent {
                    provider: Provider::SipInitial,
                    provider_ref: None,
                },
            )?;
            Ok((effect, handle))
        })
        .await;
        if last {
            exact(
                "effect.begin (+ operation committing)",
                c,
                2,
                steps::EFFECT_BEGIN,
            );
        }
        let (_, c) = cost(&durable, move |tx| {
            tx.settle_effect(effect, Settlement::Confirmed, Some("dialog-1"))
        })
        .await;
        if last {
            exact("effect.settle", c, 1, steps::EFFECT_SETTLE);
        }
        let op = handle.op();
        let revision = handle.revision();
        let (closed, c) = cost(&durable, move |tx| {
            tx.close_operation(op, OperationState::Committing, revision, Close::Unknown)
        })
        .await;
        if last {
            exact("operation.close_out", c, 1, steps::CLOSE);
        }
        let (_, c) = cost(&durable, move |tx| {
            tx.reconcile_operation(op, closed.revision, Outcome::Succeeded(None))
        })
        .await;
        if last {
            exact("operation.reconcile", c, 1, steps::RECONCILE);
        }

        // Journal facts at 1, 16 and 256 recipients.
        for (n, ceiling) in [
            (1usize, steps::APPEND_1),
            (16, steps::APPEND_16),
            (256, steps::APPEND_256),
        ] {
            let who = audience[..n].to_vec();
            let (_, c) = cost(&durable, move |tx| {
                let r: Vec<Recipient> = who
                    .iter()
                    .map(|p| Recipient {
                        recipient: *p,
                        epoch: None,
                        membership: None,
                    })
                    .collect();
                tx.append(&event(fx, EventKind::ConnectionReplaced, None, &r))
            })
            .await;
            if last {
                exact(&format!("journal.append_{n}"), c, 2, ceiling);
            }
        }

        // Call records.
        let call_key = fx.new_call_key();
        let (call, c) = cost(&durable, move |tx| {
            tx.call_answered(CallAnswered {
                call: call_key,
                call_id: "a84b4c76e66710@pc33.example.test",
                tenant: fx.tenant,
                conversation: fx.conversation,
                session: Some(fx.session),
                operation: None,
                parent: None,
                direction: Direction::Outbound,
                from_uri: "sip:a@example.test",
                to_uri: "sip:b@example.test",
                answered_at: 1_000,
            })
        })
        .await;
        if last {
            exact("call.answered", c, 1, steps::CALL_ANSWERED);
        }
        let (_, c) = cost(&durable, move |tx| {
            tx.call_ended(call, 2_000, EndReason::Hangup)
        })
        .await;
        if last {
            exact("call.ended", c, 1, steps::CALL_ENDED);
        }

        // Membership: conditional revision UPDATE, then the record. Two
        // statements on every path; no cache, no read.
        let member_p = members[round as usize];
        let w = move |base| MemberWrite {
            conversation,
            principal: member_p,
            base_revision: base,
        };
        let (rev, c) = cost(&durable, move |tx| tx.member_admit(w(0), Role::Member, 1)).await;
        if last {
            exact("member.admit", c, 2, steps::MEMBER_ADMIT);
        }
        let load = durable.load_conversation(conversation).await.expect("load");
        if last {
            report("conversation.load_snapshot", load.cost);
            assert_eq!(load.cost.data_statements(), 3);
            assert!(load.cost.vm_steps <= steps::LOAD, "{:?}", load.cost);
        }
        let (rev, c) = cost(&durable, move |tx| tx.member_role(w(rev), Role::Moderator)).await;
        if last {
            exact("member.role", c, 2, steps::MEMBER_ROLE);
        }
        let (rev, c) = cost(&durable, move |tx| tx.member_depart(w(rev))).await;
        if last {
            exact("member.depart", c, 2, steps::MEMBER_DEPART);
        }
        let (rev, c) = cost(&durable, move |tx| tx.member_admit(w(rev), Role::Member, 2)).await;
        if last {
            exact("member.readmit", c, 2, steps::MEMBER_READMIT);
        }
        let expires = 4_000_000_000_000;
        let ((invite, rev), c) = cost(&durable, move |tx| {
            tx.invitation_issue(w(rev), Role::Observer, expires)
        })
        .await;
        if last {
            exact("invitation.issue", c, 2, steps::INVITATION_ISSUE);
        }
        let (_, c) = cost(&durable, move |tx| {
            tx.invitation_close(invite, w(rev), InvitationState::Accepted)
        })
        .await;
        if last {
            exact("invitation.close", c, 2, steps::INVITATION_CLOSE);
        }
    }
}

/// A purge batch that removes rows is the DELETE (with RETURNING), the
/// outcome DELETE, the ledger upsert and one upsert per tenant touched.
#[tokio::test]
async fn purge_batch_budget() {
    let path = db("budget-purge");
    let durable = open(&path);
    let fx = fixture(&durable).await;
    for n in 0..64 {
        let handle = accept(&durable, fx, &format!("op-{n}")).await;
        durable
            .write(move |tx| tx.finish(handle, Outcome::Succeeded(None)))
            .await
            .expect("finish");
    }
    durable.close_period().await.expect("close");
    let purged = durable.purge_operations(i64::MAX, 32).await.expect("purge");
    assert_eq!(purged.removed, 64);
    assert_eq!(purged.batches, 2);
    assert_eq!(durable.counters().live_operations, 0);
    assert_eq!(count(&path, "durable_operations"), 0);
    report("purge.2_batches", purged.cost);
    assert_eq!(purged.cost.data_statements(), 2 * 4);
    assert!(purged.cost.vm_steps <= steps::PURGE_2_BATCHES);
}

/// Closing a period: the scans of that period, one totals row per tenant,
/// the catalog update, the next period's DDL and its catalog row. Dropping
/// one: read its totals, two DROP TABLEs, the catalog update.
#[tokio::test]
async fn period_close_and_drop_budget() {
    let durable = open(&db("budget-period"));
    let fx = fixture(&durable).await;
    for _ in 0..8 {
        durable
            .write(move |tx| {
                let r = [member(fx)];
                tx.append(&event(fx, EventKind::ConnectionReplaced, None, &r))
            })
            .await
            .expect("append");
    }
    let close = durable.close_period().await.expect("close");
    report("period.close (1 tenant)", close.cost);
    assert_eq!(close.tenant_rows, 1);
    // One totals row, the catalog UPDATE, the next period's two tables and
    // index, its catalog row: no scan of the period.
    assert_eq!(close.cost.data_statements(), 6, "{:?}", close.cost);
    assert!(
        close.cost.vm_steps <= steps::PERIOD_CLOSE,
        "{:?}",
        close.cost
    );
    let dropped = durable.drop_period(1).await.expect("drop");
    report("period.drop", dropped.cost);
    assert_eq!((dropped.events, dropped.deliveries), (8, 8));
    assert!(
        dropped.cost.vm_steps <= steps::PERIOD_DROP,
        "{:?}",
        dropped.cost
    );
}

/// The counter is real: sixteen deliveries cost more steps than one, in the
/// same two statements; with metering off nothing is counted.
#[tokio::test]
async fn the_meter_counts_sqlite_work_not_calls() {
    let durable = open(&db("budget-meter"));
    let fx = fixture(&durable).await;
    let mut audience = vec![fx.owner];
    audience.extend(principals(&durable, fx, "viewer", 15).await);
    let mut costs = Vec::new();
    for n in [1usize, 16, 1, 16] {
        let who = audience[..n].to_vec();
        let (_, c) = cost(&durable, move |tx| {
            let r: Vec<Recipient> = who
                .iter()
                .map(|p| Recipient {
                    recipient: *p,
                    epoch: None,
                    membership: None,
                })
                .collect();
            tx.append(&event(fx, EventKind::ConnectionReplaced, None, &r))
        })
        .await;
        costs.push(c);
    }
    assert_eq!(costs[2].data_statements(), costs[3].data_statements());
    assert!(costs[3].vm_steps > costs[2].vm_steps + 15 * 3, "{costs:?}");
    let plain_durable = Durable::open(&db("budget-off"), plain()).expect("open");
    let off = plain_durable
        .write(|tx| tx.provision_tenant("t").map(|_| ()))
        .await
        .expect("off")
        .cost;
    assert_eq!(off, Cost::default());
}

/// A failed finish: one UPDATE, plus the one outcome INSERT only when a
/// payload carries a problem code the stored code cannot name. A live
/// `Expired` finish costs the same as any other failed finish.
#[tokio::test]
async fn a_failed_finish_is_one_statement_and_a_problem_payload_two() {
    let durable = open(&db("budget-failed-finish"));
    let fx = fixture(&durable).await;
    /// (name, code, payload, data statements, VM-step ceiling)
    type Case = (&'static str, FailureCode, Option<&'static [u8]>, u64, u64);
    let cases: [Case; 3] = [
        ("refused", FailureCode::Refused, None, 1, steps::FINISH),
        (
            "expired (live owner)",
            FailureCode::Expired,
            None,
            1,
            steps::FINISH,
        ),
        (
            "forbidden with problem credential-revoked",
            FailureCode::Forbidden,
            Some(br#"{"problem":"credential-revoked"}"#),
            2,
            steps::FINISH_PAYLOAD,
        ),
    ];
    for (name, code, payload, data, ceiling) in cases {
        let mut measured = Cost::default();
        for round in 0..3 {
            let id = format!("{name}-{round}").into_bytes();
            let handle = durable
                .write(move |tx| tx.accept(intent(fx, &id)).map(accepted))
                .await
                .expect("accept")
                .value;
            let (_, c) = cost(&durable, move |tx| {
                tx.finish(handle, Outcome::Failed { code, payload })
            })
            .await;
            measured = c;
        }
        exact(
            &format!("operation.finish_failed ({name})"),
            measured,
            data,
            ceiling,
        );
    }
}
