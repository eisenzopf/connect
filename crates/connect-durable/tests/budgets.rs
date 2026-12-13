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

/// VM-step ceilings: the steps measured December 12, 2026 (debug build,
/// BEGIN and COMMIT included) plus about 25 percent.
mod steps {
    pub const TENANT_NEW: u64 = 48;
    pub const NAME_HIT: u64 = 10;
    pub const PRINCIPAL_MISS: u64 = 25;
    pub const PRINCIPAL_NEW: u64 = 54;
    pub const CONVERSATION_NEW: u64 = 30;
    pub const SESSION_NEW: u64 = 28;
    pub const ACCEPT: u64 = 92;
    pub const ACCEPT_DUPLICATE: u64 = 109;
    pub const FINISH: u64 = 159;
    pub const FINISH_PAYLOAD: u64 = 177;
    pub const REPLACE_ACCEPT: u64 = 92;
    pub const REPLACE_FINISH: u64 = 223;
    pub const EFFECT_BEGIN: u64 = 155;
    pub const EFFECT_SETTLE: u64 = 103;
    pub const CLOSE: u64 = 168;
    pub const APPEND_1: u64 = 74;
    pub const APPEND_4: u64 = 145;
    pub const APPEND_16: u64 = 400;
    pub const CALL_ANSWERED: u64 = 47;
    pub const CALL_ENDED: u64 = 30;
    pub const MEMBER_LOADED: u64 = 95;
    pub const MEMBER_UNLOADED: u64 = 79;
    pub const MEMBER_DEPART: u64 = 77;
    pub const MEMBER_ROLE: u64 = 77;
    pub const INVITATION_ISSUE: u64 = 70;
    pub const INVITATION_CLOSE: u64 = 79;
    pub const LOAD: u64 = 55;
}

async fn cost<R: Send + 'static>(
    durable: &Durable,
    body: impl for<'t, 'c> FnOnce(&'t mut Tx<'c>) -> Result<R> + Send + 'static,
) -> (R, Cost) {
    let done = durable.write(body).await.expect("write");
    (done.value, done.cost)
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
    // Warm every statement once.
    for round in 0..3u32 {
        let last = round == 2;
        // Dictionaries.
        let name = format!("tenant-new-{round}");
        let (tenant, c) = cost(&durable, move |tx| tx.tenant(&name)).await;
        if last {
            exact("tenant.new", c, 2, steps::TENANT_NEW);
        }
        let (_, c) = cost(&durable, move |tx| tx.tenant("tenant-1")).await;
        if last {
            report("tenant.hit", c);
            assert_eq!(c.data_statements(), 0);
            assert!(c.vm_steps <= steps::NAME_HIT, "{c:?}");
        }
        let name = format!("principal-{round}");
        let n2 = name.clone();
        let (p, c) = cost(&durable, move |tx| tx.principal(fx.tenant, &name)).await;
        if last {
            exact("principal.new", c, 2, steps::PRINCIPAL_NEW);
        }
        durable
            .release(vec![Pin::Principal(p), Pin::Tenant(tenant)])
            .await
            .expect("release");
        let (_, c) = cost(&durable, move |tx| tx.principal(fx.tenant, &n2)).await;
        if last {
            exact("principal.miss_existing", c, 1, steps::PRINCIPAL_MISS);
        }
        let (conversation, c) = cost(&durable, move |tx| tx.new_conversation(fx.tenant)).await;
        if last {
            exact("conversation.new", c, 1, steps::CONVERSATION_NEW);
        }
        let (_, c) = cost(&durable, move |tx| tx.new_session(conversation)).await;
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
                "operation.accept_duplicate (0 writes)",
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
            tx.finish(handle, Outcome::Succeeded(Some(b"c-1,c-2")))
        })
        .await;
        if last {
            exact("operation.finish_with_payload", c, 2, steps::FINISH_PAYLOAD);
        }

        // External effects, close-out.
        let id = format!("op-effect-{round}").into_bytes();
        let mut handle = durable
            .write(move |tx| tx.accept(intent(fx, &id)).map(accepted))
            .await
            .expect("accept")
            .value;
        let key = format!("invite-{round}").into_bytes();
        let ((effect, handle), c) = cost(&durable, move |tx| {
            let effect = tx.begin_effect(
                &mut handle,
                EffectIntent {
                    provider: Provider::SipInitial,
                    idempotency_key: &key,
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
        let (_, c) = cost(&durable, move |tx| {
            tx.close_operation(op, OperationState::Committing, revision, Close::Unknown)
        })
        .await;
        if last {
            exact("operation.close_out", c, 1, steps::CLOSE);
        }

        // Journal facts at 1, 4 and 16 recipients.
        let audience = durable
            .write(move |tx| {
                let mut all = vec![fx.owner];
                for n in 0..15 {
                    all.push(tx.principal(fx.tenant, &format!("viewer-{n}"))?);
                }
                Ok(all)
            })
            .await
            .expect("audience")
            .value;
        for (n, ceiling) in [
            (1usize, steps::APPEND_1),
            (4, steps::APPEND_4),
            (16, steps::APPEND_16),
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
        let (call, c) = cost(&durable, move |tx| {
            tx.call_answered(CallAnswered {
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

        // Membership: unloaded (one revision read), then loaded (none).
        let (member_p, _) = cost(&durable, move |tx| {
            tx.principal(fx.tenant, &format!("member-{round}"))
        })
        .await;
        let w = move |base| MemberWrite {
            conversation,
            principal: member_p,
            base_revision: base,
        };
        let (rev, c) = cost(&durable, move |tx| tx.member_admit(w(0), Role::Member, 1)).await;
        if last {
            exact("member.admit_unloaded", c, 3, steps::MEMBER_UNLOADED);
        }
        let load = durable.load_conversation(conversation).await.expect("load");
        if last {
            report("conversation.load_snapshot", load.cost);
            assert_eq!(load.cost.data_statements(), 3);
            assert!(load.cost.vm_steps <= steps::LOAD, "{:?}", load.cost);
        }
        let (rev, c) = cost(&durable, move |tx| tx.member_role(w(rev), Role::Moderator)).await;
        if last {
            exact("member.role_loaded", c, 2, steps::MEMBER_ROLE);
        }
        let (rev, c) = cost(&durable, move |tx| tx.member_depart(w(rev))).await;
        if last {
            exact("member.depart_loaded", c, 2, steps::MEMBER_DEPART);
        }
        let (rev, c) = cost(&durable, move |tx| tx.member_admit(w(rev), Role::Member, 2)).await;
        if last {
            exact("member.admit_loaded", c, 2, steps::MEMBER_LOADED);
        }
        let expires = 4_000_000_000_000;
        let ((invite, rev), c) = cost(&durable, move |tx| {
            tx.invitation_issue(w(rev), Role::Observer, expires)
        })
        .await;
        if last {
            exact("invitation.issue_loaded", c, 2, steps::INVITATION_ISSUE);
        }
        let (_, c) = cost(&durable, move |tx| {
            tx.invitation_close(invite, w(rev), InvitationState::Accepted)
        })
        .await;
        if last {
            exact("invitation.close_loaded", c, 2, steps::INVITATION_CLOSE);
        }
        durable
            .release(vec![Pin::Conversation(conversation)])
            .await
            .expect("release");
    }
}

/// A purge batch is three statements when it removes rows (delete, outcome
/// delete, ledger upsert); retention jobs are listed in counters.rs.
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
    let report = durable.purge_operations(i64::MAX, 32).await.expect("purge");
    assert_eq!(report.removed, 64);
    assert_eq!(report.batches, 2);
    assert_eq!(durable.counters().live_operations, 0);
    assert_eq!(count(&path, "durable_operations"), 0);
    // Per batch that removes rows: DELETE, outcome DELETE, ledger upsert.
    report_line("purge.2_batches", report.cost);
    assert_eq!(report.cost.data_statements(), 2 * 3);
}

fn report_line(name: &str, cost: Cost) {
    report(name, cost);
}

/// Retention: start (ledger), sweep batches (principal read, DELETE,
/// ledger), the closing sweep (read, ledger), event batches (total read,
/// DELETE, ledger).
#[tokio::test]
async fn retention_job_budget() {
    let durable = open(&db("budget-retention"));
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
    let report = durable.retain_journal(8, 4).await.expect("retain");
    report_line("retention.8_events_batch_4", report.cost);
    // 1 principal: start 1 + sweep 3 + closing sweep 2 + 2 event batches * 3
    // + the job that finds the target reached 0.
    assert_eq!(report.jobs, 1 + 2 + 3);
    assert_eq!(report.cost.data_statements(), 1 + 3 + 2 + 2 * 3);
    assert_eq!(report.deliveries_removed, 8);
    assert_eq!(report.events_removed, 8);
}

/// The counter is real: sixteen deliveries cost more steps than one, in the
/// same two statements; with metering off nothing is counted.
#[tokio::test]
async fn the_meter_counts_sqlite_work_not_calls() {
    let durable = open(&db("budget-meter"));
    let fx = fixture(&durable).await;
    let audience = durable
        .write(move |tx| {
            let mut all = vec![fx.owner];
            for n in 0..15 {
                all.push(tx.principal(fx.tenant, &format!("viewer-{n}"))?);
            }
            Ok(all)
        })
        .await
        .expect("audience")
        .value;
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
    let plain = Durable::open(&db("budget-off"), Config::default()).expect("open");
    let off = plain
        .write(|tx| tx.tenant("t").map(|_| ()))
        .await
        .expect("off")
        .cost;
    assert_eq!(off, Cost::default());
}
