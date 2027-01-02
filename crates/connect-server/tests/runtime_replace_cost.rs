#![recursion_limit = "256"]
//! Run as a separate test binary. The probes are process-wide so background
//! work on the same installation is included, even on another thread.
//! The HTTP controller submits the move and reads its status. The target
//! is a signed native client. In-process wakes schedule public reads only.
#![allow(clippy::unwrap_used)]
#[path = "behaviour/peer_operations.rs"]
mod peer_operations;
#[path = "behaviour/replace_harness.rs"]
mod replace_harness;
use connect_store::native_handoff_pilot_for_test::{
    snapshot, statement_probe, PilotRun, SqlCounts,
};
use connect_store::{StoreChange, StoreChangeSignal};
use replace_harness::*;
use std::{sync::Arc, time::Duration};
use tokio::sync::mpsc;

// Only one server may contribute to the process-wide probes at a time.
static LIVE_CASE: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

// Register before HTTP admission so an early publication cannot be lost.
// Retain one wake per phase and never wait or enter Store in this callback.
// A mismatched record fails the sample before the signed client can act.
struct MoveWakes {
    owner: String,
    operation: String,
    prepared: mpsc::Sender<String>,
    settled: mpsc::Sender<String>,
}

impl StoreChangeSignal for MoveWakes {
    fn changed(&self, change: &StoreChange) {
        let StoreChange::Operation(op) = change else {
            return;
        };
        if op.owner_id != self.owner || op.operation_id != self.operation {
            return;
        }
        let wake = match op.state.as_str() {
            "preparing" if op.progress => &self.prepared,
            "completed" | "failed" | "cancelled" | "unknown" | "expired" | "rejected" => {
                &self.settled
            }
            _ => return,
        };
        // A full channel already holds this phase's hint.
        let _ = wake.try_send(op.record_id.clone());
    }
}

async fn wait_for_move(mut wake: mpsc::Receiver<String>, record: &str, limit: Duration) {
    let observed = tokio::time::timeout(limit, wake.recv())
        .await
        .expect("replacement progress deadline")
        .expect("replacement wake channel closed");
    assert_eq!(observed, record);
}

// SQLite reports every executed VM instruction, including trigger programs,
// through its period-one progress hook. Complex statement preparation can
// report extra ticks. Compare the same instrumented phases across builds.
struct Sample {
    phase: &'static str,
    appends: u64,
    store: SqlCounts,
    store_triggers: u64,
    durable: statement_probe::Counts,
    store_vm_progress: u64,
    durable_vm_progress: u64,
    elapsed_us: u128,
}

struct Interval<'a> {
    pilot: &'a PilotRun,
    probe: &'a statement_probe::Probe,
    durable_base: u64,
    durable: statement_probe::Counts,
    samples: Vec<Sample>,
    append_samples: Vec<statement_probe::AppendSample>,
}

impl Interval<'_> {
    fn checkpoint(&mut self, phase: &'static str) {
        let elapsed_us = self.pilot.start_instant().elapsed().as_micros();
        let delta = self.probe.take();
        self.append_samples.extend(self.probe.take_samples());
        self.durable.statements += delta.statements;
        self.durable.bodies += delta.bodies;
        self.durable.triggers += delta.triggers;
        self.durable.commits += delta.commits;
        self.durable.controls += delta.controls;
        self.durable.top_level_reads += delta.top_level_reads;
        self.durable.top_level_writes += delta.top_level_writes;
        self.durable.reads += delta.reads;
        self.durable.writes += delta.writes;
        self.durable.journal_writes += delta.journal_writes;
        let (store_vm_progress, store_triggers) = self.pilot.vm_progress_and_triggers();
        self.samples.push(Sample {
            phase,
            appends: self.append_samples.len() as u64,
            store: snapshot(),
            store_triggers,
            durable: self.durable,
            store_vm_progress,
            durable_vm_progress: self.probe.vm_progress() - self.durable_base,
            elapsed_us,
        });
    }

    // Keep formatting, shape aggregation and console I/O outside the interval.
    fn report(&self) {
        for sample in &self.samples {
            eprintln!(
                "replace phase={} cumulative appends={} Store={:?} durable={:?} store_triggers={} store_vm_progress={} durable_vm_progress={} elapsed_us={}",
                sample.phase,
                sample.appends,
                sample.store,
                sample.durable,
                sample.store_triggers,
                sample.store_vm_progress,
                sample.durable_vm_progress,
                sample.elapsed_us,
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn signed_device_move_counts_store_and_durable_statements_through_terminal_reply() {
    let _exclusive = LIVE_CASE.lock().await;
    let pilot = PilotRun::start_with_progress();
    let probe = statement_probe::Probe::start();
    let host = Host::start("EdDSA").await;
    let mut call = establish_call(&host).await;
    assert!(hears(&mut call.remote, &mut call.old).await);
    let (reader, _) = host.device(&host.owner.identity_id, "cost-reader", &[]);
    let (device, endpoint) = host.device(
        &host.owner.identity_id,
        "cost-target",
        &["stream.subscribe"],
    );
    let db = rusqlite::Connection::open_with_flags(
        &host.config.database,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    let revision = topology_revision(&reader, &call.cid).await;
    let command = replace_command("replace-cost", &call.cid, revision, &endpoint);
    let mut controller = Controller::open(&host, &["connection.replace", "operation.cancel"]).await;
    let mut target = Target::open(&device).await;
    host.server()
        .store
        .check_native_handoff_pilot_sql_tracing_for_test()
        .unwrap();
    let calibration = pilot.report();
    assert!(
        calibration.calibrated && calibration.traced_writers > 0 && calibration.traced_readers > 0
    );
    assert_eq!(
        calibration.connection_read_canaries,
        calibration.traced_writers + calibration.traced_readers
    );
    assert!(
        probe.take().statements > 0,
        "worker was not traced at startup"
    );
    let (store_ticks, triggers) = pilot.vm_progress_and_triggers();
    assert!(store_ticks > 0 && triggers > 0);
    assert_eq!(calibration.calibration_writer_sql.nested, 2);
    let durable_base = probe.vm_progress();
    assert!(durable_base > 0, "durable progress hook missing at startup");
    let mut window = Interval {
        pilot: &pilot,
        probe: &probe,
        durable_base,
        durable: Default::default(),
        samples: Vec::with_capacity(8),
        append_samples: Vec::with_capacity(16),
    };
    let (prepared, preparation) = mpsc::channel(1);
    let (settled, settlement) = mpsc::channel(1);
    let wakes: Arc<dyn StoreChangeSignal> = Arc::new(MoveWakes {
        owner: host.owner.identity_id.clone(),
        operation: command.operation_id.clone(),
        prepared,
        settled,
    });
    host.server().store.register_store_changes(&wakes).unwrap();
    // Outside the measured command. This separate reader has no write access.
    let floor: i64 = db
        .query_row(
            "SELECT coalesce(max(seq), 0) FROM durable_journal_facts",
            [],
            |r| r.get(0),
        )
        .unwrap();
    let ((shapes, appends, verified), done, during) = audio::while_moving(
        &mut call.remote,
        &mut call.old,
        &mut target,
        async |target, span| {
            // Exclude the initial marked waveform from the original cost
            // interval, while continuously receiving it across the cut.
            let _ = probe.take();
            let _ = probe.take_appends();
            probe.take_samples();
            window.durable_base = probe.vm_progress();
            pilot.reset_after_calibration();
            let root = controller.http.transition(command.clone()).await.unwrap();
            window.checkpoint("submit");
            let record = root
                .record_id
                .as_ref()
                .expect("missing move record")
                .as_str();
            wait_for_move(preparation, record, Duration::from_secs(10)).await;
            let prepared = controller.prepared_status(&command).await;
            assert_eq!(root.record_id, prepared.record_id);
            window.checkpoint("preparing");
            // One allocation against a confirmed prepared operation. No
            // status loop or retry of a rejected target enters this sample.
            target.allocate(&command, &prepared).await.unwrap();
            window.checkpoint("allocated");
            target.begin_media(&command, &prepared).await;
            window.checkpoint("media");
            span.decode_private_audio(target).await;
            let observed = controller.status(&command).await.unwrap();
            assert_eq!(state_of(&observed), "preparing");
            window.checkpoint("decoded");
            span.confirm_ready(target).await;
            window.checkpoint("ready");
            wait_for_move(settlement, record, Duration::from_secs(20)).await;
            let done = controller.status(&command).await.unwrap();
            assert_eq!(done.record_id, root.record_id);
            let terminal = span.terminal();
            window.checkpoint("result");
            // Keep the original 200 ms post-reply budget interval. The live
            // audio proof continues independently for a full 1.2 second tail.
            tokio::time::sleep_until(terminal + std::time::Duration::from_millis(200)).await;
            window.checkpoint("tail");
            let appends = probe.take_appends();
            let samples = &window.append_samples;
            let shapes = pilot.report().all_shapes;
            // Match committed facts to this 200 ms trace. The independent
            // audio tail can outlive a late drain by another second.
            let snapshot = db.unchecked_transaction().unwrap();
            let evidence = reserved_move(&snapshot, floor, &command.operation_id);
            let committed: u64 = snapshot
                .query_row(
                    "SELECT (SELECT count(*) FROM durable_journal_facts WHERE seq>?1)
                          + (SELECT count(*) FROM durable_journal_deliveries WHERE seq>?1)",
                    [floor],
                    |r| r.get(0),
                )
                .unwrap();
            snapshot.commit().unwrap();
            assert_eq!(
                samples.iter().map(|s| s.changed_rows.unwrap()).sum::<u64>(),
                committed,
                "append row counts disagree with the committed facts and deliveries"
            );
            println!("journal append details {samples:?}");
            assert_eq!(
                samples.len() as u64,
                appends.observed + appends.without_writes
            );
            assert!(samples.iter().all(|s| s.sql.writes <= 2
                && s.changed_rows.is_some()
                && s.sql.triggers == 0
                && s.sql.bodies == 0));
            assert_eq!(
                samples.iter().map(|s| s.sql.writes).sum::<u64>(),
                appends.writes
            );
            ((shapes, appends, evidence), done)
        },
    )
    .await;
    drop(wakes);
    window.report();
    let tail = window.samples.last().unwrap();
    let reply = window.samples.iter().find(|s| s.phase == "result").unwrap();
    let total = tail.store.statements - tail.store_triggers + tail.durable.executed();
    let vm_progress = tail.store_vm_progress + tail.durable_vm_progress;
    let other_writes = tail.durable.writes - tail.durable.journal_writes;
    eprintln!(
        "replace controller=http target=signed-native appends={appends:?} durable_outside_append_writes={other_writes} store_unclassified_ctes={} executed={total} heard={} max_gap={:?} vm_progress={vm_progress} reply_us={} elapsed_us={} Store shapes={:?}",
        tail.store.with_cte, during.heard, during.max_gap, reply.elapsed_us, tail.elapsed_us, shapes
    );
    assert_eq!(
        tail.durable.executed(),
        tail.durable.controls + tail.durable.reads + tail.durable.writes
    );
    for (statement, _) in &shapes {
        assert!(
            !statement.contains("issued_native_handoffs")
                && !statement.contains("parent_life.generation"),
            "ordinary mounted move consulted historical handoff ancestry: {statement}"
        );
    }
    // JRN-022 limits each append, including an independent retirement.
    assert!(appends.observed > 0 && appends.max_writes <= 2);
    assert_eq!(appends.over_limit, 0);
    assert_eq!(
        appends.without_writes, 0,
        "unmeasured or refused journal append"
    );
    assert_eq!(appends.writes, tail.durable.journal_writes);
    drop(db);
    assert_eq!(state_of(&done), "completed");
    assert!(during.heard >= 10 && during.max_gap <= MAX_PRE_CUT_GAP);
    let current = target.connection_id();
    let mut moved = target.party();
    assert!(hears(&mut call.remote, &mut moved).await);
    assert!(hears(&mut moved, &mut call.remote).await);
    assert_eq!(
        connection_state(&reader, &call.cid, &current).await,
        Some(("ready".into(), 2))
    );
    let _ = moved.client.shutdown().await;
    let _ = call.old.client.shutdown().await;
    let _ = call.remote.client.shutdown().await;
    host.finish().await;
    // Store writes, including any trigger programs behind a CTE, disqualify
    // the sample even when the total still fits the statement budget.
    assert_eq!(
        tail.store.dml, 0,
        "a legacy Store write invalidates the count"
    );
    assert_eq!(
        tail.store.select, 0,
        "live replacement read Store rows: {shapes:?}"
    );
    assert_eq!(tail.durable.reads, 0, "live replacement reread the ledger");
    // Only these read-only version probes are expected. Compare the
    // complete shape, so assignments or arguments never count as reads.
    let version_reads: u64 = shapes
        .iter()
        .filter(|(sql, _)| {
            matches!(
                sql.as_str(),
                "PRAGMA data_version" | "PRAGMA schema_version"
            )
        })
        .map(|(_, count)| *count)
        .sum();
    assert_eq!(version_reads, tail.store.pragma, "unexpected Store PRAGMA");
    assert_eq!(tail.store.other, 0, "unclassified Store SQL");
    assert_eq!(tail.store.with_cte, 0, "unclassified Store CTE");
    assert_eq!(tail.store.nested, 0, "unexpected Store trigger work");
    assert_eq!(tail.store_triggers, 0);
    assert!(tail.store.statements == 0 || tail.store_vm_progress > 0);
    assert!(tail.durable_vm_progress > 0);
    assert!(reply.elapsed_us > 0 && tail.elapsed_us > reply.elapsed_us);
    assert!(
        window.durable.commits >= 3,
        "missing accept, begin or finish trace"
    );
    assert!(
        total < 100,
        "expected fewer than 100 statements, observed {total}"
    );
    // Keep the whole-command cutover visible even when every reported
    // append individually fits the two-write ceiling.
    assert_eq!(
        appends.noncanonical, 0,
        "wrong journal destination or INSERT order"
    );
    assert_eq!(appends.fact_inserts, appends.observed);
    assert_eq!(
        appends.fact_inserts + appends.delivery_inserts,
        appends.writes
    );
    assert_eq!(other_writes, 0, "durable writes outside the journal");
    let (setup_facts, retirement) = verified.expect("missing or unrelated reserved move evidence");
    // JRN-022 excludes the separately witnessed target setup in JRN-025.
    // Count private setup batches separately. A settlement and the next
    // issue may share a commit only where the contract permits it.
    let before = |phase| {
        window
            .samples
            .iter()
            .find(|s| s.phase == phase)
            .unwrap()
            .durable
    };
    let prepared = before("preparing");
    let allocated = before("allocated");
    let media = before("media");
    let decoded = before("decoded");
    assert!(
        prepared.journal_writes >= 2,
        "missing durable preparation ticket"
    );
    assert!(
        allocated.commits > prepared.commits && allocated.journal_writes > prepared.journal_writes
    );
    assert!(media.commits > allocated.commits && media.journal_writes > allocated.journal_writes);
    assert!(
        setup_facts >= 6,
        "missing prepare, allocation or start attempt and settlement"
    );
    // Count calls at the append boundary. A private checkpoint may carry
    // several facts. It cannot hide an addressed delivery or an empty call.
    let decoded_appends = window
        .samples
        .iter()
        .find(|s| s.phase == "decoded")
        .unwrap()
        .appends;
    assert_eq!(decoded.journal_writes, decoded_appends);
    assert_eq!(tail.appends, appends.observed);
    let setup_batches = decoded_appends.checked_sub(1).expect("missing admission");
    assert!(setup_batches <= setup_facts);
    assert_eq!(appends.observed, 3 + setup_batches + retirement);
    assert_eq!(appends.delivery_inserts, 1 + retirement);
    assert_eq!(appends.writes, 4 + setup_batches + 2 * retirement);
}

// Inspect the committed envelopes outside the measured command. JRN-027
// closes the old device lifetime. Its operation already has a definitive
// result, but the lifetime remains open from Ready to Final. The move and
// its own terminal receipt are separate. The production fold also verifies
// the sealed generation and the typed Ready and retirement projections.
fn reserved_move(db: &rusqlite::Connection, floor: i64, operation: &str) -> Option<(u64, u64)> {
    let (total, linked, setup, retirements): (u64, u64, u64, u64) = db.query_row(
        "WITH recent AS (
            SELECT f.*, EXISTS(SELECT 1 FROM durable_journal_deliveries d
                                WHERE d.seq=f.seq) AS addressed,
                   EXISTS(SELECT 1 FROM durable_journal_deliveries d
                          WHERE d.seq=f.seq AND d.recipient_k=f.actor_k
                            AND d.membership_epoch>0) AS to_owner
            FROM durable_journal_facts f WHERE f.seq>?1
         ), incumbents AS (
            SELECT old.*, ready.seq AS ready_seq,ready.revision AS ready_rev,
                   outcome.membership_epoch AS owner_epoch
            FROM durable_journal_facts old
            JOIN durable_journal_facts signal ON signal.original_seq=old.seq AND signal.seq>old.seq
            JOIN durable_journal_facts result ON result.original_seq=old.seq
                 AND result.attempt_seq=signal.seq AND result.seq>signal.seq
            JOIN durable_journal_facts ready ON ready.original_seq=old.seq AND ready.seq=result.seq+1
            JOIN durable_journal_deliveries outcome ON outcome.seq=result.seq
                 AND outcome.recipient_k=old.actor_k AND outcome.projection=1 AND outcome.membership_epoch>0
            JOIN durable_journal_deliveries live ON live.seq=ready.seq AND live.recipient_k=old.actor_k
                 AND live.projection=2 AND live.membership_epoch=outcome.membership_epoch
            WHERE old.mutation_id='replace-old-offer' AND length(old.digest)=32 AND old.subject_kind=13
              AND old.kind=2 AND old.original_seq=old.seq AND old.attempt_seq IS NULL
              AND signal.kind=4 AND signal.attempt_seq=signal.seq AND result.kind=5
              AND ready.kind=7 AND ready.attempt_seq IS NULL AND ready.seq<=?1
              AND ready.revision=result.revision
              AND NOT EXISTS (SELECT 1 FROM durable_journal_facts t
                              WHERE t.original_seq=old.seq AND t.terminal=1 AND t.seq<=?1)
              AND NOT EXISTS (SELECT 1 FROM durable_journal_facts t
                              WHERE t.original_seq=old.seq AND t.seq<=?1
                                AND (t.format_version<>1 OR
                                  (t.tenant_k,t.actor_k,t.conversation_k,t.session_k,t.subject_kind,t.subject_k)
                                   IS NOT (old.tenant_k,old.actor_k,old.conversation_k,old.session_k,13,old.subject_k)))
         ), moves AS (
            SELECT a.tenant_k,a.actor_k,a.conversation_k,a.session_k,a.subject_k,s.seq,a.seq AS root,i.seq AS cut,
                   old.seq AS offer,old.subject_k AS device,old.ready_seq,old.ready_rev
            FROM recent a
            JOIN recent i ON i.original_seq=a.seq AND i.seq>a.seq
            JOIN recent s ON s.original_seq=a.seq AND s.attempt_seq=i.seq AND s.seq>i.seq
            JOIN incumbents old ON (old.tenant_k,old.actor_k,old.conversation_k,old.session_k)
                                  = (a.tenant_k,a.actor_k,a.conversation_k,a.session_k)
            WHERE a.mutation_id=?2 AND length(a.digest)=32 AND a.subject_kind=12
              AND a.subject_k<>old.subject_k
              AND a.format_version=1 AND i.format_version=1 AND s.format_version=1
              AND i.mutation_id IS NULL AND i.digest IS NULL
              AND s.mutation_id IS NULL AND s.digest IS NULL
              AND a.kind=2 AND a.original_seq=a.seq
              AND a.terminal=0 AND a.addressed=0 AND a.attempt_seq IS NULL
              AND i.kind=4 AND i.attempt_seq=i.seq AND i.terminal=0 AND i.addressed=0
              AND s.kind=5 AND s.terminal=1 AND s.to_owner=1
              AND EXISTS (SELECT 1 FROM durable_journal_deliveries d
                          WHERE d.seq=s.seq AND d.recipient_k=s.actor_k AND d.projection=1
                            AND d.membership_epoch=old.owner_epoch)
              AND NOT EXISTS (SELECT 1 FROM durable_journal_deliveries d
                              WHERE d.seq=s.seq AND (d.recipient_k<>s.actor_k OR d.projection<>1
                                OR d.membership_epoch<>old.owner_epoch))
              AND (a.tenant_k,a.actor_k,a.conversation_k,a.session_k,a.subject_kind,a.subject_k)
                = (i.tenant_k,i.actor_k,i.conversation_k,i.session_k,i.subject_kind,i.subject_k)
              AND (a.tenant_k,a.actor_k,a.conversation_k,a.session_k,a.subject_kind,a.subject_k)
                = (s.tenant_k,s.actor_k,s.conversation_k,s.session_k,s.subject_kind,s.subject_k)
         )
         SELECT (SELECT count(*) FROM recent), (SELECT count(*) FROM moves),
                (SELECT count(*) FROM recent x JOIN moves m ON x.original_seq=m.root
                  WHERE x.seq>m.root AND x.seq<m.cut AND x.terminal=0 AND x.addressed=0
                    AND x.subject_kind=12 AND x.subject_k=m.subject_k
                    AND x.format_version=1 AND x.mutation_id IS NULL AND x.digest IS NULL
                    AND (x.tenant_k,x.actor_k,x.conversation_k,x.session_k)
                      = (m.tenant_k,m.actor_k,m.conversation_k,m.session_k)
                    AND EXISTS (SELECT 1 FROM recent issue JOIN recent done
                        ON done.attempt_seq=issue.seq AND done.kind=5 AND done.seq=issue.seq+1
                        WHERE issue.kind=4 AND issue.attempt_seq=issue.seq
                          AND issue.original_seq=m.root AND done.original_seq=m.root
                          AND done.seq<m.cut AND x.seq IN (issue.seq,done.seq)
                          AND (issue.subject_kind,issue.subject_k)=(done.subject_kind,done.subject_k))),
                (SELECT count(*) FROM recent r
                 JOIN moves m ON r.seq>m.cut AND r.original_seq=m.offer
                  AND (r.tenant_k,r.actor_k,r.conversation_k,r.session_k,r.subject_kind,r.subject_k)
                    = (m.tenant_k,m.actor_k,m.conversation_k,m.session_k,13,m.device)
                 WHERE r.kind=3 AND r.terminal=1 AND r.to_owner=1 AND r.revision=m.ready_rev
                   AND r.attempt_seq IS NULL AND r.format_version=1
                   AND r.mutation_id IS NULL AND r.digest IS NULL
                   AND NOT EXISTS (SELECT recipient_k,membership_epoch,projection
                                   FROM durable_journal_deliveries WHERE seq=m.ready_seq
                                   EXCEPT SELECT recipient_k,membership_epoch,projection
                                   FROM durable_journal_deliveries WHERE seq=r.seq)
                   AND NOT EXISTS (SELECT recipient_k,membership_epoch,projection
                                   FROM durable_journal_deliveries WHERE seq=r.seq
                                   EXCEPT SELECT recipient_k,membership_epoch,projection
                                   FROM durable_journal_deliveries WHERE seq=m.ready_seq))",
        rusqlite::params![floor, operation],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
    ).unwrap();
    (linked == 1 && retirements <= 1 && total == 3 + setup + retirements)
        .then_some((setup, retirements))
}

#[test]
fn reserved_move_rejects_an_unrelated_or_unaddressed_checkpoint() {
    let db = rusqlite::Connection::open_in_memory().unwrap();
    db.execute_batch(include_str!(
        "../../connect-durable/migrations/013_session_journal.sql"
    ))
    .unwrap();
    db.execute_batch(
        "INSERT INTO durable_journal_facts VALUES
         (1,1,2,3,13,5,1,2,1,1,9,'replace-old-offer',zeroblob(32),1,NULL,0,x'01'),
         (2,1,2,3,13,5,2,4,1,2,9,NULL,NULL,1,2,0,x'01'),
         (3,1,2,3,13,5,3,5,1,3,9,NULL,NULL,1,2,0,x'01'),
         (4,1,2,3,13,5,3,7,1,4,9,NULL,NULL,1,NULL,0,x'01'),
         (5,1,2,3,12,6,1,2,1,5,9,'move',zeroblob(32),5,NULL,0,x'01'),
         (6,1,2,3,12,6,2,4,1,6,9,NULL,NULL,5,6,0,x'01'),
         (7,1,2,3,12,6,3,5,1,7,9,NULL,NULL,5,6,1,x'01');
         INSERT INTO durable_journal_deliveries VALUES (1,9,1,1),(3,9,1,1),(4,9,1,2),(4,10,2,2);",
    )
    .unwrap();
    let verify = || reserved_move(&db, 4, "move");
    assert_eq!(verify(), None);
    db.execute_batch("INSERT INTO durable_journal_deliveries VALUES (7,9,1,1);")
        .unwrap();
    assert_eq!(verify(), Some((0, 0)));
    assert_eq!(reserved_move(&db, 4, "different"), None);
    db.execute_batch(
        "INSERT INTO durable_journal_facts VALUES
        (8,1,2,3,13,5,3,3,1,8,9,NULL,NULL,1,NULL,1,x'01');",
    )
    .unwrap();
    assert_eq!(verify(), None);
    db.execute_batch("INSERT INTO durable_journal_deliveries VALUES (8,9,1,2);")
        .unwrap();
    assert_eq!(verify(), None, "missing the second frozen recipient");
    db.execute_batch("INSERT INTO durable_journal_deliveries VALUES (8,10,2,2);")
        .unwrap();
    assert_eq!(verify(), Some((0, 1)));
    for damage in [
        "UPDATE durable_journal_deliveries SET recipient_k=999 WHERE seq=7",
        "UPDATE durable_journal_deliveries SET membership_epoch=2 WHERE seq=7",
        "UPDATE durable_journal_deliveries SET projection=2 WHERE seq=7",
        "INSERT INTO durable_journal_deliveries VALUES (7,10,2,1)",
        "UPDATE durable_journal_facts SET tenant_k=99 WHERE seq>4",
        "UPDATE durable_journal_facts SET actor_k=12 WHERE seq=8",
        "UPDATE durable_journal_facts SET subject_k=999 WHERE seq=8",
        "UPDATE durable_journal_facts SET subject_k=999 WHERE seq=4",
        "UPDATE durable_journal_facts SET kind=7,terminal=0 WHERE seq=8",
        "UPDATE durable_journal_facts SET kind=1,original_seq=8,mutation_id='drain',digest=zeroblob(32) WHERE seq=8",
        "UPDATE durable_journal_facts SET terminal=0 WHERE seq=8; UPDATE durable_journal_facts SET terminal=1 WHERE seq=3",
        "UPDATE durable_journal_deliveries SET membership_epoch=3 WHERE seq=8 AND recipient_k=10",
        "UPDATE durable_journal_deliveries SET projection=1 WHERE seq=8",
        "DELETE FROM durable_journal_facts WHERE seq=4",
    ] {
        db.execute_batch("SAVEPOINT damage").unwrap();
        db.execute_batch(damage).unwrap();
        assert_eq!(verify(),None,"{damage}");
        db.execute_batch("ROLLBACK TO damage; RELEASE damage").unwrap();
    }
    assert_eq!(verify(), Some((0, 1)));
}

// Decode a real private stream, but withhold its duplex acknowledgement until
// the original has durably stopped. Late readiness can never cut a new path.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn signed_device_move_late_readiness_after_cancel_retains_the_incumbent_duplex_route() {
    let _exclusive = LIVE_CASE.lock().await;
    let host = Host::start("EdDSA").await;
    let mut call = establish_call(&host).await;
    let cid = call.cid.clone();
    let (reader, _) = host.device(&host.owner.identity_id, "cancel-reader", &[]);
    let (device, endpoint) = host.device(
        &host.owner.identity_id,
        "cancel-target",
        &["stream.subscribe"],
    );
    let revision = topology_revision(&reader, &cid).await;
    let command = replace_command("move-before-duplex", &cid, revision, &endpoint);
    let mut controller = Controller::open(&host, &["connection.replace", "operation.cancel"]).await;
    let mut target = Target::open(&device).await;
    let (prepared, preparation) = mpsc::channel(1);
    let (settled, settlement) = mpsc::channel(1);
    let wakes: Arc<dyn StoreChangeSignal> = Arc::new(MoveWakes {
        owner: host.owner.identity_id.clone(),
        operation: command.operation_id.clone(),
        prepared,
        settled,
    });
    host.server().store.register_store_changes(&wakes).unwrap();
    let (_, during) = while_talking(&mut call.remote, &mut call.old, async {
        let root = controller.http.transition(command.clone()).await.unwrap();
        let record = root.record_id.as_ref().unwrap().as_str();
        wait_for_move(preparation, record, Duration::from_secs(10)).await;
        let prepared = controller.prepared_status(&command).await;
        assert_eq!(prepared.record_id, root.record_id);
        target.allocate(&command, &prepared).await.unwrap();
        target.begin_media(&command, &prepared).await;
        target.decode_private_audio().await;
        let observed = controller.status(&command).await.unwrap();
        assert_eq!(observed.record_id, root.record_id);
        assert_eq!(state_of(&observed), "preparing");
        let reply = controller
            .http
            .request_value(
                "operation.cancel",
                serde_json::json!({"operation_id":command.operation_id}),
                connect_client::canonical::CommandScope {
                    operation_id: Some("cancel-before-duplex".into()),
                    ..source_scope(&cid)
                },
            )
            .await
            .unwrap();
        reply.ack().unwrap();
        let decision = reply
            .frames
            .iter()
            .find(|f| f.kind() == "operation.updated")
            .expect("missing cancellation decision");
        let payload = &decision.original()["payload"];
        assert_eq!(payload["operation_id"], "cancel-before-duplex");
        let result = &payload["result"];
        assert_eq!(result["target_operation_id"], command.operation_id);
        assert_eq!(result["disposition"], "cancel_requested");
        assert_eq!(result["state_at_decision"], "preparing");
        wait_for_move(settlement, record, Duration::from_secs(20)).await;
        let done = controller.status(&command).await.unwrap();
        assert_eq!(done.record_id, root.record_id);
        assert_eq!(state_of(&done), "cancelled");
        assert!(done.result.is_none());
        // The target may receive the sealed cancellation or be rejected.
        // The controller must still read exactly the same terminal record.
        if let Ok(late) = target.confirm_ready().await {
            assert_eq!(late.record_id, done.record_id);
            assert_eq!(state_of(&late), "cancelled");
        }
        let after = controller.status(&command).await.unwrap();
        assert_eq!(after.record_id, done.record_id);
        assert_eq!(after.revision, done.revision);
        assert_eq!(state_of(&after), "cancelled");
        assert!(after.result.is_none());
    })
    .await;
    drop(wakes);
    assert!(during.heard >= 10 && during.max_gap <= MAX_PRE_CUT_GAP);
    assert_eq!(topology_revision(&reader, &cid).await, revision);
    for incumbent in [OLD, REMOTE] {
        assert_eq!(
            connection_state(&reader, &cid, incumbent).await,
            Some(("ready".into(), 1))
        );
    }
    drain(&mut call.old).await;
    assert!(hears(&mut call.remote, &mut call.old).await);
    drain(&mut call.remote).await;
    assert!(hears(&mut call.old, &mut call.remote).await);
    let db = rusqlite::Connection::open_with_flags(
        &host.config.database,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    let (ready, retired): (u64, u64) = db
        .query_row(
            "SELECT count(*) FILTER (WHERE f.kind=7),count(*) FILTER (WHERE f.terminal=1)
             FROM durable_journal_facts old JOIN durable_journal_facts f ON f.original_seq=old.seq
             WHERE old.subject_kind=13 AND old.mutation_id='replace-old-offer'",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!((ready, retired), (1, 0), "incumbent lifetime changed");
    drop(db);
    let _ = target.client.shutdown().await;
    let _ = call.old.client.shutdown().await;
    let _ = call.remote.client.shutdown().await;
    host.finish().await;
}

/// Once the cut is issued, the end of the old device and the result of the move
/// are two saves without an order between them. Either order is judged as
/// strictly as the other, and an end before the cut is no such drain.
#[test]
fn the_old_device_may_end_before_the_result_of_the_move_but_not_before_its_cut() {
    let journal = |cut: i64, retired: i64, result: i64| {
        let db = rusqlite::Connection::open_in_memory().unwrap();
        db.execute_batch(include_str!(
            "../../connect-durable/migrations/013_session_journal.sql"
        ))
        .unwrap();
        db.execute_batch(&format!(
            "INSERT INTO durable_journal_facts VALUES
             (1,1,2,3,13,5,1,2,1,1,9,'replace-old-offer',zeroblob(32),1,NULL,0,x'01'),
             (2,1,2,3,13,5,2,4,1,2,9,NULL,NULL,1,2,0,x'01'),
             (3,1,2,3,13,5,3,5,1,3,9,NULL,NULL,1,2,0,x'01'),
             (4,1,2,3,13,5,3,7,1,4,9,NULL,NULL,1,NULL,0,x'01'),
             (5,1,2,3,12,6,1,2,1,5,9,'move',zeroblob(32),5,NULL,0,x'01'),
             ({cut},1,2,3,12,6,2,4,1,6,9,NULL,NULL,5,{cut},0,x'01'),
             ({result},1,2,3,12,6,3,5,1,7,9,NULL,NULL,5,{cut},1,x'01'),
             ({retired},1,2,3,13,5,3,3,1,8,9,NULL,NULL,1,NULL,1,x'01');
             INSERT INTO durable_journal_deliveries VALUES (1,9,1,1),(3,9,1,1),(4,9,1,2),
             (4,10,2,2),({result},9,1,1),({retired},9,1,2),({retired},10,2,2);"
        ))
        .unwrap();
        db
    };
    for (retired, result) in [(7, 8), (8, 7)] {
        let db = journal(6, retired, result);
        let verify = || reserved_move(&db, 4, "move");
        assert_eq!(verify(), Some((0, 1)), "{retired} {result}");
        assert_eq!(reserved_move(&db, 4, "different"), None);
        for damage in [
            "DELETE FROM durable_journal_deliveries WHERE seq=RESULT",
            "DELETE FROM durable_journal_deliveries WHERE seq=RETIRED",
            "DELETE FROM durable_journal_deliveries WHERE seq=RETIRED AND recipient_k=10",
            "UPDATE durable_journal_deliveries SET recipient_k=999 WHERE seq=RESULT",
            "UPDATE durable_journal_deliveries SET membership_epoch=2 WHERE seq=RESULT",
            "UPDATE durable_journal_deliveries SET projection=2 WHERE seq=RESULT",
            "INSERT INTO durable_journal_deliveries VALUES (RESULT,10,2,1)",
            "UPDATE durable_journal_facts SET tenant_k=99 WHERE seq>4",
            "UPDATE durable_journal_facts SET actor_k=12 WHERE seq=RETIRED",
            "UPDATE durable_journal_facts SET subject_k=999 WHERE seq=RETIRED",
            "UPDATE durable_journal_facts SET subject_k=999 WHERE seq=4",
            "UPDATE durable_journal_facts SET kind=7,terminal=0 WHERE seq=RETIRED",
            "UPDATE durable_journal_facts SET kind=1,original_seq=RETIRED,mutation_id='drain',digest=zeroblob(32) WHERE seq=RETIRED",
            "UPDATE durable_journal_facts SET terminal=0 WHERE seq=RETIRED; UPDATE durable_journal_facts SET terminal=1 WHERE seq=3",
            "UPDATE durable_journal_deliveries SET membership_epoch=3 WHERE seq=RETIRED AND recipient_k=10",
            "UPDATE durable_journal_deliveries SET projection=1 WHERE seq=RETIRED",
            "DELETE FROM durable_journal_facts WHERE seq=4",
        ] {
            let damage = damage
                .replace("RESULT", &result.to_string())
                .replace("RETIRED", &retired.to_string());
            db.execute_batch("SAVEPOINT damage").unwrap();
            db.execute_batch(&damage).unwrap();
            assert_eq!(verify(), None, "{damage}");
            db.execute_batch("ROLLBACK TO damage; RELEASE damage").unwrap();
        }
        assert_eq!(verify(), Some((0, 1)), "{retired} {result}");
    }
    let too_early = journal(7, 6, 8);
    assert_eq!(reserved_move(&too_early, 4, "move"), None);
}
