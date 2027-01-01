//! Cost of one public request on one isolated installation: every journal
//! append, and every SQL statement outside the appends.
use super::*;
use connect_store::native_handoff_pilot_for_test::{
    snapshot, statement_probe, PilotRun, SqlCounts,
};
use std::{
    collections::{BTreeMap, BTreeSet},
    future::Future,
};

/// The probes are process-wide, so the tests of one program take turns.
static TURN: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// The reads of one stage. Each of its turns runs the statement `each` once.
pub(super) struct Lookups {
    pub(super) stage: &'static str,
    pub(super) each: &'static str,
    /// How many statements a turn runs, and what the stage reads besides.
    pub(super) reads: u64,
    pub(super) besides: u64,
    /// More turns than this are a finding.
    pub(super) turns: u64,
}

/// Refused for exactly this reason. A busy server or a broken request is none.
#[allow(dead_code)]
#[track_caller]
pub(super) fn because<T, E: std::fmt::Debug>(answer: Result<T, E>, reason: &str) {
    let Err(error) = answer else {
        panic!("accepted what must be refused");
    };
    let told = format!("{error:?}");
    assert!(told.contains(reason), "{told}");
}

pub(super) struct Meter {
    pilot: PilotRun,
    probe: statement_probe::Probe,
    shapes: BTreeMap<String, u64>,
    base: SqlCounts,
    work: (u64, u64),
    wrong: Vec<String>,
    /// Rows that the appends of the last step added.
    rows: u64,
    /// How often each stage of the last step read through the Store.
    read: BTreeMap<String, u64>,
    _turn: tokio::sync::MutexGuard<'static, ()>,
}

impl Meter {
    /// Before the installation opens, or its connections stay untraced.
    pub(super) async fn start() -> Self {
        let turn = TURN.lock().await;
        Self {
            pilot: PilotRun::start_with_progress(),
            probe: statement_probe::Probe::start(),
            shapes: BTreeMap::new(),
            base: SqlCounts::default(),
            work: (0, 0),
            wrong: Vec::new(),
            rows: 0,
            read: BTreeMap::new(),
            _turn: turn,
        }
    }

    /// Both probes must see work before a zero can mean anything.
    pub(super) fn calibrate(&mut self, store: &connect_store::Store) {
        store
            .check_native_handoff_pilot_sql_tracing_for_test()
            .unwrap();
        let seen = self.pilot.report();
        assert!(seen.calibrated && seen.traced_writers > 0 && seen.traced_readers > 0);
        assert_eq!(
            seen.connection_read_canaries,
            seen.traced_writers + seen.traced_readers
        );
        assert!(self.probe.take().statements > 0, "no durable worker traced");
        self.pilot.reset_after_calibration();
        self.clear();
    }

    /// Leave unmeasured setup out of the next step.
    pub(super) fn clear(&mut self) {
        let _ = self.probe.take();
        let _ = self.probe.take_appends();
        let _ = self.probe.take_samples();
        self.shapes = self.all_shapes();
        self.work = self.pilot.vm_progress_and_triggers();
        self.base = snapshot();
    }

    /// What the Store ran since `clear`, without BEGIN and COMMIT.
    fn store_shapes(&self) -> BTreeMap<String, u64> {
        let control = |s: &str| {
            ["BEGIN", "COMMIT", "ROLLBACK", "SAVEPOINT", "RELEASE"]
                .iter()
                .any(|word| s.starts_with(word))
        };
        self.all_shapes()
            .into_iter()
            .map(|(shape, n)| {
                let before = self.shapes.get(&shape).copied().unwrap_or(0);
                (shape, n - before)
            })
            .filter(|(shape, n)| *n > 0 && !control(shape))
            .collect()
    }

    /// Every statement since the calibration. The report's own `all_shapes`
    /// keeps only the 80 most frequent ones.
    fn all_shapes(&self) -> BTreeMap<String, u64> {
        let mut found = BTreeMap::new();
        for (_, shape, n) in self.pilot.report().step_shapes {
            *found.entry(shape).or_default() += n;
        }
        found
    }

    /// Reads by the stage of the product that made them, or by the source file
    /// that took the connection where no stage is named.
    fn stages(&self, earlier: &BTreeMap<String, u64>) -> BTreeMap<String, u64> {
        let mut found = BTreeMap::new();
        for (stage, shape, n) in self.pilot.report().step_shapes {
            if shape.starts_with("SELECT") || shape.starts_with("WITH") {
                let stage = stage.split(".rs:").next().unwrap();
                *found.entry(stage.to_owned()).or_default() += n;
            }
        }
        for (stage, n) in earlier {
            *found.get_mut(stage).unwrap() -= n;
        }
        found.retain(|_, n| *n > 0);
        found
    }

    /// A path that the product still writes in more appends, or with more reads,
    /// than `planned`. That is an open deviation and no plan: the line names
    /// both. It must not grow, and reads stay in the named stages.
    pub(super) async fn step_beyond_plan<T>(
        &mut self,
        case: &str,
        planned: &[u64],
        appends: &[u64],
        stages: &[Lookups],
        request: impl Future<Output = T>,
    ) -> T {
        let turns = |meter: &Self, stage: &Lookups| {
            let report = meter.pilot.report();
            let ran = report.step_shapes.iter().filter(|(name, shape, _)| {
                name.split(".rs:").next() == Some(stage.stage) && shape.starts_with(stage.each)
            });
            ran.map(|(_, _, n)| n).sum::<u64>()
        };
        let before: Vec<u64> = stages.iter().map(|stage| turns(self, stage)).collect();
        let value = self.measure(case, appends, None, false, request).await;
        let mut read = self.read.clone();
        let mut lines = Vec::new();
        for (stage, before) in stages.iter().zip(before) {
            let (turns, reads) = (turns(self, stage) - before, read.remove(stage.stage));
            let (reads, bound) = (reads.unwrap_or(0), turns * stage.reads + stage.besides);
            lines.push(
                json!({"stage": stage.stage, "turns": turns, "at_most": stage.turns,
                "reads": reads, "bound": bound}),
            );
            if turns > stage.turns || reads > bound {
                self.wrong.push(format!(
                    "{case}: {reads} reads in {turns} turns of {}",
                    stage.stage
                ));
            }
        }
        println!(
            "DEVIATION {}",
            json!({"case": case, "planned": planned, "lookups": lines})
        );
        for (stage, n) in read {
            self.wrong.push(format!("{case}: {n} reads in {stage}"));
        }
        value
    }

    pub(super) async fn step<T>(
        &mut self,
        case: &str,
        appends: &[u64],
        request: impl Future<Output = T>,
    ) -> T {
        self.step_reading(case, appends, 0, request).await
    }

    /// Opening an installation folds its journal, so reads and the setup of its
    /// connections are reported and not limited. The probes cannot tell setup
    /// from a write there. So compare what the database holds: only the journal
    /// may have grown, by exactly the rows of these appends.
    pub(super) async fn step_opening<T>(
        &mut self,
        case: &str,
        appends: &[u64],
        database: &Path,
        request: impl Future<Output = T>,
    ) -> T {
        let before = contents(database);
        let value = self.measure(case, appends, None, true, request).await;
        let after = contents(database);
        let mut rows = 0;
        for (table, now) in &after {
            let was = before.get(table).cloned().unwrap_or_default();
            if table.starts_with("durable_journal_") {
                rows += now.len() - was.len();
                if !now.is_superset(&was) {
                    self.wrong.push(format!("{case}: changed a row of {table}"));
                }
            } else if *now != was && table != "sqlite_sequence" {
                self.wrong.push(format!("{case}: wrote to {table}"));
            }
        }
        if rows as u64 != self.rows {
            self.wrong
                .push(format!("{case}: {rows} new rows, {} measured", self.rows));
        }
        value
    }

    /// Run one request and require exactly these appends, each given by its
    /// number of written rows. Only the journal is written. `reads` is how often
    /// it is read, which only the delivery of events may do.
    /// The line printed is the evidence: `case` names the transaction and its
    /// journal path. An append is made by the journal worker or, for a command
    /// of the Store, in the Store's own transaction.
    pub(super) async fn step_reading<T>(
        &mut self,
        case: &str,
        appends: &[u64],
        reads: u64,
        request: impl Future<Output = T>,
    ) -> T {
        self.measure(case, appends, Some(reads), false, request)
            .await
    }

    async fn measure<T>(
        &mut self,
        case: &str,
        appends: &[u64],
        reads: Option<u64>,
        opening: bool,
        request: impl Future<Output = T>,
    ) -> T {
        self.clear();
        let earlier = self.stages(&BTreeMap::new());
        let began = tokio::time::Instant::now();
        let value = request.await;
        let answered = began.elapsed();
        // An append that this request caused may follow its answer.
        tokio::time::sleep(Duration::from_millis(200)).await;
        let store = snapshot().since(self.base);
        let (steps, triggers) = self.pilot.vm_progress_and_triggers();
        let (steps, triggers) = (steps - self.work.0, triggers - self.work.1);
        let shapes = self.store_shapes();
        let stages = self.stages(&earlier);
        self.read = stages.clone();
        let durable = self.probe.take();
        let totals = self.probe.take_appends();
        let samples = self.probe.take_samples();
        let by_store = samples.iter().filter(|s| s.sql.writes == 0).count();
        let in_journal: u64 = shapes
            .iter()
            .filter(|(s, _)| {
                s.starts_with("INSERT INTO durable_journal_facts (")
                    || s.starts_with("INSERT INTO durable_journal_deliveries(")
            })
            .map(|(_, n)| n)
            .sum();
        // The Store runs its appends on its own connection, where a sample holds
        // the added rows but not the statements. An append is one row for the
        // fact and, in a second statement, one for each recipient. The sum is
        // compared with the statements that the Store's trace saw.
        let writes: Vec<u64> = samples
            .iter()
            .map(|s| match (s.sql.writes, s.changed_rows) {
                (0, Some(1)) => 1,
                (0, _) => 2,
                (worker, _) => worker,
            })
            .collect();
        let stored: u64 = samples
            .iter()
            .zip(&writes)
            .filter(|(s, _)| s.sql.writes == 0)
            .map(|(_, n)| n)
            .sum();
        // Whether another connection changed the database since the last look.
        let looks: u64 = ["PRAGMA data_version", "PRAGMA schema_version"]
            .iter()
            .filter_map(|look| shapes.get(*look))
            .sum();
        let changed: Vec<_> = samples.iter().map(|s| s.changed_rows).collect();
        self.rows = changed.iter().map(|n| n.unwrap_or(0)).sum();
        let line = json!({
            "case": case,
            "appends": writes,
            "vm_steps": samples.iter().map(|s| s.vm_steps).collect::<Vec<_>>(),
            "store_vm_steps": steps,
            "append_us": samples.iter().map(|s| s.elapsed.as_micros()).collect::<Vec<_>>(),
            "changed_rows": changed,
            "answered_us": answered.as_micros(),
            "reads": durable.reads + store.select + store.with_cte,
            "stages": stages,
            "store_reads": shapes.iter().filter(|(s, _)| !s.starts_with("INSERT")).collect::<Vec<_>>(),
            "writes": if !opening { durable.writes + store.dml } else { writes.iter().sum() },
            "journal_writes": durable.journal_writes + in_journal,
            "version_looks": looks,
            "other": store.pragma + store.other - looks,
            "triggers": durable.triggers + durable.bodies + triggers + store.nested,
            "transactions": durable.commits + store.transaction / 2,
            "by_store": by_store,
            "opening": opening,
        });
        println!("MEASURED {line}");
        let mut require = |ok: bool, what: &str| {
            if !ok {
                self.wrong
                    .push(format!("{case}: {what}\n  {line}\n  {shapes:#?}"));
            }
        };
        // The ends of several calls have no order among each other.
        let sorted = |mut all: Vec<u64>| {
            all.sort_unstable();
            all
        };
        let same = if case.contains('+') {
            sorted(writes.clone()) == sorted(appends.to_vec())
        } else {
            writes == appends
        };
        require(same, "other appends");
        require(
            stored == in_journal,
            "the Store wrote other rows than it told",
        );
        require(totals.noncanonical == 0, "wrong journal tables");
        let sum: u64 = writes.iter().sum();
        require(line["writes"] == sum, "wrote outside the appends");
        require(line["journal_writes"] == sum, "wrote outside the journal");
        if let Some(reads) = reads {
            require(line["reads"] == reads && looks == 0, "other reads");
        }
        if !opening {
            for none in ["other", "triggers"] {
                require(line[none] == 0, none);
            }
        }
        value
    }
}

/// Every table with its rows.
fn contents(database: &Path) -> BTreeMap<String, BTreeSet<String>> {
    let c = rusqlite::Connection::open(database).unwrap();
    let text = |sql: &str| -> Vec<Vec<rusqlite::types::Value>> {
        let mut found = c.prepare(sql).unwrap();
        let columns = found.column_count();
        let rows = found
            .query_map([], |r| (0..columns).map(|i| r.get(i)).collect())
            .unwrap();
        rows.map(Result::unwrap).collect()
    };
    text("SELECT name FROM sqlite_schema WHERE type='table'")
        .into_iter()
        .map(|name| {
            let rusqlite::types::Value::Text(name) = &name[0] else {
                unreachable!("a table without a name");
            };
            let rows = text(&format!("SELECT * FROM \"{name}\""));
            let rows = rows.iter().map(|row| format!("{row:?}")).collect();
            (name.clone(), rows)
        })
        .collect()
}

/// Every step is measured, then all that was wrong is told at once.
impl Drop for Meter {
    fn drop(&mut self) {
        if !self.wrong.is_empty() && !std::thread::panicking() {
            panic!("{}", self.wrong.join("\n"));
        }
    }
}
