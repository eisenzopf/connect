//! Brief admission for captured facts; no authority writer parked behind SQL.
use super::*;
use crate::installation_ownership::ConnectionGuard;

/// Fixed-size counters owned by one immutable physical capture. These contain
/// no credentials, packet data, Store reader or IO permission.
#[derive(Default)]
pub(super) struct AdmissionCounters {
    attempts: std::sync::atomic::AtomicU64,
    admitted: std::sync::atomic::AtomicU64,
    incomplete: std::sync::atomic::AtomicU64,
    elapsed_us: [std::sync::atomic::AtomicU64; 4],
    failed_stage: [std::sync::atomic::AtomicU64; 5],
    refusals: [std::sync::atomic::AtomicU64; 3],
    transaction_elapsed_us: [std::sync::atomic::AtomicU64; 3],
    transaction_outcomes: [std::sync::atomic::AtomicU64; 5],
}
fn add(counter: &std::sync::atomic::AtomicU64, value: u64) {
    use std::sync::atomic::Ordering::Relaxed;
    let _ = counter.fetch_update(Relaxed, Relaxed, |old| Some(old.saturating_add(value)));
}
impl AdmissionCounters {
    pub(super) fn snapshot(&self) -> serde_json::Value {
        use std::sync::atomic::Ordering::Relaxed;
        let times = self.elapsed_us.each_ref().map(|v| v.load(Relaxed));
        let failures = self.failed_stage.each_ref().map(|v| v.load(Relaxed));
        let refusals = self.refusals.each_ref().map(|v| v.load(Relaxed));
        let sql_times = self
            .transaction_elapsed_us
            .each_ref()
            .map(|v| v.load(Relaxed));
        let sql_outcomes = self
            .transaction_outcomes
            .each_ref()
            .map(|v| v.load(Relaxed));
        serde_json::json!({
            "attempts":self.attempts.load(Relaxed), "admitted":self.admitted.load(Relaxed),
            "incomplete":self.incomplete.load(Relaxed),
            "derive_before_us":times[0], "authority_wait_us":times[1],
            "sql_reacquire_us":times[2], "derive_after_us":times[3],
            "failed_derive_before":failures[0], "failed_authority_wait":failures[1],
            "failed_sql_reacquire":failures[2], "failed_derive_after":failures[3],
            "failed_scope_revalidation":failures[4],
            "authority_busy":refusals[0], "storage_unavailable":refusals[1],
            "permanent_refusal":refusals[2],
            "transaction": {
                "begin_us":sql_times[0], "body_us":sql_times[1], "commit_us":sql_times[2],
                "begin_failed":sql_outcomes[0], "body_aborted":sql_outcomes[1],
                "commit_failed":sql_outcomes[2], "committed":sql_outcomes[3],
                "unchanged":sql_outcomes[4]
            }
        })
    }
}

/// One admitted metadata transaction. The body includes validation, local
/// observations and serialization, not only SQLite execution. Failed begin or
/// commit includes the driver's cleanup; an aborted body includes rollback.
/// No SQL, logging, allocation or authority is introduced by this observer.
pub(super) struct TransactionTiming<'a> {
    counters: Option<&'a AdmissionCounters>,
    began: Option<std::time::Instant>,
    elapsed: [u64; 3],
    // 0/1/2 are the active begin/body/commit phases. 3/4 are terminal
    // committed/unchanged outcomes. Drop in an active phase means failure.
    stage: usize,
}
impl<'a> TransactionTiming<'a> {
    pub(super) fn new(counters: Option<&'a AdmissionCounters>) -> Self {
        Self {
            counters,
            began: counters.map(|_| std::time::Instant::now()),
            elapsed: [0; 3],
            stage: 0,
        }
    }
    fn advance(&mut self, stage: usize) {
        if let Some(began) = self.began.take() {
            let now = std::time::Instant::now();
            self.elapsed[self.stage] = now
                .duration_since(began)
                .as_micros()
                .try_into()
                .unwrap_or(u64::MAX);
            if stage < 3 {
                self.began = Some(now);
            }
        }
        self.stage = stage;
    }
    pub(super) fn body(&mut self) {
        self.advance(1);
    }
    pub(super) fn committing(&mut self) {
        self.advance(2);
    }
    pub(super) fn committed(&mut self) {
        self.advance(3);
    }
    pub(super) fn unchanged(&mut self) {
        self.advance(4);
    }
}
impl Drop for TransactionTiming<'_> {
    fn drop(&mut self) {
        let Some(counters) = self.counters else {
            return;
        };
        if let Some(began) = self.began.take() {
            self.elapsed[self.stage] = began.elapsed().as_micros().try_into().unwrap_or(u64::MAX);
        }
        for (counter, elapsed) in counters.transaction_elapsed_us.iter().zip(self.elapsed) {
            add(counter, elapsed);
        }
        add(&counters.transaction_outcomes[self.stage], 1);
    }
}
struct AdmissionTiming<'a> {
    counters: Option<&'a AdmissionCounters>,
    elapsed: [u64; 4],
    failed_stage: Option<usize>,
    refusal: usize,
    admitted: bool,
}
impl AdmissionTiming<'_> {
    fn step<T>(&mut self, index: usize, call: impl FnOnce() -> Result<T>) -> Result<T> {
        if self.counters.is_none() {
            return call();
        }
        let began = std::time::Instant::now();
        let result = call();
        self.elapsed[index] = began.elapsed().as_micros().try_into().unwrap_or(u64::MAX);
        if let Err(error) = &result {
            self.failed_stage = Some(index);
            self.refusal = match error.code.as_str() {
                "authority-busy" => 0,
                "storage-unavailable" => 1,
                _ => 2,
            };
        }
        result
    }
}
impl Drop for AdmissionTiming<'_> {
    fn drop(&mut self) {
        let Some(counters) = self.counters else {
            return;
        };
        // Only atomic accounting under authority/SQL custody. Serialization and
        // trace output happen in Service after the blocking Store call returns.
        for (counter, elapsed) in counters.elapsed_us.iter().zip(self.elapsed) {
            add(counter, elapsed);
        }
        if self.admitted {
            add(&counters.admitted, 1);
        } else if let Some(stage) = self.failed_stage {
            add(&counters.failed_stage[stage], 1);
            add(&counters.refusals[self.refusal], 1);
        } else {
            add(&counters.incomplete, 1);
        }
        add(&counters.attempts, 1);
    }
}

fn replacement_capture_wait() -> crate::AuthorityWait {
    crate::authority_admission::passive_projection_wait()
}

impl Store {
    /// The same bounded metadata-only admission without exposing private
    /// timing counters to sibling replacement modules. No native IO or Writer.
    pub(in crate::transitions::native_replacements) fn try_replacement_metadata_projection<'a>(
        &'a self,
        derive: impl Fn(&Connection) -> Result<Vec<AuthorityScope>>,
    ) -> Result<(Arc<AuthorityGuardSet>, ConnectionGuard<'a>)> {
        self.try_replacement_capture_projection(None, derive)
    }
    /// Conformance composition uses the exact production admission budget and
    /// cadence. This supplies no scope, reader, writer or authorization grant.
    #[cfg(feature = "test-support")]
    pub fn replacement_projection_wait_for_test() -> crate::AuthorityWait {
        replacement_capture_wait()
    }
    /// No native IO belongs here. Derive the existing complete footprint,
    /// release SQL before a short fair authority drain, then rederive under
    /// the same zero-busy-timeout SQL guard returned to the transaction.
    /// The five-millisecond acquisition budget cannot become DEFAULT_WAIT's
    /// two-second writer barrier, or repeatedly miss a short packet reader.
    /// Refusal retains neither partial authority nor a SQL mutex. The owner
    /// retries only its immutable captured metadata, never the physical effect.
    pub(super) fn try_replacement_capture_projection<'a>(
        &'a self,
        counters: Option<&AdmissionCounters>,
        derive: impl Fn(&Connection) -> Result<Vec<AuthorityScope>>,
    ) -> Result<(Arc<AuthorityGuardSet>, ConnectionGuard<'a>)> {
        let mut timing = AdmissionTiming {
            counters,
            elapsed: [0; 4],
            failed_stage: None,
            refusal: 0,
            admitted: false,
        };
        // Spend one five-millisecond budget across the two admission waits.
        // Preserve the remainder at SQL acquisition, before deriving scopes.
        // The derivation owns no authority and is revalidated after acquisition.
        let (scopes, remaining) =
            timing.step(0, || self.try_replacement_metadata_preview(None, &derive))?;
        let wait = replacement_capture_wait().bounded(remaining);
        let held = timing.step(1, || self.acquire_authority(&scopes, &wait))?;
        #[cfg(test)]
        crate::authority_admission::observe_passive_admission(true);
        let c = timing.step(2, || self.try_connection())?;
        let current = timing.step(3, || derive(&c))?;
        if !self.authority_covers(&held, &current) {
            timing.failed_stage = Some(4);
            timing.refusal = 0;
            return Err(Error::new(
                "authority-busy",
                "Replacement capture projection scope changed",
            ));
        }
        c.bind_available_mutation_authority(self, &held)?;
        timing.admitted = true;
        Ok((held, c))
    }
    /// Pure eligibility preview holds no authority. It uses bounded initial SQL
    /// admission and also returns the remainder for callers sharing that bound
    /// with the subsequent admission. A refused preview is counted at the
    /// initial-derive boundary; the real admission counts the successful path.
    pub(super) fn try_replacement_metadata_preview<T>(
        &self,
        counters: Option<&AdmissionCounters>,
        preview: impl FnOnce(&Connection) -> Result<T>,
    ) -> Result<(T, std::time::Duration)> {
        let mut timing = AdmissionTiming {
            counters,
            elapsed: [0; 4],
            failed_stage: None,
            refusal: 0,
            admitted: false,
        };
        let began = std::time::Instant::now();
        let wait = replacement_capture_wait();
        let result = timing.step(0, || {
            let c = self.try_connection_with_wait(&wait)?;
            // Snapshot before expensive eligibility reads. This is a remainder,
            // not a renewed five-millisecond window or an authority lifetime.
            let remaining = std::time::Duration::from_millis(5).saturating_sub(began.elapsed());
            preview(&c).map(|value| (value, remaining))
        });
        if result.is_ok() {
            timing.counters = None;
        }
        result
    }
    /// Scoped positive capture and final replacement publication keep the SQL
    /// unit through immediate authority admission. There is no primary-SQL
    /// reacquire gap. Kernel/file admission never waits while SQL is owned;
    /// registry metadata mutexes and filesystem validation remain synchronous.
    /// A miss releases the entire Unit/proof before Service's same-capture retry.
    pub(super) fn try_replacement_immediate_projection<'a>(
        &'a self,
        counters: Option<&AdmissionCounters>,
        remaining: Option<std::time::Duration>,
        derive: impl Fn(&Connection) -> Result<Vec<AuthorityScope>>,
    ) -> Result<(Arc<AuthorityGuardSet>, ConnectionGuard<'a>)> {
        let mut timing = AdmissionTiming {
            counters,
            elapsed: [0; 4],
            failed_stage: None,
            refusal: 0,
            admitted: false,
        };
        // Preserve the existing five-millisecond SQL admission bound. This
        // proof owns no file Writer during SQL admission/footprint derivation.
        let began = std::time::Instant::now();
        let caller_deadline = remaining.map(|remaining| began + remaining);
        let wait = replacement_capture_wait();
        let wait = remaining.map_or_else(|| wait.clone(), |remaining| wait.bounded(remaining));
        let (c, scopes, sql_remaining) = timing.step(0, || {
            let c = self.try_connection_with_wait(&wait)?;
            // Snapshot before deriving, as capture and preview do: derivation
            // owns no authority and is revalidated below, so its time must
            // not spend the admission remainder. This narrows, never renews.
            let sql_remaining =
                std::time::Duration::from_millis(5).saturating_sub(began.elapsed());
            let scopes = derive(&c)?;
            Ok((c, scopes, sql_remaining))
        })?;
        // The caller's own deadline still holds across the derivation.
        let wait = replacement_capture_wait().bounded(sql_remaining);
        let wait = caller_deadline.map_or_else(
            || wait.clone(),
            |deadline| wait.bounded(deadline.saturating_duration_since(std::time::Instant::now())),
        );
        // None in Manager means immediate kernel/resource admission, NOT a
        // promise that internal metadata mutexes/filesystem calls cannot delay.
        let held = timing.step(1, || {
            wait.check()?;
            let held = self.try_acquire_authority(&scopes)?;
            wait.check()?;
            Ok(held)
        })?;
        #[cfg(test)]
        crate::authority_admission::observe_passive_admission(true);
        let current = timing.step(3, || derive(&c))?;
        if !self.authority_covers(&held, &current) {
            timing.failed_stage = Some(4);
            timing.refusal = 0;
            return Err(Error::new(
                "authority-busy",
                "Replacement publication projection scope changed",
            ));
        }
        c.bind_available_mutation_authority(self, &held)?;
        timing.admitted = true;
        Ok((held, c))
    }
}

#[cfg(test)]
mod wait_tests {
    use super::*;
    use crate::AuthorityMode;
    use connect_protocol::Limits;
    use std::{cell::Cell, time::Duration};

    /// The publication's immediate projection, like the capture projection
    /// above: deriving scopes owns no authority and is revalidated after
    /// admission, so a slow derivation cannot spend the five-millisecond SQL
    /// admission budget and come back as authority-busy with nothing held.
    #[test]
    fn immediate_projection_keeps_unused_wait_after_slow_scope_derivation() {
        let dir = tempfile::tempdir().unwrap();
        let store =
            Store::initialize(&dir.path().join("state.sqlite3"), Limits::default()).unwrap();
        let scope =
            AuthorityScope::identity("immediate-projection-owner", AuthorityMode::Read).unwrap();
        let derivations = Cell::new(0);
        let result = store.try_replacement_immediate_projection(None, None, |_| {
            let previous = derivations.replace(derivations.get() + 1);
            if previous == 0 {
                std::thread::sleep(Duration::from_millis(25));
            }
            Ok(vec![scope.clone()])
        });
        assert!(
            result.is_ok(),
            "pure derivation consumed the SQL admission budget: {:?}",
            result.err().map(|e| e.code)
        );
        assert_eq!(derivations.get(), 2, "revalidated under current scope");
        // The caller's own deadline still counts the derivation.
        let result = store.try_replacement_immediate_projection(
            None,
            Some(Duration::from_millis(10)),
            |_| {
                std::thread::sleep(Duration::from_millis(25));
                Ok(vec![scope.clone()])
            },
        );
        assert_eq!(result.err().map(|e| e.code).as_deref(), Some("authority-busy"));
    }

    #[test]
    fn passive_projection_keeps_unused_wait_after_slow_scope_derivation() {
        let dir = tempfile::tempdir().unwrap();
        let store =
            Store::initialize(&dir.path().join("state.sqlite3"), Limits::default()).unwrap();
        let scope =
            AuthorityScope::identity("original-projection-owner", AuthorityMode::Read).unwrap();
        let existing = store.try_acquire_authority(&[scope.clone()]).unwrap();
        let derivations = Cell::new(0);

        let result = store.try_replacement_metadata_projection(|_| {
            let previous = derivations.replace(derivations.get() + 1);
            if previous == 0 {
                std::thread::sleep(Duration::from_millis(25));
            }
            Ok(vec![scope.clone()])
        });
        assert!(
            result.is_ok(),
            "pure derivation consumed the file-admission budget: {:?}",
            result.err()
        );
        assert_eq!(derivations.get(), 2, "revalidated under current scope");
        assert!(existing.covers(&[scope]));
    }

    #[test]
    fn passive_projection_still_rejects_scope_growth_after_acquisition() {
        let dir = tempfile::tempdir().unwrap();
        let store =
            Store::initialize(&dir.path().join("state.sqlite3"), Limits::default()).unwrap();
        let original =
            AuthorityScope::identity("scope-growth-original", AuthorityMode::Read).unwrap();
        let added = AuthorityScope::identity("scope-growth-added", AuthorityMode::Read).unwrap();
        let original_reader = store.try_acquire_authority(&[original.clone()]).unwrap();
        let calls = Cell::new(0);
        let result = store.try_replacement_metadata_projection(|_| {
            let previous = calls.replace(calls.get() + 1);
            let mut scopes = vec![original.clone()];
            if previous > 0 {
                scopes.push(added.clone());
            }
            Ok(scopes)
        });
        let error = result
            .err()
            .expect("scope growth must refuse current projection");
        assert_eq!(error.code, "authority-busy");
        assert_eq!(
            error.message,
            "Replacement capture projection scope changed"
        );
        assert_eq!(calls.get(), 2);
        assert!(original_reader.covers(&[original]));
    }
}
