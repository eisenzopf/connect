//! SQL-versioned metadata; fresh admission or exact active file custody.
use super::*;
use crate::installation_ownership::PacketConnectionGuard;
use crate::packet_observation::{Observation, ObserverId};
// An opaque incarnation for physical-origin identity only. Production
// origins own no previous SQL result, grant or observer reference.
#[derive(Default)]
pub(super) struct Incarnation {
    #[cfg(test)]
    pub(super) reads: [std::sync::atomic::AtomicU64; 2],
}
pub(super) type MetadataToken = Arc<Incarnation>;

pub(super) fn new_metadata() -> MetadataToken {
    Arc::default()
}

#[derive(Clone, Copy)]
struct Version {
    connection: ObserverId,
    database: i64,
    schema: i64,
    changes: u64,
    /// Commit steps held in memory change without a database write.
    setup: u64,
    second: i64,
}
impl PartialEq for Version {
    fn eq(&self, other: &Self) -> bool {
        self.same_database(*other) && self.second == other.second
    }
}
impl Version {
    fn same_database(self, other: Self) -> bool {
        self.connection == other.connection
            && self.database == other.database
            && self.schema == other.schema
            && self.changes == other.changes
            && self.setup == other.setup
    }
}

fn version(c: &Connection, observer: ObserverId) -> Result<Version> {
    // These counters seal a single invocation across SQL release and file
    // admission. Always compare on the very same observation connection.
    let read = |sql: &str| {
        c.prepare_cached(sql)
            .and_then(|mut statement| statement.query_row([], |row| row.get::<_, i64>(0)))
            .map_err(|_| Error::storage())
    };
    Ok(Version {
        connection: observer,
        database: read("PRAGMA data_version")?,
        schema: read("PRAGMA schema_version")?,
        changes: c.total_changes(),
        setup: crate::transitions::native_replacements::setup_memory::commit_epoch(),
        second: crate::now(),
    })
}

// A failed multi-query resolution needs the same snapshot boundary as a
// successful one. A concurrent commit or clock edge can mix pre-transition
// context with post-transition execution and manufacture a definitive refusal.
// Such an observation grants no IO and is not proof of physical retirement.
fn current_refusal<T>(c: &Connection, before: Version, result: Result<T>) -> Result<T> {
    if result.is_err() && version(c, before.connection)? != before {
        if let Err(error) = &result {
            tracing::debug!(target: "connect_store::canonical_snapshot", code = %error.code,
                reason = %error.message, "Refused packet resolution crossed a snapshot boundary");
        }
        return Err(changed(
            "Current packet state changed during refused resolution",
        ));
    }
    result
}

/// A caller may lend the exact physical interval. In either case derive
/// from this invocation's inputs, including its actual source and purpose.
pub(super) fn project<T>(
    store: &Store,
    held: Option<&Arc<AuthorityGuardSet>>,
    mut derive: impl FnMut(&Connection) -> Result<(T, Vec<AuthorityScope>)>,
    finish: impl FnOnce(&Connection) -> Result<()>,
) -> Result<(T, Arc<AuthorityGuardSet>)> {
    match held {
        Some(held) => acquire_under(store, |c, _| derive(c), |c, _| finish(c), held),
        None => acquire_at(store, |c, _| derive(c), finish),
    }
}

/// Capture under short immediate SQL custody, release SQL for all file admission,
/// then reacquire SQL and seal the exact unchanged version under the new reader.
/// No caller waits with SQL or retains a partial reader while retrying.
impl Store {
    /// Build a fresh compound read under one complete current file interval.
    /// Command SQL is never acquired. The same observer's SQL/schema/clock
    /// stamp is sealed around both derivation and the final read construction;
    /// no metadata, partial reader or permission survives a refused capture.
    /// Pure final construction can run again at a clock edge, under that SAME
    /// interval and the first derivation's upper expiry, never another reader.
    pub(crate) fn try_current_packet_projection<T, U>(
        &self,
        derive: impl FnMut(&Connection) -> Result<(T, Vec<AuthorityScope>, i64)>,
        finish: impl FnMut(&Connection, &T, Arc<AuthorityGuardSet>, i64) -> Result<U>,
    ) -> Result<U> {
        self.current_packet_projection_with_custody(derive, finish, None)
    }
    /// Derive the same complete current facts and reseal the same SQL observer.
    /// Only an exact still-owned packet interval can replace file admission;
    /// uncovered scopes refuse without acquiring another reader or falling back.
    pub(crate) fn try_current_packet_projection_under<T, U>(
        &self,
        derive: impl FnMut(&Connection) -> Result<(T, Vec<AuthorityScope>, i64)>,
        finish: impl FnMut(&Connection, &T, Arc<AuthorityGuardSet>, i64) -> Result<U>,
        held: &Arc<AuthorityGuardSet>,
        original_expiry: i64,
    ) -> Result<U> {
        self.current_packet_projection_with_custody(derive, finish, Some((held, original_expiry)))
    }
    pub(crate) fn current_packet_projection_with_custody<T, U>(
        &self,
        derive: impl FnMut(&Connection) -> Result<(T, Vec<AuthorityScope>, i64)>,
        mut finish: impl FnMut(&Connection, &T, Arc<AuthorityGuardSet>, i64) -> Result<U>,
        custody: Option<(&Arc<AuthorityGuardSet>, i64)>,
    ) -> Result<U> {
        #[cfg(feature = "test-support")]
        crate::packet_policy_probe::note_projection();
        let derive = std::cell::RefCell::new(derive);
        let expires = std::cell::Cell::new(custody.map_or(i64::MAX, |(_, expiry)| expiry));
        let capture = |c: &Connection, stamp| {
            let (facts, scopes, until) = derive.borrow_mut()(c)?;
            expires.set(expires.get().min(until));
            if crate::now() >= expires.get() {
                return Err(Error::forbidden());
            }
            Ok(((facts, stamp), scopes))
        };
        let interval = std::cell::RefCell::new(None::<Arc<AuthorityGuardSet>>);
        let mut projection = None;
        let observation = self.packet_connections.observe()?;
        acquire_with_facts_at(
            self,
            &observation,
            capture,
            |c, (facts, stamp)| {
                let held = interval.borrow().clone().ok_or_else(Error::storage)?;
                let mut stamp = *stamp;
                let mut fresh = None;
                // seal() just checked this exact observer and clock. Only a
                // clock edge during construction requires another derivation.
                let mut refresh = None;
                for _ in 0..3 {
                    if let Some(before) = refresh.take() {
                        let ((current, seen), scopes) =
                            current_refusal(c, before, capture(c, before))?;
                        if !self.authority_covers(&held, &scopes) {
                            return Err(Error::forbidden());
                        }
                        fresh = Some(current);
                        stamp = seen;
                        let after = version(c, stamp.connection)?;
                        if !stamp.same_database(after) {
                            return Err(changed("Current packet state changed before projection"));
                        }
                        if after != stamp {
                            refresh = Some(after);
                            continue;
                        }
                    }
                    let value = finish(
                        c,
                        fresh.as_ref().unwrap_or(facts),
                        held.clone(),
                        expires.get(),
                    );
                    let after = version(c, stamp.connection)?;
                    if after == stamp {
                        projection = Some(value?);
                        return Ok(());
                    }
                    // Even a completed compound read is discarded before any
                    // fresh clock derivation. Its guards lend no new admission.
                    drop(value);
                    if !stamp.same_database(after) {
                        return Err(changed("Current packet state changed during projection"));
                    }
                    refresh = Some(after);
                }
                Err(changed(
                    "Current packet clock kept changing during projection",
                ))
            },
            |scopes| {
                let held = match custody {
                    Some((held, expiry)) => {
                        if crate::now() >= expiry || !self.authority_covers(held, scopes) {
                            return Err(Error::forbidden());
                        }
                        held.clone()
                    }
                    None => self.try_acquire_authority(scopes)?,
                };
                interval.replace(Some(held.clone()));
                Ok(held)
            },
        )?;
        projection.ok_or_else(Error::storage)
    }

    /// Current telephone projection. Construct its observations on the
    /// sealed reader, then release SQL before returning file custody.
    pub(crate) fn try_packet_projection<T>(
        &self,
        mut derive: impl FnMut(&Connection) -> Result<(T, Vec<AuthorityScope>)>,
        finish: impl FnOnce(&Connection, &T) -> Result<()>,
    ) -> Result<(T, Arc<AuthorityGuardSet>)> {
        #[cfg(feature = "test-support")]
        crate::packet_policy_probe::note_projection();
        acquire_with_facts(
            self,
            |c, _| derive(c),
            finish,
            |scopes| self.try_acquire_authority(scopes),
        )
    }
}

pub(super) fn acquire<T>(
    store: &Store,
    mut derive: impl FnMut(&Connection) -> Result<(T, Vec<AuthorityScope>)>,
) -> Result<(T, Arc<AuthorityGuardSet>)> {
    acquire_at(store, |c, _| derive(c), |_| Ok(()))
}

fn acquire_at<T>(
    store: &Store,
    derive: impl FnMut(&Connection, Version) -> Result<(T, Vec<AuthorityScope>)>,
    finish: impl FnOnce(&Connection) -> Result<()>,
) -> Result<(T, Arc<AuthorityGuardSet>)> {
    acquire_with(store, derive, finish, |scopes| {
        store.try_acquire_authority(scopes)
    })
}

fn acquire_with<T>(
    store: &Store,
    derive: impl FnMut(&Connection, Version) -> Result<(T, Vec<AuthorityScope>)>,
    finish: impl FnOnce(&Connection) -> Result<()>,
    admit: impl FnOnce(&[AuthorityScope]) -> Result<Arc<AuthorityGuardSet>>,
) -> Result<(T, Arc<AuthorityGuardSet>)> {
    acquire_with_facts(store, derive, |c, _| finish(c), admit)
}

fn acquire_with_facts<T>(
    store: &Store,
    derive: impl FnMut(&Connection, Version) -> Result<(T, Vec<AuthorityScope>)>,
    finish: impl FnOnce(&Connection, &T) -> Result<()>,
    admit: impl FnOnce(&[AuthorityScope]) -> Result<Arc<AuthorityGuardSet>>,
) -> Result<(T, Arc<AuthorityGuardSet>)> {
    let observation = store.packet_connections.observe()?;
    acquire_with_facts_at(store, &observation, derive, finish, admit)
}
fn acquire_with_facts_at<T>(
    store: &Store,
    observation: &Observation,
    mut derive: impl FnMut(&Connection, Version) -> Result<(T, Vec<AuthorityScope>)>,
    finish: impl FnOnce(&Connection, &T) -> Result<()>,
    admit: impl FnOnce(&[AuthorityScope]) -> Result<Arc<AuthorityGuardSet>>,
) -> Result<(T, Arc<AuthorityGuardSet>)> {
    // This local resource-free reservation ends before any current read,
    // authority interval or projected facts are returned. SQL still ends before
    // file admission, but another observation cannot steal this exact slot.
    // A recording caller must observe exhaustion of the reservation pool as
    // well as contention for an individual observer. Recheck the claim only,
    // before any SQL, file admission or projection work.
    let reserve = || store.packet_connections.reserve(observation);
    let reservation = crate::installation_ownership::native_work_recheck(
        reserve(),
        store.packet_connections.claim_released(),
        reserve,
    )?;
    let result = (|| {
        let (before, facts, scopes) = {
            let c = store.try_packet_connection_reserved(observation, &reservation)?;
            let before = version(&c, c.id())?;
            let (facts, scopes) = current_refusal(&c, before, derive(&c, before))?;
            (before, facts, scopes)
        };
        // Original SQL guard has ended; the exact slot remains claimed.
        reservation.begin_file_admission();
        let held = admit(&scopes)?;
        reservation.begin_reseal();
        let c = store.try_packet_connection_reserved(observation, &reservation)?;
        if c.id() != before.connection {
            return Err(Error::storage());
        }
        seal(store, &c, before, facts, scopes, held, &mut derive, finish)
    })();
    reservation.observe_result(result.is_ok());
    result
}

// The complete file interval is already owned. Coverage checks perform no file
// admission or IO, so retain one short SQL interval through capture and sealing.
// External commits and clock edges still require the same exact version checks.
/// One complete current projection under an original caller-owned interval.
/// Retains neither SQL nor a new/partial authority reader after return.
pub(super) fn current_under<T>(
    store: &Store,
    held: &Arc<AuthorityGuardSet>,
    mut derive: impl FnMut(&Connection) -> Result<(T, Vec<AuthorityScope>)>,
) -> Result<T> {
    acquire_under(store, |c, _| derive(c), |_, _| Ok(()), held).map(|(facts, _)| facts)
}

fn acquire_under<T>(
    store: &Store,
    derive: impl FnMut(&Connection, Version) -> Result<(T, Vec<AuthorityScope>)>,
    finish: impl FnOnce(&Connection, &T) -> Result<()>,
    held: &Arc<AuthorityGuardSet>,
) -> Result<(T, Arc<AuthorityGuardSet>)> {
    let observation = store.packet_connections.observe()?;
    acquire_under_at(store, &observation, derive, finish, held)
}
fn acquire_under_at<T>(
    store: &Store,
    observation: &Observation,
    mut derive: impl FnMut(&Connection, Version) -> Result<(T, Vec<AuthorityScope>)>,
    finish: impl FnOnce(&Connection, &T) -> Result<()>,
    held: &Arc<AuthorityGuardSet>,
) -> Result<(T, Arc<AuthorityGuardSet>)> {
    let c = store.try_packet_connection(observation)?;
    let before = version(&c, c.id())?;
    let (facts, scopes) = current_refusal(&c, before, derive(&c, before))?;
    if !store.authority_covers(held, &scopes) {
        return Err(Error::forbidden());
    }
    seal(
        store,
        &c,
        before,
        facts,
        scopes,
        held.clone(),
        &mut derive,
        finish,
    )
}

fn seal<T>(
    store: &Store,
    c: &PacketConnectionGuard<'_>,
    before: Version,
    mut facts: T,
    mut scopes: Vec<AuthorityScope>,
    held: Arc<AuthorityGuardSet>,
    derive: &mut impl FnMut(&Connection, Version) -> Result<(T, Vec<AuthorityScope>)>,
    finish: impl FnOnce(&Connection, &T) -> Result<()>,
) -> Result<(T, Arc<AuthorityGuardSet>)> {
    let after = version(c, c.id())?;
    if !before.same_database(after) {
        return Err(changed("Current packet state changed during admission"));
    }
    if after.second != before.second {
        // Revalidate a clock edge under this already-owned reader. No second
        // file admission behind a queued writer and no original expiry extension.
        (facts, scopes) = current_refusal(c, after, derive(c, after))?;
        if version(c, c.id())? != after {
            return Err(changed(
                "Current packet state changed during clock revalidation",
            ));
        }
    }
    if !store.authority_covers(&held, &scopes) {
        return Err(Error::forbidden());
    }
    finish(c, &facts)?;
    Ok((facts, held))
}

#[cfg(test)]
mod tests;

/// The packet state changed under this read. A recording attempt retries at
/// once: the change it would wait for has already happened.
fn changed(message: &'static str) -> Error {
    crate::installation_ownership::native_work_changed();
    Error::new("authority-busy", message)
}
