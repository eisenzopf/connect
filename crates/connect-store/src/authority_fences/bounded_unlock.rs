//! A metadata deadline must never become an unbounded flock on the control
//! thread. Only the contended path reaches here. A waiter borrows no Store,
//! SQL handle, media grant, or guards from previously admitted scopes.
use super::*;
use std::sync::atomic::AtomicUsize;

static PARKED: AtomicUsize = AtomicUsize::new(0);
const MAX_PARKED: usize = 32;
struct Slot;
impl Drop for Slot {
    fn drop(&mut self) {
        PARKED.fetch_sub(1, Ordering::AcqRel);
        slot_freed().notify();
    }
}
/// Notified whenever a waiter thread gives its slot back.
fn slot_freed() -> &'static Arc<crate::wake::Signal> {
    static FREED: OnceLock<Arc<crate::wake::Signal>> = OnceLock::new();
    FREED.get_or_init(crate::wake::Signal::new)
}
/// A slot for one waiter thread. With all of them in use, wait for one to come
/// back within this wait's own deadline; at the deadline `block` records that
/// release for a recording attempt, as for any other blocking wait.
fn slot(wait: &AuthorityWait) -> Result<Slot> {
    loop {
        let seen = slot_freed().seen();
        if PARKED
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |count| {
                (count < MAX_PARKED).then_some(count + 1)
            })
            .is_ok()
        {
            return Ok(Slot);
        }
        wait.block(slot_freed(), seen)?;
    }
}

pub(super) fn acquire(
    file: &File,
    mode: AuthorityMode,
    wait: &AuthorityWait,
    owner: Option<&LockFile>,
) -> Result<()> {
    wait.check()?;
    // The Unix flock belongs to the open file description. Only a fresh,
    // unacquired description reaches this point. The caller owns its original
    // descriptor. On timeout it drops that descriptor and all earlier scopes.
    // A late kernel completion closes its last duplicate without publishing
    // authority. The cap also bounds waiters behind a stalled foreign process.
    let duplicate = file.try_clone().map_err(|_| unavailable())?;
    let slot = slot(wait)?;
    let ready = crate::wake::Signal::new();
    let seen = ready.seen();
    let outcome = Arc::new(OnceLock::new());
    let signal = ready.clone();
    let saved = outcome.clone();
    // Set when the caller gives this wait up. The helper may then still take
    // the lock for a moment; it reports that release to the file's waiters.
    let late = Arc::new(OnceLock::<(Arc<LockWaits>, String)>::new());
    let given_up = late.clone();
    std::thread::Builder::new()
        .name("connect-unlock".into())
        .spawn(move || {
            let acquired = match mode {
                AuthorityMode::Read => FileExt::lock_shared(&duplicate),
                AuthorityMode::Write => FileExt::lock_exclusive(&duplicate),
            }
            .is_ok();
            // Do not unlock the description. The original descriptor retains
            // successful custody until its caller releases the complete grant.
            drop(duplicate);
            drop(slot);
            let _ = saved.set(acquired);
            signal.notify();
            if let Some((waits, name)) = given_up.get() {
                waits.released(name);
            }
        })
        .map_err(|error| {
            // No thread means no wait and no release to record: refuse
            // visibly rather than as contention.
            tracing::warn!(
                target: "connect_store::authority",
                stage = "authority-wait-thread-unavailable",
                %error,
                "Authority lock wait could not start"
            );
            unavailable()
        })?;
    if let Err(error) = wait.block(&ready, seen) {
        // The owner reports its own close as a release too: the helper may
        // have left the lock with it just before this deadline.
        if let Some(owner) = owner {
            let _ = late.set(owner.abandoned());
        }
        return Err(error);
    }
    if outcome.get() == Some(&true) {
        Ok(())
    } else {
        Err(unavailable())
    }
}

/// How many waiter threads still hold their duplicate descriptor.
#[cfg(test)]
pub(super) fn parked_for_test() -> usize {
    PARKED.load(Ordering::Acquire)
}

fn unavailable() -> Error {
    Error::new("authority-unavailable", "Authority lock failed")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn kernel_release_transfers_only_the_current_open_description() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("lock");
        let holder = File::create(&path).unwrap();
        FileExt::lock_exclusive(&holder).unwrap();
        let contender = File::open(&path).unwrap();
        let wait = AuthorityWait::new(Duration::from_secs(2)).on_unlock();
        let join = std::thread::spawn(move || {
            acquire(&contender, AuthorityMode::Read, &wait, None).unwrap();
            contender
        });
        FileExt::unlock(&holder).unwrap();
        let obtained = join.join().unwrap();
        assert_eq!(
            FileExt::try_lock_exclusive(&holder).unwrap_err().kind(),
            std::io::ErrorKind::WouldBlock
        );
        drop(obtained);
        FileExt::try_lock_exclusive(&holder).unwrap();
    }

    /// Take every free waiter slot, as 32 parked waiters would.
    fn fill() -> Vec<Slot> {
        std::iter::from_fn(|| {
            PARKED
                .fetch_update(Ordering::AcqRel, Ordering::Acquire, |count| {
                    (count < MAX_PARKED).then_some(count + 1)
                })
                .ok()
                .map(|_| Slot)
        })
        .collect()
    }

    #[test]
    fn a_waiter_beyond_the_cap_leaves_a_recorded_release() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("lock");
        let holder = File::create(&path).unwrap();
        FileExt::lock_exclusive(&holder).unwrap();
        let mut slots = fill();
        let contender = File::open(&path).unwrap();
        let wait = AuthorityWait::new(Duration::from_millis(50)).on_unlock();
        let mut wake = crate::NativeRecoveryWait::default();
        let refused = wake.recording(|| acquire(&contender, AuthorityMode::Write, &wait, None));
        assert_eq!(refused.unwrap_err().code, "authority-busy");
        assert!(wake.blocked(), "the cap's refusal must leave its release");
        // A waiter that finds no slot takes the next one given back, then
        // waits for the kernel lock as usual.
        let wait = AuthorityWait::new(Duration::from_secs(5)).on_unlock();
        let parked = wait.parked.clone();
        let waiter =
            std::thread::spawn(move || acquire(&contender, AuthorityMode::Read, &wait, None));
        while parked.lock().unwrap().is_empty() {
            assert!(!waiter.is_finished(), "a full cap must not refuse at once");
            std::thread::yield_now();
        }
        drop(slots.pop());
        while PARKED.load(Ordering::Acquire) < MAX_PARKED {
            std::thread::yield_now();
        }
        FileExt::unlock(&holder).unwrap();
        waiter.join().unwrap().unwrap();
        drop(slots);
    }

    #[test]
    fn foreign_holder_cannot_extend_the_original_deadline() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("lock");
        let holder = File::create(&path).unwrap();
        FileExt::lock_exclusive(&holder).unwrap();
        let contender = File::open(&path).unwrap();
        let wait = AuthorityWait::new(Duration::from_millis(10)).on_unlock();
        assert_eq!(
            acquire(&contender, AuthorityMode::Write, &wait, None)
                .unwrap_err()
                .code,
            "authority-busy"
        );
        drop(contender);
        FileExt::unlock(&holder).unwrap();
    }
}
