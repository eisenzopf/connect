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
    }
}

pub(super) fn acquire(file: &File, mode: AuthorityMode, wait: &AuthorityWait) -> Result<()> {
    wait.check()?;
    // The Unix flock belongs to the open file description. Only a fresh,
    // unacquired description reaches this point. The caller owns its original
    // descriptor. On timeout it drops that descriptor and all earlier scopes.
    // A late kernel completion closes its last duplicate without publishing
    // authority. The cap also bounds waiters behind a stalled foreign process.
    let duplicate = file.try_clone().map_err(|_| unavailable())?;
    PARKED
        .fetch_update(Ordering::AcqRel, Ordering::Acquire, |count| {
            (count < MAX_PARKED).then_some(count + 1)
        })
        .map_err(|_| authority_busy())?;
    let slot = Slot;
    let ready = crate::wake::Signal::new();
    let seen = ready.seen();
    let outcome = Arc::new(OnceLock::new());
    let signal = ready.clone();
    let saved = outcome.clone();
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
        })
        .map_err(|_| authority_busy())?;
    wait.block(&ready, seen)?;
    if outcome.get() == Some(&true) {
        Ok(())
    } else {
        Err(unavailable())
    }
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
            acquire(&contender, AuthorityMode::Read, &wait).unwrap();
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

    #[test]
    fn foreign_holder_cannot_extend_the_original_deadline() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("lock");
        let holder = File::create(&path).unwrap();
        FileExt::lock_exclusive(&holder).unwrap();
        let contender = File::open(&path).unwrap();
        let wait = AuthorityWait::new(Duration::from_millis(10)).on_unlock();
        assert_eq!(
            acquire(&contender, AuthorityMode::Write, &wait)
                .unwrap_err()
                .code,
            "authority-busy"
        );
        drop(contender);
        FileExt::unlock(&holder).unwrap();
    }
}
