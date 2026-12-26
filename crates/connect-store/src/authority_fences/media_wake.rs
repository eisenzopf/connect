//! Wake the single media owner on a remote reservation, namespace change,
//! local control event or deadline. Bytes carry no scope or authorization.
//! The original kernel probes decide which publications, if any, must yield.
use super::{private, Manager};
use event_listener::EventListener;
use nix::{errno::Errno, sys::stat::Mode, unistd};
use std::{
    fs::{self, File, OpenOptions},
    future::Future,
    io::{self, Read, Write},
    os::unix::{
        fs::{FileTypeExt, MetadataExt, OpenOptionsExt},
        io::{AsRawFd, RawFd},
        net::UnixDatagram,
    },
    path::{Path, PathBuf},
    sync::Arc,
    task::{Context, Wake, Waker},
    time::{Duration, Instant},
};

const FIFO: &str = "media-intent-v1";

fn identity(meta: &fs::Metadata) -> (u64, u64) {
    (meta.dev(), meta.ino())
}

fn checked_fifo(path: &Path, owner: u32, read: bool) -> io::Result<File> {
    let metadata = fs::symlink_metadata(path)?;
    if !metadata.file_type().is_fifo()
        || metadata.nlink() != 1
        || private(&metadata, owner).is_err()
    {
        return Err(io::Error::other("invalid media wake pipe"));
    }
    let file = OpenOptions::new()
        .read(read)
        .write(true)
        .custom_flags(nix::libc::O_NONBLOCK | nix::libc::O_NOFOLLOW)
        .open(path)?;
    if identity(&metadata) != identity(&file.metadata()?) {
        return Err(io::Error::other("media wake pipe changed"));
    }
    Ok(file)
}

fn signal(mut send: impl FnMut() -> io::Result<usize>) -> io::Result<()> {
    loop {
        match send() {
            Ok(1) => return Ok(()),
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => return Ok(()), // wake already queued
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
            _ => return Err(io::Error::other("empty media wake")),
        }
    }
}

/// One description per remote guard set. The intent byte follows each
/// reservation, before waiting on actual IO. Its final byte follows all
/// resource and admission unlocks, including partial multi-scope failure.
pub(super) struct Intent(File);
impl Intent {
    pub(super) fn reserve(
        slot: &mut Option<Self>,
        manager: &Manager,
    ) -> connect_protocol::Result<()> {
        if manager._ephemeral_directory.is_some() {
            return Ok(());
        }
        if slot.is_none() {
            match checked_fifo(&manager.directory.join(FIFO), manager.fingerprint.2, false) {
                Ok(pipe) => *slot = Some(Self(pipe)),
                // No owner yet, or the prior owner shut down. A new watcher
                // always arms before its first observation of existing Writers.
                Err(error)
                    if error.kind() == io::ErrorKind::NotFound
                        || error.raw_os_error() == Some(nix::libc::ENXIO) =>
                {
                    return Ok(())
                }
                Err(_) => return Err(connect_protocol::Error::storage()),
            }
        }
        if let Some(intent) = slot {
            if let Err(error) = signal(|| intent.0.write(&[1])) {
                if error.kind() != io::ErrorKind::BrokenPipe {
                    return Err(connect_protocol::Error::storage());
                }
                *slot = None;
            }
        }
        Ok(())
    }
}
impl Drop for Intent {
    fn drop(&mut self) {
        let _ = signal(|| self.0.write(&[1]));
    }
}

// Only used by the control worker's event listener. No packet sends a byte.
struct Local(UnixDatagram);
impl Wake for Local {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }
    fn wake_by_ref(self: &Arc<Self>) {
        if signal(|| self.0.send(&[1])).is_err() {
            // A permanently broken local wake must not leave the owner parked.
            let _ = self.0.shutdown(std::net::Shutdown::Both);
        }
    }
}

pub(crate) struct Waiter {
    kernel: Kernel,
    local: UnixDatagram,
    waker: Waker,
    pipe: File,
    path: PathBuf,
    directory: (u64, u64),
}
impl Waiter {
    pub(crate) fn new(manager: &Manager) -> io::Result<Self> {
        let path = manager.directory.join(FIFO);
        let dir = fs::symlink_metadata(&manager.directory)?;
        if !dir.is_dir() || private(&dir, manager.fingerprint.2).is_err() {
            return Err(io::Error::other("invalid media wake directory"));
        }
        // The writer side held by this descriptor prevents EOF between
        // remote writers. A stopped or killed owner leaves only an empty FIFO.
        match unistd::mkfifo(path.as_path(), Mode::S_IRUSR | Mode::S_IWUSR) {
            Ok(()) | Err(Errno::EEXIST) => {}
            Err(error) => return Err(error.into()),
        }
        let pipe = checked_fifo(&path, manager.fingerprint.2, true)?;
        let (local, notify) = UnixDatagram::pair()?;
        local.set_nonblocking(true)?;
        notify.set_nonblocking(true)?;
        let kernel = Kernel::new(manager, &local, &pipe)?;
        let this = Self {
            directory: identity(&dir),
            kernel,
            local,
            waker: Waker::from(Arc::new(Local(notify))),
            pipe,
            path,
        };
        this.check()?;
        Ok(this)
    }
    fn check(&self) -> io::Result<()> {
        let root = self
            .path
            .parent()
            .ok_or_else(|| io::Error::other("missing media directory"))?;
        if identity(&fs::symlink_metadata(root)?) != self.directory
            || identity(&self.pipe.metadata()?) != identity(&fs::symlink_metadata(&self.path)?)
        {
            return Err(io::Error::other("media wake namespace changed"));
        }
        Ok(())
    }
    pub(crate) fn wait(&self, event: EventListener, due: Option<Instant>) -> io::Result<()> {
        let mut event = std::pin::pin!(event);
        if event
            .as_mut()
            .poll(&mut Context::from_waker(&self.waker))
            .is_ready()
        {
            return Ok(());
        }
        loop {
            let remaining = due.map(|at| at.saturating_duration_since(Instant::now()));
            if remaining == Some(Duration::ZERO) {
                return Ok(());
            }
            match self
                .kernel
                .wait(self.local.as_raw_fd(), self.pipe.as_raw_fd(), remaining)
            {
                Err(Errno::EINTR) => continue,
                Err(error) => return Err(error.into()),
                Ok(()) => break,
            }
        }
        let mut bytes = [0u8; 4096];
        // Coalesce a burst into one observation. Any unread bytes remain
        // level-triggered and the next turn samples both registries again.
        if let Err(e) = (&self.pipe).read(&mut bytes) {
            if e.kind() != io::ErrorKind::WouldBlock && e.kind() != io::ErrorKind::Interrupted {
                return Err(e);
            }
        }
        let _ = self.local.recv(&mut bytes);
        self.check()
    }
}

#[cfg(target_os = "linux")]
struct Kernel(nix::sys::inotify::Inotify);
#[cfg(target_os = "linux")]
impl Kernel {
    fn new(manager: &Manager, _: &UnixDatagram, _: &File) -> io::Result<Self> {
        use nix::sys::inotify::{AddWatchFlags as F, InitFlags, Inotify};
        let this = Self(Inotify::init(
            InitFlags::IN_CLOEXEC | InitFlags::IN_NONBLOCK,
        )?);
        let mut mask = F::IN_DELETE_SELF | F::IN_MOVE_SELF | F::IN_ATTRIB | F::IN_DONT_FOLLOW;
        this.0.add_watch(manager.database.as_path(), mask)?;
        mask |= F::IN_DELETE | F::IN_MOVED_FROM | F::IN_MOVED_TO;
        this.0.add_watch(manager.directory.as_path(), mask)?;
        Ok(this)
    }
    fn wait(&self, local: RawFd, pipe: RawFd, remaining: Option<Duration>) -> nix::Result<()> {
        use nix::poll::{poll, PollFd, PollFlags as F};
        let mut fds = [local, pipe, self.0.as_raw_fd()].map(|fd| PollFd::new(fd, F::POLLIN));
        let ms = remaining.map_or(-1, |d| {
            d.as_nanos().div_ceil(1_000_000).min(i32::MAX as u128) as i32
        });
        poll(&mut fds, ms)?;
        for fd in &fds {
            if fd
                .revents()
                .is_none_or(|flags| flags.intersects(F::POLLHUP | F::POLLERR | F::POLLNVAL))
            {
                return Err(Errno::EIO);
            }
        }
        if fds[2]
            .revents()
            .is_some_and(|flags| flags.contains(F::POLLIN))
        {
            use nix::sys::inotify::AddWatchFlags as I;
            for event in self.0.read_events()? {
                if event
                    .mask
                    .intersects(I::IN_IGNORED | I::IN_Q_OVERFLOW | I::IN_UNMOUNT)
                {
                    return Err(Errno::EIO);
                }
            }
        }
        Ok(())
    }
}
#[cfg(target_os = "linux")]
impl Drop for Kernel {
    fn drop(&mut self) {
        // nix 0.26 Inotify is a Copy descriptor, with no Drop implementation.
        let _ = unistd::close(self.0.as_raw_fd());
    }
}

#[cfg(target_os = "macos")]
struct Kernel {
    queue: RawFd,
    _directory: File,
    _parent: File,
}
#[cfg(target_os = "macos")]
impl Kernel {
    fn new(manager: &Manager, local: &UnixDatagram, pipe: &File) -> io::Result<Self> {
        use nix::sys::event::{
            self, EventFilter as Filter, EventFlag as Flags, FilterFlag as F, KEvent,
        };
        let this = Self {
            _directory: File::open(&manager.directory)?,
            // Never open and close another SQLite description here. Doing
            // so can release the process's POSIX locks. Watch the directory
            // entry for replacement and let the Manager check identity.
            _parent: File::open(
                manager
                    .database
                    .parent()
                    .ok_or_else(|| io::Error::other("missing state directory"))?,
            )?,
            queue: event::kqueue()?,
        };
        let vnode = F::NOTE_ATTRIB | F::NOTE_DELETE | F::NOTE_RENAME | F::NOTE_REVOKE;
        let add = |fd: RawFd, events| {
            KEvent::new(
                fd as usize,
                Filter::EVFILT_VNODE,
                Flags::EV_ADD | Flags::EV_CLEAR,
                events,
                0,
                0,
            )
        };
        let reader = |fd: RawFd| {
            KEvent::new(
                fd as usize,
                Filter::EVFILT_READ,
                Flags::EV_ADD,
                F::empty(),
                0,
                0,
            )
        };
        event::kevent(
            this.queue,
            &[
                reader(local.as_raw_fd()),
                reader(pipe.as_raw_fd()),
                add(this._directory.as_raw_fd(), vnode | F::NOTE_WRITE),
                add(this._parent.as_raw_fd(), vnode | F::NOTE_WRITE),
            ],
            &mut [],
            0,
        )?;
        Ok(this)
    }
    fn wait(&self, _: RawFd, _: RawFd, remaining: Option<Duration>) -> nix::Result<()> {
        use nix::sys::event::{self, EventFilter, EventFlag, FilterFlag, KEvent};
        let mut events = [KEvent::new(
            0,
            EventFilter::EVFILT_READ,
            EventFlag::empty(),
            FilterFlag::empty(),
            0,
            0,
        ); 4];
        let timeout = remaining.map(|d| nix::libc::timespec {
            tv_sec: d.as_secs().min(i64::MAX as u64) as _,
            tv_nsec: d.subsec_nanos() as _,
        });
        let count = event::kevent_ts(self.queue, &[], &mut events, timeout)?;
        if events[..count].iter().any(|event| {
            event
                .flags()
                .intersects(EventFlag::EV_ERROR | EventFlag::EV_EOF)
        }) {
            return Err(Errno::EIO);
        }
        Ok(())
    }
}
#[cfg(target_os = "macos")]
impl Drop for Kernel {
    fn drop(&mut self) {
        let _ = unistd::close(self.queue);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        media_authorization::{Prepared, SnapshotFacts},
        AuthorityMode, AuthorityScope,
    };
    use event_listener::Listener;

    fn namespace() -> (tempfile::TempDir, Arc<Manager>) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("test.sqlite");
        fs::write(&path, b"local media fence").unwrap();
        let manager = Manager::open(&path, "test-namespace", "test-copy", ("", 0), false).unwrap();
        (dir, manager)
    }

    #[test]
    fn invalid_wake_transport_refuses_activation_and_preserves_foreign_file() {
        let (_dir, manager) = namespace();
        let registry = manager.media_snapshot_registry().unwrap();
        let path = manager.directory.join(FIFO);
        fs::write(&path, b"unrelated").unwrap();
        assert!(registry.start_watcher(Duration::from_millis(1)).is_err());
        assert!(registry.stopped());
        assert!(registry.enable_after_writer_boundary().is_err());
        assert_eq!(fs::read(path).unwrap(), b"unrelated");
    }

    #[test]
    fn losing_the_live_wake_transport_invalidates_every_stamp_and_still_drains_io() {
        struct Current;
        impl SnapshotFacts for Current {
            fn current(&self) -> bool {
                true
            }
        }
        let (_dir, manager) = namespace();
        let registry = manager.media_snapshot_registry().unwrap();
        let scope = AuthorityScope::identity("live-peer", AuthorityMode::Read).unwrap();
        let writer = scope.write_scope();
        let source = manager.clone();
        let handle = registry
            .register(move || {
                Prepared::new(
                    Arc::new(Current),
                    source.try_acquire(std::slice::from_ref(&scope))?,
                    Instant::now() + Duration::from_secs(10),
                )
            })
            .unwrap();
        let published = handle.changes();
        let mut watcher = registry.start_watcher(Duration::from_millis(1)).unwrap();
        registry.enable_after_writer_boundary().unwrap();
        assert!(published.wait_timeout(Duration::from_secs(1)).is_some());
        let io = handle.admit().unwrap();
        let stamp = io.stamp();
        registry.assert_media_worker_parked_for_test();
        let revoked = handle.changes();
        fs::remove_file(manager.directory.join(FIFO)).unwrap();
        assert!(revoked.wait_timeout(Duration::from_secs(1)).is_some());
        assert!(registry.stopped());
        assert!(!io.current());
        assert!(handle.admit_original(stamp).is_err());
        assert!(manager.try_acquire(std::slice::from_ref(&writer)).is_err());
        drop(io);
        drop(manager.try_acquire(&[writer]).unwrap());
        watcher.shutdown().unwrap();
    }
}
