// Pure test rendezvous inside the genuine authorized snapshot transaction.
// No callback or extra work exists in ordinary builds.
thread_local! {
    static DISCOVERED: std::cell::RefCell<Option<Box<dyn FnOnce()>>> = Default::default();
    static PROBE: std::cell::RefCell<Option<Box<dyn FnOnce()>>> = Default::default();
    static BEFORE_VALIDATION: std::cell::RefCell<Option<Box<dyn FnOnce()>>> = Default::default();
}
pub(crate) fn checkpoint() {
    let probe = PROBE.with(|slot| slot.borrow_mut().take());
    if let Some(probe) = probe {
        probe();
    }
}
pub(crate) fn with_checkpoint<T>(probe: impl FnOnce() + 'static, body: impl FnOnce() -> T) -> T {
    run_with(&PROBE, probe, body)
}

// A privately rendered page can still fail its final authorization. This
// probe never exposes a successor token or inserts an entry itself.
pub(crate) fn before_validation() {
    let probe = BEFORE_VALIDATION.with(|slot| slot.borrow_mut().take());
    if let Some(probe) = probe {
        probe();
    }
}

pub(crate) fn with_before_validation<T>(
    probe: impl FnOnce() + 'static,
    body: impl FnOnce() -> T,
) -> T {
    run_with(&BEFORE_VALIDATION, probe, body)
}

type Hook = std::thread::LocalKey<std::cell::RefCell<Option<Box<dyn FnOnce()>>>>;

fn run_with<T>(hook: &'static Hook, probe: impl FnOnce() + 'static, body: impl FnOnce() -> T) -> T {
    struct Reset(&'static Hook);
    impl Drop for Reset {
        fn drop(&mut self) {
            self.0.with(|slot| {
                slot.borrow_mut().take();
            });
        }
    }
    hook.with(|slot| {
        let mut slot = slot.borrow_mut();
        assert!(slot.is_none());
        *slot = Some(Box::new(probe));
    });
    let _reset = Reset(hook);
    body()
}

// Test-only insertion rendezvous. The owned snapshot ID is internal evidence,
// never permission; no callback exists in ordinary builds.
thread_local! {
    static CACHE_PROBE: std::cell::RefCell<Option<Box<dyn FnOnce(&str)>>> = Default::default();
}
pub(crate) fn cache_inserted(id: &str) {
    let probe = CACHE_PROBE.with(|slot| slot.borrow_mut().take());
    if let Some(probe) = probe {
        probe(id);
    }
}
pub(crate) fn with_cache_inserted<T>(
    probe: impl FnOnce(&str) + 'static,
    body: impl FnOnce() -> T,
) -> T {
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            CACHE_PROBE.with(|slot| {
                slot.borrow_mut().take();
            });
        }
    }
    CACHE_PROBE.with(|slot| {
        let mut slot = slot.borrow_mut();
        assert!(slot.is_none());
        *slot = Some(Box::new(probe));
    });
    let _reset = Reset;
    body()
}

pub(crate) fn discovered() {
    if let Some(probe) = DISCOVERED.take() {
        probe();
    }
}

pub(crate) fn with_discovery<T>(probe: impl FnOnce() + 'static, body: impl FnOnce() -> T) -> T {
    run_with(&DISCOVERED, probe, body)
}

// Mounted snapshot sources are indexed in Rust. SQL tracing alone cannot
// distinguish avoiding the read from accidentally repeating it.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct SourceReads {
    pub(crate) rosters: usize,
    pub(crate) owners: usize,
    pub(crate) operations: usize,
    pub(crate) receipts: usize,
}
thread_local! {
    static SOURCES: std::cell::Cell<SourceReads> = std::cell::Cell::new(SourceReads::default());
}
pub(crate) fn source_read(record: impl FnOnce(&mut SourceReads)) {
    let mut reads = SOURCES.get();
    record(&mut reads);
    SOURCES.set(reads);
}
pub(crate) fn take_reads() -> SourceReads {
    SOURCES.take()
}
