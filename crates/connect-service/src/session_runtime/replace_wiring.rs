//! Wiring of the runtime-owned replace path into the canonical runtime
//! (step B): one durable handle per process, start-up recovery before the
//! owner admits, and the owner started with [`RoutedCarriers`].
//!
//! Order at start-up: [`open_and_recover`] runs while the canonical runtime
//! is built (before any Session owner exists), then [`start_owner`] starts
//! the owner on the service's tokio runtime with the recovery's re-holds
//! applied before the first admission.
use super::durable_binding::DurableBinding;
use super::replace::{custody::Lost, decisions::Snapshot as Decisions};
use super::replace::{CapacityBudgets, FreshAuthority, ReplaceCarriers, Replacer};
use super::replace_recovery::{recover_settled, Recovered};
use super::routed_carriers::RoutedCarriers;
use super::{SessionRuntime, ShadowCarriers};
use crate::canonical_consultation::live::LiveConsultations;
use connect_durable as durable;
use connect_media::replace::{MediaEffect, MediaReports};
use connect_session_runtime::capacity::Budget;
use connect_session_runtime::{SlotRef, TenantId};
use connect_store::Store;
use std::sync::{Arc, OnceLock, Weak};
use tokio_util::sync::CancellationToken;

pub(crate) use super::replace::adapter::ServiceMedia;
pub(crate) type ServiceReplacer = Replacer<DurableBinding, ServiceMedia>;

/// Late media effects go back to the carriers once they exist.
#[derive(Default)]
struct LateReports(OnceLock<Weak<ReplaceCarriers<DurableBinding, ServiceMedia>>>);

impl MediaReports for LateReports {
    fn report(&self, slot: SlotRef, effects: Vec<MediaEffect>) {
        if let Some(carriers) = self.0.get().and_then(Weak::upgrade) {
            carriers.report(slot, effects);
        }
    }
}

/// The one fresh durable permission check at the switch.
struct StoreFreshAuthority(Arc<Store>);

impl FreshAuthority for StoreFreshAuthority {
    fn still_authorized(&self, credential: &str) -> bool {
        self.0.revalidate(credential).is_ok()
    }
}

/// Receipts use the durable writer's resident counters. The installation
/// ledger accounts for cross-service journal use. It can refuse early,
/// while the ordered writer always checks and owns the actual hold.
struct ServiceBudgets {
    durable: Arc<durable::Durable>,
    journal: u64,
    receipts: u64,
    room: Box<dyn Fn() -> Option<u64> + Send + Sync>,
}

impl CapacityBudgets for ServiceBudgets {
    fn journal_room(&self) -> Option<u64> {
        (self.room)()
    }

    fn budgets(&self, _tenant: &TenantId) -> (Budget, Budget) {
        let counters = self.durable.counters();
        (
            Budget {
                limit: self.journal,
                consumed: 0,
                other: 0,
            },
            Budget {
                limit: self.receipts,
                consumed: u64::try_from(counters.live_operations).unwrap_or(u64::MAX),
                other: 0,
            },
        )
    }
}

/// Wall time in Unix milliseconds, the unit of `expires_at`.
fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

/// Open the process's one durable handle and load the installed membership
/// catalog (boundary entry 1). Runs once while the canonical runtime is
/// built, before any owner admits. Close-outs follow in [`recover`], after the
/// Session writer is bound. Async work runs on a private current-thread
/// runtime in a scoped thread, so this works whether or not the caller is
/// inside tokio.
pub(crate) fn open(
    store: &Arc<Store>,
) -> Result<
    (
        Arc<durable::Durable>,
        Arc<super::membership_journal::Catalog>,
    ),
    durable::Error,
> {
    store
        .verify_durable_bindings()
        .map_err(|_| durable::Error::Storage)?;
    let durable = Arc::new(super::durable_open::open_for_store(store, false)?);
    let membership = scoped(|| async {
        store
            .prepare_runtime_identities(&durable)
            .map_err(|_| durable::Error::Storage)?;
        super::membership_journal::Catalog::load_installed(
            &durable,
            store.limits().operation_receipts,
        )
        .await
    })?;
    Ok((durable, Arc::new(membership)))
}

/// Close out what an earlier process left unfinished. A close-out journals
/// to its room's current members, which only the bound Session writer can
/// resolve, so this runs after `bind_session_writer` and before any intake.
pub(crate) fn recover(
    store: &Arc<Store>,
    durable: &Arc<durable::Durable>,
    decisions: Decisions,
) -> Result<Recovered, durable::Error> {
    let recovered = scoped(|| recover_settled(durable, store.clone(), decisions, now_ms()))?;
    if !recovered.closed.is_empty() {
        tracing::info!(
            target: "connect_service::replace",
            closed = recovered.closed.len(),
            effects = recovered.effects,
            reheld = recovered.rehold.len(),
            pending_teardowns = recovered.teardown.len(),
            "Start-up recovery closed unfinished operations"
        );
    }
    Ok(recovered)
}

/// [`open`] then [`recover`], for tests whose Store has no bound writer.
#[cfg(test)]
pub(crate) fn open_and_recover(
    store: &Arc<Store>,
) -> Result<(Arc<durable::Durable>, Recovered), durable::Error> {
    let (durable, membership) = open(store)?;
    let mut recovered = recover(store, &durable, membership.decisions.clone())?;
    recovered.membership = membership;
    Ok((durable, recovered))
}

fn scoped<T: Send, F: std::future::Future<Output = Result<T, durable::Error>>>(
    work: impl FnOnce() -> F + Send,
) -> Result<T, durable::Error> {
    std::thread::scope(|scope| {
        scope
            .spawn(|| {
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .map_err(|_| durable::Error::Storage)?
                    .block_on(work())
            })
            .join()
            .map_err(|_| durable::Error::Storage)?
    })
}

type Ledger =
    connect_session_runtime::capacity::CapacityLedger<connect_session_runtime::OriginalId>;

/// What earlier runtimes still hold: journal units, and the lost telephone
/// moves that a person may release.
#[derive(Default)]
pub(crate) struct RecoveredCapacity {
    pub(crate) ledger: Ledger,
    lost: Lost,
}

impl RecoveredCapacity {
    pub(crate) fn with_lost(self, lost: Lost) -> Self {
        Self { lost, ..self }
    }
}

/// Build before starting the media workers. A corrupt or duplicate recovery
/// entry must never leave a partially charged owner accepting new work.
pub(crate) fn recovered_capacity(
    entries: Vec<connect_session_runtime::recovery::Rehold>,
) -> Result<RecoveredCapacity, durable::Error> {
    let mut ledger = Ledger::new();
    for entry in entries {
        ledger
            .rehold(entry.original, entry.tenant, entry.kind)
            .map_err(|_| durable::Error::Invalid("inconsistent recovered reservation"))?;
    }
    Ok(RecoveredCapacity {
        ledger,
        ..Default::default()
    })
}

/// Start the Session owner with the replace path routed in. Call on the
/// service's tokio runtime; re-holds are applied before the owner exists.
pub(crate) fn start_owner(
    model: crate::RuntimeModel,
    store: Arc<Store>,
    durable: Arc<durable::Durable>,
    rehold: RecoveredCapacity,
    catalog: Arc<super::membership_journal::Catalog>,
    end_holds: Arc<super::ending::EndHolds>,
    consultations: LiveConsultations,
    stop: CancellationToken,
) -> (Arc<SessionRuntime>, Arc<ServiceReplacer>) {
    let limits = store.limits();
    let participants = limits.participants;
    let budgets = Arc::new(ServiceBudgets {
        durable: durable.clone(),
        journal: limits.journal_events,
        room: store.device_journal_room(),
        receipts: limits.operation_receipts,
    });
    let runtime = tokio::runtime::Handle::current();
    let sink = Arc::new(DurableBinding::new(
        durable.clone(),
        store.clone(),
        runtime.clone(),
    ));
    // Late effects (MediaReports) come back to the carriers once C1–C4
    // hand the reporter to their paths.
    let reports = Arc::new(LateReports::default());
    let media = Arc::new(ServiceMedia::default());
    let fresh = Arc::new(StoreFreshAuthority(store.clone()));
    let replace = ReplaceCarriers::new(sink, media.clone(), fresh, budgets, runtime);
    let _ = reports.0.set(Arc::downgrade(&replace));
    replace.install_capacity(rehold.ledger);
    replace.install_decisions(
        catalog.decisions.clone(),
        limits.operation_receipts,
        rehold.lost,
    );
    let carriers = Arc::new(RoutedCarriers {
        replace: replace.clone(),
        shadow: Arc::new(ShadowCarriers::default()),
        consultations,
    });
    let owner = SessionRuntime::with_model(model, 32, 1024, carriers, stop, end_holds);
    // Both paths use a single ordered writer, shard directory and tick.
    // Install before exposing either carrier or accepting a command.
    let holds = owner.end_holds.clone();
    let stopping = owner.stop.clone();
    owner
        .membership
        .get_or_init(|| super::membership_journal::Writer {
            views: {
                let views = super::membership_journal::projection::Views::default();
                views.set_limits(&store.limits());
                let ledger = Arc::downgrade(&store);
                views.set_ledger(move |charge| {
                    // Nothing here can be refused: it gives promises back
                    // or uses them. The next restart recounts the journal.
                    if let Some(store) = ledger.upgrade() {
                        if let Err(error) = store.adjust_session_capacity(charge) {
                            tracing::error!(
                                ?charge,
                                code = %error.code,
                                "A Session's capacity change was not applied; the ledger keeps its count until the next restart recounts the journal"
                            );
                        }
                    }
                });
                views.seed(&catalog);
                Arc::new(views)
            },
            host: Arc::new(super::membership_journal::host::Host::new(&store, &owner)),
            delivery: Default::default(),
            catalog,
            bindings: Default::default(),
            runtime: owner.runtime.clone(),
            journal: durable,
            clock: owner.clock,
            gate: Arc::new(move |session, publish| {
                if stopping.is_cancelled() {
                    return Err(connect_session_runtime::membership::Refusal::Unavailable);
                }
                holds.publish_membership(session, publish)
            }),
            limits: connect_session_runtime::membership::SessionLimits {
                participants,
                reconnect_grace_ms: store.session_reconnect_grace_ms().unwrap_or_default(),
                originals: owner.receipt_capacity,
                ..Default::default()
            },
        });
    let replacer = Arc::new(Replacer::new(owner.clone(), replace));
    media.install(&replacer);
    (owner, replacer)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_service_opens_once_recovers_and_starts_the_routed_owner() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.sqlite3");
        let world = super::super::durable_open::TestStore::create(&path);
        let store = world.store.clone();
        let (durable, recovered) = open_and_recover(&store).unwrap();
        store.bind_session_writer(&durable).unwrap();
        assert!(recovered.closed.is_empty());
        assert!(recovered.rehold.is_empty());
        let stop = CancellationToken::new();
        let same_journal = durable.clone();
        let (owner, replacer) = start_owner(
            crate::RuntimeModel::compiled(),
            store.clone(),
            durable,
            recovered_capacity(recovered.rehold).unwrap(),
            recovered.membership,
            crate::session_runtime::ending::EndHolds::new(recovered.unresolved_ends.clone()),
            Default::default(),
            stop.clone(),
        );
        assert!(Arc::ptr_eq(&owner, replacer.owner()));
        let writer = owner.membership.get().unwrap();
        assert!(Arc::ptr_eq(&writer.runtime, &owner.runtime));
        assert!(Arc::ptr_eq(&writer.journal, &same_journal));
        assert_eq!(writer.limits.participants, store.limits().participants);
        assert_eq!(writer.clock, owner.clock);
        super::super::membership_journal::tests::exercise_owner(writer, &world).await;
        stop.cancel();
    }
}
