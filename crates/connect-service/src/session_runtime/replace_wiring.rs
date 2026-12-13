//! Wiring of the runtime-owned replace path into the canonical runtime
//! (step B): one durable handle per process, start-up recovery before the
//! owner admits, and the owner started with [`RoutedCarriers`].
//!
//! Order at start-up: [`open_and_recover`] runs while the canonical runtime
//! is built (before any Session owner exists), then [`start_owner`] starts
//! the owner on the service's tokio runtime with the recovery's re-holds
//! applied before the first admission.
use super::durable_binding::DurableBinding;
use super::replace::{CapacityBudgets, FreshAuthority, ReplaceCarriers, Replacer};
use super::replace_recovery::{recover_unfinished, Recovered, Teardown};
use super::replace_telephone::{LegHost, RvoipTelephone, TelephoneLegs};
use super::routed_carriers::RoutedCarriers;
use super::{SessionRuntime, ShadowCarriers};
use connect_durable as durable;
use connect_media::replace::{MediaEffect, MediaReports, OwnerEvent, ReplaceLive, ReplaceMedia};
use connect_session_runtime::capacity::Budget;
use connect_session_runtime::{CutPlan, Effect, SlotRef, TenantId};
use connect_store::Store;
use std::sync::{Arc, OnceLock, Weak};
use tokio_util::sync::CancellationToken;

/// The media path until C1–C4 land in connect-media: it returns no effect,
/// so nothing is prepared or sent. No handler submits to the [`Replacer`]
/// before step D, so service paths never reach it.
pub(crate) struct UnwiredMedia;

impl ReplaceMedia for UnwiredMedia {
    fn media(&self, _: SlotRef, _: Effect, _: &ReplaceLive) -> Vec<MediaEffect> {
        Vec::new()
    }
    fn cut(&self, _: SlotRef, _: CutPlan, _: &ReplaceLive) -> Vec<MediaEffect> {
        Vec::new()
    }
    fn notice(&self, _: SlotRef, _: Effect, _: &ReplaceLive) -> Vec<MediaEffect> {
        Vec::new()
    }
    fn event(&self, _: SlotRef, _: OwnerEvent, _: &ReplaceLive) -> Vec<MediaEffect> {
        Vec::new()
    }
}

/// The service's media path: telephone replaces go to their C4 leg over
/// the SIP stack (E-d); every other replace to the native path.
pub(crate) struct ServiceMedia {
    pub(crate) native: UnwiredMedia,
    pub(crate) telephone: Arc<TelephoneLegs<RvoipTelephone>>,
}

impl ReplaceMedia for ServiceMedia {
    fn media(&self, slot: SlotRef, effect: Effect, live: &ReplaceLive) -> Vec<MediaEffect> {
        match effect {
            Effect::Prepare { .. } if self.telephone.claims(live) => self.telephone.prepare(live),
            _ if self.telephone.holds(&live.original) => Vec::new(),
            effect => self.native.media(slot, effect, live),
        }
    }
    fn cut(&self, slot: SlotRef, plan: CutPlan, live: &ReplaceLive) -> Vec<MediaEffect> {
        if self.telephone.holds(&live.original) {
            return self.telephone.cut(live);
        }
        self.native.cut(slot, plan, live)
    }
    fn notice(&self, slot: SlotRef, effect: Effect, live: &ReplaceLive) -> Vec<MediaEffect> {
        self.native.notice(slot, effect, live)
    }
    fn event(&self, slot: SlotRef, event: OwnerEvent, live: &ReplaceLive) -> Vec<MediaEffect> {
        if self.telephone.holds(&live.original) {
            return self.telephone.event(live, &event);
        }
        self.native.event(slot, event, live)
    }
    fn settle(
        &self,
        slot: SlotRef,
        state: &connect_session_runtime::ReceiptState,
        live: &ReplaceLive,
    ) -> Option<Vec<MediaEffect>> {
        if self.telephone.holds(&live.original) {
            return self.telephone.settle(live, state);
        }
        self.native.settle(slot, state, live)
    }
}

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

/// Budgets from the installation limits; receipts consumed from the durable
/// writer's in-memory counters (no read). The journal still lives in
/// connect-store (boundary entry 6), so its consumed count is the Store's
/// and is enforced there until the journal moves.
struct ServiceBudgets {
    durable: Arc<durable::Durable>,
    journal: u64,
    receipts: u64,
}

impl CapacityBudgets for ServiceBudgets {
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

/// Open the process's one durable handle and close out what an earlier
/// process left unfinished (boundary entry 1). Runs once while the canonical
/// runtime is built, before any owner admits. The recovery future runs on a
/// private current-thread runtime in a scoped thread, so this works whether
/// or not the caller is inside tokio.
pub(crate) fn open_and_recover(
    store: &Store,
) -> Result<(Arc<durable::Durable>, Recovered), durable::Error> {
    let durable = Arc::new(super::durable_open::open(store.path(), false)?);
    let recovered = std::thread::scope(|scope| {
        scope
            .spawn(|| {
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .map_err(|_| durable::Error::Storage)?
                    .block_on(async {
                        let recovered = recover_unfinished(&durable, now_ms()).await?;
                        // Finished-but-unjournaled operations and close-outs.
                        let paid = super::durable_binding::pay_owed(&durable, store).await?;
                        if paid > 0 {
                            tracing::info!(target: "connect_service::replace", paid, "Start-up replayed owed journal entries");
                        }
                        Ok::<_, durable::Error>(recovered)
                    })
            })
            .join()
            .map_err(|_| durable::Error::Storage)?
    })?;
    if !recovered.closed.is_empty() || recovered.skipped > 0 {
        tracing::info!(
            target: "connect_service::replace",
            closed = recovered.closed.len(),
            effects = recovered.effects,
            reheld = recovered.rehold.len(),
            skipped = recovered.skipped,
            "Start-up recovery closed unfinished operations"
        );
    }
    Ok((durable, recovered))
}

/// Start the Session owner with the replace path routed in. Call on the
/// service's tokio runtime; re-holds are applied before the owner exists.
pub(crate) fn start_owner(
    store: Arc<Store>,
    durable: Arc<durable::Durable>,
    rehold: &[connect_session_runtime::recovery::Rehold],
    teardown: &[Teardown],
    stop: CancellationToken,
) -> (Arc<SessionRuntime>, Arc<ServiceReplacer>) {
    let limits = store.limits();
    let budgets = Arc::new(ServiceBudgets {
        durable: durable.clone(),
        journal: limits.journal_events,
        receipts: limits.operation_receipts,
    });
    let sink = Arc::new(DurableBinding::new(
        durable,
        store.clone(),
        tokio::runtime::Handle::current(),
    ));
    // Late effects (MediaReports) come back to the carriers once C1–C4
    // hand the reporter to their paths.
    let reports = Arc::new(LateReports::default());
    let telephone = TelephoneLegs::new(Arc::new(RvoipTelephone));
    let media = Arc::new(ServiceMedia {
        native: UnwiredMedia,
        telephone: telephone.clone(),
    });
    let fresh = Arc::new(StoreFreshAuthority(store));
    let replace = ReplaceCarriers::new(sink, media, fresh, budgets);
    let _ = reports.0.set(Arc::downgrade(&replace));
    let host: Arc<dyn LegHost> = replace.clone();
    telephone.set_host(Arc::downgrade(&host));
    // D4: begun dials an earlier process left are torn down by Call-ID,
    // never redialed.
    telephone.recovered(teardown);
    if let Err(error) = replace.rehold(rehold) {
        // Capacity that cannot be held again stays owed to its deadline;
        // new admissions are checked against what was held.
        tracing::warn!(target: "connect_service::replace", ?error, "Start-up re-hold incomplete");
    }
    let carriers = Arc::new(RoutedCarriers {
        replace: replace.clone(),
        shadow: Arc::new(ShadowCarriers::default()),
    });
    let owner = SessionRuntime::start(32, 1024, carriers, stop);
    let replacer = Arc::new(Replacer::new(owner.clone(), replace));
    (owner, replacer)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_service_opens_once_recovers_and_starts_the_routed_owner() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.sqlite3");
        let store =
            Arc::new(Store::initialize(&path, connect_protocol::Limits::default()).unwrap());
        let (durable, recovered) = open_and_recover(&store).unwrap();
        assert!(recovered.closed.is_empty());
        assert!(recovered.rehold.is_empty());
        let stop = CancellationToken::new();
        let (owner, replacer) = start_owner(
            store.clone(),
            durable,
            &recovered.rehold,
            &recovered.teardown,
            stop.clone(),
        );
        assert!(Arc::ptr_eq(&owner, replacer.owner()));
        stop.cancel();
    }
}
