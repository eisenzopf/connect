//! A restored copy shares its provider and carrier accounts with the original.
//! It takes no incoming calls until an operator says that the original is
//! stopped for good. Say so wherever the operator would look.
use connect_service::readiness::OperationalReadiness;
use connect_store::Store;

pub(crate) const REASON: &str = "restored-copy";
pub(crate) const NOTICE: &str = "This restored copy takes NO incoming phone calls. If the original no longer runs, incoming calls are being missed. To take over: stop and disable the original's service for good, stop this server, then run: connect provider-takeover --state <directory> --original-is-stopped";

/// Log and show that one way in for calls is closed. Browser calls and all
/// other work go on.
pub(crate) fn refuse(readiness: &OperationalReadiness, component: &'static str) {
    tracing::warn!(component, "{NOTICE}");
    readiness.refused(component, REASON);
}
/// Route calls and SIP legs carry no public reason, so tell the operator how
/// many of them wait for the original's outcome.
pub(crate) fn report_unfinished(store: &Store) {
    if let Ok(count @ 1..) = store.calls_of_another_copy() {
        tracing::warn!(
            count,
            "Unfinished phone calls and SIP legs were accepted by another copy of this installation. Their outcome is uncertain here"
        );
    }
}
