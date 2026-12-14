//! The committed offer already published its durable connection_ready event.
//! Flow is a physical observation for this installation only. A Session
//! origin has no legacy connections row, and a retried hint must not create
//! one or duplicate the delivery. Session appearance is projected separately.
use super::*;

impl Active {
    pub(in crate::peer_authority::connection_media) fn record_flow(
        self: &Arc<Self>,
        store: &Store,
        origin: &NativeMediaOrigin,
        read: &NativeMediaRead,
        observation: &dyn NativeConnectionFlowObservation,
        fact: NativeConnectionFlowFact,
    ) -> Result<NativeConnectionFlowFact> {
        let target = read.target();
        if !Arc::ptr_eq(&current_owner(store, origin)?, &read.owner)
            || !store.authority_covers(read.interval(), &self.scopes)
            || read.source().is_some()
            || !target
                .session_lifetime
                .0
                .as_ref()
                .is_some_and(|issued| issued.ptr_eq(&Arc::downgrade(self)))
            || target.runtime_connection_id != origin.runtime_connection_id()
            || target.connection.generation != origin.generation()
            || target.connection.state != "ready"
            || self.phase.load(Ordering::Acquire) != READY
            || observation.observe()? != fact
            || !read.current()
        {
            return Err(Error::forbidden());
        }
        // Core may have switched a stream before the control writer confirms
        // its new revision. Let the listener derive a fresh observation.
        if self.revision()? != fact.stream_revision {
            return Err(Error::new("authority-busy", "Stream revision changed"));
        }
        let original = self.first_flow.get_or_init(|| Box::new(fact));
        if !read.current() {
            return Err(Error::forbidden());
        }
        Ok(original.as_ref().clone())
    }
}
