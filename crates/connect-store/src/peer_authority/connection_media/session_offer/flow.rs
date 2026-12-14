//! The committed offer already published its durable connection_ready event.
//! Flow is a physical observation for this installation only. A Session
//! origin has no legacy connections row, and a retried hint must not create
//! one or duplicate the delivery. Only the Session lifecycle events commit
//! through the existing durable journal before this observation is visible.
use super::*;
use crate::session_lifecycle::{Offered, ReadyConnection};
mod snapshot;
use connect_protocol::events::SessionActiveConnection;

impl NativeMediaOrigin {
    pub(in crate::peer_authority::connection_media) fn current_session_attachment(
        &self,
    ) -> Result<bool> {
        let Some(active) = self.session_active() else {
            return Ok(false);
        };
        if !active.current() || active.phase.load(Ordering::Acquire) != READY {
            return Ok(false);
        }
        if !active.presence.active() {
            return Err(Error::new("authority-busy", "Session presence is changing"));
        }
        Ok(true)
    }
}

impl Store {
    /// Include the observed input of this transaction without installing a
    /// tentative fact that another caller could subsequently mistake for one.
    pub(crate) fn observed_session_offers(
        &self,
        cid: &str,
        sid: &str,
        proposal: Option<(&NativeMediaOrigin, &NativeConnectionFlowFact)>,
    ) -> Result<Vec<(Offered, ReadyConnection)>> {
        crate::authority_facts::used_process_state();
        let mut ready = Vec::new();
        let mut matched = proposal.is_none();
        for origin in self.session_origins(cid, sid)? {
            let NativeMediaAdmission::Session(active) = &origin.attempt else {
                continue;
            };
            if !origin.current_session_attachment()? {
                continue;
            }
            let flow = if let Some((_, fact)) = proposal.filter(|(candidate, _)| {
                candidate
                    .session_active()
                    .is_some_and(|issued| Arc::ptr_eq(issued, active))
            }) {
                matched = true;
                fact
            } else if let Some(first) = active.first_flow.get() {
                first.as_ref()
            } else {
                continue;
            };
            let offer = Offered::observe(&origin, active)?;
            let Some(capabilities) = offer.capabilities(flow) else {
                continue;
            };
            ready.push((
                offer,
                ReadyConnection {
                    connection: SessionActiveConnection {
                        connid: origin.connection_id().into(),
                        participant_id: origin.participant_id().into(),
                        transport: active.view.endpoint_transport.as_str().into(),
                    },
                    epoch: origin.membership_epoch(),
                    observed_at_millis: flow.observed_at_millis,
                    capabilities,
                    expires_at: active.credentials.deadline(),
                },
            ));
        }
        if !matched {
            return Err(Error::forbidden());
        }
        ready.sort_by(|a, b| a.1.connection.connid.cmp(&b.1.connection.connid));
        Ok(ready)
    }
}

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
        if let Some(first) = self.first_flow.get() {
            return Ok(first.as_ref().clone());
        }
        // Serialize the first observation with other lifecycle producers.
        // Advisory replay never waits on the writer or repeats the journal.
        let mut writer = store.try_connection()?;
        if let Some(first) = self.first_flow.get() {
            return Ok(first.as_ref().clone());
        }
        let tx = writer
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        let audience = self.audience.offer().ok_or_else(Error::forbidden)?;
        if !audience.addressed_to(&target.session.actor) || !read.current() {
            return Err(Error::forbidden());
        }
        let appearance = read.owner.session_offers.appearance(origin)?;
        crate::session_lifecycle::activate_observed(&tx, store, origin, &fact)?;
        crate::session_participant_lifecycle::session_joined(
            &tx,
            store,
            origin,
            &fact,
            target,
            audience,
            (appearance.id(), appearance.joined()),
        )?;
        crate::session_reconnect::connected(&tx, origin.session_id())?;
        if !read.current() || self.revision()? != fact.stream_revision {
            return Err(Error::new(
                "authority-busy",
                "Flow changed during observation",
            ));
        }
        tx.commit().map_err(|_| Error::storage())?;
        appearance.committed();
        self.first_flow
            .set(Box::new(fact.clone()))
            .map_err(|_| Error::storage())?;
        Ok(fact)
    }
}
