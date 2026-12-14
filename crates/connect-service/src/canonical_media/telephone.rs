//! A pending SIP move enters its actual Session before public media is
//! installed. The existing origin requirements still decide visibility.
use super::*;
use crate::initial_telephone::policy::Leg;
use crate::telephone_replacement::media::Policy as Replacement;

impl Policy {
    pub(crate) fn register_initial_telephone(&self, leg: &Arc<Leg>) -> ControlResult<()> {
        let id = leg.connection();
        if !std::ptr::eq(self, Arc::as_ptr(&leg.runtime()?.media))
            || self.entries.try_lock().map_err(denied)?.contains_key(&id)
            || self.replacement_target(&id)?.is_some()
        {
            return Err(StreamControlError::Authority);
        }
        let registration = {
            let other = self.telephone_targets.try_lock().map_err(denied)?;
            if other.occupied(&id) {
                return Err(StreamControlError::Authority);
            }
            telephone_directory::register(
                &self.initial_targets,
                id,
                &leg.signal.origin().source().session_id,
                leg,
                self.capacity,
            )
            .ok_or(StreamControlError::Authority)?
        };
        leg.registry
            .set(registration)
            .map_err(|_| StreamControlError::Authority)
    }

    pub(crate) fn register_telephone_target(
        &self,
        target: &Arc<Replacement>,
        session: &str,
    ) -> ControlResult<()> {
        let id = target.connection()?;
        if !std::ptr::eq(self, Arc::as_ptr(&target.base()?))
            || self.entries.try_lock().map_err(denied)?.contains_key(&id)
            || self.replacement_target(&id)?.is_some()
        {
            return Err(StreamControlError::Authority);
        }
        let registration = {
            let other = self.initial_targets.try_lock().map_err(denied)?;
            if other.occupied(&id) {
                return Err(StreamControlError::Authority);
            }
            telephone_directory::register(
                &self.telephone_targets,
                id,
                session,
                target,
                self.capacity,
            )
            .ok_or(StreamControlError::Authority)?
        };
        target
            .registry
            .set(registration)
            .map_err(|_| StreamControlError::Authority)
    }

    pub(crate) fn remove_initial_telephone(&self, leg: &Arc<Leg>) {
        if leg
            .registry
            .get()
            .is_some_and(TelephoneRegistration::remove)
        {
            self.remove_initial_rtp_member(&leg.connection(), leg);
        }
    }

    pub(crate) fn remove_telephone_target(&self, id: &ConnectionId, target: &Arc<Replacement>) {
        if target
            .registry
            .get()
            .is_some_and(TelephoneRegistration::remove)
        {
            self.remove_replacement_rtp_member(id, target);
        }
    }

    pub(crate) fn initial_target(&self, id: &ConnectionId) -> ControlResult<Option<Arc<Leg>>> {
        Ok(self.initial_targets.snapshot().map_err(denied)?.target(id))
    }

    pub(super) fn telephone_target(
        &self,
        id: &ConnectionId,
    ) -> ControlResult<Option<Arc<Replacement>>> {
        Ok(self
            .telephone_targets
            .snapshot()
            .map_err(denied)?
            .target(id))
    }

    pub(crate) fn initial_dtmf_targets(
        &self,
        source: &connect_store::NativeMediaOrigin,
    ) -> ControlResult<Vec<Arc<Leg>>> {
        let targets = self
            .initial_targets
            .try_lock()
            .map_err(denied)?
            .session(source.session_id());
        Ok(targets
            .owners()
            .filter(|leg| {
                let s = leg.signal.origin().source();
                leg.dtmf_registration.get().is_some()
                    && !leg.cancel.is_cancelled()
                    && s.conversation_id == source.conversation_id()
                    && s.session_id == source.session_id()
                    && s.target.participant_id != source.participant_id()
            })
            .collect())
    }

    pub(crate) fn established_dtmf_targets(
        &self,
        source: &connect_store::NativeMediaOrigin,
    ) -> ControlResult<Vec<Arc<Replacement>>> {
        let targets = self
            .telephone_targets
            .try_lock()
            .map_err(denied)?
            .session(source.session_id());
        Ok(targets
            .owners()
            .filter(|policy| {
                policy.established_signal_current()
                    && policy.established_origin().is_some_and(|origin| {
                        let s = origin.snapshot();
                        s.conversation_id == source.conversation_id()
                            && s.session_id == source.session_id()
                            && s.participant_id != source.participant_id()
                    })
            })
            .collect())
    }

    pub(crate) fn pending_telephone_projection_for(
        &self,
        session: &str,
        original: &connect_store::NativeOfferLease,
    ) -> Option<tokio_util::sync::CancellationToken> {
        let targets = self.telephone_targets.snapshot().ok()?.session(session);
        let pending = targets
            .owners()
            .find_map(|target| target.incumbent_projection_for(original));
        pending
    }
}
