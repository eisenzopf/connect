//! Retain the exact observed revision with the offer. This is only a
//! publication veto and grants neither media nor further journal access.
use super::*;
use connect_protocol::membership::MemberView;

impl Offered {
    pub(super) fn observe(origin: &Arc<NativeMediaOrigin>, active: &Active) -> Result<Self> {
        let state = active.control.lock().map_err(|_| Error::storage())?;
        Ok(Self {
            origin: origin.clone(),
            revision: active.revision()?,
            capture: state.capture.clone(),
        })
    }

    pub(super) fn capabilities(
        &self,
        flow: &NativeConnectionFlowFact,
    ) -> Option<serde_json::Value> {
        if flow.stream_revision > self.revision {
            return None;
        }
        match &self.capture {
            Some(capture) if capture.revision > flow.stream_revision => {
                capture.capabilities.clone()
            }
            _ => Some(flow.negotiated_capabilities.clone()),
        }
    }

    pub(crate) fn covers(&self, audience: &[MemberView]) -> bool {
        let Some(offer) = self
            .origin
            .session_active()
            .and_then(|a| a.audience.offer())
        else {
            return false;
        };
        audience.iter().any(|m| {
            m.participant_id == self.origin.participant_id()
                && m.membership_epoch == self.origin.membership_epoch()
        }) && audience.iter().all(|m| offer.addressed_to(m))
    }

    pub(crate) fn current(&self) -> bool {
        let Some(active) = self.origin.session_active() else {
            return false;
        };
        self.origin.current_session_attachment().ok() == Some(true)
            && active.control.lock().is_ok_and(|state| {
                active.revision().ok() == Some(self.revision)
                    && match (&self.capture, &state.capture) {
                        (None, None) => true,
                        (Some(a), Some(b)) => Arc::ptr_eq(a, b),
                        _ => false,
                    }
            })
    }
}
