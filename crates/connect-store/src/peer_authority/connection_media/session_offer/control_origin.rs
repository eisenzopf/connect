//! Correlate an End or selection receipt with the signed physical connection.
//! This remains readable by the pending command after its worker has retired.
//! It neither reserves the worker nor substitutes for a live control check.
use super::*;
use crate::ControlOrigin;

impl PreparedControl {
    pub fn reference(&self) -> Result<ControlOrigin> {
        self.origin().control_reference()
    }
}

impl NativeMediaOrigin {
    pub(super) fn control_reference(&self) -> Result<ControlOrigin> {
        let origin = self;
        let active = origin.session_active().ok_or_else(Error::forbidden)?;
        let connection = &active.view.connection;
        let predecessor = match &origin.attempt {
            NativeMediaAdmission::Session(_) if connection.generation == 1 => None,
            NativeMediaAdmission::Runtime(runtime)
                if active.topology_floor.get().is_some()
                    && connection.generation > 1
                    && connection.revision == 2 =>
            {
                Some(runtime.activated.predecessor().to_owned())
            }
            _ => return Err(Error::forbidden()),
        };
        if connection.connection_id != origin.connection_id()
            || connection.endpoint_id != origin.bound_endpoint()
            || connection.generation != origin.generation()
            || connection.participant_id != origin.participant_id()
            || connection.membership_epoch != origin.membership_epoch()
            || active.record != origin.offer_record_id()
        {
            return Err(Error::forbidden());
        }
        Ok(ControlOrigin {
            record_id: active.record.clone(),
            connection_id: connection.connection_id.clone(),
            generation: connection.generation,
            revision: connection.revision.max(1),
            endpoint_id: connection.endpoint_id.clone(),
            device_id: active.view.device_id.clone(),
            predecessor,
            participant_id: connection.participant_id.clone(),
            membership_epoch: connection.membership_epoch,
        })
    }
}
