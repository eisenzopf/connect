//! Real Store transactions with deliberately controlled runtime observations.
//! These guards are NOT native/Core/F/decoded evidence or Service qualification.
use super::*;
use connect_protocol::transitions::OperationState;

struct Gone(String, u64);
impl crate::NativeOfferRuntimeObservation for Gone {
    fn observe(&self) -> crate::Result<crate::NativeOfferObservation> {
        Ok(crate::NativeOfferObservation::Retired {
            runtime_connection_id: self.0.clone(),
            generation: self.1,
        })
    }
}

#[path = "runtime_issuer/uncertain_start.rs"]
mod uncertain_start;
