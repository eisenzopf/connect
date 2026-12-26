//! Exact historical replacement cleanup after public Session generation fencing.
use super::*;
mod fair_admission;

struct Gone(String, u64);
impl crate::NativeOfferRuntimeObservation for Gone {
    fn observe(&self) -> crate::Result<crate::NativeOfferObservation> {
        Ok(crate::NativeOfferObservation::Retired {
            runtime_connection_id: self.0.clone(),
            generation: self.1,
        })
    }
}

fn installed(
    m: &Movement,
) -> (
    crate::NativeReplacementCommitted,
    Arc<crate::NativeMediaOrigin>,
) {
    let capture = super::activation_barrier::captured(m);
    let origin =
        m.f.store
            .project_native_replacement_committed(&capture, &MetadataOnlyInstalled)
            .unwrap();
    (capture, origin)
}

fn state(m: &Movement, origin: &crate::NativeMediaOrigin) -> (String, u64, bool) {
    m.f.store
        .connection()
        .unwrap()
        .query_row(
            "SELECT c.state,c.generation,l.retired FROM connections c
         JOIN native_connection_lifetimes l ON l.connection_id=c.id
         AND l.operation_record_id=?2
         WHERE c.id=?1",
            params![origin.connection_id(), origin.offer_record_id()],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .unwrap()
}
