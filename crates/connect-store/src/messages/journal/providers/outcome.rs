//! The dispatch state and the monotonic receipt shown to an observer differ.
//! A claim already displays Unknown but has no provider outcome. Only a
//! recorded uncertainty makes the original eligible for a status inspection.
use super::*;
use connect_orchestration::{
    typed::message_delivery::{self as delivery, Event, MessageDelivery},
    Effect,
};

impl Progress {
    /// Used before staging and again when installing the exact journal fact
    /// (including replay). No attempt, status request or second append here.
    pub(super) fn outcome(&self, job: &Job, correlated: bool) -> Result<DeliveryState> {
        use DeliveryState::*;
        let reported = self.observation.as_ref().map(|o| o.rank);
        let candidate = match (self.state.as_str(), reported) {
            ("sending", None) => return Ok(Unknown), // claim or admission only
            ("delivered", None | Some(Delivered)) | ("completed", Some(Delivered)) => {
                return Ok(Delivered); // receipt observation and commit use rule::Advance
            }
            ("accepted" | "completed", None | Some(Accepted)) => Accepted,
            ("uncertain", None | Some(Unknown)) => Unknown,
            ("failed", None | Some(Failed)) | ("cancelled", None) => Failed,
            _ => return Err(Error::storage()),
        };
        // The connector projection already resolved duplicate, older and
        // reconciliation evidence. Learning that an uncertain send was
        // accepted is a status update, never another provider submission.
        let from = match job.state.as_str() {
            "pending" | "sending" => MessageDelivery::Queued,
            "accepted" | "completed" if candidate != Accepted => MessageDelivery::Submitted,
            "uncertain" if candidate == Failed => MessageDelivery::Unknown,
            "accepted" | "completed" | "uncertain" | "delivered" | "failed" => {
                return Ok(candidate)
            }
            _ => return Err(Error::storage()),
        };
        // A completion of the original claim or an accepted connector
        // observation is the submission witness. A local cancellation can
        // prove non-issue only before admission. An expired wait cannot.
        let guards = delivery::GuardValues {
            event_custody_matches_fact_custody: correlated,
            event_applied_witness: job.claim.is_some()
                && matches!(self.state.as_str(), "accepted" | "completed"),
            event_definitely_not_applied: (self.state == "failed"
                && (reported == Some(Failed)
                    || matches!(job.state.as_str(), "pending" | "sending")))
                || (self.state == "cancelled" && !job.admitted),
            ..Default::default()
        };
        let event = match candidate {
            Accepted => Event::ProviderSubmitted,
            Unknown => Event::ProviderUncertain,
            Failed => Event::ProviderNoDelivery,
            _ => return Err(Error::storage()),
        };
        let (next, row) = delivery::step(
            delivery::State {
                message_delivery: from,
            },
            event,
            &guards,
        )
        .map_err(storage)?;
        match (row.id, next.message_delivery, row.effects) {
            ("ORCH-RECEIPT/provider.submitted", MessageDelivery::Submitted, []) => Ok(Accepted),
            // Index this exact original for the existing, explicitly authorized
            // read-only status pass. A copy of the installation cannot read it.
            (
                "ORCH-RECEIPT/provider.uncertain",
                MessageDelivery::Unknown,
                [Effect::ExecutorInspectOriginalProviderRef],
            ) => Ok(Unknown),
            // The failure is recorded by this same signed progress fact.
            (
                "ORCH-RECEIPT/provider.no-delivery",
                MessageDelivery::Failed,
                [Effect::JournalRecordProviderFailure],
            ) => Ok(Failed),
            _ => Err(Error::storage()),
        }
    }
}
