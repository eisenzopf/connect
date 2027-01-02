//! Published availability over the application HTTP operations.
//! One request for one call.
use super::*;
use connect_protocol::{Availability, AvailabilityState, Operation as ApplicationCommand, Outcome};

/// The caller's own availability until `expires_at`, with an optional route hint.
#[derive(Clone, Debug)]
pub struct SetAvailability {
    pub state: AvailabilityState,
    pub preferred_route: Option<String>,
    pub expires_at: i64,
}

fn availability(outcome: Outcome) -> Option<Availability> {
    match outcome {
        Outcome::Availability(value) => Some(value),
        _ => None,
    }
}

impl Client {
    pub async fn set_availability(
        &self,
        input: SetAvailability,
        options: MutationOptions,
    ) -> Result<Availability> {
        self.application_change(
            options,
            |request_id| ApplicationCommand::AvailabilitySet {
                request_id,
                state: input.state,
                preferred_route: input.preferred_route,
                expires_at: input.expires_at,
            },
            availability,
        )
        .await
    }
    pub async fn availability(
        &self,
        identity_id: IdentityId,
        options: RequestOptions,
    ) -> Result<Availability> {
        let operation = ApplicationCommand::AvailabilityGet {
            identity_id: identity_id.into(),
        };
        self.application_read(operation, options, availability)
            .await
    }
}
