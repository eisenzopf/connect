//! Who and what the server knows, over the application HTTP operations:
//! addresses, a peer's capabilities, routes, provider deliveries, health.
//! One request for one call.
use super::*;
pub use crate::ServerHealth;
use connect_protocol::{
    events::{ObservationPage, ObservationQuery},
    provisioning::EndpointTransport,
    routing::{
        FailoverPolicy, ParticipantRoute, ParticipantRouteRequest, ReachabilityPolicy,
        RouteDirection, RouteMedium, RoutePurpose,
    },
    BrowserBinding, Capabilities, Identity, Operation as ApplicationCommand, Outcome,
    ProviderDelivery,
};

/// Which route to a participant is asked for. `failover` has no default:
/// the caller chooses. Without `reachability` the server's default applies.
#[derive(Clone, Debug)]
pub struct RouteParticipant {
    pub purpose: RoutePurpose,
    pub direction: RouteDirection,
    pub media: Vec<RouteMedium>,
    pub transports: Vec<EndpointTransport>,
    pub preferred_device_id: Option<DeviceId>,
    pub failover: FailoverPolicy,
    pub reachability: Option<ReachabilityPolicy>,
}
/// The Conversation and Session a browser binding is asked for, if any.
#[derive(Clone, Debug, Default)]
pub struct BrowserBindingScope {
    pub conversation_id: Option<ConversationId>,
    pub session_id: Option<SessionId>,
}
/// What the providers of a Conversation reported about their deliveries.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProviderStatus {
    pub deliveries: Vec<ProviderDelivery>,
}

impl Client {
    pub async fn resolve(&self, address: &str, options: RequestOptions) -> Result<Identity> {
        let operation = ApplicationCommand::Resolve {
            address: address.into(),
        };
        self.application_read(operation, options, |outcome| match outcome {
            Outcome::Identity(value) => Some(value),
            _ => None,
        })
        .await
    }
    /// What the peer at `address` can do, optionally inside one Conversation.
    /// `Client::capabilities` is another thing: what this package can do.
    pub async fn capabilities_of(
        &self,
        address: &str,
        conversation_id: Option<ConversationId>,
        options: RequestOptions,
    ) -> Result<Capabilities> {
        let operation = ApplicationCommand::Capabilities {
            address: address.into(),
            conversation_id: conversation_id.map(String::from),
        };
        self.application_read(operation, options, |outcome| match outcome {
            Outcome::Capabilities(value) => Some(value),
            _ => None,
        })
        .await
    }
    pub async fn browser_binding(
        &self,
        input: BrowserBindingScope,
        options: RequestOptions,
    ) -> Result<BrowserBinding> {
        let operation = ApplicationCommand::BrowserBinding {
            conversation_id: input.conversation_id.map(String::from),
            session_id: input.session_id.map(String::from),
        };
        self.application_read(operation, options, |outcome| match outcome {
            Outcome::BrowserBinding(value) => Some(value),
            _ => None,
        })
        .await
    }
    pub async fn health(&self, options: RequestOptions) -> Result<ServerHealth> {
        self.application_read(
            ApplicationCommand::Health {},
            options,
            |outcome| match outcome {
                Outcome::Health {
                    installation_id,
                    schema,
                    profile,
                    readiness,
                    operational,
                } => Some(ServerHealth {
                    installation_id,
                    schema,
                    profile,
                    readiness,
                    operational,
                }),
                _ => None,
            },
        )
        .await
    }
}
impl Conversation {
    pub async fn provider_status(&self, options: RequestOptions) -> Result<ProviderStatus> {
        let operation = ApplicationCommand::ProviderStatus {
            conversation_id: self.id().as_str().into(),
        };
        self.client()
            .application_read(operation, options, |outcome| match outcome {
                Outcome::ProviderStatus { deliveries } => Some(ProviderStatus { deliveries }),
                _ => None,
            })
            .await
    }
}
impl Participant {
    pub async fn route(
        &self,
        input: RouteParticipant,
        options: RequestOptions,
    ) -> Result<ParticipantRoute> {
        let operation = ApplicationCommand::ParticipantRoute {
            request: ParticipantRouteRequest {
                conversation_id: self.conversation_id().as_str().into(),
                participant_id: self.id().as_str().into(),
                purpose: input.purpose,
                direction: input.direction,
                media: input.media,
                transports: input.transports,
                preferred_device_id: input.preferred_device_id.map(String::from),
                failover: input.failover,
                // Absent means the server's default, which is this type's own.
                reachability: input.reachability.unwrap_or_default(),
            },
        };
        self.client()
            .application_read(operation, options, |outcome| match outcome {
                Outcome::ParticipantRoute(value) => Some(value),
                _ => None,
            })
            .await
    }
}
impl Session {
    /// One page of the Session's observations. The server holds `wait_ms`.
    pub async fn observations(
        &self,
        query: ObservationQuery,
        options: RequestOptions,
    ) -> Result<ObservationPage> {
        if std::time::Duration::from_millis(query.wait_ms.into()) >= options.timeout {
            return Err(application_calls::invalid_read());
        }
        let operation = ApplicationCommand::SessionObservations {
            conversation_id: self.conversation_id().as_str().into(),
            session_id: self.id().as_str().into(),
            query,
        };
        self.client()
            .application_read(operation, options, |outcome| match outcome {
                Outcome::SessionObservations(value) => Some(value),
                _ => None,
            })
            .await
    }
}
