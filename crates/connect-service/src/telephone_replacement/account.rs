//! Immutable outbound route facts captured before host intake. A call still
//! needs an exact verified endpoint, participant and independent controller.
use super::*;
use connect_media::replace::live::LiveRoute;
use connect_protocol::provisioning::EndpointTransport;
use connect_store::{AuthorityWait, RuntimeCredentialWitness, Store, VerifiedEndpoint};
use rvoip_core::AuthenticatedPrincipal;
use std::time::Duration;

pub(crate) struct Account {
    pub(crate) route: Arc<TelephoneReplacementRoute>,
    pub(crate) principal: AuthenticatedPrincipal,
    pub(crate) witness: RuntimeCredentialWitness,
    tenant: String,
    /// The account's own `stream.subscribe`: may its telephone hear the call?
    may_listen: bool,
    authority: LiveRoute,
}

impl Account {
    pub(super) fn install(store: &Store, route: TelephoneReplacementRoute) -> Result<Arc<Self>> {
        let wait = AuthorityWait::new(Duration::from_secs(2));
        let (meta, witness) = store.observe_runtime_telephone_route(&route.credential_id, &wait)?;
        let principal =
            crate::authentication::canonical_principal(&meta).map_err(|_| Error::forbidden())?;
        let actor = meta.actor;
        // Preserve Actor::permits (wildcard operations) and permits_recipient
        // (the account's own identity is also a permitted recipient).
        actor.require("sip_dial")?;
        let may_listen = actor.permits("stream.subscribe");
        let authority = LiveRoute {
            route_ref: route.policy.route_reference.clone(),
            credential_id: actor.credential_id,
            credential_scopes: vec!["sip_dial".into()],
            recipients: actor
                .scope
                .recipients
                .into_iter()
                .chain([actor.identity_id.clone()])
                .collect(),
            identity_id: actor.identity_id,
            target_secret_ref: None,
            expires_at: actor.expires_at,
            sip_authority: route.policy.sip_authority.clone(),
        };
        Ok(Arc::new(Self {
            route: Arc::new(route),
            principal,
            witness,
            tenant: meta.tenant_id,
            may_listen,
            authority,
        }))
    }

    pub(crate) fn bind(
        &self,
        store: &Store,
        endpoint: &VerifiedEndpoint,
        retained_identity: &str,
    ) -> Result<LiveRoute> {
        let mut bound = self.authority.clone();
        bound.target_secret_ref = endpoint.secret_ref.clone();
        // Refused before any dial: a moved call is always audible.
        if !self.may_listen
            || endpoint.withdrawn()
            || endpoint.transport != EndpointTransport::Telephone
            || endpoint.tenant != self.tenant
            || endpoint.route_owner != bound.identity_id
            || !self.witness.current_in(store)
            || !bound.authorizes_transfer_at(chrono::Utc::now().timestamp())
            || !bound.permits_recipient(&endpoint.identity)
            || !bound.permits_recipient(retained_identity)
        {
            return Err(Error::forbidden());
        }
        Ok(bound)
    }
}

impl Runtime {
    pub(crate) fn telephone_account(
        &self,
        reference: &str,
    ) -> Result<(Arc<SipAdapter>, Arc<Account>)> {
        let installed = self.telephone.lock().map_err(|_| Error::storage())?;
        let installed = installed.as_ref().ok_or_else(|| {
            Error::new(
                "unsupported-media-profile",
                "Telephone replacement is not configured",
            )
        })?;
        let account = installed
            .routes
            .get(reference)
            .cloned()
            .ok_or_else(Error::forbidden)?;
        Ok((installed.adapter.clone(), account))
    }
}
