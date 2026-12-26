//! Fresh public and isolated offers consume the final signed grant. No caller-supplied
//! metadata or separate preparation receipt chooses the journal address.
use super::*;
use crate::connection_control::private_consultation::session::{self, Audience};
use crate::peer_authority::connection_media::session_owned;
use crate::{Actor, VerifiedEndpoint};
use connect_protocol::connection_control::OfferIntent;

pub(in crate::peer_authority) struct Issuer {
    pub(in crate::peer_authority) actor: Actor,
    session: bool,
    tenant: String,
    keys: Option<(i64, i64)>,
    public_key: Vec<u8>,
    pub(in crate::peer_authority) direct: Option<DirectSignature>,
}

/// Values not already sealed into the origin, endpoint and active actor.
/// Capture before any caller receives the publicly readable grant fields.
#[derive(Clone)]
pub(in crate::peer_authority) struct DirectSignature {
    pub installation: String,
    pub issued: i64,
    pub algorithm: connect_protocol::provisioning::SigningAlgorithm,
    pub not_before: i64,
    pub expires: i64,
}

fn ordinary(intent: &OfferIntent) -> bool {
    [
        "replacement_preparation",
        "private_consultation",
        "handoff_preparation",
    ]
    .iter()
    .all(|name| intent.offer.get(*name).is_none())
}

impl PeerAuthorityGuard {
    /// Whether a public or isolated offer was admitted by the Session owner.
    /// This is classification only. The exact command and current grant
    /// remain mandatory for planning, dispatch and replay.
    pub fn admitted_session_offer(&self) -> bool {
        self.offer_issuer
            .as_ref()
            .is_some_and(|issuer| issuer.session)
    }
}

impl Issuer {
    pub(in crate::peer_authority) fn session_route(
        store: &Store,
        intent: &OfferIntent,
    ) -> Result<bool> {
        Ok(intent.offer.get("replacement_preparation").is_none()
            && intent
                .endpoint_transport()
                .is_ok_and(|transport| session_owned(&transport))
            && store
                .require_runtime_owner()?
                .session_writer
                .get()
                .is_some())
    }

    pub(in crate::peer_authority) fn capture(
        request: &PeerAuthorityRequest,
        metadata: &CredentialMetadata,
        key: &PeerSigningKey,
        session: bool,
    ) -> Option<Box<Self>> {
        let PeerCommand::NativeConnectionOffer(intent) = &request.command else {
            return None;
        };
        (ordinary(intent) || (session && intent.offer.get("replacement_preparation").is_none()))
            .then(|| {
                Box::new(Self {
                    session,
                    actor: metadata.actor.clone(),
                    tenant: metadata.tenant_id.clone(),
                    keys: metadata.durable_keys,
                    public_key: key.public_key.clone(),
                    direct: (request.credentials.len() == 1
                        && metadata.enrollment.is_none()
                        && metadata.user_authorization.is_none())
                    .then(|| DirectSignature {
                        installation: metadata.installation_id.clone(),
                        issued: metadata.issued_at,
                        algorithm: key.algorithm,
                        not_before: key.not_before,
                        expires: key.expires_at,
                    }),
                })
            })
    }
}

pub(crate) struct Plan {
    pub(in crate::peer_authority) presence: Arc<crate::runtime_membership::Presence>,
    pub(in crate::peer_authority) endpoint: Arc<VerifiedEndpoint>,
    pub(in crate::peer_authority) credentials: RuntimeCredentialWitness,
    pub(in crate::peer_authority) controller: Option<RuntimeCredentialWitness>,
    pub(in crate::peer_authority) generation: crate::runtime_membership::Generation,
    pub(in crate::peer_authority) public_key: Vec<u8>,
    pub(super) memberships: Arc<[(String, u64)]>,
    pub(super) once_public: Arc<[(String, u64)]>,
    pub(super) reconnect_deadline: Option<i64>,
}

impl PreparedOffer {
    pub fn session_tenant(&self) -> Result<&str> {
        match &self.preparation {
            PreparedSource::Session(plan) => Ok(&plan.endpoint.tenant),
            _ => Err(Error::forbidden()),
        }
    }

    /// The signed scope grant must still be held. Endpoint selection for a new
    /// operation must stay unique until acceptance. After acceptance the exact
    /// prepared endpoint, not a newly provisioned sibling, owns the negotiation.
    pub fn check_session_admission(&self, store: &Store, proof: &PeerAuthorityGuard) -> Result<()> {
        let PreparedSource::Session(plan) = &self.preparation else {
            return Err(Error::forbidden());
        };
        let current = proof.runtime_offer_witness().ok_or_else(Error::forbidden)?;
        if !current.current_in(store)
            || !plan.credentials.same_admission(&current)
            || !plan.generation.current()
            || !plan.credentials.current()
            || plan
                .controller
                .as_ref()
                .is_some_and(|pin| !pin.current_in(store))
            || proof.expires_at() < self.expires_at
            || !self.installation.ptr_eq(&Arc::downgrade(&proof._owner))
            || !matches!(&proof.request.command,PeerCommand::NativeConnectionOffer(intent) if intent == &self.intent)
        {
            return Err(Error::forbidden());
        }
        // A reconnect never extends a deadline. A live owner publishes a
        // new plan generation after a confirmed reconnection.
        if plan
            .reconnect_deadline
            .is_some_and(crate::session_reconnect::expired)
        {
            return Err(Error::new("conflict", "Session reconnect grace expired"));
        }
        let endpoint = &plan.endpoint;
        let selected = store.endpoint_directory()?.native(
            &endpoint.tenant,
            &endpoint.identity,
            &endpoint.device,
            &endpoint.transport,
        )?;
        if !Arc::ptr_eq(endpoint, &selected) || !plan.generation.current() || !current.current() {
            return Err(Error::forbidden());
        }
        Ok(())
    }
}

impl Store {
    /// Plan one *fresh* operation after the service has resolved same-ID
    /// history. No physical effect, journal acceptance, or name reservation
    /// happens here. The caller must preserve the grant until publication.
    pub fn plan_session_offer(
        &self,
        credential: &str,
        proof: &PeerAuthorityGuard,
    ) -> Result<PreparedOffer> {
        let owner = self.require_runtime_owner()?;
        let PeerCommand::NativeConnectionOffer(wire) = &proof.request.command else {
            return Err(Error::forbidden());
        };
        let issuer = proof.offer_issuer.as_deref().ok_or_else(Error::forbidden)?;
        let credentials = proof.runtime_offer_witness().ok_or_else(Error::forbidden)?;
        if !Arc::ptr_eq(&owner, &proof._owner)
            || !credentials.current_in(self)
            || proof.request.credentials.last().map(String::as_str) != Some(credential)
            || issuer.keys.is_none()
            || (!issuer.session && !ordinary(wire))
            || wire.offer.get("replacement_preparation").is_some()
        {
            return Err(Error::forbidden());
        }
        let mut intent = wire.clone();
        intent.normalize()?;
        if intent != *wire || intent.expected_revision.is_some_and(|rev| rev != 0) {
            return Err(Error::new(
                "conflict",
                "Connection intent or revision conflicts",
            ));
        }
        let (pid, epoch) = proof.native_member().ok_or_else(Error::forbidden)?;
        let device = &proof.request.device;
        let audience = if issuer.session {
            session::audience(self, &issuer.actor, &issuer.tenant, &device.id, &intent)?
        } else {
            Audience::Public
        };
        let member = owner.memberships.prepare_scoped_offer(
            &issuer.actor,
            &issuer.tenant,
            &intent,
            pid,
            epoch,
            &audience,
        )?;
        let (private_consultation, handoff_preparation, controller) = match audience {
            Audience::Public => (None, false, None),
            Audience::Private(ctx, pin) => (Some(ctx.record), false, Some(pin)),
            Audience::Target => (None, true, None),
        };
        let transport = intent.endpoint_transport()?;
        let endpoint = self.endpoint_directory()?.native(
            &issuer.tenant,
            &issuer.actor.identity_id,
            &device.id,
            &transport,
        )?;
        if endpoint.device_kind != device.kind || endpoint.device_platform != device.platform {
            return Err(Error::forbidden());
        }
        crate::connection_control::check_profile(
            &intent,
            &member.session.session,
            &endpoint.capabilities,
            &member.accepted,
        )?;
        let mut endpoint_capabilities = endpoint.capabilities.clone();
        if private_consultation.is_some() || handoff_preparation {
            endpoint_capabilities.retain(|cap| cap == "audio");
        }
        let view = PeerConnectionProjection {
            session_lifetime: Default::default(),
            connection: PreparedConnection {
                connection_id: intent.connection_id.clone(),
                conversation_id: intent.conversation_id.clone(),
                session_id: intent.session_id.clone(),
                participant_id: pid.into(),
                membership_epoch: epoch,
                endpoint_id: endpoint.id.clone(),
                generation: 1,
                revision: 0,
                state: "preparing".into(),
            },
            session: member.session,
            runtime_connection_id: format!("conn_{}", uuid::Uuid::new_v4().simple()),
            device_id: device.id.clone(),
            endpoint_address: endpoint.address.clone(),
            endpoint_transport: transport,
            endpoint_capabilities,
            accepted_capabilities: member.accepted.as_ref().clone(),
            presence_role: member.presence_role,
            offer: intent.offer.clone(),
            private_consultation,
            handoff_preparation,
            publication_suspended: false,
        };
        let prepared = PreparedOffer {
            preparation: PreparedSource::Session(Box::new(Plan {
                endpoint,
                credentials,
                controller,
                generation: member.generation,
                presence: member.presence,
                memberships: member.memberships,
                once_public: member.once_public,
                reconnect_deadline: member.reconnect_deadline,
                public_key: issuer.public_key.clone(),
            })),
            view,
            intent,
            recipients: member.subjects,
            installation: Arc::downgrade(&owner),
            keys: issuer.keys,
            expires_at: proof.expires_at(),
        };
        prepared.check_session_admission(self, proof)?;
        Ok(prepared)
    }
}
