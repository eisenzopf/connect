//! Explicit actual native assistant destination and its current public audience.
use super::*;
use crate::runtime_membership::Generation;
use serde_json::Value;
mod admission;
mod provider;
mod ready;
pub use provider::{
    AssistantContextFailure, AssistantProviderApplied, AssistantProviderAttempt,
    AssistantProviderClosed, AssistantProviderContext, AssistantProviderCreated,
    AssistantProviderEnd, AssistantProviderExport, AssistantProviderInitialization,
    AssistantProviderMediaRoute, AssistantProviderRead, AssistantProviderRejected,
    AssistantProviderTiming, AssistantProviderUpdate, AssistantProviderUpdateApplied,
    AssistantProviderUpdateExport, AssistantProviderUpdateRejected, AssistantProviderUpdateStatus,
};
pub(crate) use ready::register as register_assistant_ready;

/// One bounded current interval for a server-owned assistant export. The JSON
/// is data, not a future grant. Retain this read through the exact bounded IO;
/// the host must separately bind/capture its actual provider attempt and receipt.
pub struct NativeAssistantContextRead {
    native: NativeMediaRead,
    origin: NativeMediaOrigin,
    credential: String,
    endpoint_id: String,
    json: String,
    endpoint: Value,
    audience: Vec<(String, String, u64)>,
    group: Generation,
    routing: Option<(
        crate::DiscoveryRuntime,
        connect_protocol::routing::ReachabilityPolicy,
    )>,
}
impl std::fmt::Debug for NativeAssistantContextRead {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("NativeAssistantContextRead(redacted)")
    }
}
impl NativeAssistantContextRead {
    pub fn current(&self) -> bool {
        self.native.current()
    }
    pub fn expires_at(&self) -> i64 {
        self.native.expires_at()
    }
    pub fn target(&self) -> &PeerConnectionProjection {
        self.native.target()
    }
    pub fn context_json(&self) -> Result<&str> {
        if !self.current() {
            return Err(Error::forbidden());
        }
        Ok(&self.json)
    }
    pub fn provider_endpoint(&self) -> Result<&Value> {
        if !self.current() {
            return Err(Error::forbidden());
        }
        Ok(&self.endpoint)
    }
    pub fn audience(&self) -> &[(String, String, u64)] {
        &self.audience
    }
}

fn check_route(
    store: &Store,
    c: &Connection,
    origin: &NativeMediaOrigin,
    actor: &crate::Actor,
    endpoint: &Value,
    endpoint_id: &str,
    routing: &(
        crate::DiscoveryRuntime,
        connect_protocol::routing::ReachabilityPolicy,
    ),
) -> Result<()> {
    use connect_protocol::{provisioning::EndpointTransport, routing::*};
    let selected = crate::participant_routes::resolve(
        c,
        actor,
        ParticipantRouteRequest {
            conversation_id: origin.conversation_id().into(),
            participant_id: origin.participant_id().into(),
            purpose: RoutePurpose::Session,
            direction: RouteDirection::Incoming,
            media: vec![RouteMedium::Audio],
            transports: vec![EndpointTransport::VapiVoice],
            preferred_device_id: endpoint["device_id"].as_str().map(str::to_owned),
            failover: FailoverPolicy::None,
            reachability: routing.1,
        },
        &routing.0,
        store,
    )?;
    if matches!(
        selected.reason,
        RouteReason::Selected | RouteReason::AttemptAllowed
    ) && selected.selected.as_ref().map(|s| s.endpoint_id.as_str()) == Some(endpoint_id)
    {
        return Ok(());
    }
    let own = selected
        .candidates
        .iter()
        .find(|candidate| candidate.endpoint_id == endpoint_id)
        .map(|candidate| candidate.reason);
    // This server is the far end of an Endpoint it hosts, so nothing outside
    // can observe that Endpoint. Its binding stands for the observation. This
    // names the one bound Endpoint and makes no other Endpoint eligible.
    if binding_stands_for_observation(
        own,
        selected.selected.is_none(),
        routing.0.endpoints.assistant_binding(endpoint_id).is_some(),
    ) {
        return Ok(());
    }
    // "Unconfigured" also names a host without the provider's profile or
    // secret reference. Only a hosted Endpoint that lacks nothing but a route
    // is told as not assigned.
    let endpoints = &routing.0.endpoints;
    let hosted = endpoints.supports(&EndpointTransport::VapiVoice, &[RouteMedium::Audio])
        == Some(true)
        && endpoints.has_secret(
            &EndpointTransport::VapiVoice,
            endpoint["secret_ref"].as_str(),
        )
        && (!endpoints.restricts_assistants()
            || endpoints.assistant_binding(endpoint_id).is_some());
    let (code, message) = route_refusal(own, hosted);
    Err(Error::new(code, message))
}

/// The binding replaces one thing only: the observation. `Unknown` is the
/// reason of a candidate that passed every other check (verification,
/// capability, profile, secret reference, route, permission and consent are
/// judged before reachability), so any other reason stays a refusal.
fn binding_stands_for_observation(
    own: Option<connect_protocol::routing::RouteReason>,
    nothing_selected: bool,
    bound: bool,
) -> bool {
    own == Some(connect_protocol::routing::RouteReason::Unknown) && nothing_selected && bound
}

/// Why the assistant's own Endpoint was not chosen, as a closed word. The
/// word names the kind of cause and never a right that somebody lacks.
fn route_refusal(
    own: Option<connect_protocol::routing::RouteReason>,
    hosted: bool,
) -> (&'static str, &'static str) {
    use connect_protocol::routing::RouteReason::*;
    match own {
        Some(Unconfigured) if hosted => (
            "assistant-not-assigned",
            "No route gives this Conversation the assistant",
        ),
        Some(Unknown | Offline | Busy) => (
            "reachability-refused",
            "Connect's reachability policy refused the assistant endpoint before the provider was asked",
        ),
        _ => (
            "endpoint-unavailable",
            "Configured assistant endpoint is not currently eligible",
        ),
    }
}

#[cfg(test)]
mod route_refusal_tests {
    use super::route_refusal;
    use connect_protocol::routing::RouteReason::*;

    #[test]
    fn no_route_and_reachability_have_different_words() {
        assert_eq!(
            route_refusal(Some(Unconfigured), true).0,
            "assistant-not-assigned"
        );
        for reason in [Unknown, Offline, Busy] {
            for hosted in [true, false] {
                assert_eq!(
                    route_refusal(Some(reason), hosted).0,
                    "reachability-refused"
                );
            }
        }
    }

    #[test]
    fn a_host_without_the_providers_profile_is_not_told_as_unassigned() {
        assert_eq!(
            route_refusal(Some(Unconfigured), false).0,
            "endpoint-unavailable"
        );
    }

    #[test]
    fn a_binding_replaces_the_observation_and_no_other_prerequisite() {
        use super::binding_stands_for_observation as stands;
        assert!(stands(Some(Unknown), true, true));
        assert!(!stands(Some(Unknown), true, false), "no binding");
        assert!(!stands(Some(Unknown), false, true), "another choice");
        for reason in [
            Selected,
            AttemptAllowed,
            Ambiguous,
            NoEndpoint,
            Unverified,
            UnsupportedCapability,
            Unconfigured,
            PermissionRequired,
            ConsentRequired,
            Offline,
            Busy,
            PrerequisitesMissing,
        ] {
            assert!(!stands(Some(reason), true, true), "{reason:?}");
        }
        assert!(!stands(None, true, true));
    }

    #[test]
    fn a_missing_right_is_never_named() {
        for reason in [
            None,
            Some(PermissionRequired),
            Some(ConsentRequired),
            Some(Ambiguous),
            Some(NoEndpoint),
            Some(Unverified),
            Some(UnsupportedCapability),
            Some(PrerequisitesMissing),
        ] {
            for hosted in [true, false] {
                assert_eq!(route_refusal(reason, hosted).0, "endpoint-unavailable");
            }
        }
    }
}

struct Facts {
    view: PeerConnectionProjection,
    scopes: Vec<AuthorityScope>,
    expires: i64,
    actor: crate::Actor,
    delegate: crate::Actor,
    endpoint: Value,
    audience: Vec<(String, String, u64)>,
    /// Ends when somebody joins or leaves after `audience` was read.
    group: Generation,
}
/// A live connection's grants name only its own dependencies. Memory is read
/// from, and transcripts are published to, the whole Conversation, so an
/// assistant holds its record and every member as well.
fn assistant_facts(
    store: &Store,
    c: &Connection,
    origin: &NativeMediaOrigin,
) -> Result<(PeerConnectionProjection, Vec<AuthorityScope>, i64)> {
    let (view, mut scopes, expires) = facts(store, c, origin)?;
    scopes.extend(crate::authority_admission::conversation_scopes(
        c,
        origin.conversation_id(),
        AuthorityMode::Read,
    )?);
    Ok((view, AuthorityScope::merged(&scopes)?, expires))
}
/// One short read of the current facts.
fn resolve(
    store: &Store,
    c: &Connection,
    origin: &NativeMediaOrigin,
    context: &str,
    endpoint: &str,
) -> Result<Facts> {
    let mut facts = resolve_installed(store, c, origin, context, endpoint)?;
    facts.expires = facts.expires.min(crate::now() + 5);
    Ok(facts)
}
/// The same facts with only their own deadlines. The caller must be told of
/// every change to them.
fn resolve_installed(
    store: &Store,
    c: &Connection,
    origin: &NativeMediaOrigin,
    context: &str,
    endpoint: &str,
) -> Result<Facts> {
    let (view, scopes, mut expires) = assistant_facts(store, c, origin)?;
    let actor = crate::identity::actor_from_connection(c, context)?;
    let delegate = store.native_media_route_actor(c, origin)?;
    actor.require("context_view")?;
    delegate.require("context_view")?;
    let cid = origin.conversation_id();
    crate::conversations::authorized_conversation(c, &actor, cid)?;
    crate::audience::require(
        c,
        &actor,
        cid,
        connect_protocol::membership::ContentKind::Session,
        origin.session_id(),
    )?;
    // Private physical destinations require their exact consultation purpose,
    // creation and memory lifecycle. This public path never borrows that grant.
    let private: bool = c
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM issued_native_consultation_legs WHERE connection_id=?1)",
            [origin.connection_id()],
            |r| r.get(0),
        )
        .map_err(|_| Error::storage())?;
    if private {
        return Err(Error::new(
            "private-context-required",
            "Use the Connection-bound private provider context",
        ));
    }
    crate::runtime_membership::adapters::ready(c, cid, origin.session_id())?;
    // Taken first, so that nobody can join unseen after this read.
    let group = crate::runtime_membership::adapters::audience(c, origin.session_id())?;
    let mut audience = crate::runtime_membership::adapters::roster(c, origin.session_id())?
        .into_iter()
        .map(|m| (m.identity, m.participant, m.epoch))
        .collect::<Vec<_>>();
    use crate::connection_control::handoff_preparation::{handed_audience, observation_audience};
    let eligible = match observation_audience(c, origin.connection_id())? {
        Some(prepared) => Some(prepared),
        // An assistant that gave a call away and listens on writes down what
        // the others say. Only the people of that handoff may read it.
        None => handed_audience(c, origin.session_id(), origin.runtime_connection_id())?,
    };
    if let Some(eligible) = eligible {
        audience.retain(|(_, pid, epoch)| eligible.contains(&(pid.clone(), *epoch)));
    }
    if !audience.iter().any(|(id, _, _)| id == &actor.identity_id)
        || !audience.iter().any(|(id, pid, epoch)| {
            id == &delegate.identity_id
                && pid == origin.participant_id()
                && *epoch == origin.membership_epoch()
        })
        || audience
            .iter()
            .any(|(id, _, _)| !actor.permits_recipient(id) || !delegate.permits_recipient(id))
    {
        return Err(Error::forbidden());
    }
    let ai: bool = c.query_row("SELECT p.kind='ai' AND i.kind='ai' FROM participants p JOIN identities i ON i.id=p.identity_id WHERE p.participant_id=?1 AND p.membership_epoch=?2 AND p.identity_id=?3",params![origin.participant_id(),origin.membership_epoch(),delegate.identity_id], |r|r.get(0)).map_err(|_|Error::forbidden())?;
    if !ai {
        return Err(Error::new(
            "unsupported-media-profile",
            "Assistant context requires an AI Participant",
        ));
    }
    let endpoint: Value = if let Some(e) =
        crate::connection_control::preparation::endpoint(c, endpoint)?
    {
        if e.device.identity != delegate.identity_id
            || e.transport.as_str() != "vapi-voice"
            || !e.capabilities.iter().any(|cap| cap == "audio")
            || e.secret_ref.is_none()
        {
            return Err(Error::forbidden());
        }
        serde_json::json!({"id":e.id,"revision":e.revision,"address":e.address,"secret_ref":e.secret_ref,
            "device_id":e.device.spec.id,"device_kind":e.device.spec.kind,"device_platform":e.device.spec.platform})
    } else {
        c.query_row("SELECT e.id,e.revision,e.address,e.secret_ref,e.device_id,d.kind,d.platform FROM endpoints e JOIN devices d ON d.id=e.device_id AND d.identity_id=e.identity_id AND d.revoked=0 WHERE e.id=?1 AND e.identity_id=?2 AND e.transport='vapi-voice' AND e.verification_state='verified' AND e.secret_ref IS NOT NULL AND EXISTS(SELECT 1 FROM json_each(e.capabilities_json) WHERE value='audio')",params![endpoint,delegate.identity_id],|r|Ok(serde_json::json!({"id":r.get::<_,String>(0)?,"revision":r.get::<_,u64>(1)?,"address":r.get::<_,String>(2)?,"secret_ref":r.get::<_,String>(3)?,"device_id":r.get::<_,String>(4)?,"device_kind":r.get::<_,String>(5)?,"device_platform":r.get::<_,String>(6)?}))).map_err(|_|Error::forbidden())?
    };
    expires = expires.min(actor.expires_at).min(delegate.expires_at);
    Ok(Facts {
        view,
        scopes,
        expires,
        actor,
        delegate,
        endpoint,
        audience,
        group,
    })
}
impl Store {
    /// Initial public assistant admission through the same current endpoint
    /// policy used by participant routing. The actual native read holds the
    /// Conversation/Identity scopes while routing rechecks its dependencies.
    /// Unknown reachability is allowed only by explicit protected host policy.
    pub fn try_routed_native_assistant_context_read(
        &self,
        target: &NativeMediaOrigin,
        context_credential: &str,
        provider_endpoint: &str,
        runtime: &crate::DiscoveryRuntime,
        reachability: connect_protocol::routing::ReachabilityPolicy,
    ) -> Result<NativeAssistantContextRead> {
        self.routed_native_assistant_context_read(
            target,
            context_credential,
            provider_endpoint,
            runtime,
            reachability,
            None,
        )
    }

    /// Owned setup may wait for a local writer or reader to release. Use a
    /// single cutoff for both sides of admission, including SQL contention.
    pub fn routed_native_assistant_context_read(
        &self,
        target: &NativeMediaOrigin,
        context_credential: &str,
        provider_endpoint: &str,
        runtime: &crate::DiscoveryRuntime,
        reachability: connect_protocol::routing::ReachabilityPolicy,
        wait: Option<&crate::AuthorityWait>,
    ) -> Result<NativeAssistantContextRead> {
        self.native_assistant_context_read_at(
            target,
            context_credential,
            provider_endpoint,
            None,
            Some((runtime.clone(), reachability)),
            wait,
        )
    }
    /// The target is a Store-issued actual native incarnation, never the first
    /// Session invitee or an untrusted identity/endpoint supplied by a client.
    /// This read performs no provider IO or delivery acknowledgment.
    pub fn try_native_assistant_context_read(
        &self,
        target: &NativeMediaOrigin,
        context_credential: &str,
        provider_endpoint: &str,
    ) -> Result<NativeAssistantContextRead> {
        self.try_native_assistant_context_read_at(
            target,
            context_credential,
            provider_endpoint,
            None,
        )
    }
    fn try_native_assistant_context_read_at(
        &self,
        target: &NativeMediaOrigin,
        context_credential: &str,
        provider_endpoint: &str,
        through: Option<u64>,
    ) -> Result<NativeAssistantContextRead> {
        self.native_assistant_context_read_at(
            target,
            context_credential,
            provider_endpoint,
            through,
            None,
            None,
        )
    }
    fn native_assistant_context_read_at(
        &self,
        target: &NativeMediaOrigin,
        context_credential: &str,
        provider_endpoint: &str,
        through: Option<u64>,
        routing: Option<(
            crate::DiscoveryRuntime,
            connect_protocol::routing::ReachabilityPolicy,
        )>,
        wait: Option<&crate::AuthorityWait>,
    ) -> Result<NativeAssistantContextRead> {
        let connection = || match wait {
            Some(wait) => self.try_connection_with_wait(wait),
            None => self.assistant_connection(),
        };
        // Only the native footprint is needed before taking authority.
        // Resolve the context, audience and endpoint once under that guard.
        let needed = {
            let c = connection()?;
            assistant_facts(self, &c, target)?.1
        };
        let held = match wait {
            Some(wait) => self.acquire_authority(&needed, wait)?,
            None => self.assistant_authority(&needed)?,
        };
        let c = connection()?;
        let f = resolve(self, &c, target, context_credential, provider_endpoint)?;
        if !self.authority_covers(&held, &f.scopes) || crate::now() >= f.expires {
            return Err(Error::forbidden());
        }
        if let Some(ref route) = routing {
            check_route(
                self,
                &c,
                target,
                &f.actor,
                &f.endpoint,
                provider_endpoint,
                route,
            )?;
        }
        let context = crate::context::view_for_audience_scope_at(
            self,
            &c,
            &f.actor,
            target.conversation_id(),
            1000,
            Some(&f.delegate.identity_id),
            Some(&f.delegate),
            through,
            None,
            Some(&f.audience),
        )?;
        let json = serde_json::to_string(&context).map_err(|_| Error::storage())?;
        if json.len() > 65_536 {
            return Err(Error::new(
                "capacity-exceeded",
                "Assistant context exceeds its byte budget",
            ));
        }
        let read = NativeAssistantContextRead {
            origin: target.clone(),
            credential: context_credential.into(),
            endpoint_id: provider_endpoint.into(),
            native: NativeMediaRead {
                _live: None,
                _source_live: None,
                established: None,
                target: f.view,
                source: None,
                _scopes: held,
                owner: current_owner(self, target)?,
                expires_at: crate::records::context::deadline(&context)
                    .map_or(f.expires, |until| f.expires.min(until)),
                may_subscribe: subscription_permission(&c, target)?,
            },
            json,
            endpoint: f.endpoint,
            audience: f.audience,
            group: f.group,
            routing,
        };
        if !read.current() {
            return Err(Error::forbidden());
        }
        Ok(read)
    }
}
