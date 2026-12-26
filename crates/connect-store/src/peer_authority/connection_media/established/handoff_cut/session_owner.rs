//! Physical incarnation and revocation facts admitted when ownership moves to Rust.
use super::*;
use std::collections::BTreeMap;

struct Endpoint {
    origin: Arc<NativeMediaOrigin>,
    view: PeerConnectionProjection,
    actor: crate::Actor,
    scopes: Vec<AuthorityScope>,
    keys: BTreeSet<Key>,
    expiry: i64,
}

pub(crate) struct OwnerSealFacts {
    endpoints: BTreeMap<String, Endpoint>,
    owner: Arc<InstallationOwnership>,
}
impl OwnerSealFacts {
    pub(crate) fn capture(
        store: &Store,
        c: &Connection,
        sources: &[Arc<NativeMediaOrigin>],
    ) -> Result<Self> {
        if sources.len() != 3 {
            return Err(Error::forbidden());
        }
        let owner = store.require_runtime_owner()?;
        let mut endpoints = BTreeMap::new();
        for origin in sources {
            check_original_runtime(origin, &owner)?;
            let (view, scopes, expiry) = returns::handoff_facts(store, c, origin)?;
            let actor = subscription_actor(c, origin)?;
            actor.require("connection.offer")?;
            let mut keys = BTreeSet::new();
            attach_origin_keys(c, origin, &view, &mut keys)?;
            attach_recipient_key(origin, &actor, &mut keys);
            let expiry = expiry.min(actor.expires_at);
            let endpoint = Endpoint {
                origin: origin.clone(),
                view,
                actor,
                scopes,
                keys,
                expiry,
            };
            if endpoints
                .insert(origin.connection_id().to_owned(), endpoint)
                .is_some()
            {
                return Err(Error::forbidden());
            }
        }
        Ok(Self { endpoints, owner })
    }

    fn endpoint(&self, origin: &NativeMediaOrigin) -> Result<&Endpoint> {
        let endpoint = self
            .endpoints
            .get(origin.connection_id())
            .ok_or_else(Error::forbidden)?;
        if !std::ptr::eq(Arc::as_ptr(&endpoint.origin), origin) || crate::now() >= endpoint.expiry {
            return Err(Error::forbidden());
        }
        check_original_runtime(origin, &self.owner)?;
        Ok(endpoint)
    }

    fn successor(
        &self,
        endpoint: &Endpoint,
        seal: &HandoffSeal,
    ) -> Result<PeerConnectionProjection> {
        let mut view = HandoffSeal::public_projection(&endpoint.view);
        let selected = &seal.plan["handoff"];
        let runtime = endpoint.origin.runtime_connection_id();
        if selected["outgoing"].as_str() == Some(runtime) {
            endpoint.actor.require("session.observation")?;
            view.presence_role = "observer".to_owned();
        } else if selected["incoming"].as_str() == Some(runtime) {
            endpoint.actor.require("session.handoff")?;
            if seal
                .request
                .payload_extensions
                .get("policy_ref")
                .and_then(|v| v.as_str())
                != Some(endpoint.origin.offer_record_id())
            {
                return Err(Error::forbidden());
            }
            view.presence_role = selected["incoming_role"]
                .as_str()
                .ok_or_else(Error::forbidden)?
                .to_owned();
        } else if selected["retained"].as_str() != Some(runtime) {
            return Err(Error::forbidden());
        }
        view.session_lifetime = view.session_lifetime.given(&view.presence_role);
        Ok(view)
    }

    pub(super) fn checked_route(
        &self,
        seal: &HandoffSeal,
        target: &NativeMediaOrigin,
        source: Option<&NativeMediaOrigin>,
        installation: &Arc<InstallationOwnership>,
    ) -> Result<CheckedFacts> {
        if !Arc::ptr_eq(installation, &self.owner) || !installation.current() {
            return Err(Error::forbidden());
        }
        let target = self.endpoint(target)?;
        let target_view = self.successor(target, seal)?;
        let may_subscribe = target.actor.permits("stream.subscribe");
        let mut scopes = target.scopes.clone();
        let mut keys = target.keys.clone();
        let mut expires_at = target.expiry;
        let source_view = if let Some(origin) = source {
            let source = self.endpoint(origin)?;
            let expected = seal.plan["receivers"]
                .get(target.origin.runtime_connection_id())
                .and_then(|v| v.as_array())
                .ok_or_else(Error::forbidden)?;
            if !may_subscribe
                || !expected
                    .iter()
                    .any(|v| v.as_str() == Some(origin.runtime_connection_id()))
                || !target.actor.permits_recipient(&source.actor.identity_id)
                || !source.actor.permits_recipient(&target.actor.identity_id)
            {
                return Err(Error::forbidden());
            }
            let source_view = self.successor(source, seal)?;
            if source_view.presence_role == "observer" {
                return Err(Error::forbidden());
            }
            scopes.extend(source.scopes.iter().cloned());
            keys.extend(source.keys.iter().cloned());
            attach_audience_keys(&target.origin, origin, &mut keys);
            expires_at = expires_at.min(source.expiry);
            Some(source_view)
        } else {
            if target_view.presence_role == "observer" {
                return Err(Error::forbidden());
            }
            None
        };
        Ok(CheckedFacts {
            captured: Capture {
                target: Rights::capture(&target_view)?,
                source: source_view.as_ref().map(Rights::capture).transpose()?,
                may_subscribe,
                expires_at,
            },
            target: target_view,
            source: source_view,
            scopes: AuthorityScope::merged(&scopes)?,
            keys,
            may_subscribe,
        })
    }
}
