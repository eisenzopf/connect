//! Original-bound successor decisions for a single local observer transfer.
use super::*;
use std::collections::{btree_map::Entry, BTreeMap};

struct Endpoint {
    view: PeerConnectionProjection,
    actor: crate::Actor,
    rights: Rights,
    keys: BTreeSet<Key>,
    scopes: Vec<AuthorityScope>,
    expires_at: i64,
    lifetime: handoff_lifetime::Current,
}

pub(super) struct HandoffRouteProjection {
    owner: Arc<InstallationOwnership>,
    // Key by the exact input Arc, not a logical ID that a different generation
    // or credential can reuse. The immutable request list owns the origins.
    endpoints: BTreeMap<*const NativeMediaOrigin, Endpoint>,
}

impl HandoffRouteProjection {
    pub(super) fn capture(
        store: &Store,
        c: &Connection,
        handoff: &HandoffSeal,
        requests: &[NativeEstablishedRouteRequest],
    ) -> Result<Self> {
        use connect_protocol::transitions::{OutgoingDisposition, RoleScope, TransitionIntent};
        if !matches!(
            &handoff.request.intent,
            TransitionIntent::Handoff {
                outgoing: OutgoingDisposition::Observe,
                role_scope: RoleScope::Session,
                ..
            }
        ) {
            return Err(Error::forbidden());
        }
        let owner = store.require_runtime_owner()?;
        let settled = handoff.settled_for_original(store, c)?;
        let mut endpoints = BTreeMap::new();
        for request in requests {
            for origin in std::iter::once(&request.target).chain(&request.source) {
                if let Entry::Vacant(slot) = endpoints.entry(Arc::as_ptr(origin)) {
                    handoff.require_origin_owner(origin, &owner)?;
                    let (view, scopes, expires_at, lifetime) =
                        handoff.physical_in_original(store, c, origin, settled)?;
                    let actor = subscription_actor(c, origin)?;
                    let mut keys = BTreeSet::new();
                    attach_origin_keys(c, origin, &view, &mut keys)?;
                    attach_recipient_key(origin, &actor, &mut keys);
                    slot.insert(Endpoint {
                        rights: Rights::capture(&view)?,
                        view,
                        actor,
                        scopes,
                        expires_at,
                        lifetime,
                        keys,
                    });
                }
            }
        }
        Ok(Self { owner, endpoints })
    }

    fn endpoint(&self, origin: &NativeMediaOrigin) -> Result<&Endpoint> {
        self.endpoints
            .get(&std::ptr::from_ref(origin))
            .ok_or_else(Error::forbidden)
    }

    // No Store, DB connection, policy lookup, or mutable route selection is
    // accessible from this decision. The caller still requires the held Writer,
    // exact route footprint and the current physical generation before staging.
    pub(super) fn checked_route(
        &self,
        target_origin: &NativeMediaOrigin,
        source_origin: Option<&NativeMediaOrigin>,
        owner: &Arc<InstallationOwnership>,
    ) -> Result<CheckedFacts> {
        if !Arc::ptr_eq(owner, &self.owner) || !owner.current() {
            return Err(Error::forbidden());
        }
        let target = self.endpoint(target_origin)?;
        let source = source_origin.map(|s| self.endpoint(s)).transpose()?;
        let may_subscribe = target.actor.permits("stream.subscribe");
        let mut scopes = target.scopes.clone();
        let mut keys = target.keys.clone();
        let mut expires_at = target.expires_at;
        if let (Some(source), Some(source_origin)) = (source, source_origin) {
            let direction = (
                target_origin.connection_id().to_owned(),
                source_origin.connection_id().to_owned(),
            );
            if !may_subscribe
                || !target.lifetime.pairs.contains(&direction)
                || source.lifetime.record != target.lifetime.record
                || !target
                    .actor
                    .permits_recipient(&source.view.session.actor.identity_id)
                || !source
                    .actor
                    .permits_recipient(&target.view.session.actor.identity_id)
            {
                return Err(Error::forbidden());
            }
            scopes.extend(source.scopes.iter().cloned());
            keys.extend(source.keys.iter().cloned());
            attach_audience_keys(target_origin, source_origin, &mut keys);
            expires_at = expires_at.min(source.expires_at);
        } else if target.view.presence_role == "observer" {
            return Err(Error::forbidden());
        }
        Ok(CheckedFacts {
            captured: Capture {
                target: target.rights.clone(),
                source: source.map(|s| s.rights.clone()),
                may_subscribe,
                expires_at,
            },
            target: target.view.clone(),
            source: source.map(|s| s.view.clone()),
            scopes: AuthorityScope::merged(&scopes)?,
            keys,
            may_subscribe,
        })
    }
}
