//! Current configured gateway metadata and immutable invitation resolution.
//! No selector, registration or frozen binding is an IO or media grant.
pub(crate) mod runtime;
use crate::{AuthorityMode, AuthorityScope, InitialTelephonePolicy, InstallationOwnership, Store};
use connect_protocol::{
    membership::MemberView,
    session_control::{Action, Request, Target},
    Error, Result,
};
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
};

pub struct InitialTelephoneGateways {
    owner: Arc<InstallationOwnership>,
    runtime: String,
    closed: AtomicBool,
    policies: BTreeMap<String, InitialTelephonePolicy>,
}
impl std::fmt::Debug for InitialTelephoneGateways {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("InitialTelephoneGateways(redacted)")
    }
}
impl InitialTelephoneGateways {
    /// Stop new URI admissions. Existing actual calls keep their independent
    /// current media authority and are drained by their owned host.
    pub fn close(&self) {
        self.closed.store(true, Ordering::Release);
    }
    fn current(&self, store: &Store) -> Result<()> {
        let owner = store.require_runtime_owner()?;
        if self.closed.load(Ordering::Acquire)
            || self.runtime != store.runtime_epoch()
            || !self.owner.current()
            || !Arc::ptr_eq(&owner, &self.owner)
        {
            return Err(Error::forbidden());
        }
        Ok(())
    }
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Binding {
    endpoint_id: String,
    endpoint_revision: u64,
    identity_id: String,
    transport: String,
    address: String,
    policy: InitialTelephonePolicy,
}
fn endpoint(c: &Connection, policy: &InitialTelephonePolicy) -> Result<Binding> {
    checked_endpoint(c, policy).map(|e| e.0)
}

type CurrentEndpoint = (
    Binding,
    crate::CredentialMetadata,
    crate::CredentialMetadata,
    String,
);

fn checked_endpoint(c: &Connection, policy: &InitialTelephonePolicy) -> Result<CurrentEndpoint> {
    policy.validate()?;
    let endpoint_meta =
        crate::peer_credentials::credential_metadata(c, &policy.endpoint_credential_id)?;
    let route_meta = crate::peer_credentials::credential_metadata(c, &policy.route_credential_id)?;
    let ep = &endpoint_meta.actor;
    let route = &route_meta.actor;
    ep.require("connection.offer")?;
    ep.require("session.accept")?;
    route.require("sip_dial")?;
    let row: Option<(
        String,
        u64,
        String,
        String,
        String,
        Option<String>,
        String,
        String,
    )> = if let Some(e) = crate::operations::application::installed(c)
        .map(|o| o.resources.endpoint(&policy.endpoint_id))
        .transpose()?
        .flatten()
    {
        if !e.verified() {
            return Err(Error::forbidden());
        }
        Some((
            e.device.identity,
            e.revision,
            e.transport.as_str().to_owned(),
            e.address,
            e.route_owner,
            e.secret_ref,
            serde_json::to_string(&e.capabilities).map_err(|_| Error::storage())?,
            e.device.spec.id,
        ))
    } else {
        c.query_row("SELECT e.identity_id,e.revision,e.transport,e.address,e.route_owner_id,e.secret_ref,e.capabilities_json,e.device_id FROM endpoints e JOIN devices d ON d.id=e.device_id AND d.identity_id=e.identity_id AND d.tenant_id=e.tenant_id AND d.revoked=0 JOIN identities i ON i.id=e.identity_id AND i.tenant_id=e.tenant_id AND i.revoked=0 WHERE e.id=?1 AND e.verification_state='verified'",[&policy.endpoint_id],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?,r.get(6)?,r.get(7)?))).optional().map_err(|_|Error::storage())?
    };
    let (identity, revision, transport, address, owner, secret, caps, device) =
        row.ok_or_else(Error::forbidden)?;
    let caps: Vec<String> = serde_json::from_str(&caps).map_err(|_| Error::storage())?;
    let same_tenant: bool = c.query_row(
        "SELECT EXISTS(SELECT 1 FROM identities a JOIN identities b ON b.tenant_id=a.tenant_id WHERE a.id=?1 AND b.id=?2)",
        params![ep.identity_id,route.identity_id],|r|r.get(0),
    ).map_err(|_|Error::storage())?;
    if identity != ep.identity_id
        || owner != route.identity_id
        || secret.as_deref() != Some(policy.route_reference.as_str())
        || !caps.iter().any(|v| v == "audio")
        || !same_tenant
    {
        return Err(Error::forbidden());
    }
    destination(&transport, &address, policy)?;
    Ok((
        Binding {
            endpoint_id: policy.endpoint_id.clone(),
            endpoint_revision: revision,
            identity_id: identity,
            transport,
            address,
            policy: policy.clone(),
        },
        endpoint_meta,
        route_meta,
        device,
    ))
}
pub(crate) fn destination(
    transport: &str,
    address: &str,
    policy: &InitialTelephonePolicy,
) -> Result<String> {
    let selector = if transport == "telephone" {
        format!("tel:{address}")
    } else {
        address.into()
    };
    match (transport, Target::parse(&selector)?) {
        ("telephone", Target::Telephone { .. }) => {
            Ok(format!("sip:{address}@{}", policy.sip_authority))
        }
        (
            "sip",
            Target::Sip {
                address,
                authority,
                secure: false,
            },
        ) if authority
            == connect_protocol::session_control::sip_authority(&policy.sip_authority)? =>
        {
            Ok(address)
        }
        ("sip", Target::Sip { secure: true, .. }) => Err(Error::new(
            "unsupported-feature",
            "Configured initial SIP gateway has no TLS transport",
        )),
        _ => Err(Error::forbidden()),
    }
}
impl Store {
    /// Trusted host configuration only. Retain the returned registration in the
    /// installed host; closing/dropping it stops new URI resolution.
    pub fn install_initial_telephone_gateways(
        &self,
        policies: Vec<InitialTelephonePolicy>,
    ) -> Result<Arc<InitialTelephoneGateways>> {
        let owner = self.require_runtime_owner()?;
        if policies.is_empty() || policies.len() > self.limits.connections {
            return Err(Error::forbidden());
        }
        let mut selected = BTreeMap::new();
        {
            let c = self.connection()?;
            for policy in policies {
                endpoint(&c, &policy)?;
                if selected
                    .insert(policy.endpoint_id.clone(), policy)
                    .is_some()
                {
                    return Err(Error::new(
                        "conflict",
                        "Repeated configured gateway Endpoint",
                    ));
                }
            }
        }
        let value = Arc::new(InitialTelephoneGateways {
            owner,
            runtime: self.runtime_epoch().into(),
            closed: AtomicBool::new(false),
            policies: selected,
        });
        let mut slot = self
            .initial_telephone_gateways
            .lock()
            .map_err(|_| Error::storage())?;
        if slot.upgrade().is_some_and(|old| old.current(self).is_ok()) {
            return Err(Error::new(
                "conflict",
                "Initial telephone gateways already installed",
            ));
        }
        *slot = Arc::downgrade(&value);
        Ok(value)
    }
    /// Original accepted invitation targets for a protected configured host.
    /// The returned members are metadata; actual dialing rechecks all authority.
    pub fn initial_telephone_invitees(
        &self,
        credential: &str,
        r: &Request,
    ) -> Result<Vec<MemberView>> {
        let c = self.connection()?;
        let actor = crate::identity::actor_from_connection(&c, credential)?;
        actor.require("session.invite")?;
        if matches!(&r.action,Action::Invite{participants,..} if participants.is_empty()) {
            return Ok(Vec::new());
        }
        let invitation = crate::runtime_membership::invitation(&c, &actor, r, None)?;
        let mut invited = Vec::with_capacity(invitation.targets.len());
        for (pid, epoch) in &invitation.targets {
            let Some(identity)=crate::authority_facts::row(&c,
                "SELECT identity_id FROM connect_current_participants_v161 WHERE conversation_id=?1 AND participant_id=?2 AND membership_epoch=?3 AND active=1",
                params![r.conversation_id,pid,epoch],|row|row.get::<_,String>(0))? else{continue};
            let member = crate::audience::member(&c, &identity, &r.conversation_id, true)?;
            if &member.participant_id != pid
                || member.membership_epoch != *epoch
                || !actor.permits_recipient(&identity)
            {
                return Err(Error::forbidden());
            }
            let active = crate::runtime_membership::invitation(&c, &actor, r, Some(pid))?;
            if active.record_id != invitation.record_id {
                return Err(Error::forbidden());
            }
            invited.push(member);
        }
        Ok(invited)
    }
}
fn registration(store: &Store) -> Result<Arc<InitialTelephoneGateways>> {
    crate::authority_facts::used_process_state();
    let value = store
        .initial_telephone_gateways
        .lock()
        .map_err(|_| Error::storage())?
        .upgrade()
        .ok_or_else(Error::forbidden)?;
    value.current(store)?;
    Ok(value)
}
fn selector(reference: &str) -> Result<Option<(&'static str, String)>> {
    Ok(Some(match Target::parse(reference)? {
        Target::Member(_) => return Ok(None),
        Target::Telephone { address } => ("telephone", address),
        Target::Sip {
            address,
            secure: false,
            ..
        } => ("sip", address),
        Target::Sip { secure: true, .. } => {
            return Err(Error::new(
                "unsupported-feature",
                "Configured initial SIP gateway has no TLS transport",
            ))
        }
    }))
}

fn issued_route(
    c: &Connection,
    cid: &str,
    transport: &str,
    address: &str,
) -> Result<Option<crate::provisioning::resources::Endpoint>> {
    let Some(owner) = crate::operations::application::installed(c) else {
        return Ok(None);
    };
    let tenant: String = c
        .query_row(
            "SELECT tenant_id FROM conversations WHERE id=?1",
            [cid],
            |r| r.get(0),
        )
        .map_err(|_| Error::storage())?;
    let Some(e) = owner.resources.at_address(&tenant, transport, address)? else {
        return Ok(None);
    };
    if !e.verified() || e.address != address {
        return Err(Error::forbidden());
    }
    crate::audience::member(c, &e.device.identity, cid, true)?;
    Ok(Some(e))
}
fn current_binding(
    c: &Connection,
    store: &Store,
    cid: &str,
    reference: &str,
) -> Result<Option<CurrentEndpoint>> {
    let Some((transport, address)) = selector(reference)? else {
        return Ok(None);
    };
    let registered = registration(store)?;
    // Endpoint discovery is confined to current members of this Conversation.
    // Ambiguous references never select an arbitrary first identity or device.
    let mut q=c.prepare("SELECT e.id FROM endpoints e JOIN connect_current_participants_v161 p ON p.identity_id=e.identity_id AND p.tenant_id=e.tenant_id AND p.conversation_id=?1 AND p.active=1 JOIN devices d ON d.id=e.device_id AND d.identity_id=e.identity_id AND d.tenant_id=e.tenant_id AND d.revoked=0 WHERE e.transport=?2 AND e.address=?3 AND e.verification_state='verified' ORDER BY e.id LIMIT 2").map_err(|_|Error::storage())?;
    let mut ids = q
        .query_map(params![cid, transport, address], |r| r.get::<_, String>(0))
        .map_err(|_| Error::storage())?
        .collect::<rusqlite::Result<Vec<_>>>()
        .map_err(|_| Error::storage())?;
    if let Some(e) = issued_route(c, cid, transport, &address)? {
        if !ids.contains(&e.id) {
            ids.push(e.id);
        }
    }
    if ids.len() != 1 {
        return Err(Error::forbidden());
    }
    let policy = registered
        .policies
        .get(&ids[0])
        .ok_or_else(Error::forbidden)?;
    checked_endpoint(c, policy).map(Some)
}
