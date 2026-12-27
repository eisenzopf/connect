//! Freeze the exact endpoint, route authority, and normalized selector on
//! admission. A retry cannot silently dial a reconfigured gateway.
use super::*;
use crate::{AuthorityGuardSet, AuthorityWait, RuntimeCredentialWitness, RuntimeSessionDirectory};

pub(crate) struct Resolved {
    pub(crate) raw: Request,
    pub(crate) request: Request,
    pub(crate) digest: String,
    pins: Vec<RuntimeCredentialWitness>,
    registry: Arc<InitialTelephoneGateways>,
}
impl Resolved {
    pub(crate) fn current(&self) -> bool {
        !self.registry.closed.load(Ordering::Acquire)
            && self.registry.owner.current()
            && self.pins.iter().all(RuntimeCredentialWitness::current)
    }
    pub(crate) fn deadline(&self) -> i64 {
        self.pins
            .iter()
            .map(RuntimeCredentialWitness::deadline)
            .min()
            .unwrap_or(i64::MAX)
    }
}

fn digest(bindings: &BTreeMap<String, Binding>) -> Result<String> {
    let frozen = serde_json::to_value(bindings).map_err(|_| Error::storage())?;
    crate::transitions::digest(&frozen).map(|(hash, _)| hash)
}

impl Store {
    pub(crate) fn session_inputs(
        &self,
        cid: &str,
        request: Option<&Request>,
        credential: &str,
        wait: &AuthorityWait,
    ) -> Result<(
        RuntimeSessionDirectory,
        Arc<AuthorityGuardSet>,
        Option<Arc<Resolved>>,
    )> {
        let Some(raw) = request.filter(|r| matches!(&r.action, Action::Invite { .. })) else {
            let (directory, guard) = self.hold_runtime_directory(cid, wait)?;
            return Ok((directory, guard, None));
        };
        let mut resolved = raw.clone();
        resolved.normalize()?;
        if &resolved != raw || raw.conversation_id != cid {
            return Err(Error::forbidden());
        }
        let Action::Invite { participants, .. } = &mut resolved.action else {
            return Err(Error::forbidden());
        };

        // Whose address this is stays private: refuse a caller who may not
        // invite here before looking one up, so every such caller gets the
        // same answer for any address. This check grants nothing. The caller
        // of this function repeats it under the complete set of fences.
        let mut addressed = false;
        for reference in participants.iter() {
            addressed |= selector(reference)?.is_some();
        }
        if addressed {
            let (directory, _guard) = self.hold_runtime_directory(cid, wait)?;
            let (metadata, _) = self.session_credential(credential, wait)?;
            directory.issuer_command(&metadata, raw)?;
        }

        // Discover only scope names. No credential or policy decision made
        // before acquiring the entire set of fences can grant a route.
        let mut extra = vec![];
        for reference in participants.iter() {
            let Some((transport, address)) = selector(reference)? else {
                continue;
            };
            let c = self.try_connection_with_wait(wait)?;
            if let Some(endpoint) = issued_route(&c, cid, transport, &address)? {
                extra.push(AuthorityScope::identity(
                    &endpoint.route_owner,
                    AuthorityMode::Read,
                )?);
                continue;
            }
            let id:String=crate::authority_facts::row(&c,
                "SELECT e.route_owner_id FROM endpoints e JOIN connect_current_participants_v161 p ON p.identity_id=e.identity_id AND p.tenant_id=e.tenant_id
                 WHERE p.conversation_id=?1 AND p.active=1 AND e.transport=?2 AND e.address=?3 AND e.verification_state='verified' LIMIT 1",
                 params![cid,transport,address],|r|r.get(0))?.ok_or_else(Error::forbidden)?;
            extra.push(AuthorityScope::identity(&id, AuthorityMode::Read)?);
        }
        let (directory, guard) = self.hold_session_with_scopes(cid, wait, &extra)?;
        if extra.is_empty() {
            return Ok((directory, guard, None));
        }
        let registry = registration(self)?;
        let owner = self.require_runtime_owner()?;
        let c = self.try_connection_with_wait(wait)?;
        let mut pins = vec![];
        let mut frozen = BTreeMap::new();
        crate::authority_facts::steady(&c, |c| {
            for reference in participants {
                let Some((binding, endpoint, route, device)) =
                    current_binding(c, self, cid, reference)?
                else {
                    continue;
                };
                let target = &directory.resolve(&binding.identity_id)?.member;
                if target.identity_id != binding.identity_id
                    || registry.policies.get(&binding.endpoint_id) != Some(&binding.policy)
                    || !self.authority_covers(
                        &guard,
                        &[AuthorityScope::identity(
                            &route.actor.identity_id,
                            AuthorityMode::Read,
                        )?],
                    )
                {
                    return Err(Error::forbidden());
                }
                pins.push(crate::peer_authority::credential_witness::gateway(
                    &owner,
                    &binding.endpoint_id,
                    &device,
                    &endpoint,
                    &route,
                )?);
                frozen.insert(reference.clone(), binding);
                *reference = target.participant_id.clone();
            }
            Ok(())
        })?;
        drop(c);
        wait.check()?;
        // Two references may now name one person. That fact links a telephone
        // address to a Participant, so only `RuntimeSessionDirectory::command`
        // reports it, after it has authorized the issuer for every target.
        if let Action::Invite { participants, .. } = &mut resolved.action {
            participants.sort();
        }
        let proof = Resolved {
            raw: raw.clone(),
            request: resolved,
            digest: digest(&frozen)?,
            pins,
            registry,
        };
        if !proof.current() {
            return Err(Error::forbidden());
        }
        Ok((directory, guard, Some(Arc::new(proof))))
    }
}

/// Physical start also requires the registered endpoint selected at issue.
/// A Member alias may use a configured policy for that identity.
pub(crate) fn original(
    c: &Connection,
    store: &Store,
    request: &Request,
    target: &MemberView,
    policy: &InitialTelephonePolicy,
    expected: Option<&str>,
) -> Result<()> {
    let Action::Invite { participants, .. } = &request.action else {
        return Err(Error::forbidden());
    };
    let mut frozen = BTreeMap::new();
    for reference in participants {
        if let Some((binding, ..)) = current_binding(c, store, &request.conversation_id, reference)?
        {
            if binding.identity_id == target.identity_id && &binding.policy != policy {
                return Err(Error::forbidden());
            }
            frozen.insert(reference.clone(), binding);
        }
    }
    let actual = if frozen.is_empty() {
        None
    } else {
        Some(digest(&frozen)?)
    };
    if actual.as_deref() != expected {
        return Err(Error::forbidden());
    }
    Ok(())
}
