//! Credential facts supplied by trusted bearer admission, separate from Identity.
use connect_protocol::{Error, Result};
use connect_store::{CredentialMetadata, PeerAuthorityGuard, PeerSigningKey, Store};
use rvoip_auth_core::bearer::ValidatedBearer;
use rvoip_core::{AuthenticatedPrincipal, AuthenticationMethod};
use std::{any::Any, sync::Arc};

/// Validated binding facts, not an owned current-authority grant by themselves.
#[derive(Clone)]
pub struct StoreCredentialBinding {
    pub(crate) controller: Option<connect_store::RuntimeCredentialWitness>,
    pub(crate) http: Option<connect_store::RuntimeHttpCredential>,
    pub(crate) credential_id: String,
    pub(crate) issued_at: i64,
    pub(crate) tenant_id: String,
    /// connect-durable keys provisioning recorded for the identity; a
    /// switched command's admission takes them from here (ruling 1).
    pub(crate) durable_keys: Option<connect_session_runtime::binding::DurableKeys>,
    /// The store actor's operation grant for `connection.replace`, read with
    /// the credential (`Actor::permits`), so a runtime replace needs no
    /// Store read to authorize.
    pub(crate) actor: Arc<connect_store::Actor>,
    pub(crate) may_replace: bool,
    pub(crate) may_read_operation: bool,
    pub(crate) may_cancel_operation: bool,
    pub(crate) may_release: bool,
    principal: AuthenticatedPrincipal,
}
impl StoreCredentialBinding {
    pub fn from_validated(store: &Store, credential: &ValidatedBearer) -> Result<Self> {
        let id = credential
            .token_id
            .as_deref()
            .ok_or_else(Error::forbidden)?;
        let meta = store.credential_metadata(id)?;
        Self::from_metadata(&meta, credential)
    }
    pub(crate) fn from_peer(
        proof: &PeerAuthorityGuard,
        credential: &ValidatedBearer,
    ) -> Result<Self> {
        if !proof.current() {
            return Err(Error::forbidden());
        }
        // The exact final SQL check already loaded these facts and the held
        // identity Read prevents the protected credential from changing.
        Self::from_metadata(&proof.metadata, credential)
    }
    pub(crate) fn from_metadata(
        meta: &CredentialMetadata,
        credential: &ValidatedBearer,
    ) -> Result<Self> {
        let id = credential
            .token_id
            .as_deref()
            .filter(|id| *id == meta.actor.credential_id)
            .ok_or_else(Error::forbidden)?;
        let p = &credential.principal;
        let issued = std::time::UNIX_EPOCH
            .checked_add(std::time::Duration::from_secs(meta.issued_at as u64))
            .ok_or_else(Error::forbidden)?;
        if credential.issued_at != Some(issued) {
            return Err(Error::forbidden());
        }
        Self::check_principal(meta, p)?;
        Ok(Self {
            controller: None,
            http: None,
            credential_id: id.into(),
            issued_at: meta.issued_at,
            tenant_id: meta.tenant_id.clone(),
            actor: Arc::new(meta.actor.clone()),
            may_replace: meta.actor.permits("connection.replace"),
            may_read_operation: meta.actor.permits("operation.get"),
            may_cancel_operation: meta.actor.permits("operation.cancel"),
            may_release: meta.actor.permits("operation.reconcile")
                && meta.actor.permits("operation.observe"),
            durable_keys: meta.durable_keys.map(|(tenant, principal)| {
                connect_session_runtime::binding::DurableKeys { tenant, principal }
            }),
            principal: p.clone(),
        })
    }
    fn check_principal(meta: &CredentialMetadata, p: &AuthenticatedPrincipal) -> Result<()> {
        let expected =
            crate::authentication::canonical_principal(meta).map_err(|_| Error::forbidden())?;
        let maximum = expected.scopes;
        if p.subject != meta.actor.identity_id
            || p.issuer.as_deref() != Some("connect-local")
            || p.tenant.as_deref() != Some(meta.installation_id.as_str())
            || p.method != AuthenticationMethod::Bearer
            || p.expires_at.is_none_or(|time| {
                time <= chrono::Utc::now() || time.timestamp() > meta.actor.expires_at
            })
            || !crate::authentication::same_assurance(&p.assurance, &expected.assurance)
            || p.scopes.iter().any(|scope| !maximum.contains(scope))
        {
            return Err(Error::forbidden());
        }
        Ok(())
    }

    /// Run afresh for each HTTP check. A single steady credential read
    /// includes the current Actor, installation, issuance and delegation.
    /// Granular permissions may change without changing the protocol scopes.
    pub(crate) fn revalidate_http(
        &self,
        store: &Store,
        principal: &AuthenticatedPrincipal,
    ) -> Result<String> {
        let meta = store.credential_metadata(&self.credential_id)?;
        self.check_http_metadata(&meta, principal)
    }

    pub(crate) fn check_http_metadata(
        &self,
        meta: &CredentialMetadata,
        principal: &AuthenticatedPrincipal,
    ) -> Result<String> {
        if self.credential_id != meta.actor.credential_id
            || self.actor.credential_id != meta.actor.credential_id
            || self.actor.identity_id != meta.actor.identity_id
            || self.issued_at != meta.issued_at
            || self.tenant_id != meta.tenant_id
            || self.actor.scope.operations != meta.actor.scope.operations
            || self.actor.scope.recipients != meta.actor.scope.recipients
        {
            return Err(Error::forbidden());
        }
        Self::check_principal(meta, principal)?;
        Ok(meta.actor.credential_id.clone())
    }

    /// Metadata must be borrowed from the current peer guard. The canonical
    /// floor and the validated bearer's narrower permissions still apply.
    pub(crate) fn authorize_held(
        &self,
        proof: &PeerAuthorityGuard,
        principal: &AuthenticatedPrincipal,
    ) -> Result<String> {
        let meta = &proof.metadata;
        if !proof.current()
            || !self.matches(principal)
            || principal
                .subject
                .starts_with(connect_protocol::tasks::TASK_PRINCIPAL_PREFIX)
            || !principal.has_scope(connect_protocol::REQUIRED_SCOPE)
            || self.credential_id != meta.actor.credential_id
            || self.issued_at != meta.issued_at
            || self.tenant_id != meta.tenant_id
        {
            return Err(Error::forbidden());
        }
        Self::check_principal(meta, principal)?;
        Ok(self.credential_id.clone())
    }

    pub fn credential_id(&self) -> &str {
        &self.credential_id
    }
    pub fn principal(&self) -> &AuthenticatedPrincipal {
        &self.principal
    }
    pub fn resolve_key(
        &self,
        store: &Store,
        key_id: &str,
        algorithm: &str,
    ) -> Result<PeerSigningKey> {
        store.resolve_peer_signing_key(&self.credential_id, &self.tenant_id, key_id, algorithm)
    }
    pub(crate) fn matches(&self, p: &AuthenticatedPrincipal) -> bool {
        p.has_same_owner(&self.principal)
            && p.scopes == self.principal.scopes
            && p.expires_at == self.principal.expires_at
            && p.method == self.principal.method
            && crate::authentication::same_assurance(&p.assurance, &self.principal.assurance)
    }
}
impl std::fmt::Debug for StoreCredentialBinding {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("StoreCredentialBinding(redacted)")
    }
}
/// Trusted policy composition: retain its owned grant/key/resource fence in the
/// same lease as these binding facts. The fence must span effects and delivery.
/// This type cannot be decoded from a wire payload. A facts snapshot alone is
/// deliberately insufficient to enter the canonical Store handler.
pub struct StoreInvocationAuthority {
    binding: StoreCredentialBinding,
    _guard: Arc<dyn Any + Send + Sync>,
    // This final field drops after the initial response releases its guard.
    subscription: SubscriptionRelease,
}
#[derive(Default)]
struct SubscriptionRelease(std::sync::OnceLock<Arc<tokio::sync::Notify>>);
impl Drop for SubscriptionRelease {
    fn drop(&mut self) {
        if let Some(wake) = self.0.get() {
            wake.notify_one();
        }
    }
}
impl StoreInvocationAuthority {
    pub fn holding(binding: StoreCredentialBinding, guard: impl Any + Send + Sync) -> Self {
        Self {
            binding,
            _guard: Arc::new(guard),
            subscription: Default::default(),
        }
    }
    pub(crate) fn signal_subscription_release(&self, wake: Arc<tokio::sync::Notify>) {
        self.subscription.0.get_or_init(|| wake);
    }
    pub fn binding(&self) -> &StoreCredentialBinding {
        &self.binding
    }
    pub(crate) fn peer_guard(&self) -> Option<&connect_store::PeerAuthorityGuard> {
        self.guard::<Arc<crate::peer_authority::Grant>>()
            .map(|g| &g.proof)
            .or_else(|| {
                self.guard::<crate::canonical_invitations::AnswerProof>()
                    .map(|a| a.peer())
            })
    }
    pub(crate) fn guard<T: Any + Send + Sync>(&self) -> Option<&T> {
        self._guard.downcast_ref()
    }
    /// Confined to the current in-flight Store work. spawn_blocking may outlive
    /// its caller's cancellation; keep authority until that work has settled.
    pub(crate) fn retained(&self) -> Self {
        Self {
            binding: self.binding.clone(),
            _guard: self._guard.clone(),
            subscription: Default::default(),
        }
    }
}

#[cfg(test)]
mod replace_grant_tests {
    #![allow(clippy::unwrap_used)]
    use super::*;
    use crate::StoreValidator;
    use connect_store::Scope;
    use rvoip_auth_core::BearerValidator;

    /// The binding carries the store actor's `connection.replace` grant
    /// (`Actor::permits`: the operation or `*`), not the coarse principal
    /// scopes; a credential without the operation may not replace.
    #[tokio::test]
    async fn the_binding_carries_the_actors_replace_grant() {
        let dir = tempfile::tempdir().unwrap();
        let store = std::sync::Arc::new(
            Store::initialize(
                &dir.path().join("state.sqlite3"),
                connect_protocol::Limits::default(),
            )
            .unwrap(),
        );
        let alice = store.create_identity("alice").unwrap().id;
        let later = chrono::Utc::now().timestamp() + 600;
        let mut replace = Scope::communications(vec![]);
        replace.operations.push("connection.replace".into());
        for (scope, expected) in [
            (Scope::operator(), true),
            (replace, true),
            (Scope::collaboration(vec![]), false),
        ] {
            let key = store.issue(&alice, scope, later).unwrap();
            let credential = StoreValidator::canonical(store.clone())
                .validate_credential(&key.token)
                .await
                .unwrap();
            let binding = StoreCredentialBinding::from_validated(&store, &credential).unwrap();
            assert_eq!(binding.may_replace, expected);
        }
    }
}

#[cfg(test)]
mod http_tests;
#[cfg(test)]
mod tests;
mod witness;
