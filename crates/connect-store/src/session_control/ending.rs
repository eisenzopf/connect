//! The existing Session, record capture and event readers still share one
//! projection. The durable writer borrows the guarded Store connection for
//! this one job. The permission and the projection never cross a media wait.
pub(crate) mod budget;
use super::*;
use crate::{AuthorityGuardSet, InstallationOwnership, PeerAuthorityGuard};
use connect_durable as durable;
use connect_protocol::Operation;
use std::sync::{Arc, Weak};

/// Only the authenticated canonical command can create a projection.
/// The job matches the exact principal, accepted input, writer and roster.
pub struct RuntimeSessionEnd {
    store: Arc<Store>,
    owner: Arc<InstallationOwnership>,
    actor: Actor,
    guard: Arc<AuthorityGuardSet>,
    scope: crate::runtime_membership::EndScope,
    request: Request,
    principal: durable::PrincipalKey,
    digest: [u8; 32],
    expires: i64,
}

impl Store {
    pub fn session_end_projection(
        self: &Arc<Self>,
        credential: &str,
        mut request: Request,
        peer: Option<&PeerAuthorityGuard>,
    ) -> Result<RuntimeSessionEnd> {
        request.normalize()?;
        if !matches!(request.action, Action::End { .. }) {
            return Err(Error::forbidden());
        }
        let owner = self.require_runtime_owner()?;
        let operation = Operation::SessionControl {
            request: request.clone(),
        };
        let guard =
            self.operation_authority(credential, &operation, peer.map(Self::peer_scopes))?;
        let c = self.connection()?;
        if let Some(proof) = peer {
            self.require_peer_control(&c, proof, credential, &operation)?;
        }
        let meta = crate::peer_credentials::credential_metadata(&c, credential)?;
        let expires = peer.map_or(meta.actor.expires_at, |proof| {
            proof.expires_at().min(meta.actor.expires_at)
        });
        let Some(scope) = owner.memberships.session_end(&meta.actor, &request)? else {
            // The live directory deliberately drops terminal Sessions. Only
            // after admission under the current fences may a manager learn
            // that a fresh command conflicts with a recorded end. This read
            // can never produce a grant or recreate the live Session.
            manager(&c, &meta.actor, &request)?;
            crate::audience::require_original(
                &c,
                &meta.actor,
                &request.conversation_id,
                ContentKind::Session,
                &request.session_id,
            )?;
            let prior = crate::sessions::get(&c, &request.conversation_id, &request.session_id)?;
            return Err(if prior.state == "ended" {
                conflict()
            } else {
                Error::forbidden()
            });
        };
        if request.expected_revision != Some(scope.view.session.topology_revision)
            || scope.view.session.topology_revision >= 9_007_199_254_740_991
        {
            return Err(conflict());
        }
        if crate::operations::receipts::receipt(&c, &meta.actor.identity_id, &request.operation_id)?
            .is_some()
        {
            return Err(conflict());
        }
        let (tenant, key) = meta.durable_keys.ok_or_else(Error::forbidden)?;
        let digest = durable::session_end_digest(
            &serde_json::to_vec(&request).map_err(|_| Error::storage())?,
        );
        Ok(RuntimeSessionEnd {
            owner,
            store: self.clone(),
            actor: meta.actor,
            scope,
            request,
            guard,
            digest,
            expires,
            principal: durable::PrincipalKey::new(durable::TenantKey::new(tenant), key),
        })
    }
}

impl RuntimeSessionEnd {
    pub fn principal(&self) -> durable::PrincipalKey {
        self.principal
    }
    pub fn issuer(&self) -> durable::OfferAuthority {
        durable::OfferAuthority {
            actor_participant_id: self.scope.issuer.participant_id.clone(),
            actor_epoch: self.scope.issuer.membership_epoch,
            initiator_identity: self.actor.identity_id.clone(),
        }
    }
    pub fn request(&self) -> &Request {
        &self.request
    }
    pub fn subjects(&self) -> &[String] {
        &self.scope.targets
    }
    pub fn conversation_key(&self) -> i64 {
        self.scope.view.conversation_k
    }
    pub fn expires_at(&self) -> i64 {
        self.expires
    }
    pub fn session(&self) -> &SessionView {
        &self.scope.view.session
    }
    pub fn reconnecting(&self) -> bool {
        self.scope.reconnecting
    }

    pub fn vacant(&self) -> Result<bool> {
        Ok(self.current()
            && !self.scope.enrolled
            && self.owner.session_offers.vacant(&self.request.session_id)?)
    }

    pub fn current(&self) -> bool {
        self.owner.current() && self.scope.generation.current() && self.expires > crate::now()
    }

    /// Sample before submitting a settlement. Only a busy reply uses the
    /// returned waiter, on a blocking lane outside the durable worker. A
    /// release racing the response is remembered by the signal generation.
    pub fn writer_release(
        &self,
    ) -> impl FnOnce(&crate::AuthorityWait) -> Result<()> + Send + 'static {
        let signal = self.store.sql_released.clone();
        let seen = signal.seen();
        move |wait| wait.block(&signal, seen, false)
    }

    fn enter(
        &self,
        writer: &Weak<durable::Durable>,
        run: Box<dyn FnOnce(&Connection) + '_>,
    ) -> durable::Result<()> {
        if !self.current()
            || self
                .owner
                .session_writer
                .get()
                .is_none_or(|bound| !bound.durable.ptr_eq(writer))
        {
            return Err(durable::Error::Forbidden(
                "Session writer or admission changed",
            ));
        }
        // A reader waiting on the durable queue must never block its worker.
        let c = self
            .store
            .try_connection()
            .map_err(|e| match e.code.as_str() {
                "authority-busy" => durable::Error::Busy,
                _ => durable::Error::Storage,
            })?;
        c.bind_available_mutation_authority(&self.store, &self.guard)
            .map_err(|_| durable::Error::Forbidden("Session end writer guard"))?;
        run(&c);
        Ok(())
    }

    pub fn verify_original(&self, handle: &durable::Accepted) -> durable::Result<()> {
        let original = handle
            .control()
            .ok_or(durable::Error::Invalid("missing end signal"))?;
        let request = &self.request;
        let scope = &original.source;
        if !self.current()
            || handle.link().operation_id() != request.operation_id.as_bytes()
            || original.command != durable::Command::SessionEnd
            || original.owner != self.principal
            || original.journal != self.conversation_key()
            || original.digest != self.digest
            || scope.session_end() != Some(&self.issuer())
            || scope.session_id != request.session_id
            || scope.conversation_id != request.conversation_id
            || scope.expected_revision != request.expected_revision
        {
            return Err(durable::Error::Conflict(
                "Session end changed before settlement",
            ));
        }
        Ok(())
    }

    fn apply(&self, c: &Connection, handle: &durable::Accepted) -> durable::Result<Vec<u8>> {
        if c.is_autocommit() {
            return Err(durable::Error::Storage);
        }
        self.verify_original(handle)?;
        let request = &self.request;
        let _spending = self.owner.facts().session_budget().spend(c, handle.op())?;
        c.execute(
            "INSERT INTO journal_context VALUES(1,?1,?2)",
            params![self.actor.identity_id, request.operation_id],
        )
        .map_err(|_| durable::Error::Storage)?;
        terminal(c, request, "ended", request.action.reason().1)
            .map_err(|_| durable::Error::Storage)?;
        let outcome = complete(c, &self.actor, request, &self.store, false)
            .map_err(|_| durable::Error::Storage)?;
        c.execute("DELETE FROM journal_context WHERE singleton=1", [])
            .map_err(|_| durable::Error::Storage)?;
        let Outcome::SessionControl(ref control) = outcome else {
            return Err(durable::Error::Storage);
        };
        if control.session.state != "ended"
            || control.session.topology_revision != self.session().topology_revision + 1
        {
            return Err(durable::Error::Conflict("Session end revision changed"));
        }
        serde_json::to_vec(&outcome).map_err(|_| durable::Error::Storage)
    }
}

/// Install with the original journal writer. Neither function is exported
/// independently of its sealed command and writer check.
pub fn register_session_end(j: durable::TransitionJournal) -> durable::TransitionJournal {
    j.with_session_end(RuntimeSessionEnd::enter, RuntimeSessionEnd::apply)
}
