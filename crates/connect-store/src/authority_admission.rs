//! Admission helpers derive targets under short database reads, release the
//! SQLite mutex before any file wait, and revalidate the complete set afterward.
mod operations;
pub(crate) mod runtime;
use crate::{
    authority_fences::{self, Manager},
    identity::actor_from_connection,
    AuthorityGuardSet, AuthorityMode, AuthorityScope, AuthorityWait, Store,
};
use connect_protocol::{provisioning::ProvisioningCommand, Error, Result};
pub(crate) use operations::{operation_admission, operation_scopes, operation_writes_authority};
use rusqlite::{Connection, OptionalExtension};

// One acquisition budget for immutable replacement metadata. It includes initial
// SQL admission and fair file admission, not the following transaction duration.
pub(crate) fn passive_projection_wait() -> AuthorityWait {
    AuthorityWait::new(std::time::Duration::from_millis(5))
        .on_unlock()
        .observe_projection()
}
use std::{path::Path, sync::Arc};
impl Store {
    pub(crate) fn authority_manager(
        path: &Path,
        c: &Connection,
        ephemeral: bool,
    ) -> Result<Arc<Manager>> {
        let (secret, copy, account, since): (String, String, String, i64) = c
            .query_row(
                "SELECT cursor_key,copy_id,provider_account_copy,provider_account_at FROM installation WHERE singleton=1",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .map_err(|_| Error::storage())?;
        Manager::open(path, &secret, &copy, (&account, since), ephemeral)
    }
    /// Protected backend composition. A guard is not admission by itself:
    /// recheck the principal, exact resource and signed intent while it is held.
    #[track_caller]
    pub fn acquire_authority(
        &self,
        scopes: &[AuthorityScope],
        wait: &AuthorityWait,
    ) -> Result<Arc<AuthorityGuardSet>> {
        self.authority.acquire(scopes, wait)
    }
    /// Immediate admission for packet-path policy. A contended scope or local
    /// reader map refuses the read; this never queues behind an authority writer.
    /// The caller still resolves current facts under the returned owned guard.
    #[track_caller]
    pub fn try_acquire_authority(
        &self,
        scopes: &[AuthorityScope],
    ) -> Result<Arc<AuthorityGuardSet>> {
        // A recording attempt keeps the release of the exact lock file that
        // refused it, never that of another refused attempt.
        crate::installation_ownership::native_work_recheck_lock(
            self.authority.try_acquire_refused(scopes),
            self.authority.release_signal(),
            |refused| self.authority.refused_signal(refused),
            || self.authority.try_acquire_refused(scopes),
        )
    }
    pub fn authority_covers(&self, guard: &AuthorityGuardSet, scopes: &[AuthorityScope]) -> bool {
        self.authority.owns(guard) && guard.covers(scopes)
    }
    #[track_caller]
    pub(crate) fn stable_authority(
        &self,
        wait: &AuthorityWait,
        derive: impl Fn() -> Result<Vec<AuthorityScope>>,
    ) -> Result<Arc<AuthorityGuardSet>> {
        let seen = self.seen();
        let scopes = derive()?;
        let guard = self.acquire_authority(&scopes, wait)?;
        if seen.is_some_and(|seen| seen.holds()) && guard.covers(&scopes) {
            return Ok(guard);
        }
        // An expanded scope is a new admission. The original proof can
        // authorize only a covered set after this one fresh check. Leave
        // retry of the same logical mutation to the caller.
        if guard.covers(&derive()?) {
            Ok(guard)
        } else {
            // It has changed already. A recording attempt may ask again now.
            crate::installation_ownership::native_work_changed();
            Err(Error::new(
                "authority-busy",
                "Authority changed during admission",
            ))
        }
    }
    /// Marks what the next derivation can see, so that it is not repeated when
    /// nothing changed. None means it must be repeated.
    pub(crate) fn seen(&self) -> Option<crate::authority_facts::Seen> {
        let owner = self.runtime_ownership.permit(&self.path).ok()?;
        crate::authority_facts::Seen::begin(owner)
    }
    /// Reuse an exact owned proof without upgrading or entering a reader again
    /// behind a queued writer. An insufficient/foreign proof never falls back.
    #[track_caller]
    pub(crate) fn stable_authority_with(
        &self,
        held: Option<&Arc<AuthorityGuardSet>>,
        wait: &AuthorityWait,
        derive: impl Fn() -> Result<Vec<AuthorityScope>>,
    ) -> Result<Arc<AuthorityGuardSet>> {
        if let Some(held) = held {
            if !self.authority_covers(held, &derive()?) {
                return Err(Error::forbidden());
            }
            return Ok(held.clone());
        }
        self.stable_authority(wait, derive)
    }
    pub(crate) fn operation_authority(
        &self,
        credential: &str,
        operation: &connect_protocol::Operation,
        held: Option<&Arc<AuthorityGuardSet>>,
    ) -> Result<Arc<AuthorityGuardSet>> {
        self.stable_authority_with(
            held,
            &AuthorityWait::new(authority_fences::DEFAULT_WAIT),
            || {
                let c = self.connection()?;
                let actor = actor_from_connection(&c, credential)?;
                operation_scopes(&c, &actor, operation, self)
            },
        )
    }
    /// Current authenticated read fence, including current members whose facts
    /// appear in a Conversation snapshot. Retain through effects and delivery.
    pub fn read_authority(
        &self,
        credential: &str,
        cid: Option<&str>,
        wait: &AuthorityWait,
    ) -> Result<Arc<AuthorityGuardSet>> {
        self.stable_authority(wait, || {
            let c = self.connection()?;
            let actor = actor_from_connection(&c, credential)?;
            let mut scopes = vec![AuthorityScope::identity(
                &actor.identity_id,
                AuthorityMode::Read,
            )?];
            if let Some(cid) = cid {
                crate::conversations::authorized_conversation(&c, &actor, cid)?;
                scopes.extend(conversation_scopes(&c, cid, AuthorityMode::Read)?);
            }
            Ok(scopes)
        })
    }
    /// Trusted runtime mutations have no user-selected credential. Their exact
    /// Conversation set is derived again after admission, before the original
    /// transaction checks the adapter/job handle and current resource state.
    pub(crate) fn runtime_conversation_authority(
        &self,
        derive: impl Fn(&Connection) -> Result<Vec<String>>,
    ) -> Result<Arc<AuthorityGuardSet>> {
        self.stable_authority(&AuthorityWait::new(authority_fences::DEFAULT_WAIT), || {
            let c = self.connection()?;
            let mut result = vec![];
            let ids = derive(&c)?
                .into_iter()
                .collect::<std::collections::BTreeSet<_>>();
            if ids.len() > 1024 {
                return Err(Error::new(
                    "capacity-exceeded",
                    "Authority Conversation capacity exceeded",
                ));
            }
            for cid in ids {
                for scope in conversation_scopes(&c, &cid, AuthorityMode::Write)? {
                    if !result.contains(&scope) {
                        if result.len() >= 1024 {
                            return Err(Error::new(
                                "capacity-exceeded",
                                "Authority scope capacity exceeded",
                            ));
                        }
                        result.push(scope);
                    }
                }
            }
            Ok(result)
        })
    }
    pub(crate) fn write_identity_authority(
        &self,
        identity: &str,
    ) -> Result<Arc<AuthorityGuardSet>> {
        self.acquire_authority(
            &[AuthorityScope::identity(identity, AuthorityMode::Write)?],
            &AuthorityWait::new(authority_fences::DEFAULT_WAIT),
        )
    }
    pub(crate) fn credential_owner(&self, credential: &str) -> Result<String> {
        let c = self.connection()?;
        if let Some(grant) = crate::identity::grants::find(&c, credential)? {
            return Ok(grant.identity.clone());
        }
        c.query_row(
            "SELECT identity_id FROM credentials WHERE id=?1",
            [credential],
            |r| r.get(0),
        )
        .optional()
        .map_err(|_| Error::storage())?
        .ok_or_else(Error::forbidden)
    }
    pub(crate) fn provisioning_authority(
        &self,
        credential: &str,
        command: &ProvisioningCommand,
        held: Option<&Arc<AuthorityGuardSet>>,
    ) -> Result<Arc<AuthorityGuardSet>> {
        self.stable_authority_with(held, &AuthorityWait::new(authority_fences::DEFAULT_WAIT), || {
            let c = self.connection()?;
            let actor = actor_from_connection(&c, credential)?;
            actor.require("admin")?;
            let issuer=crate::identity::directory::lookup(&c,&actor.identity_id)?;
            if issuer.revoked {return Err(Error::forbidden());}
            let tenant=issuer.tenant_id;
            let mut scopes = vec![];
            let target = match command {
                ProvisioningCommand::Identity { .. } => None,
                ProvisioningCommand::Participant {
                    identity_id,
                    conversation_id,
                    ..
                } => {
                    let room=crate::membership::journal::room(&c,conversation_id)?;
                    let current=!room.closed && room.tenant==tenant;
                    if !current || crate::session_media::fenced(&c,conversation_id)? {return Err(Error::forbidden());}
                    scopes.extend(conversation_scopes(
                        &c,
                        conversation_id,
                        AuthorityMode::Write,
                    )?);
                    Some(identity_id.clone())
                }
                ProvisioningCommand::Endpoint { identity_id, .. }
                | ProvisioningCommand::RecordReadRole { identity_id, .. }
                | ProvisioningCommand::SigningKey { identity_id, .. }
                | ProvisioningCommand::RevokeIdentity { identity_id, .. } => {
                    Some(identity_id.clone())
                }
                ProvisioningCommand::VerifyEndpoint { endpoint_id, .. }
                | ProvisioningCommand::RevokeEndpoint { endpoint_id, .. } => Some(match crate::provisioning::resources::parent(&c,"endpoint",endpoint_id)?{
                    Some(id)=>id,
                    None=>owner(&c,"SELECT identity_id FROM endpoints WHERE id=?1",endpoint_id)?
                }),
                ProvisioningCommand::RevokeDevice { device_id, .. } => Some(match crate::provisioning::resources::parent(&c,"device",device_id)?{
                    Some(id)=>id,
                    None=>owner(&c,"SELECT identity_id FROM devices WHERE id=?1",device_id)?
                }),
                ProvisioningCommand::RevokeCredential { credential_id, .. } => Some(
                    crate::identity::grants::owner(&c,credential_id)?.ok_or_else(Error::forbidden)?
                ),
                ProvisioningCommand::RevokeSigningKey { key_id, .. } => Some(match crate::provisioning::resources::parent(&c,"signing-key",key_id)?{
                    Some(id)=>id,
                    None=>owner(&c,"SELECT identity_id FROM peer_signing_keys WHERE key_id=?1",key_id)?
                }),
            };
            if let Some(identity) = target {
                crate::provisioning::require_identity(&c, &actor, &tenant, &identity, false)?;
                if matches!(command, ProvisioningCommand::RevokeCredential { .. } | ProvisioningCommand::RevokeIdentity { .. }) {
                    scopes.extend(crate::user_delegation::write_scopes(&c, &identity)?);
                } else {
                    scopes.push(AuthorityScope::identity(&identity, AuthorityMode::Write)?);
                }
                if matches!(command, ProvisioningCommand::RevokeIdentity { .. }) {
                    // Revoking the Identity also removes its active membership
                    // and retires its Session presence in each affected Conversation.
                    let mut memberships = c.prepare(
                        "SELECT DISTINCT conversation_id FROM participants WHERE identity_id=?1 AND active=1 ORDER BY conversation_id LIMIT 1025",
                    ).map_err(|_| Error::storage())?;
                    let ids = memberships.query_map([&identity], |r| r.get::<_, String>(0))
                        .map_err(|_| Error::storage())?;
                    for id in ids {
                        scopes.push(AuthorityScope::conversation(
                            &id.map_err(|_| Error::storage())?, AuthorityMode::Write,
                        )?);
                    }
                }
            }
            Ok(scopes)
        })
    }
}
fn owner(c: &Connection, sql: &str, id: &str) -> Result<String> {
    c.query_row(sql, [id], |r| r.get(0))
        .optional()
        .map_err(|_| Error::storage())?
        .ok_or_else(Error::forbidden)
}
pub(crate) fn conversation_scopes(
    c: &Connection,
    cid: &str,
    mode: AuthorityMode,
) -> Result<Vec<AuthorityScope>> {
    let mut scopes = vec![AuthorityScope::conversation(cid, mode)?];
    let members = if let Some(rows) = crate::membership::journal::active(c, cid)? {
        rows.into_iter()
            .map(|(m, _)| m.identity_id)
            .collect::<Vec<_>>()
    } else {
        let mut st=c.prepare_cached("SELECT identity_id FROM participants WHERE conversation_id=?1 AND active=1 ORDER BY identity_id LIMIT 1024").map_err(|_|Error::storage())?;
        let rows = st
            .query_map([cid], |r| r.get::<_, String>(0))
            .map_err(|_| Error::storage())?;
        rows.collect::<rusqlite::Result<Vec<_>>>()
            .map_err(|_| Error::storage())?
    };
    if members.len() >= 1023 {
        return Err(Error::new(
            "capacity-exceeded",
            "Authority member scope capacity exceeded",
        ));
    }
    for identity in members {
        scopes.push(AuthorityScope::identity(&identity, mode)?);
    }
    Ok(scopes)
}

// Invocation-local observation only. It supplies no scope or authority and is
// called after the actual file attempt, before SQL reacquisition/return. Tests
// can keep that original Store call in flight while inspecting released gates.
#[cfg(test)]
thread_local! {
    static PASSIVE_ADMISSION_PROBE: std::cell::RefCell<Option<Box<dyn FnOnce(bool)>>> =
        std::cell::RefCell::new(None);
}

#[cfg(test)]
pub(crate) fn observe_passive_admission(admitted: bool) {
    let probe = PASSIVE_ADMISSION_PROBE.with(|slot| slot.borrow_mut().take());
    if let Some(probe) = probe {
        probe(admitted);
    }
}

#[cfg(test)]
pub(crate) fn with_passive_admission_probe<T>(
    probe: impl FnOnce(bool) + 'static,
    call: impl FnOnce() -> T,
) -> T {
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            PASSIVE_ADMISSION_PROBE.with(|slot| slot.borrow_mut().take());
        }
    }
    PASSIVE_ADMISSION_PROBE.with(|slot| {
        assert!(slot.borrow().is_none(), "nested passive admission probe");
        *slot.borrow_mut() = Some(Box::new(probe));
    });
    let _reset = Reset;
    call()
}

// One actual primary SQL contention observation for deterministic Store
// fixtures. The original wait budget remains in the production caller.
#[cfg(test)]
thread_local! {
    static PRIMARY_SQL_WAIT_PROBE: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        std::cell::RefCell::new(None);
}

#[cfg(test)]
pub(crate) fn observe_primary_sql_wait() {
    let probe = PRIMARY_SQL_WAIT_PROBE.with(|slot| slot.borrow_mut().take());
    if let Some(probe) = probe {
        probe();
    }
}

#[cfg(test)]
pub(crate) fn with_primary_sql_wait_probe<T>(
    probe: impl FnOnce() + 'static,
    call: impl FnOnce() -> T,
) -> T {
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            PRIMARY_SQL_WAIT_PROBE.with(|slot| slot.borrow_mut().take());
        }
    }
    PRIMARY_SQL_WAIT_PROBE.with(|slot| {
        assert!(slot.borrow().is_none(), "nested primary SQL wait probe");
        *slot.borrow_mut() = Some(Box::new(probe));
    });
    let _reset = Reset;
    call()
}

impl Store {
    /// Use an existing peer or task guard without upgrading it. Cover only
    /// their issuer and the requested room. A sibling appending an unrelated
    /// journal unit cannot invalidate this result. No caller waits here while
    /// holding the connection. The dispatcher still checks the credential at
    /// disclosure, including expiry during a large page.
    pub(crate) fn directory_read(
        &self,
        c: &Connection,
        actor: &crate::Actor,
        room: Option<&str>,
        held: Option<&Arc<AuthorityGuardSet>>,
    ) -> Result<Arc<AuthorityGuardSet>> {
        let retain = |scopes: &[AuthorityScope]| match held {
            Some(guard) if self.authority_covers(guard, scopes) => Ok(guard.clone()),
            Some(_) => Err(Error::forbidden()),
            None => self.try_acquire_authority(scopes),
        };
        let issuer = AuthorityScope::identity(&actor.identity_id, AuthorityMode::Read)?;
        let Some(cid) = room else {
            // Alias and target are read together under Directory's read lock.
            return retain(&[issuer]);
        };
        crate::audience::member(c, &actor.identity_id, cid, true)?;
        let scopes = conversation_scopes(c, cid, AuthorityMode::Read)?;
        if !scopes.contains(&issuer) {
            return Err(Error::forbidden());
        }
        let held = retain(&scopes)?;
        if !self.authority_covers(&held, &conversation_scopes(c, cid, AuthorityMode::Read)?) {
            return Err(crate::events::admission::changed());
        }
        Ok(held)
    }
}
