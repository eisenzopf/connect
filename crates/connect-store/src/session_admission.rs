//! Admission of ordinary Session commands. A conversation activation creates
//! one shared typed provisioning directory. Its lifetime is that of the
//! loaded owners. No Session rows, command outcomes or SQL results are
//! consulted to authorize a roster change.
use crate::{
    Actor, AuthorityGuardSet, AuthorityMode, AuthorityScope, AuthorityWait, CredentialMetadata,
    InstallationOwnership, RuntimeCredentialWitness, Store,
};
use connect_protocol::{conversations::ConversationPolicy, membership::MemberView, Error, Result};
use std::{
    collections::{HashMap, HashSet},
    ops::Deref,
    sync::{Arc, Mutex, Weak},
};

mod access;
mod explicit_close;
pub(crate) use access::require_get;
pub use access::{RuntimeSessionAdmission, RuntimeSessionIntervals};

#[derive(Clone)]
pub struct RuntimeSessionMember {
    pub member: MemberView,
    /// Authorized profile at this directory generation. A later edit must
    /// never rewrite a published Session appearance.
    pub display_name: Option<String>,
    pub principal_k: i64,
}

/// A projection of provisioning only. A participant also needs a live
/// invitation or appearance to act on the Session named by the command.
pub struct RuntimeSessionProvisioning {
    pub tenant: String,
    pub tenant_k: i64,
    pub conversation: String,
    pub conversation_k: i64,
    pub owner_identity: String,
    pub revision: u64,
    pub generation: u64,
    pub members: Vec<RuntimeSessionMember>,
    /// Explicit Session history grants for the active member appearances in
    /// this generation. A reader may also be an original Session recipient.
    /// These entries confer no invitation, presence or mutation authority.
    pub history: HashMap<String, Vec<String>>,
    pub closed: bool,
    // Immutable opening properties belong to this directory generation.
    // The live close owner supplies the separate terminal observation.
    policy: ConversationPolicy,
    idle_close_secs: Option<u64>,
    metadata: Option<serde_json::Value>,
    opened_at: i64,
    aliases: HashMap<String, usize>,
    scopes: Vec<AuthorityScope>,
    validity: RuntimeCredentialWitness,
    // Set by the finished activation that watches this generation, and taken
    // back when it cannot publish the next one.
    watched: std::sync::atomic::AtomicBool,
}

#[derive(Clone)]
pub struct RuntimeSessionDirectory(Arc<RuntimeSessionProvisioning>);

impl Deref for RuntimeSessionDirectory {
    type Target = RuntimeSessionProvisioning;
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl RuntimeSessionDirectory {
    pub fn current(&self) -> bool {
        self.validity.current()
    }

    /// Whether somebody answers for the rosters of this generation once a
    /// provisioning change retires it.
    pub(crate) fn watched(&self) -> bool {
        self.watched.load(std::sync::atomic::Ordering::Acquire)
    }

    pub(crate) fn set_watched(&self, watched: bool) {
        self.watched
            .store(watched, std::sync::atomic::Ordering::Release);
    }

    pub async fn invalidated(&self) {
        self.validity.invalidated().await;
    }

    pub fn resolve(&self, name: &str) -> Result<&RuntimeSessionMember> {
        self.aliases
            .get(name)
            .and_then(|index| self.members.get(*index))
            .ok_or_else(Error::forbidden)
    }
}

/// Installation-scoped rendezvous for active owners. The registry does not
/// keep any roster alive after the last service owner releases it.
#[derive(Default)]
pub(crate) struct Directories(Mutex<HashMap<String, Weak<RuntimeSessionProvisioning>>>);

impl Directories {
    pub(crate) fn live(&self, cid: &str) -> Result<Option<RuntimeSessionDirectory>> {
        let current = self
            .0
            .lock()
            .map_err(|_| Error::storage())?
            .get(cid)
            .and_then(Weak::upgrade)
            .map(RuntimeSessionDirectory);
        Ok(current.filter(RuntimeSessionDirectory::current))
    }

    fn publish(
        &self,
        directory: RuntimeSessionDirectory,
        max: u64,
    ) -> Result<RuntimeSessionDirectory> {
        let mut slots = self.0.lock().map_err(|_| Error::storage())?;
        if let Some(live) = slots
            .get(&directory.conversation)
            .and_then(Weak::upgrade)
            .map(RuntimeSessionDirectory)
            .filter(RuntimeSessionDirectory::current)
        {
            return Ok(live);
        }
        if slots.len() as u64 >= max {
            slots.retain(|_, weak| weak.upgrade().is_some_and(|entry| entry.validity.current()));
            if slots.len() as u64 >= max {
                return Err(Error::new(
                    "capacity-exceeded",
                    "Conversation activation limit reached",
                ));
            }
        }
        slots.insert(directory.conversation.clone(), Arc::downgrade(&directory.0));
        Ok(directory)
    }
}

impl Store {
    /// Startup provisioning, before the first live owner. A partial binding
    /// is corrupt and cannot be assigned a different numeric key.
    pub fn unprovisioned_session_identities(&self) -> Result<Vec<String>> {
        let db = self.connection()?;
        crate::authority_facts::all(&db,
           "SELECT id FROM identities WHERE revoked=0 AND durable_tenant_k IS NULL AND durable_principal_k IS NULL ORDER BY tenant_id,id",
           &[], |row|row.get(0))
    }

    pub fn runtime_session_directory(&self, conversation: &str) -> Result<RuntimeSessionDirectory> {
        let wait = AuthorityWait::new(crate::authority_fences::DEFAULT_WAIT);
        self.hold_runtime_directory(conversation, &wait)
            .map(|(directory, _)| directory)
    }

    pub(crate) fn hold_runtime_directory(
        &self,
        cid: &str,
        wait: &AuthorityWait,
    ) -> Result<(RuntimeSessionDirectory, Arc<AuthorityGuardSet>)> {
        self.hold_session_with_scopes(cid, wait, &[])
    }

    pub(crate) fn hold_session_with_scopes(
        &self,
        cid: &str,
        wait: &AuthorityWait,
        extra: &[AuthorityScope],
    ) -> Result<(RuntimeSessionDirectory, Arc<AuthorityGuardSet>)> {
        self.hold_session_mode(cid, wait, extra, AuthorityMode::Read)
    }

    pub(crate) fn hold_close_directory(
        &self,
        cid: &str,
        wait: &AuthorityWait,
    ) -> Result<(RuntimeSessionDirectory, Arc<AuthorityGuardSet>)> {
        self.hold_session_mode(cid, wait, &[], AuthorityMode::Write)
    }

    fn hold_session_mode(
        &self,
        cid: &str,
        wait: &AuthorityWait,
        extra: &[AuthorityScope],
        mode: AuthorityMode,
    ) -> Result<(RuntimeSessionDirectory, Arc<AuthorityGuardSet>)> {
        connect_protocol::transitions::id(cid)?;
        // Only another commit can retire a directory while it is read. Follow
        // that commit within the caller's one deadline.
        loop {
            if let Some(held) = self.try_hold_session(cid, wait, extra, mode)? {
                return Ok(held);
            }
            wait.check()?;
        }
    }

    /// None when a commit replaced the directory during this read.
    fn try_hold_session(
        &self,
        cid: &str,
        wait: &AuthorityWait,
        extra: &[AuthorityScope],
        mode: AuthorityMode,
    ) -> Result<Option<(RuntimeSessionDirectory, Arc<AuthorityGuardSet>)>> {
        let owner = self.require_runtime_owner()?;
        let registry = &owner.session_directories;
        if let Some(live) = registry.live(cid)? {
            let guard = if matches!(mode, AuthorityMode::Write) {
                let scopes = live
                    .scopes
                    .iter()
                    .map(AuthorityScope::write_scope)
                    .collect::<Vec<_>>();
                self.acquire_authority(&scopes, wait)?
            } else if extra.is_empty() {
                self.acquire_authority(&live.scopes, wait)?
            } else {
                let mut scopes = live.scopes.clone();
                scopes.extend_from_slice(extra);
                self.acquire_authority(&AuthorityScope::merged(&scopes)?, wait)?
            };
            return Ok(live.current().then_some((live, guard)));
        }
        // Scope discovery performs no authorization. Release the SQL handle
        // before waiting, then bind to one complete committed generation.
        let scopes = {
            let db = self.try_connection_with_wait(wait)?;
            crate::authority_admission::conversation_scopes(&db, cid, mode)?
        };
        let mut scopes = scopes;
        scopes.extend_from_slice(extra);
        let guard = self.acquire_authority(&AuthorityScope::merged(&scopes)?, wait)?;
        let directory = if let Some(live) = registry.live(cid)? {
            live
        } else {
            let db = self.try_connection_with_wait(wait)?;
            let loaded = crate::authority_facts::steady(&db, |c| {
                self.load_runtime_directory(c, cid, &owner, &guard)
            })?;
            drop(db);
            let Some(loaded) = loaded else {
                return Ok(None);
            };
            registry.publish(loaded, self.limits.sessions)?
        };
        if !self.authority_covers(&guard, &directory.scopes) || !directory.current() {
            return Ok(None);
        }
        wait.check()?;
        Ok(Some((directory, guard)))
    }

    fn load_runtime_directory(
        &self,
        db: &rusqlite::Connection,
        cid: &str,
        owner: &Arc<InstallationOwnership>,
        guard: &AuthorityGuardSet,
    ) -> Result<Option<RuntimeSessionDirectory>> {
        let (
            tenant,
            tenant_k,
            conversation_k,
            owner_identity,
            revision,
            closed,
            policy,
            idle_close_secs,
            metadata,
            opened_at,
        ) = if crate::membership::journal::index(db).is_some() {
            let info = crate::membership::journal::room(db, cid)?;
            let creator = info.creator.ok_or_else(Error::forbidden)?;
            let identity = crate::identity::directory::lookup(db, &creator)?;
            if identity.tenant_id != info.tenant {
                return Err(Error::forbidden());
            }
            let tenant_key = identity.keys.ok_or_else(Error::storage)?.0;
            (
                info.tenant,
                tenant_key,
                info.key,
                creator,
                info.revision,
                info.closed,
                info.policy,
                info.idle,
                info.metadata,
                info.created,
            )
        } else {
            let (tenant, key, room, creator, revision, closed, policy, idle, metadata, at) =
            crate::authority_facts::row(db,
               "SELECT c.tenant_id,i.durable_tenant_k,c.conversation_k,c.creator_identity,c.revision,c.closed,
                       c.policy,c.idle_close_secs,c.metadata_json,c.opened_at
                FROM conversations c JOIN identities i ON i.id=c.creator_identity AND i.tenant_id=c.tenant_id
                WHERE c.id=?1",rusqlite::params![cid],
                |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?, r.get::<_, i64>(2)?,
                       r.get::<_, String>(3)?, r.get::<_, u64>(4)?, r.get::<_, bool>(5)?,
                       r.get::<_, String>(6)?, r.get::<_, Option<u64>>(7)?,
                       r.get::<_, Option<String>>(8)?, r.get::<_, i64>(9)?)))?
                .ok_or_else(Error::forbidden)?;
            (
                tenant, key, room, creator, revision, closed, policy, idle, metadata, at,
            )
        };
        let policy = serde_json::from_value(serde_json::Value::String(policy))
            .map_err(|_| Error::storage())?;
        let metadata = metadata
            .map(|value| serde_json::from_str(&value).map_err(|_| Error::storage()))
            .transpose()?;
        if tenant_k <= 0 || conversation_k <= 0 {
            return Err(Error::storage());
        }
        let rows = if crate::membership::journal::index(db).is_some() {
            let mut rows = Vec::new();
            for member in crate::membership::journal::roster(db, cid, self.limits.participants)? {
                let person = crate::identity::directory::lookup(db, &member.identity_id)?;
                if person.revoked || person.tenant_id != tenant {
                    continue;
                }
                let (t, p) = person.keys.ok_or_else(Error::storage)?;
                rows.push((
                    member.participant_id,
                    member.identity_id,
                    person.kind,
                    member.role,
                    member.membership_epoch,
                    t,
                    p,
                    person.display_name,
                ));
            }
            rows.sort_unstable_by(|a, b| a.1.cmp(&b.1));
            rows
        } else {
            crate::authority_facts::all(db,
            "SELECT p.participant_id,p.identity_id,p.kind,p.role,p.membership_epoch,i.durable_tenant_k,i.durable_principal_k,i.display_name
             FROM participants p JOIN identities i ON i.id=p.identity_id AND i.tenant_id=p.tenant_id
             WHERE p.conversation_id=?1 AND p.tenant_id=?2 AND p.active=1 AND i.revoked=0
             ORDER BY p.identity_id LIMIT ?3",
            rusqlite::params![cid,tenant,self.limits.participants.saturating_add(1)],
            |r|Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?,r.get::<_,String>(2)?,r.get::<_,String>(3)?,r.get::<_,u64>(4)?,r.get::<_,i64>(5)?,r.get::<_,i64>(6)?,r.get::<_,Option<String>>(7)?)))?
        };
        if rows.len() > self.limits.participants {
            return Err(Error::new(
                "capacity-exceeded",
                "Active conversation roster exceeds configured limit",
            ));
        }
        let mut scopes = vec![AuthorityScope::conversation(cid, AuthorityMode::Read)?];
        let mut members = Vec::with_capacity(rows.len());
        let mut aliases = HashMap::with_capacity(rows.len() * 2);
        let mut principals = HashSet::with_capacity(rows.len());
        for (
            participant_id,
            identity_id,
            kind,
            role,
            membership_epoch,
            key,
            principal_k,
            display_name,
        ) in rows
        {
            if key != tenant_k
                || principal_k <= 0
                || membership_epoch == 0
                || !principals.insert(principal_k)
            {
                return Err(Error::storage());
            }
            let index = members.len();
            for name in [&identity_id, &participant_id] {
                if aliases
                    .insert(name.clone(), index)
                    .is_some_and(|prior| prior != index)
                {
                    return Err(Error::forbidden());
                }
            }
            scopes.push(AuthorityScope::identity(&identity_id, AuthorityMode::Read)?);
            let kind = serde_json::from_value(serde_json::Value::String(kind))
                .map_err(|_| Error::storage())?;
            members.push(RuntimeSessionMember {
                display_name,
                principal_k,
                member: MemberView {
                    participant_id,
                    identity_id,
                    conversation_id: cid.to_owned(),
                    kind,
                    role,
                    membership_epoch,
                    active: true,
                    removal_reason: None,
                },
            });
        }
        if !self.authority_covers(guard, &scopes) {
            return Ok(None);
        }
        // Both share and revocation advance conversations.revision in
        // membership::control::apply. The conversation-view pin below is
        // retired before that transaction commits, just like a roster change.
        // Resolve once under the same reader fences as the numeric keys.
        let history = self.session_history_readers(db, cid, &tenant, members.len())?;
        let validity =
            crate::peer_authority::credential_witness::session_provisioning(owner, cid, &members)?;
        // Generation is a process-local activation identity. Different
        // appearances never regain access by restoring the same revision.
        use std::sync::atomic::{AtomicU64, Ordering};
        static NEXT: AtomicU64 = AtomicU64::new(1);
        let generation = NEXT
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_add(1))
            .map_err(|_| Error::storage())?;
        Ok(Some(RuntimeSessionDirectory(Arc::new(
            RuntimeSessionProvisioning {
                tenant,
                tenant_k,
                conversation: cid.into(),
                conversation_k,
                owner_identity,
                revision,
                generation,
                members,
                history,
                closed,
                policy,
                idle_close_secs,
                metadata,
                opened_at,
                aliases,
                scopes,
                validity,
                watched: Default::default(),
            },
        ))))
    }

    fn session_history_readers(
        &self,
        db: &rusqlite::Connection,
        cid: &str,
        tenant: &str,
        active_members: usize,
    ) -> Result<HashMap<String, Vec<String>>> {
        let mut history = HashMap::<String, Vec<String>>::new();
        if active_members == 0 {
            return Ok(history);
        }
        if let Some(index) = crate::membership::journal::index(db) {
            return crate::membership::journal::session_history(
                db,
                &index,
                cid,
                tenant,
                self.limits.sessions,
            );
        }
        let bound = self.limits.sessions.saturating_mul(active_members as u64);
        let limit = i64::try_from(bound.saturating_add(1)).unwrap_or(i64::MAX);
        // The same participant id may be readmitted at another epoch.
        // Multiple active shares may name the same exact appearance.
        let mut statement = db
            .prepare_cached(
                "SELECT DISTINCT x.source_id,p.identity_id
             FROM history_share_items x
             JOIN history_shares s ON s.id=x.sharing_id
               AND s.conversation_id=x.conversation_id AND s.active=1
             JOIN participants p ON p.conversation_id=x.conversation_id
               AND p.participant_id=x.participant_id AND p.membership_epoch=x.membership_epoch
               AND p.active=1 AND p.tenant_id=?2
             JOIN identities i ON i.id=p.identity_id AND i.tenant_id=p.tenant_id AND i.revoked=0
             WHERE x.conversation_id=?1 AND x.kind='session'
             ORDER BY x.source_id,p.identity_id LIMIT ?3",
            )
            .map_err(|_| Error::storage())?;
        let mut rows = statement
            .query(rusqlite::params![cid, tenant, limit])
            .map_err(|_| Error::storage())?;
        while let Some(row) = rows.next().map_err(|_| Error::storage())? {
            let session: String = row.get(0).map_err(|_| Error::storage())?;
            let identity: String = row.get(1).map_err(|_| Error::storage())?;
            history.entry(session).or_default().push(identity);
            if history.len() as u64 > self.limits.sessions {
                return Err(Error::new(
                    "capacity-exceeded",
                    "Session history exceeds configured Session limit",
                ));
            }
        }
        Ok(history)
    }
}
