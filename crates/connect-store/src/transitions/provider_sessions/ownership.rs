use super::*;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Mutex, OnceLock,
};
/// Exclusive worker/recovery custody. In-flight and captured results retain the
/// role after cancellation, so another worker cannot recover a live submission.
pub struct ProviderSessionVoiceWorker {
    owner: Arc<InstallationOwnership>,
    manager: Arc<crate::authority_fences::Manager>,
    runtime: String,
    pub(super) id: String,
    retired: AtomicBool,
    pristine: Mutex<bool>,
}
impl std::fmt::Debug for ProviderSessionVoiceWorker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ProviderSessionVoiceWorker(redacted)")
    }
}
impl ProviderSessionVoiceWorker {
    pub fn retire(&self) {
        self.retired.store(true, Ordering::Release);
    }
    pub(super) fn current(&self) -> bool {
        self.owner.current() && !self.retired.load(Ordering::Acquire)
    }
    pub(super) fn belongs(&self, store: &Store) -> bool {
        Arc::ptr_eq(&self.manager, &store.authority) && self.runtime == store.runtime_epoch()
    }
    pub(super) fn require(&self, store: &Store) -> Result<()> {
        if !self.current() || !self.belongs(store) {
            return Err(Error::forbidden());
        }
        Ok(())
    }
    pub(super) fn before_dispatch(&self) -> Result<()> {
        *self.pristine.lock().map_err(|_| Error::storage())? = false;
        Ok(())
    }
    pub(super) fn require_recovery(
        &self,
        store: &Store,
    ) -> Result<std::sync::MutexGuard<'_, bool>> {
        self.require(store)?;
        let phase = self.pristine.lock().map_err(|_| Error::storage())?;
        if !*phase {
            return Err(Error::new(
                "conflict",
                "Provider Session recovery must precede dispatch and runs once per owned worker",
            ));
        }
        Ok(phase)
    }
}
impl Store {
    pub fn acquire_provider_session_voice_worker(&self) -> Result<Arc<ProviderSessionVoiceWorker>> {
        type Key = (usize, String);
        static ROLES: OnceLock<
            Mutex<std::collections::BTreeMap<Key, Weak<ProviderSessionVoiceWorker>>>,
        > = OnceLock::new();
        let owner = self.require_runtime_owner()?;
        let mut roles = ROLES
            .get_or_init(Default::default)
            .lock()
            .map_err(|_| Error::storage())?;
        roles.retain(|_, role| role.strong_count() != 0);
        let key = (
            Arc::as_ptr(&self.authority) as usize,
            self.runtime_epoch().to_owned(),
        );
        if roles.contains_key(&key) {
            return Err(Error::new(
                "conflict",
                "Provider Session worker still owns this runtime",
            ));
        }
        if roles.len() >= 1024 {
            return Err(Error::new(
                "capacity-exceeded",
                "Provider Session worker ownership capacity exhausted",
            ));
        }
        let role = Arc::new(ProviderSessionVoiceWorker {
            owner,
            manager: self.authority.clone(),
            runtime: self.runtime_epoch().into(),
            id: uuid::Uuid::new_v4().to_string(),
            retired: AtomicBool::new(false),
            pristine: Mutex::new(true),
        });
        roles.insert(key, Arc::downgrade(&role));
        Ok(role)
    }
    /// Bounded protected recovery enumeration. Original start deadlines remain
    /// fixed, and private provider references do not enter public views.
    pub fn pending_provider_session_voice(
        &self,
        worker: &ProviderSessionVoiceWorker,
    ) -> Result<Vec<ProviderSessionVoiceOrigin>> {
        worker.require(self)?;
        let c = self.connection()?;
        let mut q=c.prepare("SELECT id FROM provider_session_voice WHERE closed_at IS NULL ORDER BY id LIMIT ?1").map_err(|_|Error::storage())?;
        let mut ids = q
            .query_map([self.limits.connections as u64], |r| r.get::<_, String>(0))
            .map_err(|_| Error::storage())?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(|_| Error::storage())?;
        drop(q);
        ids.extend(journal::pending(&c)?);
        ids.sort();
        if ids.len() > self.limits.connections || ids.windows(2).any(|pair| pair[0] == pair[1]) {
            return Err(Error::storage());
        }
        drop(c);
        ids.iter()
            .map(|id| self.resume_provider_session_voice(worker, id))
            .collect()
    }
    /// Reattach an existing exact provider-control binding after exclusive
    /// recovery. This never renews the original start deadline or permissions.
    pub fn resume_provider_session_voice(
        &self,
        worker: &ProviderSessionVoiceWorker,
        id: &str,
    ) -> Result<ProviderSessionVoiceOrigin> {
        worker.require(self)?;
        let c = self.connection()?;
        if let Some(call) = journal::get(&c, id)? {
            return Ok(call.origin(&worker.owner, self));
        }
        let (credential,source,policy,expires):(String,String,String,i64)=c.query_row("SELECT caller_credential_id,source_json,policy_json,expires_at FROM provider_session_voice WHERE id=?1",[id],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))).map_err(|_|Error::forbidden())?;
        Ok(ProviderSessionVoiceOrigin {
            owner: Arc::downgrade(&worker.owner),
            runtime: self.runtime_epoch().into(),
            credential,
            id: id.into(),
            direction: call_direction(&c, id)?,
            source: serde_json::from_str(&source).map_err(|_| Error::storage())?,
            policy: serde_json::from_str(&policy).map_err(|_| Error::storage())?,
            expires,
        })
    }
}
impl Store {
    /// Validate protected listener/SDK composition before it admits any jobs.
    /// Actual invitation, audience and packet authority are rechecked later.
    pub fn provider_session_voice_binding(
        &self,
        policy: &ProviderSessionVoicePolicy,
    ) -> Result<(String, String)> {
        let c = self.connection()?;
        binding(&c, policy)
    }

    /// A monitor may decide to stop an owned resource, never renew the original
    /// invitation grant or authorize a fresh provider create. Established calls
    /// use their own configured AI/phone/route credentials rather than retaining
    /// the initiating caller token as a permanent grant.
    pub fn provider_session_voice_current(
        &self,
        origin: &ProviderSessionVoiceOrigin,
        established: bool,
    ) -> Result<bool> {
        origin.lifetime(self)?;
        let c = self.try_connection()?;
        if !established {
            return origin.current(self, &c).map(|_| true);
        }
        self.provider_session_voice_current_in(&c, origin)
            .map(|_| true)
    }

    /// Arm the precise Session and authority dependencies before validation.
    /// Neither the wake nor the deadline authorizes provider dispatch. The
    /// invitation credential stops being a dependency on establishment.
    pub fn provider_session_voice_lifetime(
        &self,
        origin: &ProviderSessionVoiceOrigin,
        established: bool,
    ) -> Result<(i64, impl std::future::Future<Output = ()> + Send + 'static)> {
        use crate::media_authorization::established::Key;
        origin.lifetime(self)?;
        let owner = self.require_runtime_owner()?;
        // Monitor on the blocking worker, with no try-lock retry timer.
        let c = self.connection()?;
        let projection = owner.memberships.provider_generation(origin.session_id())?;
        let policy = &origin.policy;
        let source = &origin.source;
        let mut keys = std::collections::BTreeSet::new();
        let mut add = |relation: &str, id: &str| {
            keys.insert(Key::new(relation, id, None));
        };
        add("conversation", origin.conversation_id());
        add("identity", &source.route_owner_id);
        add("endpoint", &policy.endpoint_id);
        add("endpoint", &policy.assistant_endpoint_id);
        add("device", &source.device_id);
        add("device", &source.assistant_device_id);
        for member in source
            .audience
            .iter()
            .chain([&source.caller, &source.target])
        {
            add("identity", &member.identity_id);
            add("participant", &member.participant_id);
        }
        let mut grants = Vec::new();
        for id in [
            &policy.assistant_credential_id,
            &policy.endpoint_credential_id,
            &policy.route_credential_id,
        ]
        .into_iter()
        .chain((!established).then_some(&origin.credential))
        {
            add("credential", id);
            if let Some(writer) = owner.session_writer.get() {
                grants.push(writer.direct.session_caller(self, id)?.1);
            }
        }
        let changed =
            crate::peer_authority::credential_witness::provider_changes(&owner, keys, &grants)?;
        let until = if established {
            self.provider_session_voice_current_in(&c, origin)?
        } else {
            origin.current(self, &c)?
        };
        let until = grants
            .iter()
            .fold(until, |at, grant| at.min(grant.deadline()));
        Ok((until, async move {
            tokio::select! {
                _ = projection.invalidated() => {},
                _ = changed => {},
            }
        }))
    }

    fn provider_session_voice_current_in(
        &self,
        c: &Connection,
        origin: &ProviderSessionVoiceOrigin,
    ) -> Result<i64> {
        let ai = actor_from_connection(c, &origin.policy.assistant_credential_id)?;
        let phone = actor_from_connection(c, &origin.policy.endpoint_credential_id)?;
        let route = actor_from_connection(c, &origin.policy.route_credential_id)?;
        ai.require("connection.offer")?;
        phone.require("connection.offer")?;
        route.require("connection.offer")?;
        if ai.identity_id != origin.source.caller.identity_id
            || phone.identity_id != origin.source.target.identity_id
            || route.identity_id != origin.source.route_owner_id
        {
            return Err(Error::forbidden());
        }
        for old in &origin.source.audience {
            let now = crate::audience::member(c, &old.identity_id, origin.conversation_id(), true)?;
            if now.participant_id != old.participant_id
                || now.membership_epoch != old.membership_epoch
                || (now.role == "observer"
                    && (now.identity_id == ai.identity_id || now.identity_id == phone.identity_id))
                || !ai.permits_recipient(&old.identity_id)
                || !phone.permits_recipient(&old.identity_id)
                || !route.permits_recipient(&old.identity_id)
            {
                return Err(Error::forbidden());
            }
        }
        let assistant = ingress::endpoint(c, &origin.policy.assistant_endpoint_id)?;
        let endpoint = ingress::endpoint(c, &origin.policy.endpoint_id)?;
        let current = assistant["revision"] == origin.source.assistant_endpoint_revision
            && assistant["identity_id"] == ai.identity_id
            && assistant["device_id"] == origin.source.assistant_device_id
            && endpoint["revision"] == origin.source.endpoint_revision
            && endpoint["identity_id"] == phone.identity_id
            && endpoint["device_id"] == origin.source.device_id
            && [&assistant, &endpoint].iter().all(|e| {
                e["verification"] == "verified"
                    && e["secret_ref"] == origin.policy.route_reference
                    && e["route_owner_id"] == route.identity_id
            });
        if !current
            || !crate::audience::session_runtime(c)?
                .memberships
                .provider_duplex(
                    origin.conversation_id(),
                    origin.session_id(),
                    &origin.source.caller,
                    &origin.source.target,
                )?
        {
            return Err(Error::forbidden());
        }
        Ok(ai.expires_at.min(phone.expires_at).min(route.expires_at))
    }
}

impl Store {
    pub fn provider_session_voice_observed(
        &self,
        worker: &ProviderSessionVoiceWorker,
        origin: &ProviderSessionVoiceOrigin,
    ) -> Result<ProviderSessionVoiceView> {
        worker.require(self)?;
        origin.lifetime(self)?;
        let c = self.connection()?;
        super::lifecycle::exact(&c, origin)?;
        load_view(&c, origin.id())
    }
    pub fn provider_session_voice_started(
        &self,
        worker: &ProviderSessionVoiceWorker,
        origin: &ProviderSessionVoiceOrigin,
    ) -> Result<(bool, bool)> {
        worker.require(self)?;
        origin.lifetime(self)?;
        let c = self.connection()?;
        super::lifecycle::exact(&c, origin)?;
        if let Some(call) = journal::get(&c, origin.id())? {
            return Ok(call.started());
        }
        c.query_row(
            "SELECT create_started,end_started FROM provider_session_voice WHERE id=?1",
            [origin.id()],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .map_err(|_| Error::storage())
    }
}
impl Store {
    /// The already admitted invitation authorizes selecting its explicit target;
    /// an automatic host does not additionally borrow a roster-read grant.
    pub fn provider_session_voice_invited_target(
        &self,
        credential: &str,
        request: &session_control::Request,
        speaker: &str,
        target: &str,
    ) -> Result<Option<String>> {
        let c = self.connection()?;
        let actor = actor_from_connection(&c, credential)?;
        if actor.identity_id != speaker {
            return Ok(None);
        }
        actor.require("session.invite")?;
        let receipt = crate::runtime_membership::invitation(&c, &actor, request, None)?;
        if !receipt.resources.iter().any(|id| id == target) {
            return Ok(None);
        }
        let member = crate::audience::member(&c, target, &request.conversation_id, true)?;
        if !receipt
            .targets
            .iter()
            .any(|(pid, epoch)| pid == &member.participant_id && *epoch == member.membership_epoch)
        {
            return Ok(None);
        }
        crate::runtime_membership::invitation(&c, &actor, request, Some(&member.participant_id))?;
        Ok(Some(member.participant_id))
    }
}

pub(super) fn binding(
    c: &Connection,
    policy: &ProviderSessionVoicePolicy,
) -> Result<(String, String)> {
    policy.validate()?;
    let ai = actor_from_connection(c, &policy.assistant_credential_id)?;
    let phone = actor_from_connection(c, &policy.endpoint_credential_id)?;
    let route = actor_from_connection(c, &policy.route_credential_id)?;
    ai.require("session.invite")?;
    ai.require("connection.offer")?;
    phone.require("connection.offer")?;
    phone.require("session.accept")?;
    route.require("connection.offer")?;
    if authority::tenant(c, &ai)? != authority::tenant(c, &phone)?
        || authority::tenant(c, &ai)? != authority::tenant(c, &route)?
    {
        return Err(Error::forbidden());
    }
    let assistant = ingress::endpoint(c, &policy.assistant_endpoint_id)?;
    let endpoint = ingress::endpoint(c, &policy.endpoint_id)?;
    let is_ai:bool=c.query_row("SELECT EXISTS(SELECT 1 FROM identities i WHERE i.id=?1 AND i.kind='ai' AND i.revoked=0)",
        [&ai.identity_id],|r|r.get(0)).map_err(|_|Error::storage())?;
    let valid = is_ai
        && assistant["identity_id"] == ai.identity_id
        && assistant["address"] == policy.assistant_id
        && assistant["transport"] == "vapi-voice"
        && endpoint["transport"] == "telephone"
        && endpoint["identity_id"] == phone.identity_id
        && [&assistant, &endpoint].iter().all(|e| {
            e["verification"] == "verified"
                && e["secret_ref"] == policy.route_reference
                && e["route_owner_id"] == route.identity_id
                && e["capabilities"]
                    .as_array()
                    .is_some_and(|items| items.iter().any(|v| v == "audio"))
        });
    if !valid {
        return Err(Error::forbidden());
    }
    Ok((ai.identity_id, phone.identity_id))
}
