//! Bounded current control for reserving a managed replacement, before target IO.
use super::*;
use crate::{NativeReplacementContext, NativeReplacementOrigin};

/// Exact physical origin of the connection being replaced. Telephone origins
/// are independent established SIP lifetimes, never native peer admissions.
#[derive(Clone)]
pub enum NativeReplacementSourceOrigin {
    Native(Arc<NativeMediaOrigin>),
    Telephone(Arc<crate::TelephoneMediaOrigin>),
}
impl NativeReplacementSourceOrigin {
    pub(crate) fn is_quic(&self) -> bool {
        matches!(
            self,
            Self::Native(origin)
                if origin.intent.endpoint_transport().ok()
                    == Some(connect_protocol::provisioning::EndpointTransport::Quic)
        )
    }

    pub fn connection_id(&self) -> &str {
        match self {
            Self::Native(n) => n.connection_id(),
            Self::Telephone(p) => &p.snapshot().connection_id,
        }
    }
    pub fn runtime_connection_id(&self) -> &str {
        match self {
            Self::Native(n) => n.runtime_connection_id(),
            Self::Telephone(p) => &p.snapshot().runtime_connection_id,
        }
    }
    pub fn conversation_id(&self) -> &str {
        match self {
            Self::Native(n) => n.conversation_id(),
            Self::Telephone(p) => &p.snapshot().conversation_id,
        }
    }
    pub fn session_id(&self) -> &str {
        match self {
            Self::Native(n) => n.session_id(),
            Self::Telephone(p) => &p.snapshot().session_id,
        }
    }
    pub fn participant_id(&self) -> &str {
        match self {
            Self::Native(n) => n.participant_id(),
            Self::Telephone(p) => &p.snapshot().participant_id,
        }
    }
    pub fn membership_epoch(&self) -> u64 {
        match self {
            Self::Native(n) => n.membership_epoch(),
            Self::Telephone(p) => p.snapshot().membership_epoch,
        }
    }
    pub fn generation(&self) -> u64 {
        match self {
            Self::Native(n) => n.generation(),
            Self::Telephone(p) => p.snapshot().generation,
        }
    }
    fn physical_expiry(&self) -> i64 {
        match self {
            Self::Native(n) => n.expires_at,
            Self::Telephone(_) => i64::MAX,
        }
    }
    fn snapshot(&self) -> serde_json::Value {
        match self {
            Self::Native(n) => returns::describe(n),
            Self::Telephone(p) => {
                serde_json::json!({"kind":"telephone","operation_record_id":p.record_id(),"snapshot":p.snapshot()})
            }
        }
    }
}
/// Current source authority. The common Session projection contains only
/// logical membership facts; physical IO always dispatches to its real variant.
pub enum NativeReplacementSourceRead {
    Native(NativeMediaRead),
    Telephone(crate::TelephoneMediaRead, PeerSessionProjection),
}
impl NativeReplacementSourceRead {
    pub fn native(&self) -> Option<&NativeMediaRead> {
        match self {
            Self::Native(n) => Some(n),
            _ => None,
        }
    }
    pub fn telephone(&self) -> Option<&crate::TelephoneMediaRead> {
        match self {
            Self::Telephone(p, _) => Some(p),
            _ => None,
        }
    }
    pub fn session(&self) -> &PeerSessionProjection {
        match self {
            Self::Native(n) => &n.target().session,
            Self::Telephone(_, v) => v,
        }
    }
    pub fn accepted_capabilities(&self) -> &serde_json::Value {
        match self {
            Self::Native(n) => &n.target().accepted_capabilities,
            Self::Telephone(p, _) => p.accepted_capabilities(),
        }
    }
    pub fn current(&self) -> bool {
        match self {
            Self::Native(n) => n.current(),
            Self::Telephone(p, _) => p.current(),
        }
    }
    pub fn expires_at(&self) -> i64 {
        match self {
            Self::Native(n) => n.expires_at(),
            Self::Telephone(p, _) => p.expires_at(),
        }
    }
}
/// Owns source/retained physical grants and the original operator interval.
/// This does not grant a candidate route, readiness, callback or final commit.
pub struct NativeReplacementPreparationRead {
    selection: NativeReplacementSelection,
    context: NativeReplacementContext,
    caller: PeerSessionProjection,
    source: NativeReplacementSourceRead,
    retained: NativeMediaRead,
    expires_at: i64,
}
impl NativeReplacementPreparationRead {
    pub(crate) fn watch_media(&self, watch: &mut crate::media_authorization::Watch) {
        use crate::media_authorization::SnapshotFacts;
        self.retained.watch(watch);
        if let Some(source) = self.source.native() {
            source.watch(watch);
        }
    }
    pub(crate) fn selection(&self) -> &NativeReplacementSelection {
        &self.selection
    }
    pub(crate) fn into_selection(self) -> Result<NativeReplacementSelection> {
        if !self.current() {
            return Err(Error::forbidden());
        }
        Ok(self.selection)
    }
    pub(crate) fn limit(&mut self, expires: i64) -> Result<()> {
        self.expires_at = self.expires_at.min(expires);
        if self.current() {
            Ok(())
        } else {
            Err(Error::forbidden())
        }
    }
    pub fn context(&self) -> &NativeReplacementContext {
        &self.context
    }
    pub fn caller(&self) -> &PeerSessionProjection {
        &self.caller
    }
    pub fn source(&self) -> &NativeReplacementSourceRead {
        &self.source
    }
    pub fn retained(&self) -> &NativeMediaRead {
        &self.retained
    }
    pub fn expires_at(&self) -> i64 {
        self.expires_at
    }
    pub fn current(&self) -> bool {
        // This read belongs to the standalone coordinator. A caller can
        // retain it across mount, so check the shared installation here too.
        let owner = &self.retained.owner;
        owner.session_writer.get().is_none()
            && owner.replacement_admission.get().is_none()
            && crate::now() < self.expires_at
            && self.source.current()
            && self.retained.current()
    }
}
/// Immutable source pins, never an owned authority interval.
#[derive(Clone)]
pub struct NativeReplacementSelection {
    pub(crate) origin: NativeReplacementOrigin,
    source: NativeReplacementSourceOrigin,
    retained: Arc<NativeMediaOrigin>,
}
impl NativeReplacementSelection {
    /// Current metadata for ONE known public movement after its exact original
    /// native custodian retired. This never constructs old-source media IO.
    pub(crate) fn retired_commit_ledger_authority(
        &self,
        store: &Store,
        c: &Connection,
        plan: &serde_json::Value,
        target_identity: &str,
    ) -> Result<(Vec<AuthorityScope>, i64)> {
        let NativeReplacementSourceOrigin::Native(source) = &self.source else {
            return Err(Error::forbidden());
        };
        if self.retained.connection_id() != self.origin.request().intent.retained()
            || self.retained.connection_id() == source.connection_id()
            || self.retained.conversation_id() != source.conversation_id()
            || self.retained.session_id() != source.session_id()
        {
            return Err(Error::forbidden());
        }
        let (mut scopes, operator_until) =
            self.origin
                .continuation_authority(store, c, target_identity)?;
        let (old_scopes, old_until) =
            super::retired_source::authority(store, c, source, &self.origin, plan)?;
        // The retained original must STILL have its real current packet grant.
        // An expected retirement applies only to the replaced source.
        let (_, retained_scopes, retained_until) = facts(store, c, &self.retained)?;
        scopes.extend(old_scopes);
        scopes.extend(retained_scopes);
        Ok((
            AuthorityScope::merged(&scopes)?,
            operator_until.min(old_until).min(retained_until),
        ))
    }
    pub(crate) fn source(&self) -> &NativeReplacementSourceOrigin {
        &self.source
    }
    pub(crate) fn physical_expiry(&self) -> i64 {
        self.source.physical_expiry().min(self.retained.expires_at)
    }
    pub(crate) fn read(&self, store: &Store) -> Result<NativeReplacementPreparationRead> {
        store.try_native_replacement_preparation_read(&self.origin, &self.source, &self.retained)
    }
    pub(crate) fn read_with_peer(
        &self,
        store: &Store,
        proof: &PeerAuthorityGuard,
    ) -> Result<NativeReplacementPreparationRead> {
        if !proof.current() {
            return Err(Error::forbidden());
        }
        self.read_with_held(store, proof._scopes.clone(), proof.expires_at())
    }
    pub(crate) fn read_with_held(
        &self,
        store: &Store,
        held: Arc<AuthorityGuardSet>,
        expires: i64,
    ) -> Result<NativeReplacementPreparationRead> {
        let c = store.try_connection()?;
        self.read_with_connection(store, &c, held, expires)
    }
    // Owned CONTROL resolution only. Packet/current try APIs remain immediate.
    // No SQL guard spans file admission, and a later SQL wait never renews the
    // first resolved facts' expiry or retries a failed policy/SQL statement.
    pub(crate) fn read_with_wait(
        &self,
        store: &Store,
        wait: &crate::AuthorityWait,
        original_until: &mut i64,
        validate: impl Fn(&Connection) -> Result<()>,
    ) -> Result<NativeReplacementPreparationRead> {
        self.read_with_wait_then(store, wait, original_until, validate, |_, read| Ok(read))
    }
    /// Same complete control interval, with dependent facts resolved before
    /// releasing its final SQL mutex. Never reacquire SQL under an IO reader.
    pub(crate) fn read_with_wait_then<T>(
        &self,
        store: &Store,
        wait: &crate::AuthorityWait,
        original_until: &mut i64,
        validate: impl Fn(&Connection) -> Result<()>,
        finish: impl FnOnce(&Connection, NativeReplacementPreparationRead) -> Result<T>,
    ) -> Result<T> {
        let remaining = std::time::Duration::from_secs(
            (*original_until).saturating_sub(crate::now()).max(0) as u64,
        );
        let wait = wait.bounded(remaining);
        let (scopes, until) = {
            let c = store
                .try_connection_with_wait(&wait)
                .map_err(|e| preparation_read_refused("control-first-sql", e))?;
            validate(&c)?;
            let resolved = resolve(store, &c, &self.origin, &self.source, &self.retained)?;
            // Publish even when a later file/SQL admission refuses. A caller
            // retry may never renew this first actual current-facts cutoff.
            *original_until = (*original_until).min(resolved.expires_at);
            (resolved.scopes, *original_until)
        };
        let wait = wait.bounded(std::time::Duration::from_secs(
            until.saturating_sub(crate::now()).max(0) as u64,
        ));
        let held = store
            .acquire_authority(&scopes, &wait)
            .map_err(|e| preparation_read_refused("control-authority", e))?;
        let c = store
            .try_connection_with_wait(&wait)
            .map_err(|e| preparation_read_refused("control-current-sql", e))?;
        validate(&c)?;
        let read = self.read_with_connection(store, &c, held, until)?;
        wait.check()?;
        if !read.current() {
            return Err(Error::forbidden());
        }
        let result = finish(&c, read)?;
        wait.check()?;
        Ok(result)
    }
    pub(crate) fn read_with_connection(
        &self,
        store: &Store,
        c: &Connection,
        held: Arc<AuthorityGuardSet>,
        expires: i64,
    ) -> Result<NativeReplacementPreparationRead> {
        let resolved = resolve(store, c, &self.origin, &self.source, &self.retained)?;
        if !store.authority_covers(&held, &resolved.scopes) {
            return Err(Error::forbidden());
        }
        let mut read = make_read(store, c, self.clone(), resolved, held)?;
        read.limit(expires)?;
        Ok(read)
    }
    pub(crate) fn require_native_packet_runtime(
        &self,
        store: &Store,
        checked: &crate::installation_ownership::CheckedRuntimeOwner<'_>,
    ) -> Result<()> {
        let owner = checked.owner(store)?;
        if self.origin.runtime != store.runtime_epoch()
            || !self
                .origin
                .owner
                .upgrade()
                .is_some_and(|old| Arc::ptr_eq(&old, owner))
        {
            return Err(Error::forbidden());
        }
        let NativeReplacementSourceOrigin::Native(source) = &self.source else {
            return Err(Error::forbidden());
        };
        source.require_checked_runtime(store, checked)?;
        self.retained.require_checked_runtime(store, checked)
    }
    // Private immutable SQL data for exact-version packet construction. This
    // type owns no origin, owner, observer, reader, execution or IO lifetime.
    pub(crate) fn native_packet_facts(
        &self,
        store: &Store,
        c: &Connection,
    ) -> Result<NativeReplacementPacketFacts> {
        if !matches!(&self.source, NativeReplacementSourceOrigin::Native(_)) {
            return Err(Error::forbidden());
        }
        Ok(NativeReplacementPacketFacts(resolve(
            store,
            c,
            &self.origin,
            &self.source,
            &self.retained,
        )?))
    }
    pub(crate) fn read_native_packet_facts(
        &self,
        store: &Store,
        facts: &NativeReplacementPacketFacts,
        held: Arc<AuthorityGuardSet>,
        expires: i64,
        checked: &crate::installation_ownership::CheckedRuntimeOwner<'_>,
    ) -> Result<NativeReplacementPreparationRead> {
        let NativeReplacementSourceOrigin::Native(source) = &self.source else {
            return Err(Error::forbidden());
        };
        source.require_checked_runtime(store, checked)?;
        self.retained.require_checked_runtime(store, checked)?;
        if !store.authority_covers(&held, &facts.0.scopes) {
            return Err(Error::forbidden());
        }
        let mut resolved = facts.0.clone();
        // The compound scene/caller interval may expire before either source.
        // Every nested read must carry that same original upper bound.
        resolved.expires_at = resolved.expires_at.min(expires);
        let mut read = make_native_read_with_owner(
            self.clone(),
            resolved,
            held,
            checked.owner(store)?.clone(),
        )?;
        read.limit(expires)?;
        Ok(read)
    }
    pub(crate) fn snapshot(&self) -> serde_json::Value {
        serde_json::json!({"source":self.source.snapshot(),"retained":returns::describe(&self.retained)})
    }
    pub(crate) fn scopes(
        &self,
        store: &Store,
        c: &Connection,
        write: bool,
    ) -> Result<Vec<AuthorityScope>> {
        let mut resolved = resolve(store, c, &self.origin, &self.source, &self.retained)?;
        if write {
            resolved.scopes.push(AuthorityScope::identity(
                &resolved.caller.actor.identity_id,
                AuthorityMode::Write,
            )?);
            resolved
                .scopes
                .extend(crate::authority_admission::conversation_scopes(
                    c,
                    &resolved.context.conversation_id,
                    AuthorityMode::Write,
                )?);
        }
        AuthorityScope::merged(&resolved.scopes)
    }
    /// Invocation-local SQL facts for one exact-version packet capture only.
    /// The caller must enclose this callback in try_current_packet_projection.
    /// No authority interval, media read, execution lease or reusable grant is
    /// created here. A later admission or finish must still resolve afresh.
    pub(crate) fn with_packet_capture_context<T>(
        &self,
        store: &Store,
        c: &Connection,
        capture: impl FnOnce(&NativeReplacementContext, &[AuthorityScope]) -> Result<T>,
    ) -> Result<T> {
        let resolved = resolve(store, c, &self.origin, &self.source, &self.retained)?;
        capture(&resolved.context, &resolved.scopes)
    }
    pub(crate) fn context(
        &self,
        store: &Store,
        c: &Connection,
    ) -> Result<NativeReplacementContext> {
        Ok(resolve(store, c, &self.origin, &self.source, &self.retained)?.context)
    }
}
#[derive(Clone)]
pub(crate) struct NativeReplacementPacketFacts(Resolved);
impl NativeReplacementPacketFacts {
    pub(crate) fn context(&self) -> &NativeReplacementContext {
        &self.0.context
    }
    pub(crate) fn scopes(&self) -> &[AuthorityScope] {
        &self.0.scopes
    }
    pub(crate) fn expires_at(&self) -> i64 {
        self.0.expires_at
    }
    pub(crate) fn source(&self) -> &PeerConnectionProjection {
        self.0.source.as_ref().expect("native-only captured source")
    }
}
#[derive(Clone)]
struct Resolved {
    context: NativeReplacementContext,
    caller: PeerSessionProjection,
    source: Option<PeerConnectionProjection>,
    retained: PeerConnectionProjection,
    scopes: Vec<AuthorityScope>,
    expires_at: i64,
    subscriptions: [bool; 2],
}
fn preparation_read_refused(stage: &'static str, error: Error) -> Error {
    tracing::debug!(target:"connect_store::native_replacement_preparation",stage,code=%error.code,"Replacement preparation source refused");
    error
}
fn resolve(
    store: &Store,
    c: &Connection,
    origin: &NativeReplacementOrigin,
    old: &NativeReplacementSourceOrigin,
    remote: &NativeMediaOrigin,
) -> Result<Resolved> {
    let actor = origin
        .require(store, c)
        .map_err(|e| preparation_read_refused("source-original", e))?;
    let context = origin
        .context(store, c)
        .map_err(|e| preparation_read_refused("source-context", e))?;
    if context.target_transport == connect_protocol::provisioning::EndpointTransport::Telephone {
        actor.require("sip_dial")?;
        let owner_current: bool = c
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM identities WHERE id=?1 AND revoked=0)",
                [&context.target_route_owner_id],
                |r| r.get(0),
            )
            .map_err(|_| Error::storage())?;
        if !owner_current {
            return Err(Error::forbidden());
        }
    }
    if old.connection_id() != context.source_connection_id
        || old.runtime_connection_id() != context.source_runtime_connection_id
        || old.generation() != context.source_generation
        || old.participant_id() != context.participant_id
        || old.membership_epoch() != context.membership_epoch
        || remote.connection_id() != context.retained_connection_id
        || remote.runtime_connection_id() != context.retained_runtime_connection_id
        || remote.generation() != context.retained_generation
        || old.session_id() != context.session_id
        || old.conversation_id() != context.conversation_id
        || remote.session_id() != context.session_id
        || remote.conversation_id() != context.conversation_id
    {
        return Err(preparation_read_refused("source-pins", Error::forbidden()));
    }
    let (source, mut scopes, old_expiry, old_subscribe) = match old {
        NativeReplacementSourceOrigin::Native(n) => {
            let (view, scopes, expires) =
                facts(store, c, n).map_err(|e| preparation_read_refused("source-native", e))?;
            (Some(view), scopes, expires, subscription_permission(c, n)?)
        }
        NativeReplacementSourceOrigin::Telephone(p) => (
            None,
            store.telephone_established_scopes(c, p)?,
            i64::MAX,
            false,
        ),
    };
    let (retained, remote_scopes, remote_expiry) =
        facts(store, c, remote).map_err(|e| preparation_read_refused("source-retained", e))?;
    scopes.extend(remote_scopes);
    scopes.push(AuthorityScope::identity(
        &actor.identity_id,
        AuthorityMode::Read,
    )?);
    if context.target_transport == connect_protocol::provisioning::EndpointTransport::Telephone {
        scopes.push(AuthorityScope::identity(
            &context.target_route_owner_id,
            AuthorityMode::Read,
        )?);
    }
    scopes.extend(crate::authority_admission::conversation_scopes(
        c,
        &context.conversation_id,
        AuthorityMode::Read,
    )?);
    let member = crate::audience::member(c, &actor.identity_id, &context.conversation_id, true)?;
    if !actor.permits_recipient(&context.identity_id)
        || !actor.permits_recipient(&retained.session.actor.identity_id)
    {
        return Err(Error::forbidden());
    }
    let mut caller = retained.session.clone();
    caller.present = crate::runtime_membership::adapters::present(
        c,
        &context.session_id,
        &member.participant_id,
        member.membership_epoch,
    )?
    .is_some_and(|m| m.identity == member.identity_id);
    caller.actor = member;
    let expires_at = (crate::now() + 5)
        .min(actor.expires_at)
        .min(origin.request.expires_at)
        .min(old_expiry)
        .min(remote_expiry);
    Ok(Resolved {
        context,
        caller,
        source,
        retained,
        scopes: AuthorityScope::merged(&scopes)?,
        expires_at,
        subscriptions: [old_subscribe, subscription_permission(c, remote)?],
    })
}
impl Store {
    /// Acquire and resolve the exact original source/retained incarnations and
    /// provisioned target under one merged interval. Never nest a second reader
    /// behind a waiting writer or retain this interval in the prepared ticket.
    pub fn try_native_replacement_preparation_read(
        &self,
        origin: &NativeReplacementOrigin,
        source: &NativeReplacementSourceOrigin,
        retained: &Arc<NativeMediaOrigin>,
    ) -> Result<NativeReplacementPreparationRead> {
        let seen = self.seen();
        let first = {
            let c = self
                .try_connection()
                .map_err(|e| preparation_read_refused("try-first-sql", e))?;
            resolve(self, &c, origin, source, retained)?
        };
        let held = self
            .try_acquire_authority(&first.scopes)
            .map_err(|e| preparation_read_refused("try-authority", e))?;
        let c = self
            .try_connection()
            .map_err(|e| preparation_read_refused("try-current-sql", e))?;
        let resolved = if seen.is_some_and(|seen| seen.holds()) {
            first
        } else {
            resolve(self, &c, origin, source, retained)?
        };
        if !self.authority_covers(&held, &resolved.scopes) || crate::now() >= resolved.expires_at {
            return Err(Error::forbidden());
        }
        make_read(
            self,
            &c,
            NativeReplacementSelection {
                origin: origin.clone(),
                source: source.clone(),
                retained: retained.clone(),
            },
            resolved,
            held,
        )
    }
}

fn make_read(
    store: &Store,
    c: &Connection,
    selection: NativeReplacementSelection,
    resolved: Resolved,
    held: Arc<AuthorityGuardSet>,
) -> Result<NativeReplacementPreparationRead> {
    if matches!(&selection.source, NativeReplacementSourceOrigin::Native(_)) {
        return make_native_read(store, selection, resolved, held);
    }
    let owner = store.require_runtime_owner()?;
    let make = |target, may_subscribe| NativeMediaRead {
        _live: None,
        _source_live: None,
        established: None,
        target,
        source: None,
        _scopes: held.clone(),
        owner: owner.clone(),
        expires_at: resolved.expires_at,
        may_subscribe,
    };
    let source = match &selection.source {
        NativeReplacementSourceOrigin::Native(_) => NativeReplacementSourceRead::Native(make(
            resolved.source.ok_or_else(Error::forbidden)?,
            resolved.subscriptions[0],
        )),
        NativeReplacementSourceOrigin::Telephone(p) => {
            let phone = store.telephone_media_established_in(
                c,
                p.clone(),
                held.clone(),
                resolved.expires_at,
            )?;
            if !phone
                .route_actor()
                .permits_recipient(&resolved.retained.session.actor.identity_id)
            {
                return Err(Error::forbidden());
            }
            let session = PeerSessionProjection {
                session: phone.session().clone(),
                actor: phone.member().clone(),
                conversation_revision: phone.conversation_revision(),
                conversation_k: resolved.retained.session.conversation_k,
                initiator_identity: resolved.retained.session.initiator_identity.clone(),
                present: true,
            };
            NativeReplacementSourceRead::Telephone(phone, session)
        }
    };
    let expires_at = resolved.expires_at.min(source.expires_at());
    Ok(NativeReplacementPreparationRead {
        selection,
        context: resolved.context,
        caller: resolved.caller,
        source,
        retained: make(resolved.retained, resolved.subscriptions[1]),
        expires_at,
    })
}

fn make_native_read(
    store: &Store,
    selection: NativeReplacementSelection,
    resolved: Resolved,
    held: Arc<AuthorityGuardSet>,
) -> Result<NativeReplacementPreparationRead> {
    make_native_read_with_owner(selection, resolved, held, store.require_runtime_owner()?)
}
fn make_native_read_with_owner(
    selection: NativeReplacementSelection,
    resolved: Resolved,
    held: Arc<AuthorityGuardSet>,
    owner: Arc<crate::installation_ownership::InstallationOwnership>,
) -> Result<NativeReplacementPreparationRead> {
    let make = |target, may_subscribe| NativeMediaRead {
        _live: None,
        _source_live: None,
        established: None,
        target,
        source: None,
        _scopes: held.clone(),
        owner: owner.clone(),
        expires_at: resolved.expires_at,
        may_subscribe,
    };
    let source = NativeReplacementSourceRead::Native(make(
        resolved.source.ok_or_else(Error::forbidden)?,
        resolved.subscriptions[0],
    ));
    Ok(NativeReplacementPreparationRead {
        selection,
        context: resolved.context,
        caller: resolved.caller,
        source,
        retained: make(resolved.retained, resolved.subscriptions[1]),
        expires_at: resolved.expires_at,
    })
}
