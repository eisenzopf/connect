//! The lifetime of a hosted assistant belongs to one accepted invitation.
//! Retain it through unrelated commits, but never synthesize a new join by
//! loading a historical accepted Session after a restart.
use super::*;
use connect_protocol::session_control::{Action, Request};
use std::sync::atomic::{AtomicBool, Ordering};

/// Scheduling and cleanup only. The signed native offer and exact provider
/// context still have their own authorization and media admission.
pub struct AssistantJoin {
    epoch: u64,
    job_id: String,
    accepted_at_revision: u64,
    claimed: AtomicBool,
    left: AtomicBool,
    /// The whole Session was ending when this appearance ended. Nothing was
    /// taken from the assistant alone.
    ended: AtomicBool,
    lifetime: Generation,
}

impl AssistantJoin {
    pub fn epoch(&self) -> u64 {
        self.epoch
    }

    /// A single invitation may have many targets. Preserve their independent
    /// offer and provider identities even if several share an acceptance ID.
    pub fn job_id(&self) -> &str {
        &self.job_id
    }

    pub(crate) fn original_job(source: &str, participant: &str, epoch: u64) -> String {
        use sha2::{Digest, Sha256};
        let mut digest = Sha256::new();
        for value in [source, participant] {
            digest.update((value.len() as u64).to_be_bytes());
            digest.update(value.as_bytes());
        }
        digest.update(epoch.to_be_bytes());
        format!("public_ai_{}", hex::encode(digest.finalize()))
    }

    /// Only one host job can own this appearance, even after that job drains.
    pub fn claim(&self) -> bool {
        self.current() && !self.claimed.swap(true, Ordering::AcqRel) && self.current()
    }

    pub fn current(&self) -> bool {
        self.lifetime.current()
    }

    /// After `departed`: the Session itself was ending, for everybody. This
    /// names the kind of end only and grants nothing.
    pub fn session_ended(&self) -> bool {
        self.ended.load(Ordering::Acquire)
    }

    /// A normal Session leave retains the exact conversation membership.
    /// Removal, lease loss, and an unprovable outcome fail closed.
    pub async fn departed(&self) -> Result<()> {
        self.lifetime.invalidated().await;
        if self.left.load(Ordering::Acquire) {
            Ok(())
        } else {
            Err(Error::forbidden())
        }
    }
}

/// The people in one Session at one moment. Nothing is polled: the join or
/// leave that ends this group also wakes its waiters.
pub struct AssistantGroup(Generation);

impl AssistantGroup {
    pub fn current(&self) -> bool {
        self.0.current()
    }
    pub async fn changed(&self) {
        self.0.invalidated().await;
    }
}

/// The members of one Session who have a published connection at one moment.
/// Only those can be chosen as a source of sound. Nothing is polled: the
/// publication or the end of a connection in this Session wakes the waiters.
pub struct SessionSources {
    participants: Vec<String>,
    stamp: Generation,
}

impl SessionSources {
    pub(crate) fn new(mut participants: Vec<String>, stamp: Generation) -> Self {
        participants.sort_unstable();
        participants.dedup();
        Self {
            participants,
            stamp,
        }
    }
    /// This member had a published connection when this was read.
    pub fn has(&self, participant_id: &str) -> bool {
        self.participants
            .binary_search_by(|known| known.as_str().cmp(participant_id))
            .is_ok()
    }
    /// A connection of this Session was published or ended since this was
    /// read. Also completes when that happened before the first poll.
    pub async fn changed(&self) {
        self.stamp.invalidated().await;
    }
}

impl Session {
    pub(super) fn transfer_assistant(
        &self,
        pid: &str,
        prior: &Member,
        next: Option<&Session>,
        withdrawals: &mut Withdrawals,
    ) {
        let next = next.filter(|s| {
            s.tenant == self.tenant
                && s.id == self.id
                && s.source == self.source
                && s.view.conversation_k == self.view.conversation_k
                && s.view.is_open()
                && matches!(
                    s.view.session.state.as_str(),
                    "accepted" | "ready" | "active"
                )
                && s.view.session.conversation_id == self.view.session.conversation_id
        });
        let current = next.and_then(|s| s.original.get(pid)).filter(|m| {
            m.active
                && m.identity == prior.identity
                && m.epoch == prior.epoch
                && m.kind == prior.kind
        });
        if let Some(previous) = prior.assistant.get() {
            // A late projection from before a committed removal cannot
            // republish this join or relabel it as a voluntary departure.
            if !previous.current() {
                return;
            }
            if let Some(member) = current {
                if member.present_role.is_some() && member.assistant.set(previous.clone()).is_ok() {
                    return;
                }
                previous.left.store(member.left, Ordering::Release);
            }
            withdrawals.invalidate(&previous.lifetime);
        } else if let Some(source) = prior.pending_id().filter(|_| prior.active) {
            // Only the committed invited -> present edge creates an appearance.
            // A rolled-back reply leaves the original invitation pending.
            if let Some(member) = current.filter(|m| m.present_role.is_some()) {
                let _ = member.assistant.set(Arc::new(AssistantJoin {
                    epoch: member.epoch,
                    job_id: AssistantJoin::original_job(source, pid, member.epoch),
                    accepted_at_revision: self.view.session.topology_revision,
                    claimed: AtomicBool::new(false),
                    left: AtomicBool::new(false),
                    ended: AtomicBool::new(false),
                    lifetime: Generation::default(),
                }));
            }
        }
    }
}

impl Index {
    /// A committed Conversation removal can precede publication of the
    /// Session withdrawal. Retire only this exact original appearance.
    pub(crate) fn withdraw_assistant(&self, member: &connect_protocol::membership::MemberView) {
        let Some(index) = self.0.get() else { return };
        let mut retired = Withdrawals::default();
        let directory = index.directory.read().unwrap_or_else(|e| e.into_inner());
        let key = Key::new("participant", &member.participant_id, None);
        for sid in directory.dependents.get(&key).into_iter().flatten() {
            let Some(session) = directory.sessions.get(sid.as_ref()) else {
                continue;
            };
            let Some(old) = session.original.get(&member.participant_id) else {
                continue;
            };
            if session.view.session.conversation_id == member.conversation_id
                && old.epoch == member.membership_epoch
                && old.identity == member.identity_id
            {
                if let Some(join) = old.assistant.get() {
                    retired.invalidate(&join.lifetime);
                }
            }
        }
        // Drop the roster before dispatching notifications.
        drop(directory);
    }
}

impl Store {
    /// Close the same admission gate used by provider creation before taking
    /// a host job snapshot. An already issued job retains its cleanup rights.
    pub fn fence_session_hosts(&self, cid: &str, sid: &str) -> Result<()> {
        let owner = self.require_runtime_owner()?;
        let index = owner.memberships.0.get().ok_or_else(Error::storage)?;
        let mut retired = Withdrawals::default();
        let directory = index.directory.write().map_err(|_| Error::storage())?;
        let session = directory
            .sessions
            .get(sid)
            .filter(|s| s.view.session.conversation_id == cid)
            .ok_or_else(Error::forbidden)?;
        session.closing_hosts.store(true, Ordering::Release);
        for member in session.original.values() {
            if let Some(join) = member.assistant.get() {
                // Only the end of the whole Session fences its hosts. Say so
                // before the waiters wake, unless this place was lost before.
                if join.current() {
                    join.ended.store(true, Ordering::Release);
                }
                retired.invalidate(&join.lifetime);
            }
        }
        drop(directory);
        Ok(())
    }

    pub fn session_hosts_open(&self, cid: &str, sid: &str) -> Result<bool> {
        let owner = self.require_runtime_owner()?;
        let index = owner.memberships.0.get().ok_or_else(Error::storage)?;
        let directory = index.directory.read().map_err(|_| Error::storage())?;
        Ok(directory.sessions.get(sid).is_some_and(|s| {
            s.view.session.conversation_id == cid
                && !s.closing_hosts.load(Ordering::Acquire)
                && s.view.is_open()
        }))
    }

    /// Called after the original creation guard but before committing its
    /// issuance. An uncertain commit retains custody until reconciliation.
    pub(crate) fn hold_assistant_provider(
        &self,
        cid: &str,
        sid: &str,
        delivery: &str,
    ) -> Result<()> {
        self.hold_provider(cid, sid, format!("assistant:{delivery}"))
    }

    /// Both initial SIP (including private consultation) and replacement
    /// INVITEs own a cleanup obligation from the first possible submission.
    pub(crate) fn hold_telephone_provider(
        &self,
        cid: &str,
        sid: &str,
        record: &str,
        replacement: bool,
    ) -> Result<()> {
        let owner = self.require_runtime_owner()?;
        // Before a Session host is mounted the installation scan adopts
        // committed submissions. There is no host join to race at that point.
        if owner.memberships.0.get().is_none() {
            return Ok(());
        }
        let kind = if replacement {
            "sip-replacement"
        } else {
            "sip"
        };
        self.hold_provider(cid, sid, format!("{kind}:{record}"))
    }

    pub(crate) fn hold_voice_provider(&self, cid: &str, sid: &str, key: String) -> Result<()> {
        self.hold_provider(cid, sid, key)
    }

    pub(crate) fn restore_voice_releases(
        &self,
        voice: &crate::transitions::provider_sessions::journal::Index,
    ) -> Result<()> {
        let owner = self.require_runtime_owner()?;
        let Some(installed) = owner.memberships.0.get() else {
            return Ok(());
        };
        let bound = owner.session_writer.get().ok_or_else(Error::storage)?;
        let mut active = voice.releases()?;
        active.extend(bound.private_executions.initial_releases()?);
        active.extend(bound.assistants.releases()?);
        let mut directory = installed.directory.write().map_err(|_| Error::storage())?;
        bound.releases.merge(
            &mut directory.providers,
            installed.limits.operation_receipts,
        )?;
        for release in active {
            if !directory.providers.contains(&release)
                && directory.providers.len() as u64 >= installed.limits.operation_receipts
            {
                return Err(Error::storage());
            }
            directory.providers.insert(release);
        }
        Ok(())
    }

    fn hold_provider(&self, cid: &str, sid: &str, key: String) -> Result<()> {
        let owner = self.require_runtime_owner()?;
        let index = owner.memberships.0.get().ok_or_else(Error::storage)?;
        let mut directory = index.directory.write().map_err(|_| Error::storage())?;
        let session = directory.sessions.get(sid).ok_or_else(Error::forbidden)?;
        if session.view.session.conversation_id != cid
            || session.closing_hosts.load(Ordering::Acquire)
            || !session.view.is_open()
        {
            return Err(Error::forbidden());
        }
        if directory.providers.len() as u64 >= index.limits.operation_receipts {
            return Err(Error::new(
                "capacity-exceeded",
                "Provider release capacity exhausted",
            ));
        }
        if !directory.providers.insert((cid.into(), sid.into(), key)) {
            return Err(Error::new(
                "reconciliation-required",
                "Provider already issued",
            ));
        }
        Ok(())
    }

    pub(crate) fn release_assistant_provider(
        &self,
        cid: &str,
        sid: &str,
        delivery: &str,
    ) -> Result<()> {
        self.retire_provider_release(cid, sid, format!("assistant:{delivery}"))
    }

    pub(crate) fn retire_provider_release(&self, cid: &str, sid: &str, key: String) -> Result<()> {
        let owner = self.require_runtime_owner()?;
        // An observation before installation is covered by the startup scan.
        let Some(index) = owner.memberships.0.get() else {
            return Ok(());
        };
        let mut directory = index.directory.write().map_err(|_| Error::storage())?;
        directory.providers.remove(&(cid.into(), sid.into(), key));
        Ok(())
    }

    // An empty roster or a terminal child cannot participate in a future
    // Session join. Such a provider requires independent reconciliation.
    pub(crate) fn require_attached_providers(&self, cid: &str) -> Result<()> {
        let owner = self.require_runtime_owner()?;
        let index = owner.memberships.0.get().ok_or_else(Error::storage)?;
        let directory = index.directory.read().map_err(|_| Error::storage())?;
        for (conversation, sid, _) in directory
            .providers
            .range((cid.to_owned(), String::new(), String::new())..)
        {
            if conversation != cid {
                break;
            }
            if !directory.sessions.get(sid.as_str()).is_some_and(|s| {
                s.view.session.conversation_id == cid
                    && !matches!(
                        s.view.session.state.as_str(),
                        "ended" | "rejected" | "cancelled" | "failed"
                    )
            }) {
                return Err(Error::new(
                    "reconciliation-required",
                    "Provider has no live Session to release it",
                ));
            }
        }
        Ok(())
    }

    /// An empty host registry after restart cannot establish release of a
    /// call whose original provider receipt still lacks terminal evidence.
    pub fn require_session_provider_releases(&self, cid: &str, sid: &str) -> Result<()> {
        self.free_unanswered_calls_of(sid)?;
        let owner = self.require_runtime_owner()?;
        let index = owner.memberships.0.get().ok_or_else(Error::storage)?;
        let directory = index.directory.read().map_err(|_| Error::storage())?;
        if directory
            .providers
            .range((cid.to_owned(), sid.to_owned(), String::new())..)
            .next()
            .is_some_and(|(c, s, _)| c == cid && s == sid)
        {
            return Err(Error::new(
                "reconciliation-required",
                "Session provider cleanup is unconfirmed",
            ));
        }
        Ok(())
    }

    /// Take this before a check of the group, then wait on it after a refusal.
    pub fn assistant_group(&self, session_id: &str) -> Result<AssistantGroup> {
        let owner = self.require_runtime_owner()?;
        let index = owner.memberships.0.get().ok_or_else(Error::forbidden)?;
        let directory = index.directory.read().map_err(|_| Error::storage())?;
        let session = directory
            .sessions
            .get(session_id)
            .ok_or_else(Error::forbidden)?;
        Ok(AssistantGroup(
            session.audience.get_or_init(Generation::default).clone(),
        ))
    }

    /// Match a committed Accept notification to the current original member.
    /// A late replay from an earlier join in the same epoch cannot start work.
    pub fn assistant_join(
        &self,
        actor: &Actor,
        request: &Request,
    ) -> Result<Option<Arc<AssistantJoin>>> {
        if !matches!(request.action, Action::Accept { .. }) {
            return Err(Error::forbidden());
        }
        actor.require("session.accept")?;
        let owner = self.require_runtime_owner()?;
        let index = owner.memberships.0.get().ok_or_else(Error::forbidden)?;
        // A job signal can safely observe the last settled roster while a
        // writer is pending. It confers no permission to send or export.
        let directory = index.directory.read().map_err(|_| Error::storage())?;
        let Some(session) = directory.sessions.get(request.session_id.as_str()) else {
            return Ok(None);
        };
        if directory
            .suspended
            .contains_key(request.session_id.as_str())
            || !session.generation.current()
            || session.closing_hosts.load(Ordering::Acquire)
            || !session.view.is_open()
            || !matches!(
                session.view.session.state.as_str(),
                "accepted" | "ready" | "active"
            )
        {
            return Ok(None);
        }
        if session.view.session.conversation_id != request.conversation_id
            || !session
                .source
                .as_deref()
                .is_some_and(|id| actor.permits_recipient(id))
        {
            return Err(Error::forbidden());
        }
        Ok(session.original.iter().find_map(|(pid, member)| {
            let join = member.assistant.get()?;
            (join.current()
                && member.active
                && member.present_role.is_some()
                && member.epoch == join.epoch
                && member.identity == actor.identity_id
                && request.by_participant.as_ref().is_none_or(|by| by == pid)
                && request.expected_revision == Some(join.accepted_at_revision))
            .then(|| join.clone())
        }))
    }
}

const RESTART_SCAN: &str = "SELECT d.conversation_id,d.session_id,'assistant:' || p.delivery_id
         FROM native_assistant_providers p LEFT JOIN context_deliveries d ON d.id=p.delivery_id
         WHERE p.creation_started=1 AND p.closed_at IS NULL
           AND (p.provider_ref IS NOT NULL OR p.rejected_at IS NULL)
         UNION ALL
         SELECT json_extract(source_json,'$.request.conversation_id'),
                json_extract(source_json,'$.request.session_id'),'voice:' || id
         FROM provider_session_voice WHERE create_started=1 AND closed_at IS NULL
         UNION ALL
         SELECT json_extract(i.source_json,'$.conversation_id'),
                json_extract(i.source_json,'$.session_id'),'sip:' || i.operation_record_id
         FROM initial_telephone_operations i
         WHERE i.signaling_started=1 AND NOT EXISTS(
              SELECT 1 FROM external_operation_effects e
              WHERE e.id=i.operation_record_id || '-cleanup'
                AND e.operation_record_id=i.operation_record_id AND e.state='confirmed'
                AND e.provider='sip-initial' AND e.provider_ref=i.sip_call_id
                AND e.compensates_effect_id=i.effect_id)
         UNION ALL
         SELECT o.conversation_id,o.session_id,'sip-replacement:' || n.operation_record_id
         FROM native_replacements n
         JOIN operations o ON o.record_id=n.operation_record_id
         JOIN native_replacement_steps s ON s.operation_record_id=n.operation_record_id
              AND s.phase='start' AND s.started=1
         LEFT JOIN operation_effects issued ON issued.id=s.effect_id
              AND issued.operation_record_id=n.operation_record_id AND issued.provider='native-replacement-start'
         WHERE (json_type(n.plan_json,'$.telephone_route') IS NOT NULL
            OR json_extract(issued.observation_json,'$.transport')='sip'
            OR EXISTS(SELECT 1 FROM telephone_replacement_resources r WHERE r.operation_record_id=n.operation_record_id))
            AND NOT EXISTS(
              SELECT 1 FROM telephone_connection_lifetimes l
              JOIN telephone_replacement_resources r ON r.operation_record_id=l.operation_record_id
              JOIN operation_effects allocated ON allocated.id=r.effect_id AND allocated.operation_record_id=l.operation_record_id
              WHERE l.operation_record_id=n.operation_record_id AND l.retired=1
                AND l.runtime_epoch=n.runtime_epoch AND l.generation=n.generation
                AND l.connection_id=n.candidate_connection_id AND r.runtime_epoch=n.runtime_epoch
                AND allocated.provider='telephone-replacement-resources' AND allocated.state='confirmed'
                AND issued.state='confirmed' AND allocated.correlation_key=issued.correlation_key
                AND json_extract(s.observation_json,'$.call_reference.kind')='sip.call-id'
                AND json_extract(s.observation_json,'$.call_reference.value')=issued.correlation_key)
         LIMIT ?1";

// One bounded installation scan of the existing provider recovery ledger.
// Never turn these facts into an authorization or resubmit a provider call.
pub(super) fn restore_providers(
    connection: &rusqlite::Connection,
    capacity: u64,
) -> Result<BTreeSet<(String, String, String)>> {
    let mut pending = BTreeSet::new();
    let mut statement = connection
        .prepare(RESTART_SCAN)
        .map_err(|_| Error::storage())?;
    let rows = statement
        .query_map([capacity.saturating_add(1)], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?))
        })
        .map_err(|_| Error::storage())?;
    for row in rows {
        if pending.len() as u64 >= capacity || !pending.insert(row.map_err(|_| Error::storage())?) {
            return Err(Error::storage());
        }
    }
    Ok(pending)
}

#[cfg(test)]
mod recovery_tests {
    use super::*;

    /// The migrated schema, with its real columns, checks, unique keys and
    /// views. Parent rows (foreign keys) and the mutation triggers are out of
    /// scope here: every case states ledger facts directly, including ones
    /// those guards would refuse to let a live writer reach.
    fn installed() -> (tempfile::TempDir, rusqlite::Connection) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.sqlite3");
        drop(crate::Store::initialize(&path, Default::default()).unwrap());
        let c = rusqlite::Connection::open(&path).unwrap();
        c.pragma_update(None, "foreign_keys", false).unwrap();
        let triggers: Vec<String> = c
            .prepare("SELECT name FROM sqlite_schema WHERE type='trigger'")
            .unwrap()
            .query_map([], |r| r.get(0))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        for name in triggers {
            c.execute_batch(&format!("DROP TRIGGER \"{name}\""))
                .unwrap();
        }
        (dir, c)
    }

    /// One assistant provider; a provider reference implies its creation.
    fn assistant(
        c: &rusqlite::Connection,
        id: &str,
        started: bool,
        closed: Option<i64>,
        provider: Option<&str>,
        rejected: Option<i64>,
    ) {
        c.execute(
            "INSERT INTO context_deliveries(id,conversation_id,session_id,provider,watermark,
                selection_json,state,created_at,updated_at,sequence)
             SELECT ?1,'c','s','fixture',0,'{}','prepared',1,1,count(*)+1 FROM context_deliveries",
            [id],
        )
        .unwrap();
        c.execute(
            "INSERT INTO native_assistant_providers(delivery_id,owner_id,operation_id,
                context_credential_id,connection_id,ready_sequence,generation,runtime_epoch,
                endpoint_id,endpoint_json,audience_json,attempt_id,prepared_expires_at,
                creation_started,creation_expires_at,provider_ref,created_at,rejected_at,closed_at)
             VALUES(?1,'owner',?1,'credential','connection',1,1,'run','endpoint','{}','[]',
                ?1,100,?2,iif(?2,100,NULL),?3,iif(?3 IS NULL,NULL,10),?4,?5)",
            rusqlite::params![id, started, provider, rejected, closed],
        )
        .unwrap();
    }

    fn voice(c: &rusqlite::Connection, id: &str, started: bool) {
        c.execute(
            "INSERT INTO provider_session_voice(id,invitation_record_id,caller_credential_id,
                target_participant_id,endpoint_id,source_json,policy_json,projection_json,
                expires_at,create_started,create_effect_id,attempt_runtime)
             VALUES(?1,?1,'credential','participant','endpoint',
                '{\"request\":{\"conversation_id\":\"c\",\"session_id\":\"s\"}}','{}','{}',100,
                ?2,iif(?2,?1||'-create',NULL),iif(?2,'run',NULL))",
            rusqlite::params![id, started],
        )
        .unwrap();
    }

    /// One signalled initial call and its confirmed cleanup. The schema
    /// derives which attempt a cleanup compensates from the call itself.
    fn initial(c: &rusqlite::Connection, id: &str, cleanup_ref: &str) {
        c.execute(
            "INSERT INTO initial_telephone_operations(operation_record_id,parent_record_id,
                parent_kind,caller_credential_id,target_participant_id,endpoint_id,source_json,
                policy_json,allocation_started,attempt_id,attempt_runtime,runtime_connection_id,
                sip_call_id,signaling_started,effect_id)
             VALUES(?1,?1,'invitation','credential','participant','endpoint',
                '{\"conversation_id\":\"c\",\"session_id\":\"s\"}','{}',1,?1,'run',?1,'orig',1,'attempt')",
            [id],
        )
        .unwrap();
        c.execute(
            "INSERT INTO external_effects(id,operation_record_id,provider,idempotency_key,state,
                provider_ref,created_at,updated_at)
             VALUES(?1||'-cleanup',?1,'sip-initial',?1||'-cleanup','confirmed',?2,1,1)",
            [id, cleanup_ref],
        )
        .unwrap();
    }

    /// One started telephone replacement whose start effect is `state`.
    fn replacement(c: &rusqlite::Connection, plan: &str, state: &str, observed: Option<&str>) {
        c.execute_batch(
            "INSERT INTO operations(record_id,tenant_id,owner_id,operation_id,digest,command_type,
                conversation_id,session_id,state,created_at,updated_at)
             VALUES('swap','tenant','owner','swap',printf('%064d',0),'connection.replace','c','s',
                'preparing',1,1);",
        )
        .unwrap();
        c.execute(
            "INSERT INTO native_replacements(operation_record_id,credential_id,runtime_epoch,
                original_digest,reservation_id,candidate_connection_id,candidate_runtime_id,
                generation,plan_json,selection_json,plan_digest,expires_at)
             VALUES('swap','credential','run','digest','reservation','new','runtime',2,?1,'{}',
                'digest',100)",
            [plan],
        )
        .unwrap();
        effect(
            c,
            "invite",
            "native-replacement-start",
            r#"{"transport":"sip"}"#,
            state,
            "call-a",
        );
        c.execute(
            "INSERT INTO native_replacement_steps(operation_record_id,phase,attempt_id,effect_id,
                started,observation_json) VALUES('swap','start','attempt','invite',1,?1)",
            [observed],
        )
        .unwrap();
    }

    fn effect(
        c: &rusqlite::Connection,
        id: &str,
        provider: &str,
        observation: &str,
        state: &str,
        call: &str,
    ) {
        c.execute(
            "INSERT INTO operation_effects(id,operation_record_id,provider,correlation_key,
                idempotency_mode,state,observation_json) VALUES(?1,'swap',?2,?3,'none',?4,?5)",
            [id, provider, call, state, observation],
        )
        .unwrap();
    }

    /// The confirmed media allocation and retired lifetime of the candidate.
    fn media(c: &rusqlite::Connection, call: &str) {
        effect(
            c,
            "media",
            "telephone-replacement-resources",
            "{}",
            "confirmed",
            call,
        );
        c.execute_batch(
            "INSERT INTO telephone_replacement_resources(operation_record_id,runtime_epoch,
                attempt_id,effect_id,descriptor_json) VALUES('swap','run','media','media','{}');
             INSERT INTO telephone_connection_lifetimes VALUES('swap','new','run',2,1);",
        )
        .unwrap();
    }

    const CALL_A: &str = r#"{"call_reference":{"kind":"sip.call-id","value":"call-a"}}"#;

    #[test]
    fn only_exact_terminal_provider_evidence_drops_a_restart_obligation() {
        let (_dir, c) = installed();
        assistant(&c, "a", true, None, None, None);
        assistant(&c, "b", true, None, Some("external"), Some(11));
        assistant(&c, "c", true, None, None, Some(11));
        assistant(&c, "d", true, Some(12), Some("closed"), None);
        voice(&c, "a", true);
        initial(&c, "a", "wrong");
        for _ in 0..2 {
            let pending = restore_providers(&c, 4).unwrap();
            assert_eq!(pending.len(), 4);
            for key in ["assistant:a", "assistant:b", "voice:a", "sip:a"] {
                assert!(pending.contains(&("c".into(), "s".into(), key.into())));
            }
            assert!(restore_providers(&c, 3).is_err());
        }
        c.execute_batch(
            "UPDATE external_effects SET provider_ref='orig';
                         UPDATE provider_session_voice SET closed_at=14;",
        )
        .unwrap();
        assert_eq!(restore_providers(&c, 2).unwrap().len(), 2);
        // An issued start with no known media and a crossed call
        // reference both stay outstanding across repeated recovery.
        replacement(&c, r#"{"telephone_route":{}}"#, "submitting", None);
        for _ in 0..2 {
            assert!(restore_providers(&c, 4).unwrap().contains(&(
                "c".into(),
                "s".into(),
                "sip-replacement:swap".into()
            )));
        }
        c.execute("UPDATE operation_effects SET state='confirmed'", [])
            .unwrap();
        c.execute(
            "UPDATE native_replacement_steps SET observation_json=?1",
            [CALL_A],
        )
        .unwrap();
        media(&c, "other");
        assert_eq!(restore_providers(&c, 4).unwrap().len(), 3);
        c.execute_batch("UPDATE operation_effects SET correlation_key='call-a' WHERE id='media'")
            .unwrap();
        assert_eq!(restore_providers(&c, 4).unwrap().len(), 2);
        c.execute_batch("DELETE FROM context_deliveries WHERE id='a'")
            .unwrap();
        assert!(restore_providers(&c, 4).is_err());
    }

    /// ALIGN-028: one fully released replacement start and one confirmed SIP
    /// initial cleanup on the migrated schema. Every release conjunct holds.
    fn released() -> (tempfile::TempDir, rusqlite::Connection) {
        let (dir, c) = installed();
        replacement(&c, r#"{"telephone_route":{}}"#, "confirmed", Some(CALL_A));
        media(&c, "call-a");
        initial(&c, "i", "orig");
        (dir, c)
    }

    fn keys(c: &rusqlite::Connection) -> Vec<String> {
        restore_providers(c, 8)
            .unwrap()
            .into_iter()
            .map(|(cid, sid, key)| {
                assert_eq!((cid.as_str(), sid.as_str()), ("c", "s"));
                key
            })
            .collect()
    }

    /// ALIGN-028 A1 to A10: each release conjunct, falsified alone in an
    /// otherwise exact row, keeps the restart obligation. Nothing is inferred.
    #[test]
    fn each_release_conjunct_alone_keeps_the_restart_obligation() {
        let (_dir, c) = released();
        assert!(keys(&c).is_empty(), "the exact evidence releases both");
        for (mutant, change, kept) in [
            ("A1 retired", "UPDATE telephone_connection_lifetimes SET retired=0", "sip-replacement:swap"),
            ("A2 lifetime epoch", "UPDATE telephone_connection_lifetimes SET runtime_epoch='prior'", "sip-replacement:swap"),
            ("A3 generation", "UPDATE telephone_connection_lifetimes SET generation=3", "sip-replacement:swap"),
            ("A4 connection", "UPDATE telephone_connection_lifetimes SET connection_id='old'", "sip-replacement:swap"),
            ("A5 resource epoch", "UPDATE telephone_replacement_resources SET runtime_epoch='prior'", "sip-replacement:swap"),
            ("A6 allocation", "UPDATE operation_effects SET state='submitting' WHERE id='media'", "sip-replacement:swap"),
            ("A7 issued start", "UPDATE operation_effects SET state='submitting' WHERE id='invite'", "sip-replacement:swap"),
            ("A8 reference kind", "UPDATE native_replacement_steps SET observation_json='{\"call_reference\":{\"kind\":\"tel\",\"value\":\"call-a\"}}'", "sip-replacement:swap"),
            ("A14 reference value", "UPDATE native_replacement_steps SET observation_json='{\"call_reference\":{\"kind\":\"sip.call-id\",\"value\":\"call-b\"}}'", "sip-replacement:swap"),
            ("A9 compensated attempt", "INSERT INTO provider_session_voice(id,invitation_record_id,caller_credential_id,target_participant_id,endpoint_id,source_json,policy_json,projection_json,expires_at,create_started,create_effect_id,attempt_runtime,end_started,end_effect_id,end_runtime,provider_id,closed_at) VALUES('v','v','credential','participant','endpoint','{}','{}','{}',100,1,'other','run',1,'i-cleanup','run','v',12)", "sip:i"),
            ("A10 cleanup provider", "UPDATE external_effects SET provider='sip-replacement',observation_json='{\"compensates\":\"attempt\"}'", "sip:i"),
            ("cleanup state", "UPDATE external_effects SET state='submitting'", "sip:i"),
        ] {
            c.execute_batch(&format!("BEGIN; {change};")).unwrap();
            assert_eq!(keys(&c), vec![kept.to_owned()], "{mutant}");
            c.execute_batch("ROLLBACK").unwrap();
        }
    }

    /// ALIGN-028 A11 to A13: work that never started owes no release, while
    /// the same row once started does.
    #[test]
    fn only_started_provider_work_is_held_as_an_obligation() {
        let (_dir, c) = released();
        voice(&c, "v", false);
        assistant(&c, "d", false, None, None, None);
        c.execute_batch(
            "UPDATE native_replacement_steps SET started=0,observation_json=NULL;
             UPDATE telephone_connection_lifetimes SET retired=0;",
        )
        .unwrap();
        assert!(keys(&c).is_empty(), "nothing has started");
        for (mutant, start, key) in [
            (
                "A11 voice",
                "UPDATE provider_session_voice SET create_started=1,
                    create_effect_id='v-create',attempt_runtime='run'",
                "voice:v",
            ),
            (
                "A12 assistant",
                "UPDATE native_assistant_providers SET creation_started=1,creation_expires_at=100",
                "assistant:d",
            ),
            (
                "A13 replacement step",
                "UPDATE native_replacement_steps SET started=1",
                "sip-replacement:swap",
            ),
        ] {
            c.execute_batch(&format!("BEGIN; {start};")).unwrap();
            assert_eq!(keys(&c), vec![key.to_owned()], "{mutant}: started");
            c.execute_batch("ROLLBACK").unwrap();
        }
    }

    /// ALIGN-028 vocabulary: the migrated schema refuses a replacement start
    /// or media allocation whose effect names any other provider, so the
    /// scan and every writer spell both the way these installed guards do.
    #[test]
    fn the_restart_scan_spells_replacement_providers_as_the_schema_enforces() {
        let dir = tempfile::tempdir().unwrap();
        let store = crate::Store::initialize(&dir.path().join("state.sqlite3"), Default::default())
            .unwrap();
        let scanned = |column: &str| {
            let scan = RESTART_SCAN.to_owned();
            let (_, rest) = scan.split_once(&format!("{column}='")).unwrap();
            format!("'{}'", rest.split_once('\'').unwrap().0)
        };
        let guards = |table: &str, marker: &str| -> Vec<String> {
            store
                .connection()
                .unwrap()
                .prepare(
                    "SELECT sql FROM sqlite_schema WHERE type='trigger' AND tbl_name=?1
                     AND instr(sql,?2)>0",
                )
                .unwrap()
                .query_map([table, marker], |r| r.get(0))
                .unwrap()
                .collect::<rusqlite::Result<_>>()
                .unwrap()
        };
        let birth = guards("operation_effects", "'effect-birth'");
        assert_eq!(birth.len(), 1, "one guard admits a new start effect");
        assert!(birth[0].contains(&scanned("issued.provider")));
        let binding = guards(
            "telephone_replacement_resources",
            "resource binding mismatch",
        );
        assert_eq!(binding.len(), 1, "one guard binds the media allocation");
        assert!(binding[0].contains(&format!("e.provider={}", scanned("allocated.provider"))));
    }
}
