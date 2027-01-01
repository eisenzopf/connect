//! Startup discovers public and numeric Session addresses from the journal.
//! Never restore live membership, issuer rights or media from this index.
use super::*;
use crate::canonical_session_codecs::aggregate::{Plan as CodecPlan, Snapshot as CodecSnapshot};
use close_journal::{Ordered, Subject};
use connect_durable::session_journal::{Entry, SUBJECT_CONVERSATION_CLOSE};

#[derive(Clone, Debug, Eq, PartialEq)]
struct Address {
    tenant_k: i64,
    conversation_k: i64,
    session_k: i64,
    conversation: ConversationId,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct Catalog {
    pub(super) has_closes: bool,
    pub(super) ends: end_attempt::Fold,
    pub(crate) codecs: CodecSnapshot,
    pub(super) mains: projection::Mains,
    pub(crate) decisions: crate::session_runtime::replace::decisions::Snapshot,
    pub(super) observed: observed::Observed,
    subjects: HashMap<SessionKey, Address>,
    numeric: HashMap<(i64, i64), SessionKey>,
}

/// The catalog only establishes ordered addresses and terminal markers.
/// Full typed replay remains mandatory before the owner may be restored.
pub(super) enum Update {
    Opening(Member),
    Command {
        terminal: bool,
        end: bool,
        accepted: Option<Member>,
        left: Option<String>,
    },
    Withdrawal(bool, String),
    Lifecycle(bool),
    Movement(Option<String>),
}

impl Update {
    pub(super) fn terminal(&self) -> bool {
        matches!(
            self,
            Self::Command { terminal: true, .. }
                | Self::Withdrawal(true, _)
                | Self::Lifecycle(true)
        )
    }
}

impl Catalog {
    #[cfg(test)]
    pub(crate) async fn load(journal: &Arc<Durable>) -> connect_durable::Result<Self> {
        Self::load_installed(
            journal,
            connect_protocol::Limits::default().operation_receipts,
        )
        .await
    }

    /// Scan every subject before any recovered owner is made visible.
    /// Authentication here cannot publish a closure. Installed activation
    /// must stage the typed Session replay and projections before serving.
    pub(crate) async fn load_installed(
        journal: &Arc<Durable>,
        receipt_capacity: u64,
    ) -> connect_durable::Result<Self> {
        // No adapter proves an external leg absent at startup yet: every owner
        // is unknown, so those interrupted ends stay fenced and are reported
        // for reconciliation.
        Self::load_installed_with(journal, receipt_capacity, &|legs| {
            end_attempt::proven_absent(legs, &|_| end_attempt::Holder::Unknown)
        })
        .await
    }

    /// Settle interrupted ends whose release a restart proves before any
    /// Session is recovered, then load the catalog that includes them.
    pub(crate) async fn load_installed_with(
        journal: &Arc<Durable>,
        receipt_capacity: u64,
        absent: &dyn Fn(&[end_attempt::Leg]) -> bool,
    ) -> connect_durable::Result<Self> {
        let capacity = usize::try_from(receipt_capacity)
            .map_err(|_| Storage::Invalid("Conversation close capacity"))?;
        let (mut catalog, mut closes) = Self::load_registered(journal, capacity).await?;
        let (settled, fenced) = catalog.ends.recovered_settlements(journal, absent)?;
        if fenced > 0 {
            tracing::warn!(
                target: "connect_service::session_end",
                fenced,
                "Interrupted Session ends stay fenced: reconciliation required"
            );
        }
        if !settled.is_empty() {
            // Private Task effects and their public parent are inseparable,
            // including the ordinary event capacity debit on cold recovery.
            for batch in settled {
                journal
                    .write(move |tx| match batch {
                        end_attempt::Recovery::Sessions(facts) => tx.append_session_facts(&facts),
                        end_attempt::Recovery::Task(pair) => tx.append_task_session(pair.as_ref()),
                    })
                    .await?;
            }
            (catalog, closes) = Self::load_registered(journal, capacity).await?;
        }
        if closes.requires_history() {
            closes
                .verify_archives(journal)
                .map_err(|_| Storage::Invalid("invalid Conversation close archive"))?;
        }
        Ok(catalog)
    }

    /// A private scan is not authority to publish a close. Recovery must
    /// verify each Session and the sealed historical roster via Ordered::restore.
    pub(super) async fn load_registered(
        journal: &Arc<Durable>,
        capacity: usize,
    ) -> connect_durable::Result<(Self, Ordered)> {
        let subject = Subject::register(SUBJECT_CONVERSATION_CLOSE)
            .map_err(|_| Storage::Invalid("unregistered journal subject"))?;
        let mut closes = Ordered::new(subject, capacity, journal);
        let ids = journal.ids().clone();
        let installation = journal.installation_id();
        journal
            .read(move |read| {
                let catalog = Self::scan(read, &ids, &installation, &mut closes)?;
                Ok((catalog, closes))
            })
            .await
            .map(|done| done.value)
    }

    /// A device or replacement has its own numeric operation address. Resolve its
    /// Session through the opening already seen at this journal position.
    /// A later opening cannot satisfy an earlier movement.
    pub(super) fn check_movement(
        &self,
        history: &Ordered,
        entry: &Entry,
        source: &connect_durable::OperationSource,
    ) -> connect_durable::Result<()> {
        let invalid = || Storage::Invalid("crossed movement Session address");
        let f = &entry.fact;
        let session_k = f.session_k.ok_or_else(invalid)?;
        let key = self
            .numeric
            .get(&(f.tenant_k, session_k))
            .ok_or_else(invalid)?;
        let address = self.subjects.get(key).ok_or_else(invalid)?;
        if key.session.as_str() != source.session_id
            || address.conversation.as_str() != source.conversation_id
            || address.session_k != session_k
            || address.tenant_k != f.tenant_k
            || f.conversation_k != Some(address.conversation_k)
        {
            return Err(invalid());
        }
        history.movement(key, &address.conversation, entry, source)
    }

    fn scan(
        read: &connect_durable::Reads<'_>,
        ids: &connect_durable::IdCodec,
        installation: &[u8; 16],
        closes: &mut Ordered,
    ) -> connect_durable::Result<Self> {
        let mut pending = None;
        let mut task_receipt = false;
        let mut joining = Vec::new();
        // A group may straddle two reader pages. Do not admit another
        // mutation or a truncated tail into this installation.
        let mut progress = std::collections::VecDeque::<Fact>::new();
        let mut next = 0i64;
        let mut catalog = Self::default();

        loop {
            let page = read.session_recovery(next, 128)?;
            let more = page.len() == 128;
            for mut entry in page {
                if Some(entry.seq) != next.checked_add(1) {
                    return Err(Storage::Invalid("Session sequence gap"));
                }
                next = entry.seq;
                catalog.observed.note(&entry);
                connect_store::Store::observe_consultation(&mut joining, &entry, ids, installation)
                    .map_err(|_| Storage::Invalid("crossed consultation group"))?;
                if std::mem::take(&mut task_receipt)
                    && !connect_store::Store::is_task_session_receipt(&entry)
                {
                    return Err(Storage::Invalid("missing Session task effect"));
                }
                if let Some(expected) = progress.pop_front() {
                    if entry.fact != expected {
                        return Err(Storage::Invalid("crossed topology progress"));
                    }
                    continue;
                }
                if entry.fact.subject_kind == connect_durable::session_journal::SUBJECT_ROLE_CHANGE
                {
                    // The Membership reducer validates the original transfer,
                    // order and exact audiences before installation.
                    continue;
                }
                if entry.fact.subject_kind
                    == connect_durable::session_journal::SUBJECT_TOPOLOGY_PROGRESS
                {
                    return Err(Storage::Invalid("orphan topology progress"));
                }
                catalog.ends.check_prefix(read, &entry)?;
                if catalog.ends.observe(&mut entry, ids, installation)? {
                    let f = &entry.fact;
                    let key = catalog
                        .numeric
                        .get(&(f.tenant_k, f.subject_k))
                        .ok_or(Storage::Invalid("orphan end issue"))?;
                    let address = catalog.subjects.get(key).ok_or(Storage::Storage)?;
                    if pending.is_some() || f.conversation_k != Some(address.conversation_k) {
                        return Err(Storage::Invalid("crossed end issue"));
                    }
                    if matches!(f.phase, Phase::Admission { .. }) {
                        let body: Body = serde_json::from_slice(&f.body)
                            .map_err(|_| Storage::Invalid("malformed end admission"))?;
                        if body.tenant != key.tenant.as_str()
                            || body.request.session_id != key.session.as_str()
                            || body.request.conversation_id != address.conversation.as_str()
                        {
                            return Err(Storage::Invalid("crossed end identity"));
                        }
                    }
                    continue;
                }
                let f = &entry.fact;
                if f.subject_kind == connect_durable::session_journal::SUBJECT_CODEC {
                    catalog.codecs.restore(&entry, pending.take(), ids)?;
                    continue;
                }
                if pending.is_some() {
                    return Err(Storage::Invalid("missing codec aggregate"));
                }
                if matches!(
                    f.subject_kind,
                    connect_durable::session_journal::SUBJECT_MOVEMENT
                        | connect_durable::session_journal::SUBJECT_DEVICE
                ) {
                    let source = read.verify_movement(&entry)?;
                    catalog.check_movement(closes, &entry, source)?;
                    if let Some(cut) = replacement::Cut::read(&entry, source)? {
                        let key = (f.tenant_k, f.session_k.ok_or(Storage::Storage)?);
                        let session = catalog.numeric.get(&key).ok_or(Storage::Storage)?;
                        closes.replacement(session, &entry, cut.base)?;
                    }
                    continue;
                }
                // The durable installation rebuilt and authenticated private
                // receipt and retention facts before opening this ordered reader.
                // They carry no membership, delivery or physical authority.
                if matches!(
                    f.subject_kind,
                    connect_durable::session_journal::SUBJECT_DIRECTORY
                        | connect_durable::session_journal::SUBJECT_INVITATION
                        | connect_durable::session_journal::SUBJECT_RETENTION
                        | connect_durable::session_journal::SUBJECT_RECEIPT
                ) {
                    continue;
                }
                if f.subject_kind == connect_durable::session_journal::SUBJECT_HISTORY_SOURCE {
                    connect_store::Store::check_history_source_entry(&entry)
                        .map_err(|_| Storage::Invalid("invalid history source"))?;
                    continue;
                }
                if f.subject_kind == connect_durable::session_journal::SUBJECT_MEMBERSHIP {
                    connect_store::Store::check_membership_entry(&entry)
                        .map_err(|_| Storage::Invalid("invalid membership receipt"))?;
                    continue;
                }
                if matches!(f.subject_kind, 35 | 36) {
                    connect_store::Store::check_communication_entry(&entry)
                        .map_err(|_| Storage::Invalid("invalid communication receipt"))?;
                    continue;
                }
                if f.subject_kind == 32 {
                    connect_store::Store::check_task_effect_entry(&entry)
                        .map_err(|_| Storage::Invalid("invalid task effect"))?;
                    continue;
                }
                if f.subject_kind == connect_durable::session_journal::SUBJECT_PRIVATE_CONSULTATION
                {
                    connect_store::Store::validate_private_execution(&entry)
                        .map_err(|_| Storage::Invalid("invalid private execution"))?;
                    continue;
                }
                if f.subject_kind == connect_durable::session_journal::SUBJECT_NATIVE_DATA_WRITE {
                    connect_store::Store::check_native_data_write(&entry)
                        .map_err(|_| Storage::Invalid("invalid native writer disposition"))?;
                    continue;
                }
                if f.subject_kind == connect_durable::session_journal::SUBJECT_NATIVE_COMMAND {
                    connect_store::Store::check_native_command(&entry)
                        .map_err(|_| Storage::Invalid("invalid native command"))?;
                    continue;
                }
                if f.subject_kind == connect_durable::session_journal::SUBJECT_RELEASE_CUSTODY {
                    connect_store::Store::check_release_custody(&entry)
                        .map_err(|_| Storage::Invalid("invalid release custody"))?;
                    continue;
                }
                if f.subject_kind == connect_durable::session_journal::SUBJECT_ROUTING {
                    connect_store::Store::check_routing(&entry)
                        .map_err(|_| Storage::Invalid("invalid route binding"))?;
                    continue;
                }
                if f.subject_kind == connect_durable::session_journal::SUBJECT_TELEPHONE {
                    connect_store::Store::check_telephone(&entry)
                        .map_err(|_| Storage::Invalid("invalid telephone checkpoint"))?;
                    continue;
                }
                if f.subject_kind == connect_durable::session_journal::SUBJECT_ASSISTANT_LIFECYCLE {
                    connect_store::Store::check_assistant_lifecycle(&entry)
                        .map_err(|_| Storage::Invalid("invalid assistant lifecycle"))?;
                    continue;
                }
                if f.subject_kind == connect_durable::session_journal::SUBJECT_INCOMING_CONTACT {
                    connect_store::Store::check_incoming_contact(&entry)
                        .map_err(|_| Storage::Invalid("invalid incoming contact"))?;
                    continue;
                }
                if f.subject_kind == connect_durable::session_journal::SUBJECT_PROVIDER_EFFECT {
                    connect_store::Store::check_provider_effect(&entry)
                        .map_err(|_| Storage::Invalid("invalid provider effect"))?;
                    continue;
                }
                if f.subject_kind == connect_durable::session_journal::SUBJECT_CREDENTIAL_GRANT {
                    connect_store::Store::check_credential_grant(&entry)
                        .map_err(|_| Storage::Invalid("invalid credential grant"))?;
                    continue;
                }
                if f.subject_kind
                    == connect_durable::session_journal::SUBJECT_CONNECTION_PREPARATION
                {
                    connect_store::Store::check_connection_preparation(&entry)
                        .map_err(|_| Storage::Invalid("invalid connection preparation"))?;
                    continue;
                }
                if f.subject_kind == connect_durable::session_journal::SUBJECT_NATIVE_CONTROL {
                    connect_store::Store::check_native_control(&entry)
                        .map_err(|_| Storage::Invalid("invalid native control"))?;
                    continue;
                }
                if f.subject_kind == connect_durable::session_journal::SUBJECT_NATIVE_ATTEMPT {
                    connect_store::Store::check_native_attempt(&entry)
                        .map_err(|_| Storage::Invalid("invalid native attempt"))?;
                    continue;
                }
                if f.subject_kind == connect_durable::session_journal::SUBJECT_PROTECTED_PARENT {
                    connect_store::Store::check_protected_parent(&entry)
                        .map_err(|_| Storage::Invalid("invalid protected custody"))?;
                    continue;
                }
                if f.subject_kind == connect_durable::session_journal::SUBJECT_TASK_GRANT {
                    connect_store::Store::check_task_grant_entry(&entry)
                        .map_err(|_| Storage::Invalid("invalid task grant"))?;
                    continue;
                }
                if f.subject_kind == connect_durable::session_journal::SUBJECT_RECORD_OBJECT {
                    connect_store::Store::check_record_object_entry(&entry)
                        .map_err(|_| Storage::Invalid("invalid Record object"))?;
                    continue;
                }
                if f.subject_kind == connect_durable::session_journal::SUBJECT_RECORD {
                    connect_store::Store::check_record_entry(&entry)
                        .map_err(|_| Storage::Invalid("invalid Record witness"))?;
                    continue;
                }
                if f.subject_kind == connect_durable::session_journal::SUBJECT_PROVISIONING {
                    connect_store::Store::check_provisioning_entry(&entry)
                        .map_err(|_| Storage::Invalid("invalid provisioning receipt"))?;
                    continue;
                }
                if f.subject_kind == connect_durable::session_journal::SUBJECT_WORK {
                    connect_store::Store::check_work_entry(&entry)
                        .map_err(|_| Storage::Invalid("invalid task receipt"))?;
                    continue;
                }
                if matches!(
                    f.subject_kind,
                    connect_durable::session_journal::SUBJECT_MESSAGE
                        | connect_durable::session_journal::SUBJECT_RECEIPT_STATE
                ) {
                    connect_store::Store::check_message_entry(&entry)
                        .map_err(|_| Storage::Invalid("invalid message journal envelope"))?;
                    continue;
                }
                if matches!(
                    f.subject_kind,
                    connect_durable::session_journal::SUBJECT_ARTIFACT
                        | connect_durable::session_journal::SUBJECT_ARTIFACT_RANGE
                ) {
                    connect_store::Store::replay_artifact_entry(&entry)
                        .map_err(|_| Storage::Invalid("invalid artifact evidence"))?;
                    continue;
                }
                if f.subject_kind == connect_durable::session_journal::SUBJECT_ICE {
                    connect_store::Store::replay_ice_entry(&entry)
                        .map_err(|_| Storage::Invalid("invalid ICE receipt"))?;
                    continue;
                }
                if f.subject_kind == connect_durable::session_journal::SUBJECT_SIGNAL {
                    crate::session_signal::replay(&entry)?;
                    continue;
                }
                if f.subject_kind == connect_durable::session_journal::SUBJECT_EXPIRY {
                    connect_durable::session_journal::verify_expiry(f)?;
                    continue;
                }
                if f.subject_kind == crate::session_runtime::replace::decisions::SUBJECT {
                    catalog.decisions.restore(&entry, read, ids)?;
                    continue;
                }
                if f.subject_kind != SUBJECT_SESSION
                    && f.subject_kind != delivery::SUBJECT_LIFECYCLE
                {
                    closes.conversation(entry)?;
                    continue;
                }
                if f.session_k != Some(f.subject_k)
                    || f.conversation_k.is_none()
                    || f.revision.is_none()
                    || !matches!(f.phase, Phase::Immediate { .. })
                {
                    return Err(Storage::Invalid("crossed Session address"));
                }
                if f.subject_kind == SUBJECT_SESSION {
                    #[derive(Deserialize)]
                    struct Binding {
                        task_intent: Option<String>,
                    }
                    let binding: Binding = serde_json::from_slice(&f.body)
                        .map_err(|_| Storage::Invalid("malformed Session task binding"))?;
                    task_receipt = binding.task_intent.is_some();
                }
                let subject = (f.tenant_k, f.subject_k);
                if f.revision != Some(0) || f.subject_kind == delivery::SUBJECT_LIFECYCLE {
                    let key = catalog
                        .numeric
                        .get(&subject)
                        .ok_or(Storage::Invalid("orphan Session fact"))?;
                    let address = catalog.subjects.get(key).ok_or(Storage::Storage)?;
                    let change = address.update(key, &entry, &mut pending)?;
                    if matches!(&change, Update::Movement(_)) {
                        let movement: topology::Movement = serde_json::from_slice(&f.body)
                            .map_err(|_| Storage::Invalid("malformed topology receipt"))?;
                        movement
                            .validate(f.occurred_ms)
                            .map_err(|_| Storage::Invalid("crossed topology receipt"))?;
                        progress.extend(
                            movement
                                .effect
                                .progress(f)
                                .map_err(|_| Storage::Invalid("invalid topology progress"))?,
                        );
                    }
                    if change.terminal() {
                        catalog
                            .mains
                            .observe(subject, address.conversation_k, false, true);
                    }
                    closes.session(key, &address.conversation, &entry, change)?;
                    continue;
                }
                let b: Body = serde_json::from_slice(&f.body)
                    .map_err(|_| Storage::Invalid("Session opening"))?;
                if catalog.numeric.contains_key(&subject)
                    || b.codec.is_some()
                    || !b.initial
                    || b.terminal
                    || b.base_revision != 0
                    || b.revision != 0
                    || !matches!(b.request.action, Action::Invite { .. })
                    || b.issuer.principal != f.actor_k
                    || !matches!(f.phase, Phase::Immediate { ref mutation_id, .. } if *mutation_id == b.request.operation_id)
                {
                    return Err(Storage::Invalid("duplicate or malformed Session opening"));
                }
                let key = SessionKey {
                    tenant: TenantId::new(b.tenant)
                        .map_err(|_| Storage::Invalid("Session tenant"))?,
                    session: SessionId::new(b.request.session_id)
                        .map_err(|_| Storage::Invalid("Session address"))?,
                };
                let scope = Address {
                    tenant_k: f.tenant_k,
                    conversation_k: f.conversation_k.ok_or(Storage::Storage)?,
                    session_k: f.subject_k,
                    conversation: ConversationId::new(b.request.conversation_id)
                        .map_err(|_| Storage::Invalid("Session conversation"))?,
                };
                catalog
                    .mains
                    .observe(subject, scope.conversation_k, true, false);
                closes.session(&key, &scope.conversation, &entry, Update::Opening(b.issuer))?;
                catalog.numeric.insert(subject, key.clone());
                if catalog.subjects.insert(key, scope).is_some() {
                    return Err(Storage::Invalid("ambiguous public Session"));
                }
            }
            if !more {
                if !joining.is_empty() {
                    return Err(Storage::Invalid("truncated consultation group"));
                }
                if task_receipt {
                    return Err(Storage::Invalid("truncated Session task effect"));
                }
                if !progress.is_empty() {
                    return Err(Storage::Invalid("truncated topology progress"));
                }
                catalog.ends.complete()?;
                closes.scanned(next);
                catalog.observed.scanned(next);
                catalog.has_closes = closes.requires_history();
                if pending.is_some() {
                    return Err(Storage::Invalid("truncated codec aggregate"));
                }
                catalog.codecs.recover_children(read, ids)?;
                return Ok(catalog);
            }
        }
    }
}

impl Address {
    fn update(
        &self,
        key: &SessionKey,
        entry: &Entry,
        pending: &mut Option<CodecPlan>,
    ) -> connect_durable::Result<Update> {
        let f = &entry.fact;
        let invalid = Storage::Invalid("malformed Session catalog entry");
        if f.conversation_k != Some(self.conversation_k) {
            return Err(invalid);
        }
        let sid = key.session.as_str();
        let cid = self.conversation.as_str();
        if f.subject_kind == delivery::SUBJECT_LIFECYCLE {
            let event = delivery::Published::checked(
                f,
                [self.tenant_k, self.conversation_k, self.session_k],
                sid,
                cid,
            )
            .map_err(|_| invalid)?;
            return Ok(Update::Lifecycle(matches!(
                event.data,
                connect_protocol::events::JournalData::SessionEnded(_)
            )));
        }
        if let Ok(body) = serde_json::from_slice::<Body>(&f.body) {
            if body.end_witness.is_some()
                || (body.consultation_parent.is_some()
                    && !body.request.operation_id.starts_with("pvj_"))
                || body.initial
                || body.request.session_id != sid
                || body.request.conversation_id != cid
                || body.tenant != key.tenant.as_str()
                || body.issuer.principal != f.actor_k
                || i64::try_from(body.revision).ok() != f.revision
                || !matches!(&f.phase, Phase::Immediate { mutation_id, .. } if mutation_id == &body.request.operation_id)
            {
                return Err(invalid);
            }
            if let Some(plan) = body.codec {
                let plan = plan.read_from(f).ok_or_else(|| invalid.clone())?;
                if !plan.matches(&body.request, &body.issuer.identity, f) {
                    return Err(invalid);
                }
                *pending = Some(plan);
            }
            return Ok(Update::Command {
                terminal: body.terminal,
                end: matches!(body.request.action, Action::End { .. }),
                accepted: matches!(body.request.action, Action::Accept { .. })
                    .then_some(body.issuer),
                left: match body.request.action {
                    Action::Leave { participant_id } => Some(participant_id),
                    _ => None,
                },
            });
        }
        if let Ok(loss) = serde_json::from_slice::<withdrawal::Withdrawal>(&f.body) {
            if loss.session != sid || i64::try_from(loss.revision).ok() != f.revision {
                return Err(invalid);
            }
            return Ok(Update::Withdrawal(loss.terminal, loss.participant));
        }
        if let Ok(change) = serde_json::from_slice::<topology::Movement>(&f.body) {
            if change.effect.session == sid
                && change.effect.conversation == cid
                && change.issuer.principal == f.actor_k
            {
                let departure = change
                    .effect
                    .handoff
                    .filter(|handoff| handoff.leave)
                    .map(|handoff| handoff.outgoing);
                return Ok(Update::Movement(departure));
            }
        }
        Err(invalid)
    }
}

impl Writer {
    /// The startup index is immutable. Bind new allocations in both directions
    /// under one short lock so concurrent first commands cannot share a key.
    /// A rejected command can retry under the same allocated address.
    pub(super) fn bind_address(
        &self,
        key: &SessionKey,
        directory: &Directory,
        session_k: i64,
        reserve: bool,
    ) -> Result<bool, Refusal> {
        if session_k <= 0 {
            return Err(Refusal::WrongScope);
        }
        let subject = (directory.tenant_k, session_k);
        let address = Address {
            tenant_k: directory.tenant_k,
            conversation_k: directory.conversation_k,
            session_k,
            conversation: directory.conversation.clone(),
        };
        if let Some(scope) = self.catalog.subjects.get(key) {
            return if scope == &address {
                Ok(true)
            } else {
                Err(Refusal::WrongScope)
            };
        }
        if self.catalog.numeric.contains_key(&subject) {
            return Err(Refusal::WrongScope);
        }
        let mut live = self.bindings.lock().map_err(|_| Refusal::Unavailable)?;
        if let Some(known) = live.subjects.get(key) {
            return if known == &address {
                Ok(true)
            } else {
                Err(Refusal::WrongScope)
            };
        }
        if live.numeric.contains_key(&subject) {
            return Err(Refusal::WrongScope);
        }
        if reserve {
            live.numeric.insert(subject, key.clone());
            live.subjects.insert(key.clone(), address);
        }
        Ok(false)
    }

    pub(super) async fn activate_if_cold(
        &self,
        admitted: &Admission,
        session: &SessionId,
        generation: u64,
    ) -> Result<(), Refusal> {
        let directory = &admitted.directory;
        if self.end_unresolved(directory.tenant_k, admitted.session_k) {
            return Err(Refusal::Unavailable);
        }
        let key = SessionKey {
            tenant: directory.tenant.clone(),
            session: session.clone(),
        };
        if !self.bind_address(&key, directory, admitted.session_k, false)? {
            return Ok(());
        }
        match self.runtime.resolve(&key) {
            Ok(slot) => {
                // Another carrier can have a route slot under this public
                // name. That alone cannot replace a committed roster.
                let bound = self.runtime.membership_address(slot, &directory.owner)?;
                return if bound
                    == [
                        directory.tenant_k,
                        directory.conversation_k,
                        admitted.session_k,
                    ] {
                    Ok(())
                } else {
                    Err(Refusal::WrongScope)
                };
            }
            Err(connect_session_runtime::RuntimeError::UnknownSession) => {}
            Err(_) => return Err(Refusal::Unavailable),
        }
        let live = directory.clone();
        let clock = self.clock;
        let deadline = admitted.deadline;
        let duration = std::time::Duration::from_millis(deadline);
        let expires = clock.checked_add(duration).ok_or(Refusal::Unavailable)?;
        let activation = self.recover(
            directory.clone(),
            session.clone(),
            admitted.session_k,
            move || {
                tick(clock) < deadline && live.generation.load(MemoryOrder::Acquire) == generation
            },
        );
        tokio::time::timeout_at(expires, activation)
            .await
            .map_err(|_| Refusal::Unavailable)??;
        Ok(())
    }
}

impl Writer {
    pub(in crate::session_runtime) fn subjects(&self) -> Vec<(SessionKey, ConversationId, i64)> {
        let mut rows: Vec<_> = self
            .catalog
            .subjects
            .iter()
            .map(|(key, address)| (key.clone(), address.conversation.clone(), address.session_k))
            .collect();
        rows.sort_unstable_by_key(|(_, _, number)| *number);
        rows
    }

    pub(super) fn directory_sessions(
        &self,
        directory: &Directory,
    ) -> Result<Vec<(SessionId, i64)>, Refusal> {
        let live = self.bindings.lock().map_err(|_| Refusal::Unavailable)?;
        Ok(self
            .catalog
            .subjects
            .iter()
            .chain(live.subjects.iter())
            .filter(|(key, a)| {
                key.tenant == directory.tenant && a.conversation == directory.conversation
            })
            .map(|(key, a)| (key.session.clone(), a.session_k))
            .collect())
    }

    /// A call that was refused before it was saved. It keeps its name for a
    /// repeat, but it has no roster and nobody is in it. Whatever is done for
    /// every call of a conversation passes it over.
    pub(super) fn never_saved(&self, key: &SessionKey) -> Result<bool, Refusal> {
        if self.views.session(key.session.as_str()).is_some() {
            return Ok(false);
        }
        let Ok(slot) = self.runtime.resolve(key) else {
            return Ok(false);
        };
        self.runtime.read_membership(slot, |roster| {
            roster.phase() == connect_session_runtime::membership::Phase::Reserved
        })
    }

    pub(super) fn lookup_address(
        &self,
        directory: &Directory,
        session: &SessionId,
    ) -> Result<Option<i64>, Refusal> {
        let key = SessionKey {
            tenant: directory.tenant.clone(),
            session: session.clone(),
        };
        let live = self.bindings.lock().map_err(|_| Refusal::Unavailable)?;
        let Some(scope) = self
            .catalog
            .subjects
            .get(&key)
            .or_else(|| live.subjects.get(&key))
        else {
            return Ok(None);
        };
        if (scope.tenant_k, scope.conversation_k, &scope.conversation)
            != (
                directory.tenant_k,
                directory.conversation_k,
                &directory.conversation,
            )
        {
            return Err(Refusal::WrongScope);
        }
        Ok(Some(scope.session_k))
    }
}
