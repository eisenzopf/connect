//! Receipt index of an owner-path assistant session or context update
//! (commands C1 and C2 under decision D6).
//!
//! Boundary exception (transition): the receipt's listing row in
//! `context_deliveries`, its `resource_audiences` rows and the pending
//! `context_delivery` journal fact stay with their existing writer here until
//! the context receipts (C5) and the journal move to connect-durable. Only
//! the accept writes them, once. The operation's progress, effects and final
//! receipt are connect-durable's (`assistant.session` and
//! `assistant.context_update` operations); the service overlays them on the
//! listing by `operation_id`. No live state is written here.
use super::*;

/// Plain values of one accepted assistant request, read under the writer that
/// recorded (or found) its receipt row. Holds no authority interval: the read
/// it came from is dropped before any provider IO.
pub struct AssistantReceiptIndex {
    pub delivery: String,
    /// The receipt row was written by this call (false: it existed).
    pub created: bool,
    pub owner: String,
    pub credential: String,
    pub endpoint_id: String,
    pub conversation_id: String,
    pub session_id: String,
    pub connection_id: String,
    pub generation: u64,
    pub context_json: String,
    pub endpoint: Value,
    /// Source lease end (Unix seconds): the earlier of the context and
    /// route credentials' expiry.
    pub expires_at: i64,
    /// What an observation source of this session is bound to.
    pub observation: Arc<AssistantObservationOrigin>,
}

/// The accepted destination of an owner-path session, as its observation
/// source binds it: the native origin, the context credential, endpoint and
/// the audience at accept. Liveness and memory come from the owner (see
/// [`OwnedAssistantMemory`]); current authority is re-resolved from the
/// authority tables on every check. Nothing here reads the C1 tables.
#[derive(Clone)]
pub struct AssistantObservationOrigin {
    origin: NativeMediaOrigin,
    runtime: String,
    credential: String,
    endpoint_id: String,
    endpoint_json: String,
    audience: Vec<(String, u64)>,
    expires_at: i64,
}
impl std::fmt::Debug for AssistantObservationOrigin {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("AssistantObservationOrigin(redacted)")
    }
}
impl AssistantObservationOrigin {
    pub fn connection_id(&self) -> &str {
        self.origin.connection_id()
    }
    pub fn generation(&self) -> u64 {
        self.origin.generation()
    }
}

/// The live owner of a public assistant session (the service's
/// `AssistantHost`). `deliveries` answers the contexts the instance's
/// observations may draw on, or `None` once it is not delivered, live and
/// unfenced; the observation layer then refuses the source.
pub trait OwnedAssistantMemory: Send + Sync {
    fn deliveries(&self) -> Option<Vec<String>>;
}
impl std::fmt::Debug for AssistantReceiptIndex {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("AssistantReceiptIndex(redacted)")
    }
}

fn valid_operation(operation_id: &str) -> bool {
    !operation_id.is_empty()
        && operation_id.len() <= 128
        && operation_id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b':'))
}

impl Store {
    /// Record (or find) the receipt row of `operation_id` for the read's
    /// owner. A new row gets `delivery`; an existing row keeps its own, so the
    /// delivery is stable per logical operation. `parent` names the instance
    /// for a context update.
    pub fn record_assistant_receipt(
        &self,
        operation_id: &str,
        delivery: &str,
        read: NativeAssistantContextRead,
    ) -> Result<AssistantReceiptIndex> {
        if !valid_operation(operation_id) || !delivery.starts_with("actx_") {
            return Err(Error::new(
                "invalid-request",
                "Invalid assistant operation ID",
            ));
        }
        if !read.current() {
            return Err(Error::forbidden());
        }
        let origin = read.origin.clone();
        let credential = read.credential.clone();
        let endpoint_id = read.endpoint_id.clone();
        let routing = read.routing.clone();
        drop(read);
        let held = self.native_assistant_reservation_authority(&origin)?;
        let mut c = self.connection_with_authority(&held)?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        let facts = resolve(self, &tx, &origin, &credential, &endpoint_id)?;
        if let Some(routing) = &routing {
            check_route(
                self,
                &tx,
                &origin,
                &facts.actor,
                &facts.endpoint,
                &endpoint_id,
                routing,
            )?;
        }
        if !self.authority_covers(&held, &facts.scopes) {
            return Err(Error::forbidden());
        }
        let view = crate::context::view_for_audience_scope_at(
            self,
            &tx,
            &facts.actor,
            origin.conversation_id(),
            1000,
            Some(&facts.delegate.identity_id),
            Some(&facts.delegate),
            None,
            None,
            Some(&facts.audience),
        )?;
        let encoded = serde_json::to_string(&view).map_err(|_| Error::storage())?;
        if encoded.len() > 65_536 {
            return Err(Error::new(
                "capacity-exceeded",
                "Assistant context exceeds its byte budget",
            ));
        }
        let existing: Option<String> = tx
            .query_row(
                "SELECT id FROM context_deliveries WHERE owner_id=?1 AND operation_id=?2",
                params![facts.actor.identity_id, operation_id],
                |r| r.get(0),
            )
            .optional()
            .map_err(|_| Error::storage())?;
        let created = existing.is_none();
        let delivery = existing.unwrap_or_else(|| delivery.to_owned());
        if created {
            if !crate::conversations::capacity(&tx, facts.audience.len() as u64, 0, self)? {
                return Err(Error::new(
                    "capacity-exceeded",
                    "Assistant context journal capacity exceeded",
                ));
            }
            tx.execute("INSERT INTO context_deliveries(id,conversation_id,session_id,provider,watermark,selection_json,state,created_at,updated_at,sequence,owner_id,operation_id) VALUES(?1,?2,?3,'vapi',?4,?5,'pending',?6,?6,(SELECT COALESCE(MAX(sequence),0)+1 FROM context_deliveries),?7,?8)",params![delivery,origin.conversation_id(),origin.session_id(),view.watermark,encoded,crate::now(),facts.actor.identity_id,operation_id]).map_err(|_|Error::storage())?;
            for (_, pid, epoch) in &facts.audience {
                tx.execute("INSERT OR IGNORE INTO resource_audiences(kind,id,conversation_id,participant_id,membership_epoch) VALUES('context_delivery',?1,?2,?3,?4)",params![delivery,origin.conversation_id(),pid,epoch]).map_err(|_|Error::storage())?;
            }
            let data = serde_json::json!({"source_kind":"context_delivery","source_id":delivery,"state":"pending","provider_ref":null,"problem":null}).to_string();
            let rows: Vec<_> = facts
                .audience
                .iter()
                .map(|(identity, pid, epoch)| crate::journal_append::JournalRow {
                    data_json: Some(data.clone()),
                    recipient_participant_id: Some(pid),
                    recipient_epoch: Some(*epoch),
                    ..crate::journal_append::JournalRow::new(
                        format!("evt_{}", uuid::Uuid::new_v4()),
                        identity,
                        origin.conversation_id(),
                        "context_delivery",
                    )
                })
                .collect();
            crate::journal_append::append_all(&tx, &rows)?;
        }
        tx.commit().map_err(|_| Error::storage())?;
        let endpoint_json = crate::provisioning::canonical_json(&facts.endpoint)?;
        let credential_for_observation = credential.clone();
        let endpoint_for_observation = endpoint_id.clone();
        Ok(AssistantReceiptIndex {
            delivery,
            created,
            owner: facts.actor.identity_id.clone(),
            credential,
            endpoint_id,
            conversation_id: origin.conversation_id().to_owned(),
            session_id: origin.session_id().to_owned(),
            connection_id: origin.connection_id().to_owned(),
            generation: origin.generation(),
            context_json: encoded,
            endpoint: facts.endpoint,
            // The source lease: the earlier credential expiry. The read's
            // own interval is short-lived and is dropped here.
            expires_at: facts.actor.expires_at.min(facts.delegate.expires_at),
            observation: Arc::new(AssistantObservationOrigin {
                runtime: self.runtime_epoch().to_owned(),
                credential: credential_for_observation,
                endpoint_id: endpoint_for_observation,
                endpoint_json,
                audience: facts
                    .audience
                    .iter()
                    .map(|(_, pid, epoch)| (pid.clone(), *epoch))
                    .collect(),
                expires_at: facts.actor.expires_at.min(facts.delegate.expires_at),
                origin,
            }),
        })
    }

    /// Bind a fresh provider reference to an owner-path receipt row, once.
    /// The reference must not be held by any other lane (other receipts,
    /// provider jobs, voice calls, private contexts): `conflict` otherwise,
    /// and nothing is written, so a reused reference is never adopted. The
    /// row's `provider_ref` is what every other lane's freshness check reads.
    pub fn record_assistant_reference(&self, delivery: &str, reference: &str) -> Result<()> {
        let conversation: String = self
            .connection()?
            .query_row(
                "SELECT conversation_id FROM context_deliveries WHERE id=?1 AND operation_id IS NOT NULL",
                [delivery],
                |r| r.get(0),
            )
            .optional()
            .map_err(|_| Error::storage())?
            .ok_or_else(Error::forbidden)?;
        let held = self.stable_authority(
            &crate::AuthorityWait::new(crate::authority_fences::DEFAULT_WAIT),
            || {
                let c = self.connection()?;
                crate::authority_admission::conversation_scopes(
                    &c,
                    &conversation,
                    AuthorityMode::Write,
                )
            },
        )?;
        let mut c = self.connection_with_authority(&held)?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        crate::context::require_fresh_provider_reference(&tx, reference, delivery)?;
        let changed = tx
            .execute(
                "UPDATE context_deliveries SET provider_ref=?2,updated_at=?3 WHERE id=?1 AND operation_id IS NOT NULL AND provider_ref IS NULL",
                params![delivery, reference, crate::now()],
            )
            .map_err(|_| Error::storage())?;
        if changed != 1 {
            return Err(Error::new(
                "conflict",
                "Provider context reference is already bound",
            ));
        }
        tx.commit().map_err(|_| Error::storage())
    }

    /// The logical operation (owner, operation ID) of an owner-path receipt
    /// row and the provider reference bound to it, for the service's receipt
    /// overlay. The reference is bound only after the provider confirmed the
    /// creation, so it is the durable proof of that confirmation when a
    /// restart closed the operation. `None` for every other row.
    pub fn assistant_receipt_operation(
        &self,
        delivery: &str,
    ) -> Result<Option<(String, String, Option<String>)>> {
        let c = self.connection()?;
        c.query_row(
            "SELECT owner_id,operation_id,provider_ref FROM context_deliveries WHERE id=?1 AND operation_id IS NOT NULL",
            [delivery],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()
        .map_err(|_| Error::storage())
    }

    /// Current facts of an owner-path observation source, in the caller's SQL
    /// snapshot: the original runtime and native origin, the context
    /// credential's current authority, the same endpoint and the same
    /// audience as at accept. Liveness is the owner's, checked first.
    pub(crate) fn owned_assistant_observation_facts(
        &self,
        c: &Connection,
        bound: &AssistantObservationOrigin,
        live: &dyn OwnedAssistantMemory,
    ) -> Result<crate::events::observations::memory::Facts> {
        let deliveries = live.deliveries().ok_or_else(Error::forbidden)?;
        let owner = self.require_runtime_owner()?;
        if bound.runtime != self.runtime_epoch()
            || !owner.current()
            || !bound
                .origin
                .owner
                .upgrade()
                .is_some_and(|old| Arc::ptr_eq(&old, &owner))
        {
            return Err(Error::forbidden());
        }
        let facts = resolve(
            self,
            c,
            &bound.origin,
            &bound.credential,
            &bound.endpoint_id,
        )?;
        let audience: Vec<(String, u64)> = facts
            .audience
            .iter()
            .map(|(_, pid, epoch)| (pid.clone(), *epoch))
            .collect();
        let expires = facts.expires.min(bound.expires_at);
        if crate::now() >= expires
            || bound.endpoint_json != crate::provisioning::canonical_json(&facts.endpoint)?
            || audience != bound.audience
        {
            return Err(Error::forbidden());
        }
        // The provider's memory holds each applied selection: every one must
        // still be exactly what the audience may see at its watermark (a
        // revoked history share hides what was derived from it).
        let mut selection = c
            .prepare_cached("SELECT selection_json FROM context_deliveries WHERE id=?1 AND operation_id IS NOT NULL")
            .map_err(|_| Error::storage())?;
        for delivery in &deliveries {
            let json: String = selection
                .query_row([delivery], |r| r.get(0))
                .map_err(|_| Error::forbidden())?;
            if json.len() > 65_536 {
                return Err(Error::storage());
            }
            let saved: connect_protocol::ContextView =
                serde_json::from_str(&json).map_err(|_| Error::storage())?;
            let current = crate::context::view_for_audience_scope_at(
                self,
                c,
                &facts.actor,
                bound.origin.conversation_id(),
                1000,
                Some(&facts.delegate.identity_id),
                Some(&facts.delegate),
                Some(saved.watermark),
                None,
                Some(&facts.audience),
            )?;
            if serde_json::to_value(saved).map_err(|_| Error::storage())?
                != serde_json::to_value(current).map_err(|_| Error::storage())?
            {
                return Err(Error::forbidden());
            }
        }
        if crate::now() >= expires {
            return Err(Error::new(
                "authority-busy",
                "Observation memory interval expired during validation",
            ));
        }
        let target = facts.view.connection;
        Ok(crate::events::observations::memory::Facts {
            cid: target.conversation_id,
            sid: target.session_id,
            connection: target.connection_id,
            pid: target.participant_id,
            epoch: target.membership_epoch,
            generation: target.generation,
            audience,
            scopes: facts.scopes,
            expires_at: expires,
        })
    }
}
