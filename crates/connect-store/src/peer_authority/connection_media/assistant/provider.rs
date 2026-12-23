//! Original public native destination, one fresh provider attempt and exact ACK.
use super::*;
use rusqlite::{OptionalExtension, TransactionBehavior};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AssistantProviderTiming {
    AfterCreation,
    Initialization,
}

#[derive(Clone)]
pub struct AssistantProviderContext {
    origin: NativeMediaOrigin,
    ready_sequence: Option<i64>,
    credential: String,
    endpoint: String,
    delivery: String,
    attempt: String,
    runtime: String,
    initialization: bool,
    listeners: Listeners,
    routing: Option<(
        crate::DiscoveryRuntime,
        connect_protocol::routing::ReachabilityPolicy,
    )>,
}
pub struct AssistantProviderRead {
    interest: Option<crate::media_authorization::assistant_reads::Interest>,
    context: AssistantProviderContext,
    read: NativeAssistantContextRead,
    /// Somebody the call was made for has left.
    smaller: bool,
    provider_ref: Option<String>,
    initialization_admitted: bool,
    update: Option<String>,
}
#[derive(Clone)]
pub struct AssistantProviderAttempt {
    context: AssistantProviderContext,
}
pub struct AssistantProviderCreated {
    context: AssistantProviderContext,
    reference: String,
}
pub struct AssistantProviderExport {
    context: AssistantProviderContext,
    reference: String,
    json: String,
}
pub struct AssistantProviderApplied {
    context: AssistantProviderContext,
    reference: String,
    /// The update whose exact outcome this instance's owner is waiting for.
    sending: std::sync::Mutex<Option<String>>,
}
macro_rules! redacted {($($t:ty),*)=>{$(impl std::fmt::Debug for $t {fn fmt(&self,f:&mut std::fmt::Formatter<'_>)->std::fmt::Result {f.write_str(concat!(stringify!($t),"(redacted)"))}})*};}
mod initialization;
mod installed;
mod listeners;
mod media_route;
use crate::assistant_lifecycle::{self as journal, Change};
use listeners::{still_visible, Listeners};
mod observations;
mod updates;
pub use initialization::AssistantProviderInitialization;
pub use media_route::AssistantProviderMediaRoute;
pub use observations::{
    AssistantContextFailure, AssistantProviderClosed, AssistantProviderEnd,
    AssistantProviderRejected,
};
pub use updates::{
    AssistantProviderUpdate, AssistantProviderUpdateApplied, AssistantProviderUpdateExport,
    AssistantProviderUpdateRejected, AssistantProviderUpdateStatus,
};
redacted!(
    AssistantProviderContext,
    AssistantProviderRead,
    AssistantProviderAttempt,
    AssistantProviderCreated,
    AssistantProviderExport,
    AssistantProviderApplied
);
impl AssistantProviderContext {
    pub fn delivery_id(&self) -> &str {
        &self.delivery
    }
    pub fn connection_id(&self) -> &str {
        self.origin.connection_id()
    }
    pub fn generation(&self) -> u64 {
        self.origin.generation()
    }
    pub fn timing(&self) -> AssistantProviderTiming {
        if self.initialization {
            AssistantProviderTiming::Initialization
        } else {
            AssistantProviderTiming::AfterCreation
        }
    }
}
impl AssistantProviderRead {
    /// A writer requests release of the idle memory read. This grants no
    /// permission to continue on another generation.
    pub async fn writer_waiting(&self) {
        if let Some(interest) = &self.interest {
            interest.requested().await;
        } else {
            std::future::pending::<()>().await;
        }
    }

    pub(crate) fn observation_interval(
        &self,
        context: &AssistantProviderContext,
    ) -> Result<&Arc<AuthorityGuardSet>> {
        if !self.current()
            || self.context.delivery != context.delivery
            || self.context.attempt != context.attempt
        {
            return Err(Error::forbidden());
        }
        Ok(self.read.native.interval())
    }
    pub fn target(&self) -> &PeerConnectionProjection {
        self.read.target()
    }
    pub fn current(&self) -> bool {
        self.read.current()
    }
    pub fn expires_at(&self) -> i64 {
        self.read.expires_at()
    }
    /// Narrow a fresh read to an already-owned control cutoff; never renew it.
    pub fn limit(&mut self, expires_at: i64) -> Result<()> {
        self.read.native.expires_at = self.read.native.expires_at.min(expires_at);
        if !self.current() {
            return Err(Error::forbidden());
        }
        Ok(())
    }
    pub fn provider_endpoint(&self) -> Result<&Value> {
        self.read.provider_endpoint()
    }
    pub fn provider_ref(&self) -> Result<&str> {
        if !self.current() {
            return Err(Error::forbidden());
        }
        self.provider_ref.as_deref().ok_or_else(|| {
            Error::new(
                "not-ready",
                "Provider creation must be captured before export",
            )
        })
    }
    pub fn context_json(&self) -> Result<&str> {
        if !self.initialization_admitted {
            self.provider_ref()?;
        }
        self.read.context_json()
    }
}
impl AssistantProviderAttempt {
    /// Capture only after the exact admitted creation returns its actual reference.
    pub fn created(&self, reference: String) -> Result<AssistantProviderCreated> {
        if reference.is_empty()
            || reference.len() > 512
            || !reference
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
        {
            return Err(Error::new("invalid-request", "Invalid provider reference"));
        }
        Ok(AssistantProviderCreated {
            context: self.context.clone(),
            reference,
        })
    }
}
impl AssistantProviderCreated {
    pub fn provider_ref(&self) -> &str {
        &self.reference
    }
}
impl AssistantProviderExport {
    /// The trusted transport must supply the provider's exact observed system
    /// message. A socket write, truncated body or status is not acknowledgment.
    pub fn acknowledged(&self, body: &str) -> Result<AssistantProviderApplied> {
        if body != self.json {
            return Err(Error::new(
                "context-ack-mismatch",
                "Provider did not acknowledge the exact context",
            ));
        }
        Ok(AssistantProviderApplied {
            context: self.context.clone(),
            reference: self.reference.clone(),
            sending: Default::default(),
        })
    }
}
impl AssistantProviderApplied {
    pub fn delivery_id(&self) -> &str {
        &self.context.delivery
    }
    pub fn provider_ref(&self) -> &str {
        &self.reference
    }
    /// Call before the export of `update` begins. Installed audio then also
    /// needs the right to the new content, and goes on until the provider's
    /// answer. An export nobody waits for still ends the audio.
    pub fn sending(&self, update: &AssistantProviderUpdate) -> Result<()> {
        if !update.belongs_to(self) {
            return Err(Error::forbidden());
        }
        let mut sending = self.sending.lock().map_err(|_| Error::storage())?;
        *sending = Some(update.delivery_id().into());
        Ok(())
    }
    /// The update that may be on its way to the provider now.
    fn exporting(&self, c: &Connection) -> Result<Option<String>> {
        let sending = self.sending.lock().map_err(|_| Error::storage())?.clone();
        let Some(id) = sending else {
            return Ok(None);
        };
        let row = journal::get(c, &id)?;
        Ok(row.is_some_and(|row| row.exporting.is_some()).then_some(id))
    }
}
fn bound(c: &Connection, context: &AssistantProviderContext) -> Result<()> {
    if let Some(row) = journal::get(c, &context.delivery)? {
        return installed::check(c, context, &row);
    }
    if journal::installed(c).is_some() {
        return Err(Error::forbidden());
    }
    let same:bool=c.query_row("SELECT EXISTS(SELECT 1 FROM native_assistant_providers p WHERE delivery_id=?1 AND attempt_id=?2 AND context_credential_id=?3 AND connection_id=?4 AND generation=?5 AND endpoint_id=?6 AND runtime_epoch=?7 AND EXISTS(SELECT 1 FROM native_assistant_initializations i WHERE i.delivery_id=p.delivery_id)=?8 AND p.ready_record_id IS ?9 AND (?10 IS NULL OR p.ready_sequence=?10))",params![context.delivery,context.attempt,context.credential,context.origin.connection_id(),context.origin.generation(),context.endpoint,context.runtime,context.initialization,context.ready_sequence.map(|_|context.origin.offer_record_id()),context.ready_sequence],|r|r.get(0)).map_err(|_|Error::storage())?;
    if !same {
        return Err(Error::forbidden());
    }
    Ok(())
}
fn progress(c: &Connection, id: &str, store: &Store) -> Result<()> {
    let (cid,raw,state,reference,problem,lifecycle):(String,String,String,Option<String>,Option<String>,String)=c.query_row("SELECT d.conversation_id,p.audience_json,d.state,d.provider_ref,p.problem,json_object('phase',CASE WHEN EXISTS(SELECT 1 FROM native_assistant_initializations i WHERE i.delivery_id=p.delivery_id) THEN 'initialization' ELSE 'post_creation' END,'parent_delivery_id',NULL,'creation_started',p.creation_started,'created',p.created_at IS NOT NULL,'export_started',(p.export_started=1 OR EXISTS(SELECT 1 FROM native_assistant_initializations i WHERE i.delivery_id=p.delivery_id AND i.started=1)),'delivered',p.delivered_at IS NOT NULL,'cleanup_started',p.end_started,'closed',p.closed_at IS NOT NULL,'cleanup_unknown',p.end_uncertain) FROM native_assistant_providers p JOIN context_deliveries d ON d.id=p.delivery_id WHERE p.delivery_id=?1 UNION ALL SELECT d.conversation_id,p.audience_json,d.state,d.provider_ref,u.problem,json_object('phase','update','parent_delivery_id',p.delivery_id,'creation_started',0,'created',p.created_at IS NOT NULL,'export_started',u.export_started,'delivered',u.delivered_at IS NOT NULL,'cleanup_started',p.end_started,'closed',p.closed_at IS NOT NULL,'cleanup_unknown',p.end_uncertain) FROM native_assistant_context_updates u JOIN native_assistant_providers p ON p.delivery_id=u.instance_delivery_id JOIN context_deliveries d ON d.id=u.delivery_id WHERE u.delivery_id=?1",[id],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?))).map_err(|_|Error::storage())?;
    let audience: Vec<(String, String, u64)> =
        serde_json::from_str(&raw).map_err(|_| Error::storage())?;
    if !crate::conversations::capacity(c, audience.len() as u64, 0, store)? {
        return Err(Error::new(
            "capacity-exceeded",
            "Assistant context journal capacity exceeded",
        ));
    }
    let data = serde_json::json!({"source_kind":"context_delivery","source_id":id,"state":state,"provider_ref":reference,"problem":problem,"provider_lifecycle":serde_json::from_str::<Value>(&lifecycle).map_err(|_|Error::storage())?}).to_string();
    let rows: Vec<_> = audience
        .iter()
        .map(|(identity, pid, epoch)| crate::journal_append::JournalRow {
            data_json: Some(data.clone()),
            recipient_participant_id: Some(pid),
            recipient_epoch: Some(*epoch),
            ..crate::journal_append::JournalRow::new(
                format!("evt_{}", uuid::Uuid::new_v4()),
                identity,
                &cid,
                "context_delivery",
            )
        })
        .collect();
    crate::journal_append::append_all(c, &rows)
}
fn original_runtime(store: &Store, context: &AssistantProviderContext) -> Result<()> {
    let owner = store.require_runtime_owner()?;
    if context.runtime != store.runtime_epoch()
        || !owner.current()
        || !context
            .origin
            .owner
            .upgrade()
            .is_some_and(|old| Arc::ptr_eq(&old, &owner))
    {
        return Err(Error::forbidden());
    }
    Ok(())
}
// Historical receipt capture changes current delivery metadata, but does not
// reauthorize the old caller or repeat provider IO. Its scope is the immutable
// original parent only; an exact bound context must still exist in this runtime.
fn assistant_recording_scopes(
    c: &Connection,
    context: &AssistantProviderContext,
) -> Result<Vec<crate::AuthorityScope>> {
    bound(c, context)?;
    let cid: String = if let Some(row) = journal::get(c, &context.delivery)? {
        row.seed.target.conversation.clone()
    } else {
        c.query_row(
            "SELECT conversation_id FROM context_deliveries WHERE id=?1",
            [&context.delivery],
            |row| row.get(0),
        )
        .optional()
        .map_err(|_| Error::storage())?
        .ok_or_else(Error::forbidden)?
    };
    if cid != context.origin.conversation_id() {
        return Err(Error::forbidden());
    }
    Ok(vec![crate::AuthorityScope::conversation(
        &cid,
        crate::AuthorityMode::Write,
    )?])
}
impl Store {
    fn try_assistant_recording_connection<'a>(
        &'a self,
        context: &AssistantProviderContext,
    ) -> Result<(
        Arc<crate::AuthorityGuardSet>,
        crate::installation_ownership::ConnectionGuard<'a>,
    )> {
        original_runtime(self, context)?;
        let needed = {
            let c = self.assistant_connection()?;
            assistant_recording_scopes(&c, context)?
        };
        // A caller retaining the original IO Read must defer immediately, not
        // park a writer behind itself. Custody retains the same receipt to retry.
        let held = self.try_assistant_recording_writer(&needed)?;
        let c = self.assistant_connection()?;
        c.bind_mutation_authority(self, &held, &needed)?;
        let current = assistant_recording_scopes(&c, context)?;
        if !self.authority_covers(&held, &current) {
            return Err(Error::forbidden());
        }
        Ok((held, c))
    }
}
fn memory_deadline(c: &Connection, context: &AssistantProviderContext) -> Result<Option<i64>> {
    let rows = if let Some(row) = journal::get(c, &context.delivery)? {
        let mut list = vec![row.seed.selection.clone()];
        list.extend(
            journal::updates(c, &context.delivery)?
                .iter()
                .filter(|u| u.exporting.is_some())
                .map(|u| u.seed.selection.clone()),
        );
        list
    } else {
        let mut q=c.prepare("SELECT d.selection_json FROM context_deliveries d WHERE d.id=?1 UNION ALL SELECT d.selection_json FROM native_assistant_context_updates u JOIN context_deliveries d ON d.id=u.delivery_id WHERE u.instance_delivery_id=?1 AND u.export_started=1").map_err(|_|Error::storage())?;
        let values = q
            .query_map([&context.delivery], |r| r.get::<_, String>(0))
            .map_err(|_| Error::storage())?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(|_| Error::storage())?;
        values
    };
    let mut deadline = None;
    for row in rows {
        if let Some(until) = crate::records::context::encoded_deadline(&row)? {
            deadline = Some(deadline.map_or(until, |old: i64| old.min(until)));
        }
    }
    Ok(deadline)
}
impl Store {
    /// Resolve captured provider memory in the caller's current SQL snapshot.
    /// This acquires no second reader behind a queued writer. The observation
    /// layer acquires/reuses the complete returned scopes before publication.
    pub(crate) fn native_assistant_observation_facts(
        &self,
        c: &Connection,
        context: &AssistantProviderContext,
        applied: &AssistantProviderApplied,
    ) -> Result<crate::events::observations::memory::Facts> {
        let facts = resolve(
            self,
            c,
            &context.origin,
            &context.credential,
            &context.endpoint,
        )?;
        let update = applied.exporting(c)?;
        let expires = self.assistant_memory(c, context, applied, &facts, update.as_deref())?;
        let target = facts.view.connection;
        Ok(crate::events::observations::memory::Facts {
            cid: target.conversation_id,
            sid: target.session_id,
            connection: target.connection_id,
            pid: target.participant_id,
            epoch: target.membership_epoch,
            generation: target.generation,
            audience: facts
                .audience
                .into_iter()
                .map(|(_, pid, epoch)| (pid, epoch))
                .collect(),
            scopes: facts.scopes,
            expires_at: expires,
        })
    }
    /// Check everything this instance was given against the current facts.
    /// `own` names an update that may be on its way to the provider. Returns
    /// when the first of these rights ends.
    fn assistant_memory(
        &self,
        c: &Connection,
        context: &AssistantProviderContext,
        applied: &AssistantProviderApplied,
        facts: &Facts,
        own: Option<&str>,
    ) -> Result<i64> {
        original_runtime(self, context)?;
        bound(c, context)?;
        if applied.context.delivery != context.delivery
            || applied.context.attempt != context.attempt
        {
            return Err(Error::forbidden());
        }
        let (json, endpoint, audience): (String, String, String) = if let Some(row) =
            journal::get(c, &context.delivery)?
        {
            row.selection(Some(&applied.reference))?
        } else {
            c.query_row(
            "SELECT d.selection_json,p.endpoint_json,p.audience_json FROM native_assistant_providers p JOIN context_deliveries d ON d.id=p.delivery_id WHERE p.delivery_id=?1 AND p.provider_ref=?2 AND p.uncertain=0 AND p.rejected_at IS NULL AND p.end_started=0 AND p.closed_at IS NULL AND p.delivered_at IS NOT NULL AND d.state='delivered' AND d.provider_ref=p.provider_ref",
            params![context.delivery, applied.reference],
            |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?)),
        ).map_err(|_| Error::forbidden())?
        };
        if crate::now() >= facts.expires
            || endpoint != crate::provisioning::canonical_json(&facts.endpoint)?
        {
            return Err(Error::forbidden());
        }
        let listeners = &applied.context.listeners;
        let smaller = listeners.keep(&audience, &facts.audience, &facts.group)?;
        updates::validate_saved(self, c, facts, context, &json, smaller)?;
        updates::validate_rows(self, c, facts, context, own, smaller)?;
        if crate::now() >= facts.expires {
            return Err(Error::new(
                "authority-busy",
                "Observation memory interval expired during validation",
            ));
        }
        let expires =
            memory_deadline(c, context)?.map_or(facts.expires, |until| facts.expires.min(until));
        if crate::now() >= expires {
            return Err(Error::forbidden());
        }
        Ok(expires)
    }
    /// Control reservation writes the Conversation's provider ledger and
    /// depends on the same live physical Connection from the selected context.
    /// Acquire both once, before opening its SQL transaction.
    fn native_assistant_reservation_authority(
        &self,
        origin: &NativeMediaOrigin,
    ) -> Result<Arc<AuthorityGuardSet>> {
        self.stable_authority(
            &crate::AuthorityWait::new(crate::authority_fences::DEFAULT_WAIT),
            || {
                let c = self.connection()?;
                let mut scopes = crate::authority_admission::conversation_scopes(
                    &c,
                    origin.conversation_id(),
                    AuthorityMode::Write,
                )?;
                scopes.push(AuthorityScope::connection(
                    origin.connection_id(),
                    AuthorityMode::Read,
                )?);
                AuthorityScope::merged(&scopes)
            },
        )
    }

    /// Reserve before any provider IO. Drop the selection's read interval before
    /// taking metadata writers, then resolve again under the complete writer.
    pub fn prepare_native_assistant_provider(
        &self,
        operation_id: &str,
        read: NativeAssistantContextRead,
    ) -> Result<AssistantProviderContext> {
        self.prepare_native_assistant_provider_timed(
            operation_id,
            read,
            AssistantProviderTiming::AfterCreation,
        )
    }
    pub fn prepare_native_assistant_provider_timed(
        &self,
        operation_id: &str,
        read: NativeAssistantContextRead,
        timing: AssistantProviderTiming,
    ) -> Result<AssistantProviderContext> {
        if operation_id.is_empty()
            || operation_id.len() > 128
            || !operation_id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b':'))
        {
            return Err(Error::new(
                "invalid-request",
                "Invalid assistant provider operation ID",
            ));
        }
        if !read.current() {
            return Err(Error::forbidden());
        }
        let origin = read.origin.clone();
        let credential = read.credential.clone();
        let endpoint = read.endpoint_id.clone();
        let routing = read.routing.clone();
        drop(read);
        let held = self.native_assistant_reservation_authority(&origin)?;
        let mut c = self.connection_with_authority(&held)?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        let facts = resolve(self, &tx, &origin, &credential, &endpoint)?;
        if let Some(routing) = &routing {
            check_route(
                self,
                &tx,
                &origin,
                &facts.actor,
                &facts.endpoint,
                &endpoint,
                routing,
            )?;
        }
        if !self.authority_covers(&held, &facts.scopes) {
            return Err(Error::forbidden());
        }
        // The physical lease consumed the original committed publication.
        // An activated device can never fall through to the ordinary journal.
        let ready_sequence = origin
            .session_active()
            .map(|active| {
                if active.record != origin.offer_record_id()
                    || active.actor().identity_id != facts.delegate.identity_id
                    || facts.view.connection.state != "ready"
                    || facts.view.connection.endpoint_id != origin.bound_endpoint()
                    || facts.view.connection.generation != origin.generation()
                {
                    return Err(Error::forbidden());
                }
                active.ready_sequence()
            })
            .transpose()?;
        if let Some(row) = journal::find(&tx, &facts.actor.identity_id, operation_id)? {
            let context = AssistantProviderContext {
                origin,
                ready_sequence,
                credential,
                endpoint,
                delivery: row.id.clone(),
                attempt: row.seed.attempt.clone(),
                runtime: self.runtime_epoch().into(),
                initialization: timing == AssistantProviderTiming::Initialization,
                listeners: Listeners::new(&facts.group),
                routing,
            };
            installed::check(&tx, &context, &row).map_err(|_| {
                Error::new(
                    "conflict",
                    "Logical assistant request is already bound to another destination",
                )
            })?;
            return Ok(context);
        }
        let initialization = timing == AssistantProviderTiming::Initialization;
        if journal::installed(&tx).is_none() {
            let existing = tx
            .query_row(
                "SELECT delivery_id,attempt_id,connection_id,generation,endpoint_id,runtime_epoch,
                    context_credential_id,ready_record_id,ready_sequence
             FROM native_assistant_providers WHERE owner_id=?1 AND operation_id=?2",
                params![facts.actor.identity_id, operation_id],
                |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, String>(2)?,
                        r.get::<_, u64>(3)?,
                        r.get::<_, String>(4)?,
                        r.get::<_, String>(5)?,
                        r.get::<_, String>(6)?,
                        r.get::<_, Option<String>>(7)?,
                        r.get::<_, i64>(8)?,
                    ))
                },
            )
            .optional()
            .map_err(|_| Error::storage())?;
            if let Some((
                delivery,
                attempt,
                connection,
                generation,
                saved_endpoint,
                runtime,
                saved_credential,
                saved_record,
                saved_sequence,
            )) = existing
            {
                let saved_initialization:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM native_assistant_initializations WHERE delivery_id=?1)",[&delivery],|r|r.get(0)).map_err(|_|Error::storage())?;
                if saved_credential != credential
                    || connection != origin.connection_id()
                    || generation != origin.generation()
                    || saved_endpoint != endpoint
                    || runtime != self.runtime_epoch()
                    || saved_initialization != initialization
                    || saved_record.as_deref() != ready_sequence.map(|_| origin.offer_record_id())
                    || ready_sequence.is_some_and(|sequence| sequence != saved_sequence)
                {
                    return Err(Error::new(
                        "conflict",
                        "Logical assistant request is already bound to another destination",
                    ));
                }
                return Ok(AssistantProviderContext {
                    origin,
                    ready_sequence,
                    credential,
                    endpoint,
                    delivery,
                    attempt,
                    runtime,
                    initialization,
                    listeners: Listeners::new(&facts.group),
                    routing,
                });
            }
            let used_update:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM native_assistant_context_updates WHERE owner_id=?1 AND operation_id=?2)",params![facts.actor.identity_id,operation_id],|r|r.get(0)).map_err(|_|Error::storage())?;
            if used_update {
                return Err(Error::new(
                    "conflict",
                    "Logical operation is already a context update",
                ));
            }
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
        let context = AssistantProviderContext {
            origin,
            ready_sequence,
            credential,
            endpoint,
            delivery: format!("actx_{}", uuid::Uuid::new_v4()),
            attempt: format!("aca_{}", uuid::Uuid::new_v4()),
            runtime: self.runtime_epoch().into(),
            initialization,
            listeners: Listeners::new(&facts.group),
            routing,
        };
        if journal::installed(&tx).is_some() {
            installed::reserve(
                self,
                tx,
                &context,
                &facts,
                operation_id,
                view.watermark,
                encoded,
            )?;
            return Ok(context);
        }
        tx.execute("INSERT INTO context_deliveries(id,conversation_id,session_id,provider,watermark,selection_json,state,created_at,updated_at,sequence,owner_id) VALUES(?1,?2,?3,'vapi',?4,?5,'pending',?6,?6,(SELECT COALESCE(MAX(sequence),0)+1 FROM context_deliveries),?7)",params![context.delivery,context.origin.conversation_id(),context.origin.session_id(),view.watermark,encoded,crate::now(),facts.actor.identity_id]).map_err(|_|Error::storage())?;
        let origin = &context.origin;
        let inserted = if let Some(seq) = ready_sequence {
            let owner = current_owner(self, origin)?;
            let writer = owner
                .session_writer
                .get()
                .filter(|w| seq > w.previous)
                .and_then(|w| w.durable.upgrade())
                .ok_or_else(Error::forbidden)?;
            let op = writer
                .ids()
                .decode::<connect_durable::OpKey>(origin.offer_record_id())
                .map_err(|_| Error::forbidden())?;
            let binding = ready::Binding {
                sequence: seq,
                record: origin.offer_record_id().into(),
                delivery: context.delivery.clone(),
                attempt: context.attempt.clone(),
                connection: origin.connection_id().into(),
                generation: origin.generation(),
                conversation: origin.conversation_id().into(),
                session: origin.session_id().into(),
                identity: facts.delegate.identity_id.clone(),
                participant: origin.participant_id().into(),
                epoch: origin.membership_epoch(),
                endpoint: context.endpoint.clone(),
                credential: context.credential.clone(),
            };
            // The existing reservation INSERT orders release against the exact
            // committed Ready sequence. No history scan or second journal copy.
            binding.insert(|| {
                tx.execute(
                    "INSERT INTO native_assistant_providers(
                    delivery_id,operation_id,context_credential_id,connection_id,generation,
                    runtime_epoch,endpoint_id,endpoint_json,audience_json,attempt_id,owner_id,
                    prepared_expires_at,ready_sequence,ready_record_id)
                 SELECT ?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,f.seq,?14
                 FROM durable_journal_facts f
                 JOIN durable_journal_deliveries r ON r.seq=f.seq AND r.recipient_k=f.actor_k
                 JOIN identities i ON i.id=?15 AND i.durable_tenant_k=f.tenant_k
                   AND i.durable_principal_k=r.recipient_k
                 WHERE f.seq=?13 AND f.subject_kind=?16 AND f.subject_k=?17
                   AND f.kind=7 AND f.terminal=0 AND r.projection=2 AND r.membership_epoch=?18
                   AND NOT EXISTS(SELECT 1 FROM durable_journal_facts t
                                  WHERE t.original_seq=f.original_seq AND t.terminal=1)",
                    params![
                        context.delivery,
                        operation_id,
                        context.credential,
                        origin.connection_id(),
                        origin.generation(),
                        self.runtime_epoch(),
                        context.endpoint,
                        crate::provisioning::canonical_json(&facts.endpoint)?,
                        serde_json::to_string(&facts.audience).map_err(|_| Error::storage())?,
                        context.attempt,
                        facts.actor.identity_id,
                        facts.expires,
                        seq,
                        origin.offer_record_id(),
                        facts.delegate.identity_id,
                        connect_durable::session_journal::SUBJECT_DEVICE,
                        op.get(),
                        origin.membership_epoch()
                    ],
                )
                .map_err(|_| Error::storage())
            })?
        } else {
            // Non-Session adapters still publish their physical delivery in
            // the ordinary recipient journal. Never select an older Ready.
            tx.execute(
                "INSERT INTO native_assistant_providers(
                    delivery_id,operation_id,context_credential_id,connection_id,generation,
                    runtime_epoch,endpoint_id,endpoint_json,audience_json,attempt_id,owner_id,
                    prepared_expires_at,ready_sequence)
                 SELECT ?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,j.sequence
                 FROM (
                    SELECT sequence,kind,data_json FROM journal
                    WHERE conversation_id=?13 AND recipient=?14
                      AND recipient_participant_id=?15 AND recipient_epoch=?16
                      AND kind IN ('connection_ready','connection_retired') AND sequence>?17
                      AND json_extract(source_json,'$.correlation_id')=?4
                    ORDER BY sequence DESC LIMIT 1
                 ) j
                 WHERE j.kind='connection_ready'
                   AND json_extract(j.data_json,'$.connection.endpoint_id')=?18
                   AND json_extract(j.data_json,'$.connection.device_id')=?19
                   AND json_extract(j.data_json,'$.operation_id')=?20",
                params![
                    context.delivery,
                    operation_id,
                    context.credential,
                    origin.connection_id(),
                    origin.generation(),
                    self.runtime_epoch(),
                    context.endpoint,
                    crate::provisioning::canonical_json(&facts.endpoint)?,
                    serde_json::to_string(&facts.audience).map_err(|_| Error::storage())?,
                    context.attempt,
                    facts.actor.identity_id,
                    facts.expires,
                    origin.conversation_id(),
                    facts.delegate.identity_id,
                    origin.participant_id(),
                    origin.membership_epoch(),
                    0_i64,
                    origin.bound_endpoint(),
                    facts.view.device_id,
                    origin.intent.operation_id,
                ],
            )
            .map_err(|_| Error::storage())?
        };
        if inserted != 1 {
            return Err(Error::forbidden());
        }
        if initialization {
            tx.execute(
                "INSERT INTO native_assistant_initializations(delivery_id) VALUES(?1)",
                [&context.delivery],
            )
            .map_err(|_| Error::storage())?;
        }
        for (_, pid, epoch) in &facts.audience {
            tx.execute("INSERT OR IGNORE INTO resource_audiences(kind,id,conversation_id,participant_id,membership_epoch) VALUES('context_delivery',?1,?2,?3,?4)",params![context.delivery,context.origin.conversation_id(),pid,epoch]).map_err(|_|Error::storage())?;
        }
        progress(&tx, &context.delivery, self)?;
        if let Some(seq) = ready_sequence {
            if origin
                .session_active()
                .ok_or_else(Error::forbidden)?
                .ready_sequence()?
                != seq
                || !facts.view.session_lifetime.current()
                || crate::now() >= facts.expires
            {
                return Err(Error::forbidden());
            }
        }
        tx.commit().map_err(|_| Error::storage())?;
        Ok(context)
    }
    pub fn try_native_assistant_provider_read(
        &self,
        context: &AssistantProviderContext,
    ) -> Result<AssistantProviderRead> {
        self.native_assistant_provider_read(context, None, None)
    }
    pub fn try_native_assistant_memory_read(
        &self,
        context: &AssistantProviderContext,
        receipt: &AssistantProviderApplied,
    ) -> Result<AssistantProviderRead> {
        if receipt.context.delivery != context.delivery
            || receipt.context.attempt != context.attempt
        {
            return Err(Error::forbidden());
        }
        let update = {
            let c = self.assistant_connection()?;
            receipt.exporting(&c)?
        };
        self.native_assistant_provider_read(context, Some(&receipt.reference), update.as_deref())
    }
    fn native_assistant_provider_read(
        &self,
        context: &AssistantProviderContext,
        memory: Option<&str>,
        allow_update: Option<&str>,
    ) -> Result<AssistantProviderRead> {
        original_runtime(self, context)?;
        let c = self.assistant_connection()?;
        bound(&c, context)?;
        let (json, endpoint, audience, reference): (String, String, String, Option<String>) =
            if let Some(row) = journal::get(&c, &context.delivery)? {
                let (json, endpoint, audience) = row.selection(memory)?;
                (json, endpoint, audience, row.reference.clone())
            } else {
                c.query_row("SELECT d.selection_json,p.endpoint_json,p.audience_json,p.provider_ref FROM native_assistant_providers p JOIN context_deliveries d ON d.id=p.delivery_id WHERE p.delivery_id=?1 AND p.uncertain=0 AND p.rejected_at IS NULL AND p.end_started=0 AND p.closed_at IS NULL AND ((?2 IS NULL AND d.state='pending' AND p.export_started=0 AND (p.creation_started=0 OR p.created_at IS NOT NULL)) OR (?2=p.provider_ref AND p.delivered_at IS NOT NULL AND d.state='delivered'))",params![context.delivery,memory],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))).map_err(|_|Error::forbidden())?
            };
        drop(c);
        let saved: connect_protocol::ContextView =
            serde_json::from_str(&json).map_err(|_| Error::storage())?;
        let mut read = self.try_native_assistant_context_read_at(
            &context.origin,
            &context.credential,
            &context.endpoint,
            Some(saved.watermark),
        )?;
        // Repeat initial routing policy under the exact current native read
        // before possible creation. Availability hints do not erase an owned call.
        if memory.is_none() && reference.is_none() {
            if let Some(routing) = &context.routing {
                let c = self.assistant_connection()?;
                let actor = crate::identity::actor_from_connection(&c, &context.credential)?;
                check_route(
                    self,
                    &c,
                    &context.origin,
                    &actor,
                    &read.endpoint,
                    &context.endpoint,
                    routing,
                )?;
            }
        }
        if endpoint != crate::provisioning::canonical_json(&read.endpoint)? {
            return Err(Error::forbidden());
        }
        let smaller = context
            .listeners
            .keep(&audience, &read.audience, &read.group)?;
        let current = serde_json::from_str(&read.json).map_err(|_| Error::storage())?;
        if !still_visible(&saved, &current, smaller)? {
            return Err(Error::forbidden());
        }
        read.json = json;
        if memory.is_some() {
            self.validate_assistant_updates(&context, &read, allow_update, smaller)?;
        }
        let c = self.assistant_connection()?;
        if let Some(until) = memory_deadline(&c, context)? {
            read.native.expires_at = read.native.expires_at.min(until);
        }
        if let Some(until) = crate::records::context::encoded_deadline(&read.json)? {
            read.native.expires_at = read.native.expires_at.min(until);
        }
        if !read.current() {
            return Err(Error::forbidden());
        }
        let interest = memory
            .map(|_| {
                self.media_authorization
                    .watch_assistant(read.native.interval())
            })
            .transpose()?;
        Ok(AssistantProviderRead {
            interest,
            context: context.clone(),
            read,
            smaller,
            provider_ref: reference,
            initialization_admitted: false,
            update: None,
        })
    }
    pub fn begin_native_assistant_provider(
        &self,
        context: AssistantProviderContext,
        read: AssistantProviderRead,
    ) -> Result<(AssistantProviderAttempt, AssistantProviderRead)> {
        if context.initialization
            || read.update.is_some()
            || !read.current()
            || read.context.delivery != context.delivery
            || read.context.attempt != context.attempt
            || read.provider_ref.is_some()
        {
            return Err(Error::forbidden());
        }
        let mut c = self.connection()?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        bound(&tx, &context)?;
        if journal::get(&tx, &context.delivery)?.is_some() {
            journal::commit(
                self,
                tx,
                &context.delivery,
                Change::Create {
                    until: read.expires_at(),
                },
                || read.current(),
            )?;
            return Ok((AssistantProviderAttempt { context }, read));
        }
        if tx.execute("UPDATE native_assistant_providers SET creation_started=1,creation_expires_at=?2 WHERE delivery_id=?1 AND creation_started=0 AND uncertain=0 AND closed_at IS NULL",params![context.delivery,read.expires_at()]).map_err(|_|Error::storage())?!=1 {return Err(Error::new("reconciliation-required","Provider creation was already attempted"));}
        if !read.current() {
            return Err(Error::forbidden());
        }
        self.commit_provider_release(
            tx,
            crate::runtime_membership::releases::Kind::Assistant,
            &context.delivery,
            Some((
                context.origin.conversation_id(),
                context.origin.session_id(),
            )),
            read.expires_at(),
        )?;
        Ok((AssistantProviderAttempt { context }, read))
    }
    pub fn record_native_assistant_provider_created(
        &self,
        receipt: &AssistantProviderCreated,
    ) -> Result<()> {
        let context = &receipt.context;
        let (_held, mut c) = self.try_assistant_recording_connection(context)?;
        let tx = self.assistant_recording_transaction(&mut c)?;
        bound(&tx, context)?;
        if let Some(row) = journal::get(&tx, &context.delivery)? {
            if row.reference.is_none() {
                crate::context::require_fresh_provider_reference(
                    &tx,
                    &receipt.reference,
                    &context.delivery,
                )?;
            }
            return journal::commit(
                self,
                tx,
                &context.delivery,
                Change::Created {
                    reference: receipt.reference.clone(),
                },
                || true,
            );
        }
        let reference:Option<String>=tx.query_row("SELECT provider_ref FROM native_assistant_providers WHERE delivery_id=?1 AND creation_started=1",[&context.delivery],|r|r.get(0)).map_err(|_|Error::forbidden())?;
        if let Some(saved) = reference {
            if saved == receipt.reference {
                return Ok(());
            }
            return Err(Error::new("conflict", "Provider reference changed"));
        }
        crate::context::require_fresh_provider_reference(
            &tx,
            &receipt.reference,
            &context.delivery,
        )?;
        tx.execute("UPDATE native_assistant_providers SET provider_ref=?2,created_at=?3,export_started=CASE WHEN EXISTS(SELECT 1 FROM native_assistant_initializations i WHERE i.delivery_id=?1 AND i.started=1) THEN 1 ELSE export_started END,export_expires_at=CASE WHEN EXISTS(SELECT 1 FROM native_assistant_initializations i WHERE i.delivery_id=?1 AND i.started=1) THEN (SELECT expires_at FROM native_assistant_initializations WHERE delivery_id=?1) ELSE export_expires_at END WHERE delivery_id=?1",params![context.delivery,receipt.reference,crate::now()]).map_err(|_|Error::storage())?;
        tx.execute(
            "UPDATE context_deliveries SET provider_ref=?2,updated_at=?3 WHERE id=?1",
            params![context.delivery, receipt.reference, crate::now()],
        )
        .map_err(|_| Error::storage())?;
        progress(&tx, &context.delivery, self)?;
        tx.commit().map_err(|_| Error::storage())
    }
    pub fn begin_native_assistant_export(
        &self,
        context: AssistantProviderContext,
        read: AssistantProviderRead,
    ) -> Result<(AssistantProviderExport, AssistantProviderRead)> {
        if context.initialization
            || read.update.is_some()
            || !read.current()
            || read.context.delivery != context.delivery
            || read.context.attempt != context.attempt
        {
            return Err(Error::forbidden());
        }
        let reference = read.provider_ref()?.to_owned();
        let json = read.context_json()?.to_owned();
        let mut c = self.connection()?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        bound(&tx, &context)?;
        if journal::get(&tx, &context.delivery)?.is_some() {
            journal::commit(
                self,
                tx,
                &context.delivery,
                Change::Export {
                    reference: reference.clone(),
                    until: read.expires_at(),
                },
                || read.current(),
            )?;
            return Ok((
                AssistantProviderExport {
                    context,
                    reference,
                    json,
                },
                read,
            ));
        }
        if tx.execute("UPDATE native_assistant_providers SET export_started=1,export_expires_at=?2 WHERE delivery_id=?1 AND export_started=0 AND uncertain=0 AND provider_ref=?3 AND end_started=0 AND closed_at IS NULL",params![context.delivery,read.expires_at(),reference]).map_err(|_|Error::storage())?!=1 {return Err(Error::new("reconciliation-required","Context export was already attempted"));}
        if !read.current() {
            return Err(Error::forbidden());
        }
        tx.commit().map_err(|_| Error::storage())?;
        Ok((
            AssistantProviderExport {
                context,
                reference,
                json,
            },
            read,
        ))
    }
    pub fn record_native_assistant_delivered(
        &self,
        receipt: &AssistantProviderApplied,
    ) -> Result<()> {
        let context = &receipt.context;
        let (_held, mut c) = self.try_assistant_recording_connection(context)?;
        let tx = self.assistant_recording_transaction(&mut c)?;
        bound(&tx, context)?;
        if journal::get(&tx, &context.delivery)?.is_some() {
            return journal::commit(
                self,
                tx,
                &context.delivery,
                Change::Delivered {
                    reference: receipt.reference.clone(),
                },
                || true,
            );
        }
        let delivered:Option<i64>=tx.query_row("SELECT delivered_at FROM native_assistant_providers WHERE delivery_id=?1 AND provider_ref=?2 AND export_started=1 AND rejected_at IS NULL",params![context.delivery,receipt.reference],|r|r.get(0)).map_err(|_|Error::forbidden())?;
        if delivered.is_some() {
            return Ok(());
        }
        if tx.execute("UPDATE native_assistant_providers SET delivered_at=COALESCE(delivered_at,?2) WHERE delivery_id=?1 AND provider_ref=?3 AND export_started=1",params![context.delivery,crate::now(),receipt.reference]).map_err(|_|Error::storage())?!=1{return Err(Error::forbidden());}
        tx.execute("UPDATE context_deliveries SET state='delivered',provider_ref=?2,updated_at=?3 WHERE id=?1 AND state IN ('pending','uncertain')",params![context.delivery,receipt.reference,crate::now()]).map_err(|_|Error::storage())?;
        progress(&tx, &context.delivery, self)?;
        tx.commit().map_err(|_| Error::storage())
    }
    pub fn native_assistant_creation_uncertain(
        &self,
        attempt: &AssistantProviderAttempt,
    ) -> Result<()> {
        self.assistant_uncertain(&attempt.context)
    }
    pub fn native_assistant_export_uncertain(
        &self,
        export: &AssistantProviderExport,
    ) -> Result<()> {
        self.assistant_uncertain(&export.context)
    }
    pub fn native_assistant_export_incomplete(
        &self,
        export: &AssistantProviderExport,
    ) -> Result<()> {
        self.assistant_uncertain_problem(&export.context, "incomplete")
    }
    fn assistant_uncertain(&self, context: &AssistantProviderContext) -> Result<()> {
        self.assistant_uncertain_problem(context, "unknown")
    }
    fn assistant_uncertain_problem(
        &self,
        context: &AssistantProviderContext,
        problem: &str,
    ) -> Result<()> {
        let (_held, mut c) = self.try_assistant_recording_connection(context)?;
        let tx = self.assistant_recording_transaction(&mut c)?;
        bound(&tx, context)?;
        if journal::get(&tx, &context.delivery)?.is_some() {
            return journal::commit(
                self,
                tx,
                &context.delivery,
                Change::Unknown {
                    problem: problem.into(),
                },
                || true,
            );
        }
        if tx.execute("UPDATE native_assistant_providers SET uncertain=1,problem=?2 WHERE delivery_id=?1 AND creation_started=1 AND delivered_at IS NULL",params![context.delivery,problem]).map_err(|_|Error::storage())?!=1{return Err(Error::forbidden());}
        tx.execute("UPDATE context_deliveries SET state='uncertain',updated_at=?2 WHERE id=?1 AND state='pending'",params![context.delivery,crate::now()]).map_err(|_|Error::storage())?;
        progress(&tx, &context.delivery, self)?;
        tx.commit().map_err(|_| Error::storage())
    }
}
