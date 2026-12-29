//! Provider jobs originate inside the signed Send, retaining the exact source
//! credential and participant epoch. Later decisions carry only changed evidence.
use super::*;
use connect_protocol::ProviderDelivery;
use std::collections::{BTreeSet, HashSet};
mod context;
mod discard;
mod dispatch;
pub(crate) mod early;
#[cfg(test)]
mod tests;
pub(crate) use context::{
    context_count, context_entry, context_messages, contexts, contexts_before, merge_contexts,
    selection, task_message_rank, PrivateSource,
};
use discard::Discard;
pub(crate) use discard::{discard, discard_event};
pub(crate) use dispatch::{claim, delivery, finish, recover, settle};

pub(crate) fn context_revision(c: &Connection, cid: &str, id: &str) -> Result<i64> {
    let index = index(c).ok_or_else(Error::storage)?;
    let state = index.0.read().map_err(storage)?;
    Ok(state
        .routes
        .jobs
        .get(id)
        .filter(|job| job.cid == cid && job.claim.as_ref().is_some_and(|v| v.context.is_some()))
        .ok_or_else(Error::forbidden)?
        .revision)
}
pub(crate) fn context_source(
    c: &Connection,
    cid: &str,
    id: &str,
    member: Option<&MemberView>,
) -> Result<Option<(String, bool)>> {
    let index = index(c).ok_or_else(Error::storage)?;
    let state = index.0.read().map_err(storage)?;
    Ok(state
        .routes
        .jobs
        .get(id)
        .filter(|job| job.cid == cid && job.claim.as_ref().is_some_and(|v| v.context.is_some()))
        .map(|job| {
            (
                job.sender.identity.clone(),
                member.is_some_and(|m| job.sender.matches(m)),
            )
        }))
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Intent {
    pub(super) id: String,
    route: String,
    credential: String,
    connector: String,
    target: Address,
    installation: String,
    supported: bool,
}
impl Intent {
    fn initial(&self) -> &'static str {
        if self.supported {
            "pending"
        } else {
            "unsupported"
        }
    }
}
/// Reason on a job whose outcome was recorded after the authority it was sent
/// on had ended. The provider's answer, if any, was not delivered.
pub(crate) const AUTHORITY_ENDED: &str = "sender-authority-ended";
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Claim {
    pub(crate) runtime: String,
    pub(crate) token: String,
    pub(crate) previous: Option<String>,
    pub(crate) context: Option<String>,
    pub(crate) policy: String,
    at: i64,
    anchor: i64,
    watermark: u64,
    pub(crate) grant: Option<String>,
    task_origin: bool,
    conversational: bool,
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Observation {
    pub(crate) projection: String,
    pub(crate) event: String,
    pub(crate) encoded: String,
    pub(crate) latest: String,
    pub(crate) replied: bool,
    pub(crate) provenance: String,
    pub(crate) rank: DeliveryState,
    pub(crate) sms_digest: Option<String>,
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Progress {
    tenant: i64,
    principal: i64,
    conversation: i64,
    id: String,
    revision: i64,
    at: i64,
    pub(crate) state: String,
    pub(crate) external: Option<String>,
    pub(crate) claim: Option<Claim>,
    pub(crate) admit: bool,
    pub(crate) denied: Option<String>,
    pub(crate) observation: Option<Observation>,
    pub(crate) remember: bool,
    pub(crate) replied: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    discard: Option<Discard>,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Signed {
    progress: Progress,
    witness: [u8; 32],
}
impl Progress {
    fn digest(&self) -> Result<[u8; 32]> {
        Ok(
            Sha256::digest(serde_json::to_vec(&("provider-progress/v1", self)).map_err(storage)?)
                .into(),
        )
    }
    fn fact(&self, body: Vec<u8>) -> Result<Fact> {
        if self.at <= 0 || self.revision < 1 || self.id.is_empty() {
            return Err(Error::storage());
        }
        let mut deliveries = Vec::new();
        let actor = if let Some(d) = &self.discard {
            for address in &d.recipients {
                deliveries.push(Delivery {
                    recipient_k: address.principal,
                    membership_epoch: Some(i64::try_from(address.epoch).map_err(storage)?),
                    projection: 1,
                });
            }
            d.principal
        } else {
            self.principal
        };
        Ok(Fact {
            tenant_k: self.tenant,
            actor_k: actor,
            conversation_k: Some(self.conversation),
            subject_kind: 35,
            subject_k: session_address(self.tenant, self.conversation, &self.id),
            revision: Some(self.revision),
            occurred_ms: self.at.checked_mul(1000).ok_or_else(Error::storage)?,
            session_k: None,
            phase: Phase::Immediate {
                mutation_id: format!("provider_{}_{}", self.id, self.revision),
                digest: self.digest()?,
            },
            body,
            deliveries,
        })
    }
}
#[derive(Clone)]
pub(crate) struct Job {
    seq: i64,
    revision: i64,
    tenant: i64,
    conversation: i64,
    updated: i64,
    pub(crate) id: String,
    pub(crate) route: String,
    pub(crate) credential: String,
    pub(crate) message: String,
    pub(crate) cid: String,
    pub(crate) connector: String,
    pub(crate) state: String,
    pub(crate) external: Option<String>,
    pub(crate) claim: Option<Arc<Claim>>,
    pub(crate) admitted: bool,
    pub(crate) observation: Option<Arc<Observation>>,
    pub(crate) replied: bool,
    audience: Arc<[Address]>,
    denied: Option<String>,
    sender: Address,
    pub(super) target: Address,
    task: bool,
    installation: String,
    rank: DeliveryState,
    reported: i64,
    provenance: String,
}
impl Job {
    /// A copy of the store must not ask a provider about the original's sends.
    pub(crate) fn sent_by(&self, installation: &str) -> bool {
        self.installation == installation
    }
    pub(crate) fn require_current(
        &self,
        r: &crate::Route,
        actor: &Actor,
        peer: &Actor,
    ) -> Result<()> {
        if r.id != self.route
            || r.conversation_id != self.cid
            || r.connector != self.connector
            || self.sender.identity != actor.identity_id
            || self.target.identity != peer.identity_id
            || r.identity_id != peer.identity_id
            || !actor.permits_recipient(&peer.identity_id)
            || !peer.permits_recipient(&actor.identity_id)
        {
            return Err(Error::forbidden());
        }
        Ok(())
    }
    pub(crate) fn next(&self, state: &str) -> Result<Progress> {
        Ok(Progress {
            tenant: self.tenant,
            principal: self.sender.principal,
            conversation: self.conversation,
            id: self.id.clone(),
            revision: self.revision.checked_add(1).ok_or_else(Error::storage)?,
            state: state.into(),
            at: crate::now(),
            claim: None,
            admit: false,
            denied: None,
            external: self.external.clone(),
            observation: None,
            remember: false,
            replied: false,
            discard: None,
        })
    }
    pub(super) fn receipt(&self) -> RecipientReceipt {
        RecipientReceipt {
            conversation_id: self.cid.clone(),
            message_id: self.message.clone(),
            participant_id: self.target.participant.clone(),
            membership_epoch: self.target.epoch,
            channel: "provider".into(),
            delivery_id: self.id.clone(),
            state: self.rank,
            provenance: self.provenance.clone(),
            observed_at: self.reported,
        }
    }
}
// One worker owns delivery for the installation. Its wake is a single
// latched hint, never a claim. The queue outlives an individual worker.
struct QueueWake {
    routes: Option<HashSet<String>>,
    signal: std::sync::Weak<tokio::sync::Notify>,
}

impl Store {
    /// Install under the same lock as the live message projection. The
    /// worker must drain existing jobs immediately after registration.
    pub fn register_provider_queue_wake(
        &self,
        role: &crate::ProviderWorkerOwnership,
        routes: Option<&[String]>,
        signal: &Arc<tokio::sync::Notify>,
    ) -> Result<()> {
        self.require_provider_worker(role)?;
        let owner = self.require_runtime_owner()?;
        let writer = owner
            .session_writer
            .get()
            .filter(|writer| writer.available() && writer.durable.upgrade().is_some())
            .ok_or_else(Error::storage)?;
        let mut state = writer.messages.0.write().map_err(storage)?;
        state.routes.register_wake(routes, signal)
    }
    /// One explicit status pass over this installation's own uncertain sends:
    /// at most `limit` original job IDs for these connectors, oldest first.
    /// A later pass continues after the last one. Selection grants no provider
    /// access; `admit_provider_reconciliation` authorizes each read.
    pub fn uncertain_provider_jobs(
        &self,
        role: &crate::ProviderWorkerOwnership,
        connectors: &[String],
        limit: usize,
    ) -> Result<Vec<(String, String)>> {
        self.require_provider_worker(role)?;
        let owner = self.require_runtime_owner()?;
        let writer = owner
            .session_writer
            .get()
            .filter(|writer| writer.available() && writer.durable.upgrade().is_some())
            .ok_or_else(Error::storage)?;
        let installation = self.authority.state_identity();
        let mut state = writer.messages.0.write().map_err(storage)?;
        Ok(state.routes.uncertain(connectors, installation, limit))
    }
}

impl Routes {
    fn register_wake(
        &mut self,
        routes: Option<&[String]>,
        signal: &Arc<tokio::sync::Notify>,
    ) -> Result<()> {
        if self
            .wake
            .as_ref()
            .is_some_and(|old| old.signal.upgrade().is_some())
        {
            return Err(Error::new(
                "runtime-role-busy",
                "Provider queue is already observed",
            ));
        }
        self.wake = Some(QueueWake {
            routes: routes.map(|ids| ids.iter().cloned().collect()),
            signal: Arc::downgrade(signal),
        });
        Ok(())
    }
}
impl Routes {
    fn uncertain(
        &mut self,
        connectors: &[String],
        installation: &str,
        limit: usize,
    ) -> Vec<(String, String)> {
        let mut waiting: Vec<_> = self
            .unresolved
            .values()
            .flatten()
            .filter_map(|id| self.jobs.get(id))
            .filter(|job| {
                job.state == "uncertain"
                    && job.sent_by(installation)
                    && connectors.contains(&job.connector)
            })
            .map(|job| ((job.seq, job.id.clone()), job.connector.clone()))
            .collect();
        waiting.sort_unstable();
        let next = self.checked.as_ref().map_or(0, |last| {
            waiting.partition_point(|(position, _)| position <= last)
        });
        waiting.rotate_left(next);
        waiting.truncate(limit);
        if let Some((last, _)) = waiting.last() {
            self.checked = Some(last.clone());
        }
        waiting
            .into_iter()
            .map(|((_, id), connector)| (id, connector))
            .collect()
    }
}
impl QueueWake {
    fn accepts(&self, route: &str) -> bool {
        self.routes.as_ref().is_none_or(|ids| ids.contains(route))
    }

    fn changed(&self) {
        // notify_one retains a permit if publication beats the first wait.
        if let Some(wake) = self.signal.upgrade() {
            wake.notify_one();
        }
    }
}

#[derive(Default)]
pub(super) struct Routes {
    wake: Option<QueueWake>,
    pub(super) jobs: HashMap<String, Job>,
    // Where the last explicit status pass stopped. It holds no outcome.
    checked: Option<(i64, String)>,
    early: early::EarlyFinals,
    rooms: HashMap<String, Vec<String>>,
    // Only the rooms with pre-activation jobs can need a second status page.
    // Never retain outcomes, recipients or permission checks from SQL.
    historical_rooms: HashSet<String>,
    historical_sms: HashMap<String, Vec<String>>,
    pending: BTreeSet<(i64, String)>,
    pending_sms: HashMap<String, BTreeSet<(i64, String)>>,
    anchors: crate::context::Ranks,
    contexts: HashMap<(String, String, u64), Vec<(i64, String)>>,
    sending: HashSet<String>,
    busy: HashSet<String>,
    unresolved: HashMap<String, HashSet<String>>,
    chats: HashMap<String, (i64, String, String)>,
    events: HashMap<(String, String), String>,
    bindings: HashMap<(String, String), HashSet<String>>,
    references: HashSet<String>,
    sms: HashMap<String, HashSet<String>>,
    sms_events: HashMap<String, (String, String)>,
    inbound: HashMap<(String, String), (String, String)>,
    external: HashSet<(String, String)>,
}
pub(super) fn plan(
    store: &Store,
    c: &Connection,
    actor: &Actor,
    op: &Operation,
    recipients: &[Address],
) -> Result<Vec<Intent>> {
    let Operation::Send {
        conversation_id,
        message,
        ..
    } = op
    else {
        return Ok(vec![]);
    };
    let selected: HashMap<_, _> = recipients
        .iter()
        .map(|a| (a.identity.as_str(), a))
        .collect();
    let mut jobs = Vec::new();
    for (route, identity, connector) in
        crate::participant_routes::bindings::outgoing(c, conversation_id, &actor.identity_id)?
    {
        let Some(&target) = selected.get(identity.as_str()) else {
            continue;
        };
        jobs.push(Intent {
            id: uuid::Uuid::new_v4().to_string(),
            route,
            connector,
            credential: actor.credential_id.clone(),
            target: target.clone(),
            installation: store.authority.state_identity().to_owned(),
            supported: message.content_type == "text/plain"
                && message.body_encoding == BodyEncoding::Utf8
                && message.attachments.is_empty(),
        });
    }
    jobs.sort_by(|a, b| a.id.cmp(&b.id));
    Ok(jobs)
}
/// One private STOP fact covers every affected pending SMS. Both the
/// queue and the public job/receipt projections change under this guard.
pub(crate) struct PendingSms<'a>(std::sync::RwLockWriteGuard<'a, State>);
impl Index {
    pub(crate) fn pending_sms(&self) -> Result<PendingSms<'_>> {
        Ok(PendingSms(self.0.write().map_err(storage)?))
    }
}
impl PendingSms<'_> {
    pub(crate) fn cancel_before(&mut self, route: &str, seq: i64, at: i64) -> Result<()> {
        self.0
            .routes
            .stop_pending(route, |job| Ok((job < seq).then_some(at)))
    }
}
impl Routes {
    pub(super) fn restore_history(&mut self, c: &Connection) -> Result<()> {
        self.early.restore_history(c)?;
        let mut query = c
            .prepare(
                "SELECT DISTINCT r.conversation_id FROM main.provider_jobs j
             JOIN main.connector_routes r ON r.id=j.route_id",
            )
            .map_err(storage)?;
        let rooms = query
            .query_map([], |r| r.get::<_, String>(0))
            .map_err(storage)?;
        for room in rooms {
            self.historical_rooms.insert(room.map_err(storage)?);
        }
        let mut query = c
            .prepare(
                "SELECT DISTINCT j.provider_id,j.route_id FROM main.provider_jobs j
             JOIN main.connector_routes r ON r.id=j.route_id
             WHERE r.connector='telnyx' AND j.provider_id IS NOT NULL",
            )
            .map_err(storage)?;
        let bindings = query
            .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))
            .map_err(storage)?;
        for binding in bindings {
            let (external, route) = binding.map_err(storage)?;
            self.historical_sms.entry(external).or_default().push(route);
        }
        Ok(())
    }

    fn historical_sms(&self, external: &str, routes: Option<&[String]>) -> bool {
        self.historical_sms.get(external).is_some_and(|ids| {
            ids.iter()
                .any(|id| routes.is_none_or(|allowed| allowed.contains(id)))
        })
    }

    fn stop_pending(
        &mut self,
        route: &str,
        mut cutoff: impl FnMut(i64) -> Result<Option<i64>>,
    ) -> Result<()> {
        let Some(queue) = self.pending_sms.get_mut(route) else {
            return Ok(());
        };
        while let Some((seq, _)) = queue.first() {
            let Some(at) = cutoff(*seq)? else { break };
            let key = queue.pop_first().ok_or_else(Error::storage)?;
            let job = self.jobs.get_mut(&key.1).ok_or_else(Error::storage)?;
            if !self.pending.remove(&key) || job.state != "pending" || job.claim.is_some() {
                return Err(Error::storage());
            }
            job.state = "cancelled".into();
            job.denied = Some("opted-out".into());
            job.rank = DeliveryState::Failed;
            // Connect held the text back; there is no verified provider observation.
            job.provenance = "journal".into();
            job.reported = at;
            job.updated = at;
        }
        Ok(())
    }
    pub(super) fn recover_stops(
        &mut self,
        routing: &crate::participant_routes::bindings::Directory,
    ) -> Result<()> {
        let routes = self.pending_sms.keys().cloned().collect::<Vec<_>>();
        for route in routes {
            self.stop_pending(&route, |seq| routing.first_stop_after(&route, seq))?;
        }
        Ok(())
    }
    pub(super) fn len(&self) -> usize {
        self.jobs.len()
    }
    pub(super) fn validate(&self, v: &Change) -> Result<()> {
        let Operation::Send { message, .. } = &v.operation else {
            return Err(Error::storage());
        };
        let mut seen = HashSet::new();
        let supported = message.content_type == "text/plain"
            && message.body_encoding == BodyEncoding::Utf8
            && message.attachments.is_empty();
        for j in &v.jobs {
            if j.id.is_empty()
                || j.route.is_empty()
                || j.credential.is_empty()
                || j.connector.is_empty()
                || j.installation.is_empty()
                || self.jobs.contains_key(&j.id)
                || !seen.insert(&j.route)
                || j.target.identity == v.actor.identity
                || !v.recipients.contains(&j.target)
                || j.supported != supported
            {
                return Err(Error::storage());
            }
        }
        if !v.jobs.windows(2).all(|p| p[0].id < p[1].id) {
            return Err(Error::storage());
        }
        if let Some(ingress) = &v.incoming {
            if ingress.route.is_empty()
                || ingress.mutation.is_empty()
                || ingress.external.is_empty()
                || ingress.digest.len() != 64
                || v.reply.is_some()
                || v.task.is_some()
                || v.settlement.is_some()
                || self
                    .inbound
                    .contains_key(&(ingress.route.clone(), ingress.mutation.clone()))
                || self
                    .external
                    .contains(&(ingress.route.clone(), ingress.external.clone()))
            {
                return Err(conflict());
            }
        }
        if let Some(progress) = &v.settlement {
            let (job, _) = self.validate_progress(progress)?;
            if !progress.replied
                || job.replied
                || v.actor != job.target
                || !v.recipients.contains(&job.sender)
                || job.cid != v.cid()?
                || message.in_reply_to_msg.as_ref() != Some(&job.message)
            {
                return Err(Error::storage());
            }
        }
        Ok(())
    }
    pub(super) fn install(&mut self, seq: i64, v: &Change) -> Result<()> {
        if let Some(ingress) = &v.incoming {
            self.inbound.insert(
                (ingress.route.clone(), ingress.mutation.clone()),
                (
                    ingress.digest.clone(),
                    v.message.clone().ok_or_else(Error::storage)?,
                ),
            );
            self.external
                .insert((ingress.route.clone(), ingress.external.clone()));
        }
        if let Some(progress) = &v.settlement {
            self.progress(seq, progress.clone())?;
        }
        if v.jobs.is_empty() {
            return Ok(());
        }
        let audience: Arc<[Address]> = Arc::from(v.recipients.as_slice());
        for j in &v.jobs {
            let job = Job {
                audience: audience.clone(),
                seq,
                updated: v.at,
                revision: 0,
                tenant: v.tenant,
                conversation: v.conversation,
                id: j.id.clone(),
                route: j.route.clone(),
                credential: j.credential.clone(),
                message: v.message.clone().ok_or_else(Error::storage)?,
                cid: v.cid()?.into(),
                connector: j.connector.clone(),
                state: j.initial().into(),
                external: None,
                claim: None,
                admitted: false,
                observation: None,
                denied: None,
                sender: v.actor.clone(),
                target: j.target.clone(),
                task: v.task.is_some(),
                installation: j.installation.clone(),
                reported: v.at,
                provenance: "journal".into(),
                replied: false,
                rank: if j.supported {
                    DeliveryState::Queued
                } else {
                    DeliveryState::Failed
                },
            };
            if j.supported {
                self.pending.insert((seq, j.id.clone()));
                if j.connector == "telnyx" {
                    self.pending_sms
                        .entry(j.route.clone())
                        .or_default()
                        .insert((seq, j.id.clone()));
                }
            }
            self.rooms
                .entry(job.cid.clone())
                .or_default()
                .push(j.id.clone());
            self.jobs.insert(j.id.clone(), job);
        }
        if let Some(wake) = &self.wake {
            if v.jobs
                .iter()
                .any(|job| job.supported && wake.accepts(&job.route))
            {
                wake.changed();
            }
        }
        Ok(())
    }
    fn validate_progress(&self, p: &Progress) -> Result<(&Job, Option<rule::Advance>)> {
        let j = self.jobs.get(&p.id).ok_or_else(Error::storage)?;
        if j.revision.checked_add(1) != Some(p.revision)
            || j.tenant != p.tenant
            || j.conversation != p.conversation
            || j.sender.principal != p.principal
            || p.at <= 0
            || (j.external.is_some() && j.external != p.external)
            || (p.remember && (p.external.is_none() || p.state != "completed"))
            || (p.replied && (j.replied || p.state != "completed"))
            || (p.denied.is_some()
                && p.state != "cancelled"
                && !(p.denied.as_deref() == Some(AUTHORITY_ENDED)
                    && p.observation.is_some()
                    && !p.replied
                    && !p.remember))
        {
            return Err(Error::storage());
        }
        let valid = if let Some(discard) = &p.discard {
            discard.matches(j, p)
        } else if p.claim.is_some() {
            j.state == "pending" && p.state == "sending" && !p.admit && p.observation.is_none()
        } else if p.admit {
            j.state == "sending"
                && p.state == "sending"
                && j.claim.is_some()
                && !j.admitted
                && p.observation.is_none()
        } else if let Some(o) = &p.observation {
            matches!(
                j.state.as_str(),
                "sending" | "uncertain" | "accepted" | "completed" | "delivered" | "failed"
            ) && matches!(
                p.state.as_str(),
                "uncertain" | "accepted" | "completed" | "delivered" | "failed"
            ) && !self.events.contains_key(&(p.id.clone(), o.event.clone()))
                && o.rank != DeliveryState::Read
                && (o.replied == (j.replied || p.replied))
        } else {
            match j.state.as_str() {
                "pending" => matches!(p.state.as_str(), "cancelled" | "failed" | "uncertain"),
                "sending" => {
                    matches!(
                        p.state.as_str(),
                        "accepted" | "completed" | "uncertain" | "failed" | "delivered"
                    ) || (p.state == "cancelled" && !j.admitted)
                }
                _ => false,
            }
        };
        if !valid
            || p.claim.as_ref().is_some_and(|c| {
                c.runtime.is_empty()
                    || c.token.is_empty()
                    || c.policy.is_empty()
                    || c.at != p.at
                    || (c.previous.is_some() && c.task_origin)
                    || (!c.conversational && c.context.is_some())
            })
            || p.observation
                .as_ref()
                .is_some_and(|o| o.sms_digest.is_some() && self.sms_events.contains_key(&o.event))
        {
            return Err(Error::storage());
        }
        // Keep the provider's own evidence separate from the native lane.
        // Preferences filter its projection, never the underlying observation.
        let delivered = p.observation.as_ref().map_or_else(
            || p.state == "delivered",
            |o| o.rank == DeliveryState::Delivered,
        );
        let advance = if delivered {
            rule::Advance::select(
                j.rank,
                DeliveryState::Delivered,
                true,
                p.id == j.id
                    && p.tenant == j.tenant
                    && p.conversation == j.conversation
                    && p.principal == j.sender.principal
                    && j.revision.checked_add(1) == Some(p.revision),
                j.target != j.sender
                    && j.audience.contains(&j.target)
                    && j.audience.contains(&j.sender)
                    && j.target.epoch > 0,
            )?
        } else {
            None
        };
        Ok((j, advance))
    }
    fn progress(&mut self, seq: i64, p: Progress) -> Result<()> {
        let (job, advance) = self.validate_progress(&p)?;
        let publish_delivery = advance.is_some();
        if let Some(advance) = advance {
            advance.commit(
                job.id == p.id && job.revision.checked_add(1) == Some(p.revision),
                seq,
            )?;
        }
        let j = self.jobs.get_mut(&p.id).ok_or_else(Error::storage)?;
        let removed_pending = self.pending.remove(&(j.seq, j.id.clone()));
        let released_route = !j.task
            && (j.state == "sending" && p.state != "sending"
                || matches!(j.state.as_str(), "uncertain" | "failed")
                    && !matches!(p.state.as_str(), "uncertain" | "failed"));
        if let Some(jobs) = self.pending_sms.get_mut(&j.route) {
            jobs.remove(&(j.seq, j.id.clone()));
        }
        if p.state == "sending" {
            self.sending.insert(j.id.clone());
            if !j.task {
                self.busy.insert(j.route.clone());
            }
        } else if self.sending.remove(&j.id) && !j.task {
            self.busy.remove(&j.route);
        }
        let unresolved = self.unresolved.entry(j.route.clone()).or_default();
        if matches!(p.state.as_str(), "uncertain" | "failed") {
            unresolved.insert(j.id.clone());
        } else {
            unresolved.remove(&j.id);
        }
        if let Some(c) = p.claim {
            if c.context.is_some() {
                self.anchors.next(c.anchor).ok_or_else(Error::storage)?;
                let rank = self.anchors.push(c.anchor, seq);
                self.contexts
                    .entry((j.cid.clone(), j.sender.participant.clone(), j.sender.epoch))
                    .or_default()
                    .push((rank, j.id.clone()));
            }
            j.claim = Some(Arc::new(c));
        }
        j.updated = p.at;
        j.admitted |= p.admit;
        j.replied |= p.replied;
        j.revision = p.revision;
        j.denied = p.denied;
        j.state = p.state;
        j.external = p.external;
        if let Some(external) = &j.external {
            self.references.insert(external.clone());
            self.bindings
                .entry((j.route.clone(), external.clone()))
                .or_default()
                .insert(j.id.clone());
            if j.connector == "telnyx" {
                self.sms
                    .entry(external.clone())
                    .or_default()
                    .insert(j.id.clone());
            }
            if p.remember && self.chats.get(&j.route).is_none_or(|(n, _, _)| *n < j.seq) {
                let claim = j.claim.as_ref().ok_or_else(Error::storage)?;
                if !claim.task_origin {
                    self.chats.insert(
                        j.route.clone(),
                        (j.seq, claim.policy.clone(), external.clone()),
                    );
                }
            }
        }
        let (candidate, provenance) = if let Some(o) = p.observation {
            if let Some(digest) = &o.sms_digest {
                if self
                    .sms_events
                    .insert(o.event.clone(), (j.id.clone(), digest.clone()))
                    .is_some()
                {
                    return Err(conflict());
                }
            }
            self.events
                .insert((j.id.clone(), o.event.clone()), o.encoded.clone());
            let pair = (o.rank, o.provenance.clone());
            j.observation = Some(Arc::new(o));
            pair
        } else {
            (
                match j.state.as_str() {
                    // Not live: every server path that ends in `delivered` brings an
                    // observation, and `finish_provider_job` refuses the state.
                    "delivered" => DeliveryState::Delivered,
                    "failed" | "cancelled" => DeliveryState::Failed,
                    "accepted" | "completed" => DeliveryState::Accepted,
                    _ => DeliveryState::Unknown,
                },
                // No verified provider observation. Only a job that was handed to
                // the provider can have a state from there. `sending` stays
                // `journal`: its claim ranks first and the admission not higher.
                if j.admitted {
                    "provider_state"
                } else {
                    "journal"
                }
                .to_string(),
            )
        };
        if publish_delivery
            || (candidate != DeliveryState::Delivered && weight(candidate) > weight(j.rank))
        {
            j.rank = candidate;
            j.provenance = provenance;
            j.reported = p.at;
        }
        // A declined candidate can return None despite a second runnable
        // job. Settlement and explicit discard can also unblock chat order.
        if !self.pending.is_empty() && (released_route || (removed_pending && j.state != "sending"))
        {
            if let Some(wake) = self.wake.as_ref().filter(|wake| wake.accepts(&j.route)) {
                wake.changed();
            }
        }
        Ok(())
    }
    pub(super) fn fold(&mut self, writer: &Durable, entry: &Entry) -> Result<()> {
        if early::is_early(entry) {
            return self.early.fold(writer, entry);
        }
        let signed = decode(entry)?;
        if signed.witness
            != writer
                .ids()
                .close_witness(&writer.installation_id(), &signed.progress.digest()?)
            || signed.progress.replied
        {
            return Err(Error::storage());
        }
        self.progress(entry.seq, signed.progress)
    }
}
fn weight(s: DeliveryState) -> u8 {
    match s {
        DeliveryState::Queued => 0,
        DeliveryState::Unknown => 1,
        DeliveryState::Accepted => 2,
        DeliveryState::Failed => 3,
        DeliveryState::Delivered => 4,
        DeliveryState::Read => 5,
    }
}
fn decode(entry: &Entry) -> Result<Signed> {
    let v: Signed = serde_json::from_slice(&entry.fact.body).map_err(storage)?;
    if v.progress.fact(entry.fact.body.clone())? != entry.fact {
        return Err(Error::storage());
    }
    Ok(v)
}
pub(super) fn check_entry(entry: &Entry) -> Result<()> {
    if early::is_early(entry) {
        return early::check_entry(entry);
    }
    decode(entry).map(|_| ())
}
/// Test observations of the installed projections. A job can have many
/// progress entries but only one current observation, and each receipt
/// event is retained independently of the current observation.
#[cfg(test)]
pub(crate) struct TestProjection {
    pub(crate) messages: u64,
    pub(crate) receipts: u64,
    pub(crate) jobs: Vec<Job>,
}
#[cfg(test)]
pub(crate) fn test_projection(c: &Connection) -> Result<TestProjection> {
    let i = index(c).ok_or_else(Error::storage)?;
    let state = i.0.read().map_err(storage)?;
    let mut jobs = state.routes.jobs.values().cloned().collect::<Vec<_>>();
    jobs.sort_by_key(|job| job.seq);
    Ok(TestProjection {
        messages: state.messages.len() as u64,
        receipts: state.routes.events.len() as u64,
        jobs,
    })
}
#[cfg(test)]
impl Job {
    pub(crate) fn sms_decision(&self) -> (String, Option<String>, Option<String>) {
        (
            self.state.clone(),
            self.denied.clone(),
            self.claim.as_ref().and_then(|claim| claim.grant.clone()),
        )
    }
}
pub(crate) fn job(c: &Connection, id: &str) -> Result<Option<Job>> {
    let Some(i) = index(c) else { return Ok(None) };
    let current = i.0.read().map_err(storage)?.routes.jobs.get(id).cloned();
    Ok(current)
}
pub(crate) fn prior(c: &Connection, id: &str, event: &str) -> Result<Option<String>> {
    let i = index(c).ok_or_else(Error::storage)?;
    let prior =
        i.0.read()
            .map_err(storage)?
            .routes
            .events
            .get(&(id.into(), event.into()))
            .cloned();
    Ok(prior)
}
pub(crate) fn stage(c: &Connection, store: &Store, p: Progress, deadline: i64) -> Result<()> {
    if p.replied {
        return Err(Error::storage());
    }
    let index = index(c).ok_or_else(Error::storage)?;
    index
        .0
        .read()
        .map_err(storage)?
        .routes
        .validate_progress(&p)?;
    let writer = crate::transitions::native_streams::witness::writer(store)?;
    let env = Signed {
        witness: writer
            .ids()
            .close_witness(&writer.installation_id(), &p.digest()?),
        progress: p,
    };
    let fact = env
        .progress
        .fact(serde_json::to_vec(&env).map_err(storage)?)?;
    store.stage_application(fact, deadline, move |seq| {
        index
            .0
            .write()
            .map_err(storage)?
            .routes
            .progress(seq, env.progress)
    })
}
pub(crate) fn status(
    c: &Connection,
    actor: &Actor,
    cid: &str,
    limit: u32,
) -> Result<(Vec<ProviderDelivery>, bool)> {
    let Some(i) = index(c) else {
        return Ok((vec![], true));
    };
    let member = audience::member(c, &actor.identity_id, cid, true)?;
    let state = i.0.read().map_err(storage)?;
    let mut results = vec![];
    if let Some(room) = state.routes.rooms.get(cid) {
        for id in room.iter().rev() {
            let j = state.routes.jobs.get(id).ok_or_else(Error::storage)?;
            if !(j.sender.matches(&member) || j.target.matches(&member))
                || !actor.permits_recipient(&j.sender.identity)
                || !actor.permits_recipient(&j.target.identity)
            {
                continue;
            }
            let grant = j.claim.as_ref().and_then(|v| v.grant.clone());
            results.push(ProviderDelivery {
                job_id: j.id.clone(),
                message_id: j.message.clone(),
                connector: j.connector.clone(),
                state: j.state.clone(),
                provider_id: j.external.clone(),
                sms_decision: grant
                    .as_ref()
                    .map(|_| "allowed".into())
                    .or_else(|| j.denied.clone().filter(|reason| reason != AUTHORITY_ENDED)),
                sms_grant_id: grant,
                refusal_code: if j.state == "unsupported" {
                    Some("unsupported-message-content".into())
                } else {
                    j.denied.clone().filter(|reason| reason == AUTHORITY_ENDED)
                },
            });
            if results.len() >= limit as usize {
                break;
            }
        }
    }
    Ok((results, state.routes.historical_rooms.contains(cid)))
}
impl Store {
    pub(crate) fn message_jobs(
        &self,
        c: &Connection,
        message_id: &str,
    ) -> Result<Option<Vec<(String, String, String)>>> {
        if let Some(body) = self.pending_message_body()? {
            let env: Envelope = serde_json::from_slice(&body).map_err(storage)?;
            if env.change.message.as_deref() == Some(message_id) {
                return Ok(Some(
                    env.change
                        .jobs
                        .iter()
                        .map(|j| (j.id.clone(), j.initial().into(), j.connector.clone()))
                        .collect(),
                ));
            }
        }
        let Some(i) = index(c) else { return Ok(None) };
        let state = i.0.read().map_err(storage)?;
        let Some((_, source)) = state.messages.get(message_id) else {
            return Ok(None);
        };
        let mut result = vec![];
        for intent in &source.jobs {
            let job = state
                .routes
                .jobs
                .get(&intent.id)
                .ok_or_else(Error::storage)?;
            result.push((job.id.clone(), job.state.clone(), job.connector.clone()));
        }
        Ok(Some(result))
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Incoming {
    pub(super) route: String,
    pub(super) mutation: String,
    pub(super) external: String,
    pub(super) digest: String,
    #[serde(default, skip_serializing_if = "absent")]
    pub(super) sms_contact: bool,
}
fn absent(value: &bool) -> bool {
    !value
}
pub(crate) fn receive(
    c: &Connection,
    store: &Store,
    route: &crate::Route,
    mutation: &str,
    external: &str,
    encoded: &str,
    body: &str,
) -> Result<String> {
    let actor = crate::identity::actor_from_connection(c, &route.credential_id)?;
    actor.require("send")?;
    let digest = hex::encode(Sha256::digest(encoded.as_bytes()));
    let index = index(c).ok_or_else(Error::storage)?;
    let saved = index
        .0
        .read()
        .map_err(storage)?
        .routes
        .inbound
        .get(&(route.id.clone(), mutation.into()))
        .cloned();
    if let Some((old, id)) = saved {
        audience::require_original(c, &actor, &route.conversation_id, ContentKind::Message, &id)?;
        return if old == digest {
            Ok(id)
        } else {
            Err(conflict())
        };
    }
    let incoming = Incoming {
        sms_contact: false,
        route: route.id.clone(),
        mutation: mutation.into(),
        external: external.into(),
        digest,
    };
    let request_id = format!(
        "incoming_{}",
        hex::encode(Sha256::digest(
            serde_json::to_vec(&(&route.id, mutation)).map_err(storage)?
        ))
    );
    let op = Operation::Send {
        request_id,
        conversation_id: route.conversation_id.clone(),
        message: MessageDraft::text(route.incoming_to.clone(), body),
    };
    match store.stage_send(c, &actor, op, None, None, None, Some(incoming))? {
        Outcome::Accepted { message_id, .. } => Ok(message_id),
        _ => Err(Error::storage()),
    }
}
pub(crate) fn owns_reference(c: &Connection, reference: &str) -> Result<bool> {
    let Some(i) = index(c) else { return Ok(false) };
    let s = i.0.read().map_err(storage)?;
    Ok(s.routes.references.contains(reference))
}

pub(crate) fn sms_job(
    c: &Connection,
    external: &str,
    routes: Option<&[String]>,
) -> Result<Option<Job>> {
    let Some(i) = index(c) else { return Ok(None) };
    let s = i.0.read().map_err(storage)?;
    let mut selected = None;
    if let Some(ids) = s.routes.sms.get(external) {
        for id in ids {
            let j = s.routes.jobs.get(id).ok_or_else(Error::storage)?;
            if routes.is_some_and(|routes| !routes.contains(&j.route)) {
                continue;
            }
            if selected.is_some() {
                return Err(conflict());
            }
            selected = Some(j.clone());
        }
    }
    if selected.is_none() && s.routes.historical_sms(external, routes) {
        return Err(Error::new(
            "reconciliation-required",
            "This SMS predates the active provider journal",
        ));
    }
    Ok(selected)
}
