//! A Task invocation and its Session mutation have one commit point. The
//! command owner receives the narrowed admission and returns only after its
//! receipt has installed both projections. No SQLite handle crosses that call.
use super::*;
use crate::{
    tasks::{
        authority, clock::Clock, effects::dispatch, grants, lifecycle, storage, TaskInvocation,
    },
    AuthorityMode, AuthorityScope, AuthorityWait, RuntimeSessionAdmission,
};
use connect_protocol::{
    session_control::{Action, Request, SessionView},
    tasks::{TaskCommand, TaskOutcome, TaskRequest, TaskToolResult},
    Session,
};

pub(super) fn is_session(op: &Operation) -> bool {
    matches!(
        op,
        Operation::SessionInvite { .. }
            | Operation::SessionAccept { .. }
            | Operation::SessionReject { .. }
            | Operation::SessionCancel { .. }
            | Operation::SessionEnd { .. }
    )
}

#[derive(Deserialize)]
pub(super) struct Parent {
    task_intent: String,
    request: Request,
}

impl Parent {
    pub(super) fn matches(&self, saved: &StoredEffect) -> bool {
        self.task_intent == saved.intent
            && Some(&self.request.operation_id) == saved.wire_request_id.as_ref()
            && matches!(saved.effect.outcome.as_deref(), Some(Outcome::Session(s))
                if s.id == self.request.session_id && s.conversation_id == self.request.conversation_id)
    }
}

/// Only Store task admission can construct this one-use Session command.
/// The owner fills the revision for replies from the live roster.
pub struct RuntimeTaskSession {
    request: Request,
    admission: Arc<RuntimeSessionAdmission>,
    endpoints: (String, String),
    pending: PendingEffect,
    refusal: Arc<std::sync::OnceLock<PendingEffect>>,
}

impl RuntimeTaskSession {
    pub fn request(&self) -> &Request {
        &self.request
    }

    pub fn admission(&self) -> &Arc<RuntimeSessionAdmission> {
        &self.admission
    }

    pub fn intent(&self) -> &str {
        &self.pending.decision.intent
    }

    /// Couple the exact proposed Session projection to its private task
    /// receipt, after all roster checks and before either fact is written.
    pub fn stage(&mut self, writer: &Durable, parent: &Fact, view: &SessionView) -> Result<Fact> {
        let d = &mut self.pending.decision;
        let wire: Parent = serde_json::from_slice(&parent.body).map_err(err)?;
        let mut expected = self.request.clone();
        expected.expected_revision = wire.request.expected_revision;
        if !self.admission.current()
            || wire.request != expected
            || wire.task_intent != d.intent
            || view.id != expected.session_id
            || view.conversation_id != expected.conversation_id
            || parent.revision != i64::try_from(view.topology_revision).ok()
            || parent.tenant_k != d.tenant
            || parent.actor_k != d.actor
            || parent.conversation_k != Some(d.conversation)
            || parent.subject_kind != 7
            || parent.session_k != Some(parent.subject_k)
            || parent.subject_k != session_address(d.tenant, d.conversation, &view.id)
            || d.paired.is_some()
        {
            return Err(Error::forbidden());
        }
        let original = d.original.as_mut().ok_or_else(Error::storage)?;
        original.effect.outcome = Some(Box::new(Outcome::Session(Session {
            id: view.id.clone(),
            conversation_id: view.conversation_id.clone(),
            initiator_id: self.endpoints.0.clone(),
            participant_id: self.endpoints.1.clone(),
            state: view.state.clone(),
            media: view.media.clone(),
            created_at: view.created_at,
            updated_at: view.updated_at,
            ended_reason: view.ended_reason.clone(),
        })));
        self.pending.index.0.read().map_err(err)?.check(d)?;
        self.pending.fact(writer, Some(parent))
    }

    /// Finalize a staged End after physical release. Authority was checked at
    /// the private issue commit. The caller must still be current to read it.
    pub fn settle_end(&mut self, writer: &Durable, parent: &Fact) -> Result<Fact> {
        if !matches!(parent.phase, Phase::Settlement { terminal: true, .. })
            || !matches!(self.request.action, Action::End { .. })
            || self.pending.decision.paired.is_none()
        {
            return Err(Error::storage());
        }
        self.pending.fact(writer, Some(parent))
    }

    /// Rebind a frozen private receipt only to the witnessed Settlement of
    /// its exact original End. No live task, credential or roster is needed.
    pub fn recover_end(writer: &Durable, parent: &Fact, draft: &str) -> Result<Fact> {
        let mut envelope: Envelope = serde_json::from_str(draft).map_err(err)?;
        let d = &mut envelope.decision;
        d.validate()?;
        let saved = d.original.as_ref().ok_or_else(Error::storage)?;
        let mut body: serde_json::Value = serde_json::from_slice(&parent.body).map_err(err)?;
        let witness = body
            .as_object_mut()
            .and_then(|v| v.remove("end_witness"))
            .ok_or_else(Error::storage)?;
        let _: [u8; 32] = serde_json::from_value(witness).map_err(err)?;
        let original = serde_jcs::to_vec(&body).map_err(err)?;
        let wire: Parent = serde_json::from_slice(&original).map_err(err)?;
        if envelope.witness != d.sign(writer)?
            || !matches!(parent.phase, Phase::Settlement { original_seq, attempt_seq, terminal: true }
                if original_seq > 0 && original_seq.checked_add(1) == Some(attempt_seq))
            || !matches!(saved.operation, Operation::SessionEnd { .. })
            || !matches!(wire.request.action, Action::End { .. })
            || !wire.matches(saved)
            || parent.tenant_k != d.tenant
            || parent.actor_k != d.actor
            || parent.conversation_k != Some(d.conversation)
            || parent.subject_kind != 7
            || parent.session_k != Some(parent.subject_k)
            || d.paired
                != Some((
                    parent.subject_k,
                    parent.occurred_ms,
                    Sha256::digest(original).into(),
                ))
        {
            return Err(Error::storage());
        }
        d.paired = Some((
            parent.subject_k,
            parent.occurred_ms,
            Sha256::digest(&parent.body).into(),
        ));
        envelope.witness = d.sign(writer)?;
        envelope
            .decision
            .fact(serde_json::to_vec(&envelope).map_err(err)?)
    }

    /// The Session owner declined the admitted request before staging any
    /// side effect. Only a definitive business rejection may take this path.
    pub fn refused(self) -> Result<()> {
        if self.pending.decision.paired.is_some() || !self.admission.current() {
            return Err(Error::forbidden());
        }
        self.refusal.set(self.pending).map_err(err)
    }

    /// Called by the commit observer, including after lost-ack recovery.
    pub fn publish(self, seq: i64) -> Result<()> {
        if seq <= 0 || self.pending.decision.paired.is_none() {
            return Err(Error::storage());
        }
        self.pending.commit(|| Ok(seq)).map(|_| ())
    }
}

fn result(saved: StoredEffect) -> Result<TaskOutcome> {
    rows::verify(&saved)?;
    if saved.effect.state != EffectState::Succeeded {
        return Err(saved.effect.error.unwrap_or_else(Error::storage));
    }
    let outcome = saved.effect.outcome.ok_or_else(Error::storage)?;
    if !matches!(&*outcome, Outcome::Session(_)) {
        return Err(Error::storage());
    }
    Ok(TaskOutcome::Tool(TaskToolResult::Completed {
        task_id: saved.effect.task_id,
        outcome,
    }))
}

pub(in crate::tasks) fn execute(
    store: &Store,
    request: &TaskRequest,
    clock: Clock,
    credential: Option<&str>,
    invocation: Option<&TaskInvocation>,
) -> Option<Result<TaskOutcome>> {
    let TaskCommand::Invoke { operation, .. } = &request.command else {
        return None;
    };
    is_session(operation).then(|| run(store, request, clock, credential, invocation))
}

fn run(
    store: &Store,
    input: &TaskRequest,
    clock: Clock,
    credential: Option<&str>,
    invocation: Option<&TaskInvocation>,
) -> Result<TaskOutcome> {
    let TaskCommand::Invoke {
        request_id,
        task_id,
        step_id,
        operation,
        reply_to,
        wait_for_reply,
    } = &input.command
    else {
        return Err(Error::forbidden());
    };
    let cid = operation.conversation_id().ok_or_else(Error::forbidden)?;
    // Serialise concurrent steps of this task, without serialising unrelated
    // tasks. Cancellation and grant withdrawal take the Conversation writer.
    let wait = AuthorityWait::new(crate::authority_fences::DEFAULT_WAIT);
    let (directory, fences) = store.hold_session_with_scopes(
        cid,
        &wait,
        &[AuthorityScope::record(task_id, AuthorityMode::Write)?],
    )?;
    let owner = store.require_runtime_owner()?;
    let binding = owner
        .session_writer
        .get()
        .ok_or_else(|| Error::new("authority-busy", "Session journal is unavailable"))?;
    let index = binding.effects.clone();
    let db = store.try_connection_with_wait(&wait)?;
    let at = clock.read();
    let (actor, task, issuer) = match (credential, invocation) {
        (Some(id), None) => {
            input.validate(at)?;
            let actor = crate::identity::actor_from_connection_at(&db, id, at)?;
            actor.require(input.command.required_scope())?;
            let task = authority::task(&db, &actor, task_id)?;
            authority::continuation(&db, &task, at, true)?;
            authority::operation(&db, &actor, &task.record, operation)?;
            (actor, task.record, task.credential_id)
        }
        (None, Some(invocation)) => {
            let (actor, task) = grants::admission::authorize(&db, invocation, input, at)?;
            let issuer = storage::load(&db, &task.id)?.credential_id;
            (actor, task, issuer)
        }
        _ => return Err(Error::forbidden()),
    };
    dispatch::authorize_reply(&db, &actor, &task, reply_to.as_deref())?;
    if *wait_for_reply || !crate::tasks::journal::managed(&db, task_id)? {
        return Err(Error::forbidden());
    }
    let prior = index.matching(task_id, step_id, request_id)?;
    if let Some(saved) = &prior {
        if saved.intent != storage::digest(input)? {
            return Err(Error::new(
                "request-conflict",
                "Task effect already has different inputs",
            ));
        }
    }
    let wire = rows::namespaced(operation, &rows::wire_request_id(input)?)?;
    let mut request = crate::sessions::commands::translate(&wire, &actor.identity_id)?;
    request.normalize()?;
    let mut metadata = crate::peer_credentials::credential_metadata(&db, &actor.credential_id)?;
    if metadata.actor.identity_id != actor.identity_id {
        return Err(Error::forbidden());
    }
    let issuer = (issuer != actor.credential_id)
        .then(|| crate::peer_credentials::credential_metadata(&db, &issuer))
        .transpose()?;
    let witness = crate::peer_authority::credential_witness::session_task(
        &owner,
        &metadata,
        issuer.as_ref(),
    )?;
    metadata.actor.expires_at = actor.expires_at.min(task.expires_at);
    metadata.actor.scope.recipients = task.scope.recipients.clone();
    directory.command(&metadata, &request)?;
    if let Some(saved) = prior {
        if !witness.current() || !directory.current() || crate::now() >= metadata.actor.expires_at {
            return Err(Error::forbidden());
        }
        return result(saved);
    }
    if task.state.is_terminal() {
        return Err(Error::forbidden());
    }
    let mut saved = rows::prepare(
        &db,
        &actor,
        input,
        invocation.map(TaskInvocation::grant_id),
        at,
        store,
    )?;
    let endpoints = if let Action::Invite { participants, .. } = &request.action {
        let [target] = participants.as_slice() else {
            return Err(Error::forbidden());
        };
        let other = directory.resolve(target)?.member.identity_id.clone();
        if !task.scope.recipients.contains(&other) {
            return Err(Error::forbidden());
        }
        (actor.identity_id.clone(), other)
    } else {
        let session = owner.memberships.routed_session(&request.session_id)?;
        if session.conversation_id != cid
            || (session.initiator_id != actor.identity_id
                && session.participant_id != actor.identity_id)
        {
            return Err(Error::forbidden());
        }
        (session.initiator_id, session.participant_id)
    };
    // A model may exercise only the reviewed verb. Do not import an
    // operator's administration or Session management privileges.
    metadata.actor.scope.operations = vec![request.action.required_scope().into()];
    let admission = Arc::new(RuntimeSessionAdmission::bind(
        directory,
        &metadata,
        witness,
        fences,
        None,
        Some(&request),
        None,
    )?);
    let principal = admission.resolve(&actor.identity_id)?.principal_k;
    let mut lifecycle = Vec::new();
    if task.state == TaskState::Ready {
        lifecycle.push(lifecycle::advance(task, TaskState::Running, None, at)?);
    }
    let anchor = index.anchor()?;
    let id = saved.effect.id.clone();
    saved.effect.state.transition(EffectState::Dispatched)?;
    saved.effect.state = EffectState::Dispatched;
    saved.effect.state.transition(EffectState::Succeeded)?;
    let events = [
        EffectState::Prepared,
        EffectState::Dispatched,
        EffectState::Succeeded,
    ]
    .into_iter()
    .map(|state| Step {
        id: uuid::Uuid::new_v4().to_string(),
        state,
        error: None,
    })
    .collect();
    let decision = Decision {
        tenant: admission.tenant_k,
        actor: principal,
        conversation: admission.conversation_k,
        identity: actor.identity_id,
        task: task_id.clone(),
        effect: id.clone(),
        intent: saved.intent.clone(),
        revision: 1,
        at,
        anchor,
        events,
        lifecycle,
        original: Some(saved),
        jobs: Vec::new(),
        paired: None,
    };
    let pending = PendingEffect {
        index: index.clone(),
        work: binding.work.clone(),
        decision,
        deadline: admission.expires_at,
    };
    drop(db);
    wait.check()?;
    let refusal = Arc::new(std::sync::OnceLock::new());
    let reply = store.run_task_session(RuntimeTaskSession {
        request,
        admission: admission.clone(),
        endpoints,
        pending,
        refusal: refusal.clone(),
    });
    if let Err(error) = reply {
        // A timeout, a denied admission or an uncertain commit never supplies
        // this handback. A rejected operation owns only a private task fact.
        let Some(rejected) = Arc::try_unwrap(refusal).ok().and_then(|v| v.into_inner()) else {
            return Err(error);
        };
        if !matches!(error.code.as_str(), "conflict" | "invalid-request") {
            return Err(error);
        }
        commit_refusal(store, input, &admission, rejected, &error)?;
    }
    if !admission.current() {
        return Err(Error::forbidden());
    }
    result(index.load(&id, Some(task_id))?)
}

fn commit_refusal(
    store: &Store,
    input: &TaskRequest,
    admission: &RuntimeSessionAdmission,
    mut pending: PendingEffect,
    error: &Error,
) -> Result<()> {
    let decision = &mut pending.decision;
    let original = decision.original.as_mut().ok_or_else(Error::storage)?;
    if original.effect.outcome.is_some() || decision.paired.is_some() {
        return Err(Error::storage());
    }
    original.effect.state.transition(EffectState::Failed)?;
    original.effect.error = Some(error.clone());
    let [_, dispatched, failed] = decision.events.as_mut_slice() else {
        return Err(Error::storage());
    };
    dispatched.error = Some(error.clone());
    failed.state = EffectState::Failed;
    failed.error = Some(error.clone());
    let mut connection = store.connection()?;
    let tx = connection
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .map_err(err)?;
    if !admission.current() {
        return Err(Error::forbidden());
    }
    let mut slot = store.uploads.effect.lock().map_err(err)?;
    if slot.is_some() {
        return Err(Error::storage());
    }
    *slot = Some(pending);
    drop(slot);
    crate::tasks::commit(crate::artifacts::Transaction::new(store, tx), input)
}
