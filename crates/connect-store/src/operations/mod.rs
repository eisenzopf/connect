//! Shared operation engine. The outer transaction belongs to either the ordinary
//! control request or its task ledger; no nested handler commits underneath it.
/// What an operation's writer charges to the durable budget.
pub(crate) use crate::authority_writer_boundary::occupancy as budget;
pub(crate) use budget::{update_operation, Prior};
pub(crate) mod application;
mod mutations;
pub(crate) mod namespace;
mod reads;
pub(crate) mod receipts;
pub(crate) mod refusals;
pub(crate) mod resources;
use crate::{Actor, Store};
use connect_protocol::{Error, Operation, Outcome, Result};
use rusqlite::{params, Connection};
use sha2::{Digest, Sha256};

pub(crate) struct OperationCommit {
    /// Authorized business rejection is retained; infrastructure errors are outer errors.
    pub outcome: Result<Outcome>,
    /// Existing fault injection points apply only to newly committed receipts.
    #[cfg_attr(not(feature = "test-support"), allow(dead_code))]
    pub new_receipt: bool,
}
pub(crate) fn execute(
    c: &Connection,
    actor: &Actor,
    operation: &Operation,
    runtime: &crate::DiscoveryRuntime,
    store: &Store,
    authority: Option<&crate::AuthorityGuardSet>,
) -> Result<OperationCommit> {
    execute_context(c, actor, operation, runtime, store, None, authority, None)
}
pub(crate) fn execute_prepared(
    c: &Connection,
    actor: &Actor,
    operation: &Operation,
    runtime: &crate::DiscoveryRuntime,
    store: &Store,
    authority: Option<&crate::AuthorityGuardSet>,
    create_id: Option<&str>,
) -> Result<OperationCommit> {
    execute_context(
        c, actor, operation, runtime, store, None, authority, create_id,
    )
}
pub(crate) fn execute_in_task(
    c: &Connection,
    actor: &Actor,
    operation: &Operation,
    runtime: &crate::DiscoveryRuntime,
    store: &Store,
    task_id: &str,
    grant_id: Option<&str>,
    authority: Option<&crate::AuthorityGuardSet>,
) -> Result<OperationCommit> {
    let context = crate::artifact_links::TaskLinkContext {
        task_id: task_id.into(),
        grant_id: grant_id.map(str::to_owned),
    };
    execute_context(
        c,
        actor,
        operation,
        runtime,
        store,
        Some(&context),
        authority,
        None,
    )
}
fn execute_context(
    c: &Connection,
    actor: &Actor,
    operation: &Operation,
    runtime: &crate::DiscoveryRuntime,
    store: &Store,
    context: Option<&crate::artifact_links::TaskLinkContext>,
    authority: Option<&crate::AuthorityGuardSet>,
    create_id: Option<&str>,
) -> Result<OperationCommit> {
    let mut normalized = operation.clone();
    match &mut normalized {
        Operation::ConnectionPrepare { request } => request.normalize()?,
        Operation::SessionControl { request } => request.normalize()?,
        Operation::SessionDecision { request } => request.validate()?,
        Operation::Create { request, .. } => {
            crate::conversation_control::normalize_create(c, actor, request)?
        }
        Operation::Close { options, .. } => options.validate()?,
        Operation::Membership { request } => request.normalize()?,
        Operation::Send { message, .. } => message.normalize()?,
        Operation::ArtifactBegin { to, .. } => to.normalize()?,
        _ => (),
    }

    let operation = &normalized;
    actor.require(operation.required_scope())?;
    let (held_targets, completion) =
        if crate::authority_admission::operation_writes_authority(operation) {
            let admission =
                crate::authority_admission::operation_admission(c, actor, operation, store)?;
            if !authority.is_some_and(|held| store.authority_covers(held, &admission.scopes)) {
                return Err(Error::forbidden());
            }
            (admission.targets, admission.completion)
        } else {
            (None, None)
        };
    if let Operation::Create {
        request_id,
        request,
    } = operation
    {
        let chosen = create_id.ok_or_else(Error::forbidden)?;
        let (resolved, scopes) =
            crate::conversation_control::create_plan(c, actor, request_id, request, chosen, store)?;
        if chosen != resolved || !authority.is_some_and(|g| store.authority_covers(g, &scopes)) {
            return Err(Error::forbidden());
        }
    }
    crate::artifact_links::check_operation(c, actor, operation, context, store)?;
    if let Some(outcome) = reads::read(c, actor, operation, runtime, store, context)? {
        if context.is_none()
            && matches!(
                operation,
                Operation::Resolve { .. }
                    | Operation::History { .. }
                    | Operation::Inbox { .. }
                    | Operation::ContactState { .. }
            )
        {
            current_reader(c, actor, operation.required_scope())?;
        } else {
            current_actor(c, actor)?;
        }
        crate::artifact_links::check_operation(c, actor, operation, context, store)?;
        return Ok(OperationCommit {
            outcome: Ok(outcome),
            new_receipt: false,
        });
    }
    // Sends replay their frozen audience before resolving a new `all` target.
    // Other commands still validate live resources (including pairing state)
    // before any retained receipt can be returned.
    let live_resources = if matches!(
        operation,
        Operation::Send { .. }
            | Operation::ArtifactBegin { .. }
            | Operation::ArtifactAppend { .. }
            | Operation::ArtifactLinkAppend { .. }
            | Operation::ArtifactFinish { .. }
            | Operation::ArtifactDelete { .. }
    ) {
        None
    } else if matches!(
        operation,
        Operation::ContactPairingStart { .. }
            | Operation::ContactPairingComplete { .. }
            | Operation::ContactPairingRevoke { .. }
    ) {
        // Use only the decision taken inside this held writer. Receipt
        // replay below still reauthorizes the original inputs independently.
        Some(held_targets.ok_or_else(Error::forbidden)?)
    } else {
        let resources = resources::authorize(c, actor, operation, store)?;
        if resources.iter().any(|id| !actor.permits_recipient(id)) {
            return Err(Error::forbidden());
        }
        Some(resources)
    };
    let id = operation
        .request_id()
        .ok_or_else(|| invalid("Logical request ID is required"))?;
    receipts::valid_id(id)?;
    let mut canonical = crate::artifact_links::canonical_intent(
        serde_json::to_value(operation).map_err(|_| invalid("Invalid operation"))?,
    );
    canonical
        .as_object_mut()
        .ok_or_else(Error::storage)?
        .remove("request_id");
    if matches!(
        operation,
        Operation::Membership { .. } | Operation::SessionDecision { .. }
    ) {
        canonical
            .get_mut("request")
            .and_then(serde_json::Value::as_object_mut)
            .ok_or_else(Error::storage)?
            .remove("operation_id");
    }
    let digest = hex::encode(Sha256::digest(
        crate::provisioning::canonical_json(&canonical)?.into_bytes(),
    ));
    if matches!(
        operation,
        Operation::ArtifactBegin { .. }
            | Operation::ArtifactAppend { .. }
            | Operation::ArtifactLinkAppend { .. }
            | Operation::ArtifactFinish { .. }
            | Operation::ArtifactDelete { .. }
    ) {
        current_actor(c, actor)?;
        return crate::artifacts::mutate(c, actor, operation, store, context, &digest);
    }
    let saved = receipts::receipt(c, &actor.identity_id, id)?;
    if let Some(saved) = saved {
        receipts::check_receipt_authority(c, actor, &saved, context)?;
        if let (
            Operation::Send { .. },
            Ok(Outcome::Accepted {
                message_id,
                conversation_id,
                ..
            }),
        ) = (operation, &saved.result)
        {
            crate::audience::require_original(
                c,
                actor,
                conversation_id,
                connect_protocol::membership::ContentKind::Message,
                message_id,
            )?;
        }
        if let (Operation::ArtifactBegin { .. }, Ok(Outcome::Artifact(artifact))) =
            (operation, &saved.result)
        {
            crate::audience::require_original(
                c,
                actor,
                &artifact.conversation_id,
                connect_protocol::membership::ContentKind::Artifact,
                &artifact.id,
            )?;
        }
        current_actor(c, actor)?;
        if saved.digest != digest {
            return Err(Error::new(
                "conflict",
                "Logical request ID already has different inputs",
            ));
        }
        if let (Operation::ContactPairingStart { .. }, Ok(Outcome::ContactPairing(p))) =
            (operation, &saved.result)
        {
            return Ok(OperationCommit {
                outcome: crate::contacts::retry_start(c, actor, p),
                new_receipt: false,
            });
        }
        return Ok(OperationCommit {
            outcome: receipts::view_result(c, actor, &saved)?,
            new_receipt: false,
        });
    }
    crate::authority_facts::require_session_writer(c)?;
    // A committed replay is still readable under current authority. A new
    // decision must not change topology during physical Session teardown.
    let session = match operation {
        Operation::SessionControl { request }
            if matches!(
                request.action,
                connect_protocol::session_control::Action::End { .. }
            ) =>
        {
            store.require_standalone_end()?;
            None
        }
        Operation::SessionEnd { .. } => {
            store.require_standalone_end()?;
            None
        }
        Operation::SessionControl { request } => Some(&request.session_id),
        Operation::SessionDecision { request } => Some(&request.session_id),
        Operation::ConnectionPrepare { request } => Some(&request.intent.session_id),
        Operation::SessionAccept { session_id, .. }
        | Operation::SessionReject { session_id, .. }
        | Operation::SessionCancel { session_id, .. } => Some(session_id),
        _ => None,
    };
    if let Some(sid) = session {
        store.require_open_session_turn(sid)?;
    }
    crate::transitions::reject_reserved_id(c, actor, id)?;
    let resources = match live_resources {
        Some(resources) => resources,
        None => resources::authorize(c, actor, operation, store)?,
    };
    if resources.iter().any(|id| !actor.permits_recipient(id)) {
        return Err(Error::forbidden());
    }
    if !crate::tasks::budget::receipts(c, store.limits.operation_receipts, 1)? {
        return Err(Error::new(
            "capacity-exceeded",
            "Durable request receipt capacity exceeded; no acceptance recorded",
        ));
    }
    if matches!(
        operation,
        Operation::ContactPairingStart { .. }
            | Operation::ContactPairingComplete { .. }
            | Operation::ContactPairingRevoke { .. }
    ) {
        if context.is_some() {
            return Err(Error::forbidden());
        }
        current_actor(c, actor)?;
        return crate::participant_routes::bindings::stage_pairing(
            c, store, actor, operation, &digest, completion,
        );
    }
    if matches!(operation, Operation::AvailabilitySet { .. }) && application::installed(c).is_some()
    {
        current_actor(c, actor)?;
        return crate::participant_routes::bindings::stage_availability(
            c, store, actor, operation, resources, &digest, context,
        );
    }
    if let Operation::ConnectionPrepare { request } = operation {
        if context.is_none() && application::installed(c).is_some() {
            current_actor(c, actor)?;
            return crate::connection_control::preparation::stage(
                store, c, actor, request, resources, &digest,
            );
        }
    }
    if matches!(
        operation,
        Operation::SipDial { .. } | Operation::SipEnd { .. } | Operation::SipRelease { .. }
    ) {
        current_actor(c, actor)?;
        return crate::sip_legs::stage(c, store, actor, operation, resources, &digest, context);
    }
    if matches!(
        operation,
        Operation::CallStart { .. } | Operation::CallEnd { .. } | Operation::CallRelease { .. }
    ) {
        current_actor(c, actor)?;
        return crate::voice::journal::stage(
            c, store, actor, operation, resources, &digest, context,
        );
    }
    // A rejected operation must not commit partial SQL writes. The enclosing
    // transaction retains its canonical rejection, except on storage failure.
    let membership_origin = if let Operation::Membership { request } = operation {
        Some(crate::membership::control::origin(c, actor, request)?)
    } else {
        None
    };
    if let (Operation::Create { .. }, Some(grants)) =
        (operation, crate::membership::journal::index(c))
    {
        current_actor(c, actor)?;
        return crate::membership::journal::open(
            c,
            store,
            grants,
            actor,
            operation,
            create_id.ok_or_else(Error::storage)?,
            &digest,
            context,
        );
    }
    if let (Operation::Membership { request }, Some(origin), Some(grants)) = (
        operation,
        membership_origin.as_ref(),
        crate::membership::journal::index(c),
    ) {
        current_actor(c, actor)?;
        return crate::membership::journal::stage(
            c, store, grants, actor, request, origin, resources, &digest, context,
        );
    }
    if matches!(operation, Operation::Send { .. })
        && context.is_some()
        && crate::messages::journal::index(c).is_some()
    {
        current_actor(c, actor)?;
        let outcome = store.stage_send(c, actor, operation.clone(), context, None, None, None);
        if let Err(e) = &outcome {
            if matches!(
                e.code.as_str(),
                "storage-unavailable" | "authority-unavailable" | "authority-busy"
            ) {
                return Err(e.clone());
            }
        }
        return Ok(OperationCommit {
            new_receipt: outcome.is_ok(),
            outcome,
        });
    }
    let notices = store.authority_writer_boundary.operation_mark()?;
    c.execute_batch("SAVEPOINT connect_operation")
        .map_err(|_| Error::storage())?;
    // Task invocation IDs remain in their task namespace. Do not label one as
    // a core operation that can be queried through operation.get/request_status.
    let journal_context = context.is_none();
    if journal_context {
        c.execute(
            "INSERT INTO journal_context VALUES(1,?1,?2)",
            params![actor.identity_id, id],
        )
        .map_err(|_| Error::storage())?;
    }
    let mut result = mutations::apply(c, actor, operation, &resources, store, create_id);
    if context.is_none() {
        if let Ok(Outcome::Accepted {
            receipt,
            request_id,
            conversation_id,
            ..
        }) = &mut result
        {
            *receipt = Some(connect_protocol::transitions::MutationReceipt::committed(
                request_id.clone(),
                conversation_id.clone(),
            ));
        }
    }
    if context.is_none() {
        if let Ok(Outcome::Conversation(value)) = &mut result {
            value.receipt = Some(connect_protocol::transitions::MutationReceipt::committed(
                id.into(),
                value.id.clone(),
            ));
        }
    }
    if context.is_none() {
        if let Ok(Outcome::Membership(value)) = &mut result {
            value.set_receipt(Some(
                connect_protocol::transitions::MutationReceipt::committed(
                    id.into(),
                    operation
                        .conversation_id()
                        .ok_or_else(Error::storage)?
                        .into(),
                ),
            ));
        }
    }
    if result.is_err() {
        c.execute_batch("ROLLBACK TO connect_operation")
            .map_err(|_| Error::storage())?;
        store
            .authority_writer_boundary
            .restore_operations(notices)?;
    }
    if journal_context {
        c.execute("DELETE FROM journal_context WHERE singleton=1", [])
            .map_err(|_| Error::storage())?;
    }
    c.execute_batch("RELEASE connect_operation")
        .map_err(|_| Error::storage())?;
    if result
        .as_ref()
        .is_err_and(|e| e.code == "storage-unavailable")
    {
        return Err(Error::storage());
    }
    current_actor(c, actor)?;
    if matches!(operation, Operation::ArtifactLinkAppend { .. }) {
        crate::artifact_links::check_operation(c, actor, operation, context, store)?;
    }
    receipts::save(
        c,
        actor,
        operation,
        &digest,
        &resources,
        &result,
        context,
        membership_origin.as_ref(),
    )?;
    Ok(OperationCommit {
        outcome: result,
        new_receipt: true,
    })
}
fn invalid(message: &str) -> Error {
    Error::new("invalid-request", message)
}

fn current_actor(c: &Connection, actor: &Actor) -> Result<()> {
    crate::identity::actor_from_connection(c, &actor.credential_id)?;
    // Delegated actors also carry the current task/grant expiry ceiling.
    if actor.expires_at <= crate::now() {
        return Err(Error::forbidden());
    }
    Ok(())
}

/// The canonical ledger and existing control writer cannot execute two business
/// intents under one stable principal/ID. Application task IDs remain task-scoped.
pub(crate) fn reject_control_id(c: &Connection, actor: &Actor, id: &str) -> Result<()> {
    if let Some(saved) = receipts::receipt(c, &actor.identity_id, id)? {
        receipts::check_receipt_authority(c, actor, &saved, None)?;
        return Err(Error::new(
            "conflict",
            "Logical operation ID is already used by a control mutation",
        ));
    }
    Ok(())
}

/// A direct page can outlive the grant used to select the rows. Revalidate
/// the same issuer and recipient filter once before disclosing any result.
pub(crate) fn current_reader(c: &Connection, actor: &Actor, operation: &str) -> Result<()> {
    let current = crate::identity::actor_from_connection(c, &actor.credential_id)?;
    if current.identity_id != actor.identity_id
        || current.scope.recipients != actor.scope.recipients
        || actor.expires_at <= crate::now()
    {
        return Err(Error::forbidden());
    }
    current.require(operation)
}
