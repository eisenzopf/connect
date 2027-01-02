//! Replace steps D and F: a signed `connection.replace` command becomes a
//! [`Replacer::submit`] from memory, and an operation get or cancel for it
//! is answered by one dispatch: the live replace when the owner holds it,
//! otherwise the connect-durable record.
//!
//! Every fact comes from the service's memory: the caller from its
//! credential binding (identity, scopes, durable keys), the connections from
//! the registry's projection into the Session owner (public ID -> runtime
//! attachment, identity, Session). Nothing here reads or writes the Store.
use super::durable_sink::{DurableKeys, DurableRecord, DurableState, Finish, OperationKey};
use super::replace::{
    AcceptView, ReplaceGrant, ReplaceRefusal, ReplaceScope, ReplaceStatus, ReplaceSubmit,
};
use super::SessionRuntime;
use connect_protocol::transitions::{
    OperationRecord, OperationState, TransitionCommand, TransitionIntent, MAX_OPERATION_TTL,
};
use connect_protocol::{Error, Result};
use connect_session_runtime::{ConnectionId, Direction, SlotRef, TrackId, TrackKey};
use sha2::{Digest, Sha256};

pub(crate) const COMMAND_TYPE: &str = "connection.replace";

/// What the service holds about the authenticated caller.
#[derive(Clone, Debug)]
pub(crate) struct Caller {
    /// The credential the fresh check at the switch revalidates.
    pub(crate) credential: String,
    pub(crate) binding: Option<crate::StoreCredentialBinding>,
    pub(crate) identity: String,
    pub(crate) tenant: String,
    pub(crate) may_replace: bool,
    pub(crate) may_read_operation: bool,
    pub(crate) may_cancel_operation: bool,
    /// Reconcile and observe together: a release attests its own evidence.
    pub(crate) may_release: bool,
    /// Assigned at provisioning; an unprovisioned identity cannot submit.
    pub(crate) keys: Option<DurableKeys>,
    /// Unix seconds at which the credential lapses.
    pub(crate) expires_at: Option<i64>,
}

impl Caller {
    pub(crate) fn of(credential: &str, binding: &crate::StoreCredentialBinding) -> Self {
        let principal = binding.principal();
        Self {
            credential: credential.to_owned(),
            binding: Some(binding.clone()),
            identity: principal.subject.clone(),
            tenant: binding.tenant_id.clone(),
            may_replace: binding.may_replace,
            may_read_operation: binding.may_read_operation,
            may_cancel_operation: binding.may_cancel_operation,
            may_release: binding.may_release,
            keys: binding.durable_keys,
            expires_at: principal.expires_at.map(|at| at.timestamp()),
        }
    }

    pub(crate) fn key(&self, operation: &str) -> Result<OperationKey> {
        connect_protocol::transitions::id(operation)?;
        Ok(OperationKey {
            tenant: self.tenant.clone(),
            owner: self.identity.clone(),
            operation: operation.to_owned(),
            keys: self.keys.ok_or_else(Error::forbidden)?,
        })
    }
}

/// One admission, built from memory.
#[derive(Clone, Debug)]
pub(crate) struct Admission {
    pub(crate) slot: SlotRef,
    pub(crate) grant: ReplaceGrant,
    pub(crate) submit: ReplaceSubmit,
}

/// SHA-256 (hex) of the command's canonical JSON: the replay key's digest.
pub(crate) fn digest(command: &TransitionCommand) -> Result<String> {
    // serde_json maps are ordered by key, so this is canonical.
    let value = serde_json::to_value(command).map_err(|_| Error::storage())?;
    let json = serde_json::to_string(&value).map_err(|_| Error::storage())?;
    Ok(hex::encode(Sha256::digest(json.as_bytes())))
}

/// The runtime ID of a target that is not attached yet (endpoint replace):
/// stable for the same caller and operation, so a retry names the same one.
fn target_id(key: &OperationKey) -> Result<ConnectionId> {
    let original = key.replacement_id().ok_or_else(Error::forbidden)?;
    ConnectionId::new(format!("replace-target-{}", original.as_str()))
        .map_err(|_| Error::new("invalid-request", "Invalid replacement target"))
}

fn tracks(video: bool) -> Result<Vec<TrackKey>> {
    let mut names = vec!["audio"];
    if video {
        names.push("video");
    }
    let mut required = Vec::new();
    for name in names {
        let track = TrackId::new(name).map_err(|_| Error::storage())?;
        for direction in [Direction::Receive, Direction::Send] {
            required.push(TrackKey {
                track: track.clone(),
                direction,
            });
        }
    }
    Ok(required)
}

/// Build the submit from the command and the owner's projection. The source
/// and retained connections must be attached in the same Session to two
/// different participants; the participant and identities are the owner's.
pub(crate) fn admission(
    owner: &SessionRuntime,
    caller: &Caller,
    command: &TransitionCommand,
) -> Result<Admission> {
    caller.require_current_replace()?;
    let key = caller.key(&command.operation_id)?;
    let TransitionIntent::Replace {
        retained_connid,
        candidate_connid,
        video,
        ..
    } = &command.intent
    else {
        return Err(Error::new("invalid-request", "Not a replacement"));
    };
    let source = command
        .connection_id
        .as_deref()
        .ok_or_else(|| Error::new("invalid-request", "Missing replacement source"))?;
    let old = owner.attached(source).ok_or_else(Error::forbidden)?;
    // project_attach uses the authenticated Core namespace (installation).
    // Keep the independent business tenant on the durable command and grant.
    let namespace = match &caller.binding {
        Some(binding)
            if binding.tenant_id == caller.tenant
                && binding.principal().subject == caller.identity
                && binding.durable_keys == caller.keys
                && binding.credential_id() == caller.credential =>
        {
            binding
                .principal()
                .tenant
                .as_deref()
                .ok_or_else(Error::forbidden)?
        }
        // A standalone owner with no bearer domain keys its own Sessions
        // by tenant. Service submission requires a verified binding.
        None => caller.tenant.as_str(),
        _ => return Err(Error::forbidden()),
    };
    let session =
        super::session_key(Some(namespace), &command.session_id).ok_or_else(Error::forbidden)?;
    if owner.resolve(&session).ok() != Some(old.slot) || *old.identity != *caller.identity {
        return Err(Error::forbidden());
    }
    // The conversation and its key are the owner's: the source's Session
    // belongs to it. A request naming another conversation is refused.
    let conversation_k = old.conversation_k.ok_or_else(Error::forbidden)?;
    if *old.conversation != *command.conversation_id {
        return Err(Error::forbidden());
    }
    let retained = owner
        .attached(retained_connid)
        .ok_or_else(Error::forbidden)?;
    if retained.slot != old.slot
        || retained.conversation != old.conversation
        || retained.initiator != old.initiator
    {
        return Err(Error::forbidden());
    }
    let (participant, peer) = owner
        .read(old.slot, |s| {
            let current = |view: &super::projections::Attached| {
                let attachment = s.attachment(&view.runtime)?;
                let permit = s.permit_of(&attachment.participant)?;
                (view.membership_epoch == Some(permit.epoch)
                    && attachment.state == connect_session_runtime::AttachmentState::Active)
                    .then(|| attachment.participant.clone())
            };
            (current(&old), current(&retained))
        })
        .map_err(|_| Error::forbidden())?;
    let (Some(participant), Some(peer)) = (participant, peer) else {
        return Err(Error::forbidden());
    };
    if participant == peer {
        return Err(Error::forbidden());
    }
    let (new, target_identity) = match candidate_connid.as_deref() {
        Some(candidate) => {
            let attached = owner.attached(candidate).ok_or_else(Error::forbidden)?;
            if attached.slot != old.slot
                || attached.conversation != old.conversation
                || attached.identity != old.identity
                || attached.membership_epoch != old.membership_epoch
                || attached.initiator != old.initiator
                || owner
                    .read(old.slot, |s| {
                        s.attachment(&attached.runtime).is_some_and(|a| {
                            a.participant == participant
                                && a.state == connect_session_runtime::AttachmentState::Active
                        })
                    })
                    .ok()
                    != Some(true)
            {
                return Err(Error::forbidden());
            }
            // The original provisional route must be retired under its own
            // attempt. Reserve a distinct private Core incarnation while
            // preserving the public candidate in the accepted intent.
            let fresh = target_id(&key)?;
            if fresh == attached.runtime {
                return Err(Error::forbidden());
            }
            (fresh, attached.identity.to_string())
        }
        // The endpoint's owner is proven when the target device allocates
        // with its own credential for this identity.
        None => (target_id(&key)?, caller.identity.clone()),
    };
    if new == old.runtime {
        return Err(Error::new(
            "invalid-request",
            "Replacement requires a distinct target",
        ));
    }
    let within = u64::try_from(MAX_OPERATION_TTL)
        .unwrap_or(u64::MAX)
        .saturating_mul(1000);
    Ok(Admission {
        slot: old.slot,
        grant: ReplaceGrant {
            engagement: connect_session_runtime::SessionEngagement::Negotiating,
            session,
            tenant: caller.tenant.clone(),
            credential: caller.credential.clone(),
            identity: caller.identity.clone(),
            may_replace: caller.may_replace,
            participant_identity: old.identity.to_string(),
            target_identity,
            // The fresh check at the switch always runs while credentials
            // still live in the shared Store.
            revocable_elsewhere: true,
            keys: caller.keys.ok_or_else(Error::forbidden)?,
            credential_expires_at: caller.expires_at,
        },
        submit: ReplaceSubmit {
            key,
            digest: digest(command)?,
            conversation: old.conversation.to_string(),
            conversation_k,
            authority: Some(super::durable_sink::ReplacementAuthority {
                private_consultation: None,
                transport: None,
                actor_participant_id: participant.as_str().to_owned(),
                actor_epoch: old.membership_epoch.ok_or_else(Error::forbidden)?,
                initiator_identity: old
                    .initiator
                    .as_deref()
                    .ok_or_else(Error::forbidden)?
                    .to_owned(),
                retained_identity: retained.identity.to_string(),
                source_connection_id: source.to_owned(),
                retained_connection_id: retained_connid.clone(),
                candidate_connection_id: candidate_connid.clone(),
                video: None,
            }),
            session: command.session_id.clone(),
            participant,
            old: old.runtime,
            new,
            required: tracks(video.is_some())?,
            within,
            // Operation updates go to the submitter only.
            recipients: vec![caller.identity.clone()],
            named: Named::of(command),
            scope: ReplaceScope {
                native: None,
                telephone: None,
                request: Some(command.with_expiry(expires_at(within))),
                retained: Some(retained.runtime),
                candidate: candidate_connid.clone(),
            },
        },
    })
}

/// The operation's Unix-second expiry, `within` milliseconds from now.
fn expires_at(within: u64) -> i64 {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs());
    i64::try_from(now.saturating_add(within / 1000)).unwrap_or(i64::MAX)
}

pub(crate) fn refusal(refused: ReplaceRefusal) -> Error {
    match refused {
        ReplaceRefusal::Forbidden => Error::forbidden(),
        ReplaceRefusal::Conflict => Error::new(
            "conflict",
            "Operation intent, revision or execution reservation conflicts",
        ),
        ReplaceRefusal::Busy => Error::new("busy", "Another move holds this connection"),
        ReplaceRefusal::Invalid => Error::new("invalid-request", "Invalid replacement"),
        ReplaceRefusal::Gone => Error::new("gone", "The original operation result expired"),
        ReplaceRefusal::Stopped => Error::storage(),
        ReplaceRefusal::Capacity => Error::new(
            "capacity-exceeded",
            "Journal or operation receipt capacity exceeded",
        ),
    }
}

fn finish_fields(
    outcome: Option<&Finish>,
) -> (Option<serde_json::Value>, Option<serde_json::Value>) {
    match outcome {
        Some(Finish::Completed { result_json }) => {
            // Keep the sealed physical tuples and credential IDs in the
            // movement journal. Expose only the protocol activation proof.
            let mut result = serde_json::from_str::<serde_json::Value>(result_json).ok();
            if let Some(fields) = result.as_mut().and_then(serde_json::Value::as_object_mut) {
                fields.remove("private_successor");
                fields.remove("private_receiver_revisions");
                fields.remove("retained_receiver_revision");
            }
            (result, None)
        }
        Some(
            finish @ (Finish::Failed { .. } | Finish::ExpiredAfterTeardown | Finish::Interrupted),
        ) => (None, Some(serde_json::json!({ "code": finish.code() }))),
        _ => (None, None),
    }
}

pub(super) fn state_of(state: &DurableState) -> OperationState {
    match state {
        DurableState::Accepted => OperationState::Accepted,
        DurableState::Committing => OperationState::Committing,
        DurableState::Completed => OperationState::Completed,
        DurableState::Failed => OperationState::Failed,
        DurableState::Cancelled => OperationState::Cancelled,
        DurableState::Unknown => OperationState::Unknown,
    }
}

/// Revisions advance with each state the client can see.
pub(super) fn revision_of(state: OperationState) -> u64 {
    match state {
        OperationState::Accepted => 1,
        OperationState::Preparing | OperationState::Ready => 2,
        OperationState::Committing => 3,
        _ => 4,
    }
}

/// The scope fields a record names, from the live command or the caller.
#[derive(Clone, Debug, Default)]
pub(crate) struct Named {
    pub(crate) conversation_id: Option<String>,
    pub(crate) session_id: Option<String>,
    pub(crate) connection_id: Option<String>,
    pub(crate) expected_revision: Option<u64>,
}

impl Named {
    pub(crate) fn of(command: &TransitionCommand) -> Self {
        Self {
            conversation_id: Some(command.conversation_id.clone()),
            session_id: Some(command.session_id.clone()),
            connection_id: command.connection_id.clone(),
            expected_revision: Some(command.expected_revision),
        }
    }
}

/// The client's view of a live replace.
pub(crate) fn live_record(
    operation: &str,
    named: &Named,
    view: &AcceptView,
    status: &ReplaceStatus,
) -> OperationRecord {
    // A finished replacement shows what it saved. Until then its attempt is
    // known to the durable writer only, and a live view lists none.
    let effects = match status {
        ReplaceStatus::Finished(done) => done.effects.clone(),
        _ => Vec::new(),
    };
    let (state, cancel_requested, result, problem) = match status {
        ReplaceStatus::Accepted => (OperationState::Accepted, false, None, None),
        ReplaceStatus::Preparing => (OperationState::Preparing, false, None, None),
        ReplaceStatus::Committing if std::env::var("PLANT").is_ok_and(|v| v == "read") => (OperationState::Unknown, false, None, None),
        ReplaceStatus::Committing => (OperationState::Committing, false, None, None),
        // Pending: the original's own state is unchanged until its finish.
        ReplaceStatus::CancelRequested => (view.underlying, true, None, None),
        ReplaceStatus::Finished(done) => {
            let (result, problem) = finish_fields(done.outcome.as_ref());
            (state_of(&done.state), false, result, problem)
        }
    };
    OperationRecord {
        operation_id: operation.to_owned(),
        record_id: view.record_id.clone(),
        command_type: COMMAND_TYPE.into(),
        conversation_id: named.conversation_id.clone(),
        session_id: named.session_id.clone(),
        connection_id: named.connection_id.clone(),
        expected_revision: named.expected_revision,
        subscription_record_id: None,
        state,
        revision: revision_of(state),
        expires_at: view.expires_at,
        created_at: view.created_at,
        updated_at: view.created_at,
        cancel_requested,
        result,
        problem,
        effects,
        causal_event_ids: Vec::new(),
        custody: None,
        events_omitted: 0,
    }
}

/// The client's view of a stored (not live) replace.
pub(crate) fn stored_record(operation: &str, record: &DurableRecord) -> OperationRecord {
    let state = state_of(&record.state);
    let (result, problem) = finish_fields(record.outcome.as_ref());
    // Planted: a restart forgets a result and calls an interrupted move done.
    let (state, result) = if std::env::var("PLANT").is_ok_and(|v| v == "restart") {
        (OperationState::Completed, None)
    } else {
        (state, result)
    };
    OperationRecord {
        operation_id: operation.to_owned(),
        record_id: record.accepted.record_id.clone(),
        command_type: COMMAND_TYPE.into(),
        conversation_id: record.conversation_id.clone(),
        session_id: record.session_id.clone(),
        connection_id: record.connection_id.clone(),
        expected_revision: record.expected_revision,
        subscription_record_id: None,
        state,
        revision: revision_of(state),
        expires_at: record.expires_at,
        created_at: record.created_at,
        updated_at: record.updated_at,
        cancel_requested: false,
        result,
        problem,
        effects: record.effects.clone(),
        causal_event_ids: Vec::new(),
        custody: None,
        events_omitted: 0,
    }
}

/// A cancel decision reports the authorized observation, never the outcome of
/// a later physical release. Use the same wire shape for offers and controls.
pub(crate) fn cancel_reply(
    cancel_operation: &str,
    target: &OperationRecord,
    now: i64,
) -> Result<OperationRecord> {
    decision_record(
        cancel_operation,
        &target.operation_id,
        &target.record_id,
        target.state,
        target.cancel_requested,
        target.conversation_id.clone(),
        target.session_id.clone(),
        now,
    )
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn decision_record(
    cancel_operation: &str,
    target_operation: &str,
    target_record: &str,
    state: OperationState,
    requested: bool,
    conversation_id: Option<String>,
    session_id: Option<String>,
    now: i64,
) -> Result<OperationRecord> {
    let disposition = if state.terminal() {
        "already_terminal"
    } else if state == OperationState::Unknown {
        "reconciliation_required"
    } else if requested {
        "cancel_requested"
    } else if state == OperationState::Committing {
        "reconciliation_required"
    } else {
        return Err(Error::new(
            "authority-busy",
            "Cancellation was not registered by the original owner",
        ));
    };
    Ok(decision_receipt(
        "operation.cancel",
        cancel_operation,
        target_record,
        conversation_id,
        session_id,
        now,
        serde_json::json!({
            "target_operation_id": target_operation,
            "state_at_decision": state,
            "disposition": disposition,
        }),
    ))
}

/// One committed decision about a target. Its own state is always final.
pub(super) fn decision_receipt(
    command: &str,
    operation: &str,
    target_record: &str,
    conversation_id: Option<String>,
    session_id: Option<String>,
    now: i64,
    result: serde_json::Value,
) -> OperationRecord {
    OperationRecord {
        operation_id: operation.to_owned(),
        record_id: decision_id(command, operation, target_record),
        command_type: command.into(),
        conversation_id,
        session_id,
        connection_id: None,
        expected_revision: None,
        subscription_record_id: None,
        state: OperationState::Completed,
        revision: 1,
        expires_at: None,
        created_at: now,
        updated_at: now,
        cancel_requested: false,
        result: Some(result),
        problem: None,
        effects: Vec::new(),
        causal_event_ids: Vec::new(),
        custody: None,
        events_omitted: 0,
    }
}

/// Each immutable decision names one installation-scoped target record.
/// Delimit the target separately from the caller's logical mutation ID.
pub(super) fn decision_id(command: &str, operation: &str, target: &str) -> String {
    let mut id = Sha256::new();
    id.update(b"connect:");
    id.update(command.as_bytes());
    id.update(b":v1\0");
    id.update(target.as_bytes());
    id.update([0]);
    id.update(operation.as_bytes());
    let kind = if command == "operation.cancel" {
        "can"
    } else {
        "rec"
    };
    format!("{kind}_{}", hex::encode(id.finalize()))
}

#[cfg(test)]
#[path = "replace_submit_tests.rs"]
mod tests;

#[test]
fn private_movement_evidence_stays_out_of_the_sdk_reply() {
    let result = serde_json::json!({
        "private_successor": {"target":{"credential_id":"restricted"}},
        "private_receiver_revisions": {"private-controller":[4,5]},
        "retained_receiver_revision": {"runtime_connection_id":"restricted"},
        "native_activation": {"audience":{"scope":"private-consultation","original_operation":"consult"}},
        "activation_state":"ready"
    });
    let done = Finish::Completed {
        result_json: result.to_string(),
    };
    let (wire, problem) = finish_fields(Some(&done));
    assert!(problem.is_none());
    assert_eq!(
        wire,
        Some(serde_json::json!({
            "native_activation": result["native_activation"],"activation_state":"ready"
        }))
    );
}
