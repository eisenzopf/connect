//! Original-ID status, bounded observation and command-checked saved references.
mod history;
use super::*;
use crate::canonical::{CommandScope, Payload};
use history::History;
use serde::{Deserialize, Serialize};
use std::marker::PhantomData;
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OperationScope {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub conversation_id: Option<ConversationId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<SessionId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub connection_id: Option<ConnectionId>,
}
impl OperationScope {
    pub(super) fn command(&self, operation_id: Option<&OperationId>) -> CommandScope {
        CommandScope {
            conversation_id: self.conversation_id.as_ref().map(|i| i.as_str().into()),
            session_id: self.session_id.as_ref().map(|i| i.as_str().into()),
            connection_id: self.connection_id.as_ref().map(|i| i.as_str().into()),
            operation_id: operation_id.map(|i| i.as_str().into()),
            expected_revision: None,
        }
    }
    fn valid(&self) -> bool {
        (self.session_id.is_none() || self.conversation_id.is_some())
            && (self.connection_id.is_none() || self.session_id.is_some())
    }
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OperationKey {
    pub operation_id: OperationId,
    pub command: String,
    pub scope: OperationScope,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SavedReference {
    schema: String,
    operation_id: OperationId,
    command: String,
    scope: OperationScope,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    continuation: Option<super::consultations::Continuation>,
}
pub struct OperationKind<T> {
    pub(super) command: &'static str,
    pub(super) decode: fn(Value, &Client, &OperationKey) -> Result<T>,
    pub(super) valid_scope: fn(&OperationScope) -> bool,
    output: PhantomData<fn(T) -> T>,
}
impl<T> Copy for OperationKind<T> {}
impl<T> Clone for OperationKind<T> {
    fn clone(&self) -> Self {
        *self
    }
}
impl<T> OperationKind<T> {
    pub fn command(&self) -> &str {
        self.command
    }
    pub(super) fn new(
        command: &'static str,
        decode: fn(Value, &Client, &OperationKey) -> Result<T>,
        valid_scope: fn(&OperationScope) -> bool,
    ) -> Self {
        Self {
            command,
            decode,
            valid_scope,
            output: PhantomData,
        }
    }
}
pub struct OperationKinds {
    /// Native reliable data: full Connection scope, distinct from Conversation messages.
    pub data_send: OperationKind<DataAcceptance>,
    /// Read-only recovery of a server-created receive reconciliation.
    pub stream_reconcile: OperationKind<StreamSelectionReceipt>,
    pub stream_subscribe: OperationKind<StreamSelectionReceipt>,
    pub stream_unsubscribe: OperationKind<StreamSelectionReceipt>,
    pub session_handoff: OperationKind<HandoffResult>,
    pub connection_replace: OperationKind<MoveResult>,
    pub session_consult: OperationKind<ConsultationResult>,
    pub session_consult_return: OperationKind<Session>,
    pub connection_update: OperationKind<ConnectionUpdateReceipt>,
    pub connection_end: OperationKind<Connection>,
    pub connection_offer: OperationKind<Connection>,
    pub conversation_create: OperationKind<Conversation>,
    pub conversation_close: OperationKind<Conversation>,
    pub message_read: OperationKind<ReceiptAcknowledgement>,
    pub message_send: OperationKind<MessageAcceptance>,
    pub operation_cancel: OperationKind<DecisionReceipt>,
    pub operation_reconcile: OperationKind<DecisionReceipt>,
    pub conversation_participant_add: OperationKind<Participant>,
    pub conversation_participant_update: OperationKind<Participant>,
    pub conversation_participant_remove: OperationKind<Participant>,
    pub session_invite: OperationKind<Session>,
    pub session_accept: OperationKind<Session>,
    pub session_update: OperationKind<Session>,
    /// Server-created work observed separately from the local codec policy.
    pub session_codec_reconcile: OperationKind<CodecReconciliationOutcome>,
    pub session_end: OperationKind<Session>,
    pub session_reject: OperationKind<SessionDecision>,
    pub session_cancel: OperationKind<SessionDecision>,
}
impl OperationKinds {
    pub(super) fn new() -> Self {
        Self {
            data_send: OperationKind::new("message.send", data::decode, connections::valid_scope),
            stream_reconcile: OperationKind::new(
                "stream.reconcile",
                selections::decode,
                connections::valid_scope,
            ),
            stream_subscribe: OperationKind::new(
                "stream.subscribe",
                selections::decode,
                connections::valid_scope,
            ),
            stream_unsubscribe: OperationKind::new(
                "stream.unsubscribe",
                selections::decode,
                connections::valid_scope,
            ),
            session_handoff: OperationKind::new(
                "session.handoff",
                movements::decode_handoff,
                connections::valid_scope,
            ),
            connection_replace: OperationKind::new(
                "connection.replace",
                movements::decode_move,
                connections::valid_scope,
            ),
            session_consult: OperationKind::new(
                "session.consult",
                consultations::decode_consult,
                connections::valid_scope,
            ),
            session_consult_return: OperationKind::new(
                "session.consult.return",
                consultations::decode_return,
                connections::valid_scope,
            ),
            connection_update: OperationKind::new(
                "connection.update",
                connection_updates::decode,
                connections::valid_scope,
            ),
            connection_end: OperationKind::new(
                "connection.end",
                connection_controls::decode_end,
                connections::valid_scope,
            ),
            connection_offer: OperationKind::new(
                "connection.offer",
                connections::decode,
                connections::valid_scope,
            ),
            conversation_participant_add: OperationKind::new(
                "conversation.participant.add",
                participants::decode,
                conversation_scope,
            ),
            conversation_participant_update: OperationKind::new(
                "conversation.participant.update",
                participants::decode,
                conversation_scope,
            ),
            conversation_participant_remove: OperationKind::new(
                "conversation.participant.remove",
                participants::decode,
                conversation_scope,
            ),
            session_invite: OperationKind::new("session.invite", sessions::decode, session_scope),
            session_accept: OperationKind::new("session.accept", sessions::decode, session_scope),
            session_update: OperationKind::new("session.update", sessions::decode, session_scope),
            session_codec_reconcile: OperationKind::new(
                codec_reconciliation::COMMAND,
                codec_reconciliation::decode,
                session_scope,
            ),
            session_end: OperationKind::new("session.end", sessions::decode, session_scope),
            session_reject: OperationKind::new(
                "session.reject",
                sessions::decode_decision,
                session_scope,
            ),
            session_cancel: OperationKind::new(
                "session.cancel",
                sessions::decode_decision,
                session_scope,
            ),
            operation_cancel: OperationKind::new(
                "operation.cancel",
                decisions::decode,
                decisions::valid_scope,
            ),
            operation_reconcile: OperationKind::new(
                "operation.reconcile",
                decisions::decode,
                decisions::valid_scope,
            ),
            conversation_create: OperationKind::new(
                "conversation.create",
                conversations::decode_conversation,
                |s| s == &OperationScope::default(),
            ),
            conversation_close: OperationKind::new(
                "conversation.close",
                conversations::decode_conversation,
                conversation_scope,
            ),
            message_read: OperationKind::new(
                "message.read",
                conversation_commands::decode_receipt,
                conversation_scope,
            ),
            message_send: OperationKind::new(
                "message.send",
                conversations::decode_message,
                conversation_scope,
            ),
        }
    }
}
fn conversation_scope(scope: &OperationScope) -> bool {
    scope.conversation_id.is_some() && scope.session_id.is_none() && scope.connection_id.is_none()
}
pub struct OperationReference<T> {
    pub(super) key: OperationKey,
    pub(super) kind: OperationKind<T>,
    pub(super) continuation: Option<super::consultations::Continuation>,
}
impl<T> Clone for OperationReference<T> {
    fn clone(&self) -> Self {
        Self {
            key: self.key.clone(),
            kind: self.kind,
            continuation: self.continuation.clone(),
        }
    }
}
impl<T> OperationReference<T> {
    pub(super) fn parse(value: Value, kind: OperationKind<T>) -> Result<Self> {
        if serde_json::to_vec(&value)
            .map_err(|_| Error::local(ErrorKind::Validation))?
            .len()
            > 4096
        {
            return Err(Error::local(ErrorKind::Validation));
        }
        let invalid = || Error::local(ErrorKind::Validation);
        let saved = SavedReference::deserialize(&value).map_err(|_| invalid())?;
        // Serde can also decode structs from sequences, unit variants from
        // maps, and omitted IDs from null. Only the portable JSON shape is
        // valid. The optional handoff candidate may be absent or explicit null.
        let mut portable = serde_json::to_value(&saved).map_err(|_| invalid())?;
        if value.pointer("/continuation/candidate").is_none() {
            if let Some(context) = portable
                .get_mut("continuation")
                .and_then(Value::as_object_mut)
            {
                context.remove("candidate");
            }
        }
        if value != portable {
            return Err(invalid());
        }
        if saved.schema != "connect-operation-reference/1"
            || saved.command != kind.command
            || !saved.scope.valid()
            || !(kind.valid_scope)(&saved.scope)
            || if kind.command == codec_reconciliation::COMMAND {
                !codec_reconciliation::valid(&saved.operation_id, saved.continuation.as_ref())
            } else {
                !consultations::valid_continuation(
                    kind.command,
                    &saved.scope,
                    saved.continuation.as_ref(),
                )
            }
        {
            return Err(Error::local(ErrorKind::Validation));
        }
        Ok(Self {
            key: OperationKey {
                operation_id: saved.operation_id,
                command: saved.command,
                scope: saved.scope,
            },
            kind,
            continuation: saved.continuation,
        })
    }
    pub fn key(&self) -> &OperationKey {
        &self.key
    }
    pub fn to_json(&self) -> Value {
        let mut value = serde_json::json!({"schema":"connect-operation-reference/1","operation_id":self.key.operation_id,"command":self.key.command,"scope":self.key.scope});
        if let Some(context) = &self.continuation {
            value["continuation"] =
                serde_json::to_value(context).expect("validated typed continuation");
        }
        value
    }
}
#[derive(Clone)]
pub struct OperationSnapshot {
    pub key: OperationKey,
    pub state: OperationState,
    pub revision: u64,
    /// Stable host-issued record identity, distinct from the logical operation ID.
    pub record_id: Option<OperationRecordId>,
    pub cancel_requested: Option<bool>,
    pub expires_at: Option<i64>,
    pub problem: Option<Value>,
    /// Present only for a telephone call that the server lost in a restart.
    pub custody: Option<CallCustody>,
}
impl std::fmt::Debug for OperationSnapshot {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OperationSnapshot")
            .field("key", &self.key)
            .field("state", &self.state)
            .field("revision", &self.revision)
            .finish_non_exhaustive()
    }
}
pub struct Completion<T> {
    pub snapshot: OperationSnapshot,
    pub value: T,
}
pub struct Operation<T> {
    client: Client,
    reference: OperationReference<T>,
    history: Arc<std::sync::Mutex<History>>,
}
impl<T> Clone for Operation<T> {
    fn clone(&self) -> Self {
        Self {
            client: self.client.clone(),
            reference: self.reference.clone(),
            history: self.history.clone(),
        }
    }
}
struct Observation {
    snapshot: OperationSnapshot,
    result: Option<Value>,
}
impl<T> Operation<T> {
    pub(super) fn client(&self) -> &Client {
        &self.client
    }
    pub(super) fn new(client: Client, reference: OperationReference<T>) -> Self {
        let record = match reference.continuation.as_ref() {
            Some(consultations::Continuation::Consultation { record_id, .. }) => record_id.clone(),
            _ => None,
        };
        Self::with_record(client, reference, record)
    }
    pub(super) fn with_record(
        client: Client,
        reference: OperationReference<T>,
        record: Option<OperationRecordId>,
    ) -> Self {
        Self {
            client,
            reference,
            history: Arc::new(std::sync::Mutex::new(History::Record(record))),
        }
    }
    pub(super) fn restore(client: Client, value: Value, kind: OperationKind<T>) -> Result<Self> {
        Ok(Self::new(client, OperationReference::parse(value, kind)?))
    }
    pub fn reference(&self) -> OperationReference<T> {
        let mut reference = self.reference.clone();
        if let Some(consultations::Continuation::Consultation { record_id, .. }) =
            &mut reference.continuation
        {
            if let Ok(observed) = self.history.lock() {
                if let History::Record(Some(record)) = &*observed {
                    *record_id = Some(record.clone());
                }
            }
        }
        reference
    }
    pub fn reference_json(&self) -> Value {
        self.reference().to_json()
    }
    async fn observe(&self, options: RequestOptions) -> Result<Observation> {
        let key = &self.reference.key;
        let result = async {
            let batch = self
                .client
                .request(
                    "operation.get",
                    serde_json::json!({"operation_id":key.operation_id}),
                    key.scope.command(None),
                    None,
                    options,
                )
                .await?;
            let mut update = None;
            let mut raw_payload = None;
            for frame in &batch.frames {
                match frame.payload() {
                    Payload::OperationUpdated(value)
                        if update.is_none()
                            && value.operation_id.as_str() == key.operation_id.as_str() =>
                    {
                        update = Some((value, frame));
                        raw_payload = Some(&frame.original()["payload"]);
                    }
                    Payload::Ack(_) => {}
                    _ => return Err(Error::request(ErrorKind::Protocol, None, false)),
                }
            }
            let (update, frame) =
                update.ok_or_else(|| Error::request(ErrorKind::Protocol, None, false))?;
            if update.revision > 9_007_199_254_740_991 {
                return Err(Error::request(ErrorKind::Protocol, None, false));
            }
            let state = serde_json::from_value(
                serde_json::to_value(update.state)
                    .map_err(|_| Error::request(ErrorKind::Protocol, None, false))?,
            )
            .map_err(|_| Error::request(ErrorKind::Protocol, None, false))?;
            // A saved reference is a lookup key. An unidentified unknown is
            // a possible wakeup, never a scoped status for this operation.
            let expected = match key.command.as_str() {
                "session.invite" => Some("session.invite"),
                "conversation.close" => Some("close"),
                "message.read" => Some("message_receipt"),
                _ => None,
            };
            if expected.is_some()
                && (update.record_id.is_none()
                    || update.command_type.as_deref() != expected
                    || frame.scope(rvoip_uctp::v2::Scope::Conversation)
                        != key
                            .scope
                            .conversation_id
                            .as_ref()
                            .map(ConversationId::as_str)
                    || frame.scope(rvoip_uctp::v2::Scope::Session)
                        != key.scope.session_id.as_ref().map(SessionId::as_str)
                    || frame.scope(rvoip_uctp::v2::Scope::Connection).is_some())
            {
                return Err(Error::request(ErrorKind::Protocol, Some(key), false));
            }
            if administration::is_command(&key.command)
                && state != OperationState::Unknown
                && raw_payload
                    .and_then(|p| p.get("command_type"))
                    .and_then(Value::as_str)
                    != Some(key.command.as_str())
            {
                return Err(Error::request(ErrorKind::Protocol, Some(key), false));
            }
            if key.command == codec_reconciliation::COMMAND {
                codec_reconciliation::verify(
                    key,
                    self.reference.continuation.as_ref(),
                    frame.original(),
                )?;
            }
            let mut retired = Vec::new();
            if consultations::is_command(&key.command) {
                consultations::validate_observation(
                    raw_payload
                        .ok_or_else(|| Error::request(ErrorKind::Protocol, Some(key), false))?,
                    key,
                    None,
                )?;
                if state == OperationState::Completed {
                    retired = consultations::validate_completion(
                        update
                            .result
                            .as_ref()
                            .ok_or_else(|| Error::request(ErrorKind::Protocol, Some(key), false))?,
                        key,
                        self.reference.continuation.as_ref(),
                    )?;
                }
            }
            let record_id =
                self.remember_status(&batch, update.record_id.as_ref().map(|id| id.as_str()))?;
            if !retired.is_empty() {
                self.client.shared.retire_transition(key, &retired)?;
            }
            if selections::is_command(&key.command) {
                self.client.shared.observe_selector(key, frame)?;
            }
            if key.command == "stream.reconcile" {
                self.client.shared.observe_reconciliation(
                    key,
                    raw_payload
                        .ok_or_else(|| Error::request(ErrorKind::Protocol, Some(key), false))?,
                )?;
            }
            if key.command == "connection.update" {
                match state {
                    OperationState::Completed => {
                        let observed = connection_updates::parse(
                            update.result.as_ref().ok_or_else(|| {
                                Error::request(ErrorKind::Protocol, Some(key), false)
                            })?,
                            key,
                        )?;
                        self.client
                            .shared
                            .record_connection_update(key, &observed)?;
                    }
                    OperationState::Failed | OperationState::Cancelled => {
                        self.client.shared.fail_connection_update(key)?
                    }
                    _ => (),
                }
            }
            Ok(Observation {
                snapshot: OperationSnapshot {
                    key: key.clone(),
                    state,
                    revision: update.revision,
                    record_id,
                    cancel_requested: None,
                    custody: update.custody.map(|custody| match custody {
                        crate::canonical::payloads::OperationUpdatedCustody::Held => {
                            CallCustody::Held
                        }
                        crate::canonical::payloads::OperationUpdatedCustody::Released => {
                            CallCustody::Released
                        }
                    }),
                    expires_at: None,
                    problem: update.problem.clone(),
                },
                result: update.result.clone(),
            })
        }
        .await;
        result.map_err(|mut error: Error| {
            error.operation = Some(key.clone());
            if error.certainty == Certainty::NotSubmitted {
                error.certainty = Certainty::ReadOnly;
            }
            error
        })
    }
    pub async fn status(&self, options: RequestOptions) -> Result<OperationSnapshot> {
        Ok(self.observe(options).await?.snapshot)
    }
    pub async fn wait(&self, options: RequestOptions) -> Result<Completion<T>> {
        let observed = self.wait_observation(options, false).await?;
        let value = match observed.result {
            Some(value) => value,
            None => {
                let mut error = self.wait_error(ErrorKind::Protocol);
                error.observation = Some(observed.snapshot);
                return Err(error);
            }
        };
        let value = (self.reference.kind.decode)(value, &self.client, &self.reference.key)
            .map_err(|mut error| {
                error.operation = Some(self.reference.key.clone());
                if error.certainty == Certainty::NotSubmitted {
                    error.certainty = Certainty::ReadOnly;
                }
                if error.observation.is_none() {
                    error.observation = Some(observed.snapshot.clone());
                }
                error
            })?;
        Ok(Completion {
            snapshot: observed.snapshot,
            value,
        })
    }
    pub async fn wait_until_ready(&self, options: RequestOptions) -> Result<OperationSnapshot> {
        Ok(self.wait_observation(options, true).await?.snapshot)
    }
    async fn wait_observation(&self, options: RequestOptions, ready: bool) -> Result<Observation> {
        options
            .validate()
            .map_err(|error| self.wait_error(error.kind))?;
        let start = tokio::time::Instant::now();
        let authority = (self.client.shared.authority_expires - chrono::Utc::now())
            .to_std()
            .unwrap_or_default();
        let deadline = start + options.timeout.min(authority);
        let cutoff = if authority <= options.timeout {
            ErrorKind::Authentication
        } else {
            ErrorKind::Deadline
        };
        let mut hints = self
            .client
            .shared
            .operations
            .wait(self.reference.key.operation_id.as_str(), ready)
            .map_err(|kind| self.end_error(kind))?;
        loop {
            if options.signal.is_cancelled() {
                return Err(self.wait_error(ErrorKind::Cancelled));
            }
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return Err(self.wait_error(cutoff));
            }
            hints.begin_read().map_err(|kind| self.end_error(kind))?;
            let observed = tokio::select! { biased;
                _ = options.signal.cancelled() => return Err(self.wait_error(ErrorKind::Cancelled)),
                _ = tokio::time::sleep_until(deadline) => return Err(self.wait_error(cutoff)),
                result = self.observe(RequestOptions {
                    timeout: remaining,
                    signal: options.signal.clone(),
                }) => result,
            };
            let refusal = match observed {
                // A temporary refusal does not authorize a retry. Preserve it
                // until a genuine notice or the original cutoff, without
                // resubmitting the mutation or extending the wait.
                Err(error)
                    if error.kind == ErrorKind::Application
                        && error.certainty == Certainty::ReadOnly
                        && error.operation.as_ref() == Some(&self.reference.key)
                        && error.observation.is_none()
                        && error
                            .problem
                            .as_ref()
                            .is_some_and(|problem| problem.code == 503) =>
                {
                    error.problem
                }
                Err(error) => return Err(error),
                Ok(observed) => match observed.snapshot.state {
                    OperationState::Completed => return Ok(observed),
                    OperationState::Ready | OperationState::Committing if ready => {
                        return Ok(observed)
                    }
                    OperationState::Cancelled | OperationState::Failed => {
                        let mut error = self.wait_error(
                            if observed.snapshot.state == OperationState::Cancelled {
                                ErrorKind::Cancelled
                            } else {
                                ErrorKind::Application
                            },
                        );
                        error.certainty = Certainty::Recorded;
                        error.observation = Some(observed.snapshot);
                        return Err(error);
                    }
                    _ => None, // Unknown/interrupted remain observations, never a new command.
                },
            };
            tokio::select! { biased;
                _ = options.signal.cancelled() => return Err(self.wait_error(ErrorKind::Cancelled)),
                _ = tokio::time::sleep_until(deadline) => {
                    let mut error = self.wait_error(cutoff);
                    if cutoff == ErrorKind::Deadline {
                        error.problem = refusal;
                    }
                    return Err(error);
                }
                changed = hints.changed() => changed.map_err(|kind| self.wait_error(kind))?,
            }
        }
    }
    /// A read after the peer ended. Authority loss refuses it.
    fn end_error(&self, kind: ErrorKind) -> Error {
        let mut error = Error::ended(kind, None, false);
        error.operation = Some(self.reference.key.clone());
        error
    }
    fn wait_error(&self, kind: ErrorKind) -> Error {
        let mut error = Error::request(kind, None, false);
        error.operation = Some(self.reference.key.clone());
        error
    }
}

impl<T> std::fmt::Debug for Operation<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Operation")
            .field("key", &self.reference.key)
            .finish_non_exhaustive()
    }
}

fn session_scope(scope: &OperationScope) -> bool {
    scope.conversation_id.is_some() && scope.session_id.is_some() && scope.connection_id.is_none()
}

#[cfg(test)]
mod continuation_contract {
    use super::*;
    use serde_json::json;

    fn check<T>(value: &Value, kind: OperationKind<T>) {
        let reference = OperationReference::parse(value.clone(), kind).unwrap();
        assert_eq!(reference.to_json(), *value);
        let restarted = OperationReference::parse(reference.to_json(), kind).unwrap();
        assert_eq!(restarted.to_json(), *value);

        let mut missing = value.clone();
        missing.as_object_mut().unwrap().remove("continuation");
        assert!(OperationReference::parse(missing, kind).is_err());
        for (pointer, bad) in [
            ("/scope/connection_id", Value::Null),
            ("/continuation/retained_connection_id", json!("controller")),
            ("/continuation/kind", json!("unknown")),
            ("/command", json!("connection.end")),
        ] {
            let mut invalid = value.clone();
            *invalid.pointer_mut(pointer).unwrap() = bad;
            assert!(OperationReference::parse(invalid, kind).is_err());
        }
        let mut null = value.clone();
        null["continuation"]["record_id"] = Value::Null;
        assert!(OperationReference::parse(null, kind).is_err());
    }

    #[test]
    fn portable_continuations_have_exact_commands_and_scopes_before_io() {
        let cases: Vec<Value> = serde_json::from_str(include_str!(
            "../../../../sdk/tests/saved_continuations.json"
        ))
        .unwrap();
        let kinds = OperationKinds::new();
        assert_eq!(cases.len(), 4);
        check(&cases[0], kinds.session_consult);
        check(&cases[1], kinds.session_consult_return);
        check(&cases[2], kinds.session_handoff);
        check(&cases[3], kinds.connection_replace);
        let rejected = json!({
            "schema": "connect-operation-reference/1",
            "operation_id": "original",
            "command": "session.reject",
            "scope": {"conversation_id":"room","session_id":"session"},
        });
        assert!(OperationReference::parse(rejected.clone(), kinds.session_reject).is_ok());
        assert!(OperationReference::parse(rejected, kinds.session_cancel).is_err());
        let mut plain = json!({
            "schema": "connect-operation-reference/1",
            "operation_id": "original",
            "command": "conversation.create",
            "scope": {},
        });
        assert!(OperationReference::parse(plain.clone(), kinds.conversation_create).is_ok());
        plain["continuation"] = Value::Null;
        assert!(OperationReference::parse(plain, kinds.conversation_create).is_err());
    }

    #[test]
    fn all_24_mutation_descriptors_enforce_command_and_continuation_provenance_before_io() {
        use std::collections::BTreeMap;
        type Restore = Box<dyn Fn(Value) -> Result<Value>>;
        fn restore<T: 'static>(kind: OperationKind<T>) -> Restore {
            Box::new(move |value| OperationReference::parse(value, kind).map(|r| r.to_json()))
        }
        let kinds = OperationKinds::new();
        macro_rules! descriptors {
            ($($name:ident),+ $(,)?) => {
                BTreeMap::from([$((stringify!($name).replace('_', "."), restore(kinds.$name))),+])
            };
        }
        let descriptors = descriptors!(
            conversation_create,
            conversation_close,
            conversation_participant_add,
            conversation_participant_update,
            conversation_participant_remove,
            message_send,
            message_read,
            session_invite,
            session_accept,
            session_reject,
            session_cancel,
            session_update,
            session_end,
            session_consult,
            session_consult_return,
            session_handoff,
            connection_offer,
            connection_update,
            connection_replace,
            connection_end,
            stream_subscribe,
            stream_unsubscribe,
            operation_cancel,
            operation_reconcile,
        );
        let contract: Value =
            serde_json::from_str(include_str!("../../../../contracts/sdk-gate-6-api.json"))
                .unwrap();
        let cases: Value =
            serde_json::from_str(include_str!("../../../../sdk/tests/reference_cases.json"))
                .unwrap();
        let saved: Vec<Value> = serde_json::from_str(include_str!(
            "../../../../sdk/tests/saved_continuations.json"
        ))
        .unwrap();
        let methods: Vec<_> = contract["methods"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|m| m["logical_operation_id_required"] == true)
            .map(|m| m["canonical_type"].as_str().unwrap())
            .collect();
        let contexts = contract["saved_reference"]["continuation"]["commands"]
            .as_object()
            .unwrap();
        assert_eq!(methods.len(), 24);
        assert_eq!(descriptors.len(), methods.len());
        assert_eq!(cases["allowed"].as_object().unwrap().len(), methods.len());
        assert_eq!(saved.len(), contexts.len());
        for command in methods {
            let parse = &descriptors[command];
            let allowed = cases["allowed"][command].as_array().unwrap();
            let original = saved.iter().find(|v| v["command"] == command).cloned().unwrap_or_else(|| json!({
                "schema":contract["saved_reference"]["schema"], "command":command,
                "operation_id":"original", "scope":cases["scopes"][allowed[0].as_str().unwrap()],
            }));
            let reject = |value: Value| {
                assert_eq!(
                    parse(value.clone()).unwrap_err().kind,
                    ErrorKind::Validation,
                    "{command} {value}"
                );
            };
            for field in contract["saved_reference"]["fields"].as_array().unwrap() {
                let key = field.as_str().unwrap();
                let mut missing = original.clone();
                missing.as_object_mut().unwrap().remove(key);
                reject(missing);
                let mut wrong = original.clone();
                wrong[key] = json!(false);
                reject(wrong);
            }
            for field in contract["saved_reference"]["scope_fields"]
                .as_array()
                .unwrap()
            {
                let mut wrong = original.clone();
                wrong["scope"][field.as_str().unwrap()] = json!(false);
                reject(wrong);
            }
            for (name, scope) in cases["scopes"].as_object().unwrap() {
                let mut value = original.clone();
                value["scope"] = scope.clone();
                if !allowed.contains(&json!(name)) {
                    reject(value);
                    continue;
                }
                let portable = parse(value.clone()).unwrap();
                assert_eq!(portable, value);
                assert_eq!(parse(portable).unwrap(), value);
            }
            for (other, descriptor) in &descriptors {
                if other != command {
                    assert_eq!(
                        descriptor(original.clone()).unwrap_err().kind,
                        ErrorKind::Validation
                    );
                }
            }
            let mut invalid = original.clone();
            invalid["operation_id"] = json!("x".repeat(129));
            reject(invalid);
            let mut invalid = original.clone();
            invalid["scope"]["extra"] = json!("extra");
            reject(invalid);
            let mut invalid = original.clone();
            invalid["extra"] = json!(true);
            reject(invalid);
            reject(json!([
                original["schema"],
                original["operation_id"],
                command,
                original["scope"]
            ]));
            let Some(context) = contexts.get(command) else {
                for value in [Value::Null, saved[0]["continuation"].clone()] {
                    let mut invalid = original.clone();
                    invalid["continuation"] = value;
                    reject(invalid);
                }
                continue;
            };
            for field in ["required", "optional"] {
                for key in context[field].as_array().unwrap() {
                    let mut reduced = original.clone();
                    reduced["continuation"]
                        .as_object_mut()
                        .unwrap()
                        .remove(key.as_str().unwrap());
                    if field == "required" {
                        reject(reduced);
                    } else {
                        parse(reduced).unwrap();
                    }
                }
            }
            for fields in cases["reject_continuation_fields"][command]
                .as_array()
                .unwrap()
            {
                let mut invalid = original.clone();
                invalid["continuation"]
                    .as_object_mut()
                    .unwrap()
                    .extend(fields.as_object().unwrap().clone());
                reject(invalid);
            }
        }
    }
}
