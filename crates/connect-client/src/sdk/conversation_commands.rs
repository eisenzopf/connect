//! Conversation-only commands. A history page is an observation, never a read report.
use super::*;
use crate::canonical::{Payload, ReplyBatch};
use connect_protocol::Outcome;
use rvoip_uctp::v2::{auth_dispatch::MAX_HANDLER_REPLIES, payloads, Scope};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::BTreeSet;

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConversationCloseOptions {
    pub expected_revision: Option<ConversationRevision>,
    pub reason_code: Option<u16>,
    pub reason: Option<String>,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "String")]
pub struct HistoryCursor(String);
impl HistoryCursor {
    pub fn as_str(&self) -> &str {
        &self.0
    }
}
impl TryFrom<String> for HistoryCursor {
    type Error = Error;
    fn try_from(value: String) -> Result<Self> {
        if value.is_empty()
            || value.len() > 2048
            || !value
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"._~-".contains(&b))
        {
            return Err(invalid());
        }
        Ok(Self(value))
    }
}
impl std::str::FromStr for HistoryCursor {
    type Err = Error;
    fn from_str(value: &str) -> Result<Self> {
        Self::try_from(value.to_owned())
    }
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MessageHistoryQuery {
    pub since: Option<String>,
    pub until: Option<String>,
    pub since_msg_id: Option<MessageId>,
    pub cursor: Option<HistoryCursor>,
    pub limit: Option<u32>,
    #[serde(default)]
    pub include_attachments: bool,
}
pub struct HistoryMessage {
    pub message_id: MessageId,
    pub sender: ParticipantId,
    pub recipients: NonEmpty<ParticipantId>,
    pub payload: Value,
}
pub struct CanonicalHistoryPage {
    pub messages: Vec<HistoryMessage>,
    pub next_cursor: Option<HistoryCursor>,
}
#[derive(Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ReceiptAcknowledgement {
    pub conversation_id: ConversationId,
    pub message_id: MessageId,
    pub participant_id: ParticipantId,
    pub membership_epoch: u64,
    pub recorded: Option<DeliveryState>,
}

fn invalid() -> Error {
    Error::local(ErrorKind::Validation)
}
fn instant(value: &str) -> Result<chrono::DateTime<chrono::FixedOffset>> {
    chrono::DateTime::parse_from_rfc3339(value).map_err(|_| invalid())
}
fn verify_scope(
    batch: &ReplyBatch,
    cid: &ConversationId,
    key: Option<&OperationKey>,
) -> Result<()> {
    if batch.frames.iter().any(|f| {
        f.scope(Scope::Conversation) != Some(cid.as_str())
            || f.scope(Scope::Session).is_some()
            || f.scope(Scope::Connection).is_some()
            || f.scope(Scope::Operation) != key.map(|k| k.operation_id.as_str())
    }) {
        return Err(Error::request(ErrorKind::Protocol, key, key.is_some()));
    }
    Ok(())
}
impl MessageHistoryQuery {
    fn payload(&self) -> Result<Value> {
        let since = self.since.as_deref().map(instant).transpose()?;
        let until = self.until.as_deref().map(instant).transpose()?;
        if since.zip(until).is_some_and(|(a, b)| a > b)
            || self
                .limit
                .is_some_and(|n| n == 0 || n as usize >= MAX_HANDLER_REPLIES)
        {
            return Err(invalid());
        }
        let mut value = json!({"since": self.since, "until":self.until, "since_msg_id":self.since_msg_id, "cursor":self.cursor, "limit": self.limit,"include_attachments":self.include_attachments});
        value
            .as_object_mut()
            .ok_or_else(invalid)?
            .retain(|_, v| !v.is_null());
        Ok(value)
    }
    fn page(&self, batch: ReplyBatch, cid: &ConversationId) -> Result<CanonicalHistoryPage> {
        let bad = || Error::request(ErrorKind::Protocol, None, false);
        verify_scope(&batch, cid, None)?;
        let ack = batch.ack().map_err(|_| bad())?;
        let next_cursor = ack
            .next_cursor
            .clone()
            .map(HistoryCursor::try_from)
            .transpose()
            .map_err(|_| bad())?;
        if batch.frames.len() > self.limit.unwrap_or(100) as usize + 1
            || next_cursor.is_some() && next_cursor == self.cursor
        {
            return Err(bad());
        }
        let mut messages = Vec::new();
        let mut ids = BTreeSet::new();
        for frame in &batch.frames[..batch.frames.len() - 1] {
            let Payload::MessageSend(message) = frame.payload() else {
                return Err(bad());
            };
            let payloads::MessageAudience::Participants(recipients) = &message.to else {
                return Err(bad());
            };
            let sender = message
                .r#from
                .as_ref()
                .ok_or_else(bad)?
                .as_str()
                .parse()
                .map_err(|_| bad())?;
            if !ids.insert(message.msg_id.as_str())
                || recipients
                    .iter()
                    .map(|id| id.as_str())
                    .collect::<BTreeSet<_>>()
                    .len()
                    != recipients.len()
            {
                return Err(bad());
            }
            let mut recipients = recipients
                .iter()
                .map(|v| v.as_str().parse().map_err(|_| bad()));
            messages.push(HistoryMessage {
                message_id: message.msg_id.as_str().parse().map_err(|_| bad())?,
                sender,
                recipients: NonEmpty {
                    first: recipients.next().ok_or_else(bad)??,
                    rest: recipients.collect::<Result<_>>()?,
                },
                payload: frame.original()["payload"].clone(),
            });
        }
        Ok(CanonicalHistoryPage {
            messages,
            next_cursor,
        })
    }
}

impl Conversation {
    fn conversation_scope(&self) -> OperationScope {
        OperationScope {
            conversation_id: Some(self.id().clone()),
            ..Default::default()
        }
    }
    pub async fn close(
        &self,
        input: ConversationCloseOptions,
        options: MutationOptions,
    ) -> Result<Operation<Conversation>> {
        let close = connect_protocol::conversations::CloseOptions {
            expected_revision: input.expected_revision.map(Into::into),
            reason_code: input.reason_code.map(Into::into),
            reason: input.reason,
        };
        close.validate().map_err(|_| invalid())?;
        let kind = self.client().operation_kinds().conversation_close;
        let key = OperationKey {
            operation_id: options.operation_id,
            command: kind.command.into(),
            scope: self.conversation_scope(),
        };
        let mut scope = key.scope.command(Some(&key.operation_id));
        scope.expected_revision = close.expected_revision;
        let body = conversations::extend(
            json!({"reason":close.reason, "reason_code":close.reason_code}),
            options.extensions,
        )?;
        let batch = self
            .client()
            .request(kind.command, body, scope, Some(&key), options.request)
            .await?;
        verify_scope(&batch, self.id(), Some(&key))?;
        let bad = || Error::request(ErrorKind::Protocol, Some(&key), true);
        let [fact, _] = &batch.frames[..] else {
            return Err(bad());
        };
        let Payload::ConversationClosed(observed) = fact.payload() else {
            return Err(bad());
        };
        let details = batch
            .ack()
            .map_err(|_| bad())?
            .details
            .as_ref()
            .ok_or_else(bad)?;
        let room = &details["conversation"];
        if details["reply_complete"] != true
            || close
                .reason_code
                .is_some_and(|code| code != observed.reason_code)
            || close
                .reason
                .as_ref()
                .is_some_and(|reason| reason != &observed.reason)
            || observed.closed_at.timestamp_subsec_nanos() != 0
            || room["reason_code"] != observed.reason_code
            || room["reason"] != observed.reason
            || room["closed_at"] != observed.closed_at.timestamp()
        {
            return Err(bad());
        }
        conversations::decode_conversation(
            json!({"kind":"conversation","data":room}),
            self.client(),
            &key,
        )?;
        Ok(Operation::acknowledged(
            self.client().clone(),
            OperationReference {
                key,
                kind,
                continuation: None,
            },
            Acknowledged::Closed {
                code: observed.reason_code,
                reason: observed.reason.clone(),
                at: observed.closed_at.timestamp(),
            },
        ))
    }
    pub async fn history(
        &self,
        query: MessageHistoryQuery,
        options: RequestOptions,
    ) -> Result<CanonicalHistoryPage> {
        let batch = self
            .client()
            .request(
                "message.history",
                query.payload()?,
                self.conversation_scope().command(None),
                None,
                options,
            )
            .await?;
        query.page(batch, self.id())
    }
    pub async fn report_read(
        &self,
        message_id: MessageId,
        read_at: String,
        options: MutationOptions,
    ) -> Result<Operation<ReceiptAcknowledgement>> {
        instant(&read_at)?;
        if options
            .extensions
            .as_ref()
            .is_some_and(|v| v.contains_key("by_participant"))
        {
            return Err(invalid());
        }
        let kind = self.client().operation_kinds().message_read;
        let key = OperationKey {
            operation_id: options.operation_id,
            command: kind.command.into(),
            scope: self.conversation_scope(),
        };
        let body = conversations::extend(
            json!({"msg_id":message_id,"read_at":read_at}),
            options.extensions,
        )?;
        let batch = self
            .client()
            .request(
                kind.command,
                body,
                key.scope.command(Some(&key.operation_id)),
                Some(&key),
                options.request,
            )
            .await?;
        verify_scope(&batch, self.id(), Some(&key))?;
        let receipt = check_report(&batch, &key, &message_id)?;
        Ok(Operation::acknowledged(
            self.client().clone(),
            OperationReference {
                key,
                kind,
                continuation: None,
            },
            Acknowledged::Read(receipt),
        ))
    }
}

fn check_report(
    batch: &ReplyBatch,
    key: &OperationKey,
    message: &MessageId,
) -> Result<ReceiptAcknowledgement> {
    let bad = || Error::request(ErrorKind::Protocol, Some(key), true);
    let [fact, _] = &batch.frames[..] else {
        return Err(bad());
    };
    let Payload::OperationUpdated(record) = fact.payload() else {
        return Err(bad());
    };
    if record.operation_id.as_str() != key.operation_id.as_str()
        || !matches!(record.state, payloads::OperationState::Completed)
        || record.problem.is_some()
        || record.revision > 9_007_199_254_740_991
        || record
            .command_type
            .as_deref()
            .is_some_and(|name| name != "message_receipt")
    {
        return Err(bad());
    }
    let result = record.result.as_ref().ok_or_else(bad)?;
    let receipt = receipt(result, key)?;
    let details = batch
        .ack()
        .map_err(|_| bad())?
        .details
        .as_ref()
        .ok_or_else(bad)?;
    if receipt.message_id != *message
        || [
            "message_id",
            "participant_id",
            "membership_epoch",
            "recorded",
        ]
        .iter()
        .any(|name| details.get(*name) != result["data"].get(*name))
    {
        return Err(bad());
    }
    Ok(receipt)
}
fn receipt(value: &Value, key: &OperationKey) -> Result<ReceiptAcknowledgement> {
    let bad = || Error::request(ErrorKind::Protocol, Some(key), true);
    if value["data"].get("recorded").is_none() {
        return Err(bad());
    }
    let Outcome::ReceiptAcknowledged(result) =
        serde_json::from_value(value.clone()).map_err(|_| bad())?
    else {
        return Err(bad());
    };
    let receipt = ReceiptAcknowledgement {
        conversation_id: result.conversation_id.parse().map_err(|_| bad())?,
        message_id: result.message_id.parse().map_err(|_| bad())?,
        participant_id: result.participant_id.parse().map_err(|_| bad())?,
        membership_epoch: result.membership_epoch,
        recorded: result.recorded,
    };
    receipt.matches(key).then_some(receipt).ok_or_else(bad)
}
impl ReceiptAcknowledgement {
    fn matches(&self, key: &OperationKey) -> bool {
        key.scope.conversation_id.as_ref() == Some(&self.conversation_id)
            && (1..=9_007_199_254_740_991).contains(&self.membership_epoch)
            && matches!(
                self.recorded,
                None | Some(DeliveryState::Delivered | DeliveryState::Read)
            )
    }
    pub(super) fn from_helper(value: Value, key: &OperationKey) -> Result<Self> {
        if value.get("recorded").is_none() {
            return Err(invalid());
        }
        let receipt: Self = serde_json::from_value(value).map_err(|_| invalid())?;
        receipt.matches(key).then_some(receipt).ok_or_else(invalid)
    }
}
pub(super) fn decode_receipt(
    value: Value,
    _client: &Client,
    key: &OperationKey,
) -> Result<ReceiptAcknowledgement> {
    receipt(&value, key)
}

/// Only immutable facts survive a status read. The Conversation's visible
/// participants and metadata are projected again under current authority.
#[derive(PartialEq, Eq)]
pub(super) enum Acknowledged {
    Closed { code: u64, reason: String, at: i64 },
    Read(ReceiptAcknowledgement),
}
impl Acknowledged {
    pub(super) fn from_status(
        client: &Client,
        key: &OperationKey,
        batch: &ReplyBatch,
    ) -> Result<Option<Self>> {
        let bad = || Error::request(ErrorKind::Protocol, Some(key), false);
        let [frame, _] = &batch.frames[..] else {
            return Err(bad());
        };
        let Payload::OperationUpdated(update) = frame.payload() else {
            return Err(bad());
        };
        if !matches!(update.state, payloads::OperationState::Completed) {
            return Ok(None);
        }
        if update.problem.is_some() {
            return Err(bad());
        }
        let value = update.result.as_ref().ok_or_else(bad)?;
        let fact = match key.command.as_str() {
            "message.read" => Self::Read(receipt(value, key).map_err(|_| bad())?),
            "conversation.close" => {
                conversations::decode_conversation(value.clone(), client, key)
                    .map_err(|_| bad())?;
                let room = &value["data"];
                Self::Closed {
                    code: room["reason_code"]
                        .as_u64()
                        .filter(|&v| v <= u16::MAX as u64)
                        .ok_or_else(bad)?,
                    reason: room["reason"].as_str().ok_or_else(bad)?.to_owned(),
                    at: room["closed_at"].as_i64().ok_or_else(bad)?,
                }
            }
            _ => return Err(bad()),
        };
        Ok(Some(fact))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rvoip_uctp::v2::Envelope;

    fn frame(kind: &str, payload: Value, mutation: bool) -> Envelope {
        let mut envelope = json!({"v":2,"id":format!("response_{kind}"),"ts":"2026-01-01T00:00:00Z",
            "type":kind,"cid":"room","in_reply_to":"original","payload":payload});
        if mutation {
            envelope["operation_id"] = json!("read");
        }
        Envelope::from_value(envelope).expect("valid response")
    }

    #[test]
    fn history_is_a_separate_bounded_page_with_the_original_audience() {
        let cid: ConversationId = "room".parse().unwrap();
        let query = MessageHistoryQuery {
            cursor: Some("old".parse().unwrap()),
            limit: Some(1),
            ..Default::default()
        };
        assert_eq!(
            query.payload().unwrap(),
            json!({"cursor":"old","limit":1,"include_attachments":false})
        );
        let page = |to: Value, cursor: &str| ReplyBatch {
            request_id: "original".into(),
            frames: vec![
                frame(
                    "message.send",
                    json!({"msg_id":"message","from":"alice","to":to,"content_type":"text/plain","body":"A","body_encoding":"utf8","extra":"preserve"}),
                    false,
                ),
                frame("ack", json!({"next_cursor":cursor}), false),
            ],
        };
        let result = query.page(page(json!(["bob"]), "next"), &cid).unwrap();
        assert_eq!(result.messages[0].sender.as_str(), "alice");
        assert_eq!(result.messages[0].recipients.first.as_str(), "bob");
        assert_eq!(result.messages[0].payload["extra"], "preserve");
        assert_eq!(result.next_cursor.unwrap().as_str(), "next");
        assert!(query.page(page(json!(["bob"]), "old"), &cid).is_err());
        assert!(query
            .page(page(json!(["bob"]), "next"), &"other".parse().unwrap())
            .is_err());
        assert!(query.page(page(json!("all"), "next"), &cid).is_err());
        for limit in [0, 128] {
            assert!(MessageHistoryQuery {
                limit: Some(limit),
                ..Default::default()
            }
            .payload()
            .is_err());
        }
        assert!(MessageHistoryQuery {
            since: Some("2026-01-02T00:00:00Z".into()),
            until: Some("2026-01-01T00:00:00Z".into()),
            ..Default::default()
        }
        .payload()
        .is_err());
        assert!("has space".parse::<HistoryCursor>().is_err());
    }

    #[test]
    fn read_report_requires_matching_evidence_even_when_suppressed() {
        let key = OperationKey {
            operation_id: "read".parse().unwrap(),
            command: "message.read".into(),
            scope: OperationScope {
                conversation_id: Some("room".parse().unwrap()),
                ..Default::default()
            },
        };
        let message: MessageId = "message".parse().unwrap();
        let details = json!({"message_id":"message","participant_id":"bob","membership_epoch":2,"recorded":null});
        let mut result = details.clone();
        result["conversation_id"] = json!("room");
        let batch = |value: Value, ack: Value| ReplyBatch {
            request_id: "original".into(),
            frames: vec![
                frame(
                    "operation.updated",
                    json!({"operation_id":"read","state":"completed","revision":1,"result":{"kind":"receipt_acknowledged","data":value}}),
                    true,
                ),
                frame("ack", json!({"details":ack}), true),
            ],
        };
        check_report(&batch(result.clone(), details.clone()), &key, &message).unwrap();
        for field in [
            "message_id",
            "participant_id",
            "membership_epoch",
            "recorded",
        ] {
            let mut missing = details.clone();
            missing.as_object_mut().unwrap().remove(field);
            assert!(check_report(&batch(result.clone(), missing), &key, &message).is_err());
        }
        let mut wrong = details.clone();
        wrong["membership_epoch"] = json!(1);
        assert!(check_report(&batch(result.clone(), wrong), &key, &message).is_err());
        assert!(check_report(
            &batch(result.clone(), details.clone()),
            &key,
            &"other".parse().unwrap()
        )
        .is_err());
        result["conversation_id"] = json!("other");
        assert!(check_report(&batch(result, details), &key, &message).is_err());
    }
}
