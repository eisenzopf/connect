//! Durable, source-attributed observations from an authenticated provider leg.

use crate::Store;
use connect_protocol::{Error, Message, Result};
use rusqlite::{params, OptionalExtension, Transaction, TransactionBehavior};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

const MAX_PROVIDER_REFERENCE_BYTES: usize = 512;

struct SessionAuthority {
    conversation_id: String,
    initiator_id: String,
    participant_id: String,
}

impl Store {
    /// Record incomplete provider context as a Connect observation, rather
    /// than inventing a provider transcript or successful end report.
    pub fn record_session_context_gap(
        &self,
        session_id: &str,
        provider_ref: &str,
        missing: &str,
    ) -> Result<Message> {
        if !matches!(missing, "end_report" | "transcript_events") {
            return Err(invalid("Invalid provider context gap"));
        }
        let body = serde_json::to_string(&json!({
            "provider": "vapi", "state": "incomplete", "missing": [missing],
            "source": "connect-bridge",
        }))
        .map_err(|_| Error::storage())?;
        self.append_session_observation(
            session_id,
            &format!("{provider_ref}:missing-{missing}"),
            "assistant",
            "voice_context_status",
            "connect-observation",
            &body,
        )
    }

    /// Append one final provider transcript to the durable conversation.
    ///
    /// The provider stream is an internal authenticated adapter boundary. The
    /// durable Session chooses the conversation and actor; provider content can
    /// never name either. A deterministic source ID makes repeated delivery of
    /// the same final transcript idempotent.
    pub fn record_session_transcript(
        &self,
        session_id: &str,
        provider_ref: &str,
        role: &str,
        transcript_type: &str,
        body: &str,
    ) -> Result<Option<Message>> {
        if !transcript_type.eq_ignore_ascii_case("final") {
            return Ok(None);
        }
        if !matches!(role, "user" | "assistant")
            || body.is_empty()
            || body.len() > self.limits.message_bytes
        {
            return Err(invalid("Invalid final provider transcript"));
        }
        self.append_session_observation(
            session_id,
            provider_ref,
            role,
            "voice_transcript",
            transcript_type,
            body,
        )
        .map(Some)
    }

    /// Append the bounded, non-sensitive part of a provider end report.
    /// Unknown report fields are deliberately excluded from the conversation.
    pub fn record_session_outcome(
        &self,
        session_id: &str,
        provider_ref: &str,
        report: &Value,
    ) -> Result<Message> {
        let ended_reason = bounded_string(report.get("endedReason"), 256);
        let summary = bounded_string(report.pointer("/analysis/summary"), 4_096)
            .or_else(|| bounded_string(report.get("summary"), 4_096));
        let success = report
            .pointer("/analysis/successEvaluation")
            .and_then(Value::as_str)
            .filter(|value| value.len() <= 128);
        let body = serde_json::to_string(&json!({
            "provider": "vapi",
            "status": "ended",
            "ended_reason": ended_reason,
            "summary": summary,
            "success_evaluation": success,
        }))
        .map_err(|_| Error::storage())?;
        if body.len() > self.limits.message_bytes {
            return Err(invalid("Provider outcome exceeds configured bounds"));
        }
        self.append_session_observation(
            session_id,
            provider_ref,
            "assistant",
            "voice_outcome",
            "end-of-call-report",
            &body,
        )
    }

    fn append_session_observation(
        &self,
        session_id: &str,
        provider_ref: &str,
        role: &str,
        kind: &str,
        source_type: &str,
        body: &str,
    ) -> Result<Message> {
        validate_provider_ref(provider_ref)?;
        let mut connection = self.connection()?;
        let tx = connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        let authority = session_authority(&tx, session_id)?;
        let sender = if role == "user" {
            authority.initiator_id.clone()
        } else {
            authority.participant_id.clone()
        };
        let digest = hex::encode(Sha256::digest(
            format!("{session_id}\0{provider_ref}\0{kind}\0{source_type}").as_bytes(),
        ));
        let canonical_id = format!("voice:{session_id}:{}", &digest[..32]);
        let (id, event_kind, stored_body) = match existing_message(&tx, &canonical_id)? {
            None => (canonical_id, kind.to_owned(), body.to_owned()),
            Some(existing) if existing.body == body => {
                tx.commit().map_err(|_| Error::storage())?;
                return Ok(existing);
            }
            Some(existing) => {
                let correction_body = serde_json::to_string(&json!({
                    "corrects_source_id": existing.id,
                    "body": body,
                }))
                .map_err(|_| Error::storage())?;
                if correction_body.len() > self.limits.message_bytes {
                    return Err(invalid("Provider correction exceeds configured bounds"));
                }
                let correction_digest = hex::encode(Sha256::digest(
                    format!("{}\0{correction_body}", existing.id).as_bytes(),
                ));
                let correction_id =
                    format!("voice-correction:{session_id}:{}", &correction_digest[..32]);
                if let Some(correction) = existing_message(&tx, &correction_id)? {
                    tx.commit().map_err(|_| Error::storage())?;
                    return Ok(correction);
                }
                (correction_id, format!("{kind}_correction"), correction_body)
            }
        };
        let recipients = crate::audience::source_members(
            &tx,
            &authority.conversation_id,
            connect_protocol::membership::ContentKind::Session,
            session_id,
        )?;
        if !recipients.iter().any(|identity| identity == &sender) {
            return Err(Error::forbidden());
        }
        if !crate::conversations::capacity(
            &tx,
            recipients.len() as u64,
            stored_body.len() as u64,
            self,
        )? {
            return Err(Error::new(
                "capacity-exceeded",
                "Durable provider observation capacity exceeded",
            ));
        }
        // source_members already verified the sender's current original
        // Session audience. Fill immutable metadata before INSERT so the
        // compatibility trigger performs only the existing permitted no-op.
        let sender_member =
            crate::audience::member(&tx, &sender, &authority.conversation_id, true)?;
        let birth = self.authority_writer_boundary.new_message_birth(
            &tx,
            &id,
            &authority.conversation_id,
        )?;
        self.authority_writer_boundary.message_body(&stored_body)?;
        tx.execute(
            "INSERT INTO messages(id,conversation_id,sender,body,audience_mode,content_type,label,sender_participant_id,accepted_at) VALUES(?1,?2,?3,?4,'explicit','application/json',?5,?6,?7)",
            params![id, authority.conversation_id, sender, stored_body,event_kind,sender_member.participant_id,crate::now()],
        )
        .map_err(|_| Error::storage())?;
        let epochs = crate::audience::session_runtime(&tx)?
            .memberships
            .original_epochs(&authority.conversation_id, session_id)?;
        let encoded = serde_json::to_string(&epochs).map_err(|_| Error::storage())?;
        tx.execute(
            "INSERT INTO message_audiences
            SELECT ?1,?2,json_extract(value,'$[0]'),json_extract(value,'$[1]'),
                CASE WHEN json_extract(value,'$[0]')=?3 THEN 'sender' ELSE 'recipient' END
            FROM json_each(?4)",
            params![
                id,
                authority.conversation_id,
                sender_member.participant_id,
                encoded
            ],
        )
        .map_err(|_| Error::storage())?;
        crate::conversations::insert_events(
            &tx,
            recipients.iter().map(String::as_str),
            &authority.conversation_id,
            &event_kind,
            Some(&id),
        )?;
        let message = crate::messages::get(&tx, &authority.conversation_id, &id)?;
        drop(birth);
        tx.commit().map_err(|_| Error::storage())?;
        Ok(message)
    }
}

fn session_authority(tx: &Transaction<'_>, session_id: &str) -> Result<SessionAuthority> {
    crate::connection_control::private_consultation::require_connection_context(tx, session_id)?;
    let session = crate::audience::session_runtime(tx)?
        .memberships
        .routed_session(session_id)?;
    let conversation_id = session.conversation_id.clone();
    crate::sessions::require_original_epoch(tx, &session.initiator_id, &session)?;
    crate::sessions::require_original_epoch(tx, &session.participant_id, &session)?;
    let state = session.state;
    let initiator_id = session.initiator_id;
    let participant_id = session.participant_id;
    if !matches!(state.as_str(), "accepted" | "ready" | "active" | "ended") {
        return Err(Error::forbidden());
    }
    Ok(SessionAuthority {
        conversation_id,
        initiator_id,
        participant_id,
    })
}

fn existing_message(tx: &Transaction<'_>, id: &str) -> Result<Option<Message>> {
    let cid: Option<String> = tx
        .query_row(
            "SELECT conversation_id FROM messages WHERE id=?1",
            [id],
            |r| r.get(0),
        )
        .optional()
        .map_err(|_| Error::storage())?;
    cid.map(|cid| crate::messages::get(tx, &cid, id))
        .transpose()
}

fn validate_provider_ref(provider_ref: &str) -> Result<()> {
    if provider_ref.is_empty() || provider_ref.len() > MAX_PROVIDER_REFERENCE_BYTES {
        return Err(invalid("Invalid provider reference"));
    }
    Ok(())
}

fn bounded_string(value: Option<&Value>, limit: usize) -> Option<&str> {
    value
        .and_then(Value::as_str)
        .filter(|value| value.len() <= limit)
}

fn invalid(message: &str) -> Error {
    Error::new("invalid-request", message)
}

#[cfg(test)]
mod tests;
