//! Translate public Session operations before opening a Store Unit. Signed
//! peers use their own exact admission through the same command owner.
use super::*;
use connect_protocol::{session_decisions::Decision, Operation, Outcome};
use sha2::{Digest, Sha256};

fn capabilities() -> serde_json::Value {
    serde_json::json!({"audio":["opus","g.711-mu","g.711-a"],"video":["vp8"],"data":["reliable-ordered"]})
}

fn translate(op: &Operation, identity: &str) -> Result<Request> {
    let (cid, sid, action) = match op {
        Operation::SessionInvite {
            request_id,
            conversation_id,
            participant_id,
            media,
        } => {
            let mut kinds = media.iter().map(String::as_str).collect::<Vec<_>>();
            kinds.sort_unstable();
            let medium = match kinds.as_slice() {
                ["audio"] => "voice",
                ["video"] => "video",
                ["audio", "video"] => "voice+video",
                ["data"] => "text-chat",
                _ => return Err(invalid("Session media has no negotiated profile")),
            };
            let address = serde_json::to_vec(&(identity, conversation_id, request_id))
                .map_err(|_| Error::storage())?;
            let sid = format!("session_{}", hex::encode(Sha256::digest(address)));
            (
                conversation_id,
                sid,
                Action::Invite {
                    participants: vec![participant_id.clone()],
                    medium: medium.into(),
                    intent: "call".into(),
                    capabilities: capabilities(),
                },
            )
        }
        Operation::SessionAccept {
            conversation_id,
            session_id,
            ..
        } => (
            conversation_id,
            session_id.clone(),
            Action::Accept {
                capabilities: capabilities(),
            },
        ),
        Operation::SessionReject {
            conversation_id,
            session_id,
            reason,
            ..
        } => (
            conversation_id,
            session_id.clone(),
            Action::Reject {
                reason_code: 0,
                reason: reason.clone().unwrap_or_default(),
            },
        ),
        Operation::SessionCancel {
            conversation_id,
            session_id,
            ..
        } => (
            conversation_id,
            session_id.clone(),
            Action::Cancel {
                reason_code: 0,
                reason: String::new(),
            },
        ),
        Operation::SessionEnd {
            conversation_id,
            session_id,
            reason,
            ..
        } => (
            conversation_id,
            session_id.clone(),
            Action::End {
                reason_code: 0,
                reason: reason.clone().unwrap_or_default(),
            },
        ),
        _ => return Err(Error::forbidden()),
    };
    Ok(Request {
        operation_id: op.request_id().ok_or_else(Error::forbidden)?.into(),
        conversation_id: cid.clone(),
        session_id: sid,
        by_participant: None,
        expected_revision: None,
        action,
    })
}

impl Store {
    pub(crate) fn runtime_session_operation(
        &self,
        credential: &str,
        op: &Operation,
    ) -> Option<Result<Outcome>> {
        let (request, implicit_issuer) = match op {
            Operation::SessionControl { request } => (request.clone(), None),
            Operation::SessionDecision { request: r } => {
                if let Err(e) = r.validate() {
                    return Some(Err(e));
                }
                let (reason_code, reason) = (r.reason_code, r.reason.clone());
                let action = match r.decision {
                    Decision::Reject => Action::Reject {
                        reason_code,
                        reason,
                    },
                    Decision::Cancel => Action::Cancel {
                        reason_code,
                        reason,
                    },
                };
                (
                    Request {
                        operation_id: r.operation_id.clone(),
                        conversation_id: r.conversation_id.clone(),
                        session_id: r.session_id.clone(),
                        expected_revision: r.expected_revision,
                        by_participant: r.by_participant.clone(),
                        action,
                    },
                    None,
                )
            }
            Operation::SessionInvite { .. }
            | Operation::SessionAccept { .. }
            | Operation::SessionReject { .. }
            | Operation::SessionCancel { .. }
            | Operation::SessionEnd { .. } => {
                let result = (|| {
                    let c = self.connection()?;
                    let actor = crate::identity::actor_from_connection(&c, credential)?;
                    actor.require(op.required_scope())?;
                    translate(op, &actor.identity_id)
                        .map(|request| (request, Some(actor.identity_id)))
                })();
                match result {
                    Ok(translated) => translated,
                    Err(e) => return Some(Err(e)),
                }
            }
            _ => return None,
        };
        let converted = implicit_issuer.is_some();
        Some(
            self.run_routed_receipt(credential, request, implicit_issuer)
                .and_then(|(record, current)| {
                    let outcome: Outcome =
                        serde_json::from_value(record.result.ok_or_else(Error::storage)?)
                            .map_err(|_| Error::storage())?;
                    if !converted {
                        return Ok(outcome);
                    }
                    let mut session = self
                        .require_runtime_owner()?
                        .memberships
                        .routed_session(&current.id)?;
                    match outcome {
                        Outcome::SessionControl(original) => {
                            session.state = original.session.state;
                            session.media = original.session.media;
                            session.updated_at = original.session.updated_at;
                            session.ended_reason = original.session.ended_reason;
                        }
                        Outcome::SessionDecision(original) => {
                            session.state = original.state;
                            session.updated_at = record.updated_at;
                            session.ended_reason = Some(original.reason);
                        }
                        _ => return Err(Error::storage()),
                    }
                    Ok(Outcome::Session(session))
                }),
        )
    }
}
