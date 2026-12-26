//! Only a native Data admission can carry a nested message. Its signed
//! digest binds the complete sibling (including the exact audience).
use super::*;
use crate::session_journal::{SUBJECT_MESSAGE, SUBJECT_NATIVE_COMMAND};
use sha2::{Digest, Sha256};

pub(crate) struct History {
    record: String,
    digest: [u8; 32],
    scope: (i64, i64, Option<i64>, i64, i64),
}

impl History {
    pub(crate) fn required(f: &Fact) -> Result<Option<Self>> {
        if f.subject_kind != SUBJECT_NATIVE_COMMAND || f.revision != Some(1) {
            return Ok(None);
        }
        let parsed: serde_json::Value = serde_json::from_slice(&f.body)
            .map_err(|_| Error::Invalid("malformed native command"))?;
        let data = &parsed["data"];
        let a = &data["change"]["admit"]["admission"];
        let history = &a["source"]["stream"]["data"];
        if history.is_null() && a["command"] != "message.send" {
            return Ok(None);
        }
        if a["command"] != "message.send" {
            return Err(Error::Invalid("unexpected message history"));
        }
        Ok(Some(Self {
            record: data["record"]
                .as_str()
                .ok_or(Error::Invalid("missing native record"))?
                .to_owned(),
            digest: serde_json::from_value(history["history_digest"].clone())
                .map_err(|_| Error::Invalid("missing native history digest"))?,
            scope: (
                f.tenant_k,
                f.actor_k,
                f.conversation_k,
                f.subject_k,
                f.occurred_ms,
            ),
        }))
    }

    pub(crate) fn verify(expected: Option<&Self>, f: &Fact) -> Result<bool> {
        if expected.is_none()
            && (f.subject_kind != SUBJECT_MESSAGE
                || !matches!(&f.phase,Phase::Immediate{mutation_id,..} if mutation_id.starts_with("native_data_opr_")))
        {
            return Ok(false);
        }
        #[derive(serde::Deserialize)]
        struct Body {
            change: Change,
        }
        #[derive(serde::Deserialize)]
        struct Change {
            native_record: Option<String>,
        }
        let id = serde_json::from_slice::<Body>(&f.body)
            .map_err(|_| Error::Invalid("malformed native history"))?
            .change
            .native_record;
        let Some(expected) = expected else {
            if id.is_some() {
                return Err(Error::Invalid("orphan native history"));
            }
            return Ok(false);
        };
        if f.subject_kind != SUBJECT_MESSAGE
            || f.session_k.is_some()
            || f.revision != Some(1)
            || id.as_ref() != Some(&expected.record)
            || !matches!(&f.phase,Phase::Immediate{mutation_id,..} if *mutation_id==format!("native_data_{}",expected.record))
            || (
                f.tenant_k,
                f.actor_k,
                f.conversation_k,
                f.subject_k,
                f.occurred_ms,
            ) != expected.scope
            || f.deliveries.is_empty()
            || !f.deliveries.iter().any(|d| d.recipient_k == f.actor_k)
            || <[u8; 32]>::from(Sha256::digest(&f.body)) != expected.digest
        {
            return Err(Error::Invalid("crossed native history"));
        }
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::session_journal::Delivery;
    use serde_json::json;
    #[test]
    fn native_history_refuses_unpaired_crossed_and_changed_siblings() {
        let mut sibling = Fact {
            tenant_k: 1,
            actor_k: 2,
            conversation_k: Some(3),
            session_k: None,
            subject_k: 4,
            subject_kind: SUBJECT_MESSAGE,
            revision: Some(1),
            occurred_ms: 1000,
            phase: Phase::Immediate {
                mutation_id: "native_data_opr_a".into(),
                digest: [1; 32],
            },
            body: serde_json::to_vec(&json!({"change":{"native_record":"opr_a"}})).unwrap(),
            deliveries: vec![Delivery {
                recipient_k: 2,
                membership_epoch: Some(7),
                projection: 1,
            }],
        };
        let digest: [u8; 32] = Sha256::digest(&sibling.body).into();
        let admission = json!({"command":"message.send","source":{"stream":{"data":{"history_digest":digest}}}});
        let parent = Fact {
            subject_kind: SUBJECT_NATIVE_COMMAND,
            body: serde_json::to_vec(
                &json!({"data":{"record":"opr_a","change":{"admit":{"admission":admission}}}}),
            )
            .unwrap(),
            ..sibling.clone()
        };
        let expected = History::required(&parent).unwrap().unwrap();
        assert!(History::verify(Some(&expected), &sibling).unwrap());
        assert!(History::verify(None, &sibling).is_err());
        assert!(History::verify(Some(&expected), &parent).is_err());
        sibling.conversation_k = Some(9);
        assert!(History::verify(Some(&expected), &sibling).is_err());
        sibling.conversation_k = Some(3);
        sibling.body.push(b' ');
        assert!(History::verify(Some(&expected), &sibling).is_err());
    }

    // Independent review of ALIGN-011: each pairing check alone must refuse
    // a sibling that matches the signed digest in every other respect.
    #[test]
    fn native_history_refuses_each_unpaired_field_alone() {
        let sibling = Fact {
            tenant_k: 1,
            actor_k: 2,
            conversation_k: Some(3),
            session_k: None,
            subject_k: 4,
            subject_kind: SUBJECT_MESSAGE,
            revision: Some(1),
            occurred_ms: 1000,
            phase: Phase::Immediate {
                mutation_id: "native_data_opr_a".into(),
                digest: [1; 32],
            },
            body: serde_json::to_vec(&json!({"change":{"native_record":"opr_a"}})).unwrap(),
            deliveries: vec![
                Delivery {
                    recipient_k: 2,
                    membership_epoch: Some(7),
                    projection: 1,
                },
                Delivery {
                    recipient_k: 5,
                    membership_epoch: Some(7),
                    projection: 1,
                },
            ],
        };
        let digest: [u8; 32] = Sha256::digest(&sibling.body).into();
        let admission = json!({"command":"message.send","source":{"stream":{"data":{"history_digest":digest}}}});
        let parent = Fact {
            subject_kind: SUBJECT_NATIVE_COMMAND,
            body: serde_json::to_vec(
                &json!({"data":{"record":"opr_a","change":{"admit":{"admission":admission}}}}),
            )
            .unwrap(),
            ..sibling.clone()
        };
        let expected = History::required(&parent).unwrap().unwrap();
        assert!(History::verify(Some(&expected), &sibling).unwrap());
        // The sender's own delivery is missing; other recipients remain.
        let mut unsent = sibling.clone();
        unsent
            .deliveries
            .retain(|d| d.recipient_k != unsent.actor_k);
        assert!(History::verify(Some(&expected), &unsent).is_err());
        // Another revision of the same message.
        let mut revised = sibling.clone();
        revised.revision = Some(2);
        assert!(History::verify(Some(&expected), &revised).is_err());
        // Paired with a Session, though native Data history has none.
        let mut keyed = sibling.clone();
        keyed.session_k = Some(6);
        assert!(History::verify(Some(&expected), &keyed).is_err());
    }
}
