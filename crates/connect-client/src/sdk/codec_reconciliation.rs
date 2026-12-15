//! A policy can commit while its separately authorized physical work is pending.
use super::*;
pub use connect_protocol::session_codecs::ReconciliationCounts as CodecReconciliationCounts;
use connect_protocol::session_codecs::ReconciliationReference;
use consultations::Continuation;
use serde::{Deserialize, Serialize};

pub(super) const COMMAND: &str = "session.codec-reconcile";

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CodecReconciliationOutcome {
    pub session_id: SessionId,
    pub policy_operation_id: OperationId,
    pub policy_revision: TopologyRevision,
    pub counts: CodecReconciliationCounts,
}

pub(super) fn valid(id: &OperationId, context: Option<&Continuation>) -> bool {
    matches!(context, Some(Continuation::CodecReconciliation {
        policy_operation_id, policy_revision, ..
    }) if policy_operation_id != id && policy_revision.get() > 0)
}

/// Option accepts explicit null and a Serde struct accepts a sequence.
/// Only an absent reference or a named pair is a portable policy receipt.
pub(super) fn valid_policy_receipt(value: &Value) -> bool {
    let Some(data) = value.get("data").and_then(Value::as_object) else {
        return false;
    };
    match data.get("codec_reconciliation") {
        None => true,
        Some(Value::Object(fields)) => {
            fields.len() == 2
                && fields.get("operation_id").is_some_and(Value::is_string)
                && fields.get("record_id").is_some_and(Value::is_string)
        }
        _ => false,
    }
}

pub(super) fn reference(
    key: &OperationKey,
    issued: ReconciliationReference,
    revision: TopologyRevision,
) -> Result<OperationReference<CodecReconciliationOutcome>> {
    OperationReference::parse(
        serde_json::json!({
            "schema":"connect-operation-reference/1",
            "operation_id":issued.operation_id,
            "command":COMMAND,
            "scope":key.scope,
            "continuation":{
                "kind":"codec-reconciliation",
                "record_id":issued.record_id,
                "policy_operation_id":key.operation_id,
                "policy_revision":revision,
            },
        }),
        OperationKinds::new().session_codec_reconcile,
    )
    .map_err(|_| Error::request(ErrorKind::Protocol, Some(key), true))
}

pub(super) fn decode(
    value: Value,
    _: &Client,
    key: &OperationKey,
) -> Result<CodecReconciliationOutcome> {
    parse(&value, key)
}

fn parse(value: &Value, key: &OperationKey) -> Result<CodecReconciliationOutcome> {
    let bad = || Error::request(ErrorKind::Protocol, Some(key), false);
    let outcome = CodecReconciliationOutcome::deserialize(value).map_err(|_| bad())?;
    let c = &outcome.counts;
    if Some(&outcome.session_id) != key.scope.session_id.as_ref()
        || outcome.policy_operation_id == key.operation_id
        || outcome.policy_revision.get() == 0
        || !(1..=512).contains(&c.targets)
        || c.queued != 0
        || c.preparing != 0
        || c.unknown != 0
        || [
            c.updated,
            c.unchanged,
            c.refused,
            c.unavailable,
            c.cancelled,
            c.superseded,
        ]
        .into_iter()
        .try_fold(0_u64, u64::checked_add)
            != Some(c.targets)
        || serde_json::to_value(&outcome).map_err(|_| bad())? != *value
    {
        return Err(bad());
    }
    Ok(outcome)
}

/// Validate status as well as wait. A saved reference is a correlation
/// assertion and never substitutes for a current authorized observation.
pub(super) fn verify(
    key: &OperationKey,
    context: Option<&Continuation>,
    frame: &Value,
) -> Result<()> {
    let bad = || Error::request(ErrorKind::Protocol, Some(key), false);
    let Some(Continuation::CodecReconciliation {
        record_id,
        policy_operation_id,
        policy_revision,
    }) = context
    else {
        return Err(bad());
    };
    let p = &frame["payload"];
    if frame["cid"].as_str()
        != key
            .scope
            .conversation_id
            .as_ref()
            .map(ConversationId::as_str)
        || frame["sid"].as_str() != key.scope.session_id.as_ref().map(SessionId::as_str)
        || frame.get("connid").is_some()
        || p["command_type"] != COMMAND
        || p["operation_id"] != key.operation_id.as_str()
        || p["record_id"] != record_id.as_str()
        || p["expected_revision"].as_u64() != Some(policy_revision.get())
    {
        return Err(bad());
    }
    match p["state"].as_str() {
        Some("completed") => {
            let result = parse(&p["result"], key)?;
            if result.policy_operation_id != *policy_operation_id
                || result.policy_revision != *policy_revision
                || p.get("problem").is_some()
            {
                return Err(bad());
            }
        }
        Some("accepted" | "preparing" | "cancelled" | "unknown") if p.get("result").is_none() => {}
        _ => return Err(bad()),
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn fixture() -> Value {
        serde_json::from_str(include_str!(
            "../../../../sdk/tests/codec_reconciliation.json"
        ))
        .unwrap()
    }

    #[test]
    fn codec_policy_omits_missing_work_and_rejects_null_or_sequence_references() {
        let mut receipt = json!({"kind":"session_control","data":{}});
        assert!(valid_policy_receipt(&receipt));
        receipt["data"]["codec_reconciliation"] = json!({
            "operation_id":"aggregate","record_id":"record-aggregate"
        });
        assert!(valid_policy_receipt(&receipt));
        for forged in [
            Value::Null,
            json!(["aggregate", "record-aggregate"]),
            json!({"operation_id":"aggregate"}),
            json!({"operation_id":"aggregate","record_id":null}),
            json!({"operation_id":"aggregate","record_id":"record-aggregate","peer":"private"}),
        ] {
            receipt["data"]["codec_reconciliation"] = forged;
            assert!(!valid_policy_receipt(&receipt));
        }
        assert!(!valid_policy_receipt(
            &json!({"data":["policy","codec-renegotiate",{},null]})
        ));
    }

    #[test]
    fn codec_policy_issues_a_distinct_portable_session_operation() {
        let sample = fixture();
        let policy = OperationKey {
            operation_id: "policy".parse().unwrap(),
            command: "session.update".into(),
            scope: serde_json::from_value(sample["saved"]["scope"].clone()).unwrap(),
        };
        let issued = ReconciliationReference {
            operation_id: "aggregate".into(),
            record_id: "record-aggregate".into(),
        };
        let original = reference(&policy, issued, 3.try_into().unwrap()).unwrap();
        assert_eq!(original.to_json(), sample["saved"]);
        let kinds = OperationKinds::new();
        let restore = |v| OperationReference::parse(v, kinds.session_codec_reconcile);
        assert_eq!(
            restore(original.to_json()).unwrap().to_json(),
            sample["saved"]
        );
        assert!(OperationReference::parse(original.to_json(), kinds.session_update).is_err());
        for (field, value) in [
            ("/command", json!("session.update")),
            (
                "/scope",
                json!({"conversation_id":"room","session_id":"session","connection_id":"private"}),
            ),
            ("/continuation", Value::Null),
            ("/continuation/kind", json!("consultation")),
            ("/continuation/record_id", json!("")),
            ("/continuation/policy_operation_id", json!("aggregate")),
            ("/continuation/policy_revision", json!(0)),
        ] {
            let mut forged = original.to_json();
            *forged.pointer_mut(field).unwrap() = value;
            assert!(restore(forged).is_err(), "{field}");
        }
    }

    #[test]
    fn codec_observation_binds_scope_record_policy_and_terminal_counts() {
        let sample = fixture();
        let kind = OperationKinds::new().session_codec_reconcile;
        let saved = OperationReference::parse(sample["saved"].clone(), kind).unwrap();
        let check = |frame: &Value| verify(saved.key(), saved.continuation.as_ref(), frame);
        let mut frame = json!({"cid":"room","sid":"session","payload":{
            "command_type":COMMAND, "operation_id":"aggregate", "record_id":"record-aggregate",
            "expected_revision":3, "state":"completed", "revision":3, "result":sample["result"],
        }});
        check(&frame).unwrap();
        for (field, value) in [
            ("/cid", json!("other")),
            ("/sid", json!("other")),
            ("/payload/command_type", json!("session.update")),
            ("/payload/operation_id", json!("policy")),
            ("/payload/record_id", json!("other")),
            ("/payload/expected_revision", json!(4)),
            ("/payload/result/policy_operation_id", json!("other")),
            ("/payload/result/policy_revision", json!(4)),
            ("/payload/result/session_id", json!("other")),
            (
                "/payload/result/counts",
                json!([2, 0, 0, 1, 0, 1, 0, 0, 0, 0]),
            ),
            ("/payload/result/counts", Value::Null),
            ("/payload/result/counts/updated", json!(2)),
            ("/payload/result/counts/unknown", json!(1)),
            ("/payload/result/counts/targets", json!(513)),
        ] {
            let mut forged = frame.clone();
            *forged.pointer_mut(field).unwrap() = value;
            assert!(check(&forged).is_err(), "{field}");
        }
        frame["payload"]["result"]["connection_id"] = json!("private");
        assert!(check(&frame).is_err());
        frame["payload"].as_object_mut().unwrap().remove("result");
        assert!(check(&frame).is_err());
        for state in ["accepted", "preparing", "unknown", "cancelled"] {
            frame["payload"]["state"] = json!(state);
            check(&frame).unwrap();
            let mut forged = frame.clone();
            forged["payload"]["result"] = sample["result"].clone();
            assert!(check(&forged).is_err());
        }
    }
}
