use crate::common::*;
use connect_durable::{
    device_ledger::{Projection, Recipient, Scope},
    *,
};
use serde_json::json;
use std::path::Path;

pub(super) fn installed(path: &Path) -> Durable {
    Durable::open(path, config()).unwrap()
}

pub(super) fn config() -> Config {
    let journal = TransitionJournal::new(
        |_| true,
        |_, _| Ok(Some("room".into())),
        |_, _: &[Projection]| Err(Error::Invalid("ordinary writer reached")),
        |_| 0,
    )
    .with_device(|p: &Projection| Ok(Some(p.clone())));
    Config {
        transition_journal: Some(journal),
        ..metered()
    }
}
pub(super) fn projection(
    op: OpKey,
    id: &str,
    state: &str,
    revision: u64,
    accepted: u64,
) -> Projection {
    let record = IdCodec::new(&TEST_SECRET).unwrap().encode(op);
    let mut data = json!({"record_id":record,"operation_id":id,"state":state,"runtime_operation":true,
        "session_id":"call","connection_id":format!("device-{id}"),"command_type":"connection.offer",
        "accepted_revision":accepted,"code":null});
    if state == "accepted" {
        data["offer_subjects"] = json!(["issuer"])
    }
    Projection {
        recipient: "issuer".into(),
        participant: "member".into(),
        epoch: 1,
        revision,
        conversation_id: "room".into(),
        event_id: format!("rt-{record}-{revision}-0"),
        kind: if state == "accepted" {
            "operation_accepted".into()
        } else {
            "operation_updated".into()
        },
        source_json: json!({"kind":"operation-ledger","correlation_id":id}).to_string(),
        data_json: data.to_string(),
    }
}
pub(super) fn admit(
    tx: &mut Tx<'_>,
    fx: Fixture,
    id: &str,
    request: [u8; 32],
    bad: bool,
) -> Result<Accept> {
    let subjects = vec!["issuer".to_string()];
    let digest = offer_audience_digest(&request, &subjects);
    let source = OperationSource {
        conversation_id: "room".into(),
        session_id: "call".into(),
        connection_id: Some(format!("device-{id}")),
        expected_revision: Some(1),
        authority: Some(OperationAuthority::Offer(OfferAuthority {
            actor_participant_id: "member".into(),
            actor_epoch: 1,
            initiator_identity: "issuer".into(),
        })),
    };
    let recipients = [Recipient {
        identity: "issuer".into(),
        principal: fx.owner,
        participant: "member".into(),
        epoch: 1,
    }];
    let answer = tx.accept_device_with_source(
        AcceptIntent {
            command: Command::ConnectionOffer,
            session: None,
            digest: &digest,
            expires_at: Some(2_100_000_000_000),
            journal: Some(37),
            ..intent(fx, id.as_bytes())
        },
        &source,
        Scope {
            target: Some(("left", "mic")),
            request_digest: &request,
            subjects: &subjects,
            recipients: Some(&recipients),
        },
    )?;
    if let Accept::New(handle) = &answer {
        let mut p = projection(
            handle.op(),
            id,
            "accepted",
            handle.revision(),
            handle.revision(),
        );
        if bad {
            p.epoch = 2;
        }
        tx.append_transition_journal(&[p])?;
    }
    Ok(answer)
}
