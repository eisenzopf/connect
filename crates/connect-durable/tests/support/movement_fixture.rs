use crate::common::*;
use connect_durable::{movement_ledger::Projection, *};
use std::path::Path;

pub(super) fn config() -> Config {
    Config {
        transition_journal: Some(
            TransitionJournal::new(
                |_| true,
                |_, _| Ok(Some("room".into())),
                |_, _: &[Projection]| Err(Error::Invalid("ordinary journal used")),
                |_| 0,
            )
            .with_movement(|p: &Projection| Ok(Some(p.clone()))),
        ),
        ..metered()
    }
}

pub(super) fn installed(path: &Path) -> Durable {
    Durable::open(path, config()).unwrap()
}
pub(super) fn source() -> OperationSource {
    OperationSource {
        conversation_id: "room".into(),
        session_id: "call".into(),
        connection_id: Some("old".into()),
        expected_revision: Some(7),
        authority: Some(OperationAuthority::Replacement(ReplacementAuthority {
            private_consultation: None,
            transport: Some(ReplacementTransport::Native),
            actor_participant_id: "member".into(),
            actor_epoch: 9,
            initiator_identity: "identity-1".into(),
            retained_identity: "remote".into(),
            source_connection_id: "old".into(),
            retained_connection_id: "unchanged".into(),
            candidate_connection_id: None,
            video: None,
        })),
    }
}
pub(super) fn admit(tx: &mut Tx<'_>, fx: Fixture) -> Result<Accept> {
    tx.accept_with_source(
        AcceptIntent {
            session: None,
            journal: Some(37),
            ..intent(fx, b"move")
        },
        Some(&source()),
    )
}
pub(super) use movement_ledger::{Setup, Step};
pub(super) fn setup(step: Step) -> Setup {
    Setup {
        step,
        target: "next".into(),
        generation: 2,
        endpoint: "phone".into(),
        device: "device".into(),
        binding: (step != Step::Prepare).then_some(42),
        request: [step as u8 + 1; 32],
    }
}
pub(super) async fn prepare(d: &Durable, h: &Accepted) -> u64 {
    let mut steps = 0;
    let revision = h.revision();
    for step in [Step::Prepare, Step::Allocate, Step::Start] {
        let record = d.ids().encode(h.op());
        let issue = d
            .write(move |tx| {
                let ticket = tx.begin_setup(&record, revision, setup(step))?;
                tx.guard_setup_commit(&ticket, || true)?;
                Ok(ticket)
            })
            .await
            .unwrap();
        let observed = d
            .write(move |tx| tx.confirm_setup(issue.value))
            .await
            .unwrap();
        assert_eq!(
            [issue.cost, observed.cost].map(|c| c.data_statements()),
            [1, 1]
        );
        steps += issue.cost.vm_steps + observed.cost.vm_steps;
    }
    steps
}
pub(super) fn issue(tx: &mut Tx<'_>, handle: &Accepted) -> Result<(Accepted, EffectKey)> {
    tx.begin_effect_kept(
        handle,
        EffectIntent {
            provider: Provider::DeviceSignal,
            provider_ref: None,
        },
    )
}
pub(super) fn delivery(row: &OperationRecord, state: &str) -> Projection {
    let id = IdCodec::new(&TEST_SECRET).unwrap().encode(row.op);
    Projection {
        event_id: format!("rt-{id}-{}-0", row.revision),
        revision: row.revision,
        epoch: 9,
        kind: "operation_updated".into(),
        recipient: "identity-1".into(),
        participant: "member".into(),
        conversation_id: "room".into(),
        data_json: serde_json::json!({"runtime_operation":true,
        "operation_id":"move","record_id":id,"state":state,"session_id":"call",
        "connection_id":"old","command_type":"connection.replace",
        "replacement_subjects":["identity-1","remote"]})
        .to_string(),
    }
}
pub(super) fn finish(
    tx: &mut Tx<'_>,
    h: &Accepted,
    k: EffectKey,
    epoch: u64,
) -> Result<OperationRecord> {
    let row = tx.finish_kept(h, Outcome::Succeeded(Some(b"answer")))?;
    tx.settle_effect(k, Settlement::Confirmed, None)?;
    let mut p = delivery(&row, "completed");
    p.epoch = epoch;
    tx.append_transition_journal(&[p])?;
    tx.successor_publication(h, row.clone())?;
    Ok(row)
}
