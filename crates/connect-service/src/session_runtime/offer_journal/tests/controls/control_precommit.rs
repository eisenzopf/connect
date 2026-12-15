//! Real durable attempt on an isolated database. Count writer requests
//! independently of the Store so a rejected witness cannot hide a rollback.
use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};

#[derive(Default)]
struct Journal(AtomicUsize);
impl JournalWriter for Journal {
    fn unit(&self) -> Result<Option<connect_store::RuntimeJournalUnit>, DurableError> {
        self.0.fetch_add(1, Ordering::Relaxed);
        Ok(None)
    }
    fn append_in(&self, _: &mut durable::Tx<'_>, _: &[RuntimeJournalEntry]) -> durable::Result<()> {
        Ok(())
    }
    fn conversation_in(&self, _: &mut durable::Tx<'_>, _: i64) -> durable::Result<Option<String>> {
        unreachable!()
    }
}

async fn dispatched(
    db: &Arc<durable::Durable>,
    journal: &Arc<Journal>,
    operation: &str,
) -> (Open, Registered) {
    let actor = durable::OfferAuthority {
        actor_participant_id: "actor".into(),
        actor_epoch: 1,
        initiator_identity: "idn".into(),
    };
    let mut input = Admission {
        owner: durable::PrincipalKey::new(durable::TenantKey::new(1), 1),
        identity: "idn".into(),
        operation: operation.into(),
        digest: [1; 32],
        source: durable::OperationSource {
            conversation_id: "conversation".into(),
            session_id: "session".into(),
            connection_id: Some("connection-1".into()),
            expected_revision: Some(7),
            authority: Some(OperationAuthority::Offer(actor.clone())),
        },
        parent: None,
        subjects: vec!["idn".into()],
        audience: None,
        ready: None,
        conversation: 1,
        until: chrono::Utc::now().timestamp_millis() + 60_000,
    };
    input.parent = Some(end_binding(&input));
    input.source.authority = Some(OperationAuthority::Update(actor));
    let Reservation::New(open) = input.reserve(db, journal.clone()).await.unwrap().value else {
        panic!("new operation")
    };
    let active = readiness::register(&open);
    open.begin().wait().await.unwrap();
    let (handle, effect) = open.begun().unwrap();
    assert!(!handle.control_dispatched(effect));
    assert!(!open.issued_control());
    let _signal = db.control_signal(handle, effect).unwrap();
    assert!(handle.control_dispatched(effect));
    assert!(open.issued_control());
    active.committing().unwrap();
    (open, active)
}

#[tokio::test]
async fn a_wrong_attempt_or_generation_cannot_select_a_retry_or_submit_a_writer_job() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(
        durable::Durable::open(
            &dir.path().join("control.sqlite"),
            durable_open::test_config(1),
        )
        .unwrap(),
    );
    db.write(|tx| {
        let tenant = tx.provision_tenant("tnt")?;
        tx.provision_principal(tenant, "idn")
    })
    .await
    .unwrap();
    let journal = Arc::new(Journal::default());
    let (applied, _a) = dispatched(&db, &journal, "quality-1").await;
    let (refused, _b) = dispatched(&db, &journal, "codec-refused").await;
    let (uncertain, _c) = dispatched(&db, &journal, "codec-lost").await;
    let units = journal.0.load(Ordering::Relaxed);
    for answer in [
        finish::Answer::Failed(durable::FailureCode::Refused),
        finish::Answer::Cancelled,
        finish::Answer::Unknown,
    ] {
        assert!(matches!(
            applied.finish(&db, journal.clone(), answer).await,
            Err(durable::Error::Forbidden(_))
        ));
        assert!(applied.attempt.answer.get().is_none());
    }
    let origin = &applied.request.parent.as_ref().unwrap().origin;
    let observed = connect_protocol::native_streams::QualityObservation {
        connection_id: origin.connection_id.clone(),
        connection_generation: origin.generation,
        stream_revision: 7,
        resources_changed: false,
        quality_interval_ms: 900,
    };
    observed.validate().unwrap();
    let mut stale = origin.clone();
    stale.generation += 1;
    assert!(applied
        .control_witness(
            &stale,
            "quality-1",
            Some(7),
            control::Applied::Quality(&observed)
        )
        .is_err());
    assert!(applied
        .control_witness(
            origin,
            "quality-1",
            Some(6),
            control::Applied::Quality(&observed)
        )
        .is_err());
    assert!(applied
        .control_witness(
            origin,
            "quality-2",
            Some(7),
            control::Applied::Quality(&observed)
        )
        .is_err());
    let mut stale_observation = observed.clone();
    stale_observation.connection_generation += 1;
    assert!(applied
        .control_witness(
            origin,
            "quality-1",
            Some(7),
            control::Applied::Quality(&stale_observation)
        )
        .is_err());
    let answer = finish::Answer::Control(
        applied
            .control_witness(
                origin,
                "quality-1",
                Some(7),
                control::Applied::Quality(&observed),
            )
            .unwrap(),
    );
    bind_turn(&refused, ControlIntent::Codecs);
    bind_turn(&uncertain, ControlIntent::Codecs);
    for doubtful in [
        finish::Answer::Failed(durable::FailureCode::ProviderFailed),
        finish::Answer::Failed(durable::FailureCode::Expired),
        finish::Answer::Cancelled,
    ] {
        assert!(matches!(
            uncertain.finish(&db, journal.clone(), doubtful).await,
            Err(durable::Error::Forbidden(_))
        ));
        assert!(uncertain.attempt.answer.get().is_none());
    }
    let wrong_effect = refused
        .control_witness(
            &refused.request.parent.as_ref().unwrap().origin,
            "codec-refused",
            Some(7),
            control::Applied::Quality(&observed),
        )
        .unwrap();
    assert!(matches!(
        refused
            .finish(&db, journal.clone(), finish::Answer::Control(wrong_effect))
            .await,
        Err(durable::Error::Forbidden(_))
    ));
    for open in [&applied, &refused] {
        // Missing turn, then a valid outcome borrowed from another turn.
        assert!(matches!(
            open.finish(&db, journal.clone(), answer.clone()).await,
            Err(durable::Error::Forbidden(_))
        ));
        assert!(open.attempt.answer.get().is_none());
        assert!(open.committed.get().is_none());
        let op = open.op();
        let row = db
            .read(move |r| r.operation_by_key(op))
            .await
            .unwrap()
            .value
            .unwrap();
        assert_eq!(row.state, durable::OperationState::Committing);
        assert!(row.outcome.is_none());
    }
    assert_eq!(journal.0.load(Ordering::Relaxed), units);
    bind_turn(&applied, ControlIntent::Quality);
    let row = applied
        .finish(&db, journal.clone(), answer)
        .await
        .unwrap()
        .value;
    assert_eq!(row.state, durable::OperationState::Succeeded);
    assert_eq!(row.outcome.unwrap(), serde_json::to_vec(&observed).unwrap());
    for (open, outcome, expected) in [
        (
            refused,
            OfferOutcome::Refused,
            durable::OperationState::Failed,
        ),
        (
            uncertain,
            OfferOutcome::Unknown,
            durable::OperationState::Unknown,
        ),
    ] {
        let row = open
            .settle(journal.clone(), outcome)
            .unwrap()
            .wait()
            .await
            .unwrap()
            .value;
        assert_eq!(row.state, expected);
        assert!(row.outcome.is_none());
    }
    assert_eq!(journal.0.load(Ordering::Relaxed), units + 3);
}
