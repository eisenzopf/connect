//! Real durable attempt on an isolated database. Count writer requests
//! independently of the Store so a rejected witness cannot hide a rollback.
use super::*;
use crate::session_runtime::offer_journal::CodecSelection;
use rvoip_uctp::v2::{
    native_negotiation::NativeOfferError, native_session_codecs::NativeSessionCodecError,
};
use std::sync::atomic::{AtomicUsize, Ordering};

#[derive(Default)]
struct Journal(AtomicUsize);
impl JournalWriter for Journal {
    fn unit(&self) -> Result<Option<connect_store::RuntimeJournalUnit>, DurableError> {
        self.0.fetch_add(1, Ordering::Relaxed);
        Ok(None)
    }
    fn append_in(
        &self,
        tx: &mut durable::Tx<'_>,
        rows: &[RuntimeJournalEntry],
    ) -> durable::Result<()> {
        tx.append_transition_journal(rows)
    }
    fn conversation_in(&self, _: &mut durable::Tx<'_>, _: i64) -> durable::Result<Option<String>> {
        unreachable!()
    }
}

fn codec_selection() -> CodecSelection {
    CodecSelection::capture(vec![
        json!({"id":"voice","kind":"audio","direction":"sendrecv","codec":{"name":"pcma","params":{"payload_type":8}}}),
        json!({"id":"other","kind":"audio","direction":"sendonly","codec":{"name":"pcmu","params":{"payload_type":0}}}),
    ]).unwrap()
}

async fn dispatched(
    db: &Arc<durable::Durable>,
    journal: &Arc<Journal>,
    operation: &str,
    selection: Option<CodecSelection>,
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
        current_end: false,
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
    if let Some(selection) = selection {
        assert!(open
            .bind_codec_selection("wrong-operation", selection.clone())
            .is_err());
        open.bind_codec_selection(operation, selection.clone())
            .unwrap();
        assert!(open.bind_codec_selection(operation, selection).is_err());
    }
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
    let (applied, _a) = dispatched(&db, &journal, "quality-1", None).await;
    let (refused, _b) = dispatched(&db, &journal, "codec-refused", Some(codec_selection())).await;
    let (uncertain, _c) = dispatched(&db, &journal, "codec-lost", Some(codec_selection())).await;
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
    let no_effect = NativeSessionCodecError {
        error: NativeOfferError::Conflict,
        effect_possible: false,
    };
    let possible = NativeSessionCodecError {
        error: NativeOfferError::Conflict,
        effect_possible: true,
    };
    assert!(refused.codec_refusal("codec-refused", &possible).is_err());
    assert!(refused.codec_refusal("codec-lost", &no_effect).is_err());
    let scoped_refusal = refused.codec_refusal("codec-refused", &no_effect).unwrap();
    for doubtful in [
        scoped_refusal,
        finish::Answer::Failed(durable::FailureCode::Refused),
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
    let row = refused
        .codec_refused(journal.clone(), "codec-refused", &no_effect)
        .unwrap()
        .wait()
        .await
        .unwrap()
        .value;
    assert_eq!(row.state, durable::OperationState::Failed);
    assert_eq!(row.code, Some(durable::FailureCode::Refused));
    assert!(row.outcome.is_none());
    let row = uncertain
        .settle(journal.clone(), OfferOutcome::Unknown)
        .unwrap()
        .wait()
        .await
        .unwrap()
        .value;
    assert_eq!(row.state, durable::OperationState::Unknown);
    assert!(row.outcome.is_none());
    assert!(uncertain.codec_refusal("codec-lost", &no_effect).is_err());
    assert_eq!(journal.0.load(Ordering::Relaxed), units + 3);
}

#[tokio::test]
async fn mismatched_or_incomplete_codec_results_cannot_select_an_answer_at_the_right_revision() {
    use connect_protocol::native_streams::{CodecBinding, CodecObservation};
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(
        durable::Durable::open(
            &dir.path().join("codec.sqlite"),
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
    let (open, _registration) = dispatched(&db, &journal, "codec", Some(codec_selection())).await;
    bind_turn(&open, ControlIntent::Codecs);
    let units = journal.0.load(Ordering::Relaxed);
    let origin = &open.request.parent.as_ref().unwrap().origin;
    let voice = CodecBinding {
        stream_id: "voice".into(),
        medium: "audio".into(),
        direction: "sendrecv".into(),
        codec: json!({"name":"pcma","params":{"payload_type":8}}),
        stream_local_id: 4,
        stream_generation: 1,
        connection_generation: origin.generation,
    };
    let other = CodecBinding {
        stream_id: "other".into(),
        direction: "sendonly".into(),
        codec: json!({"name":"pcmu","params":{"payload_type":0}}),
        stream_local_id: 5,
        ..voice.clone()
    };
    let actual = CodecObservation {
        connection_id: origin.connection_id.clone(),
        stream_revision: 8,
        resources_changed: true,
        // Iteration order is immaterial. Identity and formats are exact.
        codec_bindings: vec![other, voice],
    };
    let witness = |observation: &CodecObservation| {
        open.control_witness(
            origin,
            "codec",
            Some(7),
            control::Applied::Codecs(observation),
        )
    };
    for change in ["format", "direction", "omitted", "logical-id", "medium"] {
        let mut altered = actual.clone();
        match change {
            "format" => altered.codec_bindings[0].codec["params"]["payload_type"] = 1.into(),
            "direction" => altered.codec_bindings[0].direction = "recvonly".into(),
            "omitted" => {
                altered.codec_bindings.pop();
            }
            "logical-id" => altered.codec_bindings[0].stream_id = "unadmitted".into(),
            "medium" => altered.codec_bindings[0].medium = "video".into(),
            _ => unreachable!(),
        }
        altered
            .validate(&origin.connection_id, Some(origin.generation), 7)
            .unwrap();
        assert!(witness(&altered).is_err(), "accepted {change}");
        assert!(open.attempt.answer.get().is_none());
    }
    assert_eq!(journal.0.load(Ordering::Relaxed), units);
    let answer = finish::Answer::Control(witness(&actual).unwrap());
    let row = open
        .finish(&db, journal.clone(), answer)
        .await
        .unwrap()
        .value;
    assert_eq!(row.state, durable::OperationState::Succeeded);
    assert_eq!(row.outcome.unwrap(), serde_json::to_vec(&actual).unwrap());
    assert_eq!(journal.0.load(Ordering::Relaxed), units + 1);
}

/// A gate change that the engine turned down ends as failed, and only on the
/// word about exactly that change. Without one it stays undecided.
#[tokio::test]
async fn an_issued_gate_change_fails_only_on_the_engines_own_word() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(
        durable::Durable::open(
            &dir.path().join("gates.sqlite"),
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
    for (operation, conflict, code) in [
        ("overtaken", true, durable::FailureCode::Conflict),
        ("refused", false, durable::FailureCode::Refused),
    ] {
        let (open, _a) = dispatched(&db, &journal, operation, None).await;
        assert!(open.gates_refused(journal.clone(), conflict).is_err());
        bind_turn(&open, ControlIntent::Mute);
        for generic in [
            finish::Answer::Failed(durable::FailureCode::Conflict),
            finish::Answer::Failed(durable::FailureCode::Refused),
            finish::Answer::Cancelled,
        ] {
            assert!(matches!(
                open.finish(&db, journal.clone(), generic).await,
                Err(durable::Error::Forbidden(_))
            ));
        }
        let mut told = open.gates_refused(journal.clone(), conflict).unwrap();
        let row = told.wait().await.unwrap().value;
        assert_eq!(
            row.status().unwrap(),
            durable::Status::Failed(code),
            "{operation}"
        );
        assert!(open.gates_refused(journal.clone(), conflict).is_err());
    }
    let (quality, _a) = dispatched(&db, &journal, "quality", None).await;
    bind_turn(&quality, ControlIntent::Quality);
    assert!(quality.gates_refused(journal.clone(), true).is_err());
}
