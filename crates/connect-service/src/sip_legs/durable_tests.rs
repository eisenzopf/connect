#![allow(clippy::unwrap_used, clippy::expect_used)]
use super::*;
use connect_durable::{Config, OperationState};
use connect_session_runtime::telephony::CallId;
use connect_session_runtime::{SessionId, TenantId};

fn open() -> (tempfile::TempDir, Arc<DurableTelephone>, Arc<Durable>) {
    let dir = tempfile::tempdir().unwrap();
    let config = Config {
        meter: true,
        ..crate::durable_open::config("ins_test", [7; 32])
    };
    let durable = Arc::new(Durable::open(&dir.path().join("d.sqlite"), config).unwrap());
    (dir, DurableTelephone::new(durable.clone()), durable)
}

fn session() -> SessionKey {
    SessionKey {
        tenant: TenantId::new("tnt_default").unwrap(),
        session: SessionId::new("ses_1").unwrap(),
    }
}

fn intent(original: &OriginalId) -> TelephoneIntent {
    TelephoneIntent {
        original: original.clone(),
        tenant_id: "tnt_default".into(),
        owner_id: "idn_phone".into(),
        operation_id: format!("tel_{original}").into_bytes(),
        digest: [7; 32],
        expires_at: None,
    }
}

fn begun(original: &OriginalId, call: &CallId) -> Record {
    Record::EffectBegun {
        original: original.clone(),
        effect: EffectId::new(call.as_str()).unwrap(),
        provider: connect_session_runtime::telephony::SIP_INVITE_PROVIDER,
        idempotency_key: call.clone(),
        provider_ref: call.clone(),
    }
}

fn answered(original: &OriginalId, call: &CallId) -> Record {
    Record::CallAnswered {
        call_id: call.clone(),
        parent_call: None,
        original: Some(original.clone()),
        direction: Direction::Outbound,
        connection: connect_session_runtime::ConnectionId::new("con_1").unwrap(),
        participant: connect_session_runtime::ParticipantId::new("par_1").unwrap(),
        endpoint: connect_session_runtime::connection::EndpointId::new("end_1").unwrap(),
        codec: "PCMU".into(),
        from_uri: "sip:connect@local".into(),
        to_uri: "sip:phone@local".into(),
        answered_at: 1_000,
    }
}

/// Write one record from a blocking thread, as the ordered store worker does.
async fn write(binding: &Arc<DurableTelephone>, record: Record) -> DurableOutcome {
    let binding = binding.clone();
    tokio::task::spawn_blocking(move || binding.write(&session(), &record))
        .await
        .unwrap()
}

async fn operation(durable: &Durable, original: &OriginalId) -> connect_durable::OperationRecord {
    let id = format!("tel_{original}").into_bytes();
    durable
        .read(move |reads| {
            let tenant = reads.tenant_by_id("tnt_default")?.unwrap();
            let owner = reads.principal_by_id(tenant, "idn_phone")?.unwrap();
            reads.operation(owner, &id)
        })
        .await
        .unwrap()
        .value
        .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_connected_call_is_recorded_once_in_connect_durable() {
    let (_dir, binding, durable) = open();
    let original = OriginalId::new("op_1").unwrap();
    let call = CallId::new("call-1@connect").unwrap();
    assert_eq!(
        binding.accept(intent(&original)).await.unwrap(),
        TelephoneAccept::New
    );
    assert_eq!(
        write(&binding, begun(&original, &call)).await,
        DurableOutcome::Committed
    );
    assert_eq!(
        operation(&durable, &original).await.state,
        OperationState::Committing
    );
    let settled = Record::EffectSettled {
        effect: EffectId::new(call.as_str()).unwrap(),
        settlement: Settlement::Confirmed,
        provider_ref: call.clone(),
    };
    assert_eq!(write(&binding, settled).await, DurableOutcome::Committed);
    assert_eq!(
        write(&binding, answered(&original, &call)).await,
        DurableOutcome::Committed
    );
    assert_eq!(
        binding.finish(&original, LegOutcome::Connected).await,
        DurableOutcome::Committed
    );
    assert_eq!(
        operation(&durable, &original).await.state,
        OperationState::Succeeded
    );
    // A second finish changes nothing.
    assert_eq!(
        binding
            .finish(&original, LegOutcome::Ended(EndCause::Remote))
            .await,
        DurableOutcome::Refused
    );
    let ended = Record::CallEnded {
        call_id: call.clone(),
        ended_at: 2_000,
        reason: EndCause::Remote,
    };
    assert_eq!(
        write(&binding, ended.clone()).await,
        DurableOutcome::Committed
    );
    // The leg's handles are gone: a repeated end is refused, not rewritten.
    assert_eq!(write(&binding, ended).await, DurableOutcome::Refused);
    assert!(binding.live().legs.is_empty());
    assert!(binding.live().calls.is_empty());
    assert!(binding.statements() > 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_invite_is_never_begun_for_a_finished_or_unknown_operation() {
    let (_dir, binding, durable) = open();
    let original = OriginalId::new("op_2").unwrap();
    let call = CallId::new("call-2@connect").unwrap();
    // Never accepted here.
    assert_eq!(
        write(&binding, begun(&original, &call)).await,
        DurableOutcome::Refused
    );
    binding.accept(intent(&original)).await.unwrap();
    // Ended before its INVITE committed: the operation fails, nothing begins.
    assert_eq!(
        binding
            .finish(&original, LegOutcome::Ended(EndCause::Local))
            .await,
        DurableOutcome::Committed
    );
    assert_eq!(
        write(&binding, begun(&original, &call)).await,
        DurableOutcome::Refused
    );
    let record = operation(&durable, &original).await;
    assert_eq!(record.state, OperationState::Failed);
    assert_eq!(record.code, Some(FailureCode::Conflict));
    // A retry of the finished operation is a replay: nothing is placed.
    assert_eq!(
        binding.accept(intent(&original)).await.unwrap(),
        TelephoneAccept::Replay
    );
    assert!(binding.live().legs.is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_call_answered_but_never_connected_fails_its_operation_and_still_ends() {
    let (_dir, binding, durable) = open();
    let original = OriginalId::new("op_3").unwrap();
    let call = CallId::new("call-3@connect").unwrap();
    binding.accept(intent(&original)).await.unwrap();
    write(&binding, begun(&original, &call)).await;
    assert_eq!(
        write(&binding, answered(&original, &call)).await,
        DurableOutcome::Committed
    );
    let ended = Record::CallEnded {
        call_id: call.clone(),
        ended_at: 1_500,
        reason: EndCause::Remote,
    };
    // The end is recorded before the operation finishes; the handles stay
    // until both are written.
    assert_eq!(write(&binding, ended).await, DurableOutcome::Committed);
    assert_eq!(binding.live().legs.len(), 1);
    assert_eq!(
        binding
            .finish(&original, LegOutcome::Ended(EndCause::Remote))
            .await,
        DurableOutcome::Committed
    );
    assert_eq!(
        operation(&durable, &original).await.code,
        Some(FailureCode::ProviderFailed)
    );
    assert!(binding.live().legs.is_empty());
}

#[tokio::test]
async fn the_memory_fake_keeps_the_same_contract() {
    let fake = memory::MemoryTelephone::default();
    let original = OriginalId::new("op_4").unwrap();
    let call = CallId::new("call-4@connect").unwrap();
    assert_eq!(
        fake.write(&session(), &begun(&original, &call)),
        DurableOutcome::Refused
    );
    assert_eq!(
        fake.accept(intent(&original)).await.unwrap(),
        TelephoneAccept::New
    );
    assert_eq!(
        fake.write(&session(), &begun(&original, &call)),
        DurableOutcome::Committed
    );
    assert_eq!(
        fake.finish(&original, LegOutcome::Connected).await,
        DurableOutcome::Committed
    );
    assert_eq!(
        fake.finish(&original, LegOutcome::Connected).await,
        DurableOutcome::Refused
    );
    assert_eq!(
        fake.accept(intent(&original)).await.unwrap(),
        TelephoneAccept::Replay
    );
}

/// The runtime adapter finishes a connected leg's operation as soon as the
/// host reports it connected, while the leg's settlement and answer are
/// still queued on the ordered writer (found by the runtime hangup gate,
/// p3 round 7). They must still be recorded, and the end drops the handles.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_connected_finish_before_the_answer_keeps_the_call_writable() {
    let (_dir, binding, durable) = open();
    let original = OriginalId::new("op_2").unwrap();
    let call = CallId::new("call-2@connect").unwrap();
    binding.accept(intent(&original)).await.unwrap();
    assert_eq!(
        write(&binding, begun(&original, &call)).await,
        DurableOutcome::Committed
    );
    assert_eq!(
        binding.finish(&original, LegOutcome::Connected).await,
        DurableOutcome::Committed
    );
    let settled = Record::EffectSettled {
        effect: EffectId::new(call.as_str()).unwrap(),
        settlement: Settlement::Confirmed,
        provider_ref: call.clone(),
    };
    assert_eq!(write(&binding, settled).await, DurableOutcome::Committed);
    assert_eq!(
        write(&binding, answered(&original, &call)).await,
        DurableOutcome::Committed
    );
    let ended = Record::CallEnded {
        call_id: call.clone(),
        ended_at: 2_000,
        reason: EndCause::Remote,
    };
    assert_eq!(write(&binding, ended).await, DurableOutcome::Committed);
    assert_eq!(
        operation(&durable, &original).await.state,
        OperationState::Succeeded
    );
    assert!(binding.live().legs.is_empty());
    assert!(binding.live().calls.is_empty());
}
