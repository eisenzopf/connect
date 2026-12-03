//! A held effect stays under the original operation while independent control
//! decisions and effects progress. Every ordering barrier is explicit.
use super::*;
use connect_orchestration::{production_model, EventId, State, Value, Values};
use std::time::Duration;

const OBSERVATION_TIMEOUT: Duration = Duration::from_secs(5);

fn ready_handoff() -> State {
    production_model()
        .state_with(
            [
                ("Conversation.lifecycle".into(), "open".into()),
                ("Participant.membership".into(), "active".into()),
                ("Session.engagement".into(), "active".into()),
                ("Connection.selection".into(), "preparing".into()),
                ("Connection.transport".into(), "usable".into()),
                ("Operation.notice".into(), "reserved".into()),
            ]
            .into(),
        )
        .unwrap()
}

/// The owner receives independently resolved facts for each Session. Both
/// Sessions use audio and video; their custody, streams and decoder differ.
fn assertions(session: &str) -> (Values, Values) {
    let custody = Value::Token(format!("{session}/move/original"));
    let binding = Value::Token(format!("{session}/candidate/source2/decoder3"));
    let publication = Value::Token(format!("{session}/publication2"));
    let tracks = Value::TokenSet(vec![
        format!("{session}/mic@2"),
        format!("{session}/video@3"),
    ]);
    let facts = [
        ("currentAuthority".into(), Value::Bool(true)),
        ("allowedOverlap".into(), Value::Bool(true)),
        ("targetAuthorized".into(), Value::Bool(true)),
        ("revision".into(), Value::U64(7)),
        ("prepareDeadline".into(), Value::U64(1000)),
        ("noticeDeadline".into(), Value::U64(1000)),
        ("requiredTracks".into(), tracks.clone()),
        ("custody".into(), custody.clone()),
        ("binding".into(), binding.clone()),
        ("publication".into(), publication.clone()),
    ]
    .into();
    let inputs = [
        ("readyTracks".into(), tracks),
        ("revision".into(), Value::U64(7)),
        ("now".into(), Value::U64(100)),
        ("appliedWitness".into(), Value::Bool(true)),
        ("custody".into(), custody),
        ("binding".into(), binding),
        ("publication".into(), publication),
    ]
    .into();
    (facts, inputs)
}

fn event_input(event: &str, inputs: &Values) -> Values {
    production_model()
        .event_fields(event)
        .unwrap()
        .map(|field| (field.to_owned(), inputs[field].clone()))
        .collect()
}

use connect_orchestration::Effect;
use effects::{EffectExecutor, EffectOutcome, EffectTicket, OriginalEffect};
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};
use tokio::{
    sync::Notify,
    time::{timeout, Instant},
};

fn handoff_footprint(session: &str, record: &str) -> Footprint {
    Footprint::new()
        .read("Conversation.lifecycle", "shared-conversation")
        .read("Session.engagement", session)
        .write("Connection.selection", session)
        .write("Connection.transport", session)
        .write("Operation.notice", record)
}

fn original(record: &str, effect: Effect) -> OriginalEffect {
    OriginalEffect::new(record, effect.id(), "original-attempt-1")
}

async fn applied(effect: Effect, _: OriginalEffect) -> EffectOutcome {
    EffectOutcome::Applied(format!("applied/{}", effect.id()))
}

async fn deliver(
    lease: &ControlOperation,
    after: Option<&EffectTicket>,
    name: &str,
    id: &str,
    facts: &Values,
    inputs: &Values,
    expected: &[Effect],
) -> Vec<EffectTicket> {
    let planned: Vec<_> = expected.iter().map(|e| (*e, original(id, *e))).collect();
    let event = EventId::parse(name).unwrap();
    let args = event_input(name, inputs);
    let turn = match after {
        Some(ticket) => {
            lease
                .turn_after(ticket, event, &args, facts, &planned, applied)
                .await
        }
        None => lease.turn(event, &args, facts, &planned, applied).await,
    }
    .unwrap();
    assert_eq!(
        turn.decision.effects.as_slice(),
        expected,
        "unexpected effects for {name}"
    );
    assert!(matches!(
        turn.decision.outcome,
        connect_orchestration::Outcome::Transition(_)
    ));
    assert_eq!(turn.tickets.len(), planned.len());
    for ((effect, original), ticket) in planned.into_iter().zip(&turn.tickets) {
        let receipt = if effect == Effect::CoreCompareAndPublishOriginal {
            ticket.completion().await
        } else {
            lease.settle(ticket).await.unwrap()
        };
        assert_eq!(receipt.original, original);
        assert_eq!(receipt.effect, effect);
        assert_eq!(
            receipt.outcome,
            EffectOutcome::Applied(format!("applied/{}", effect.id()))
        );
    }
    turn.tickets
}

async fn finish_presentation(
    lease: &ControlOperation,
    cut: &EffectTicket,
    id: &str,
    facts: &Values,
    inputs: &Values,
) {
    deliver(
        lease,
        Some(cut),
        "physical-publication",
        id,
        facts,
        inputs,
        &[
            Effect::NotifyOriginalPublication,
            Effect::JournalSettleOriginalCut,
        ],
    )
    .await;
    assert_eq!(
        lease.state().await.unwrap().get("Connection.selection"),
        Some("draining")
    );
    deliver(lease, None, "publication-receipt", id, facts, inputs, &[]).await;
    assert_eq!(
        lease.state().await.unwrap().get("Connection.selection"),
        Some("draining")
    );
    deliver(
        lease,
        None,
        "move.presented",
        id,
        facts,
        inputs,
        &[Effect::AdapterRetireOldReceiver],
    )
    .await;
    assert_eq!(
        lease.state().await.unwrap().get("Connection.selection"),
        Some("successor")
    );
}

#[tokio::test]
async fn held_publication_cannot_block_a_second_handoff_in_same_conversation() {
    independent_handoffs("conversation-1").await;
}

#[tokio::test]
async fn held_publication_cannot_block_a_handoff_in_another_conversation() {
    independent_handoffs("conversation-2").await;
}

async fn independent_handoffs(second_conversation: &str) {
    let owners = ControlOwners::new(4, 4, EffectExecutor::new(8, 2, 4));
    let first = owners.conversation("tenant-1", "conversation-1").unwrap();
    let second = owners
        .conversation("tenant-1", second_conversation)
        .unwrap();
    exercise_independent_handoffs(first, second).await;
}

#[tokio::test]
async fn stalled_session_owner_does_not_block_handoff_in_sibling_session() {
    let owners = ControlOwners::new(4, 4, EffectExecutor::new(8, 2, 4));
    let session_owner = |id: &str| {
        owners
            .scoped_owner(
                "tenant-1",
                super::ControlScope::Session {
                    conversation: "conversation-1".into(),
                    session: id.into(),
                    incarnation: "live".into(),
                },
            )
            .unwrap()
    };
    exercise_independent_handoffs(session_owner("session-a"), session_owner("session-b")).await;
}

async fn exercise_independent_handoffs(
    first: Arc<super::ConversationOwner>,
    second: Arc<super::ConversationOwner>,
) {
    let deadline = Instant::now() + Duration::from_secs(30);
    let a = first
        .reserve(
            "move-a",
            handoff_footprint("session-a", "move-a"),
            ready_handoff(),
            deadline,
        )
        .await
        .unwrap();
    let (a_facts, a_inputs) = assertions("session-a");
    let (b_facts, b_inputs) = assertions("session-b");
    let cut = Effect::CoreCompareAndPublishOriginal;
    let cut_identity = original("move-a", cut);

    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let calls = Arc::new(AtomicUsize::new(0));
    let hold = {
        let entered = entered.clone();
        let release = release.clone();
        let calls = calls.clone();
        move |effect: Effect, id: OriginalEffect| {
            let entered = entered.clone();
            let release = release.clone();
            let calls = calls.clone();
            async move {
                assert_eq!(effect, cut);
                assert_eq!(id, original("move-a", cut));
                calls.fetch_add(1, Ordering::SeqCst);
                entered.notify_one();
                release.notified().await;
                EffectOutcome::Applied("physical-a".into())
            }
        }
    };
    let a_turn = timeout(
        OBSERVATION_TIMEOUT,
        a.turn(
            EventId::parse("move.publish-request").unwrap(),
            &event_input("move.publish-request", &a_inputs),
            &a_facts,
            &[(cut, cut_identity.clone())],
            hold,
        ),
    )
    .await
    .expect("A's turn waited for its own asynchronous effect")
    .unwrap();
    assert_eq!(a_turn.tickets.len(), 1);
    let a_ticket = &a_turn.tickets[0];
    assert_eq!(a_ticket.original(), &cut_identity);
    timeout(OBSERVATION_TIMEOUT, entered.notified())
        .await
        .expect("A's worker never entered");

    let event = EventId::parse("physical-publication").unwrap();
    let publication_args = event_input("physical-publication", &a_inputs);
    let notices = [
        Effect::NotifyOriginalPublication,
        Effect::JournalSettleOriginalCut,
    ]
    .map(|effect| (effect, original("move-a", effect)));
    // Poll the normal completion entry through its first Pending before B begins.
    // Keeping this waiter alive catches an owner lock retained across an await.
    let mut waiting = Box::pin(a.turn_after(
        a_ticket,
        event,
        &publication_args,
        &a_facts,
        &notices,
        applied,
    ));
    std::future::poll_fn(|cx| {
        use std::future::Future;
        assert!(waiting.as_mut().poll(cx).is_pending());
        std::task::Poll::Ready(())
    })
    .await;

    // This future must finish while the sole sender of A's release is here.
    // No relative sleeps or scheduler timing choose the successful ordering.
    timeout(OBSERVATION_TIMEOUT, async {
        assert_eq!(
            a.state().await.unwrap().get("Connection.selection"),
            Some("publishPending")
        );
        assert!(
            a.turn(event, &publication_args, &a_facts, &notices, applied)
                .await
                .is_err(),
            "caller-supplied appliedWitness must never publish before A's worker returns"
        );
        let b = second
            .reserve(
                "move-b",
                handoff_footprint("session-b", "move-b"),
                ready_handoff(),
                deadline,
            )
            .await
            .unwrap();
        let cuts = deliver(
            &b,
            None,
            "move.publish-request",
            "move-b",
            &b_facts,
            &b_inputs,
            &[cut],
        )
        .await;
        assert!(
            a.turn_after(
                &cuts[0],
                event,
                &publication_args,
                &a_facts,
                &notices,
                applied
            )
            .await
            .is_err(),
            "B's applied witness cannot publish A's route"
        );
        finish_presentation(&b, &cuts[0], "move-b", &b_facts, &b_inputs).await;
        b.finish().await.unwrap();
        assert_eq!(
            a.state().await.unwrap().get("Connection.selection"),
            Some("publishPending")
        );
    })
    .await
    .expect("B did not finish with A's publication held");
    drop(waiting); // original ticket survives the interrupted observer
    release.notify_one();

    let receipt = timeout(OBSERVATION_TIMEOUT, a_ticket.completion())
        .await
        .unwrap();
    assert_eq!(receipt.original, cut_identity);
    assert_eq!(receipt.effect, cut);
    assert_eq!(receipt.outcome, EffectOutcome::Applied("physical-a".into()));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let mut wrong_facts = a_facts.clone();
    let mut wrong_args = event_input("physical-publication", &a_inputs);
    let foreign = Value::Token("foreign-route/decoder".into());
    wrong_args.insert("binding".into(), foreign.clone());
    wrong_facts.insert("binding".into(), foreign);
    let notices = [
        Effect::NotifyOriginalPublication,
        Effect::JournalSettleOriginalCut,
    ]
    .map(|effect| (effect, original("move-a", effect)));
    assert!(matches!(
        a.turn_after(
            a_ticket,
            EventId::parse("physical-publication").unwrap(),
            &wrong_args,
            &wrong_facts,
            &notices,
            applied
        )
        .await,
        Err(OwnerError::Stale)
    ));
    finish_presentation(&a, a_ticket, "move-a", &a_facts, &a_inputs).await;
    a.finish().await.unwrap();
    assert!(
        a.state().await.is_err(),
        "retired handle retained the footprint"
    );
    let replacement = first
        .reserve(
            "move-c",
            handoff_footprint("session-a", "move-c"),
            ready_handoff(),
            deadline,
        )
        .await
        .unwrap();
    replacement.finish().await.unwrap();
}

#[tokio::test]
async fn overlapping_writers_and_replayed_original_do_not_acquire_a_second_lease() {
    let owners = ControlOwners::new(2, 4, EffectExecutor::new(2, 1, 2));
    let owner = owners.conversation("tenant-1", "conversation-1").unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    let first = owner
        .reserve(
            "move-a",
            handoff_footprint("session-a", "move-a"),
            ready_handoff(),
            deadline,
        )
        .await
        .unwrap();
    assert!(matches!(
        owner
            .reserve(
                "move-a",
                handoff_footprint("session-a", "move-a"),
                ready_handoff(),
                deadline
            )
            .await,
        Err(OwnerError::Duplicate)
    ));
    assert!(matches!(
        owner
            .reserve(
                "competing",
                handoff_footprint("session-a", "competing"),
                ready_handoff(),
                deadline
            )
            .await,
        Err(OwnerError::Conflict)
    ));
    first.finish().await.unwrap();
    assert!(first.state().await.is_err());
    owner
        .reserve(
            "competing",
            handoff_footprint("session-a", "competing"),
            ready_handoff(),
            deadline,
        )
        .await
        .unwrap()
        .finish()
        .await
        .unwrap();
}
