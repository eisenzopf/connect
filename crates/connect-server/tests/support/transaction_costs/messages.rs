//! TX-014 and TX-015: messages, read reports, receipt preferences.
use super::*;
use connect_client::application::ApplicationOperation;
use connect_protocol::{
    receipts::{ClientReceiptState, DeliveryState, ReceiptPreferences},
    Operation, Outcome,
};

async fn send(
    room: &Conversation,
    to: &sdk::ParticipantId,
    name: &str,
    text: &str,
) -> sdk::Result<()> {
    room.send(
        name.parse().unwrap(),
        one(to.clone()),
        text.into(),
        mutation(&format!("{name}-send")),
    )
    .await?
    .wait(options())
    .await
    .map(drop)
}
async fn preferences(
    app: &mut ApplicationClient,
    room: &Conversation,
    id: &str,
    delivery: bool,
    read: bool,
) -> ReceiptPreferences {
    let operation = Operation::ReceiptPreferencesSet {
        request_id: id.into(),
        conversation_id: room.id().as_str().into(),
        delivery,
        read,
    };
    match app
        .execute(ApplicationOperation::try_from(operation).unwrap())
        .await
        .unwrap()
    {
        Outcome::ReceiptPreferences(value) => value,
        other => panic!("{other:?}"),
    }
}
async fn delivered(app: &mut ApplicationClient, room: &Conversation, message: &str, id: &str) {
    let operation = Operation::MessageReceipt {
        request_id: id.into(),
        conversation_id: room.id().as_str().into(),
        message_id: message.into(),
        state: ClientReceiptState::Delivered,
    };
    app.execute(ApplicationOperation::try_from(operation).unwrap())
        .await
        .unwrap();
}
async fn read(room: &Conversation, message: &str, id: &str, at: &str) -> Option<DeliveryState> {
    room.report_read(message.parse().unwrap(), at.into(), mutation(id))
        .await
        .unwrap()
        .wait(options())
        .await
        .unwrap()
        .value
        .recorded
}
async fn texts(room: &Conversation) -> String {
    let page = room
        .history(MessageHistoryQuery::default(), options())
        .await
        .unwrap();
    page.messages
        .iter()
        .map(|m| m.payload.to_string())
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_message_and_each_report_are_one_append_and_repeats_are_none() {
    let mut meter = Meter::start().await;
    let f = Fixture::with_native_end_scope("EdDSA", 16).await;
    let peer = f.peer.identity_id.clone();
    let late = person(&f, "late");
    let host_config = device(&f, &f.client.identity_id, 51);
    let guest_config = device(&f, &peer, 52);
    let host = connect(&host_config).await;
    let guest = connect(&guest_config).await;
    let newcomer = connect(&device(&f, &late, 53)).await;
    let room = host
        .create_conversation(
            vec![peer.parse().unwrap()],
            ConversationPolicy::Persistent,
            mutation("messages"),
        )
        .await
        .unwrap()
        .wait(options())
        .await
        .unwrap()
        .value;
    let from = participant(&room, &f.client.identity_id).await;
    let to = participant(&room, &peer).await;
    let seen = guest.conversation_by_id(room.id().clone());
    let mut app = application(&f, &guest_config.credential).await;
    meter.calibrate(&f.server.store);

    meter
        .step(
            "TX-014/JRN-037 send",
            &[2],
            send(&room, &to, "first", "the first secret"),
        )
        .await
        .unwrap();
    meter
        .step(
            "TX-014 replay of a send",
            &[],
            send(&room, &to, "first", "the first secret"),
        )
        .await
        .unwrap();
    refused(
        meter
            .step(
                "TX-014 same send, other text",
                &[],
                send(&room, &to, "first", "something else"),
            )
            .await,
    );

    // Reports of the recipient, with read reports switched off, on and off.
    let at = chrono::Utc::now().to_rfc3339();
    meter
        .step(
            "TX-015/JRN-038 delivered",
            &[2],
            delivered(&mut app, &seen, "first", "delivered"),
        )
        .await;
    meter
        .step(
            "TX-015/JRN-040 same delivered report",
            &[],
            delivered(&mut app, &seen, "first", "delivered"),
        )
        .await;
    let hidden = meter
        .step(
            "TX-015/JRN-039 read while read reports are off",
            &[1],
            read(&seen, "first", "read-off", &at),
        )
        .await;
    assert_ne!(hidden, Some(DeliveryState::Read));
    let on = meter
        .step(
            "TX-015/JRN-039 switch read reports on",
            &[1],
            preferences(&mut app, &seen, "read-on", true, true),
        )
        .await;
    assert!(on.read);
    let told = meter
        .step(
            "TX-015/JRN-038 read",
            &[2],
            read(&seen, "first", "read-1", &at),
        )
        .await;
    assert_eq!(told, Some(DeliveryState::Read));
    let told = meter
        .step(
            "TX-015/JRN-040 same read report",
            &[],
            read(&seen, "first", "read-1", &at),
        )
        .await;
    assert_eq!(told, Some(DeliveryState::Read));
    // A delivery report that arrives after the read takes nothing back.
    meter
        .step(
            "TX-015/JRN-039 late delivered report",
            &[1],
            delivered(&mut app, &seen, "first", "delivered-late"),
        )
        .await;
    let told = meter
        .step(
            "TX-015/JRN-039 second read report",
            &[1],
            read(&seen, "first", "read-2", &at),
        )
        .await;
    assert_eq!(told, Some(DeliveryState::Read));

    // Somebody outside can neither send nor report.
    let outside = newcomer.conversation_by_id(room.id().clone());
    let denied = meter
        .step(
            "TX-014 refusal of an outsider's message",
            &[],
            send(&outside, &to, "outside", "let me in"),
        )
        .await;
    assert!(denied.is_err(), "an outsider sent a message");
    let denied = meter
        .step("TX-015 refusal of an outsider's read report", &[], async {
            outside
                .report_read("first".parse().unwrap(), at.clone(), mutation("read-out"))
                .await?
                .wait(options())
                .await
                .map(drop)
        })
        .await;
    assert!(denied.is_err(), "an outsider reported a message as read");

    // Somebody joins later. A private answer shows them nothing.
    let now = room.refresh(options()).await.unwrap().revision;
    room.add_participant(
        late.parse().unwrap(),
        IdentityKind::Human,
        "member".into(),
        now,
        mutation("late-joins"),
    )
    .await
    .unwrap()
    .wait(options())
    .await
    .unwrap();
    meter
        .step(
            "TX-014/JRN-037 private answer beside a new member",
            &[2],
            send(&seen, &from, "second", "the second secret"),
        )
        .await
        .unwrap();
    let theirs = newcomer.conversation_by_id(room.id().clone());
    let shown = texts(&theirs).await;
    assert!(!shown.contains("secret"), "{shown}");
    let shown = texts(&room).await;
    assert!(shown.contains("the first secret") && shown.contains("the second secret"));
    meter
        .step(
            "TX-014 replay with a new member",
            &[],
            send(&room, &to, "first", "the first secret"),
        )
        .await
        .unwrap();
    assert!(!texts(&theirs).await.contains("secret"));

    host.close(options()).await.unwrap();
    guest.close(options()).await.unwrap();
    newcomer.close(options()).await.unwrap();
    drop(app);
    let f = restart(f).await;
    let host = connect(&host_config).await;
    let guest = connect(&guest_config).await;
    let room = host.conversation_by_id(room.id().clone());
    let seen = guest.conversation_by_id(room.id().clone());
    meter
        .step(
            "TX-014 replay of a send after a restart",
            &[],
            send(&room, &to, "first", "the first secret"),
        )
        .await
        .unwrap();
    let told = meter
        .step(
            "TX-015/JRN-040 same read report after a restart",
            &[],
            read(&seen, "first", "read-1", &at),
        )
        .await;
    assert_eq!(told, Some(DeliveryState::Read));
    f.server.shutdown().await.unwrap();
}
