//! Delivery reports and receipt preferences of `sdk::Conversation` against the real server.
use super::*;
use connect_client::sdk::{DeliveryState, SetReceiptPreferences};

pub async fn run(f: &Fixture) {
    let reviews = f.client("reviews").await;
    let agent = f.client("agent").await;
    let operator = f.client("operator").await;
    let room = f.room(&reviews, "receipts-room").await;
    let shared = agent.conversation_by_id(room.id().clone());
    let outside = operator.conversation_by_id(room.id().clone());
    let message = say(&room, "receipts-message", "did it arrive").await;
    let other = say(&room, "receipts-other", "and this").await;

    // receipt-preferences.set
    let on = SetReceiptPreferences {
        delivery: true,
        read: false,
    };
    let set = shared
        .set_receipt_preferences(on, change("preferences-set"))
        .await
        .unwrap();
    assert_eq!(
        (set.conversation_id.as_str(), set.delivery, set.read),
        (room.id().as_str(), true, false)
    );
    assert_eq!(
        shared
            .set_receipt_preferences(on, change("preferences-set"))
            .await
            .unwrap(),
        set
    );
    refused(
        shared
            .set_receipt_preferences(
                SetReceiptPreferences {
                    delivery: false,
                    read: false,
                },
                change("preferences-set"),
            )
            .await,
        CONFLICT,
    );
    refused(
        outside
            .set_receipt_preferences(on, change("preferences-outside"))
            .await,
        FORBIDDEN,
    );
    refused(
        nowhere(&agent)
            .set_receipt_preferences(on, change("preferences-nowhere"))
            .await,
        FORBIDDEN,
    );

    // receipt-preferences.get
    assert_eq!(shared.receipt_preferences(wait()).await.unwrap(), set);
    refused(outside.receipt_preferences(wait()).await, FORBIDDEN_READ);
    refused(
        nowhere(&agent).receipt_preferences(wait()).await,
        FORBIDDEN_READ,
    );

    // message.delivered
    let reported = shared
        .report_delivered(message.clone(), change("delivered"))
        .await
        .unwrap();
    assert_eq!(
        (
            reported.conversation_id.as_str(),
            reported.message_id.as_str(),
            reported.participant_id.as_str(),
            reported.recorded
        ),
        (
            room.id().as_str(),
            message.as_str(),
            set.participant_id.as_str(),
            Some(DeliveryState::Delivered)
        )
    );
    assert_eq!(
        shared
            .report_delivered(message.clone(), change("delivered"))
            .await
            .unwrap(),
        reported
    );
    refused(
        shared
            .report_delivered(other.clone(), change("delivered"))
            .await,
        CONFLICT,
    );
    refused(
        outside
            .report_delivered(message.clone(), change("delivered-outside"))
            .await,
        FORBIDDEN,
    );
    refused(
        shared
            .report_delivered(
                "msg_nobody_sent".parse().unwrap(),
                change("delivered-wrong"),
            )
            .await,
        FORBIDDEN,
    );
    // The sender sees the report.
    let seen = room.receipts(message, wait()).await.unwrap();
    assert!(seen
        .iter()
        .any(|r| r.participant_id.as_str() == set.participant_id
            && r.state == DeliveryState::Delivered));

    let bare = f.client_without_application("agent").await;
    let bare_room = bare.conversation_by_id(room.id().clone());
    unsent(
        bare_room.receipt_preferences(wait()).await,
        ErrorKind::Unsupported,
        false,
    );
    unsent(
        bare_room
            .set_receipt_preferences(on, change("bare-preferences"))
            .await,
        ErrorKind::Unsupported,
        true,
    );
    unsent(
        bare_room
            .report_delivered(other, change("bare-delivered"))
            .await,
        ErrorKind::Unsupported,
        true,
    );
    for client in [bare, operator, agent, reviews] {
        client.close(wait()).await.unwrap();
    }
}
