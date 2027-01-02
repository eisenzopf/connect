//! The two context functions of `sdk::Conversation` against the real server.
use super::*;
use connect_client::sdk::ContextDeliveries;

pub async fn run(f: &Fixture) {
    let reviews = f.client("reviews").await;
    let operator = f.client("operator").await;
    let room = f.room(&reviews, "context-room").await;
    let outside = operator.conversation_by_id(room.id().clone());
    let participants = room.refresh(wait()).await.unwrap().participants;
    let everybody = sdk::NonEmpty {
        first: participants[0].id.clone(),
        rest: participants[1..].iter().map(|p| p.id.clone()).collect(),
    };
    for (n, text) in ["first source", "second source", "third source"]
        .iter()
        .enumerate()
    {
        room.send(
            format!("context-message-{n}").parse().unwrap(),
            everybody.clone(),
            (*text).into(),
            change(&format!("context-send-{n}")),
        )
        .await
        .unwrap()
        .wait(wait())
        .await
        .unwrap();
    }

    // context.view
    let view = room.context_view(2, wait()).await.unwrap();
    assert_eq!(view.conversation_id, room.id().as_str());
    assert_eq!(
        view.items
            .iter()
            .map(|i| i.body.as_str())
            .collect::<Vec<_>>(),
        ["second source", "third source"]
    );
    assert_eq!(view.omitted, 1);
    assert!(view.items.iter().all(|i| i.kind == "message"));
    refused(outside.context_view(2, wait()).await, FORBIDDEN_READ);
    refused(room.context_view(0, wait()).await, INVALID_READ);

    // context.deliveries: nothing was delivered to a provider in this room
    let page = room
        .context_deliveries(
            ContextDeliveries {
                before: None,
                limit: 10,
            },
            wait(),
        )
        .await
        .unwrap();
    assert!(page.deliveries.is_empty() && page.next.is_none());
    refused(
        outside
            .context_deliveries(
                ContextDeliveries {
                    before: None,
                    limit: 10,
                },
                wait(),
            )
            .await,
        FORBIDDEN_READ,
    );
    refused(
        room.context_deliveries(
            ContextDeliveries {
                before: None,
                limit: 0,
            },
            wait(),
        )
        .await,
        INVALID_READ,
    );
    refused(
        room.context_deliveries(
            ContextDeliveries {
                before: Some("not-a-cursor".into()),
                limit: 10,
            },
            wait(),
        )
        .await,
        INVALID_READ,
    );

    let bare = f.client_without_application("reviews").await;
    let bare_room = bare.conversation_by_id(room.id().clone());
    unsent(
        bare_room.context_view(2, wait()).await,
        ErrorKind::Unsupported,
        false,
    );
    unsent(
        bare_room
            .context_deliveries(
                ContextDeliveries {
                    before: None,
                    limit: 10,
                },
                wait(),
            )
            .await,
        ErrorKind::Unsupported,
        false,
    );
    for client in [bare, operator, reviews] {
        client.close(wait()).await.unwrap();
    }
}
