//! `sdk::Client::read_inbox` against the real server.
use super::*;
use connect_client::sdk::ReadInbox;

fn read(cursor: Option<String>, limit: u32, wait_ms: u32) -> ReadInbox {
    ReadInbox {
        cursor,
        limit,
        wait_ms,
    }
}

pub async fn run(f: &Fixture) {
    let reviews = f.client("reviews").await;
    let agent = f.client("agent").await;
    let limited = f.limited().await;
    let room = f.room(&reviews, "inbox-room").await;
    let participants = room.refresh(wait()).await.unwrap().participants;
    let everybody = sdk::NonEmpty {
        first: participants[0].id.clone(),
        rest: participants[1..].iter().map(|p| p.id.clone()).collect(),
    };
    for n in 0..2 {
        room.send(
            format!("inbox-message-{n}").parse().unwrap(),
            everybody.clone(),
            format!("for the inbox {n}"),
            change(&format!("inbox-send-{n}")),
        )
        .await
        .unwrap()
        .wait(wait())
        .await
        .unwrap();
    }

    // inbox.read: one page for one call, the caller follows the cursor
    let first = agent.read_inbox(read(None, 1, 0), wait()).await.unwrap();
    assert_eq!(first.events.len(), 1);
    let event = &first.events[0];
    assert_eq!(event.conversation_id, room.id().as_str());
    assert_eq!(
        event.message.as_ref().map(|m| m.body.as_str()),
        Some("for the inbox 0")
    );
    let cursor = first.cursor.clone().expect("a cursor to go on from");
    let second = agent
        .read_inbox(read(Some(cursor), 10, 0), wait())
        .await
        .unwrap();
    assert_eq!(
        second
            .events
            .iter()
            .filter_map(|e| e.message.as_ref().map(|m| m.body.as_str()))
            .collect::<Vec<_>>(),
        ["for the inbox 1"]
    );
    // The server holds the wait; an empty page comes back after it.
    let started = std::time::Instant::now();
    let empty = agent
        .read_inbox(read(second.cursor.clone(), 10, 300), wait())
        .await
        .unwrap();
    assert!(empty.events.is_empty());
    assert!(started.elapsed() >= std::time::Duration::from_millis(300));

    refused(
        limited.read_inbox(read(None, 1, 0), wait()).await,
        FORBIDDEN_READ,
    );
    refused(
        agent.read_inbox(read(None, 0, 0), wait()).await,
        INVALID_READ,
    );
    refused(
        agent
            .read_inbox(read(Some("not-a-cursor".into()), 1, 0), wait())
            .await,
        INVALID_READ,
    );
    // A wait the options cannot cover, or above five seconds, is never sent.
    unsent(
        agent.read_inbox(read(None, 1, 5_001), wait()).await,
        ErrorKind::Validation,
        false,
    );
    let short = sdk::RequestOptions::new(std::time::Duration::from_millis(200)).unwrap();
    unsent(
        agent.read_inbox(read(None, 1, 200), short).await,
        ErrorKind::Validation,
        false,
    );

    let bare = f.client_without_application("agent").await;
    unsent(
        bare.read_inbox(read(None, 1, 0), wait()).await,
        ErrorKind::Unsupported,
        false,
    );
    for client in [bare, limited, agent, reviews] {
        client.close(wait()).await.unwrap();
    }
}
