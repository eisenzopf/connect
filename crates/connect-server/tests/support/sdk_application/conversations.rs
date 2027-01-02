//! `sdk::Client::list_conversations` against the real server.
use super::*;
use connect_protocol::conversations::{ListFilter, ListQuery};

fn page(cursor: Option<String>, limit: Option<u32>) -> ListQuery {
    ListQuery {
        filter: ListFilter::default(),
        cursor,
        limit,
    }
}

pub async fn run(f: &Fixture) {
    let reviews = f.client("reviews").await;
    let operator = f.client("operator").await;
    let first = f.room(&reviews, "list-room-1").await;
    let second = f.room(&reviews, "list-room-2").await;

    // conversation.list: one page for one call, the caller follows the cursor
    let one = ok(reviews
        .list_conversations(page(None, Some(1)), wait())
        .await);
    assert_eq!(one.conversations.len(), 1);
    let cursor = one.next_cursor.clone().expect("a second page");
    let two = reviews
        .list_conversations(page(Some(cursor), Some(1)), wait())
        .await
        .unwrap();
    assert_eq!(two.conversations.len(), 1);
    let mut listed = vec![
        one.conversations[0].id.clone(),
        two.conversations[0].id.clone(),
    ];
    listed.sort();
    let mut made = vec![
        first.id().as_str().to_owned(),
        second.id().as_str().to_owned(),
    ];
    made.sort();
    assert_eq!(listed, made);
    assert!(two.next_cursor.is_none());

    // Somebody outside both rooms is shown neither.
    let theirs = operator
        .list_conversations(page(None, None), wait())
        .await
        .unwrap();
    assert!(theirs.conversations.is_empty() && theirs.next_cursor.is_none());
    operator.close(wait()).await.unwrap();
    // Without the right to list.
    let limited = f.limited().await;
    refused(
        limited.list_conversations(page(None, None), wait()).await,
        FORBIDDEN_READ,
    );
    // Wrong input: the local shape check of the command's payload.
    unsent(
        reviews
            .list_conversations(page(None, Some(0)), wait())
            .await,
        ErrorKind::Validation,
        false,
    );
    refused(
        reviews
            .list_conversations(page(Some("not-a-cursor".into()), None), wait())
            .await,
        INVALID_READ,
    );
    // The command travels on the signed connection: a client without an
    // application part lists as well.
    let bare = f.client_without_application("reviews").await;
    let same = bare
        .list_conversations(page(None, None), wait())
        .await
        .unwrap();
    assert_eq!(same.conversations.len(), 2);
    for client in [bare, limited, reviews] {
        client.close(wait()).await.unwrap();
    }
}
