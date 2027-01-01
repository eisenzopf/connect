//! TX-012 and TX-013: open, close, members.
use super::*;

async fn open(host: &Client, people: &[&str], id: &str) -> sdk::Result<Conversation> {
    Ok(host
        .create_conversation(
            people.iter().map(|id| id.parse().unwrap()).collect(),
            ConversationPolicy::Persistent,
            mutation(id),
        )
        .await?
        .wait(options())
        .await?
        .value)
}
async fn close(room: &Conversation, reason: &str, id: &str) -> sdk::Result<()> {
    room.close(
        ConversationCloseOptions {
            expected_revision: None,
            reason_code: Some(1000),
            reason: Some(reason.into()),
        },
        mutation(id),
    )
    .await?
    .wait(options())
    .await
    .map(drop)
}

/// Opening and closing cost one append each. Both answers are the same after a
/// restart, and an open Conversation that nobody uses costs nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn opening_and_closing_are_one_append_each_and_survive_a_restart() {
    let mut meter = Meter::start().await;
    let f = Fixture::with_native_end_scope("EdDSA", 16).await;
    let peer = f.peer.identity_id.clone();
    let config = device(&f, &f.client.identity_id, 31);
    let host = connect(&config).await;
    let _ = open(&host, &[&peer], "warm-up").await.unwrap();
    meter.calibrate(&f.server.store);
    let room = meter
        .step("TX-012/JRN-032 open", &[2], open(&host, &[&peer], "open"))
        .await
        .unwrap();
    let members = room.refresh(options()).await.unwrap().participants;
    let again = meter
        .step(
            "TX-012 replay of an open",
            &[],
            open(&host, &[&peer], "open"),
        )
        .await
        .unwrap();
    assert_eq!(again.id(), room.id());
    meter
        .step(
            "TX-012/JRN-034 idle",
            &[],
            tokio::time::sleep(Duration::from_secs(2)),
        )
        .await;

    host.close(options()).await.unwrap();
    let f = restart(f).await;
    let host = connect(&config).await;
    let again = meter
        .step(
            "TX-012 replay of an open after a restart",
            &[],
            open(&host, &[&peer], "open"),
        )
        .await
        .unwrap();
    assert_eq!(again.id(), room.id());
    let restored = again.refresh(options()).await.unwrap().participants;
    let key = |all: &[sdk::ParticipantSnapshot]| -> Vec<_> {
        all.iter()
            .map(|p| (p.id.as_str().to_owned(), p.membership_epoch))
            .collect()
    };
    assert_eq!(key(&restored), key(&members));
    let room = again;

    // Two live Sessions end with their Conversation.
    let guest = participant(&room, &peer).await;
    let mut sessions = Vec::new();
    for name in ["first-child", "second-child"] {
        sessions.push(
            room.invite(
                name.parse().unwrap(),
                vec![guest.clone()],
                SessionMedium::Voice,
                "conference".into(),
                capabilities(),
                mutation(&format!("{name}-invite")),
            )
            .await
            .unwrap()
            .wait(options())
            .await
            .unwrap()
            .value,
        );
    }
    let guest = connect(&device(&f, &peer, 32)).await;
    let theirs = guest.conversation_by_id(room.id().clone());
    let denied = meter
        .step(
            "TX-012 refusal of a close by a plain member",
            &[],
            close(&theirs, "finished", "their-close"),
        )
        .await;
    assert!(denied.is_err(), "a plain member closed the Conversation");
    meter
        .step(
            "TX-012/JRN-033+JRN-008+JRN-008 close with two invitations",
            // The close, the end of each call, and the closed Conversation.
            &[1, 1, 2, 1, 2, 2],
            close(&room, "finished", "close"),
        )
        .await
        .unwrap();
    let closed = room.refresh(options()).await.unwrap();
    assert!(closed.closed);
    meter
        .step(
            "TX-012 replay of a close",
            &[],
            close(&room, "finished", "close"),
        )
        .await
        .unwrap();
    refused(
        meter
            .step(
                "TX-012 same close, other reason",
                &[],
                close(&room, "another reason", "close"),
            )
            .await,
    );
    host.close(options()).await.unwrap();
    let f = restart(f).await;
    let host = connect(&config).await;
    let room = host.conversation_by_id(room.id().clone());
    meter
        .step(
            "TX-012 replay of a close after a restart",
            &[],
            close(&room, "finished", "close"),
        )
        .await
        .unwrap();
    f.server.shutdown().await.unwrap();
}

/// A member who is removed and comes back is a new appearance. The old
/// removal, asked again, touches neither the new one nor the journal.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn removal_and_return_are_one_append_each_and_an_old_removal_cannot_reach_the_return() {
    let mut meter = Meter::start().await;
    let f = Fixture::with_native_end_scope("EdDSA", 16).await;
    let peer = f.peer.identity_id.clone();
    let host_config = device(&f, &f.client.identity_id, 41);
    let host = connect(&host_config).await;
    let guest_config = device(&f, &peer, 42);
    let guest = connect(&guest_config).await;
    let room = open(&host, &[&peer], "members").await.unwrap();
    let old = participant(&room, &peer).await;
    let seen = guest.conversation_by_id(room.id().clone());
    let before = seen.refresh(options()).await.unwrap();
    let epoch = before
        .participants
        .iter()
        .find(|p| p.id == old)
        .unwrap()
        .membership_epoch;
    meter.calibrate(&f.server.store);
    let own = participant(&room, &f.client.identity_id).await;
    let denied = meter
        .step(
            "TX-013 refusal of a removal by a plain member",
            &[],
            async {
                seen.participant_by_id(own)
                    .remove(before.revision, mutation("their-removal"))
                    .await?
                    .wait(options())
                    .await
                    .map(drop)
            },
        )
        .await;
    assert!(denied.is_err(), "a plain member removed the owner");
    let remove = async |room: &Conversation| {
        room.participant_by_id(old.clone())
            .remove(before.revision, mutation("remove"))
            .await?
            .wait(options())
            .await
            .map(drop)
    };
    meter
        .step("TX-013/JRN-035 remove", &[2], remove(&room))
        .await
        .unwrap();
    assert!(
        seen.refresh(options()).await.is_err(),
        "a removed person still reads the Conversation"
    );
    meter
        .step("TX-013 replay of a removal", &[], remove(&room))
        .await
        .unwrap();
    host.close(options()).await.unwrap();
    guest.close(options()).await.unwrap();
    let f = restart(f).await;
    let host = connect(&host_config).await;
    let guest = connect(&guest_config).await;
    let room = host.conversation_by_id(room.id().clone());
    let seen = guest.conversation_by_id(room.id().clone());
    room.refresh(options()).await.unwrap();
    meter
        .step(
            "TX-013 replay of a removal after a restart",
            &[],
            remove(&room),
        )
        .await
        .unwrap();
    let now = room.refresh(options()).await.unwrap().revision;
    let returned = meter
        .step("TX-013/JRN-035 readmit", &[2], async {
            room.add_participant(
                peer.parse().unwrap(),
                IdentityKind::Human,
                "member".into(),
                now,
                mutation("readmit"),
            )
            .await?
            .wait(options())
            .await
        })
        .await
        .unwrap()
        .value;
    let fresh = returned.refresh(options()).await.unwrap();
    assert!(fresh.active && fresh.membership_epoch > epoch);
    refused(
        meter
            .step(
                "TX-013 refusal of the old removal after the return",
                &[],
                remove(&room),
            )
            .await,
    );
    let kept = returned.refresh(options()).await.unwrap();
    assert!(kept.active);
    assert_eq!(kept.membership_epoch, fresh.membership_epoch);
    seen.refresh(options()).await.unwrap();
    f.server.shutdown().await.unwrap();
}
