//! An End stopped between its private attempt and its settlement, then
//! recovered at restart after the guest was withdrawn.
use super::*;

/// The fault point after `end_attempt::issue` in connect-service.
const END_AFTER_ISSUE: &str = "session.end/after-issue";

/// Only a build with `fault-injection` contains the fault point at all.
#[test]
fn only_a_fault_injection_build_contains_the_end_fault_point() {
    let binary = std::fs::read(env!("CARGO_BIN_EXE_connect")).unwrap();
    let present = binary
        .windows(END_AFTER_ISSUE.len())
        .any(|w| w == END_AFTER_ISSUE.as_bytes());
    assert_eq!(present, cfg!(feature = "fault-injection"));
}

#[cfg(feature = "fault-injection")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_guest_withdrawn_before_a_recovered_end_cannot_read_it() {
    const ID: &str = "interrupted-end";
    let Room {
        mut f,
        cid,
        host,
        guest,
        guest_config,
        participants,
        ..
    } = room(guest_scope(), vec![]).await;
    let guest_pid = participants[&guest_config.identity_id].clone();
    let cursor = position(&f, &guest_config.credential, &cid).await;
    let observer_cursor = position(&f, &f.client.credential, &cid).await;
    // Resolve the removal target and revision from one consistent
    // snapshot before the held End takes its publication permit.
    let owner = sdk::Client::connect(f.client.clone(), "tnt_default".parse().unwrap())
        .await
        .unwrap();
    let room_handle = owner.conversation_by_id(cid.parse().unwrap());
    let snapshot = room_handle.refresh(options()).await.unwrap();
    let revision = snapshot.revision;
    let member = snapshot
        .participants
        .into_iter()
        .find(|p| p.id.as_str() == guest_pid && p.active)
        .unwrap();
    let (reached, held) = std::sync::mpsc::channel();
    connect_service::fault::arm(END_AFTER_ISSUE, ID, reached);
    let mut manager = http(&f, &f.client.credential).await;
    let ended_cid = cid.clone();
    let ending = tokio::spawn(async move {
        manager
            .session_command(end(&ended_cid, SESSION, ID, 1))
            .await
    });
    tokio::task::spawn_blocking(move || held.recv_timeout(Duration::from_secs(10)))
        .await
        .unwrap()
        .expect("the End reached the point after its attempt was committed");
    // Withdraw the guest while the End is held. The withdrawal may wait for
    // the End, so it is not awaited before the stop.
    let removing = {
        let removal = room_handle.participant_by_id(member.id.clone());
        tokio::spawn(async move {
            removal
                .remove(revision, mutation("withdraw-during-end"))
                .await?
                .wait(options())
                .await
                .map(|_| ())
        })
    };
    let removed = tokio::time::timeout(Duration::from_secs(5), removing).await;
    drop(guest);
    host.close();
    owner.close(options()).await.ok();
    f.server.shutdown().await.unwrap();
    // The held End never answered with a receipt.
    assert!(
        !matches!(ending.await.unwrap(), Ok(_)),
        "an End held before its settlement was answered as committed"
    );
    f.server = RunningCanonicalServer::start(f.config.clone())
        .await
        .unwrap();
    let mut owner_config = f.client.clone();
    owner_config.endpoint = f.server.address;
    let owner = sdk::Client::connect(owner_config, "tnt_default".parse().unwrap())
        .await
        .unwrap();
    let roster = owner
        .conversation_by_id(cid.parse().unwrap())
        .refresh(options())
        .await
        .unwrap()
        .participants;
    assert!(
        !roster
            .iter()
            .any(|p| p.id.as_str() == guest_pid && p.active),
        "the withdrawal did not commit before the stop (removal: {removed:?})"
    );
    // The restart settled the End: the observer reads exactly one.
    let observer = resume(&f, &f.client.credential, &cid, &observer_cursor).await;
    // The observer is the host, a current participant the End addresses.
    // Its read serves only deliveries addressed to it.
    let ends: Vec<_> = observer
        .iter()
        .filter(|e| matches!(e.data, JournalData::SessionEnded(_)))
        .collect();
    assert_eq!(ends.len(), 1, "one recovered End for the current host");
    assert_eq!(ends[0].session_id.as_deref(), Some(SESSION));
    // The withdrawn guest reads through the path every recipient uses, with
    // current authorization, and receives no frame for that End.
    let history = http(&f, &guest_config.credential)
        .await
        .subscribe_conversation(
            &cid,
            serde_json::from_value(json!({"after": &cursor, "live": false, "limit": 64})).unwrap(),
        )
        .await;
    assert!(
        matches!(&history, Err(ClientError::Application(e)) if e.code == "forbidden"),
        "a withdrawn recipient read its history: {:?}",
        history.map(|batch| batch
            .frames
            .iter()
            .map(|f| f.kind().to_owned())
            .collect::<Vec<_>>())
    );
    owner.close(options()).await.unwrap();
    f.server.shutdown().await.unwrap();
}
