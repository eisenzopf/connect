//! D16: presence is tied to connected devices (orchestration/connect.yaml
//! ORCH-PRESENCE/joined, last-connection, leave). A participant who accepted
//! but has no device connected is not present; the first connected device
//! makes them present; only the end of their last device makes them leave.
use super::*;

/// FINDING at 8b1dfc93: an HTTP-only accept is reported `present` at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "D16 finding: accepted with no connected device is reported present"]
async fn an_accepted_participant_without_a_device_is_not_present() {
    let f = start(30).await;
    let token = peer_token(&f);
    let call = accepted_call(&f, &token).await;
    let state = appearance(&f, &call.cid, &call.peer_pid).await;
    assert!(
        state.is_some(),
        "the accepted participant must keep an appearance"
    );
    assert_ne!(
        state.as_deref(),
        Some("present"),
        "accepted with no connected device must not count as present"
    );
    f.server.shutdown().await.unwrap();
}

/// FINDING at 8b1dfc93: after the participant's last device ends its
/// connection the snapshot still reports them `present`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "D16 finding: a participant stays present after their last device leaves"]
async fn presence_follows_connected_devices_and_only_the_last_device_leaving_counts() {
    let f = start(30).await;
    let token = peer_token(&f);
    let call = accepted_call(&f, &token).await;
    let mut source = CanonicalClient::open(f.client.clone()).await.unwrap();
    let first = peer_device(&f, 1);
    let first_credential = first.credential.clone();
    let second = peer_device(&f, 2);
    let second_credential = second.credential.clone();
    let mut first = CanonicalClient::open(first).await.unwrap();
    let mut second = CanonicalClient::open(second).await.unwrap();
    connect_device(&mut first, &call.cid, "peer-1").await;
    connect_device(&mut source, &call.cid, "source-1").await;
    eventually(&f, &call.cid, Duration::from_secs(8), |v| {
        v.as_ref().is_some_and(|v| v.state == "active")
    })
    .await;
    assert_eq!(
        appearance(&f, &call.cid, &call.peer_pid).await.as_deref(),
        Some("present")
    );
    connect_device(&mut second, &call.cid, "peer-2").await;
    // One of two devices leaves: still present.
    disconnect_device(&f, &mut first, &first_credential, &call.cid, "peer-1").await;
    assert_eq!(
        appearance(&f, &call.cid, &call.peer_pid).await.as_deref(),
        Some("present")
    );
    // The last device leaves: no longer present; the Session continues.
    disconnect_device(&f, &mut second, &second_credential, &call.cid, "peer-2").await;
    let mut state = None;
    for _ in 0..40 {
        state = appearance(&f, &call.cid, &call.peer_pid).await;
        if state.as_deref() != Some("present") {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_ne!(state.as_deref(), Some("present"), "last device left");
    assert_eq!(session_view(&f, &call.cid).await.unwrap().state, "active");
    assert_eq!(
        appearance(&f, &call.cid, &call.source_pid).await.as_deref(),
        Some("present")
    );
    // A device rejoins: present again in the same Session.
    connect_device(&mut second, &call.cid, "peer-3").await;
    let mut state = None;
    for _ in 0..40 {
        state = appearance(&f, &call.cid, &call.peer_pid).await;
        if state.as_deref() == Some("present") {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(state.as_deref(), Some("present"));
    let _ = token;
    source.close();
    first.close();
    second.close();
    f.server.shutdown().await.unwrap();
}
