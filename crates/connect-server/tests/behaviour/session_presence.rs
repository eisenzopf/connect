//! D16: the roster records acceptance. ORCH-PRESENCE/joined and
//! last-connection report the public appearance independently.
use super::*;
use connect_protocol::events::JournalData;

/// A roster member can remain accepted after disconnect. Both people are
/// visible to this reader, so only a single public participant can be alone.
async fn roster(f: &Fixture, call: &Call, alone: Option<&str>) -> u64 {
    let entries = items(f, &call.cid).await;
    let mut appearances = 0;
    let mut peer_epoch = None;
    for item in entries {
        if let SnapshotItem::SessionParticipant(p) = item {
            if p.session_id != SID {
                continue;
            }
            appearances += 1;
            assert_eq!(p.state, "present");
            assert_eq!(p.alone, alone == Some(p.participant_id.as_str()));
            if p.participant_id == call.peer_pid {
                assert!(peer_epoch.replace(p.membership_epoch).is_none());
            } else {
                assert_eq!(p.participant_id, call.source_pid);
            }
        }
    }
    assert_eq!(appearances, 2);
    peer_epoch.expect("accepted peer remains in the roster")
}

#[derive(Debug, PartialEq)]
enum Change<'a> {
    Joined(&'a str),
    Left(&'a str),
}
use Change::{Joined, Left};

/// Read from the same cursor each time. Additional devices cannot produce
/// duplicate joins and re-entry needs its own immutable fact on the same SID.
async fn peer_history(f: &Fixture, call: &Call, cursor: &str, epoch: u64, expected: &[Change<'_>]) {
    let events = session_grace::events(f, &call.cid, cursor.into()).await;
    let mut seen = std::collections::BTreeSet::new();
    let mut changes = Vec::new();
    for event in &events {
        let (fact, member, session, change) = match event {
            JournalData::SessionParticipantJoined(v)
                if v.participant.participant_id == call.peer_pid =>
            {
                assert_eq!(v.participant.identity_id, f.peer.identity_id);
                (
                    &v.fact_id,
                    v.membership_epoch,
                    &v.session,
                    Joined(&v.via_connection),
                )
            }
            JournalData::SessionParticipantLeft(v) if v.participant_id == call.peer_pid => {
                (&v.fact_id, v.membership_epoch, &v.session, Left(&v.reason))
            }
            JournalData::SessionEnded(_) => panic!("disconnect ended the Session"),
            _ => continue,
        };
        assert_eq!(session.id, SID);
        assert_eq!(session.conversation_id, call.cid);
        assert_eq!(member, epoch);
        assert!(!fact.is_empty() && seen.insert(fact));
        changes.push(change);
    }
    assert_eq!(changes, expected);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_accepted_participant_without_a_device_is_not_present() {
    let f = start(30).await;
    let token = peer_token(&f);
    let call = invited_call(&f).await;
    let cursor = session_grace::position(&f, &call.cid).await;
    accept(&f, &call, &token).await;
    assert_eq!(session_view(&f, &call.cid).await.unwrap().state, "accepted");
    assert!(connections(&f, &call.cid).await.is_empty());
    let epoch = roster(&f, &call, None).await;
    let history = session_grace::events(&f, &call.cid, cursor).await;
    assert!(history.iter().any(|event| {
        matches!(event, JournalData::SessionControl(v) if v.id == SID && v.state == "accepted")
    }));
    assert!(!history.iter().any(|event| {
        matches!(
            event,
            JournalData::SessionParticipantJoined(_)
                | JournalData::SessionParticipantLeft(_)
                | JournalData::SessionStarted(_)
                | JournalData::SessionEnded(_)
        )
    }));
    // Positive control: the same accepted epoch becomes observable on real flow.
    let mut peer = CanonicalClient::open(peer_device(&f, 1)).await.unwrap();
    let cursor = session_grace::position(&f, &call.cid).await;
    connect_device(&mut peer, &call.cid, "peer-1").await;
    confirmed_flows(&f, &call, &["peer-1"]).await;
    assert_eq!(roster(&f, &call, Some(&call.peer_pid)).await, epoch);
    peer_history(&f, &call, &cursor, epoch, &[Joined("peer-1")]).await;
    peer.close();
    f.server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn presence_follows_connected_devices_and_only_the_last_device_leaving_counts() {
    let f = start(30).await;
    let token = peer_token(&f);
    let call = accepted_call(&f, &token).await;
    let epoch = roster(&f, &call, None).await;
    let cursor = session_grace::position(&f, &call.cid).await;
    let mut source = CanonicalClient::open(f.client.clone()).await.unwrap();
    let first = peer_device(&f, 1);
    let first_credential = first.credential.clone();
    let second = peer_device(&f, 2);
    let second_credential = second.credential.clone();
    let mut first = CanonicalClient::open(first).await.unwrap();
    let mut second = CanonicalClient::open(second).await.unwrap();
    connect_device(&mut first, &call.cid, "peer-1").await;
    connect_device(&mut source, &call.cid, "source-1").await;
    confirmed_flows(&f, &call, &["peer-1", "source-1"]).await;
    assert_eq!(session_view(&f, &call.cid).await.unwrap().state, "active");
    assert_eq!(roster(&f, &call, None).await, epoch);
    peer_history(&f, &call, &cursor, epoch, &[Joined("peer-1")]).await;

    connect_device(&mut second, &call.cid, "peer-2").await;
    confirmed_flows(&f, &call, &["peer-1", "peer-2", "source-1"]).await;
    peer_history(&f, &call, &cursor, epoch, &[Joined("peer-1")]).await;
    disconnect_device(&f, &mut first, &first_credential, &call.cid, "peer-1").await;
    confirmed_flows(&f, &call, &["peer-2", "source-1"]).await;
    assert_eq!(roster(&f, &call, None).await, epoch);
    peer_history(&f, &call, &cursor, epoch, &[Joined("peer-1")]).await;

    disconnect_device(&f, &mut second, &second_credential, &call.cid, "peer-2").await;
    confirmed_flows(&f, &call, &["source-1"]).await;
    assert_eq!(session_view(&f, &call.cid).await.unwrap().state, "active");
    assert_eq!(roster(&f, &call, Some(&call.source_pid)).await, epoch);
    let left = Left("all-connections-ended");
    peer_history(&f, &call, &cursor, epoch, &[Joined("peer-1"), left]).await;

    connect_device(&mut second, &call.cid, "peer-3").await;
    confirmed_flows(&f, &call, &["peer-3", "source-1"]).await;
    assert_eq!(roster(&f, &call, None).await, epoch);
    peer_history(
        &f,
        &call,
        &cursor,
        epoch,
        &[
            Joined("peer-1"),
            Left("all-connections-ended"),
            Joined("peer-3"),
        ],
    )
    .await;
    source.close();
    first.close();
    second.close();
    f.server.shutdown().await.unwrap();
}
