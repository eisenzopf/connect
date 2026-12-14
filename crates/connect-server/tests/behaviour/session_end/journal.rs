//! Exact authorized event history, independent of the live notification stream.
use super::*;

pub(super) async fn snapshot(
    f: &Fixture,
    token: &str,
    cid: &str,
) -> rvoip_uctp::v2::payloads::ConversationSnapshot {
    let snapshot = http(f, token)
        .await
        .conversation_snapshot(cid, serde_json::from_value(json!({"limit":100})).unwrap())
        .await
        .unwrap();
    assert!(!snapshot.has_more && !snapshot.cursor.is_empty());
    snapshot
}
pub(super) async fn position(f: &Fixture, token: &str, cid: &str) -> String {
    snapshot(f, token, cid).await.cursor
}

pub(super) async fn resume(f: &Fixture, token: &str, cid: &str, after: &str) -> Vec<JournalEvent> {
    let batch = http(f, token)
        .await
        .subscribe_conversation(
            cid,
            serde_json::from_value(json!({
                "after": after, "live":false, "limit":64
            }))
            .unwrap(),
        )
        .await
        .unwrap();
    let ack = batch.ack().unwrap().details.as_ref().unwrap();
    assert_eq!(ack["has_more"], false);
    assert_eq!(ack["resync_required"], false);
    batch
        .frames
        .iter()
        .filter(|frame| frame.kind() == "conversation.event")
        .map(|frame| {
            let data = &frame.original()["payload"];
            let event: JournalEvent = serde_json::from_value(data["data"].clone()).unwrap();
            assert_eq!(event.conversation_id, cid);
            assert!(!event.event_id.is_empty());
            assert_eq!(data["event_id"], event.event_id);
            assert_eq!(data["cursor"], event.cursor);
            event
        })
        .collect()
}

pub(super) fn only_end(
    events: &[JournalEvent],
    sid: &str,
    operation: Option<&str>,
    participant: &str,
    epoch: u64,
    topology: u64,
) -> JournalEvent {
    let ended = events
        .iter()
        .filter(|e| matches!(&e.data, JournalData::SessionEnded(_)))
        .collect::<Vec<_>>();
    assert_eq!(
        ended.len(),
        1,
        "exactly one terminal fact in this Conversation since the checkpoint"
    );
    let event = ended[0];
    let JournalData::SessionEnded(fact) = &event.data else {
        unreachable!()
    };
    assert_eq!(event.session_id.as_deref(), Some(sid));
    assert!(event.connection_id.is_none());
    assert_eq!(event.operation_id.as_deref(), operation);
    assert_eq!(fact.session.conversation_id, event.conversation_id);
    assert_eq!(fact.session.id, sid);
    assert_eq!(fact.session.state, "ended");
    assert_eq!(fact.session.topology_revision, topology);
    assert_eq!(fact.session.ended_reason.as_deref(), Some("finished"));
    assert_eq!(fact.by_participant.as_deref(), Some(participant));
    assert_eq!(fact.by_membership_epoch, Some(epoch));
    assert_eq!(fact.reason_code, 200);
    assert_eq!(fact.reason, "finished");
    assert!(fact.ended_at > 0);
    event.clone()
}
