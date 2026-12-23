//! The first actual two-way media triggers two join hints and one start.
//! All three may interleave with the keepalive. The receipt for that
//! request is still mandatory. A separate authorized replay supplies epochs
//! which are present only on journal facts, never on the live hints.
use super::*;
use connect_protocol::events::{JournalData, JournalEvent};
use std::collections::BTreeSet;

pub(super) async fn position(room: &Room) -> String {
    let before = http(&room.f, &room.f.client.credential)
        .await
        .conversation_snapshot(&room.cid, serde_json::from_value(json!({})).unwrap())
        .await
        .unwrap();
    assert!(!before.has_more && !before.cursor.is_empty());
    before.cursor
}

pub(super) struct Barrier {
    cid: String,
    request: String,
    receiver: String,
    acknowledged: bool,
    observed: BTreeMap<String, Value>,
}

impl Barrier {
    pub(super) fn new(cid: &str, receiver: &str, request: String) -> Self {
        assert!(!request.is_empty());
        Self {
            cid: cid.into(),
            request,
            receiver: receiver.into(),
            acknowledged: false,
            observed: BTreeMap::new(),
        }
    }

    pub(super) fn observe(&mut self, wire: &Value) -> Result<bool, &'static str> {
        if matches!(
            wire["type"].as_str(),
            Some("connection.ready" | "stream.opened" | "stream.closed" | "connection.quality")
        ) {
            if wire["cid"] != self.cid
                || wire["sid"] != SESSION
                || wire["connid"] != self.receiver
                || wire.get("operation_id").is_some()
                || wire.get("in_reply_to").is_some()
            {
                return Err("lifecycle event for another receiver");
            }
            return Ok(false);
        }
        if wire.get("operation_id").is_some() || wire.get("connid").is_some() {
            return Err("unexpected operation or physical scope");
        }
        if wire["type"] == "ack" {
            if self.acknowledged
                || wire["in_reply_to"] != self.request
                || wire.get("cid").is_some()
                || wire.get("sid").is_some()
            {
                return Err("unrelated or duplicate keepalive ACK");
            }
            self.acknowledged = true;
        } else {
            if wire["cid"] != self.cid
                || wire["sid"] != SESSION
                || wire.get("in_reply_to").is_some()
            {
                return Err("unrelated or correlated Session hint");
            }
            let key = match wire["type"].as_str() {
                Some("session.started") => "start",
                Some("session.participant.joined") => {
                    match wire["payload"]["via_connection"].as_str() {
                        Some(connection @ ("host-conn" | "guest-conn")) => connection,
                        _ => return Err("unexpected connection"),
                    }
                }
                _ => return Err("unexpected control while awaiting Session start"),
            };
            if self.observed.contains_key(key) {
                return Err("duplicate Session fact");
            }
            self.observed.insert(key.into(), wire["payload"].clone());
        }
        Ok(self.acknowledged && self.observed.len() == 3)
    }

    pub(super) async fn confirm(mut self, room: &Room, after: String) {
        assert!(self.acknowledged && self.observed.len() == 3);
        let replay = http(&room.f, &room.f.client.credential)
            .await
            .subscribe_conversation(
                &room.cid,
                serde_json::from_value(json!({"after":after,"live":false})).unwrap(),
            )
            .await
            .unwrap();
        let ack = replay.ack().unwrap().details.as_ref().unwrap();
        assert_eq!(ack["has_more"], false);
        assert_eq!(ack["resync_required"], false);
        let caller = |id: &str| match id {
            "host-conn" => &room.f.client.identity_id,
            "guest-conn" => &room.guest_config.identity_id,
            _ => panic!("wrong physical connection {id}"),
        };
        for frame in replay
            .frames
            .iter()
            .filter(|f| f.kind() == "conversation.event")
        {
            let event: JournalEvent =
                serde_json::from_value(frame.original()["payload"]["data"].clone()).unwrap();
            assert_eq!(event.conversation_id, self.cid);
            match event.data {
                JournalData::SessionParticipantJoined(fact) => {
                    assert_eq!(event.source.correlation_id, event.event_id);
                    assert_eq!(fact.session.id, SESSION);
                    assert_eq!(fact.session.conversation_id, self.cid);
                    assert_eq!(event.session_id.as_deref(), Some(SESSION));
                    assert_eq!(
                        fact.membership_epoch, 1,
                        "only the initial member was invited"
                    );
                    let identity = caller(&fact.via_connection);
                    let p = fact.participant;
                    assert_eq!(&p.identity_id, identity);
                    assert_eq!(p.participant_id, room.participants[identity]);
                    let mut participant = serde_json::to_value(&p).unwrap();
                    participant["joined_at"] =
                        json!(chrono::DateTime::from_timestamp(p.joined_at, 0).unwrap());
                    let expected =
                        json!({"participant":participant,"via_connection":fact.via_connection});
                    assert_eq!(self.observed.remove(&fact.via_connection), Some(expected));
                }
                JournalData::SessionStarted(fact) => {
                    assert_eq!(event.source.correlation_id, SESSION);
                    assert_eq!(fact.session.id, SESSION);
                    assert_eq!(fact.session.conversation_id, self.cid);
                    assert_eq!(event.session_id.as_deref(), Some(SESSION));
                    assert_eq!(fact.participants_present.len(), 2);
                    assert_eq!(
                        fact.participants_present.iter().collect::<BTreeSet<_>>(),
                        room.participants.values().collect()
                    );
                    assert_eq!(fact.active_connections.len(), 2);
                    for id in ["host-conn", "guest-conn"] {
                        assert!(fact.active_connections.iter().any(|c| c.connid == id
                            && c.transport == "quic"
                            && c.participant_id == room.participants[caller(id)]));
                    }
                    let expected = json!({
                        "started_at": chrono::DateTime::from_timestamp(fact.started_at, 0).unwrap(),
                        "active_connections": fact.active_connections,
                        "participants_present": fact.participants_present,
                        "negotiated_capabilities": fact.negotiated_capabilities,
                    });
                    assert_eq!(self.observed.remove("start"), Some(expected));
                }
                JournalData::SessionParticipantLeft(_) | JournalData::SessionEnded(_) => {
                    panic!("Session disappeared while media was active")
                }
                _ => {}
            }
        }
        assert!(
            self.observed.is_empty(),
            "live hint missing from authorized journal"
        );
    }
}
