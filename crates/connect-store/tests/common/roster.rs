//! Installed test roster for Store projection and paging tests. No media is allocated.
use connect_protocol::session_control::SessionView;
use connect_store::{RuntimeRoster, RuntimeRosterMember, Store};
pub(super) fn roster(store: &Store, key: &str, cid: &str, owner: &str) -> RuntimeRoster {
    let room = store.membership_snapshot(key, cid).unwrap();
    let peer = room
        .participants
        .iter()
        .find(|m| m.identity_id != owner)
        .unwrap();
    RuntimeRoster {
        closed: false,
        codec_policy: None,
        record_retention: None,
        terminal_reason_code: None,
        record_connections: Vec::new(),
        counterpart_identity: peer.identity_id.clone(),
        session: SessionView {
            id: "session".into(),
            conversation_id: cid.into(),
            state: "active".into(),
            media: vec!["audio".into()],
            intent: None,
            capabilities_offer: None,
            codec_preferences: Vec::new(),
            is_main: true,
            revision: 1,
            topology_revision: 1,
            created_at: 1,
            updated_at: 1,
            ended_reason: None,
        },
        reconnect_deadline: None,
        initiator_identity: owner.into(),
        conversation_k: store.conversation_key(cid).unwrap().unwrap(),
        conversation_revision: room.revision,
        tenant: store.identity_durable_keys(owner).unwrap().tenant_id,
        members: room
            .participants
            .into_iter()
            .map(|member| RuntimeRosterMember {
                invitation: None,
                role: member.role.clone(),
                member,
                state: "present".into(),
                accepted: None,
            })
            .collect(),
    }
}
