//! Isolated adapter tests publish a controlled, accepted Session roster.
//! Production admission and all subsequent SIP transitions remain intact.
use super::*;
use crate::{RuntimeRoster, RuntimeRosterMember};
use connect_protocol::session_control::SessionView;

impl Store {
    pub fn sip_session_fixture(
        &self,
        credential: &str,
        peer: &str,
        cid: &str,
        sid: &str,
        video: bool,
    ) -> Result<Session> {
        let c = self.connection()?;
        let actor = crate::identity::actor_from_connection(&c, credential)?;
        let room = crate::membership::journal::room(&c, cid)?;
        let mut members = Vec::new();
        for id in [&actor.identity_id, peer] {
            let member = crate::audience::member(&c, id, cid, true)?;
            members.push(RuntimeRosterMember {
                role: member.role.clone(),
                member,
                invitation: None,
                state: "present".into(),
                accepted: None,
            });
        }
        let at = crate::now();
        let media = if video {
            vec!["audio".into(), "video".into()]
        } else {
            vec!["audio".into()]
        };
        let revision = if video { 2 } else { 1 };
        self.publish_runtime_roster(RuntimeRoster {
            closed: false,
            codec_policy: None,
            record_retention: None,
            terminal_reason_code: None,
            record_connections: Vec::new(),
            counterpart_identity: peer.into(),
            session: SessionView {
                id: sid.into(),
                conversation_id: cid.into(),
                state: "accepted".into(),
                media,
                intent: None,
                capabilities_offer: None,
                codec_preferences: Vec::new(),
                is_main: true,
                revision,
                topology_revision: revision,
                created_at: at,
                updated_at: at,
                ended_reason: None,
            },
            reconnect_deadline: None,
            initiator_identity: actor.identity_id,
            conversation_k: room.key,
            conversation_revision: room.revision,
            tenant: room.tenant,
            members,
        })?;
        crate::sessions::get(&c, cid, sid)
    }
}
