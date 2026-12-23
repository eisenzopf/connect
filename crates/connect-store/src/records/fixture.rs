//! The service supplies a confirmed Session roster on admission and replay.
//! Exercise the Store boundary against real installed principals and room.
#![allow(clippy::unwrap_used)]
use super::*;
use connect_protocol::{session_control::SessionView, Operation, Outcome};

pub(crate) struct Room {
    pub owner: String,
    pub peer: String,
    pub key: String,
    pub scope: RecordScope,
    pub a: String,
    pub b: String,
}
/// Give an ephemeral store the one writer a serving installation has.
pub(crate) fn own_ephemeral(store: &Store) {
    let lease = store.claim_ephemeral_journal().unwrap();
    let uri = lease.uri().to_owned();
    let writer = connect_durable::Durable::open_ephemeral(
        &uri,
        connect_durable::Config {
            installation_id: [4; 16],
            id_secret: [3; 32],
            transition_journal: Some(
                store
                    .session_capacity(crate::runtime_transition_journal())
                    .unwrap(),
            ),
            ..Default::default()
        },
        lease,
    )
    .unwrap();
    store.own_connector_journal(Arc::new(writer)).unwrap();
}
impl Room {
    pub fn new(store: &Store) -> Self {
        if store.is_ephemeral() && !store.has_session_journal() {
            own_ephemeral(store);
        }
        let owner = store.create_identity("owner").unwrap().id;
        let peer = store.create_identity("peer").unwrap().id;
        let key = store
            .issue(&owner, crate::Scope::operator(), crate::now() + 3600)
            .unwrap()
            .id;
        let Outcome::Conversation(room) = store
            .execute(
                &key,
                &Operation::Create {
                    request_id: "room".into(),
                    request: connect_protocol::conversations::CreateRequest::persistent(vec![
                        peer.clone()
                    ]),
                },
            )
            .unwrap()
        else {
            panic!("room")
        };
        let c = store.connection().unwrap();
        let participant = |id: &str| {
            crate::audience::member(&c, id, &room.id, true)
                .unwrap()
                .participant_id
        };
        let (a, b) = (participant(&owner), participant(&peer));
        Self {
            owner,
            peer,
            key,
            a,
            b,
            scope: RecordScope {
                tenant_id: "tnt_default".into(),
                conversation_id: room.id,
                session_id: "sess_record".into(),
            },
        }
    }
    pub fn publish(&self, store: &Store, terminal: bool) {
        self.publish_with_retention(store, terminal, None)
    }
    pub fn publish_with_retention(
        &self,
        store: &Store,
        terminal: bool,
        retention: Option<connect_protocol::record_retention::Policy>,
    ) {
        let c = store.connection().unwrap();
        let (conversation_k, conversation_revision) = c
            .query_row(
                "SELECT conversation_k,revision FROM conversations WHERE id=?1",
                [&self.scope.conversation_id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        let members = [&self.owner, &self.peer]
            .into_iter()
            .map(|id| crate::RuntimeRosterMember {
                member: crate::audience::member(&c, id, &self.scope.conversation_id, true).unwrap(),
                state: if terminal { "left" } else { "present" }.into(),
                role: "participant".into(),
                invitation: None,
                accepted: None,
            })
            .collect();
        drop(c);
        store
            .publish_runtime_roster(crate::RuntimeRoster {
                closed: false,
                codec_policy: None,
                record_retention: retention,
                terminal_reason_code: terminal.then_some(200),
                record_connections: Vec::new(),
                counterpart_identity: self.peer.clone(),
                session: SessionView {
                    id: self.scope.session_id.clone(),
                    conversation_id: self.scope.conversation_id.clone(),
                    state: if terminal { "ended" } else { "accepted" }.into(),
                    media: vec!["audio".into()],
                    intent: None,
                    capabilities_offer: None,
                    codec_preferences: vec![],
                    is_main: true,
                    revision: if terminal { 2 } else { 1 },
                    topology_revision: 1,
                    created_at: 100,
                    updated_at: if terminal { 200 } else { 100 },
                    ended_reason: terminal.then(|| "finished".into()),
                },
                reconnect_deadline: None,
                initiator_identity: self.owner.clone(),
                conversation_k,
                conversation_revision,
                tenant: self.scope.tenant_id.clone(),
                members,
            })
            .unwrap();
    }
    pub fn pending(&self, store: &Store) -> RecordIntent {
        self.publish(store, true);
        let id = store.pending_record_intents(1).unwrap().pop().unwrap();
        objects::intent(&store.connection().unwrap(), &id)
            .unwrap()
            .unwrap()
    }
    pub fn epochs(&self) -> Vec<RecordSourceEpoch> {
        [&self.a, &self.b]
            .into_iter()
            .map(|pid| RecordSourceEpoch {
                source_group: "session".into(),
                participant_id: pid.clone(),
                membership_epoch: 1,
            })
            .collect()
    }
}
