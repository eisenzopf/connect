//! A guest joins a running call, and somebody moves to another device before
//! or after that. The people in the call and the guest can still choose to
//! hear each other, although the offers of the first people don't name the
//! guest.
use super::*;
use connect_client::{
    canonical::{CanonicalClient, CanonicalClientConfig, CanonicalHttpClient},
    sdk::Client,
    session_control::{Action, Request},
};
use connect_protocol::{
    membership::{MembershipAction, MembershipRequest},
    transitions::TransitionIntent,
};
use serde_json::{json, Value};

const GUEST: &str = "later-guest";

struct Guest {
    identity: String,
    participant: String,
    party: Party,
}

struct Room {
    host: Host,
    cid: String,
    owner: String,
    remote: String,
    reader: CanonicalClientConfig,
}

impl Room {
    /// A running call: the room, the owner's device and the remote person's.
    async fn open() -> (Self, Party, Party) {
        let host = Host::start("EdDSA").await;
        let mut call = establish_call(&host).await;
        let (reader, _) = host.device(&host.owner.identity_id, "replace-reader", &[]);
        assert!(hears(&mut call.remote, &mut call.old).await);
        let room = Self {
            host,
            cid: call.cid,
            owner: call.owner_participant,
            remote: call.remote_participant,
            reader,
        };
        (room, call.old, call.remote)
    }

    async fn command(&self, identity: &str, operation: &str, action: Action) {
        let key = self.host.issue(identity, &[]);
        let mut http = CanonicalHttpClient::open(self.host.http_config(&key.token))
            .await
            .unwrap();
        let revision = topology_revision(&self.reader, &self.cid).await;
        http.session_command(Request {
            operation_id: operation.into(),
            conversation_id: self.cid.clone(),
            session_id: SESSION.into(),
            by_participant: None,
            expected_revision: Some(revision),
            action,
        })
        .await
        .unwrap();
    }

    /// Somebody new in the conversation accepts and connects, but nobody has
    /// chosen to hear them yet.
    async fn admit_guest(&self) -> Guest {
        let store = &self.host.server().store;
        let person = store.create_identity(GUEST).unwrap();
        let owner = self.host.owner.identity_id.clone();
        let until = chrono::Utc::now().timestamp() + 600;
        let manager = store
            .issue(&owner, connect_store::Scope::operator(), until)
            .unwrap()
            .id;
        let people = || store.membership_snapshot(&manager, &self.cid).unwrap();
        let add = MembershipRequest {
            operation_id: "add-guest".into(),
            conversation_id: self.cid.clone(),
            expected_revision: people().revision,
            change: MembershipAction::Add {
                identity_id: person.id.clone(),
                kind: connect_protocol::provisioning::IdentityKind::Human,
                role: "participant".into(),
            },
        };
        let service = self.host.server().service.clone();
        service
            .execute_membership(manager.clone(), add)
            .await
            .unwrap();
        let participant = people()
            .participants
            .into_iter()
            .find(|p| p.identity_id == person.id)
            .unwrap()
            .participant_id;
        let media = json!({"audio":["g.711-mu"]});
        let invite = Action::Invite {
            participants: vec![participant.clone()],
            medium: "voice".into(),
            intent: "conference".into(),
            capabilities: media.clone(),
        };
        self.command(&owner, "invite-guest", invite).await;
        let accept = Action::Accept {
            capabilities: media,
        };
        self.command(&person.id, "accept-guest", accept).await;
        let (config, _) = self.host.device(&person.id, "guest", &["stream.subscribe"]);
        let mut client = CanonicalClient::open(config.clone()).await.unwrap();
        let cid = &self.cid;
        let handle = join_audio(&mut client, cid, "guest-offer", GUEST, "guest-voice").await;
        wait_completed(&self.host, &config.credential, cid, "guest-offer").await;
        Guest {
            identity: person.id,
            participant,
            party: Party::new(client, GUEST, handle, 0x6775_6501),
        }
    }

    /// Move `old` to a new device while the remote person keeps talking to it.
    async fn move_to(
        &self,
        old: &mut Party,
        remote: &mut Party,
        identity: &str,
        operation: &str,
    ) -> Party {
        let (new, endpoint) = self.host.device(
            identity,
            operation,
            &["stream.subscribe", "stream.unsubscribe"],
        );
        let revision = topology_revision(&self.reader, &self.cid).await;
        let mut command = replace_command(operation, &self.cid, revision, &endpoint);
        command.connection_id = Some(old.connection.clone());
        assert!(
            matches!(&command.intent, TransitionIntent::Replace { retained_connid, .. } if retained_connid == REMOTE)
        );
        let key = self.host.issue(identity, REPLACE_OPS);
        let mut controller = Controller::from_config(
            self.host.http_config(&key.token),
            &self.host.server().store,
            identity.into(),
        )
        .await;
        let mut target = Target::open(&new).await;
        let (done, _) = while_talking(
            remote,
            old,
            drive_move(&mut controller, &mut target, &command),
        )
        .await;
        assert_eq!(state_of(&done), "completed", "{done:?}");
        target.party()
    }

    async fn choose(&self, listener: &mut Party, operation: &str, participants: &[&str]) {
        let chosen = participants
            .iter()
            .map(|id| json!({"from_participant":id,"kinds":["audio"]}))
            .collect::<Value>();
        let (cid, connection) = (&self.cid, listener.connection.clone());
        let revision = self.stream_revision(&connection).await;
        choose(
            &mut listener.client,
            cid,
            &connection,
            operation,
            revision,
            chosen,
        )
        .await;
    }

    async fn stream_revision(&self, connection: &str) -> u64 {
        let sdk = Client::connect(self.reader.clone(), TENANT.parse().unwrap())
            .await
            .unwrap();
        let now = sdk
            .conversation_by_id(self.cid.parse().unwrap())
            .session_by_id(SESSION.parse().unwrap())
            .connection_by_id(connection.parse().unwrap())
            .refresh(request_options())
            .await
            .unwrap();
        sdk.close(request_options()).await.unwrap();
        now.stream_revision.unwrap().get()
    }

    async fn close<const N: usize>(self, parties: [Party; N]) {
        for party in parties {
            let _ = party.client.shutdown().await;
        }
        self.host.finish().await;
    }
}

/// The new device takes its place before the guest comes, so its audience
/// doesn't name the guest either.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_moved_device_can_choose_a_guest_who_joins_after_the_move() {
    let (room, mut old, mut remote) = Room::open().await;
    let owner = room.host.owner.identity_id.clone();
    let mut moved = room
        .move_to(&mut old, &mut remote, &owner, "owner-moves")
        .await;
    let mut guest = room.admit_guest().await;
    let both = [room.owner.as_str(), room.remote.as_str()];
    room.choose(&mut guest.party, "guest-hears", &both).await;
    assert!(hears(&mut moved, &mut guest.party).await, "moved→guest");
    let others = [room.remote.as_str(), guest.participant.as_str()];
    room.choose(&mut moved, "moved-hears", &others).await;
    drain(&mut moved).await;
    assert!(hears(&mut remote, &mut moved).await, "remote→moved");
    drain(&mut moved).await;
    assert!(hears(&mut guest.party, &mut moved).await, "guest→moved");
    room.close([old, moved, remote, guest.party]).await;
}

/// The comparison: the guest is there before the move, so the new device's
/// audience names them and no rule for later guests is needed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_moved_device_can_choose_a_guest_who_joined_before_the_move() {
    let (room, mut old, mut remote) = Room::open().await;
    let owner = room.host.owner.identity_id.clone();
    let mut guest = room.admit_guest().await;
    let mut moved = room
        .move_to(&mut old, &mut remote, &owner, "owner-moves")
        .await;
    let both = [room.owner.as_str(), room.remote.as_str()];
    room.choose(&mut guest.party, "guest-hears", &both).await;
    assert!(hears(&mut moved, &mut guest.party).await, "moved→guest");
    let others = [room.remote.as_str(), guest.participant.as_str()];
    room.choose(&mut moved, "moved-hears", &others).await;
    drain(&mut moved).await;
    assert!(hears(&mut guest.party, &mut moved).await, "guest→moved");
    room.close([old, moved, remote, guest.party]).await;
}

/// On their next device the guest is still somebody who joined later.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_guest_can_be_chosen_after_moving_to_another_device() {
    let (room, mut old, mut remote) = Room::open().await;
    let mut guest = room.admit_guest().await;
    let (a, b, c) = (
        room.owner.as_str(),
        room.remote.as_str(),
        guest.participant.as_str(),
    );
    room.choose(&mut guest.party, "guest-hears", &[b]).await;
    room.choose(&mut remote, "remote-hears", &[a, c]).await;
    drain(&mut remote).await;
    assert!(hears(&mut guest.party, &mut remote).await, "guest→remote");
    let mut moved = room
        .move_to(
            &mut guest.party,
            &mut remote,
            &guest.identity,
            "guest-moves",
        )
        .await;
    drain(&mut remote).await;
    assert!(hears(&mut moved, &mut remote).await, "moved guest→remote");
    room.choose(&mut old, "owner-hears", &[b, c]).await;
    drain(&mut old).await;
    assert!(hears(&mut moved, &mut old).await, "moved guest→owner");
    drain(&mut old).await;
    assert!(hears(&mut remote, &mut old).await, "remote→owner");
    room.choose(&mut moved, "moved-hears", &[a, b]).await;
    drain(&mut moved).await;
    assert!(hears(&mut old, &mut moved).await, "owner→moved guest");
    room.close([old, moved, remote, guest.party]).await;
}
