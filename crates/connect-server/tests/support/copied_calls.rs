//! A restored copy of an installation that holds one phone leg and one
//! provider call. Both were already sent out when the backup was made, so the
//! copy cannot know what became of them: it shows them `uncertain` with
//! custody `held`, and a person who knows may release them. On a freshly
//! started installation every release is refused, so a test that wants a
//! successful `sip_release` or `call_release` starts its server on this copy.
use connect_protocol::{conversations::CreateRequest, Operation, Outcome};
use connect_server::canonical::{CanonicalServerConfig, RunningCanonicalServer};
use std::path::Path;

/// What the copy holds.
#[derive(Clone, Debug)]
pub struct Held {
    pub conversation_id: String,
    /// The phone leg, `uncertain` and `held` on the copy.
    pub sip_leg_id: String,
    /// The provider call, `uncertain` and `held` on the copy.
    pub call_id: String,
}

/// The people of the scene, as the Store knows them.
pub struct People<'a> {
    /// Sign-in of the member who creates the Conversation and starts both.
    pub member: &'a str,
    /// Identity of the second member.
    pub peer: &'a str,
    /// Sign-in of the installation's operator, who configures the voice route.
    pub operator: &'a str,
}

/// `config` is the configuration of an initialised installation whose server
/// is stopped. A server is started on it, a phone leg and a provider call are
/// accepted and claimed for sending, a backup is made, the server is stopped,
/// and the backup is put in the place of the database. The caller then starts
/// its own server on the same configuration; nothing is dialled at any time.
///
/// A release needs a member whose sign-in may `operation.reconcile` and
/// `operation.observe`; the ready-made sign-ins of two people may not.
pub async fn hold_a_leg_and_a_call_on_a_copy(
    config: CanonicalServerConfig,
    people: People<'_>,
) -> Held {
    let database = config.database.clone();
    let state = database.parent().unwrap().to_owned();
    let server = RunningCanonicalServer::start(config).await.unwrap();
    let store = &server.store;
    let member = store.authenticate(people.member).unwrap().credential_id;
    let operator = store.authenticate(people.operator).unwrap().credential_id;
    let Outcome::Conversation(room) = store
        .execute(
            &member,
            &Operation::Create {
                request_id: "copied-calls-room".into(),
                request: CreateRequest::persistent(vec![people.peer.to_owned()]),
            },
        )
        .unwrap()
    else {
        panic!("a Conversation")
    };
    store
        .sip_session_fixture(
            &member,
            people.peer,
            &room.id,
            "copied-calls-session",
            false,
        )
        .unwrap();
    let Outcome::SipLeg(leg) = store
        .execute(
            &member,
            &Operation::SipDial {
                request_id: "copied-calls-dial".into(),
                conversation_id: room.id.clone(),
                session_id: "copied-calls-session".into(),
                destination: "sip:nobody@127.0.0.1:9".into(),
            },
        )
        .unwrap()
    else {
        panic!("a phone leg")
    };
    // Claimed for sending, by this step or by the server's own worker.
    let _ = store.claim_sip_leg_job().unwrap();
    let number = "12345678-1234-1234-1234-123456789012";
    store
        .configure_voice_route(
            &operator,
            &connect_store::VoiceRoute {
                id: "copied-calls-voice".into(),
                conversation_id: room.id.clone(),
                identity_id: people.peer.to_owned(),
                assistant_id: number.into(),
                phone_number_id: number.into(),
                destinations: vec!["+15555550101".into()],
                enabled: true,
            },
        )
        .unwrap();
    let Outcome::Call(call) = store
        .execute(
            &member,
            &Operation::CallStart {
                request_id: "copied-calls-call".into(),
                conversation_id: room.id.clone(),
                route_id: "copied-calls-voice".into(),
                destination: "+15555550101".into(),
            },
        )
        .unwrap()
    else {
        panic!("a call")
    };
    let _ = store.claim_voice_job().unwrap();
    let copy = state.join("copied-calls.sqlite3");
    store.backup(&copy).unwrap();
    server.shutdown().await.unwrap();
    for suffix in ["", "-wal", "-shm"] {
        let mut name = database.as_os_str().to_owned();
        name.push(suffix);
        let _ = std::fs::remove_file(std::path::PathBuf::from(name));
    }
    std::fs::rename(&copy, &database).unwrap();
    Held {
        conversation_id: room.id,
        sip_leg_id: leg.id,
        call_id: call.id,
    }
}
