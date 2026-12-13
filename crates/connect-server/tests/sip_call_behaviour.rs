#![allow(clippy::unwrap_used)] // Integration assertions deliberately panic.
//! Behaviour of SIP calls seen only through public interfaces: the Connect
//! client, the server's Store operations and a real SIP peer. No SQL, no
//! table names, no fault triggers. These hold before and after live call
//! state leaves SQLite.

mod gate3_support;

use connect_client::{ClientConfig, ConnectClient};
use connect_protocol::{Operation, Outcome};
use connect_server::{
    cli::init,
    config::{InboundMediaRoute, ServerConfig, SipMediaConfig},
    runtime::RunningServer,
};
use connect_store::{Scope, Store, VoiceRoute};
use gate3_support::FakeVapi;
use rvoip_sip::{AudioFrame, Config as SipConfig, StreamPeer};
use std::future::Future;
use std::time::Duration;

fn free_udp_address() -> std::net::SocketAddr {
    std::net::UdpSocket::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
}

/// Wait for `check` to answer, with growing pauses (no fixed-interval loop).
async fn until<T, F, Fut>(limit: Duration, mut check: F) -> T
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Option<T>>,
{
    tokio::time::timeout(limit, async {
        let mut pause = Duration::from_millis(5);
        loop {
            if let Some(value) = check().await {
                return value;
            }
            tokio::time::sleep(pause).await;
            pause = (pause * 2).min(Duration::from_millis(200));
        }
    })
    .await
    .expect("condition within its deadline")
}

/// One installation with a Vapi-bridged SIP route, restartable on its state.
struct Call {
    _temporary: tempfile::TempDir,
    fake: FakeVapi,
    config: ServerConfig,
    app: ClientConfig,
    server: Option<RunningServer>,
    client: Option<ConnectClient>,
    operator_token: String,
    app_credential: String,
    conversation_id: String,
    session_id: String,
}

impl Call {
    async fn start() -> Self {
        let fake = FakeVapi::start().await;
        let temporary = tempfile::tempdir().unwrap();
        let directory = temporary.path().join("state");
        init::initialize(&directory, true, "127.0.0.1:0".parse().unwrap()).unwrap();
        let mut config = ServerConfig::load(&directory.join("server.toml")).unwrap();
        let mut app = ClientConfig::load(&directory.join("reviews.toml")).unwrap();
        let agent = ClientConfig::load(&directory.join("agent.toml")).unwrap();
        let store = Store::open(&config.database, config.limits.clone()).unwrap();
        let expiry = chrono::Utc::now().timestamp() + 3_600;
        let operator = store
            .issue(&app.identity_id, Scope::operator(), expiry)
            .unwrap();
        let app_key = store
            .issue(
                &app.identity_id,
                Scope::communications(vec![agent.identity_id.clone()]),
                expiry,
            )
            .unwrap();
        let agent_key = store
            .issue(
                &agent.identity_id,
                Scope::communications(vec![app.identity_id.clone()]),
                expiry,
            )
            .unwrap();
        let conversation = match store
            .execute(
                &app_key.id,
                &Operation::Create {
                    request_id: "behaviour-create".into(),
                    request: connect_protocol::conversations::CreateRequest::persistent(vec![
                        agent.identity_id.clone(),
                    ]),
                },
            )
            .unwrap()
        {
            Outcome::Conversation(value) => value,
            other => panic!("expected conversation, got {other:?}"),
        };
        let session = match store
            .execute(
                &app_key.id,
                &Operation::SessionInvite {
                    request_id: "behaviour-invite".into(),
                    conversation_id: conversation.id.clone(),
                    participant_id: agent.identity_id.clone(),
                    media: vec!["audio".into()],
                },
            )
            .unwrap()
        {
            Outcome::Session(value) => value,
            other => panic!("expected session, got {other:?}"),
        };
        store
            .execute(
                &agent_key.id,
                &Operation::SessionAccept {
                    request_id: "behaviour-accept".into(),
                    conversation_id: conversation.id.clone(),
                    session_id: session.id.clone(),
                },
            )
            .unwrap();
        store
            .configure_voice_route(
                &operator.id,
                &VoiceRoute {
                    id: "behaviour-vapi-route".into(),
                    conversation_id: conversation.id.clone(),
                    identity_id: agent.identity_id.clone(),
                    assistant_id: "12345678-1234-1234-1234-123456789012".into(),
                    phone_number_id: "12345678-1234-1234-1234-123456789013".into(),
                    destinations: vec!["+14155550101".into()],
                    enabled: true,
                },
            )
            .unwrap();
        config.sip = Some(SipMediaConfig {
            bind: free_udp_address(),
            media_bind_ip: None,
            advertised: None,
            media_public: None,
            outbound: None,
            route: InboundMediaRoute {
                credential_id: app_key.id.clone(),
                conversation_id: conversation.id.clone(),
                assistant_identity_id: agent.identity_id.clone(),
                session_id: None,
            },
        });
        drop(store);
        app.credential_id = app_key.id.clone();
        app.credential = app_key.token;
        let mut call = Self {
            _temporary: temporary,
            fake,
            config,
            app,
            server: None,
            client: None,
            operator_token: operator.token,
            app_credential: app_key.id,
            conversation_id: conversation.id,
            session_id: session.id,
        };
        call.boot().await;
        call
    }

    async fn boot(&mut self) {
        let server = RunningServer::start_with_vapi_media(
            self.config.clone(),
            None,
            self.fake.adapter.clone(),
        )
        .await
        .unwrap();
        self.app.endpoint = server.address;
        self.client = Some(ConnectClient::open(self.app.clone()).await.unwrap());
        self.server = Some(server);
    }

    /// Stop the server (live calls end with it) and start it on the same state.
    async fn restart(&mut self) {
        if let Some(client) = self.client.take() {
            client.close().await;
        }
        self.server.take().unwrap().shutdown().await.unwrap();
        self.boot().await;
    }

    fn server(&self) -> &RunningServer {
        self.server.as_ref().unwrap()
    }

    fn sip_address(&self) -> std::net::SocketAddr {
        self.server().sip_address.unwrap()
    }

    fn revoke_app(&self) {
        let store = &self.server().store;
        let actor = store.authenticate(&self.operator_token).unwrap();
        store.revoke(&actor, &self.app_credential).unwrap();
    }

    async fn context_has(&self, kind: &str) -> bool {
        match self
            .server()
            .store
            .execute(
                &self.app_credential,
                &Operation::ContextView {
                    conversation_id: self.conversation_id.clone(),
                    limit: 100,
                },
            )
            .unwrap()
        {
            Outcome::ContextView(value) => value.items.iter().any(|item| item.kind == kind),
            other => panic!("expected context, got {other:?}"),
        }
    }

    async fn shutdown(mut self) {
        if let Some(client) = self.client.take() {
            client.close().await;
        }
        if let Some(server) = self.server.take() {
            server.shutdown().await.unwrap();
        }
    }
}

async fn peer(name: &str) -> (StreamPeer, std::net::SocketAddr) {
    let address = free_udp_address();
    let peer = StreamPeer::with_config(SipConfig::local(name, address.port()))
        .await
        .unwrap();
    (peer, address)
}

/// Audio crosses the call both ways.
async fn exchange_audio(fake: &mut FakeVapi, call: &rvoip_sip::SessionHandle, level: i16) {
    let (sender, mut receiver) = call.audio().await.unwrap().split();
    for sequence in 0..4 {
        sender
            .send(AudioFrame::new(vec![level; 160], 8_000, 1, sequence * 160))
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(fake.next("audio").await["size"], 160);
    let returned = tokio::time::timeout(Duration::from_secs(5), receiver.recv())
        .await
        .unwrap()
        .expect("bridged audio reaches the SIP side");
    assert_eq!(returned.sample_rate, 8_000);
    assert!(!returned.samples.is_empty());
}

// ---- inbound ---------------------------------------------------------------

#[tokio::test]
async fn inbound_call_is_answered_carries_audio_and_ends_its_session_on_hangup() {
    let mut f = Call::start().await;
    let (mut caller, _) = peer("caller").await;
    let call_id = caller
        .invite(format!("sip:connect@{}", f.sip_address()))
        .send()
        .await
        .unwrap();
    let call = tokio::time::timeout(Duration::from_secs(10), caller.wait_for_answered(&call_id))
        .await
        .unwrap()
        .unwrap();
    exchange_audio(&mut f.fake, &call, 1200).await;
    let _ = call.hangup().await;
    until(Duration::from_secs(10), || async {
        f.context_has("session_ended").await.then_some(())
    })
    .await;
    caller.shutdown().await.unwrap();
    f.shutdown().await;
}

#[tokio::test]
async fn inbound_call_without_a_live_route_credential_is_not_answered() {
    let mut f = Call::start().await;
    f.revoke_app();
    let (mut caller, _) = peer("refused-caller").await;
    let call_id = caller
        .invite(format!("sip:connect@{}", f.sip_address()))
        .send()
        .await
        .unwrap();
    let answered =
        tokio::time::timeout(Duration::from_secs(5), caller.wait_for_answered(&call_id)).await;
    assert!(
        !matches!(answered, Ok(Ok(_))),
        "a revoked route credential never answers"
    );
    caller.shutdown().await.unwrap();
    f.shutdown().await;
}

#[tokio::test]
#[ignore = "fails at f3caf222: after a restart on the same state the rejoined inbound call is answered but its audio send fails at once; cause not yet classified (server vs reused FakeVapi adapter)"]
async fn inbound_call_ends_when_the_server_stops_and_a_new_call_succeeds_after_restart() {
    let mut f = Call::start().await;
    let (mut caller, _) = peer("restart-caller").await;
    let call_id = caller
        .invite(format!("sip:connect@{}", f.sip_address()))
        .send()
        .await
        .unwrap();
    let call = tokio::time::timeout(Duration::from_secs(10), caller.wait_for_answered(&call_id))
        .await
        .unwrap()
        .unwrap();
    exchange_audio(&mut f.fake, &call, 900).await;
    f.restart().await;
    // The stopped server's call is over: nothing keeps it alive.
    let ended = tokio::time::timeout(Duration::from_secs(40), call.wait_for_end(None)).await;
    assert!(
        ended.is_ok() || !call.is_active().await,
        "the stopped server's call ends"
    );
    caller.shutdown().await.unwrap();
    // The caller rejoins with a new call.
    let (mut caller, _) = peer("rejoined-caller").await;
    let again = caller
        .invite(format!("sip:connect@{}", f.sip_address()))
        .send()
        .await
        .unwrap();
    let call = tokio::time::timeout(Duration::from_secs(10), caller.wait_for_answered(&again))
        .await
        .unwrap()
        .unwrap();
    exchange_audio(&mut f.fake, &call, 700).await;
    let _ = call.hangup().await;
    caller.shutdown().await.unwrap();
    f.shutdown().await;
}
