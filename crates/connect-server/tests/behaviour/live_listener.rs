//! Every saved fact reaches a live listener at once, on a server where
//! nothing else happens. The server runs as its own process, so nothing but
//! its own save can wake a listener. Each step has a listener of its own: no
//! later save can hide that an earlier one was not told.
//!
//! The device move, the move to a phone and the handoff are tested where
//! their fixtures are, with the same listener.
use super::*;
use crate::live_listener_support::Listener;
use connect_client::messages::MessageDraft;
use connect_protocol::messages::MessageAudience;

/// The room of the fixture, its server in a process of its own.
struct Quiet {
    cid: String,
    host: CanonicalClient,
    guest: CanonicalClient,
    client: CanonicalClientConfig,
    guest_config: CanonicalClientConfig,
    /// The guest's identity.
    peer: String,
    extras: Vec<(CanonicalClient, CanonicalClientConfig, String)>,
    participants: BTreeMap<String, String>,
    child: Option<tokio::process::Child>,
    /// Or the server stays in this process.
    server: Option<RunningCanonicalServer>,
    /// The server's HTTP address.
    http: std::net::SocketAddr,
    _temp: tempfile::TempDir,
    /// What a listener did not hear.
    silent: Vec<String>,
}

async fn quiet(guest: Scope, extras: Vec<Scope>) -> Quiet {
    quiet_in(guest, extras, true).await
}

async fn quiet_in(guest: Scope, extras: Vec<Scope>, own_process: bool) -> Quiet {
    let r = room(guest, extras).await;
    let config = process_config(&r.f);
    let mut extras = r.extras;
    let (host, guest, child, server, http);
    if own_process {
        r.host.close();
        r.guest.close();
        r.f.server.shutdown().await.unwrap();
        child = Some(serve(r.f.temp.path(), &config).await);
        for (client, config, _) in &mut extras {
            client.close();
            *client = CanonicalClient::open(config.clone()).await.unwrap();
        }
        host = CanonicalClient::open(r.f.client.clone()).await.unwrap();
        guest = CanonicalClient::open(r.guest_config.clone()).await.unwrap();
        (server, http) = (None, config.http_bind.unwrap());
    } else {
        (host, guest, child) = (r.host, r.guest, None);
        http = r.f.server.http_address.unwrap();
        server = Some(r.f.server);
    }
    Quiet {
        cid: r.cid,
        host,
        guest,
        client: r.f.client,
        guest_config: r.guest_config,
        peer: r.f.peer.identity_id,
        extras,
        participants: r.participants,
        child,
        server,
        http,
        _temp: r.f.temp,
        silent: vec![],
    }
}

impl Quiet {
    async fn host_listens(&self) -> Listener {
        Listener::open(&self.client, &self.cid).await
    }
    async fn guest_listens(&self) -> Listener {
        Listener::open(&self.guest_config, &self.cid).await
    }
    async fn told(&mut self, step: &str, by: &mut Listener, kind: &str, words: &[&str]) {
        if let Err(silent) = by.hears(kind, words).await {
            self.silent.push(format!("{step}: {silent}"));
        }
    }
    /// Everything saved since the listener came, and at least something.
    async fn all(&mut self, step: &str, by: &mut Listener) {
        match by.heard_all().await {
            Ok(1..) => {}
            silent => self.silent.push(format!("{step}: {silent:?}")),
        }
    }
    async fn finish(mut self) {
        self.host.close();
        self.guest.close();
        if let Some(mut child) = self.child.take() {
            child.kill().await.unwrap();
        }
        if let Some(server) = self.server.take() {
            server.shutdown().await.unwrap();
        }
        assert!(
            self.silent.is_empty(),
            "a listener was not told:\n{}",
            self.silent.join("\n")
        );
    }
    fn revised(&self, connection: &str, operation: &str, revision: u64) -> CommandScope {
        CommandScope {
            expected_revision: Some(revision),
            ..offer_scope(&self.cid, connection, operation)
        }
    }
    async fn http(&self, credential: &str) -> CanonicalHttpClient {
        let config = ApplicationClientConfig {
            endpoint: self.http,
            credential: credential.into(),
            expires_at: chrono::Utc::now() + chrono::Duration::minutes(10),
            timeout_ms: 10_000,
        };
        CanonicalHttpClient::open(config).await.unwrap()
    }
    async fn members(&mut self, operation: &str, command: &str, input: Value) {
        let mut admin = self.http(&self.client.credential).await;
        let revision = admin
            .conversation_snapshot(&self.cid, serde_json::from_value(json!({})).unwrap())
            .await
            .unwrap()
            .revision;
        let change = payload(command, input);
        let changed = admin.participant_change(&self.cid, operation, Some(revision), change);
        if let Err(refused) = changed.await {
            self.silent.push(format!("{operation}: {refused:?}"));
        }
    }
}

fn talks() -> Scope {
    let mut scope = guest_scope();
    scope.operations.push("connection.update".into());
    scope
}

/// Offers that complete, what the members then do with their streams, a
/// message and the hang-up.
#[tokio::test]
async fn a_listener_is_told_of_offers_streams_messages_and_hang_ups_at_once() {
    let mut q = quiet(talks(), vec![]).await;
    let cid = q.cid.clone();

    let (mut own, mut other) = (q.host_listens().await, q.guest_listens().await);
    offer_connection(&mut q.host, &cid, "host-conn", "host-offer", "host-voice").await;
    let done = ["host-offer", "\"completed\""];
    q.told("offer completed", &mut own, "operation_updated", &done)
        .await;
    for listener in [&mut own, &mut other] {
        q.told("ready", listener, "connection_ready", &["host-conn"])
            .await;
    }
    own.close();
    other.close();

    let mut host = q.host_listens().await;
    let guest = &mut q.guest;
    offer_connection(guest, &cid, "guest-conn", "guest-offer", "guest-voice").await;
    q.told(
        "other ready",
        &mut host,
        "connection_ready",
        &["guest-conn"],
    )
    .await;
    host.close();

    let mut guest = q.guest_listens().await;
    let input = json!({"subscriptions":[{"strm_id":"host-voice"}]});
    let scope = q.revised("guest-conn", "guest-hears", 1);
    let client = &mut q.guest;
    let asked = client.request_value("stream.subscribe", input, scope);
    asked.await.unwrap();
    let done = ["guest-hears", "\"completed\""];
    q.told("subscribed", &mut guest, "operation_updated", &done)
        .await;
    guest.close();

    for (revision, operation, input) in [
        (
            2,
            "guest-mute",
            json!({"action":"mute","streams":["guest-voice"]}),
        ),
        (
            3,
            "guest-hold",
            json!({"action":"hold","details":{"direction":"inactive"}}),
        ),
    ] {
        let mut guest = q.guest_listens().await;
        let scope = q.revised("guest-conn", operation, revision);
        let client = &mut q.guest;
        let asked = client.request_value("connection.update", input, scope);
        asked.await.unwrap().ack().unwrap();
        let done = [operation, "\"completed\""];
        q.told(operation, &mut guest, "operation_updated", &done)
            .await;
        guest.close();
    }

    let mut guest = q.guest_listens().await;
    let draft = MessageDraft::text_all("for everybody");
    let sent = q.host.send_message("host-says", &cid, "message-1", draft);
    sent.await.unwrap();
    q.told("message", &mut guest, "message", &["for everybody"])
        .await;
    guest.close();

    let mut guest = q.guest_listens().await;
    end_connection(&mut q.host, &cid, "host-conn", "host-ends").await;
    q.told("hang-up", &mut guest, "connection_retired", &["host-conn"])
        .await;
    guest.close();
    q.finish().await;
}

/// Offers that do not complete: one is cancelled, one runs out of time with
/// nobody doing anything.
#[tokio::test]
async fn a_listener_is_told_of_offers_that_fail_at_once() {
    let mut q = quiet(talks(), vec![guest_scope()]).await;
    let cid = q.cid.clone();
    let (mut third, config, _) = q.extras.pop().unwrap();

    begin_offer(&mut third, &cid, "third-conn", "third-offer", "third-voice").await;
    let mut own = Listener::open(&config, &cid).await;
    let mut canceller = q.http(&config.credential).await;
    let scope = offer_scope(&cid, "third-conn", "third-offer-cancel");
    let scope = CommandScope {
        expected_revision: None,
        ..scope
    };
    let input = json!({"operation_id":"third-offer","reason":"changed my mind"});
    let asked = canceller.request(payload("operation.cancel", input), scope);
    asked.await.unwrap().ack().unwrap();
    let done = ["third-offer", "\"cancelled\""];
    q.told("cancelled", &mut own, "operation_updated", &done)
        .await;
    own.close();
    third.close();

    // Nobody answers the server's own offer, and nobody does anything else
    // until it is too late. The server ends the connection of the person
    // who made it, so somebody else listens.
    let mut host = q.host_listens().await;
    let guest = &mut q.guest;
    begin_offer(guest, &cid, "guest-late", "guest-too-late", "late").await;
    tokio::time::sleep(Duration::from_secs(33)).await;
    match host.heard_all().await {
        Ok(saved) => eprintln!("the host heard all {saved} facts of an expired offer"),
        Err(silent) => q.silent.push(format!("expired: {silent}")),
    }
    let mut own = http_record(&q, "guest-too-late").await;
    own.truncate(300);
    eprintln!("the expired offer reads {own}");
    host.close();
    q.finish().await;
}

/// The operation as the guest reads it over HTTP.
async fn http_record(q: &Quiet, operation: &str) -> String {
    let mut client = q.http(&q.guest_config.credential).await;
    let scope = CommandScope {
        conversation_id: Some(q.cid.clone()),
        ..Default::default()
    };
    format!("{:?}", client.operation_get(operation, scope).await)
}

/// Members who change, are removed and leave, and the end of the Session.
/// This server stays in the test's process, where its HTTP side serves the
/// removal. The listeners are connections of their own all the same.
#[tokio::test]
async fn a_listener_is_told_of_members_and_the_end_at_once() {
    let mut q = quiet_in(talks(), vec![guest_scope()], false).await;
    let cid = q.cid.clone();
    let (extra, _, identity) = q.extras.pop().unwrap();
    let participant = q.participants[&identity].clone();

    let mut guest = q.guest_listens().await;
    let request = Request {
        operation_id: "host-changes-role".into(),
        conversation_id: cid.clone(),
        session_id: SESSION.into(),
        by_participant: None,
        expected_revision: Some(session_state(&q.client, &cid).await.1),
        action: Action::Role {
            participant_id: participant.clone(),
            role: "observer".into(),
        },
    };
    q.host.session_command(request).await.unwrap();
    q.all("role", &mut guest).await;
    guest.close();

    let mut guest = q.guest_listens().await;
    let input = json!({"participant_id":participant,"reason":"test"});
    q.members("host-removes", "conversation.participant.remove", input)
        .await;
    q.all("removed", &mut guest).await;
    guest.close();
    extra.close();

    let leaver = q.participants[&q.peer].clone();
    let mut host = q.host_listens().await;
    let request = Request {
        operation_id: "guest-leaves".into(),
        conversation_id: cid.clone(),
        session_id: SESSION.into(),
        by_participant: None,
        expected_revision: Some(session_state(&q.client, &cid).await.1),
        action: Action::Leave {
            participant_id: leaver.clone(),
        },
    };
    q.guest.session_command(request).await.unwrap();
    q.all("leave", &mut host).await;
    host.close();

    let mut guest = q.guest_listens().await;
    let request = Request {
        operation_id: "host-ends".into(),
        conversation_id: cid.clone(),
        session_id: SESSION.into(),
        by_participant: None,
        expected_revision: Some(session_state(&q.client, &cid).await.1),
        action: Action::End {
            reason_code: 1000,
            reason: "finished".into(),
        },
    };
    q.host.session_command(request).await.unwrap();
    q.all("end", &mut guest).await;
    guest.close();
    q.finish().await;
}

/// A wake tells nobody what they may not see.
#[tokio::test]
async fn a_woken_listener_is_told_nothing_they_may_not_see() {
    let mut q = quiet(talks(), vec![guest_scope()]).await;
    let cid = q.cid.clone();
    let (third, config, _) = q.extras.pop().unwrap();
    let mut guest = q.guest_listens().await;
    let other = Listener::open(&config, &cid).await;
    let to = vec![q.participants[&q.peer].clone()];
    let draft = MessageDraft::text(MessageAudience::Participants(to), "for the guest alone");
    let sent = q.host.send_message("host-whispers", &cid, "whisper", draft);
    sent.await.unwrap();
    offer_connection(&mut q.host, &cid, "host-conn", "host-offer", "host-voice").await;
    let words = ["for the guest alone"];
    q.told("whisper", &mut guest, "message", &words).await;
    q.told("ready", &mut guest, "connection_ready", &["host-conn"])
        .await;
    guest.close();
    let heard = other.everything(Duration::from_secs(2)).await;
    // They were woken: what everybody may see did arrive.
    let text = serde_json::to_string(&heard).unwrap();
    assert!(text.contains("connection_ready"), "{text}");
    for secret in ["for the guest alone", "whisper", "host-offer"] {
        assert!(!text.contains(secret), "{secret}: {text}");
    }
    third.close();
    q.finish().await;
}

/// A save that falls between a listener's empty read and its wait is told
/// like every other.
#[cfg(feature = "test-support")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_save_between_the_read_and_the_wait_is_not_lost() {
    let mut r = room(guest_scope(), vec![]).await;
    let (read, go_on) = r.f.server.service.hold_empty_read_for_test(&r.cid);
    let mut listener = Listener::open(&r.guest_config, &r.cid).await;
    tokio::time::timeout(Duration::from_secs(10), read)
        .await
        .expect("the listener reads until nothing is left")
        .unwrap();
    offer_connection(&mut r.host, &r.cid, "host-conn", "host-offer", "host-voice").await;
    wait_operation(
        &r.f,
        &r.f.client.credential,
        &r.cid,
        "host-offer",
        OperationState::Completed,
    )
    .await;
    go_on.send(()).unwrap();
    let told = listener.hears("connection_ready", &["host-conn"]).await;
    listener.close();
    r.host.close();
    r.guest.close();
    r.f.server.shutdown().await.unwrap();
    told.expect("the save came before the wait");
}

/// Reading is no news. Otherwise every listener would wake itself forever.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_read_wakes_no_listener_and_a_save_does() {
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    };
    #[derive(Default)]
    struct Count(AtomicUsize);
    impl connect_store::StoreChangeSignal for Count {
        fn changed(&self, _: &connect_store::StoreChange) {}
        fn journal_grew(&self) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }
    let mut r = room(guest_scope(), vec![]).await;
    let count = Arc::new(Count::default());
    let signal: Arc<dyn connect_store::StoreChangeSignal> = count.clone();
    r.f.server.store.register_store_changes(&signal).unwrap();
    let mut listener = Listener::open(&r.guest_config, &r.cid).await;
    connections(&r.f, &r.f.client.credential, &r.cid).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    let reads = count.0.load(Ordering::SeqCst);
    let draft = MessageDraft::text_all("news");
    let sent = r.host.send_message("host-says", &r.cid, "news", draft);
    sent.await.unwrap();
    let told = listener.hears("message", &["news"]).await;
    let saves = count.0.load(Ordering::SeqCst);
    listener.close();
    r.host.close();
    r.guest.close();
    r.f.server.shutdown().await.unwrap();
    told.unwrap();
    assert_eq!(reads, 0, "a read woke the listeners");
    assert!(saves > 0, "the save woke nobody");
}
