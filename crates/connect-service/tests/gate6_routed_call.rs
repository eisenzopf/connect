//! A routed incoming call: the Session is named after the call, and the
//! route credential's invitation and the assistant's acceptance are one
//! durable commit. No provider, listener or media transport runs here; the
//! Store and the canonical Session host are the real ones.
#![allow(clippy::unwrap_used)]
use connect_protocol::{Limits, Operation, Outcome};
use connect_service::Service;
use connect_store::{IncomingCallName, IssuedCredential, RoutedInboundSession, Store};
use std::path::Path;
use std::sync::Arc;

/// Committed transactions in every write-ahead log under `dir`. SQLite marks
/// the last frame of each commit with the database size; a frame belongs to
/// the current log only while it carries the log's two salts.
fn commits(dir: &Path) -> u64 {
    let word = |bytes: &[u8], at: usize| u32::from_be_bytes(bytes[at..at + 4].try_into().unwrap());
    let mut total = 0;
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if !path.to_string_lossy().ends_with("-wal") {
            continue;
        }
        let log = std::fs::read(&path).unwrap();
        if log.len() < 32 {
            continue;
        }
        let page = word(&log, 8) as usize;
        let salts = (word(&log, 16), word(&log, 20));
        let mut at = 32;
        while at + 24 + page <= log.len() && (word(&log, at + 8), word(&log, at + 12)) == salts {
            total += u64::from(word(&log, at + 4) != 0);
            at += 24 + page;
        }
    }
    total
}

struct Fixture {
    dir: tempfile::TempDir,
    store: Arc<Store>,
    service: Arc<Service>,
    admin: IssuedCredential,
    caller: IssuedCredential,
    messaging: IssuedCredential,
    human: String,
    bot: String,
    room: String,
    route: connect_store::Route,
}

impl Fixture {
    async fn new(limits: Limits) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(Store::initialize(&dir.path().join("call.sqlite3"), limits).unwrap());
        let human = store.create_identity("human").unwrap().id;
        let bot = store.create_identity("bot").unwrap().id;
        let expires = chrono::Utc::now().timestamp() + 600;
        let admin = store
            .issue(&human, connect_store::Scope::operator(), expires)
            .unwrap();
        let messaging = store
            .issue(
                &human,
                connect_store::Scope::messaging(vec![bot.clone()]),
                expires,
            )
            .unwrap();
        let caller = store
            .issue(
                &human,
                connect_store::Scope::communications(vec![bot.clone()]),
                expires,
            )
            .unwrap();
        let assistant = store
            .issue(
                &bot,
                connect_store::Scope::communications(vec![human.clone()]),
                expires,
            )
            .unwrap();
        let service = Service::new(store.clone());
        service.install_canonical_runtime().unwrap();
        service.activate_session_journal().await.unwrap();
        let Outcome::Conversation(room) = store
            .execute(
                &messaging.id,
                &Operation::Create {
                    request_id: "create".into(),
                    request: connect_protocol::conversations::CreateRequest::persistent(vec![
                        bot.clone()
                    ]),
                },
            )
            .unwrap()
        else {
            panic!("missing conversation")
        };
        let route = connect_store::Route {
            id: "vapi".into(),
            identity_id: bot.clone(),
            credential_id: assistant.id,
            conversation_id: room.id.clone(),
            connector: "vapi".into(),
            target: "12345678-1234-1234-1234-123456789012".into(),
            source: None,
            enabled: true,
            incoming_to: connect_protocol::messages::MessageAudience::all(),
        };
        store.configure_route(&admin.id, &route).unwrap();
        Self {
            dir,
            store,
            service,
            admin,
            caller,
            messaging,
            human,
            bot,
            room: room.id,
            route,
        }
    }

    /// One INVITE of the call with this Call-ID, on the one trunk, from the
    /// one caller's tag, to the one dialled number.
    fn invite(&self, call_id: &str) -> connect_protocol::Result<RoutedInboundSession> {
        self.invite_as(&self.caller.id, &self.room, call_id)
    }

    fn invite_as(
        &self,
        credential: &str,
        room: &str,
        call_id: &str,
    ) -> connect_protocol::Result<RoutedInboundSession> {
        let name = IncomingCallName::new("trunk-a", call_id, "from-tag", "+15550100")?;
        self.store
            .admit_routed_inbound_call(credential, room, &self.bot, &name)
    }

    fn commits(&self) -> u64 {
        commits(self.dir.path())
    }

    /// No place is held for a call that is not there.
    fn drained(&self) -> bool {
        self.store.require_routed_inbound_drain().is_ok()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_repeated_invite_finds_its_session_and_writes_nothing() {
    let f = Fixture::new(Limits::default()).await;
    let first = f.invite("call-1").unwrap();
    assert_eq!(first.session.state, "accepted");
    assert_eq!(first.session.conversation_id, f.room);
    assert_eq!(first.caller_identity_id, f.human);
    assert_eq!(first.credential_id, f.caller.id);
    let saved = f.commits();
    for _ in 0..3 {
        let again = f.invite("call-1").unwrap();
        assert_eq!(again.session.id, first.session.id, "one call, one Session");
        assert_eq!(again, first);
    }
    assert_eq!(f.commits(), saved, "a repeated INVITE writes nothing");
    // Another call is another Session and reads nothing of the first.
    let other = f.invite("call-2").unwrap();
    assert_ne!(other.session.id, first.session.id);
    assert_eq!(f.commits(), saved + 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_admitted_call_is_one_durable_commit() {
    let f = Fixture::new(Limits::default()).await;
    let before = f.commits();
    let call = f.invite("call-1").unwrap();
    assert_eq!(call.session.state, "accepted");
    assert_eq!(
        f.commits(),
        before + 1,
        "the invitation and the acceptance are saved together"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_session_is_named_after_the_call_and_never_at_random() {
    let f = Fixture::new(Limits::default()).await;
    let name = IncomingCallName::new("trunk-a", "call-1", "from-tag", "+15550100").unwrap();
    let call = f.invite("call-1").unwrap();
    assert_eq!(call.session.id, name.session_id());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refused_call_writes_nothing_and_holds_no_place() {
    let mut f = Fixture::new(Limits::default()).await;
    let before = f.commits();
    // A credential that may not invite, a conversation the route does not
    // name, and a name that is no name.
    assert_eq!(
        f.invite_as(&f.messaging.id, &f.room, "call-1")
            .unwrap_err()
            .code,
        "forbidden"
    );
    assert!(f
        .invite_as(&f.caller.id, "other-conversation", "call-1")
        .is_err());
    assert_eq!(f.invite("").unwrap_err().code, "invalid-request");
    // The administrator disabled the assistant's route.
    f.route.enabled = false;
    f.store.configure_route(&f.admin.id, &f.route).unwrap();
    let configured = f.commits();
    assert_eq!(f.invite("call-1").unwrap_err().code, "forbidden");
    assert_eq!(f.commits(), configured);
    assert!(
        configured > before,
        "only the administrator's change was saved"
    );
    assert!(f.drained());
    // The refusals reserved no name: the same call is admitted once allowed.
    f.route.enabled = true;
    f.store.configure_route(&f.admin.id, &f.route).unwrap();
    let saved = f.commits();
    f.invite("call-1").unwrap();
    assert_eq!(f.commits(), saved + 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_call_over_the_limit_is_refused_and_an_ended_call_gives_its_place_back() {
    let mut limits = Limits::default();
    limits.sessions = 1;
    let f = Fixture::new(limits).await;
    let first = f.invite("call-1").unwrap();
    let saved = f.commits();
    assert_eq!(f.invite("call-2").unwrap_err().code, "capacity-exceeded");
    assert_eq!(f.commits(), saved, "a call over the limit writes nothing");
    // The repeated first call is no second call.
    assert_eq!(f.invite("call-1").unwrap().session.id, first.session.id);
    f.store
        .end_routed_inbound_session(&first.session.id, "caller-hung-up")
        .unwrap();
    assert!(f.drained(), "the ended call holds no place in the Store");
    // An ended Session no longer counts against the limit: the next call
    // is admitted, in one commit, and takes the one place.
    let saved = f.commits();
    let second = f.invite("call-2").unwrap();
    assert_ne!(second.session.id, first.session.id);
    assert_eq!(f.commits(), saved + 1, "the next call is one commit");
    // While that call is open the limit holds again, and the refusal
    // writes nothing.
    let saved = f.commits();
    assert_eq!(f.invite("call-3").unwrap_err().code, "capacity-exceeded");
    assert_eq!(f.commits(), saved, "a call over the limit writes nothing");
    // The refused call left no place behind: once the open call has
    // ended, the Store holds none.
    f.store
        .end_routed_inbound_session(&second.session.id, "caller-hung-up")
        .unwrap();
    assert!(f.drained(), "a refused call holds no place in the Store");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_name_whose_session_ended_is_refused_and_never_opened_again() {
    let f = Fixture::new(Limits::default()).await;
    let first = f.invite("call-1").unwrap();
    f.store
        .end_routed_inbound_session(&first.session.id, "caller-hung-up")
        .unwrap();
    let saved = f.commits();
    for _ in 0..2 {
        assert_eq!(f.invite("call-1").unwrap_err().code, "gone");
    }
    assert_eq!(f.commits(), saved);
    assert!(f.drained());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_same_call_from_two_sides_at_once_is_one_session_and_one_commit() {
    let f = Arc::new(Fixture::new(Limits::default()).await);
    let before = f.commits();
    let mut tasks = Vec::new();
    for _ in 0..4 {
        let f = f.clone();
        tasks.push(tokio::task::spawn_blocking(move || f.invite("call-1")));
    }
    let mut sessions = std::collections::HashSet::new();
    for task in tasks {
        match task.await.unwrap() {
            Ok(call) => {
                sessions.insert(call.session.id);
            }
            // Told to come back while the first INVITE is being decided.
            Err(error) => assert_eq!(error.code, "authority-busy"),
        }
    }
    assert_eq!(sessions.len(), 1);
    assert_eq!(f.commits(), before + 1);
    assert_eq!(
        f.invite("call-1").unwrap().session.id,
        *sessions.iter().next().unwrap()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_route_that_names_a_session_joins_it_as_before_and_writes_nothing() {
    let f = Fixture::new(Limits::default()).await;
    let call = f.invite("call-1").unwrap();
    let saved = f.commits();
    let joined = f
        .store
        .admit_configured_session(&f.caller.id, &f.room, &f.bot, &call.session.id)
        .unwrap();
    assert_eq!(joined.session.id, call.session.id);
    assert_eq!(joined.credential_id, f.caller.id);
    assert_eq!(joined.caller_identity_id, f.human);
    for (credential, room, session) in [
        (
            f.messaging.id.as_str(),
            f.room.as_str(),
            call.session.id.as_str(),
        ),
        (
            f.caller.id.as_str(),
            "other-conversation",
            call.session.id.as_str(),
        ),
        (f.caller.id.as_str(), f.room.as_str(), "no-such-session"),
    ] {
        assert!(f
            .store
            .admit_configured_session(credential, room, &f.bot, session)
            .is_err());
    }
    assert_eq!(f.commits(), saved);
}

/// What every installed host is told. The assistant's host starts its one
/// leg from an acceptance and dials nobody; a host that dials out does so
/// for an invitation.
#[derive(Default)]
struct Told(std::sync::Mutex<Vec<connect_service::SessionInitialization>>);

#[async_trait::async_trait]
impl connect_service::SessionInitializer for Told {
    async fn initialize(
        &self,
        request: connect_service::SessionInitialization,
    ) -> connect_protocol::Result<()> {
        self.0.lock().unwrap().push(request);
        Ok(())
    }
    fn cancel(&self) {}
    async fn drain(&self) -> connect_protocol::Result<()> {
        Ok(())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_call_starts_one_assistant_leg_and_asks_no_host_to_dial_out() {
    use connect_protocol::session_control::Action;
    let f = Fixture::new(Limits::default()).await;
    let told = Arc::new(Told::default());
    f.service
        .install_session_initializer("recording-host", told.clone())
        .unwrap();
    let call = f.invite("call-1").unwrap();
    let seen = || told.0.lock().unwrap().clone();
    for _ in 0..200 {
        if !seen().is_empty() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    // The repeated INVITE and a refused call tell the hosts nothing.
    f.invite("call-1").unwrap();
    assert!(f.invite_as(&f.messaging.id, &f.room, "call-9").is_err());
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    let seen = seen();
    assert_eq!(seen.len(), 1, "one notification for one call");
    let only = &seen[0];
    assert_eq!(only.credential_id, f.route.credential_id);
    assert_eq!(only.request.session_id, call.session.id);
    assert_eq!(only.request.conversation_id, f.room);
    assert!(matches!(only.request.action, Action::Accept { .. }));
    assert!(
        !seen
            .iter()
            .any(|told| matches!(told.request.action, Action::Invite { .. })),
        "no host is handed an invitation it could dial out for"
    );
    // The assistant's host finds its join from exactly this notification.
    let resolved = f
        .store
        .vapi_session_route(&f.caller.id, &call.session.id)
        .unwrap()
        .unwrap();
    assert_eq!(resolved.assistant_identity_id, f.bot);
    assert_eq!(resolved.assistant_id, f.route.target);
}

/// Follow both callers all the way to the live owner. The operation ID and
/// reason are deliberately identical to those the route would choose.
#[cfg(feature = "test-support")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn only_a_routed_shutdown_selects_the_shutdown_row_and_replay_never_joins_twice() {
    use connect_protocol::session_control::{Action, Request};
    let f = Fixture::new(Limits::default()).await;
    let public = f.invite("public-end").unwrap().session.id;
    let routed = f.invite("shutdown").unwrap().session.id;
    let mut rows = f.service.session_end_rows_for_test().unwrap();
    let end = |sid: &str| Operation::SessionControl {
        request: Request {
            operation_id: format!("route-end-{sid}"),
            conversation_id: f.room.clone(),
            session_id: sid.into(),
            expected_revision: Some(
                f.store
                    .session_view(&f.caller.id, &f.room, sid)
                    .unwrap()
                    .topology_revision,
            ),
            by_participant: None,
            action: Action::End {
                reason_code: 0,
                reason: "server-shutdown".into(),
            },
        },
    };
    let saved = f.commits();
    let error = f
        .service
        .execute(f.messaging.id.clone(), end(&routed))
        .await
        .unwrap_err();
    assert_eq!(error.code, "forbidden");
    assert!(rows.try_recv().is_err());
    assert_eq!(f.commits(), saved);

    let public_end = end(&public);
    let first = f
        .service
        .execute(f.caller.id.clone(), public_end.clone())
        .await
        .unwrap();
    assert!(matches!(&first, Outcome::SessionControl(result) if result.session.state == "ended"));
    assert_eq!(rows.try_recv().unwrap(), (public, "ORCH-END/session.end"));
    let saved = f.commits();
    assert_eq!(
        f.service
            .execute(f.caller.id.clone(), public_end)
            .await
            .unwrap(),
        first
    );
    assert_eq!(f.commits(), saved);
    assert!(!f.drained());

    let ended = f
        .store
        .end_routed_inbound_session(&routed, "server-shutdown")
        .unwrap();
    assert_eq!(ended.state, "ended");
    assert_eq!(ended.ended_reason.as_deref(), Some("server-shutdown"));
    assert_eq!(
        rows.try_recv().unwrap(),
        (routed.clone(), "ORCH-END/shutdown")
    );
    assert!(f.drained());
    let saved = f.commits();
    assert_eq!(
        f.store
            .end_routed_inbound_session(&routed, "media-leg-ended")
            .unwrap(),
        ended
    );
    assert_eq!(f.commits(), saved);
    assert!(rows.try_recv().is_err());

    // A physical loss that wins first keeps its own original on shutdown.
    let lost = f.invite("media-end").unwrap().session.id;
    let original = f
        .store
        .end_routed_inbound_session(&lost, "media-leg-ended")
        .unwrap();
    assert_eq!(original.ended_reason.as_deref(), Some("media-leg-ended"));
    assert_eq!(
        rows.try_recv().unwrap(),
        (lost.clone(), "ORCH-END/session.end")
    );
    let saved = f.commits();
    assert_eq!(
        f.store
            .end_routed_inbound_session(&lost, "server-shutdown")
            .unwrap(),
        original
    );
    assert_eq!(f.commits(), saved);
    assert!(rows.try_recv().is_err());
    assert!(f.drained());
}
