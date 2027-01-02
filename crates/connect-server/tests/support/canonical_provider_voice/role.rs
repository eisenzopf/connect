//! A telephone provider mixes its own call and cannot follow a role. While
//! such a call is open the roles of its two people stay, and the call goes on.
use super::*;
use connect_client::{canonical::CanonicalHttpClient, ClientError};
use connect_protocol::{
    events::{ProviderCallState, SnapshotItem},
    session_control::{Action, Request},
};

#[path = "waits.rs"]
mod waits;
#[path = "waits_rights.rs"]
mod waits_rights;

/// `unsupported-feature` of the server, as the SDK names every 501.
const UNSUPPORTED: &str = "unsupported-command";

/// A provider with an id for every call. Each start waits for a permit.
struct Line {
    permits: tokio::sync::Semaphore,
    starts: AtomicUsize,
    ends: AtomicUsize,
    ended: AtomicBool,
}
impl Line {
    fn new(permits: usize) -> Arc<Self> {
        Arc::new(Self {
            permits: tokio::sync::Semaphore::new(permits),
            starts: AtomicUsize::new(0),
            ends: AtomicUsize::new(0),
            ended: AtomicBool::new(false),
        })
    }
    fn call(&self, id: &str, state: &str) -> RemoteCall {
        RemoteCall {
            id: id.into(),
            state: state.into(),
            control_url: Some(format!("https://fixture.vapi.ai/{id}/control")),
            ended_reason: None,
        }
    }
}
#[async_trait::async_trait]
impl VoiceConnector for Line {
    fn voice_manifest(&self) -> connect_connector_api::manifest::Manifest {
        Driver::new(false, false).voice_manifest()
    }
    fn voice_configuration(&self) -> std::collections::BTreeMap<String, String> {
        Driver::new(false, false).voice_configuration()
    }
    fn normalize(&self, id: &str, call: &RemoteCall) -> std::result::Result<Observation, Failure> {
        Driver::new(false, false).normalize(id, call)
    }
    async fn inbound(
        &self,
        _: &VoiceQuery,
    ) -> std::result::Result<Vec<connect_connector_api::InboundCall>, Failure> {
        panic!("VoiceDiscover was not declared")
    }
    async fn start(&self, _: &VoiceStart) -> std::result::Result<RemoteCall, Failure> {
        let number = self.starts.fetch_add(1, Ordering::SeqCst);
        self.permits.acquire().await.unwrap().forget();
        let id = format!("12345678-1234-1234-1234-{number:012}");
        Ok(self.call(&id, "queued"))
    }
    async fn status(&self, id: &str) -> std::result::Result<RemoteCall, Failure> {
        let over = self.ended.load(Ordering::SeqCst);
        Ok(self.call(id, if over { "ended" } else { "in-progress" }))
    }
    async fn end(&self, id: &str, _: Option<&str>) -> std::result::Result<RemoteCall, Failure> {
        self.ends.fetch_add(1, Ordering::SeqCst);
        Ok(self.call(id, "ended"))
    }
}

/// The assistant opens every Session and gives the roles. The third person
/// is in the Session, but not in the provider's call.
struct Room {
    f: Fixture,
    policy: ProviderSessionVoicePolicy,
    cid: String,
    assistant: CanonicalHttpClient,
    phone: CanonicalHttpClient,
    third: CanonicalHttpClient,
    third_key: String,
    third_identity: String,
    /// Participants: the assistant, the person on the phone, the third.
    people: [String; 3],
}

async fn http(f: &Fixture, credential: String) -> CanonicalHttpClient {
    let mut config = canonical_http_config(f);
    config.credential = credential;
    CanonicalHttpClient::open(config).await.unwrap()
}

/// A Conversation of the three, with their participants in it.
async fn conversation(
    f: &Fixture,
    assistant: &mut CanonicalHttpClient,
    third: &str,
    name: &str,
) -> (String, [String; 3]) {
    let mut input = connect_client::conversations::CreateRequest::persistent(vec![
        f.peer.identity_id.clone(),
        third.into(),
    ]);
    input.tenant_id = Some("tnt_default".into());
    let room = assistant.create_conversation(name, input).await.unwrap();
    let people = [&f.client.identity_id, &f.peer.identity_id, third].map(|identity| {
        let mut all = room.participants.iter();
        let member = all.find(|p| p.identity_id == *identity).unwrap();
        member.participant_id.clone()
    });
    (room.id, people)
}

fn refused<T: std::fmt::Debug>(result: connect_client::Result<T>, code: &str, case: &str) {
    assert!(
        matches!(&result, Err(ClientError::Application(e)) if e.code == code),
        "{case}: {result:?}"
    );
}

impl Room {
    async fn open() -> Self {
        let (f, policy) = setup().await;
        let third = f.server.durable_identity("provider-third").await.id;
        let until = chrono::Utc::now().timestamp() + 600;
        let store = &f.server.store;
        let key = |id: &str| store.issue(id, Scope::operator(), until).unwrap().token;
        let (phone_key, third_key) = (key(&f.peer.identity_id), key(&third));
        let mut assistant = http(&f, f.client.credential.clone()).await;
        let (cid, people) = conversation(&f, &mut assistant, &third, "role-room").await;
        Self {
            phone: http(&f, phone_key).await,
            third: http(&f, third_key.clone()).await,
            third_key,
            third_identity: third,
            cid,
            f,
            policy,
            assistant,
            people,
        }
    }

    fn worker(&self, line: &Arc<Line>) -> Worker {
        let route = ProviderVoiceRoute {
            policy: self.policy.clone(),
            driver: line.clone(),
            automatic_outbound: true,
        };
        Worker::with_routes(&self.f.server.service, vec![route]).unwrap()
    }

    fn command(&self, sid: &str, id: &str, revision: Option<u64>, action: Action) -> Request {
        Request {
            operation_id: id.into(),
            conversation_id: self.cid.clone(),
            session_id: sid.into(),
            by_participant: None,
            expected_revision: revision,
            action,
        }
    }

    fn invite(&self, sid: &str, revision: Option<u64>, who: &[usize]) -> Request {
        let id = format!("{sid}-invite-{}", revision.map_or(0, |r| r + 1));
        let action = Action::Invite {
            participants: who.iter().map(|who| self.people[*who].clone()).collect(),
            medium: "voice".into(),
            intent: "call".into(),
            capabilities: json!({"audio":["g.711-mu"]}),
        };
        self.command(sid, &id, revision, action)
    }

    fn role(&self, sid: &str, id: &str, revision: u64, who: usize, role: &str) -> Request {
        let action = Action::Role {
            participant_id: self.people[who].clone(),
            role: role.into(),
        };
        self.command(sid, id, Some(revision), action)
    }

    fn accept(&self, sid: &str, id: &str, revision: u64) -> Request {
        let capabilities = json!({"audio":["g.711-mu"]});
        self.command(sid, id, Some(revision), Action::Accept { capabilities })
    }

    /// The Session as everybody reads it: its revision and all roles in it.
    async fn session(&mut self, sid: &str) -> (u64, Vec<(String, String)>) {
        let all = serde_json::from_value(json!({})).unwrap();
        let page = self.assistant.conversation_snapshot(&self.cid, all).await;
        let (mut revision, mut roles) = (None, Vec::new());
        for item in page.unwrap().items {
            match serde_json::from_value(item).unwrap() {
                SnapshotItem::Session(s) if s.id == sid => revision = Some(s.topology_revision),
                SnapshotItem::SessionParticipant(p) if p.session_id == sid => {
                    roles.push((p.participant_id, p.role))
                }
                _ => {}
            }
        }
        roles.sort();
        (revision.unwrap(), roles)
    }

    async fn provider(&mut self, sid: &str, want: ProviderCallState) {
        let until = tokio::time::Instant::now() + Duration::from_secs(6);
        loop {
            let found = self.provider_now(sid).await;
            if found == Some(want) {
                return;
            }
            let late = tokio::time::Instant::now() >= until;
            assert!(!late, "{sid}: {found:?}, not {want:?}");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    async fn provider_now(&mut self, sid: &str) -> Option<ProviderCallState> {
        let all = serde_json::from_value(json!({})).unwrap();
        let page = self.assistant.conversation_snapshot(&self.cid, all).await;
        page.unwrap().items.into_iter().find_map(|item| {
            match serde_json::from_value(item).unwrap() {
                SnapshotItem::ProviderCall(c) if c.session_id == sid => Some(c.state),
                _ => None,
            }
        })
    }

    /// Both people of the provider's call keep their role, whatever is asked.
    async fn roles_stay(&mut self, sid: &str, when: &str) {
        let before = self.session(sid).await;
        for who in [0, 1] {
            for role in ["observer", "speaker"] {
                let id = format!("{sid}-{when}-{who}-{role}");
                let request = self.role(sid, &id, before.0, who, role);
                let answer = self.assistant.session_command(request).await;
                refused(answer, UNSUPPORTED, &id);
            }
        }
        assert_eq!(self.session(sid).await, before, "{when}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_role_change_is_refused_while_a_provider_call_is_open_and_the_call_goes_on() {
    let mut r = Room::open().await;
    let (first, second) = ("role-call", "role-other");
    // The assistant and the third person talk before the phone is called.
    let request = r.invite(first, None, &[2]);
    r.assistant.session_command(request).await.unwrap();
    let request = r.accept(first, "third-accepts", 0);
    r.third.session_command(request).await.unwrap();
    let early = r.role(first, "early", 1, 0, "speaker");
    let receipt = r.assistant.session_command(early.clone()).await.unwrap();

    let line = Line::new(0);
    let worker = r.worker(&line);
    let request = r.invite(first, Some(2), &[1]);
    r.assistant.session_command(request).await.unwrap();
    r.provider(first, ProviderCallState::Starting).await;
    let request = r.accept(first, "phone-accepts", 3);
    r.phone.session_command(request).await.unwrap();
    r.roles_stay(first, "starting").await;
    line.permits.add_permits(1);
    r.provider(first, ProviderCallState::Active).await;
    r.roles_stay(first, "active").await;
    // A change that was saved before the call is still answered as it was.
    let again = r.assistant.session_command(early).await.unwrap();
    assert_eq!(again, receipt);

    // The third person is not in the provider's call, and the same two people
    // are also in a Session that has none.
    let request = r.role(first, "third-observes", 4, 2, "observer");
    r.assistant.session_command(request).await.unwrap();
    let request = r.invite(second, None, &[0, 1]);
    r.third.session_command(request).await.unwrap();
    let request = r.accept(second, "assistant-in-other", 0);
    r.assistant.session_command(request).await.unwrap();
    let request = r.accept(second, "phone-in-other", 1);
    r.phone.session_command(request).await.unwrap();
    for (who, revision) in [(0, 2), (1, 3)] {
        let id = format!("other-observes-{who}");
        let request = r.role(second, &id, revision, who, "observer");
        r.third.session_command(request).await.unwrap();
    }
    r.provider(first, ProviderCallState::Active).await;
    assert_eq!(line.starts.load(Ordering::SeqCst), 1);
    assert_eq!(line.ends.load(Ordering::SeqCst), 0);

    // The person hangs up. The Session goes on, and roles are free again.
    line.ended.store(true, Ordering::SeqCst);
    worker.request_reconciliation().unwrap();
    r.provider(first, ProviderCallState::Ended).await;
    for (who, revision) in [(0, 5), (1, 6)] {
        let id = format!("after-{who}");
        let request = r.role(first, &id, revision, who, "observer");
        r.assistant.session_command(request).await.unwrap();
    }
    worker.shutdown().await.unwrap();
    assert_eq!(line.ends.load(Ordering::SeqCst), 0);
    r.f.server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_role_change_is_refused_while_the_state_of_a_provider_call_is_unknown_and_after_a_restart(
) {
    let mut r = Room::open().await;
    let sid = "role-unknown";
    let request = r.invite(sid, None, &[2]);
    r.assistant.session_command(request).await.unwrap();
    let request = r.accept(sid, "third-accepts", 0);
    r.third.session_command(request).await.unwrap();
    let route = ProviderVoiceRoute {
        policy: r.policy.clone(),
        driver: Driver::new(true, false),
        automatic_outbound: true,
    };
    let worker = Worker::with_routes(&r.f.server.service, vec![route]).unwrap();
    let request = r.invite(sid, Some(1), &[1]);
    r.assistant.session_command(request).await.unwrap();
    r.provider(sid, ProviderCallState::Unknown).await;
    let request = r.accept(sid, "phone-accepts", 2);
    r.phone.session_command(request).await.unwrap();
    r.roles_stay(sid, "unknown").await;
    let open = worker.shutdown().await.unwrap_err().code;
    assert_eq!(open, "reconciliation-required");

    assert!(r.f.server.shutdown().await.is_err());
    r.f.server = RunningCanonicalServer::start(r.f.config.clone())
        .await
        .unwrap();
    r.assistant = http(&r.f, r.f.client.credential.clone()).await;
    r.third = http(&r.f, r.third_key.clone()).await;
    r.provider(sid, ProviderCallState::Unknown).await;
    r.roles_stay(sid, "restarted").await;
    r.f.server.shutdown().await.unwrap();
}

/// Somebody calls the assistant. With one room for such calls it is taken
/// there at once. With two it waits, and the owner picks it up into one.
async fn an_incoming_call_keeps_both_roles(picked_up: bool) {
    use connect_client::application::{ApplicationClient, ApplicationClientConfig};
    use connect_protocol::incoming_contacts::*;
    let mut r = Room::open().await;
    let driver = Arc::new(IncomingDriver {
        control: Driver::new(false, false),
        scans: AtomicUsize::new(0),
        scan_events: tokio::sync::watch::channel(0).0,
        created_at: std::sync::OnceLock::new(),
    });
    let route = ProviderVoiceRoute {
        policy: r.policy.clone(),
        driver: driver.clone(),
        automatic_outbound: false,
    };
    let taken_in = |id: &str, cid: &str| connect_store::ProviderVoiceIngressPolicy {
        id: id.into(),
        conversation_id: cid.into(),
        policy: r.policy.clone(),
    };
    let mut rooms = vec![taken_in("incoming-first", &r.cid)];
    if picked_up {
        let third = r.third_identity.clone();
        let (cid, people) = conversation(&r.f, &mut r.assistant, &third, "other-room").await;
        rooms.push(taken_in("incoming-second", &cid));
        (r.cid, r.people) = (cid, people);
    }
    let worker = Worker::with_routes_and_ingress(&r.f.server.service, vec![route], rooms).unwrap();
    let late = tokio::time::Instant::now() + Duration::from_secs(6);
    if picked_up {
        let config = ApplicationClientConfig {
            endpoint: r.f.server.http_address.unwrap(),
            credential: r.f.client.credential.clone(),
            expires_at: chrono::Utc::now() + chrono::Duration::minutes(5),
            timeout_ms: 5000,
        };
        let mut owner = ApplicationClient::open(config).await.unwrap();
        let waiting = loop {
            let list = IncomingContactCommand::List {
                after: None,
                limit: 32,
            };
            let IncomingContactOutcome::Page { page } =
                owner.incoming_contact_command(list).await.unwrap()
            else {
                panic!()
            };
            if let Some(contact) = page.contacts.into_iter().next() {
                break contact;
            }
            assert!(tokio::time::Instant::now() < late, "no call waits");
            tokio::time::sleep(Duration::from_millis(20)).await;
        };
        let mut all = waiting.candidates.iter();
        let chosen = all.find(|c| c.conversation_id == r.cid).unwrap();
        let pick = IncomingContactCommand::Resolve(IncomingContactSelection {
            operation_id: "pick-up".into(),
            contact_id: waiting.id.clone(),
            candidate_id: chosen.id.clone(),
            expected_revision: 0,
        });
        owner.incoming_contact_command(pick).await.unwrap();
    }
    let sid = loop {
        let all = serde_json::from_value(json!({})).unwrap();
        let page = r.assistant.conversation_snapshot(&r.cid, all).await;
        let found =
            page.unwrap().items.into_iter().find_map(|item| {
                match serde_json::from_value(item).unwrap() {
                    SnapshotItem::ProviderCall(c) => Some(c.session_id),
                    _ => None,
                }
            });
        if let Some(sid) = found {
            break sid;
        }
        assert!(tokio::time::Instant::now() < late, "no call came in");
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    r.provider(&sid, ProviderCallState::Active).await;
    let revision = r.session(&sid).await.0;
    let request = r.accept(&sid, "phone-accepts", revision);
    r.phone.session_command(request).await.unwrap();
    r.roles_stay(&sid, "incoming").await;
    // The next search finds the same call, and it goes on.
    let scans = driver.scans.load(Ordering::SeqCst);
    worker.request_reconciliation().unwrap();
    driver.wait_for_scan(scans).await;
    r.provider(&sid, ProviderCallState::Active).await;
    r.roles_stay(&sid, "incoming-seen-again").await;
    assert_eq!(driver.control.ends.load(Ordering::SeqCst), 0);

    // The caller hangs up, and roles are free again.
    driver.control.ended.store(true, Ordering::SeqCst);
    worker.request_reconciliation().unwrap();
    r.provider(&sid, ProviderCallState::Ended).await;
    for who in [0, 1] {
        let revision = r.session(&sid).await.0;
        let request = r.role(&sid, &format!("after-{who}"), revision, who, "observer");
        r.assistant.session_command(request).await.unwrap();
    }
    worker.shutdown().await.unwrap();
    assert_eq!(driver.control.starts.load(Ordering::SeqCst), 0);
    assert_eq!(driver.control.ends.load(Ordering::SeqCst), 0);
    r.f.server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_role_change_is_refused_during_an_incoming_provider_call_and_the_call_goes_on() {
    an_incoming_call_keeps_both_roles(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_role_change_is_refused_during_a_picked_up_provider_call_and_the_call_goes_on() {
    an_incoming_call_keeps_both_roles(true).await;
}

/// The call is being prepared while the role is given. Whichever is first,
/// an observer is never in an open call. Chance decides eight times. Each
/// order is also made once, so that both have been seen.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_provider_call_and_a_role_at_the_same_moment_are_never_both_accepted() {
    let mut r = Room::open().await;
    let line = Line::new(64);
    let (mut calls, mut roles) = (0, 0);
    let worker = r.worker(&line);
    // Made once each: a call that waits while the role is given, and a role
    // that is asked for once the call is open.
    let observes = |r: &Room, sid: &str| r.role(sid, &format!("{sid}-o"), 2, 0, "observer");
    let made = ["role-made-first", "call-made-first"];
    for sid in made {
        let request = r.invite(sid, None, &[2]);
        r.assistant.session_command(request).await.unwrap();
        let request = r.accept(sid, &format!("{sid}-accept"), 0);
        r.third.session_command(request).await.unwrap();
        let store = r.f.server.store.clone();
        let being_given = (sid == made[0]).then(|| {
            let role = store.change_provider_role(&r.cid, sid, &r.people[0]);
            role.unwrap().unwrap()
        });
        let request = r.invite(sid, Some(1), &[1]);
        r.assistant.session_command(request).await.unwrap();
        let request = observes(&r, sid);
        if being_given.is_some() {
            r.assistant.session_command(request).await.unwrap();
            roles += 1;
        } else {
            r.provider(sid, ProviderCallState::Active).await;
            let refusal = r.assistant.session_command(request).await;
            refused(refusal, UNSUPPORTED, sid);
            calls += 1;
        }
    }
    for round in 0..8 {
        let sid = format!("role-race-{round}");
        let request = r.invite(&sid, None, &[2]);
        r.assistant.session_command(request).await.unwrap();
        let request = r.accept(&sid, &format!("{sid}-accept"), 0);
        r.third.session_command(request).await.unwrap();
        let request = r.invite(&sid, Some(1), &[1]);
        r.assistant.session_command(request).await.unwrap();
        tokio::time::sleep(Duration::from_millis(round)).await;
        let request = r.role(&sid, &format!("{sid}-observes"), 2, 0, "observer");
        match r.assistant.session_command(request).await {
            Ok(_) => {
                roles += 1;
                tokio::time::sleep(Duration::from_millis(300)).await;
                let state = r.provider_now(&sid).await;
                assert!(state.is_none(), "{sid}: an observer in a call, {state:?}");
            }
            refusal => {
                refused(refusal, UNSUPPORTED, &sid);
                calls += 1;
                r.provider(&sid, ProviderCallState::Active).await;
            }
        }
    }
    let state = r.provider_now(made[0]).await;
    assert!(state.is_none(), "an observer in a call, {state:?}");
    println!("the call was first {calls} times, the role {roles} times, one of each was made");
    assert!(calls > 0 && roles > 0, "only one order: {calls} {roles}");
    assert_eq!(line.starts.load(Ordering::SeqCst), calls);
    assert_eq!(line.ends.load(Ordering::SeqCst), 0);
    worker.shutdown().await.unwrap();
    r.f.server.shutdown().await.unwrap();
}
