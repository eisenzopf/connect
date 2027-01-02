//! What callers hear, and what an operation says, when a consultation, a
//! return or a handoff does not switch, or switches and nobody can save it.
use super::*;
use connect_service::{SwitchFault, SwitchFaults};
use private_ways_out::live;
use replace_support::Call;

const REFUSED_CONSULTATION: &str = "native-consultation-not-applied";
const REFUSED_RETURN: &str = "native-consultation-return-not-applied";
const REFUSED_HANDOFF: &str = "native-handoff-not-applied";

/// Two people on a call, and one more who can be consulted.
pub(super) struct Scene {
    pub(super) desk: Desk,
    candidate: CanonicalClient,
    faults: Arc<SwitchFaults>,
    at_caller: Arrivals,
    at_agent: Arrivals,
    at_consulted: Arrivals,
    /// What the agent says now.
    agent: Arc<AtomicU8>,
    epoch: Instant,
}
impl Scene {
    pub(super) async fn new() -> (Call, Self) {
        let _ = tracing_subscriber::fmt()
            .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
            .with_test_writer()
            .try_init();
        let mut call = replace_support::call().await;
        let (desk, candidate) = Desk::new(&mut call).await;
        let scene = Self {
            faults: call.f.server.service.switch_faults_for_test().unwrap(),
            at_caller: listen(&call.retained),
            at_agent: listen(&call.old),
            at_consulted: listen(&candidate),
            agent: Arc::new(AtomicU8::new(PUBLIC)),
            epoch: Instant::now() + Duration::from_millis(20),
            desk,
            candidate,
        };
        (call, scene)
    }
    pub(super) fn voices(&self) -> (Arc<AtomicU8>, Instant) {
        (self.agent.clone(), self.epoch)
    }
    async fn ask(&mut self, call: &Call, name: &str) -> Leg {
        let connection = format!("leg-{name}");
        let (desk, candidate) = (&mut self.desk, &mut self.candidate);
        desk.consult(call, candidate, name, &connection).await
    }
    /// A consultation completes once both have been heard.
    pub(super) async fn consult(&mut self, call: &Call, name: &str) -> Leg {
        let leg = self.ask(call, name).await;
        let on_leg = (&self.candidate, leg.handle, CONSULTED);
        speaking(on_leg, self.epoch, self.desk.settled(call, name)).await;
        leg
    }
    pub(super) async fn public(&self, mark: u8, what: &str) {
        self.agent.store(mark, Ordering::Release);
        let from = Instant::now();
        heard_at_least(&self.at_caller, mark, 50, SOON, what).await;
        heard_after(&self.at_agent, CALLER, from, what).await;
    }
    pub(super) async fn private(&self, leg: &Leg, mark: u8, what: &str) {
        self.agent.store(mark, Ordering::Release);
        let from = Instant::now();
        speaking(
            (&self.candidate, leg.handle, CONSULTED),
            self.epoch,
            async {
                heard_at_least(&self.at_consulted, mark, 50, SOON, what).await;
                heard_after(&self.at_agent, CONSULTED, from, what).await;
            },
        )
        .await;
        silent(&self.at_caller, &[mark, CONSULTED], what);
    }
    async fn refused(&mut self, call: &Call, operation: &str, code: &str) {
        let ended = self.desk.ended(call, operation, "failed").await;
        assert!(self.faults.happened(), "{operation}: {ended}");
        assert_eq!(ended["problem"]["code"], code, "{ended}");
    }
    async fn record(&mut self, call: &Call, operation: &str) -> Value {
        let scope = replace_support::scope(&call.cid, Some(PRIMARY), None);
        let record = self.desk.controller.operation_get(operation, scope).await;
        serde_json::to_value(record.unwrap()).unwrap()
    }
    /// The saved roles in this call of who hands over and who takes over.
    async fn roles(&mut self, call: &Call) -> [String; 2] {
        use connect_client::events::SnapshotItem;
        let all = serde_json::from_value(json!({"limit":100})).unwrap();
        let page = self.desk.controller.conversation_snapshot(&call.cid, all);
        let page = page.await.unwrap();
        assert!(!page.has_more);
        let mut roles = std::collections::BTreeMap::new();
        for item in page.items {
            if let SnapshotItem::SessionParticipant(p) = serde_json::from_value(item).unwrap() {
                if p.session_id == replace_support::SESSION {
                    roles.insert(p.participant_id, p.role);
                }
            }
        }
        [&self.desk.primary, &self.desk.target].map(|p| roles[p].clone())
    }
    async fn state(&mut self, call: &Call, operation: &str) -> String {
        let record = self.record(call, operation).await;
        record["state"].as_str().unwrap().to_owned()
    }
    /// For half a second, no status request says that the operation failed,
    /// was cancelled or is done.
    async fn stays_open(&mut self, call: &Call, operation: &str) {
        let until = Instant::now() + Duration::from_millis(500);
        while Instant::now() < until {
            let record = self.record(call, operation).await;
            assert!(
                matches!(record["state"].as_str(), Some("preparing" | "unknown")),
                "{record}"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
    /// The agent asks to end the Session as it stands now.
    async fn ask_end(&self, call: &mut Call, name: &str) -> Result<(), String> {
        let revision = replace_support::topology_revision(call).await;
        let end = request(
            &call.cid,
            name,
            revision,
            Action::End {
                reason_code: 200,
                reason: "finished".into(),
            },
        );
        let ended = call.old.session_command(end).await;
        ended.map(drop).map_err(|error| format!("{error:?}"))
    }
    /// The agent ends the Session and nobody hears anybody any more.
    async fn hang_up(&self, call: &mut Call) {
        self.ask_end(call, "hang-up").await.unwrap();
        self.nobody_hears(call).await;
    }
    async fn nobody_hears(&self, call: &Call) {
        on_air(call, self.voices(), self.quiet()).await;
    }
    /// Everybody may speak for this long and nobody is heard.
    async fn silent_for(&self, call: &Call, time: Duration) {
        on_air(call, self.voices(), async {
            // Packets already on the wire may still arrive.
            tokio::time::sleep(Duration::from_millis(300)).await;
            let from = Instant::now();
            tokio::time::sleep(time).await;
            for heard in [&self.at_caller, &self.at_agent, &self.at_consulted] {
                let late = heard.lock().unwrap().iter().filter(|a| a.0 > from).count();
                assert_eq!(late, 0, "somebody is heard after the hang-up");
            }
        })
        .await;
    }
    /// The Session as the Conversation's snapshot holds it, read over HTTP.
    async fn session_read(&mut self, call: &Call) -> Value {
        let snapshot = self
            .desk
            .controller
            .conversation_snapshot(&call.cid, serde_json::from_value(json!({})).unwrap())
            .await
            .unwrap();
        let view = serde_json::to_value(&snapshot).unwrap();
        let items = view["items"].as_array().unwrap();
        let session = items.iter().find(|item| item["kind"] == "session");
        session.unwrap_or_else(|| panic!("no Session: {view}"))["data"].clone()
    }
    /// Nobody hears anybody from now on, while others may speak.
    async fn quiet(&self) {
        // Packets already on the wire may still arrive.
        tokio::time::sleep(Duration::from_millis(300)).await;
        let from = Instant::now();
        tokio::time::sleep(Duration::from_millis(500)).await;
        for heard in [&self.at_caller, &self.at_agent, &self.at_consulted] {
            let late = heard.lock().unwrap().iter().filter(|a| a.0 > from).count();
            assert_eq!(late, 0, "somebody is heard after the end");
        }
    }
    pub(super) async fn close(self, call: Call) {
        self.stop(call).await.unwrap();
    }
    /// A stopping server may report the one result that it could not save,
    /// and nothing else.
    async fn close_unsettled(self, call: Call) {
        if let Err(error) = self.stop(call).await {
            assert!(
                error
                    .to_string()
                    .contains("failed: canonical runtime retirement; public Session failure: None"),
                "{error}"
            );
        }
    }
    async fn stop(self, call: Call) -> anyhow::Result<()> {
        let _ = self.candidate.shutdown().await;
        let _ = call.old.shutdown().await;
        let _ = call.retained.shutdown().await;
        call.f.server.shutdown().await
    }
}
/// The caller and the agent speak while `story` runs.
pub(super) async fn on_air<T>(
    call: &Call,
    voices: (Arc<AtomicU8>, Instant),
    story: impl std::future::Future<Output = T>,
) -> T {
    on_air_counted(call, voices, &Default::default(), story).await
}
/// The same, and counts the sound packets that the agent sends.
async fn on_air_counted<T>(
    call: &Call,
    (agent, epoch): (Arc<AtomicU8>, Instant),
    sent: &AtomicU64,
    story: impl std::future::Future<Output = T>,
) -> T {
    let caller = AtomicU8::new(CALLER);
    tokio::select! {
        value = story => value,
        () = speaker(&call.retained, call.retained_handle, &caller, epoch) => unreachable!(),
        () = counted_speaker(&call.old, call.old_handle, &agent, epoch, sent) => unreachable!(),
    }
}
pub(super) async fn revoke(call: &Call, token: &str) {
    let (store, admin, token) = (
        call.f.server.store.clone(),
        call.f.admin.clone(),
        token.to_owned(),
    );
    tokio::task::spawn_blocking(move || {
        let admin = store.authenticate(&admin).unwrap();
        let credential = store.authenticate(&token).unwrap().credential_id;
        store.revoke(&admin, &credential).unwrap();
    })
    .await
    .unwrap();
}

/// The engine answers that it changed nothing. The operation says so, both
/// people hear whom they heard before, and the same step works when asked again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refused_switch_ends_as_failed_and_the_next_request_works() {
    let (call, mut scene) = Scene::new().await;
    let voices = scene.voices();
    on_air(&call, voices, async {
        let s = &mut scene;
        s.public(PUBLIC, "before").await;

        s.faults.arm(SwitchFault::Refused);
        s.ask(&call, "consult-refused").await;
        s.refused(&call, "consult-refused", REFUSED_CONSULTATION)
            .await;
        s.public(AGAIN, "after a refused consultation").await;
        silent(&s.at_consulted, &[PUBLIC, AGAIN, CALLER], "consulted");

        let leg = s.consult(&call, "consult").await;
        s.private(&leg, PRIVATE, "in private").await;

        s.faults.arm(SwitchFault::Refused);
        s.desk.ask_back(&call, &leg, "return-refused").await;
        s.refused(&call, "return-refused", REFUSED_RETURN).await;
        s.private(&leg, SECOND, "after a refused return").await;

        s.faults.arm(SwitchFault::Refused);
        s.desk.ask_hand_off(&call, &leg, "handoff-refused").await;
        s.refused(&call, "handoff-refused", REFUSED_HANDOFF).await;
        s.private(&leg, RETURNING, "after a refused handoff").await;

        let on_leg = (&s.candidate, leg.handle, TAKEN);
        speaking(on_leg, s.epoch, async {
            s.desk.hand_off(&call, &leg, "handoff").await;
            heard_at_least(&s.at_caller, TAKEN, 50, SOON, "the new speaker").await;
        })
        .await;
        silent(
            &s.at_caller,
            &[PRIVATE, SECOND, RETURNING, CONSULTED],
            "private audio was released",
        );
    })
    .await;
    scene.close(call).await;
}

/// The engine catches a panic that comes before its first effect. The call is
/// healthy, so it goes on and can be ended as usual. The engine no longer lets
/// these connections switch, so another handoff needs a new connection.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_handoff_that_crashes_before_its_switch_leaves_the_call_alone() {
    let (mut call, mut scene) = Scene::new().await;
    let voices = scene.voices();
    on_air(&call, voices, async {
        let s = &mut scene;
        let leg = s.consult(&call, "consult").await;
        s.private(&leg, PRIVATE, "in private").await;
        s.faults.arm(SwitchFault::Panics);
        s.desk.ask_hand_off(&call, &leg, "handoff").await;
        s.refused(&call, "handoff", REFUSED_HANDOFF).await;
        s.private(&leg, SECOND, "after the crash").await;
        assert_ne!(replace_support::session_now(&call).await.state, "ended");
    })
    .await;
    scene.hang_up(&mut call).await;
    scene.close(call).await;
}

/// After such a crash the engine distrusts these connections. A person who is
/// removed, or whose key is revoked, still goes silent at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn after_a_crash_in_the_engine_losing_access_still_stops_the_sound_at_once() {
    for removed in [true, false] {
        let (call, mut scene) = Scene::new().await;
        let voices = scene.voices();
        on_air(&call, voices, async {
            let s = &mut scene;
            let leg = s.consult(&call, "consult").await;
            s.private(&leg, PRIVATE, "in private").await;
            s.faults.arm(SwitchFault::Panics);
            s.desk.ask_hand_off(&call, &leg, "handoff").await;
            s.refused(&call, "handoff", REFUSED_HANDOFF).await;
            s.private(&leg, SECOND, "after the crash").await;
            let on_leg = (&s.candidate, leg.handle, CONSULTED);
            speaking(on_leg, s.epoch, async {
                if removed {
                    s.desk.remove_consulted(&call).await;
                } else {
                    revoke(&call, &s.desk.config.credential).await;
                }
                tokio::time::sleep(Duration::from_millis(200)).await;
                let from = Instant::now();
                tokio::time::sleep(Duration::from_millis(500)).await;
                for (heard, mark, who) in [
                    (&s.at_agent, CONSULTED, "the consulted person is heard"),
                    (&s.at_consulted, SECOND, "the consulted person hears"),
                    (&s.at_consulted, CALLER, "the consulted person hears"),
                ] {
                    let late = of(heard, mark).iter().filter(|at| **at > from).count();
                    assert_eq!(late, 0, "{who} after losing access, removed {removed}");
                }
            })
            .await;
            silent(
                &s.at_caller,
                &[PRIVATE, SECOND, CONSULTED],
                "private audio was released",
            );
        })
        .await;
        scene.close_unsettled(call).await;
    }
}

/// The switch is saved, and the Store refuses only what follows it. Who hears
/// whom is known, so the call goes on and can be ended as usual.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_saved_handoff_that_cannot_be_completed_does_not_end_the_call() {
    let (mut call, mut scene) = Scene::new().await;
    let voices = scene.voices();
    on_air(&call, voices, async {
        let s = &mut scene;
        let leg = s.consult(&call, "consult").await;
        s.private(&leg, PRIVATE, "in private").await;
        s.faults.refuse_outcomes_after(1);
        s.desk.ask_hand_off(&call, &leg, "handoff").await;
        let on_leg = (&s.candidate, leg.handle, TAKEN);
        speaking(on_leg, s.epoch, async {
            heard_at_least(&s.at_caller, TAKEN, 50, SOON, "the new speaker").await;
            let until = Instant::now() + SOON;
            while !s.faults.refused_an_outcome() {
                assert!(Instant::now() < until, "nothing was refused");
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
            let from = Instant::now();
            heard_after(&s.at_caller, TAKEN, from, "the new speaker goes on").await;
        })
        .await;
        assert_ne!(replace_support::session_now(&call).await.state, "ended");
        silent(&s.at_caller, &[PRIVATE], "private audio was released");
    })
    .await;
    scene.hang_up(&mut call).await;
    scene.close_unsettled(call).await;
}

/// The handoff switched and the Store cannot save it. Everything already
/// follows the new speaker, and a status request saves it later.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_handoff_that_waits_to_be_saved_works_and_then_completes() {
    let (call, mut scene) = Scene::new().await;
    let voices = scene.voices();
    on_air(&call, voices, async {
        let s = &mut scene;
        let leg = s.consult(&call, "consult").await;
        s.private(&leg, PRIVATE, "in private").await;
        let before = s.roles(&call).await;
        assert_eq!(before[1], "consultant");
        assert_ne!(before[0], "observer");
        s.faults.hold_outcomes(true);
        s.desk.ask_hand_off(&call, &leg, "handoff").await;
        let on_leg = (&s.candidate, leg.handle, TAKEN);
        speaking(on_leg, s.epoch, async {
            heard_at_least(&s.at_caller, TAKEN, 50, SOON, "the new speaker").await;
        })
        .await;
        // A save that did not happen changes nobody's role.
        assert_eq!(s.roles(&call).await, before);
        assert_eq!(s.state(&call, "handoff").await, "preparing");
        s.faults.hold_outcomes(false);
        s.desk.settled(&call, "handoff").await;
        // Saved, who handed over only listens and who took over has their role.
        let after = s.roles(&call).await;
        assert_eq!(after, ["observer".to_owned(), before[0].clone()]);
        silent(&s.at_caller, &[PRIVATE], "private audio was released");
    })
    .await;
    scene.close(call).await;
}

/// A handoff has switched and its record was refused. Storage still fails.
async fn unsaved_handoff(call: &Call, scene: &mut Scene) {
    let voices = scene.voices();
    on_air(call, voices, async {
        let s = &mut *scene;
        let leg = s.consult(call, "consult").await;
        s.private(&leg, PRIVATE, "in private").await;
        s.faults.hold_outcomes(true);
        s.desk.ask_hand_off(call, &leg, "handoff").await;
        let on_leg = (&s.candidate, leg.handle, TAKEN);
        speaking(on_leg, s.epoch, async {
            heard_at_least(&s.at_caller, TAKEN, 50, SOON, "the new speaker").await;
        })
        .await;
    })
    .await;
}

/// How long a command may wait for a record that can be saved. The client
/// itself gives up after five seconds.
const ANSWERED: Duration = Duration::from_secs(2);

/// A hang-up is asked while the record of a handoff that has switched
/// cannot be saved. Everybody is silent at once. The answer waits for that
/// record up to the command's own limit, which is longer than this client
/// waits. Once storage works again the call reads as ended, and nobody has
/// to ask for the end a second time.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_hang_up_works_once_a_waiting_handoff_can_be_saved() {
    let (mut call, mut scene) = Scene::new().await;
    unsaved_handoff(&call, &mut scene).await;
    let unanswered = scene.ask_end(&mut call, "hang-up").await.unwrap_err();
    assert!(unanswered.contains("Timeout"), "{unanswered}");
    scene.nobody_hears(&call).await;
    let ended = |now: &connect_client::sdk::SessionSnapshot| {
        format!("{now:?}").contains("state: \"ended\"")
    };
    let before = replace_support::session_now(&call).await;
    assert!(!ended(&before), "{before:?}");
    scene.faults.hold_outcomes(false);
    let until = Instant::now() + ANSWERED;
    loop {
        let now = replace_support::session_now(&call).await;
        if ended(&now) {
            break;
        }
        assert!(Instant::now() < until, "the call is still open: {now:?}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    scene.nobody_hears(&call).await;
    scene.close_unsettled(call).await;
}

/// The same hang-up, and then nobody touches the server: no request, no
/// login and no read for eight seconds after storage works again. The
/// hang-up's own limit passes in that time. The first read afterwards, on a
/// connection that was open before, shows the call as ended.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_hang_up_behind_a_waiting_handoff_is_saved_with_nobody_looking() {
    let (mut call, mut scene) = Scene::new().await;
    unsaved_handoff(&call, &mut scene).await;
    let unanswered = scene.ask_end(&mut call, "hang-up").await.unwrap_err();
    assert!(unanswered.contains("Timeout"), "{unanswered}");
    scene.faults.hold_outcomes(false);
    let returned = chrono::Utc::now().timestamp();
    tokio::time::sleep(Duration::from_secs(8)).await;
    let read = chrono::Utc::now().timestamp();
    let snapshot = scene
        .desk
        .controller
        .conversation_snapshot(&call.cid, serde_json::from_value(json!({})).unwrap())
        .await
        .unwrap();
    let view = serde_json::to_value(&snapshot).unwrap();
    let session = view["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["kind"] == "session")
        .unwrap_or_else(|| panic!("no Session: {view}"));
    println!(
        "storage returned at {returned}, read at {read}, Session {} updated at {}",
        session["data"]["state"], session["data"]["updated_at"]
    );
    assert_eq!(session["data"]["state"], "ended", "{session}");
    scene.close_unsettled(call).await;
}

/// Storage fails for longer than the hang-up's own limit of ten seconds, so
/// no waiting command is left when it works again. The server then ends the
/// call as its own. Nobody is heard from the hang-up on. With storage back
/// and nothing happening, nothing notices: the end is saved at the next
/// request, so the read after the first one shows the call as ended. The
/// other person cannot hang up a second time.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_hang_up_ends_the_call_after_storage_failed_for_longer_than_its_limit() {
    let (mut call, mut scene) = Scene::new().await;
    unsaved_handoff(&call, &mut scene).await;
    let asked = Instant::now();
    let unanswered = scene.ask_end(&mut call, "hang-up").await.unwrap_err();
    assert!(unanswered.contains("Timeout"), "{unanswered}");
    let outage = Duration::from_secs(12).saturating_sub(asked.elapsed());
    scene.silent_for(&call, outage).await;
    scene.faults.hold_outcomes(false);
    println!("storage returned {:?} after the hang-up", asked.elapsed());
    scene.silent_for(&call, Duration::from_secs(8)).await;
    let first = scene.session_read(&call).await;
    println!("the first read shows the Session {}", first["state"]);
    scene.silent_for(&call, Duration::from_secs(2)).await;
    let second = scene.session_read(&call).await;
    println!(
        "the second read shows the Session {} for the reason {}",
        second["state"], second["ended_reason"]
    );
    assert_eq!(second["state"], "ended", "{second}");
    let revision = second["topology_revision"].as_u64().unwrap();
    let end = Action::End {
        reason_code: 200,
        reason: "finished".into(),
    };
    let again = call
        .retained
        .session_command(request(&call.cid, "second-hang-up", revision, end))
        .await
        .map(drop)
        .map_err(|error| format!("{error:?}"));
    println!("the other person's hang-up afterwards: {again:?}");
    assert!(again.unwrap_err().contains("\"forbidden\""));
    scene.silent_for(&call, Duration::from_secs(1)).await;
    scene.close_unsettled(call).await;
}

/// Somebody leaves in the same state, and storage fails for longer than the
/// leave's limit. The one who left hears nobody from then on and the others
/// go on talking. The leave itself is not recorded. The other person can
/// still end the call.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn leaving_while_storage_fails_for_long_leaves_the_call_to_the_others() {
    let (mut call, mut scene) = Scene::new().await;
    unsaved_handoff(&call, &mut scene).await;
    let revision = replace_support::topology_revision(&call).await;
    let leave = Action::Leave {
        participant_id: scene.desk.primary.clone(),
    };
    let unanswered = call
        .old
        .session_command(request(&call.cid, "leave", revision, leave))
        .await
        .map(drop)
        .unwrap_err();
    assert!(
        format!("{unanswered:?}").contains("Timeout"),
        "{unanswered:?}"
    );
    let heard = |arrivals: &Arrivals, from: Instant| {
        let all = arrivals.lock().unwrap();
        all.iter().filter(|a| a.0 > from).count()
    };
    let voices = scene.voices();
    for (part, time) in [("while storage fails", 7), ("after storage works", 8)] {
        tokio::time::sleep(Duration::from_millis(300)).await;
        let from = Instant::now();
        let wait = tokio::time::sleep(Duration::from_secs(time));
        on_air(&call, voices.clone(), wait).await;
        let left = heard(&scene.at_agent, from);
        let other = heard(&scene.at_consulted, from);
        println!("{part}: the one who left heard {left} packets, the consulted person {other}");
        assert_eq!(left, 0, "the one who left hears the call {part}");
        assert!(other > 50, "the others lost each other {part}: {other}");
        scene.faults.hold_outcomes(false);
    }
    let revision = replace_support::topology_revision(&call).await;
    let end = Action::End {
        reason_code: 200,
        reason: "finished".into(),
    };
    call.retained
        .session_command(request(&call.cid, "caller-ends", revision, end))
        .await
        .unwrap();
    let ended = scene.session_read(&call).await;
    assert_eq!(ended["state"], "ended", "{ended}");
    scene.close_unsettled(call).await;
}

/// The record of a handoff was refused and storage works again. A hang-up is
/// answered the first time it is asked.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_hang_up_is_answered_after_a_handoff_whose_record_was_refused() {
    let (mut call, mut scene) = Scene::new().await;
    unsaved_handoff(&call, &mut scene).await;
    scene.faults.hold_outcomes(false);
    let asked = Instant::now();
    scene.ask_end(&mut call, "hang-up").await.unwrap();
    assert!(asked.elapsed() < ANSWERED, "{:?}", asked.elapsed());
    scene.nobody_hears(&call).await;
    scene.close(call).await;
}

/// The same for somebody who leaves the call.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn leaving_works_once_a_waiting_handoff_can_be_saved() {
    let (mut call, mut scene) = Scene::new().await;
    unsaved_handoff(&call, &mut scene).await;
    scene.faults.hold_outcomes(false);
    let revision = replace_support::topology_revision(&call).await;
    let leave = Action::Leave {
        participant_id: scene.desk.primary.clone(),
    };
    let asked = Instant::now();
    let left = call
        .old
        .session_command(request(&call.cid, "leave", revision, leave))
        .await;
    assert!(left.is_ok(), "{:?}", left.err());
    assert!(asked.elapsed() < ANSWERED, "{:?}", asked.elapsed());
    scene.close(call).await;
}

/// The consulted person is removed while the handoff that made them the
/// speaker waits to be saved. The removal is answered and the person is
/// silent at once, but its record waits behind that switch. The removal's
/// own request has the handoff saved, so the removal is saved too, without
/// anybody asking how the handoff ended.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_removal_is_saved_once_a_waiting_handoff_can_be_saved() {
    let (mut call, mut scene) = Scene::new().await;
    let voices = scene.voices();
    on_air(&call, voices, async {
        let s = &mut scene;
        let leg = s.consult(&call, "consult").await;
        s.private(&leg, PRIVATE, "in private").await;
        s.faults.hold_outcomes(true);
        s.desk.ask_hand_off(&call, &leg, "handoff").await;
        let on_leg = (&s.candidate, leg.handle, TAKEN);
        let heard_after = |from: Instant| {
            of(&s.at_caller, TAKEN)
                .iter()
                .filter(|at| **at > from)
                .count()
        };
        speaking(on_leg, s.epoch, async {
            heard_at_least(&s.at_caller, TAKEN, 50, SOON, "the new speaker").await;
            // The Store can save again, and nothing but the removal comes.
            s.faults.hold_outcomes(false);
            let asked = Instant::now();
            s.desk.remove_consulted(&call).await;
            let took = asked.elapsed();
            assert!(
                took < Duration::from_secs(2),
                "the removal was answered after {took:?}"
            );
            println!("the removal behind the waiting handoff was answered after {took:?}");
            tokio::time::sleep(Duration::from_millis(300)).await;
            let from = Instant::now();
            tokio::time::sleep(Duration::from_millis(500)).await;
            assert_eq!(heard_after(from), 0, "a removed speaker was heard");
        })
        .await;
        // The removal is saved without anybody asking how the handoff ended:
        // the Conversation shows the person as no longer active.
        let until = Instant::now() + Duration::from_secs(3);
        loop {
            let snapshot = s
                .desk
                .controller
                .conversation_snapshot(&call.cid, serde_json::from_value(json!({})).unwrap())
                .await
                .unwrap();
            let view = serde_json::to_value(&snapshot).unwrap();
            // Somebody removed is no longer listed, or listed as not active.
            let items = view["items"].as_array().unwrap();
            let removal = items.iter().any(|item| {
                item["kind"] == "operation"
                    && item["data"]["operation_id"] == "remove-consultant"
                    && item["data"]["state"] == "completed"
            });
            let gone = removal
                && !items.iter().any(|item| {
                    item["kind"] == "participant"
                        && item["data"]["participant_id"] == s.desk.target.as_str()
                        && item["data"]["active"] == true
                });
            if gone {
                break;
            }
            assert!(Instant::now() < until, "the removal was not saved: {view}");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        silent(&s.at_caller, &[PRIVATE], "private audio was released");
    })
    .await;
    // The call can be ended whatever became of the handoff's own record.
    scene.hang_up(&mut call).await;
    // The switch was applied, so that record is saved as done. It is checked
    // last, so that a record left open hides nothing of the above.
    let until = Instant::now() + Duration::from_secs(20);
    loop {
        let record = scene.record(&call, "handoff").await;
        let state = record["state"].as_str().unwrap();
        if state == "completed" {
            break;
        }
        assert_eq!(state, "preparing", "{record}");
        if Instant::now() > until {
            panic!("the handoff behind the removal stays \"preparing\": {record}");
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    scene.close_unsettled(call).await;
}

/// The new speaker loses permission after the switch and before the handoff
/// is saved. Nobody hears them any more, at once. The switch was applied, so
/// the handoff still completes once it can be saved: the successor stands,
/// the revoked side stays fenced and is not heard again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_revocation_works_at_once_while_a_handoff_waits_to_be_saved() {
    let (mut call, mut scene) = Scene::new().await;
    let voices = scene.voices();
    on_air(&call, voices, async {
        let s = &mut scene;
        let leg = s.consult(&call, "consult").await;
        s.private(&leg, PRIVATE, "in private").await;
        s.faults.hold_outcomes(true);
        s.desk.ask_hand_off(&call, &leg, "handoff").await;
        let on_leg = (&s.candidate, leg.handle, TAKEN);
        let heard_after = |from: Instant| {
            of(&s.at_caller, TAKEN)
                .iter()
                .filter(|at| **at > from)
                .count()
        };
        speaking(on_leg, s.epoch, async {
            heard_at_least(&s.at_caller, TAKEN, 50, SOON, "the new speaker").await;
            revoke(&call, &s.desk.config.credential).await;
            tokio::time::sleep(Duration::from_millis(200)).await;
            let from = Instant::now();
            tokio::time::sleep(Duration::from_millis(500)).await;
            assert_eq!(heard_after(from), 0, "a revoked speaker was heard");
            s.faults.hold_outcomes(false);
            // Until it is saved the handoff is open; then it is done, never
            // failed or undone.
            let until = Instant::now() + SOON;
            loop {
                let scope = replace_support::scope(&call.cid, Some(PRIMARY), None);
                let record = s.desk.controller.operation_get("handoff", scope).await;
                let record = serde_json::to_value(record.unwrap()).unwrap();
                match record["state"].as_str() {
                    Some("completed") => break,
                    Some("preparing" | "committing" | "unknown") => {}
                    _ => panic!("{record}"),
                }
                assert!(Instant::now() < until, "{record}");
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            // Completing the handoff does not revive the revoked speaker,
            // who is still talking.
            let from = Instant::now();
            tokio::time::sleep(Duration::from_millis(500)).await;
            assert_eq!(
                heard_after(from),
                0,
                "the completed handoff revived a revoked speaker"
            );
        })
        .await;
        silent(&s.at_caller, &[PRIVATE], "private audio was released");
    })
    .await;
    scene.hang_up(&mut call).await;
    scene.close_unsettled(call).await;
}

/// Core switched, and then its answer is lost, or the Store refuses to save it
/// for good. Nobody is heard at once. The server ends the call itself, and says
/// why. The handoff is never called failed or done.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_handoff_that_stops_half_way_ends_the_call() {
    for lost in [true, false] {
        let (call, mut scene) = Scene::new().await;
        let voices = scene.voices();
        on_air(&call, voices, async {
            let s = &mut scene;
            let leg = s.consult(&call, "consult").await;
            s.private(&leg, PRIVATE, "in private").await;
            assert_ne!(replace_support::session_now(&call).await.state, "ended");
            if lost {
                s.faults.arm(SwitchFault::AnswerLost);
            } else {
                s.faults.refuse_outcomes_after(0);
            }
            s.desk.ask_hand_off(&call, &leg, "handoff").await;
            let until = Instant::now() + SOON;
            while lost && !s.faults.happened() {
                assert!(Instant::now() < until);
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            if lost {
                s.quiet().await;
            }
            let ended = loop {
                let session = replace_support::session_now(&call).await;
                if session.state == "ended" {
                    break session;
                }
                assert!(Instant::now() < until, "lost {lost}: {session:?}");
                tokio::time::sleep(Duration::from_millis(50)).await;
            };
            assert_eq!(ended.ended_reason.as_deref(), Some("handoff-interrupted"));
            s.stays_open(&call, "handoff").await;
            silent(&s.at_caller, &[PRIVATE], "private audio was released");
        })
        .await;
        scene.nobody_hears(&call).await;
        scene.close_unsettled(call).await;
    }
}

/// Nobody can say whether a consultation or its return switched. No status request and no
/// cancellation calls it failed or done, and the call can still be ended. The
/// Store tests check that its deadline makes it `unknown`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unproven_switch_is_never_given_a_result_and_the_call_can_still_end() {
    for (step, fault) in [
        ("consult", SwitchFault::Panics),
        ("consult", SwitchFault::AnswerLost),
        ("return", SwitchFault::Panics),
        ("return", SwitchFault::AnswerLost),
    ] {
        let (mut call, mut scene) = Scene::new().await;
        let voices = scene.voices();
        on_air(&call, voices.clone(), async {
            let s = &mut scene;
            s.public(PUBLIC, "before").await;
            let mut events = s.faults.watch_consultations();
            let (leg, waiting) = if step == "consult" {
                s.faults.arm(fault);
                (s.ask(&call, step).await, "uncertain")
            } else {
                let leg = s.consult(&call, "consult").await;
                s.faults.arm(fault);
                s.desk.ask_back(&call, &leg, step).await;
                (leg, "restoring")
            };
            let row = if step == "consult" {
                "ORCH-CONSULT/consult.unknown"
            } else {
                "ORCH-RETURN/unknown"
            };
            decided(&mut events, &leg.record, row, SOON).await;
            assert!(s.faults.happened(), "{step} {fault:?}");
            s.stays_open(&call, step).await;
            assert_eq!(live(&call, &leg.record), Some(waiting));
            s.desk.cancel(&call, step).await;
            s.stays_open(&call, step).await;
            assert_eq!(live(&call, &leg.record), Some(waiting));
        })
        .await;
        scene.hang_up(&mut call).await;
        scene.close_unsettled(call).await;
    }
}

/// The Session knows that the talk is private before the journal does. Both
/// have to agree before the next command, so a return is refused until then.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_return_waits_while_the_session_is_ahead_of_the_record() {
    let (call, mut scene) = Scene::new().await;
    let voices = scene.voices();
    on_air(&call, voices, async {
        let s = &mut scene;
        s.public(PUBLIC, "before").await;
        s.faults.hold_outcomes(true);
        let leg = s.ask(&call, "consult").await;
        until_live(&call, &leg, "private").await;
        assert_eq!(s.state(&call, "consult").await, "preparing");
        s.agent.store(PRIVATE, Ordering::Release);
        let refused = s.desk.try_back(&call, &leg, "return-early").await;
        refused.expect_err("a return of a consultation that is not recorded");
        assert_eq!(live(&call, &leg.record), Some("private"));
        tokio::time::sleep(Duration::from_millis(500)).await;
        silent(&s.at_caller, &[PRIVATE, CONSULTED], "before the record");

        s.faults.hold_outcomes(false);
        let on_leg = (&s.candidate, leg.handle, CONSULTED);
        speaking(on_leg, s.epoch, s.desk.settled(&call, "consult")).await;
        s.private(&leg, SECOND, "after the record").await;
        silent(&s.at_caller, &[PRIVATE], "after the record");
        s.desk.give_back(&call, &leg, "return").await;
        s.public(RETURNING, "after the return").await;
    })
    .await;
    scene.close(call).await;
}

/// The switch is recorded and its completion is not. A return is told
/// `not-ready` and works under the same name once the completion is recorded.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_return_before_the_completion_of_a_recorded_switch_is_asked_again() {
    let (call, mut scene) = Scene::new().await;
    let voices = scene.voices();
    on_air(&call, voices, async {
        let s = &mut scene;
        s.public(PUBLIC, "before").await;
        s.faults.hold_after_next();
        let leg = s.ask(&call, "consult").await;
        // The caller hears the agent until the engine switches, and the
        // consulted person from then on. What the agent says after the
        // switch reaches the caller no more, also while its record waits.
        s.agent.store(AGAIN, Ordering::Release);
        heard_at_least(&s.at_consulted, AGAIN, 1, SOON, "the switch").await;
        s.private(&leg, PRIVATE, "after the first save").await;
        assert_eq!(s.state(&call, "consult").await, "preparing");
        let early = replace_support::topology_revision(&call).await;
        let asked = Instant::now();
        let refused = s.desk.try_back(&call, &leg, "return").await;
        let refused = refused.expect_err("a return before the completion");
        assert!(refused.contains("not-ready"), "{refused}");
        // It is told at once. Waiting could not help the revision it carries.
        assert!(
            asked.elapsed() < Duration::from_secs(1),
            "{:?}",
            asked.elapsed()
        );

        s.faults.hold_outcomes(false);
        s.desk.settled(&call, "consult").await;
        assert_ne!(replace_support::topology_revision(&call).await, early);
        // The same operation, with the revision of now.
        s.desk.give_back(&call, &leg, "return").await;
        s.public(RETURNING, "after the return").await;
    })
    .await;
    scene.close(call).await;
}

/// The consultation is completed at its switch, and the consulted person has
/// said nothing yet. Nobody is handed a caller before they were heard once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_handoff_is_refused_until_the_consulted_person_was_heard() {
    let (call, mut scene) = Scene::new().await;
    let voices = scene.voices();
    on_air(&call, voices, async {
        let s = &mut scene;
        s.public(PUBLIC, "before").await;
        let leg = s.ask(&call, "consult").await;
        s.desk.settled(&call, "consult").await;
        let refused = s.desk.try_hand_off(&call, &leg, "handoff").await;
        let refused = refused.expect_err("a handoff to somebody nobody has heard");
        assert!(refused.contains("not-ready"), "{refused}");
        assert_eq!(live(&call, &leg.record), Some("private"));

        s.private(&leg, PRIVATE, "the first sound").await;
        // The sound is recorded as a fact of its own, shortly after it is heard.
        let until = Instant::now() + SOON;
        while let Err(refused) = s.desk.try_hand_off(&call, &leg, "handoff").await {
            assert!(refused.contains("not-ready"), "{refused}");
            assert!(Instant::now() < until, "{refused}");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        s.desk.settled(&call, "handoff").await;
    })
    .await;
    scene.close(call).await;
}

/// The key that asked for the talk is revoked after the switch and before the
/// record. The record says what happened, so it is not refused for that, and
/// another key of the agent can go on with the call.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_switch_is_saved_though_the_key_that_asked_for_it_is_revoked() {
    let (call, mut scene) = Scene::new().await;
    let voices = scene.voices();
    on_air(&call, voices, async {
        let s = &mut scene;
        s.public(PUBLIC, "before").await;
        let asked = Desk::own_key(&call);
        s.desk.controller = replace_support::http_as(&call.f, &asked.token).await;
        s.desk.key = asked.id;
        s.faults.hold_outcomes(true);
        let leg = s.ask(&call, "consult").await;
        until_live(&call, &leg, "private").await;
        revoke(&call, &asked.token).await;

        let again = Desk::own_key(&call);
        s.desk.controller = replace_support::http_as(&call.f, &again.token).await;
        s.desk.key = again.id;
        assert_eq!(s.state(&call, "consult").await, "preparing");
        s.faults.hold_outcomes(false);
        let on_leg = (&s.candidate, leg.handle, CONSULTED);
        speaking(on_leg, s.epoch, s.desk.settled(&call, "consult")).await;
        s.private(&leg, PRIVATE, "after the record").await;
        s.desk.give_back(&call, &leg, "return").await;
        s.public(RETURNING, "after the return").await;
    })
    .await;
    scene.close(call).await;
}

/// The journal says that the talk is private, and the Session never heard
/// that Core did it. The Session decides, so nothing gives the caller back by
/// mistake, and the call can still be ended.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_return_is_refused_while_the_record_is_ahead_of_the_session() {
    let (mut call, mut scene) = Scene::new().await;
    let voices = scene.voices();
    on_air(&call, voices, async {
        let s = &mut scene;
        s.public(PUBLIC, "before").await;
        s.faults.arm(SwitchFault::SessionUntold);
        let leg = s.consult(&call, "consult").await;
        assert!(s.faults.happened());
        assert_ne!(live(&call, &leg.record), Some("private"));
        assert!(live(&call, &leg.record).is_some());
        s.private(&leg, PRIVATE, "in private").await;
        let refused = s.desk.try_back(&call, &leg, "return").await.unwrap_err();
        assert!(refused.contains("forbidden"), "{refused}");
        s.private(&leg, SECOND, "after a refused return").await;
    })
    .await;
    scene.hang_up(&mut call).await;
    scene.close(call).await;
}

async fn until_live(call: &Call, leg: &Leg, state: &str) {
    let until = Instant::now() + SOON;
    while live(call, &leg.record) != Some(state) {
        assert!(Instant::now() < until, "{:?}", live(call, &leg.record));
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Both people of the call have a camera. A private consultation needs a
/// Session that carries sound alone, so this one is refused before anything
/// is switched, and both pictures and both voices go on.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_call_with_pictures_takes_no_private_consultation_and_goes_on() {
    use replace_support::PICTURE;
    let (mut call, cameras) = replace_support::call_with_cameras().await;
    let (desk, candidate) = Desk::invited(&mut call, IdentityKind::Human, "voice+video").await;
    let mut scene = Scene {
        faults: call.f.server.service.switch_faults_for_test().unwrap(),
        at_caller: listen(&call.retained),
        at_agent: listen(&call.old),
        at_consulted: listen(&candidate),
        agent: Arc::new(AtomicU8::new(PUBLIC)),
        epoch: Instant::now() + Duration::from_millis(20),
        desk,
        candidate,
    };
    let voices = scene.voices();
    let shown = [(&call.old, cameras.old), (&call.retained, cameras.retained)];
    let story = on_air(&call, voices, async {
        let s = &mut scene;
        s.public(PUBLIC, "before").await;
        heard_at_least(&s.at_caller, PICTURE, 10, SOON, "the agent's picture").await;
        heard_at_least(&s.at_agent, PICTURE, 10, SOON, "the caller's picture").await;

        s.faults.hold_outcomes(true);
        let leg = s.ask(&call, "consult").await;
        let ended = s.desk.ended(&call, "consult", "failed").await;
        assert_eq!(
            ended["problem"]["code"], "unsupported-media-profile",
            "{ended}"
        );
        assert_eq!(live(&call, &leg.record), None);

        let from = Instant::now();
        s.public(AGAIN, "after the refusal").await;
        for (heard, whose) in [(&s.at_caller, "caller"), (&s.at_agent, "agent")] {
            let late = of(heard, PICTURE)
                .into_iter()
                .filter(|at| *at > from)
                .count();
            assert!(
                late >= 10,
                "{late} pictures reached the {whose} after the refusal"
            );
        }
        silent(
            &s.at_consulted,
            &[PUBLIC, AGAIN, CALLER, PICTURE],
            "the consulted person",
        );
    });
    tokio::select! {
        () = story => {}
        () = replace_support::show(&shown) => unreachable!(),
    }
    scene.close(call).await;
}

/// During a private talk whose record waits, somebody inside it offers a
/// camera and then a data channel. The Session carries sound alone, so both
/// are refused, and the private talk and its silence towards the caller stay.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_other_medium_can_be_added_during_a_private_talk_whose_record_waits() {
    let (call, mut scene) = Scene::new().await;
    let voices = scene.voices();
    on_air(&call, voices, async {
        let s = &mut scene;
        s.public(PUBLIC, "before").await;
        s.faults.hold_outcomes(true);
        let leg = s.ask(&call, "consult").await;
        until_live(&call, &leg, "private").await;
        assert_eq!(s.state(&call, "consult").await, "preparing");
        let base = json!({"max_streams_per_connection":8,"identity_assurance_offered":"identified"});
        let mut seeing = base.clone();
        seeing["video_codecs"] = json!([{"name":"vp8","params":{"sample_rate":90000,"channels":0}}]);
        let mut telling = base;
        telling["data_protocols"] = json!(["text"]);
        for (name, capabilities, stream) in [
            ("late-camera", seeing, json!({"id":"late-picture","kind":"video","direction":"sendonly","codec_preferences":["vp8"]})),
            ("late-data", telling, json!({"id":"late-text","kind":"data","direction":"sendrecv","codec_preferences":["text"]})),
        ] {
            let mut scope = replace_support::scope(&call.cid, Some(name), Some(name));
            scope.expected_revision = Some(0);
            let offer = json!({"substrate":"quic","capabilities":capabilities,"streams_offered":[stream]});
            s.candidate.send_value("connection.offer", offer, scope).await.unwrap();
            let reply = replace_support::control(&mut s.candidate).await.unwrap();
            assert_eq!(reply.kind(), "error", "{name}: {:?}", reply.original());
            let reason = &reply.original()["payload"]["reason"];
            assert_eq!(reason, "unsupported_feature", "{name}");
        }
        s.private(&leg, PRIVATE, "after the refused offers").await;
        s.faults.hold_outcomes(false);
        let on_leg = (&s.candidate, leg.handle, CONSULTED);
        speaking(on_leg, s.epoch, s.desk.settled(&call, "consult")).await;
    })
    .await;
    scene.close(call).await;
}

/// Every sound packet of the agent carries its own mark around the switch,
/// and the record of the switch is held back. The caller hears the agent up
/// to the switch, and no packet that was sent after the first one the
/// consulted person heard. Nothing that waited in a queue crosses the switch.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_packet_sent_after_the_switch_reaches_the_caller() {
    // No other speaker of this test, and no sound the server makes itself,
    // has a first byte in this range.
    const FIRST: u8 = 0x80;
    const LAST: u8 = 0xef;
    let (call, mut scene) = Scene::new().await;
    let voices = scene.voices();
    on_air(&call, voices, async {
        let s = &mut scene;
        s.public(PUBLIC, "before").await;
        s.faults.hold_outcomes(true);
        let agent = s.agent.clone();
        // The mark changes half way between two packets of the speaker's own
        // clock, so no two packets carry the same mark.
        let slot = Duration::from_millis(20);
        let behind = Instant::now()
            .saturating_duration_since(s.epoch)
            .as_millis()
            / slot.as_millis();
        let changes = s.epoch + slot * (behind as u32 + 1) + slot / 2;
        let counting = async {
            let mut clock = tokio::time::interval_at(changes, slot);
            clock.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            for mark in FIRST..=LAST {
                clock.tick().await;
                agent.store(mark, Ordering::Release);
            }
        };
        let numbered = |heard: &Arrivals| -> Vec<u8> {
            let all = heard.lock().unwrap();
            let marks = all.iter().map(|a| a.1);
            marks.filter(|mark| (FIRST..=LAST).contains(mark)).collect()
        };
        let (leg, ()) = tokio::join!(s.ask(&call, "consult"), counting);
        let until = Instant::now() + SOON;
        while numbered(&s.at_consulted).is_empty() {
            assert!(Instant::now() < until, "the consulted person hears nothing");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(s.state(&call, "consult").await, "preparing");
        s.agent.store(PRIVATE, Ordering::Release);
        // Whatever was under way has arrived by now.
        tokio::time::sleep(Duration::from_millis(500)).await;
        let (public, private) = (numbered(&s.at_caller), numbered(&s.at_consulted));
        let switched = *private
            .iter()
            .min()
            .expect("the consulted person heard the agent");
        // Else the same mark went out many times and says nothing.
        assert!(switched < LAST, "the switch came after the last mark");
        // This test's speakers share one task with the request, so the
        // agent may have sent nothing while it was made. That the call is
        // heard until the switch is another test's subject. The line below
        // says how much this run compared, so that a set of runs can show
        // how many of them had something to compare.
        eprintln!(
            "marks around the switch: the caller heard {} counted marks, the last was {:?}, the switch was at {switched:#x}",
            public.len(),
            public.iter().max()
        );
        for last in public {
            assert!(
                last < switched,
                "the caller heard {last:#x}, the switch was at {switched:#x}"
            );
        }
        s.private(&leg, PRIVATE, "after the switch").await;
        s.faults.hold_outcomes(false);
        let on_leg = (&s.candidate, leg.handle, CONSULTED);
        speaking(on_leg, s.epoch, s.desk.settled(&call, "consult")).await;
    })
    .await;
    scene.close(call).await;
}

/// The engine has switched and the database is in use by somebody else for
/// three seconds, so the record of the switch cannot be saved. All that time
/// the agent and the consulted person hear each other, the caller hears
/// neither, and the consultation is recorded once the database is free.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_private_talk_is_private_and_heard_while_the_database_is_in_use() {
    const HELD: Duration = Duration::from_millis(3000);
    let (call, mut scene) = Scene::new().await;
    let voices = scene.voices();
    on_air(&call, voices, async {
        let s = &mut scene;
        s.public(PUBLIC, "before").await;
        s.faults.hold_outcomes(true);
        let leg = s.ask(&call, "consult").await;
        s.agent.store(AGAIN, Ordering::Release);
        heard_at_least(&s.at_consulted, AGAIN, 1, SOON, "the switch").await;

        let store = call.f.server.store.clone();
        let (taken, held) = tokio::sync::oneshot::channel();
        let writer = tokio::task::spawn_blocking(move || {
            store.with_exclusive_sql_held_for_test(|| {
                taken.send(Instant::now()).unwrap();
                std::thread::sleep(HELD);
            })
        });
        let from = held.await.unwrap();
        // The record may be saved from now on, and the database is not free.
        s.faults.hold_outcomes(false);
        s.private(&leg, PRIVATE, "while the database is in use")
            .await;
        s.private(&leg, SECOND, "still in use").await;
        assert!(
            from.elapsed() < HELD,
            "the private talk waited for the database"
        );
        writer.await.unwrap().unwrap();
        let on_leg = (&s.candidate, leg.handle, CONSULTED);
        speaking(on_leg, s.epoch, s.desk.settled(&call, "consult")).await;
        s.private(&leg, PRIVATE, "once recorded").await;
    })
    .await;
    scene.close(call).await;
}

/// Match this Session's actual decision. The same invitation can have
/// multiple intermediate decisions before the one we are waiting for.
async fn decided(
    events: &mut tokio::sync::mpsc::Receiver<(String, &'static str)>,
    record: &str,
    expected: &str,
    within: Duration,
) {
    tokio::time::timeout(within, async {
        while let Some((original, row)) = events.recv().await {
            if original == record && row == expected {
                return;
            }
        }
        panic!("decision source closed before {expected}");
    })
    .await
    .unwrap_or_else(|_| panic!("no {expected} for {record}"));
}

/// The installed writer has staged a real consultation and obtained the
/// Session's decision. Let its journal commit, or roll back the transaction.
/// The server's own prepare timer may beat that answer.
async fn reservation(late: bool, rollback: bool, expected: &str) {
    let (call, mut scene) = Scene::new().await;
    let mut events = scene.faults.watch_consultations();
    let name = "reservation";
    let command = scene.desk.request(&call, name).await;
    let request = command.with_expiry(chrono::Utc::now().timestamp() + 5);
    let store = call.f.server.store.clone();
    let key = scene.desk.key.clone();
    let (staged, receiver) = tokio::sync::oneshot::channel();
    let (release, wait) = std::sync::mpsc::channel();
    let admission = tokio::task::spawn_blocking(move || {
        store.admit_consultation_with_reservation_for_test(&key, request, move |record| {
            // Never panic while holding the actual writer. A dropped test
            // or timeout must roll back the pending transaction.
            staged.send(record.to_owned()).is_err()
                || wait.recv_timeout(Duration::from_secs(20)).unwrap_or(true)
        })
    });
    let record = tokio::time::timeout(SOON, receiver).await.unwrap().unwrap();
    assert_eq!(live(&call, &record), Some("reserving"));
    if late {
        decided(
            &mut events,
            &record,
            "ORCH-CONSULT/prepare-deadline-reserving",
            Duration::from_secs(12),
        )
        .await;
        assert_eq!(live(&call, &record), Some("abandoned"));
    }
    release.send(rollback).unwrap();
    let answer = admission.await.unwrap();
    decided(&mut events, &record, expected, SOON).await;
    assert_eq!(live(&call, &record), None);
    if rollback {
        assert_eq!(answer.err().unwrap().code, "storage-unavailable");
        // No phantom operation or invitation. A fresh admission of the
        // same logical command must produce a different record.
        let next = scene.desk.ask(&call, name).await;
        assert_ne!(next.record, record);
        assert_eq!(live(&call, &next.record), Some("preparing"));
        scene.desk.cancel(&call, name).await;
        scene.desk.ended(&call, name, "cancelled").await;
    } else {
        assert_eq!(answer.unwrap().record_id, record);
        let ended = scene.desk.ended(&call, name, "failed").await;
        assert_eq!(ended["record_id"], record);
    }
    on_air(
        &call,
        scene.voices(),
        scene.public(PUBLIC, "original audience"),
    )
    .await;
    silent(&scene.at_consulted, &[PUBLIC, CALLER], "no private leg");
    scene.close(call).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refused_reservation_releases_the_original() {
    reservation(false, true, "ORCH-CONSULT/reservation-refused").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_abandoned_reservation_is_proved_absent_on_rollback() {
    reservation(true, true, "ORCH-CONSULT/reservation-absent").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_abandoned_reservation_is_settled_when_the_commit_arrives() {
    reservation(true, false, "ORCH-CONSULT/late-reservation").await;
}

/// The consulted device is gone and isolation succeeded, but the caller's
/// media transition never releases in time to restore the original audience.
/// Only the real restore deadline may fence and end the Session.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_hold_that_cannot_be_lifted_ends_the_session() {
    let (mut call, mut scene) = Scene::new().await;
    let mut events = scene.faults.watch_consultations();
    on_air(&call, scene.voices(), async {
        let leg = scene.consult(&call, "consult").await;
        scene
            .private(&leg, PRIVATE, "private before departure")
            .await;
        let renewal = call
            .f
            .server
            .service
            .hold_media_transition_for_test(replace_support::SESSION, REMOTE)
            .unwrap();
        revoke(&call, &scene.desk.config.credential).await;
        decided(
            &mut events,
            &leg.record,
            "ORCH-CONSULT/candidate-isolated",
            Duration::from_secs(13),
        )
        .await;
        scene.agent.store(AGAIN, Ordering::Release);
        decided(
            &mut events,
            &leg.record,
            "ORCH-CONSULT/hold-end-failed",
            Duration::from_secs(20),
        )
        .await;
        silent(
            &scene.at_caller,
            &[PRIVATE, CONSULTED, AGAIN],
            "never restored",
        );
        drop(renewal);
    })
    .await;
    let ended = tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let frame = call.old.receive().await.unwrap();
            if frame.kind() == "session.ended" {
                break frame.original().clone();
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(ended["sid"], replace_support::SESSION);
    assert_eq!(ended["payload"]["reason"], "consultation-end-failed");
    let current = replace_support::session_now(&call).await;
    assert_eq!(current.state, "ended");
    assert_eq!(
        current.ended_reason.as_deref(),
        Some("consultation-end-failed")
    );
    scene.close(call).await;
}

/// Stop at the real Store admission boundary, before the HTTP worker that
/// could submit this follower to Core. The private device then ends its own
/// connection. Only the durable cancellation can prove non-publication.
///
/// The server gives the call back as soon as the private device is gone, and
/// the agent isn't asked. What the agent says from then on is public by
/// contract, so the mark of the private talk has to end before it. The server
/// waits at that point while the agent goes on in private. The agent then goes
/// over to the next mark, and the server continues once the last private
/// packet has reached it. The caller must never hear the private mark, and the
/// next one only after the server has continued.
async fn cancelled_after_departure(handoff: bool) {
    let (call, mut scene) = Scene::new().await;
    let mut events = scene.faults.watch_consultations();
    let sent = AtomicU64::new(0);
    let arrived = || {
        let service = &call.f.server.service;
        service
            .native_packets_arrived_for_test(replace_support::SESSION, PRIMARY)
            .unwrap()
    };
    let earlier = arrived();
    on_air_counted(&call, scene.voices(), &sent, async {
        let leg = scene.consult(&call, "consult").await;
        scene
            .private(&leg, PRIVATE, "private before departure")
            .await;
        let (command, phase, row) = if handoff {
            (
                scene.desk.handoff_command(&call, &leg, "handoff").await,
                "committing",
                "ORCH-CONSULT/handoff-unpublished-party-gone",
            )
        } else {
            (
                scene.desk.return_command(&call, &leg, "return").await,
                "restoring",
                "ORCH-RETURN/refused-party-gone",
            )
        };
        let operation = command.operation_id.clone();
        let store = call.f.server.store.clone();
        let key = scene.desk.key.clone();
        let admitted =
            tokio::task::spawn_blocking(move || store.admit_transition_command(&key, command))
                .await
                .unwrap()
                .unwrap();
        assert_eq!(
            admitted.state,
            connect_protocol::transitions::OperationState::Accepted
        );
        assert!(admitted.effects.is_empty());
        assert_eq!(live(&call, &leg.record), Some(phase));

        let mut device = replace_support::http_as(&call.f, &scene.desk.config.credential).await;
        let end = replace_support::scope(&call.cid, Some(&leg.connection), Some("end-own"));
        scene
            .candidate
            .send_value(
                "connection.end",
                json!({"reason_code":1000,"reason":"finished"}),
                end,
            )
            .await
            .unwrap();
        replace_support::wait_state(
            (&call.f, &scene.desk.identity),
            &mut device,
            &call.cid,
            Some(&leg.connection),
            "end-own",
            &["completed"],
            Duration::from_secs(10),
        )
        .await;
        assert_eq!(live(&call, &leg.record), Some(phase));
        let giving_back = scene.faults.hold_next_give_back();
        scene.desk.cancel(&call, &operation).await;
        decided(&mut events, &leg.record, row, SOON).await;
        let ended = scene.desk.ended(&call, &operation, "cancelled").await;
        assert_eq!(ended["record_id"], admitted.record_id);
        decided(
            &mut events,
            &leg.record,
            "ORCH-CONSULT/candidate-isolated",
            Duration::from_secs(12),
        )
        .await;
        tokio::time::timeout(SOON, giving_back.reached())
            .await
            .expect("the server never came to give the call back");
        // All the packets sent so far, and `more` after them, have reached the
        // server. They arrive in the order in which they were sent.
        let all_arrived = async |more: u64| {
            let wanted = earlier + sent.load(Ordering::Acquire) + more;
            let until = Instant::now() + SOON;
            while arrived() < wanted {
                assert!(Instant::now() < until, "{} of {wanted}", arrived());
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        };
        // The agent talks on in private for a while, and nobody has told them.
        all_arrived(15).await;
        scene.agent.store(AGAIN, Ordering::Release);
        all_arrived(0).await;
        silent(
            &scene.at_caller,
            &[PRIVATE, CONSULTED, AGAIN],
            "before the call is given back",
        );
        giving_back.release();
        scene.public(AGAIN, "original call after departure").await;
        silent(&scene.at_caller, &[PRIVATE, CONSULTED], "private traffic");
        silent(&scene.at_consulted, &[AGAIN, CALLER], "departed consultant");
    })
    .await;
    scene.close(call).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unpublished_handoff_loses_its_consulted_device() {
    cancelled_after_departure(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unsubmitted_return_loses_its_consulted_device() {
    cancelled_after_departure(false).await;
}
