//! Device moves with a third person in the call: the right device and
//! person, who may hear, and what a move leaves untouched. Like the other
//! behaviour tests these describe only what the people in the call can hear
//! and read, on the path the Session owner decides.
//!
//! Each test stands for one sentence that an old connect-store unit test of
//! the Store's own move path protected. The table is in
//! docs/developer/old-device-move-test-review.md and in the delivery report.
use super::*;

use connect_client::canonical::{CanonicalClient, CanonicalClientConfig, CanonicalHttpClient};
use connect_client::ClientError;
use connect_protocol::transitions::TransitionCommand;
use rvoip_uctp::v2::payloads::OperationUpdated;
use serde_json::json;
use std::path::PathBuf;
use std::time::Duration;
use tokio::time::Instant;

const REPLACE_OPS: &[&str] = &["connection.replace", "operation.cancel"];
/// The longest silence a listener who is not part of the move may meet while
/// the database is held; the same bound as replace_support::CLEAN_GAP.
const CLEAN_GAP: Duration = Duration::from_millis(220);

/// A running call of three people. Everyone hears the remote person, and the
/// owner's device also hears the third person. Nobody hears the owner but the
/// remote person.
struct Room {
    host: Host,
    call: Call,
    third: Party,
    third_identity: String,
    third_token: String,
    reader: CanonicalClientConfig,
    new: CanonicalClientConfig,
    endpoint: String,
    /// Asks for the move.
    controller: Controller,
    /// Another credential of the owner, which only reads how the move goes.
    status: Controller,
    /// The credential of someone who is not in the call.
    outsider: String,
}

async fn room() -> Room {
    // RUST_LOG=warn shows why the server refused a step.
    if let Ok(filter) = tracing_subscriber::EnvFilter::try_from_default_env() {
        let _ = tracing_subscriber::fmt()
            .with_env_filter(filter)
            .with_test_writer()
            .try_init();
    }
    let host = Host::start("EdDSA").await;
    let person = |name| host.server().store.create_identity(name).unwrap().id;
    let third_identity = person("behaviour-third");
    let mut call = negotiate_call_with(&host, &[&third_identity]).await;
    let (config, _) = host.device(&third_identity, "third", &["stream.subscribe"]);
    let mut client = CanonicalClient::open(config.clone()).await.unwrap();
    let cid = call.cid.clone();
    let handle = join_audio(&mut client, &cid, "third-offer", THIRD, "third-voice").await;
    wait_completed(&host, &config.credential, &cid, "third-offer").await;
    subscribe(
        &mut client,
        &cid,
        THIRD,
        "third-hears-remote",
        1,
        "remote-voice",
    )
    .await;
    subscribe(
        &mut call.old.client,
        &cid,
        OLD,
        "old-hears-third",
        2,
        "third-voice",
    )
    .await;
    let mut third = Party::new(client, THIRD, handle, 0x7468_6901);
    activate_call_with(&mut call, Some(&mut third)).await;
    assert!(hears(&mut call.remote, &mut third).await, "remote→third");
    assert!(hears(&mut third, &mut call.old).await, "third→old");
    talking(&mut call.remote, &mut call.old, "before the move").await;
    let (reader, _) = host.device(&host.owner.identity_id, "replace-reader", &[]);
    let (new, endpoint) = host.device(
        &host.owner.identity_id,
        "replace-new",
        &["stream.subscribe"],
    );
    let controller = Controller::open(&host, REPLACE_OPS).await;
    let status = Controller::open(&host, REPLACE_OPS).await;
    let (outside, _) = host.device(&person("behaviour-outsider"), "outsider", &[]);
    Room {
        host,
        call,
        third,
        third_identity,
        third_token: config.credential,
        reader,
        new,
        endpoint,
        controller,
        status,
        outsider: outside.credential,
    }
}

async fn silent(speaker: &mut Party, listener: &mut Party, case: &str) {
    drain(listener).await;
    assert!(!hears(speaker, listener).await, "{case}");
}

async fn talking(one: &mut Party, other: &mut Party, case: &str) {
    drain(one).await;
    drain(other).await;
    assert!(
        hears(one, other).await,
        "{case}: {}→{}",
        one.connection,
        other.connection
    );
    assert!(
        hears(other, one).await,
        "{case}: {}→{}",
        other.connection,
        one.connection
    );
}

/// Take one permission away from a credential that is in use.
async fn forbid(host: &Host, token: &str, operation: &'static str) {
    let (store, admin, token) = (
        host.server().store.clone(),
        host.admin.clone(),
        token.to_owned(),
    );
    tokio::task::spawn_blocking(move || {
        let actor = store.authenticate(&token).unwrap();
        let admin = store.authenticate(&admin).unwrap();
        let mut operations = actor.scope.operations.clone();
        assert!(operations.iter().any(|o| o == operation), "{operation}");
        operations.retain(|o| o != operation);
        store
            .set_credential_operations_for_test(
                &admin,
                &actor.identity_id,
                &actor.credential_id,
                &operations,
            )
            .unwrap();
    })
    .await
    .unwrap();
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Step {
    Allocated,
    Started,
    Decoded,
}

/// Bring the new device to `step`.
async fn reach(
    status: &mut Controller,
    step: Step,
    target: &mut Target,
    command: &TransitionCommand,
    prepared: &OperationUpdated,
) {
    target
        .allocate_when_prepared(status, command, prepared)
        .await;
    if step != Step::Allocated {
        target.begin_media(command, prepared).await;
    }
    if step == Step::Decoded {
        target.decode_private_audio().await;
    }
}

impl Room {
    /// Ask for the move and wait until the new device may come.
    async fn ask(&mut self, id: &str) -> (TransitionCommand, Target, OperationUpdated) {
        let revision = topology_revision(&self.reader, &self.call.cid).await;
        let command = replace_command(id, &self.call.cid, revision, &self.endpoint);
        let target = Target::open(&self.new).await;
        self.controller
            .http
            .transition(command.clone())
            .await
            .unwrap();
        let prepared = wait_preparing(&mut self.status, &command).await;
        (command, target, prepared)
    }

    /// Ask for the move and prepare the new device up to decoded audio.
    async fn prepare(&mut self, id: &str) -> (TransitionCommand, Target) {
        let (command, mut target, prepared) = self.ask(id).await;
        reach(
            &mut self.status,
            Step::Decoded,
            &mut target,
            &command,
            &prepared,
        )
        .await;
        (command, target)
    }

    /// Nothing of the move is left: the old device holds the call as before,
    /// the new one neither hears nor is heard, and the third person is where
    /// they were.
    async fn as_it_was(&mut self, new: Option<&mut Party>, case: &str) {
        assert_eq!(
            connection_state(&self.reader, &self.call.cid, OLD).await,
            Some(("ready".into(), 1)),
            "{case}"
        );
        assert_eq!(
            connection_state(&self.reader, &self.call.cid, REMOTE).await,
            Some(("ready".into(), 1)),
            "{case}"
        );
        if let Some(new) = new {
            silent(&mut self.call.remote, new, &format!("{case}: new hears")).await;
            silent(new, &mut self.call.remote, &format!("{case}: new is heard")).await;
            silent(&mut self.third, new, &format!("{case}: new hears third")).await;
        }
        talking(&mut self.call.remote, &mut self.call.old, case).await;
        drain(&mut self.call.old).await;
        assert!(
            hears(&mut self.third, &mut self.call.old).await,
            "{case}: third→old"
        );
        drain(&mut self.third).await;
        assert!(
            hears(&mut self.call.remote, &mut self.third).await,
            "{case}: remote→third"
        );
    }

    /// The new device holds the call and hears exactly the people the old
    /// one heard.
    async fn moved(&mut self, moved: &mut Party, case: &str) {
        talking(&mut self.call.remote, moved, case).await;
        drain(moved).await;
        assert!(hears(&mut self.third, moved).await, "{case}: third→moved");
        drain(&mut self.third).await;
        assert!(
            hears(&mut self.call.remote, &mut self.third).await,
            "{case}: remote→third"
        );
        silent(moved, &mut self.third, &format!("{case}: moved→third")).await;
        silent(
            &mut self.third,
            &mut self.call.remote,
            &format!("{case}: third→remote"),
        )
        .await;
        silent(
            &mut self.call.remote,
            &mut self.call.old,
            &format!("{case}: remote→old"),
        )
        .await;
        silent(
            &mut self.third,
            &mut self.call.old,
            &format!("{case}: third→old"),
        )
        .await;
    }

    async fn close(self, extra: Vec<CanonicalClient>) {
        for client in extra.into_iter().chain([
            self.call.old.client,
            self.call.remote.client,
            self.third.client,
        ]) {
            let _ = client.shutdown().await;
        }
        self.host.finish().await;
    }
}

/// The new device says it is ready. While the server is still working a
/// change in ("not-ready") or cannot reach its database, the device says the
/// same again; the server has no event for it to wait on.
async fn say_ready(target: &mut Target) -> (connect_client::Result<OperationUpdated>, usize) {
    let asked = Instant::now();
    let mut again = 0;
    loop {
        match target.confirm_ready().await {
            Err(ClientError::Application(error))
                if matches!(
                    error.code.as_str(),
                    "not-ready" | "authority-busy" | "storage-unavailable"
                ) && asked.elapsed() < Duration::from_secs(8) =>
            {
                again += 1;
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            ready => return (ready, again),
        }
    }
}

// ---------------------------------------------------------------------------
// The right device
// ---------------------------------------------------------------------------

/// Old test: allocation::replacement_target_rejects_non_duplex_audio_
/// unsupported_media_and_unprovisioned_video_without_effects, cases
/// "two-audio", "one-way" and "missing-audio". contracts/device-replacement.md:
/// the offer of the new device must contain exactly one duplex audio stream.
/// The server says so with a definite code at the allocation and at the media
/// start, and keeps nothing for the refused offer: the same device then
/// offers one stream and the same move completes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_new_device_that_offers_two_audio_streams_never_takes_the_call() {
    let voice = |id: &str, direction: &str| json!({"id":id,"kind":"audio","direction":direction,"codec_preferences":["g.711-mu"]});
    let offers = [
        (
            "two audio streams",
            vec![
                voice("replacement-voice", "sendrecv"),
                voice("other-voice", "sendrecv"),
            ],
        ),
        (
            "a second that only receives",
            vec![
                voice("replacement-voice", "sendrecv"),
                voice("other-voice", "recvonly"),
            ],
        ),
        (
            "one-way audio",
            vec![voice("replacement-voice", "sendonly")],
        ),
        (
            "no audio",
            vec![
                json!({"id":"camera","kind":"video","direction":"sendrecv","codec_preferences":["vp8"]}),
            ],
        ),
    ];
    for (name, streams) in offers {
        let offer = || {
            serde_json::from_value(json!({
                "substrate":"quic",
                "capabilities":pcmu_capabilities(),
                "streams_offered":streams,
            }))
            .unwrap()
        };
        // At the allocation.
        let case = format!("{name}, allocation");
        let mut room = self::room().await;
        let (command, mut target, prepared) = room.ask("one-audio-stream").await;
        let refused = target
            .client
            .allocate_native_replacement_target(&command, &prepared, offer())
            .await;
        match &refused {
            Err(ClientError::Application(problem)) => {
                assert_eq!(problem.code, "invalid-request", "{case}: {problem:?}")
            }
            other => panic!("{case}: the server did not refuse the offer: {other:?}"),
        }
        let now = room.status.status(&command).await.unwrap();
        assert_eq!(state_of(&now), "preparing", "{case}");
        // Nothing is held for the refused offer.
        let (done, during) = while_talking(&mut room.call.remote, &mut room.third, async {
            reach(
                &mut room.status,
                Step::Decoded,
                &mut target,
                &command,
                &prepared,
            )
            .await;
            target.confirm_ready().await.unwrap();
            wait_terminal(&mut room.status, &command).await
        })
        .await;
        assert_eq!(state_of(&done), "completed", "{case}: {done:?}");
        assert!(
            during.max_gap <= MAX_PRE_CUT_GAP,
            "{case}: {:?}",
            during.max_gap
        );
        let mut moved = target.party();
        room.moved(&mut moved, &case).await;
        room.close(vec![moved.client]).await;

        // At the media start.
        let case = format!("{name}, media start");
        let mut room = self::room().await;
        let (command, mut target, prepared) = room.ask("one-audio-stream").await;
        reach(
            &mut room.status,
            Step::Allocated,
            &mut target,
            &command,
            &prepared,
        )
        .await;
        let (request, scope) = target
            .client
            .begin_native_replacement_media(&command, &prepared, offer())
            .await
            .unwrap();
        let answer = receive_control(&mut target.client).await.unwrap();
        let said = answer.original();
        assert_eq!(answer.kind(), "error", "{case}: {said}");
        assert_eq!(said["in_reply_to"], request, "{case}: {said}");
        assert_eq!(said["payload"]["code"], 400, "{case}: {said}");
        let now = room.status.status(&command).await.unwrap();
        assert_ne!(state_of(&now), "completed", "{case}");
        assert!(now.result.is_none(), "{case}");
        let candidate = scope.connection_id.clone().unwrap();
        assert_ne!(
            connection_state(&room.reader, &room.call.cid, &candidate)
                .await
                .map(|s| s.0),
            Some("ready".into()),
            "{case}"
        );
        room.as_it_was(None, &case).await;
        room.close(vec![target.client]).await;
    }
}

/// Old test: commit::activation_barrier::readiness_requires_exact_
/// installation_before_and_at_commit_and_failed_final_write_rolls_back.
/// The new device decoded audio and then went away without its ready word,
/// so it is not installed: the move ends without a result and the three
/// people are where they were.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_new_device_that_goes_away_before_the_switch_leaves_three_people_as_they_were() {
    let mut room = room().await;
    let (command, target) = room.prepare("new-device-gone").await;
    let candidate = target.connection_id();
    // A gap may also come a little after the move has ended.
    let tail = Duration::from_secs(1);
    let (done, during) =
        while_talking_with_tail(&mut room.call.remote, &mut room.third, tail, async {
            target.client.shutdown().await.unwrap();
            wait_terminal(&mut room.status, &command).await
        })
        .await;
    assert_ne!(state_of(&done), "completed", "{done:?}");
    assert!(done.result.is_none(), "{done:?}");
    assert!(during.max_gap <= MAX_PRE_CUT_GAP, "{:?}", during.max_gap);
    assert_ne!(
        connection_state(&room.reader, &room.call.cid, &candidate)
            .await
            .map(|s| s.0),
        Some("ready".into())
    );
    room.as_it_was(None, "the new device went away").await;
    room.close(vec![]).await;
}

/// Old test: commit::scene_unary::invocation_local_scene_owner_revalidates_
/// physical_identity_and_retirement_before_return, cases "database" and
/// "lock". While the server's database or lock file is not the file it
/// opened, it takes no ready word and switches nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_server_whose_database_or_lock_file_was_replaced_takes_no_ready_word() {
    struct Displaced {
        original: PathBuf,
        saved: PathBuf,
    }
    impl Displaced {
        /// A copy with the same content stands where the file was.
        fn replace(original: PathBuf) -> Self {
            let saved = original.with_extension("displaced-by-test");
            std::fs::rename(&original, &saved).unwrap();
            std::fs::copy(&saved, &original).unwrap();
            Self { original, saved }
        }
    }
    impl Drop for Displaced {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.original);
            let _ = std::fs::rename(&self.saved, &self.original);
        }
    }
    for change in ["lock", "database"] {
        let mut room = room().await;
        let (command, mut target) = room.prepare("replaced-file").await;
        let database = room.host.server().store.path().to_path_buf();
        let path = if change == "database" {
            database
        } else {
            let locks = std::fs::read_dir(database.parent().unwrap())
                .unwrap()
                .map(|entry| entry.unwrap().path())
                .filter(|path| {
                    path.file_name()
                        .unwrap()
                        .to_string_lossy()
                        .starts_with(".connect-runtime-")
                        && path.extension().is_some_and(|ext| ext == "lock")
                })
                .collect::<Vec<_>>();
            assert_eq!(locks.len(), 1, "{locks:?}");
            locks.into_iter().next().unwrap()
        };
        let displaced = Displaced::replace(path);
        let said = tokio::time::timeout(Duration::from_secs(10), target.confirm_ready()).await;
        // The server's own file is back before anything else is asked.
        drop(displaced);
        eprintln!("CONTRACT-OBSERVATION {change} replaced: ready word {said:?}");
        assert!(
            !matches!(said, Ok(Ok(_))),
            "{change}: the server took the ready word over a replaced file"
        );
        let now = room.status.status(&command).await;
        eprintln!(
            "CONTRACT-OBSERVATION {change} restored: {:?}",
            now.as_ref().map(state_of)
        );
        assert!(
            !now.is_ok_and(|now| state_of(&now) == "completed" || now.result.is_some()),
            "{change}: the move completed without a ready word"
        );
        if change == "database" {
            // A copy stood in for the database for a moment, and what the
            // server wrote to it is gone. Nothing more is claimed here than
            // that the new device does not hold the call.
            let mut new = target.party();
            silent(&mut room.call.remote, &mut new, change).await;
            silent(&mut new, &mut room.call.remote, change).await;
            room.close(vec![new.client]).await;
            continue;
        }
        talking(&mut room.call.remote, &mut room.call.old, change).await;
        // The refusal cost the new device nothing: with the server's own
        // lock file back it says the same again and the same move completes.
        let (done, during) = while_talking(&mut room.call.remote, &mut room.third, async {
            let (said, _) = say_ready(&mut target).await;
            said.unwrap();
            wait_terminal(&mut room.status, &command).await
        })
        .await;
        assert_eq!(state_of(&done), "completed", "{done:?}");
        assert!(during.max_gap <= MAX_PRE_CUT_GAP, "{:?}", during.max_gap);
        let mut moved = target.party();
        room.moved(&mut moved, "after the lock file came back")
            .await;
        room.close(vec![moved.client]).await;
    }
}

// ---------------------------------------------------------------------------
// The right person: who asked for the move
// ---------------------------------------------------------------------------

/// Old test: commit::scene_unary::completed_packet_capture_does_not_reuse_
/// operator_endpoint_key_or_cancel_authority, case "operator-scope". The
/// person who asked for the move loses the permission to move calls while
/// the new device is prepared. The move never completes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_controller_who_may_no_longer_move_calls_never_completes_the_move() {
    for step in [Step::Allocated, Step::Started, Step::Decoded] {
        let case = format!("permission to move withdrawn, {step:?}");
        let mut room = room().await;
        let (command, mut target, prepared) = room.ask("no-longer-allowed").await;
        reach(&mut room.status, step, &mut target, &command, &prepared).await;
        forbid(&room.host, &room.controller.token, "connection.replace").await;
        // The new device goes on as if nothing had happened; every refusal
        // is correct, and none is needed before the last step.
        match step {
            Step::Allocated => {
                let started = target.try_begin_media(&command, &prepared).await;
                eprintln!(
                    "CONTRACT-OBSERVATION {case}: media start {:?}",
                    started.err()
                );
            }
            // Its private audio stops, so there is nothing left for it to do.
            Step::Started => {}
            Step::Decoded => {
                let (said, _) = say_ready(&mut target).await;
                eprintln!("CONTRACT-OBSERVATION {case}: ready word {:?}", said.err());
            }
        }
        let done = wait_terminal(&mut room.status, &command).await;
        assert_eq!(done.record_id, prepared.record_id, "{case}");
        assert_ne!(state_of(&done), "completed", "{case}");
        assert!(done.result.is_none(), "{case}");
        if step == Step::Allocated {
            room.as_it_was(None, &case).await;
            room.close(vec![target.client]).await;
        } else {
            let mut never = target.party();
            room.as_it_was(Some(&mut never), &case).await;
            room.close(vec![never.client]).await;
        }
    }
}

/// The same old test, case "operator-expiry": the credential of the person
/// who asked runs out after the new device decoded audio and before it says
/// it is ready.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_controller_whose_credential_runs_out_in_the_last_step_never_completes_the_move() {
    let mut room = room().await;
    let lifetime = Duration::from_secs(15);
    let short = room.host.issue_for(
        &room.host.owner.identity_id,
        REPLACE_OPS,
        lifetime.as_secs() as i64,
    );
    let expires = Instant::now() + lifetime + Duration::from_secs(1);
    room.controller = Controller::resume(&room.host, short.token).await;
    let (command, mut target) = room.prepare("asker-expires").await;
    assert!(
        Instant::now() < expires,
        "the preparation outlived the credential"
    );
    let ((said, _), during) = while_talking(&mut room.call.remote, &mut room.call.old, async {
        tokio::time::sleep_until(expires).await;
        say_ready(&mut target).await
    })
    .await;
    eprintln!(
        "CONTRACT-OBSERVATION asker expired: ready word {:?}",
        said.err()
    );
    assert!(during.max_gap <= MAX_PRE_CUT_GAP, "{:?}", during.max_gap);
    let done = wait_terminal(&mut room.status, &command).await;
    assert_ne!(state_of(&done), "completed", "{done:?}");
    assert!(done.result.is_none(), "{done:?}");
    let mut never = target.party();
    room.as_it_was(Some(&mut never), "the asker's credential ran out")
        .await;
    room.close(vec![never.client]).await;
}

// ---------------------------------------------------------------------------
// One attempt and one record
// ---------------------------------------------------------------------------

/// Old test: commit::not_submitted::original_not_submitted_scoped_metadata_
/// refuses_wrong_row_deltas_while_retained_media_remains_live. The switch is
/// refused before anything is switched, because the new device may no longer
/// listen. Asking again with the same command answers with the same record
/// and starts nothing, and the people who stay keep hearing each other the
/// whole time.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_move_refused_at_the_last_step_answers_a_repeat_with_the_same_record() {
    let mut room = room().await;
    let before = topology_revision(&room.reader, &room.call.cid).await;
    let (command, mut target) = room.prepare("refused-then-repeated").await;
    let new_token = room.new.credential.clone();
    let (done, during) = while_talking(&mut room.call.remote, &mut room.third, async {
        forbid(&room.host, &new_token, "stream.subscribe").await;
        let (said, _) = say_ready(&mut target).await;
        eprintln!(
            "CONTRACT-OBSERVATION refused switch: ready word {:?}",
            said.err()
        );
        wait_terminal(&mut room.status, &command).await
    })
    .await;
    assert_ne!(state_of(&done), "completed", "{done:?}");
    assert!(done.result.is_none(), "{done:?}");
    assert!(during.heard >= 10, "{}", during.heard);
    assert!(during.max_gap <= MAX_PRE_CUT_GAP, "{:?}", during.max_gap);

    let (repeat, during) = while_talking(&mut room.call.remote, &mut room.call.old, async {
        room.controller.http.transition(command.clone()).await
    })
    .await;
    assert!(during.max_gap <= MAX_PRE_CUT_GAP, "{:?}", during.max_gap);
    let repeat = repeat.expect("a repeat of the same command is answered with its record");
    assert_eq!(repeat.record_id, done.record_id);
    assert_eq!(state_of(&repeat), state_of(&done));
    assert!(repeat.result.is_none(), "{repeat:?}");
    let later = room.status.status(&command).await.unwrap();
    assert_eq!(later.record_id, done.record_id);
    assert_eq!(state_of(&later), state_of(&done));
    assert_eq!(
        topology_revision(&room.reader, &room.call.cid).await,
        before,
        "a refused move or its repeat changed who is in the call"
    );
    let mut never = target.party();
    room.as_it_was(Some(&mut never), "after the repeat").await;
    room.close(vec![never.client]).await;
}

// ---------------------------------------------------------------------------
// Who may hear, with a third person in the call
// ---------------------------------------------------------------------------

/// Old test: commit::scene_unary::runtime_parity::the_owner_cut_touches_
/// exactly_the_store_replacement_audience. The third person listens to the
/// person who stays. A move of the owner's device is none of their business:
/// they hear every packet through preparation and switch.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_move_never_interrupts_what_the_third_person_hears() {
    let mut room = room().await;
    let (command, mut target, prepared) = room.ask("third-keeps-hearing").await;
    let (done, during) = while_talking_with_tail(
        &mut room.call.remote,
        &mut room.third,
        Duration::from_secs(1),
        async {
            reach(
                &mut room.status,
                Step::Decoded,
                &mut target,
                &command,
                &prepared,
            )
            .await;
            target.confirm_ready().await.unwrap();
            wait_terminal(&mut room.status, &command).await
        },
    )
    .await;
    assert_eq!(state_of(&done), "completed", "{done:?}");
    assert!(during.heard >= 50, "{}", during.heard);
    assert!(
        during.max_gap <= MAX_PRE_CUT_GAP,
        "the third person met a gap of {:?} during the move",
        during.max_gap
    );
    let mut moved = target.party();
    room.moved(&mut moved, "after the move").await;
    room.close(vec![moved.client]).await;
}

/// Old test: commit::scene_unary::custody::packet_subset::one_private_packet_
/// ignores_only_unrelated_origin_and_rechecks_selected_operator_and_root,
/// case "unrelated-credential". Somebody who is not in the call is revoked
/// just before the switch. The move completes and everybody hears exactly
/// whom they heard.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_outsider_revoked_just_before_the_switch_changes_nothing() {
    let mut room = room().await;
    let (command, mut target) = room.prepare("outsider-revoked").await;
    let outsider = room.outsider.clone();
    let (done, during) = while_talking(&mut room.call.remote, &mut room.call.old, async {
        room.host.revoke(&outsider).await;
        let (said, again) = say_ready(&mut target).await;
        said.unwrap();
        eprintln!("CONTRACT-OBSERVATION outsider revoked: ready word repeated {again} times");
        wait_terminal(&mut room.status, &command).await
    })
    .await;
    assert_eq!(state_of(&done), "completed", "{done:?}");
    assert!(during.max_gap <= MAX_PRE_CUT_GAP, "{:?}", during.max_gap);
    let mut moved = target.party();
    room.moved(&mut moved, "outsider revoked").await;
    room.close(vec![moved.client]).await;
}

/// Old test: commit::scene_unary::final_admission::native_commit_same_
/// attempt_readmission_refuses_changed_ledger_identity_currentness_and_
/// foreign_scene, case of a third person on a changed connection. The third
/// person hangs up and joins again on another connection just before the
/// switch. However the move ends, the device that holds the call afterwards
/// does not hear the new connection until it chooses to, and the connection
/// that left is silent.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_third_person_who_joins_again_just_before_the_switch_is_not_carried_over() {
    const AGAIN: &str = "replace-third-again";
    let mut room = room().await;
    let cid = room.call.cid.clone();
    let (command, mut target) = room.prepare("third-joins-again").await;

    let nobody = Party::new(
        CanonicalClient::open(room.reader.clone()).await.unwrap(),
        "nobody",
        0,
        0,
    );
    let left = std::mem::replace(&mut room.third, nobody);
    left.client.shutdown().await.unwrap();
    let until = Instant::now() + Duration::from_secs(10);
    // The snapshot is the only place that says a connection has ended.
    while connection_state(&room.reader, &cid, THIRD)
        .await
        .is_some_and(|(state, _)| state != "retired")
    {
        assert!(Instant::now() < until, "the third person never left");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let (config, _) = room
        .host
        .device(&room.third_identity, "third-again", &["stream.subscribe"]);
    let mut client = CanonicalClient::open(config.clone()).await.unwrap();
    let handle = join_audio(&mut client, &cid, "third-again-offer", AGAIN, "again-voice").await;
    wait_completed(&room.host, &config.credential, &cid, "third-again-offer").await;
    let nobody = std::mem::replace(
        &mut room.third,
        Party::new(client, AGAIN, handle, 0x7468_6902),
    );
    let _ = nobody.client.shutdown().await;

    let (said, _) = say_ready(&mut target).await;
    let done = wait_terminal(&mut room.status, &command).await;
    let case = format!("third joined again, {}", state_of(&done));
    eprintln!(
        "CONTRACT-OBSERVATION {case}: ready word {:?}, {:?}",
        said.err(),
        done.problem
    );
    let mut new = target.party();
    let completed = state_of(&done) == "completed";
    {
        let (holder, other) = if completed {
            (&mut new, &mut room.call.old)
        } else {
            (&mut room.call.old, &mut new)
        };
        talking(&mut room.call.remote, holder, &case).await;
        silent(
            &mut room.call.remote,
            other,
            &format!("{case}: the other device hears"),
        )
        .await;
        silent(
            other,
            &mut room.call.remote,
            &format!("{case}: the other device is heard"),
        )
        .await;
        // The listening the old device chose named a connection that is gone.
        silent(
            &mut room.third,
            holder,
            &format!("{case}: joined-again→holder"),
        )
        .await;
        silent(
            &mut room.third,
            other,
            &format!("{case}: joined-again→other"),
        )
        .await;
        silent(
            &mut room.third,
            &mut room.call.remote,
            &format!("{case}: joined-again→remote"),
        )
        .await;
        silent(
            &mut room.call.remote,
            &mut room.third,
            &format!("{case}: remote→joined-again"),
        )
        .await;
    }
    // Once they choose each other again they hear each other.
    hear_each_other(
        &room.reader,
        &cid,
        (&mut room.third, "again-voice"),
        (&mut room.call.remote, "remote-voice"),
    )
    .await;
    talking(&mut room.call.remote, &mut room.third, &case).await;
    room.close(vec![new.client]).await;
}

/// The third person may no longer listen (their credential loses
/// stream.subscribe). They stop hearing; the two others go on. Whether the
/// third person is still heard is not claimed: the server ends the whole
/// connection of a credential whose permissions were cut.
async fn third_stops_hearing(
    remote: &mut Party,
    third: &mut Party,
    device: &mut Party,
    case: &str,
) {
    silent(
        remote,
        third,
        &format!("{case}: the third person still hears"),
    )
    .await;
    talking(remote, device, case).await;
}

/// Old test: commit::scene_unary::packet_scene_actor_reuse_cannot_publish_
/// facts_across_external_recipient_change. What the third person may receive
/// is withdrawn after a completed move; nothing the move carried over lets
/// them go on hearing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_third_person_who_may_no_longer_listen_hears_nothing_after_a_move() {
    let mut room = room().await;
    let (command, mut target) = room.prepare("third-deaf-after").await;
    target.confirm_ready().await.unwrap();
    let done = wait_terminal(&mut room.status, &command).await;
    assert_eq!(state_of(&done), "completed", "{done:?}");
    let mut moved = target.party();
    room.moved(&mut moved, "after the move").await;
    forbid(&room.host, &room.third_token, "stream.subscribe").await;
    third_stops_hearing(
        &mut room.call.remote,
        &mut room.third,
        &mut moved,
        "withdrawn after the move",
    )
    .await;
    room.close(vec![moved.client]).await;
}

/// The same withdrawal just before the switch. Whether or not the move then
/// completes, the third person hears nothing and the others go on.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_third_person_who_may_no_longer_listen_hears_nothing_when_a_move_switches() {
    let mut room = room().await;
    let (command, mut target) = room.prepare("third-deaf-during").await;
    forbid(&room.host, &room.third_token, "stream.subscribe").await;
    let (said, _) = say_ready(&mut target).await;
    let done = wait_terminal(&mut room.status, &command).await;
    let case = format!("withdrawn before the switch, {}", state_of(&done));
    eprintln!(
        "CONTRACT-OBSERVATION {case}: ready word {:?}, {:?}",
        said.err(),
        done.problem
    );
    let mut new = target.party();
    if state_of(&done) == "completed" {
        third_stops_hearing(&mut room.call.remote, &mut room.third, &mut new, &case).await;
        silent(&mut room.call.remote, &mut room.call.old, &case).await;
    } else {
        silent(&mut room.call.remote, &mut new, &case).await;
        silent(&mut new, &mut room.call.remote, &case).await;
        third_stops_hearing(
            &mut room.call.remote,
            &mut room.third,
            &mut room.call.old,
            &case,
        )
        .await;
    }
    room.close(vec![new.client]).await;
}

/// Old test: commit::scoped_handoff::continuation_audio::failed_final_ready_
/// keeps_original_candidate_pcm_under_registered_continuation, the part
/// "a healthy other pair is not cut". Nobody can read or write the database
/// when the new device says it is ready. Whether the server takes the word
/// at once or tells the device to say it again, the same move completes
/// when the database is back, and the third person, who has no part in the
/// move, hears the person who stays through all of it. (The refused ready
/// word itself is in a_server_whose_database_or_lock_file_was_replaced_
/// takes_no_ready_word.)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_switch_that_waits_for_a_held_database_costs_the_third_person_nothing() {
    let mut room = room().await;
    let (command, mut target) = room.prepare("busy-at-the-ready-word").await;
    let held = Duration::from_secs(2);
    let store = room.host.server().store.clone();
    let (taken, begun) = tokio::sync::oneshot::channel();
    let holder = tokio::task::spawn_blocking(move || {
        store.with_exclusive_sql_held_for_test(|| {
            taken.send(()).unwrap();
            std::thread::sleep(held);
        })
    });
    begun.await.unwrap();
    let ((done, again), during) = while_talking_with_tail(
        &mut room.call.remote,
        &mut room.third,
        Duration::from_secs(1),
        async {
            let (said, again) = say_ready(&mut target).await;
            said.unwrap();
            holder.await.unwrap().unwrap();
            (wait_terminal(&mut room.status, &command).await, again)
        },
    )
    .await;
    eprintln!("CONTRACT-OBSERVATION busy database: ready word repeated {again} times");
    assert_eq!(state_of(&done), "completed", "{done:?}");
    assert!(during.heard >= 100, "{}", during.heard);
    assert!(
        during.max_gap <= CLEAN_GAP,
        "the third person met a gap of {:?}",
        during.max_gap
    );
    let mut moved = target.party();
    room.moved(&mut moved, "after the busy database").await;
    room.close(vec![moved.client]).await;
}

/// An ordinary join, which is not a device move, with two audio streams: the
/// server refuses to admit the person and says so (today only after it has
/// negotiated both streams).
/// The join is recorded as failed and holds no place in the call: the same
/// person then joins with one stream and the three people hear each other as
/// in any call.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_person_who_joins_with_two_audio_streams_is_told_no_and_joins_with_one() {
    use rvoip_uctp::v2::payloads::OperationState;
    // A connection name is never given twice, also after a refusal.
    const AGAIN: &str = "replace-third-again";
    if let Ok(filter) = tracing_subscriber::EnvFilter::try_from_default_env() {
        let _ = tracing_subscriber::fmt()
            .with_env_filter(filter)
            .with_test_writer()
            .try_init();
    }
    let host = Host::start("EdDSA").await;
    let third_identity = host
        .server()
        .store
        .create_identity("behaviour-two-voices")
        .unwrap()
        .id;
    let mut call = negotiate_call_with(&host, &[&third_identity]).await;
    let (config, _) = host.device(&third_identity, "third", &["stream.subscribe"]);
    let mut client = CanonicalClient::open(config.clone()).await.unwrap();
    let cid = call.cid.clone();
    let voice = |id: &str| json!({"id":id,"kind":"audio","direction":"sendrecv","codec_preferences":["g.711-mu"]});
    let offer = json!({
        "substrate":"quic",
        "capabilities":pcmu_capabilities(),
        "streams_offered":[voice("third-voice"), voice("third-second-voice")],
    });
    let answer = offer_media(&mut client, (&cid, SESSION), "two-voices", THIRD, offer).await;
    let handles = answer.original()["payload"]["substrate_setup"]["streams"]
        .as_array()
        .unwrap()
        .iter()
        .map(|stream| u16::try_from(stream["stream_local_id"].as_u64().unwrap()).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(handles.len(), 2, "{:?}", answer.original());
    let refusal = receive_control(&mut client).await.unwrap();
    assert_eq!(refusal.kind(), "error", "{:?}", refusal.original());
    assert_eq!(refusal.original()["operation_id"], "two-voices");
    // The code is not fixed here. Today it is 403 after the negotiation; the
    // ruled answer is 501 unsupported at the offer (gate-6-follow-ups.md).
    let mut http = CanonicalHttpClient::open(host.http_config(&config.credential))
        .await
        .unwrap();
    let record = http
        .operation_get("two-voices", conversation_scope(&cid))
        .await
        .unwrap();
    assert_eq!(record.state, OperationState::Failed);
    let _ = client.shutdown().await;

    let mut client = CanonicalClient::open(config.clone()).await.unwrap();
    let handle = join_audio(&mut client, &cid, "one-voice", AGAIN, "third-voice").await;
    wait_completed(&host, &config.credential, &cid, "one-voice").await;
    subscribe(
        &mut client,
        &cid,
        AGAIN,
        "third-hears-remote",
        1,
        "remote-voice",
    )
    .await;
    subscribe(
        &mut call.old.client,
        &cid,
        OLD,
        "old-hears-third",
        2,
        "third-voice",
    )
    .await;
    let mut third = Party::new(client, AGAIN, handle, 0x7468_6902);
    activate_call_with(&mut call, Some(&mut third)).await;
    assert!(hears(&mut call.remote, &mut third).await, "remote→third");
    assert!(hears(&mut third, &mut call.old).await, "third→old");
    talking(&mut call.remote, &mut call.old, "after the join").await;
    for client in [call.old.client, call.remote.client, third.client] {
        let _ = client.shutdown().await;
    }
    host.finish().await;
}
