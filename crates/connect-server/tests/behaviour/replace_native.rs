//! `connection.replace` of a native PCMU device, observed only through the
//! public client and server interfaces.
//!
//! Merged with the cloud thread's suite (`behaviour_connection_replace`,
//! 095f27e2): permission refusal, revocation, same-operation retry and
//! restart live there. This file keeps only what that suite does not cover:
//! the cut-transition gap bound on the successor, the target lost before the
//! switch by device shutdown, and the target lost after the switch.
use super::replace_support::*;
use super::*;
use connect_client::canonical::CanonicalClient;
use connect_protocol::replacement_activation::{NativeActivationAudience, SequenceMembership};
use tokio::time::Instant;

fn shared_runtime_snapshot(f: &Fixture) -> connect_service::CanonicalRuntimeSnapshot {
    f.server.service.canonical_runtime_snapshot().unwrap()
}

async fn finish(call: Call, extra: Vec<CanonicalClient>) {
    for client in extra {
        let _ = client.shutdown().await;
    }
    let _ = call.old.shutdown().await;
    let _ = call.retained.shutdown().await;
    call.f.server.shutdown().await.unwrap();
}

/// Old device and retained device speak while `work` runs.
async fn while_speaking<T>(call: &Call, work: impl std::future::Future<Output = T>) -> T {
    speak(
        call.audio_epoch,
        &[
            (&call.old, call.old_handle, OLD_SSRC),
            (&call.retained, call.retained_handle, RETAINED_SSRC),
        ],
        work,
    )
    .await
}

/// Assert that the retained listener kept hearing the old device.
fn old_kept_playing(heard: &Heard, since: Instant) {
    let after: Vec<_> = heard
        .of(OLD_SSRC)
        .into_iter()
        .filter(|t| *t >= since)
        .collect();
    assert!(
        after.len() >= 20,
        "old device went quiet: {} packets",
        after.len()
    );
    let gap = after
        .windows(2)
        .map(|w| w[1] - w[0])
        .max()
        .unwrap_or_default();
    assert!(gap <= CLEAN_GAP, "old device gap {gap:?}");
    assert!(
        heard.of(NEW_SSRC).is_empty(),
        "unswitched candidate was heard"
    );
}

/// The common successful replace. Returns the completed record.
async fn replace_to_completion(
    call: &Call,
    heard: &Heard,
    operation: &str,
    device_index: usize,
) -> (
    Value,
    Prepared,
    connect_client::canonical::CanonicalHttpClient,
    connect_protocol::transitions::TransitionCommand,
) {
    let (device, endpoint) = replacement_device(&call.f, device_index);
    let (mut controller, _) = controller(&call.f, true).await;
    let revision = topology_revision(&call).await;
    let command = command(call, operation, &endpoint, revision);
    let speaking = Instant::now();
    let (done, prepared) = while_speaking(call, async {
        let (_root, mut prepared) = prepare(&call.f, &mut controller, device, &command).await;
        let highest_private = confirm(&mut prepared, call.audio_epoch).await;
        let done = wait_state(
            (&call.f, &call.f.client.identity_id),
            &mut controller,
            &call.cid,
            Some("codec-target"),
            operation,
            &["completed", "failed", "cancelled", "unknown"],
            Duration::from_secs(15),
        )
        .await;
        assert_eq!(done["state"], "completed", "{done}");
        let boundary = prepared.readiness.activation_from_completed(&done).unwrap();
        let NativeActivationAudience::Public { streams } = boundary.audience else {
            panic!("native public device move omitted its activation cut");
        };
        assert_eq!(streams.len(), 1);
        assert_eq!(
            streams[0].membership(highest_private).unwrap(),
            SequenceMembership::Private
        );
        (done, prepared)
    })
    .await;
    // Exclude the signed activation exchange from the switch window.
    let old = heard.of(OLD_SSRC);
    let during = &old[old.partition_point(|arrival| *arrival < speaking)..];
    let first = during
        .first()
        .expect("no original audio during preparation");
    let startup = first.duration_since(speaking);
    assert!(startup <= CLEAN_GAP, "original startup gap {startup:?}");
    let gap = during
        .windows(2)
        .map(|w| w[1] - w[0])
        .max()
        .unwrap_or_default();
    assert!(gap <= CLEAN_GAP, "original gap during preparation {gap:?}");
    (done, prepared, controller, command)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replace_native_success_switches_device_without_a_gap_beyond_the_bound() {
    let call = call().await;
    let (heard, listener) = listen(&call.retained);
    let (done, prepared, _controller, _) =
        replace_to_completion(&call, &heard, "replace-success", 301).await;
    assert_eq!(done["result"]["generation"], 2, "{done}");
    assert_eq!(
        done["result"]["connection_id"],
        prepared.connection.as_str()
    );
    assert_eq!(done["result"]["replaces"], "codec-target");
    assert_eq!(
        done["result"]["retired_connection_ids"],
        json!(["codec-target"])
    );
    assert_eq!(
        done["result"]["retained_connection_ids"],
        json!(["codec-source"])
    );
    // Every device keeps speaking; the retained listener must hear only the
    // successor, and the switch must stay within the existing cut bound.
    speak(
        call.audio_epoch,
        &[
            (&call.old, call.old_handle, OLD_SSRC),
            (&call.retained, call.retained_handle, RETAINED_SSRC),
            (&prepared.device, prepared.handle, NEW_SSRC),
        ],
        tokio::time::sleep(Duration::from_millis(1500)),
    )
    .await;
    let new = heard.of(NEW_SSRC);
    eprintln!("replace behaviour: heard by ssrc {:?}", heard.counts());
    assert!(
        new.len() >= 40,
        "successor not heard: {} packets",
        new.len()
    );
    let cut = heard
        .transition(OLD_SSRC, NEW_SSRC)
        .expect("old then new at the retained listener");
    assert!(cut <= CUT_GAP, "cut gap {cut:?}");
    let first_new = new[0];
    let late_old = heard
        .of(OLD_SSRC)
        .into_iter()
        .filter(|t| *t > first_new + Duration::from_millis(100))
        .count();
    assert_eq!(late_old, 0, "old device still heard after the cut");
    assert!(
        heard.max_gap(NEW_SSRC) <= CLEAN_GAP,
        "successor gap {:?}",
        heard.max_gap(NEW_SSRC)
    );
    eprintln!(
        "replace behaviour: success cut_gap_ms={} new_packets={} max_new_gap_ms={}",
        cut.as_millis(),
        new.len(),
        heard.max_gap(NEW_SSRC).as_millis()
    );
    listener.abort();
    finish(call, vec![prepared.device]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replace_native_target_lost_before_the_switch_keeps_the_old_device() {
    let call = call().await;
    let (heard, listener) = listen(&call.retained);
    let (device, endpoint) = replacement_device(&call.f, 304);
    let (mut controller, _) = controller(&call.f, true).await;
    let revision = topology_revision(&call).await;
    let command = command(&call, "replace-target-lost-early", &endpoint, revision);
    let (state, since) = while_speaking(&call, async {
        let (_root, prepared) = prepare(&call.f, &mut controller, device, &command).await;
        prepared.device.shutdown().await.unwrap();
        let since = Instant::now();
        let state = wait_state(
            (&call.f, &call.f.client.identity_id),
            &mut controller,
            &call.cid,
            Some("codec-target"),
            &command.operation_id,
            &["failed", "cancelled", "completed", "unknown"],
            Duration::from_secs(10),
        )
        .await;
        tokio::time::sleep(Duration::from_millis(800)).await;
        (state, since)
    })
    .await;
    assert!(
        matches!(state["state"].as_str(), Some("failed" | "cancelled")),
        "{state}"
    );
    old_kept_playing(&heard, since);
    assert_eq!(topology_revision(&call).await, revision);
    listener.abort();
    finish(call, vec![]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replace_native_target_lost_after_the_switch_keeps_the_completed_outcome() {
    let call = call().await;
    let (heard, listener) = listen(&call.retained);
    let (done, prepared, mut controller, command) =
        replace_to_completion(&call, &heard, "replace-target-lost-late", 305).await;
    speak(
        call.audio_epoch,
        &[(&prepared.device, prepared.handle, NEW_SSRC)],
        tokio::time::sleep(Duration::from_millis(500)),
    )
    .await;
    assert!(!heard.of(NEW_SSRC).is_empty(), "successor not heard");
    prepared.device.shutdown().await.unwrap();
    let lost = Instant::now();
    // The old device was retired at the cut; losing the successor does not
    // bring it back, and the replace keeps its recorded outcome.
    while_speaking(&call, tokio::time::sleep(Duration::from_millis(1000))).await;
    let late_old = heard.of(OLD_SSRC).into_iter().filter(|t| *t > lost).count();
    assert_eq!(
        late_old, 0,
        "retired device came back after the successor was lost"
    );
    let after = wait_state(
        (&call.f, &call.f.client.identity_id),
        &mut controller,
        &call.cid,
        Some("codec-target"),
        &command.operation_id,
        &["completed", "failed", "cancelled", "unknown"],
        Duration::from_secs(5),
    )
    .await;
    assert_eq!(after["state"], "completed");
    assert_eq!(after["record_id"], done["record_id"]);
    assert_eq!(after["result"], done["result"]);
    listener.abort();
    finish(call, vec![]).await;
}

/// The journal keeps one attempt of a save waiting for this long before it
/// refuses it (connect-durable, the worker's busy timeout).
const JOURNAL_WAIT: Duration = Duration::from_secs(5);

/// Read the move until it has ended, or give up after `within`.
async fn ended(
    call: &Call,
    controller: &mut connect_client::canonical::CanonicalHttpClient,
    operation: &str,
    within: Duration,
) -> Option<Value> {
    let until = Instant::now() + within;
    loop {
        let read = controller
            .operation_get(operation, scope(&call.cid, Some("codec-target"), None))
            .await;
        if let Ok(record) = read {
            let value = serde_json::to_value(record).unwrap();
            if matches!(
                value["state"].as_str(),
                Some("completed" | "failed" | "cancelled" | "unknown")
            ) {
                return Some(value);
            }
        }
        if Instant::now() >= until {
            return None;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// What is taken from the server for a while.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Hold {
    /// Somebody else is writing: a second, plain connection has begun a
    /// write. The server can still read, so it takes the new device's word
    /// that it is ready, and the save of the switch has to wait.
    Writer,
    /// The whole database, reading included. Should the server answer
    /// "busy" to the new device, it says the same again until it is heard.
    Everything,
}

/// A device move whose switch meets a database that is in use.
///
/// The database is taken before the new device says it is ready, which is
/// the last thing the switch waits for, and is given back after `held`. The
/// old device and the person who stays speak the whole time.
///
/// With `Hold::Writer` the new device must be heard while the hold lasts and
/// without one refusal, so that it is the switch itself that waits.
///
/// Whatever the move then does, the person who stays hears the old device
/// without a gap for as long as the database is held, and nothing of the new
/// one. The move is not switched under the hold. Returns how the move ended,
/// or `None` when it was still open 20 s after the release.
async fn switch_while_the_database_is_held(
    operation: &str,
    device_index: usize,
    hold: Hold,
    held: Duration,
) -> (Call, Heard, Prepared, u64, Option<Value>) {
    let call = call().await;
    // Listens until the server stops; one device's datagrams have one reader.
    let (heard, _listener) = listen(&call.retained);
    let (device, endpoint) = replacement_device(&call.f, device_index);
    let (mut controller, _) = controller(&call.f, true).await;
    let revision = topology_revision(&call).await;
    let command = command(&call, operation, &endpoint, revision);
    let (mut prepared, ready) = while_speaking(&call, async {
        let (_root, mut prepared) = prepare(&call.f, &mut controller, device, &command).await;
        let (ready, _) = decode_until_ready(&mut prepared, call.audio_epoch).await;
        (prepared, ready)
    })
    .await;
    assert!(heard.of(NEW_SSRC).is_empty(), "nothing is switched yet");

    let store = call.f.server.store.clone();
    let database = call.f.config.database.clone();
    let (taken, begun) = tokio::sync::oneshot::channel();
    let holder = tokio::task::spawn_blocking(move || match hold {
        Hold::Everything => store.with_exclusive_sql_held_for_test(|| {
            taken.send(Instant::now()).unwrap();
            std::thread::sleep(held);
            Instant::now()
        }),
        Hold::Writer => {
            let other = rusqlite::Connection::open(&database).unwrap();
            other.busy_timeout(Duration::from_secs(5)).unwrap();
            other.execute_batch("BEGIN IMMEDIATE").unwrap();
            taken.send(Instant::now()).unwrap();
            std::thread::sleep(held);
            other.execute_batch("ROLLBACK").unwrap();
            Ok(Instant::now())
        }
    });
    let from = begun.await.unwrap();
    let ((said, refusals), released) = while_speaking(&call, async {
        let saying = async {
            // The same proof again for as long as the server says it is busy.
            // Never after a doubt about the transport.
            let mut refusals = 0usize;
            loop {
                match prepared
                    .device
                    .confirm_native_replacement_ready(&ready)
                    .await
                {
                    Ok(_) => return (Instant::now(), refusals),
                    Err(connect_client::ClientError::Application(problem))
                        if matches!(
                            problem.code.as_str(),
                            "authority-busy" | "storage-unavailable"
                        ) =>
                    {
                        refusals += 1;
                        tokio::time::sleep(Duration::from_millis(100)).await;
                    }
                    Err(error) => panic!("decoded readiness refused: {error:?}"),
                }
            }
        };
        let holding = async {
            // Just before the release: the hold covered the switch.
            tokio::time::sleep_until(from + held - Duration::from_millis(250)).await;
            assert!(
                heard.of(NEW_SSRC).is_empty(),
                "the new device was heard while the database was held"
            );
            holder.await.unwrap().unwrap()
        };
        tokio::join!(saying, holding)
    })
    .await;
    eprintln!(
        "move under a held database: held_ms={} ready_accepted_after_ms={} busy_refusals={refusals}",
        released.duration_since(from).as_millis(),
        said.duration_since(from).as_millis(),
    );

    if hold == Hold::Writer {
        assert_eq!(refusals, 0, "the new device was told to wait");
        assert!(
            said + Duration::from_millis(500) < released,
            "the new device was heard only {:?} before the release: the switch did not wait under the hold",
            released.saturating_duration_since(said)
        );
    }

    // The old device was heard for the whole hold.
    let old: Vec<_> = heard
        .of(OLD_SSRC)
        .into_iter()
        .filter(|at| *at >= from && *at < released)
        .collect();
    let slots = (held.as_millis() / 20) as usize;
    assert!(
        old.len() >= slots * 8 / 10,
        "old device went quiet under the hold (stopped, or switched before the database was free): {} of about {slots} packets",
        old.len()
    );
    let mut gap = old[0].duration_since(from);
    gap = gap.max(released.duration_since(*old.last().unwrap()));
    for pair in old.windows(2) {
        gap = gap.max(pair[1] - pair[0]);
    }
    assert!(gap <= CLEAN_GAP, "old device gap under the hold {gap:?}");
    assert!(
        heard.of(NEW_SSRC).into_iter().all(|at| at >= released),
        "the new device was heard before the database was free"
    );

    let after = Instant::now();
    let done = while_speaking(
        &call,
        ended(&call, &mut controller, operation, Duration::from_secs(20)),
    )
    .await;
    eprintln!(
        "move under a held database: ended_after_release_ms={} outcome={}",
        after.elapsed().as_millis(),
        done.as_ref()
            .map_or(Value::Null, |done| done["state"].clone())
    );
    (call, heard, prepared, revision, done)
}

/// After the switch: once, and the sound runs both ways with the new device.
async fn switched_once(
    call: &Call,
    heard: &Heard,
    prepared: &Prepared,
    revision: u64,
    done: &Value,
) {
    assert_eq!(done["result"]["generation"], 2, "{done}");
    assert_eq!(
        done["result"]["connection_id"],
        prepared.connection.as_str()
    );
    assert_eq!(
        done["result"]["retired_connection_ids"],
        json!(["codec-target"])
    );
    assert_eq!(
        topology_revision(call).await,
        revision + 1,
        "one step of the call for one switch"
    );
    let cuts = done["effects"]
        .as_array()
        .map(|effects| {
            effects
                .iter()
                .filter(|effect| effect["provider"] == "native-replacement-commit")
                .count()
        })
        .unwrap_or_default();
    // The record of a move in the Session owner's path lists no effect of
    // its own; the generation and the revision above count the switch. A
    // second switch would show here as a second effect.
    assert!(cuts <= 1, "more than one switch recorded: {done}");
    let (at_new, new_listener) = listen(&prepared.device);
    let since = Instant::now();
    speak(
        call.audio_epoch,
        &[
            (&call.old, call.old_handle, OLD_SSRC),
            (&call.retained, call.retained_handle, RETAINED_SSRC),
            (&prepared.device, prepared.handle, NEW_SSRC),
        ],
        tokio::time::sleep(Duration::from_millis(1500)),
    )
    .await;
    let new: Vec<_> = heard
        .of(NEW_SSRC)
        .into_iter()
        .filter(|at| *at >= since)
        .collect();
    assert!(new.len() >= 40, "new device not heard: {}", new.len());
    let gap = new
        .windows(2)
        .map(|pair| pair[1] - pair[0])
        .max()
        .unwrap_or_default();
    assert!(gap <= CLEAN_GAP, "new device gap {gap:?}");
    // Old then new at the person who stayed, once: nothing of the old device
    // comes after the first packet of the new one.
    let first_new = heard.of(NEW_SSRC)[0];
    let late_old = heard
        .of(OLD_SSRC)
        .into_iter()
        .filter(|at| *at > first_new + Duration::from_millis(100))
        .count();
    assert_eq!(late_old, 0, "the old device was heard after the switch");
    assert!(
        at_new.of(RETAINED_SSRC).len() >= 40,
        "the new device does not hear the person who stayed: {}",
        at_new.of(RETAINED_SSRC).len()
    );
    assert!(
        at_new.of(OLD_SSRC).is_empty(),
        "the new device hears the old one"
    );
    new_listener.abort();
}

/// The database is in use for about two seconds when the new device says it
/// is ready. The old device keeps its sound, and the switch happens once,
/// after the database is free.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_move_whose_switch_meets_a_busy_database_switches_once_when_it_is_free() {
    let (call, heard, prepared, revision, done) = switch_while_the_database_is_held(
        "replace-busy-database",
        306,
        Hold::Writer,
        Duration::from_secs(2),
    )
    .await;
    let done = done.expect("the move was still open 20 s after the database was free");
    assert_eq!(done["state"], "completed", "{done}");
    switched_once(&call, &heard, &prepared, revision, &done).await;
    finish(call, vec![prepared.device]).await;
}

/// The database stays in use for longer than the journal waits for it. The
/// old device keeps its sound and nothing is switched under the hold. Then
/// the move ends: it completes with one switch, or it ends without one and
/// the old device keeps the call. It may not stay open.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_move_whose_switch_outwaits_the_journal_keeps_the_old_sound_and_ends() {
    let (call, heard, prepared, revision, done) = switch_while_the_database_is_held(
        "replace-database-too-long",
        307,
        Hold::Writer,
        JOURNAL_WAIT + Duration::from_millis(1500),
    )
    .await;
    // Known and ruled for after the gate: a move whose save was refused waits
    // only for the next save in that conversation. If this fails here, the
    // old device kept its sound (checked above) and the move stayed open.
    let done = done.expect("the move was still open 20 s after the database was free");
    if done["state"] == "completed" {
        switched_once(&call, &heard, &prepared, revision, &done).await;
    } else {
        let since = Instant::now();
        while_speaking(&call, tokio::time::sleep(Duration::from_millis(1000))).await;
        old_kept_playing(&heard, since);
        assert_eq!(topology_revision(&call).await, revision);
    }
    finish(call, vec![prepared.device]).await;
}

/// The whole database is out of reach for about two seconds, reading
/// included. If the server tells the new device it is busy, the device says
/// the same again. The move switches once when the database is back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_move_whose_ready_word_meets_an_unreachable_database_switches_once_later() {
    let (call, heard, prepared, revision, done) = switch_while_the_database_is_held(
        "replace-unreachable-database",
        308,
        Hold::Everything,
        Duration::from_secs(2),
    )
    .await;
    let done = done.expect("the move was still open 20 s after the database was free");
    assert_eq!(done["state"], "completed", "{done}");
    switched_once(&call, &heard, &prepared, revision, &done).await;
    finish(call, vec![prepared.device]).await;
}
