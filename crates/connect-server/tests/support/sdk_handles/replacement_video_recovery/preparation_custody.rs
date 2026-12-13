//! Actual signed Service->Core continuation, real Store fences and old-route IO.
use super::*;
use connect_service::canonical_media_projection_fixture::{
    PreparationCustodyPhase, PreparationCustodyProbe,
};
use connect_store::{AuthorityMode, AuthorityScope};
use futures_util::FutureExt;
use std::{
    panic::AssertUnwindSafe,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
};

/// E-e: per media phase (attach, activate, readiness): (first begin entry,
/// recorded entry or "", begins taken, state). Was the replace-owned
/// `native_replacement_media_steps` rows joined to `operation_effects`
/// (attempt ID, effect ID, attempt, state); D6 keeps these phases in owner
/// memory. State: recorded `ok: true` = "confirmed", `ok: false` = "failed",
/// begun and not recorded = "submitting".
type Rows = std::collections::BTreeMap<String, (String, String, u64, String)>;
fn rows(f: &Fixture, operation: &str) -> Rows {
    let Some(owner) = f.server.service.replace_owner_for_test(operation) else {
        return Rows::new();
    };
    let mut rows = Rows::new();
    for phase in ["attach", "activate", "readiness"] {
        let named = format!("phase: {phase:?}");
        let begun: Vec<&String> = owner
            .phases
            .iter()
            .filter(|p| p.starts_with("MediaPhaseBegun") && p.contains(&named))
            .collect();
        if begun.is_empty() {
            continue;
        }
        let recorded = owner
            .phases
            .iter()
            .find(|p| p.starts_with("MediaPhaseRecorded") && p.contains(&named));
        let state = match recorded {
            Some(r) if r.contains("ok: true") => "confirmed",
            Some(_) => "failed",
            None => "submitting",
        };
        rows.insert(
            phase.to_owned(),
            (
                begun[0].clone(),
                recorded.cloned().unwrap_or_default(),
                begun.len() as u64,
                state.to_owned(),
            ),
        );
    }
    rows
}
fn same_attempts(before: &Rows, after: &Rows) {
    for (phase, (attempt, effect, count, _)) in before {
        let current = after.get(phase).expect("original phase disappeared");
        assert_eq!(
            (&current.0, &current.1, current.2),
            (attempt, effect, *count)
        );
        assert_eq!(current.2, 1, "original phase was submitted more than once");
    }
    assert!(after.values().all(|row| row.2 == 1));
}

// Same actual ffmpeg/libvpx validation as the existing fixture, but retain
// the decoder child across a timeout so its original process always joins.
async fn decode_old_route(
    directory: &Path,
    artifact: &str,
    frame: &[u8],
    cutoff: tokio::time::Instant,
) -> std::result::Result<(), String> {
    let mut input = Vec::from(&b"DKIF\0\0\x20\0VP80"[..]);
    input.extend(640u16.to_le_bytes());
    input.extend(360u16.to_le_bytes());
    for number in [90000u32, 1, 1, 0] {
        input.extend(number.to_le_bytes());
    }
    input.extend((frame.len() as u32).to_le_bytes());
    input.extend(0u64.to_le_bytes());
    input.extend(frame);
    let path = directory.join(artifact);
    init::private_write(&path, &input).map_err(|e| format!("original decoder input: {e}"))?;
    let mut child = tokio::process::Command::new("ffmpeg")
        .args(["-nostdin", "-hide_banner", "-loglevel", "error", "-i"])
        .arg(path)
        .args([
            "-vf",
            "crop=16:16:0:0",
            "-pix_fmt",
            "yuv420p",
            "-frames:v",
            "1",
            "-f",
            "rawvideo",
            "pipe:1",
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .map_err(|e| format!("original decoder spawn: {e}"))?;
    let pid = child.id();
    let pipes = (child.stdout.take(), child.stderr.take());
    let (Some(mut stdout), Some(mut stderr)) = pipes else {
        let killed = child.start_kill();
        let joined = child.wait().await;
        return Err(format!(
            "original decoder pipes missing: kill={killed:?} join={joined:?}"
        ));
    };
    let mut output = Vec::new();
    let mut error = Vec::new();
    let result = tokio::time::timeout_at(cutoff, async {
        tokio::join!(
            stdout.read_to_end(&mut output),
            stderr.read_to_end(&mut error),
            child.wait()
        )
    })
    .await;
    match result {
        Err(_) => {
            let killed = child.start_kill();
            let joined = child.wait().await;
            return Err(format!("original decoder exceeded original cutoff: pid={pid:?} forced=true kill={killed:?} join={joined:?}"));
        }
        Ok((out, err, status)) => {
            out.map_err(|e| format!("original decoder stdout: {e}"))?;
            err.map_err(|e| format!("original decoder stderr: {e}"))?;
            let status = match status {
                Ok(status) => status,
                Err(error) => {
                    let killed = child.start_kill();
                    let joined = child.wait().await;
                    return Err(format!(
                        "original decoder wait failed: {error}; kill={killed:?} join={joined:?}"
                    ));
                }
            };
            if !status.success() || output.len() != 384 {
                return Err(format!(
                    "original decoder failed: status={status} bytes={} stderr_bytes={}",
                    output.len(),
                    error.len()
                ));
            }
            let mean = output[..256].iter().map(|v| u64::from(*v)).sum::<u64>() as f64 / 256.;
            if (mean - 60.).abs() > 3. {
                return Err("original forwarded frame decoded another source marker".into());
            }
            eprintln!("original old-route decoder joined: pid={pid:?} forced=false status={status} luma_mean={mean}");
        }
    }
    Ok(())
}

/// The failure assertion is deliberately an immediate real CID Read admission,
/// before SQL, packet warming or a receive timeout can obscure old Write custody.
async fn held_route(
    f: &Fixture,
    probe: &PreparationCustodyProbe,
    command: &TransitionCommand,
    root: &connect_client::canonical::payloads::OperationUpdated,
    original: &readiness::OriginalPreparation,
    sender: &sdk::Stream,
    receiver: &sdk::Stream,
    key: &[u8],
    sequence: &mut u16,
    previous: &sdk::VideoReceiveEpoch,
    revoke: bool,
) -> std::result::Result<(), String> {
    let mut withdrawal = None;
    let mut snapshot = None;
    let mut held = None;
    let mut old_stamp = None;
    let mut old_epoch = None;
    let mut observed_phase = None;
    let committed = Arc::new(AtomicBool::new(false));
    let work = AssertUnwindSafe(async {
        let entered_until = original.cutoff;
        tokio::time::timeout_at(entered_until,probe.entered()).await.expect("actual production phase not entered");
        let observed = probe.observation().unwrap();
        observed_phase = Some(observed.phase);
        assert_eq!(observed.operation_id,command.operation_id);
        assert_eq!(observed.record_id,original.record_id);
        assert!(observed.expires_at <= original.expires_at);
        let cutoff = observed.cutoff.min(original.cutoff);
        assert!(tokio::time::Instant::now() < cutoff);
        let scope = AuthorityScope::conversation(&command.conversation_id,AuthorityMode::Read).unwrap();
        let read = loop {
            match f.server.store.try_acquire_authority(std::slice::from_ref(&scope)) {
                Err(error) if error.code == "authority-busy"
                    && error.message == "Current authority reader registry is busy"
                    && tokio::time::Instant::now() < cutoff => tokio::task::yield_now().await,
                result => break result,
            }
        };
        assert!(read.is_ok(),"actual {:?} Invocation retains exclusive Conversation Write across Core boundary: {:?}", observed.phase,read.as_ref().err().map(|e|&e.code));
        drop(read);
        let before = rows(f,&original.operation_id);
        assert_eq!(before.len(),if observed.phase == PreparationCustodyPhase::Attach {1} else {2});
        assert_eq!(before["attach"].2,1);
        assert!(!before.contains_key("readiness"));
        let weak = Arc::downgrade(&f.server.store);
        let target = observed.target.clone();
        let source = observed.source.clone();
        let enroll_until = cutoff.min(tokio::time::Instant::now()+Duration::from_secs(1));
        snapshot = Some(loop {
            let weak = weak.clone(); let target_origin = target.clone(); let source_origin = source.clone();
            match f.server.store.try_register_native_media_snapshot_for(&target,Some(&source),move || {
                weak.upgrade().ok_or_else(connect_protocol::Error::forbidden)?
                    .try_native_media_read(&target_origin,Some(&source_origin))
            }) {
                Ok(snapshot) => break snapshot,
                Err(error) if error.code == "authority-busy" && tokio::time::Instant::now() < enroll_until => tokio::task::yield_now().await,
                Err(error) => panic!("actual original route enrollment refused: {}",error.code),
            }
        });
        held = Some(loop {
            match snapshot.as_ref().unwrap().admit() {
                Ok(read) => break read,
                Err(error) if error.code == "authority-busy" && tokio::time::Instant::now() < enroll_until => tokio::time::sleep(Duration::from_millis(1)).await,
                Err(error) => panic!("actual original route publication refused while phase Read held: {}",error.code),
            }
        });
        old_stamp = held.as_ref().unwrap().snapshot_stamp();
        old_epoch = held.as_ref().unwrap().packet_epoch();
        assert!(held.as_ref().unwrap().current() && held.as_ref().unwrap().permits_subscriptions() && old_epoch.as_ref().unwrap().current());
        // Original captured key bytes, fresh outer RTP/sequence and actual old
        // route/receiver epoch; never another encoder capture or readiness.
        let bytes = tokio::time::timeout_at(cutoff,async {
            publish_timestamp(sender,key,1500,sequence).await;
            let (bytes,epoch) = receive_timestamp(receiver,1500).await;
            assert_eq!(bytes,key); assert_eq!(&epoch,previous);
            bytes
        }).await.expect("original old-route frame did not forward under held phase");
        // Own decoder cancellation/join, rather than cancelling a future that
        // owns a child at the outer packet timeout boundary.
        decode_old_route(f.temp.path(), "custody-held-phase-key.ivf", &bytes, cutoff).await.unwrap();
        let now = readiness::original_cutoff(f,root);
        readiness::assert_same_original_preparation(original,&now);
        if revoke {
            let store = f.server.store.clone();
            let admin = f.admin.clone();
            let credential = f.client.credential.clone();
            let writer_committed = committed.clone();
            withdrawal = Some(tokio::task::spawn_blocking(move || {
                let admin = store.authenticate(&admin)?;
                let credential = store.authenticate(&credential)?.credential_id;
                let result = store.revoke(&admin,&credential);
                writer_committed.store(result.is_ok(),Ordering::Release);
                result
            }));
            tokio::time::timeout_at(cutoff,async {
                while old_epoch.as_ref().unwrap().current() { tokio::task::yield_now().await; }
            }).await.expect("actual matching withdrawal did not invalidate original epoch");
            assert!(!held.as_ref().unwrap().current(),"a retained IO fence cannot keep its revoked grant live");
            assert!(snapshot.as_ref().unwrap().admit_original(old_stamp.unwrap()).is_err());
            assert!(snapshot.as_ref().unwrap().admit().is_err());
            assert!(!committed.load(Ordering::Acquire),"withdrawal committed while actual IO fences still held");
            drop(held.take());
            // The real production phase Invocation remains held until release;
            // the old epoch is already refused, never a borrowed future grant.
            assert!(!committed.load(Ordering::Acquire));
            same_attempts(&before,&rows(f,&original.operation_id));
        } else {
            assert!(snapshot.as_ref().unwrap().admit().unwrap().current());
            same_attempts(&before,&rows(f,&original.operation_id));
        }
    }).catch_unwind().await;
    drop(held.take());
    probe.release();
    let left = tokio::time::timeout_at(original.cutoff, probe.left())
        .await
        .is_ok();
    let withdrawn = match withdrawal {
        Some(join) => Some(
            join.await
                .map_err(|e| format!("original withdrawal join: {e}"))?
                .map_err(|e| format!("original withdrawal: {}", e.code)),
        ),
        None => None,
    };
    if let Some(result) = withdrawn {
        result?;
    }
    if let (Some(snapshot), Some(stamp), Some(epoch)) = (&snapshot, old_stamp, &old_epoch) {
        if revoke && committed.load(Ordering::Acquire) {
            assert!(!epoch.current());
            assert!(snapshot.admit_original(stamp).is_err());
        }
    }
    if !left {
        return Err("actual original phase did not leave its bounded barrier".into());
    }
    if work.is_ok() && !revoke && observed_phase == Some(PreparationCustodyPhase::Activate) {
        // No Ready has been sent yet. Observe only the original physical
        // activation's durable capture, before any final ownership cut.
        tokio::time::timeout_at(original.cutoff, async {
            loop {
                let captured = rows(f, &original.operation_id);
                if let Some(row) = captured.get("activate") {
                    if row.3 == "confirmed" {
                        return Ok(());
                    }
                    if row.3 == "unknown" || row.3 == "failed" {
                        return Err("original private activation became uncertain".to_owned());
                    }
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .map_err(|_| "original private activation capture did not settle".to_owned())??;
        let snapshot = snapshot.as_ref().ok_or("original route snapshot missing")?;
        let stamp = old_stamp.ok_or("original route stamp missing")?;
        let admitted = snapshot.admit_original(stamp).map_err(|_| {
            "private activation revoked the original queued public media epoch".to_owned()
        })?;
        if !admitted.current() || !old_epoch.as_ref().is_some_and(|e| e.current()) {
            return Err("original public media epoch became stale after private activation".into());
        }
        let (bytes, epoch) = tokio::time::timeout_at(original.cutoff, async {
            publish_timestamp(sender, key, 1501, sequence).await;
            receive_timestamp(receiver, 1501).await
        })
        .await
        .map_err(|_| "original video stopped after private activation capture".to_owned())?;
        if bytes != key || &epoch != previous {
            return Err("private activation changed original decoded media identity".into());
        }
        decode_old_route(
            f.temp.path(),
            "custody-after-activate-key.ivf",
            &bytes,
            original.cutoff,
        )
        .await?;
        drop(admitted);
    }
    match work {
        Ok(()) => Ok(()),
        Err(panic) => {
            let message = panic
                .downcast_ref::<String>()
                .cloned()
                .or_else(|| panic.downcast_ref::<&str>().map(|s| s.to_string()))
                .unwrap_or_else(|| "original phase assertion".into());
            Err(message)
        }
    }
}

pub(super) async fn exercise(
    f: &Fixture,
    mode: u8,
    probe: &PreparationCustodyProbe,
    controller: &mut CanonicalHttpClient,
    command: &TransitionCommand,
    root: &connect_client::canonical::payloads::OperationUpdated,
    client: &mut CanonicalClient,
    io: &mut NativeVideoDatagrams,
    encoder: &mut Encoder,
    old_sender: &sdk::Stream,
    retained_receiver: &sdk::Stream,
    retained_sender: &sdk::Stream,
    old_receiver: &sdk::Stream,
    old_sequence: &mut u16,
    retained_sequence: &mut u16,
    target_sequence: &mut u16,
    key: &[u8],
    previous: &sdk::VideoReceiveEpoch,
    old_receiver_epoch: &sdk::VideoReceiveEpoch,
    publisher: &sdk::Client,
    subscriber: &sdk::Client,
    retained_connection: &sdk::Connection,
    voice: u16,
    incoming: u16,
    camera: u16,
    original: &readiness::OriginalPreparation,
) -> std::result::Result<(), String> {
    let revoke = matches!(mode, 28 | 29 | 33);
    let attach = matches!(mode, 26 | 28 | 32 | 33);
    let work = AssertUnwindSafe(async {
        if attach {
            held_route(
                f,
                probe,
                command,
                root,
                original,
                old_sender,
                retained_receiver,
                key,
                old_sequence,
                previous,
                revoke,
            )
            .await?;
            if revoke {
                return Ok(());
            }
        }
        phase(f, controller, command, 5).await;
        if revoke {
            // Natural decoder join before withdrawing authority; this helper
            // deliberately withholds the unchanged Ready until our boundary.
            let ready = readiness::private_bootstrap(
                f,
                controller,
                command,
                root,
                client,
                io,
                encoder,
                retained_sender,
                retained_sequence,
                incoming,
                original.cutoff,
                false,
                14,
                original,
                old_receiver,
                old_receiver_epoch,
            )
            .await
            .expect("actual private decode did not produce original Ready");
            // Reuse the existing bounded replay of this SAME frozen Ready.
            // Withdrawal has not begun yet; eventual Ready success is required
            // before entering the real Signal/old-route revocation assertions.
            readiness::submit(client, &ready, controller, command, root, original.cutoff).await;
            held_route(
                f,
                probe,
                command,
                root,
                original,
                old_sender,
                retained_receiver,
                key,
                old_sequence,
                previous,
                true,
            )
            .await?;
            return Ok(());
        }
        let activate = readiness::activate(
            f,
            controller,
            command,
            root,
            client,
            io,
            encoder,
            retained_sender,
            retained_sequence,
            voice,
            incoming,
            camera,
            retained_receiver,
            publisher,
            subscriber,
            retained_connection,
            previous,
            target_sequence,
            original.cutoff,
        );
        let (done, _) = if attach {
            activate.await
        } else {
            let (activated, audit) = tokio::join!(
                activate,
                held_route(
                    f,
                    probe,
                    command,
                    root,
                    original,
                    old_sender,
                    retained_receiver,
                    key,
                    old_sequence,
                    previous,
                    false
                )
            );
            audit?;
            activated
        };
        assert_eq!(done["state"], "completed");
        assert_eq!(done["record_id"], original.record_id);
        let after = rows(f, &original.operation_id);
        assert_eq!(after.len(), 3);
        assert!(after.values().all(|row| row.2 == 1 && row.3 == "confirmed"));
        Ok::<_, String>(())
    })
    .catch_unwind()
    .await;
    probe.release();
    match work {
        Ok(result) => result,
        Err(_) => {
            Err("actual original signed/Core continuation failed (see retained assertion)".into())
        }
    }
}

/// E-e: owner memory does not outlive the server, so the caller captures
/// the media phase rows and the durable begins while the server still runs
/// (after every SDK owner joined), then asserts them after the server joined.
pub(super) async fn capture_settled(f: &Fixture, operation: &str) -> (Rows, usize) {
    let begins = replace_inspection(f, operation)
        .await
        .map_or(0, |v| v.durable_effects.len());
    (rows(f, operation), begins)
}

/// Called only after target, both SDK owners and the actual server have joined.
pub(super) fn assert_settled(captured: &(Rows, usize), mode: u8) {
    let (rows, begins) = captured;
    assert!(!rows.is_empty());
    // A phase begun and never recorded when the owner ended is the old
    // "unknown": allowed, as before. A repeated begin or a failure is not.
    assert!(
        rows.values()
            .all(|row| row.2 == 1 && matches!(row.3.as_str(), "confirmed" | "submitting")),
        "joined original owner left repeated or unrecorded phase custody: {rows:?}"
    );
    if matches!(mode, 28 | 29 | 33) {
        assert_eq!(
            rows.len(),
            if mode == 28 { 1 } else { 2 },
            "withdrawn authority entered another phase"
        );
        assert!(!rows.contains_key("readiness"));
        // E-e: a started commit step is the durable cut begin.
        assert_eq!(*begins, 0, "revocation authorized a new original movement");
    } else {
        assert_eq!(rows.len(), 3);
        assert!(rows.values().all(|row| row.3 == "confirmed"));
    }
}

#[derive(Debug, PartialEq, Eq)]
struct AllocationStep {
    attempt_id: String,
    effect_id: String,
    attempt: u64,
    submission_generation: u64,
    state: String,
    observation: bool,
}

/// E-e: the replace's allocation step in owner memory. Was the started
/// `native_replacement_steps` allocate row joined to its `operation_effects`
/// row. attempt_id = the first `AllocationBegun` entry; attempt and
/// submission generation = begins taken (a resubmission begins again);
/// state = "confirmed" after `Allocated`, "unknown" after
/// `AllocationUncertain`, "failed" after `AllocationStopped` with no
/// `Allocated`, else "submitting"; observation = `Allocated` taken. No begin
/// yet reads as no row.
fn allocation_step(f: &Fixture, operation: &str) -> rusqlite::Result<AllocationStep> {
    let owner = f
        .server
        .service
        .replace_owner_for_test(operation)
        .ok_or(rusqlite::Error::QueryReturnedNoRows)?;
    let named = |name: &str| {
        owner
            .phases
            .iter()
            .filter(|p| p.split(|c: char| !c.is_alphanumeric()).next() == Some(name))
            .cloned()
            .collect::<Vec<_>>()
    };
    let begun = named("AllocationBegun");
    let first = begun.first().ok_or(rusqlite::Error::QueryReturnedNoRows)?;
    let allocated = !named("Allocated").is_empty();
    let state = if allocated {
        "confirmed"
    } else if !named("AllocationUncertain").is_empty() {
        "unknown"
    } else if !named("AllocationStopped").is_empty() {
        "failed"
    } else {
        "submitting"
    };
    Ok(AllocationStep {
        attempt_id: first.clone(),
        effect_id: String::new(),
        attempt: begun.len() as u64,
        submission_generation: begun.len() as u64,
        state: state.to_owned(),
        observation: allocated,
    })
}

pub(super) async fn allocation_capture(
    f: &Fixture,
    probe: &PreparationCustodyProbe,
    client: &mut CanonicalClient,
    command: &TransitionCommand,
    root: &connect_client::canonical::payloads::OperationUpdated,
    offer: Value,
    sender: &sdk::Stream,
    receiver: &sdk::Stream,
    original_key: &[u8],
    sequence: &mut u16,
    original_epoch: &sdk::VideoReceiveEpoch,
    original: &readiness::OriginalPreparation,
    withdraw_operator: Option<&str>,
) -> std::result::Result<(), String> {
    use readiness::surviving_epoch::SqlOwner;
    let allocation = AssertUnwindSafe(client.allocate_native_replacement_target(
        command,
        root,
        serde_json::from_value(offer).unwrap(),
    ))
    .catch_unwind();
    let observe = async {
        let mut sql = None;
        let mut before = None;
        let observed = AssertUnwindSafe(async {
            tokio::time::timeout_at(original.cutoff, probe.entered())
                .await
                .map_err(|_| "original allocation capture did not reach its barrier".to_owned())?;
            if withdraw_operator.is_none() {
                sql = Some(SqlOwner::acquire(f.server.store.clone()));
            }
            let step = allocation_step(f, &original.operation_id)
                .map_err(|e| format!("original allocation metadata while SQL held: {e}"))?;
            assert_eq!(
                (
                    &*step.state,
                    step.attempt,
                    step.submission_generation,
                    step.observation
                ),
                ("submitting", 1, 1, false)
            );
            before = Some(step);
            if let Some(operator) = withdraw_operator {
                // Withdraw the source operation's independent operator
                // credential while the exact target's signed request is
                // parked. Its physical signer remains live for the refusal.
                let store = f.server.store.clone();
                let admin = f.admin.clone();
                let operator = operator.to_owned();
                tokio::task::spawn_blocking(move || {
                    let admin = store.authenticate(&admin)?;
                    store.revoke(&admin, &operator)
                })
                .await
                .map_err(|e| format!("original operator withdrawal join: {e}"))?
                .map_err(|e| format!("original operator withdrawal: {}", e.code))?;
                probe.release();
                tokio::time::timeout_at(original.cutoff, probe.left())
                    .await
                    .map_err(|_| "original withdrawal barrier did not release".to_owned())?;
                return Ok(());
            }
            probe.release();
            tokio::time::timeout_at(original.cutoff, probe.left())
                .await
                .map_err(|_| "original allocation capture barrier did not release".to_owned())?;
            let media_until = original
                .cutoff
                .min(tokio::time::Instant::now() + Duration::from_millis(200));
            let (bytes, epoch) = tokio::time::timeout_at(media_until, async {
                publish_timestamp(sender, original_key, 1500, sequence).await;
                receive_timestamp(receiver, 1500).await
            })
            .await
            .map_err(|_| {
                "allocation capture starved actual original video while primary SQL was held"
                    .to_owned()
            })?;
            assert_eq!(&epoch, original_epoch);
            assert_eq!(&bytes, original_key);
            decode_old_route(
                f.temp.path(),
                "custody-allocation-capture-key.ivf",
                &bytes,
                media_until,
            )
            .await?;
            let held = allocation_step(f, &original.operation_id)
                .map_err(|e| format!("allocation step after actual old-route decoding: {e}"))?;
            assert_eq!(
                before.as_ref(),
                Some(&held),
                "allocation capture changed while primary SQL was held"
            );
            Ok::<(), String>(())
        })
        .catch_unwind()
        .await;
        let sql_joined = sql.as_mut().is_none_or(SqlOwner::finish);
        drop(sql);
        probe.release();
        let result = observed.unwrap_or_else(|_| {
            Err("actual old media/capture assertion failed (see retained panic)".into())
        });
        (result, before, sql_joined)
    };
    // If the old route fails, keep the actual signed command in flight and
    // release its primary SQL blocker before waiting for the original reply.
    let (allocation, (observed, before, sql_joined)) = tokio::join!(allocation, observe);
    if !sql_joined {
        return Err("original primary SQL owner failed to join".into());
    }
    let allocation = allocation.map_err(|_| "original signed allocation panicked".to_owned())?;
    match (withdraw_operator, allocation) {
        (Some(_), Err(connect_client::ClientError::Application(error)))
            if error.code == "forbidden" => {}
        (Some(_), _) => {
            return Err(
                "original allocation did not return its scoped forbidden after withdrawal".into(),
            );
        }
        (None, Ok(reply))
            if reply.record_id.as_ref() == root.record_id.as_ref()
                && reply.operation_id == root.operation_id => {}
        (None, Ok(_)) => return Err("original allocation replied for another record".into()),
        (None, Err(error)) => {
            return Err(format!(
                "original signed allocation did not settle: {error}"
            ));
        }
    }
    let before = before.ok_or_else(|| "original started allocation was not observed".to_owned())?;
    let after = allocation_step(f, &original.operation_id)
        .map_err(|e| format!("confirmed allocation metadata: {e}"))?;
    if (&after.attempt_id, &after.effect_id) != (&before.attempt_id, &before.effect_id)
        || (
            &*after.state,
            after.attempt,
            after.submission_generation,
            after.observation,
        ) != ("confirmed", 1, 1, true)
    {
        return Err(format!(
            "original allocation was not captured exactly once: {before:?} to {after:?}"
        ));
    }
    observed
}

/// One actual signed allocation: pause AFTER confirmed immutable capture and
/// retain real old-route IO while only its fresh final reply is authorized.
pub(super) async fn allocation_reply(
    f: &Fixture,
    probe: &PreparationCustodyProbe,
    client: &mut CanonicalClient,
    command: &TransitionCommand,
    root: &connect_client::canonical::payloads::OperationUpdated,
    offer: Value,
    sender: &sdk::Stream,
    receiver: &sdk::Stream,
    original_key: &[u8],
    sequence: &mut u16,
    original_epoch: &sdk::VideoReceiveEpoch,
    original: &readiness::OriginalPreparation,
    revoke_source: bool,
) -> std::result::Result<(), String> {
    let finished = Arc::new(AtomicBool::new(false));
    let done = finished.clone();
    let allocation = async {
        let result = AssertUnwindSafe(client.allocate_native_replacement_target(
            command,
            root,
            serde_json::from_value(offer).unwrap(),
        ))
        .catch_unwind()
        .await;
        done.store(true, Ordering::Release);
        result
    };
    let observe = async {
        let mut held = None;
        let mut before = None;
        let observed = AssertUnwindSafe(async {
            tokio::time::timeout_at(original.cutoff, probe.entered()).await
                .map_err(|_| "original confirmed allocation never reached final reply boundary".to_owned())?;
            let captured = allocation_step(f, &original.operation_id).map_err(|e| e.to_string())?;
            if (&*captured.state, captured.attempt, captured.submission_generation, captured.observation)
                != ("confirmed", 1, 1, true) {
                return Err("reply boundary did not follow exactly one confirmed allocation".to_owned());
            }
            before = Some(captured);
            let (target, source) = probe.original_route().map_err(|e| e.code)?;
            let weak = Arc::downgrade(&f.server.store);
            let snapshot = loop {
                let weak = weak.clone(); let target_origin = target.clone(); let source_origin = source.clone();
                match f.server.store.try_register_native_media_snapshot_for(&target, Some(&source), move || {
                    weak.upgrade().ok_or_else(connect_protocol::Error::forbidden)?
                        .try_native_media_read(&target_origin, Some(&source_origin))
                }) {
                    Ok(value) => break value,
                    Err(error) if error.code == "authority-busy" && tokio::time::Instant::now() < original.cutoff => tokio::task::yield_now().await,
                    Err(error) => return Err(format!("original reply route enrollment: {}", error.code)),
                }
            };
            held = Some(loop {
                match snapshot.admit() {
                    Ok(value) => break value,
                    Err(error) if error.code == "authority-busy" && tokio::time::Instant::now() < original.cutoff => tokio::task::yield_now().await,
                    Err(error) => return Err(format!("original reply route publication: {}", error.code)),
                }
            });
            let stamp = held.as_ref().unwrap().snapshot_stamp().ok_or("actual original stamp missing")?;
            let epoch = held.as_ref().unwrap().packet_epoch().ok_or("actual original epoch missing")?;
            let (bytes, wire_epoch) = tokio::time::timeout_at(original.cutoff, async {
                publish_timestamp(sender, original_key, 1500, sequence).await;
                receive_timestamp(receiver, 1500).await
            }).await.map_err(|_| "old video failed before final reply release".to_owned())?;
            if bytes != original_key || &wire_epoch != original_epoch { return Err("final reply fixture changed original media identity".into()); }
            decode_old_route(f.temp.path(), "allocation-reply-held-key.ivf", &bytes, original.cutoff).await?;
            if revoke_source {
                // Use the actual original source credential. The replacement's
                // signed physical credential stays live for its scoped refusal.
                let store = f.server.store.clone(); let admin = f.admin.clone(); let key = f.client.credential.clone();
                let committed = Arc::new(AtomicBool::new(false)); let wrote = committed.clone();
                let withdraw = tokio::task::spawn_blocking(move || {
                    let admin = store.authenticate(&admin)?;
                    let credential = store.authenticate(&key)?.credential_id;
                    let result = store.revoke(&admin, &credential);
                    wrote.store(result.is_ok(), Ordering::Release);
                    result
                });
                // Always drain IO and join the actual writer before reporting
                // any assertion; a retained Read never preserves a revoked grant.
                let invalidated = tokio::time::timeout_at(original.cutoff, async {
                    while epoch.current() { tokio::task::yield_now().await; }
                }).await.is_ok();
                let early_commit = committed.load(Ordering::Acquire);
                let refused = snapshot.admit_original(stamp).is_err();
                drop(held.take());
                let withdrawn = withdraw.await.map_err(|e| format!("source withdrawal join: {e}"))?
                    .map_err(|e| format!("source withdrawal: {}", e.code));
                withdrawn?;
                if !invalidated || early_commit || !refused || epoch.current() {
                    return Err("real source withdrawal failed exact epoch invalidation/IO drain".into());
                }
                probe.release();
                return Ok(());
            }
            probe.release();
            // The OLD reply Writer invalidates this epoch before blocking on
            // actual held IO. Drop IO when that happens, join the actor, then
            // report the precise stamp regression rather than a reply timeout.
            let completed = tokio::time::timeout_at(original.cutoff, async {
                while !finished.load(Ordering::Acquire) && epoch.current() { tokio::task::yield_now().await; }
            }).await.is_ok();
            let survived = epoch.current();
            drop(held.take());
            if !completed { return Err("original final reply exceeded its unchanged cutoff".into()); }
            if !survived { return Err("final allocation reply revoked the actual original queued video epoch without changing public media".into()); }
            let io = snapshot.admit_original(stamp).map_err(|e| format!("same original stamp after final reply: {}", e.code))?;
            if !io.current() || !epoch.current() { return Err("final reply replaced original media epoch".into()); }
            let (bytes, wire_epoch) = tokio::time::timeout_at(original.cutoff, async {
                publish_timestamp(sender, original_key, 1501, sequence).await;
                receive_timestamp(receiver, 1501).await
            }).await.map_err(|_| "old video stopped after final reply".to_owned())?;
            if bytes != original_key || &wire_epoch != original_epoch { return Err("final reply changed old video ownership".into()); }
            decode_old_route(f.temp.path(), "allocation-reply-complete-key.ivf", &bytes, original.cutoff).await?;
            readiness::assert_same_original_preparation(original, &readiness::original_cutoff(f, root));
            Ok::<(), String>(())
        }).catch_unwind().await;
        drop(held.take());
        probe.release();
        let left = tokio::time::timeout_at(original.cutoff, probe.left())
            .await
            .is_ok();
        let result = observed.unwrap_or_else(|_| {
            Err("actual final reply assertion panicked (see retained assertion)".into())
        });
        (result, before, left)
    };
    let (allocation, (observed, before, left)) = tokio::join!(allocation, observe);
    if !left {
        return Err("original final reply probe did not leave".into());
    }
    let allocation = allocation.map_err(|_| "original allocation actor panicked".to_owned())?;
    match (revoke_source, allocation) {
        (true, Err(connect_client::ClientError::Application(error)))
            if error.code == "forbidden" => {}
        (true, _) => {
            return Err("withdrawn original source did not produce exact scoped forbidden".into())
        }
        (false, Ok(reply))
            if reply.record_id.as_ref() == root.record_id.as_ref()
                && reply.operation_id == root.operation_id => {}
        (false, Ok(_)) => {
            return Err("final allocation reply changed original operation identity".into())
        }
        (false, Err(error)) => return Err(format!("original allocation final reply: {error}")),
    }
    let before = before.ok_or("original confirmed capture was not observed")?;
    let after = allocation_step(f, &original.operation_id).map_err(|e| e.to_string())?;
    if before != after {
        return Err("final reply repeated or changed original confirmed allocation effect".into());
    }
    observed
}
