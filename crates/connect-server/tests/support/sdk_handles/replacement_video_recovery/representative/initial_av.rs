//! Initial ordinary AV selection under the exact prepared-subscription SQL boundaries.
//! Six signed ordinary connections/four identities/two Sessions; no handoff or matrix qualification.
use super::*;
use super::super::super::journal_attempts;
use connect_store::{AuthorityMode, AuthorityScope, AuthorityWait};
use futures_util::FutureExt;
use std::panic::AssertUnwindSafe;
use tokio::sync::oneshot;
#[cfg(all(unix, feature = "test-support"))]
#[path = "initial_av/diagnostic_pressure.rs"]
mod diagnostic_pressure;
#[path = "initial_av/established.rs"]
mod established;
#[path = "initial_av/revocation.rs"]
mod revocation;
const OPERATION: &str = "representative-initial-av-select-3-with-contention";
const TARGET: usize = 3;
const OLD: [usize; 2] = [0, 2];
type TestResult<T> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

fn av_selection(index: usize) -> NonEmpty<StreamSelector> {
    let source = SOURCE_FOR_RECEIVER[index];
    NonEmpty {
        first: StreamSelector::Stream(format!("representative-audio-{source}").parse().unwrap()),
        rest: vec![StreamSelector::Stream(
            format!("representative-video-{source}").parse().unwrap(),
        )],
    }
}
async fn decoded(
    progress: &[SharedProgress],
    indices: &[usize],
    before: Option<&[Progress]>,
    until: Instant,
) {
    timeout_at(until, async {
        loop {
            let good = indices.iter().all(|&i| {
                let p = progress[i].lock().unwrap();
                fresh(&p)
                    && before.is_none_or(|b| {
                        p.frames > b[i].frames && p.audio_samples > b[i].audio_samples
                    })
            });
            if good {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("same original current Opus PCM and genuine fragmented VP8 decode must advance");
}
/// The six offers as the durable journal holds them: each accepted once,
/// issued once and answered once by that issue's success.
fn offers(f: &Fixture) -> TestResult<Vec<journal_attempts::Attempt>> {
    f.server.store.with_committed_sql_reader_for_test(|sql| {
        let rows = journal_attempts::attempts(sql, "representative-offer-%")?;
        assert_eq!(rows.len(), 6);
        for r in &rows {
            assert_eq!(r.command, "ConnectionOffer");
            assert!(r.succeeded_once(), "{r:?}");
        }
        Ok(rows)
    })?
}
/// A real hold owned by a blocking worker. Dropping it releases the worker.
struct Hold {
    entered: Instant,
    release: Option<oneshot::Sender<()>>,
    worker: Option<tokio::task::JoinHandle<connect_protocol::Result<()>>>,
}
impl Hold {
    /// The matching conversation's Writer.
    async fn writer(f: &Fixture, cid: &str, until: Instant) -> TestResult<Self> {
        let store = f.server.store.clone();
        let cid = cid.to_owned();
        let (entered_tx, entered_rx) = oneshot::channel();
        let (release, release_rx) = oneshot::channel();
        let worker = tokio::task::spawn_blocking(move || {
            let guard = store.acquire_authority(
                &[AuthorityScope::conversation(&cid, AuthorityMode::Write)?],
                &AuthorityWait::new(until.saturating_duration_since(Instant::now())),
            )?;
            let _ = entered_tx.send(Instant::now());
            let _ = release_rx.blocking_recv();
            drop(guard);
            connect_protocol::Result::Ok(())
        });
        let entered = timeout_at(until, entered_rx).await??;
        Ok(Self { entered, release: Some(release), worker: Some(worker) })
    }
    /// The Store's SQL: its primary connection in a durable installation,
    /// an exclusive transaction in an ephemeral one. An ephemeral
    /// installation also holds an unrelated conversation's Writer.
    async fn sql(f: &Fixture, unrelated: Option<&str>, until: Instant) -> TestResult<Self> {
        let store = f.server.store.clone();
        let ephemeral = store.is_ephemeral();
        let unrelated = unrelated.map(str::to_owned);
        let (entered_tx, entered_rx) = oneshot::channel();
        let (release, release_rx) = oneshot::channel();
        let worker = tokio::task::spawn_blocking(move || {
            let _writer = unrelated
                .as_deref()
                .map(|cid| {
                    store.try_acquire_authority(&[AuthorityScope::conversation(
                        cid,
                        AuthorityMode::Write,
                    )?])
                })
                .transpose()?;
            let hold = || {
                let _ = entered_tx.send(Instant::now());
                let _ = release_rx.blocking_recv();
            };
            if ephemeral {
                store.with_exclusive_sql_held_for_test(hold)
            } else {
                store.with_primary_sql_held_for_test(hold)
            }
        });
        let entered = timeout_at(until, entered_rx).await??;
        Ok(Self { entered, release: Some(release), worker: Some(worker) })
    }
    async fn release(mut self) -> TestResult<()> {
        self.release
            .take()
            .unwrap()
            .send(())
            .map_err(|_| "a held owner ended early")?;
        self.worker.take().unwrap().await??;
        Ok(())
    }
}

/// The selection named OPERATION as the durable journal holds it now.
fn selection(f: &Fixture) -> TestResult<Vec<journal_attempts::Attempt>> {
    Ok(f.server
        .store
        .with_committed_sql_reader_for_test(|sql| journal_attempts::attempts(sql, OPERATION))??)
}

/// Video captured after `since` decodes on the established routes.
async fn decodes_video_captured_after(
    progress: &[SharedProgress],
    masters: &[programme::Source],
    since: Instant,
    until: Instant,
) -> TestResult<Vec<(usize, u32)>> {
    let before = clone_progress(progress);
    // Metadata-only subscriptions to the already running codec masters.
    let mut samples = OLD
        .iter()
        .map(|&i| (i, masters[SOURCE_FOR_RECEIVER[i]].subscribe()))
        .collect::<Vec<_>>();
    let mut watermarks = Vec::new();
    for (index, reader) in &mut samples {
        loop {
            let sample = timeout_at(until, reader.recv()).await??;
            if sample.video && sample.captured >= since {
                watermarks.push((*index, sample.index.checked_mul(3000).unwrap()));
                break;
            }
        }
    }
    drop(samples);
    timeout_at(until, async {
        loop {
            let advanced = watermarks.iter().all(|&(i, timestamp)| {
                let p = progress[i].lock().unwrap();
                fresh(&p)
                    && p.frames > before[i].frames
                    && p.audio_samples > before[i].audio_samples
                    && p.timestamp.is_some_and(|observed| observed >= timestamp)
            });
            if advanced {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .map_err(|_| "video captured after the hold began must decode while the hold remains")?;
    Ok(watermarks)
}

fn is_authority_refusal(error: &sdk::Error) -> bool {
    error.problem.as_ref().is_some_and(|p| {
        p.code == 503 && p.category == "authorization" && p.reason == "authority_unavailable"
    })
}

/// One selection meets a held matching Writer and held SQL.
///
/// Waiting side (`refuse` false): the selection is sent while the Writer is
/// held and stays unanswered with nothing accepted; the Writer is released
/// inside the selection's bounded wait and the selection completes once.
///
/// Refused side (`refuse` true): the Writer is held past the bounded wait;
/// the selection is refused with nothing accepted; after the release the
/// same operation name is sent again and completes once.
///
/// In both, the selection that completes is in flight while SQL is held. A
/// durable installation saves its facts through the journal's own writer
/// and completes under the hold. An ephemeral installation keeps its
/// journal in the memory database the exclusive transaction holds, so the
/// selection completes after the release.
#[allow(clippy::too_many_arguments)]
async fn faults<S, D, T>(
    f: &Fixture,
    cid: &str,
    unrelated: Option<&str>,
    progress: &[SharedProgress],
    masters: &[programme::Source],
    require_established_continuity: bool,
    refuse: bool,
    until: Instant,
    select: S,
) -> TestResult<T>
where
    S: Fn() -> D,
    D: std::future::Future<Output = Result<T, sdk::Error>>,
{
    let ephemeral = f.server.store.is_ephemeral();
    let before_offers = offers(f)?;
    assert!(selection(f)?.is_empty());
    let writer = Hold::writer(f, cid, until).await?;
    let mut pending = Box::pin(select());
    let under_writer = clone_progress(progress);
    if refuse {
        let sent = Instant::now();
        let refused = match timeout_at(until, &mut pending).await? {
            Ok(_) => return Err("the selection completed while the matching Writer was held".into()),
            Err(error) => error,
        };
        assert!(is_authority_refusal(&refused), "{refused:?}");
        assert!(
            writer.entered.elapsed() >= sent.elapsed() && sent.elapsed() >= Duration::from_secs(1),
            "the refusal must follow the bounded wait under the held Writer"
        );
        assert!(selection(f)?.is_empty(), "a refused selection left a fact");
        assert_eq!(offers(f)?, before_offers);
        for &i in &OLD {
            masters[SOURCE_FOR_RECEIVER[i]].force_key.store(true, Ordering::Release);
        }
        decoded(progress, &OLD, Some(&under_writer), until).await;
    } else {
        let observe = async {
            if require_established_continuity {
                established::verify_held_matching_writer(progress, masters, writer.entered, until)
                    .await;
            } else {
                for &i in &OLD {
                    masters[SOURCE_FOR_RECEIVER[i]].force_key.store(true, Ordering::Release);
                }
                decoded(progress, &OLD, Some(&under_writer), until).await;
            }
        };
        tokio::select! { biased;
            early = &mut pending => return Err(match early {
                Ok(_) => "the selection completed while the matching Writer was held".into(),
                Err(error) => format!("the selection's bounded wait ran out before the Writer was released: {error:?}"),
            }.into()),
            _ = observe => {}
        }
        assert!(selection(f)?.is_empty(), "the waiting selection was accepted under the held Writer");
    }
    let sql = Hold::sql(f, unrelated, until).await?;
    if let Some(cid) = unrelated {
        let read = AuthorityScope::conversation(cid, AuthorityMode::Read)?;
        assert!(
            f.server.store.try_acquire_authority(&[read]).is_err(),
            "unrelated signalling Writer was no longer held"
        );
    }
    if !refuse {
        // Still unanswered and still nothing accepted at the release.
        if let std::task::Poll::Ready(early) = futures_util::poll!(&mut pending) {
            return Err(match early {
                Ok(_) => "the selection completed while the matching Writer was held".to_owned(),
                Err(error) => format!("the selection's bounded wait ran out before the Writer was released: {error:?}"),
            }.into());
        }
    }
    writer.release().await?;
    if refuse {
        // The same operation name again, now that the Writer is free.
        pending = Box::pin(select());
    }
    let mut done = None;
    // The journal worker opens each group with `BEGIN IMMEDIATE`
    // (connect-durable worker_commit.rs, `begin`). The durable journal is its
    // own file, so that statement does not meet the Store's held connection.
    // The ephemeral journal shares the Store's memory database, so the same
    // statement waits for the exclusive hold to end.
    if !ephemeral {
        done = Some(timeout_at(until, &mut pending).await??);
        // Saved while the Store's primary SQL is still held.
        let saved = selection(f)?;
        assert_eq!(saved.len(), 1, "{saved:?}");
        assert!(saved[0].succeeded_once(), "{saved:?}");
        assert_eq!(offers(f)?, before_offers);
    }
    let watermarks = tokio::select! { biased;
        early = &mut pending, if done.is_none() => return Err(match early {
            Ok(_) => "an ephemeral selection completed while its SQL was held".to_owned(),
            Err(error) => format!("the selection failed while SQL was held: {error:?}"),
        }.into()),
        marks = decodes_video_captured_after(progress, masters, sql.entered, until) => marks?,
    };
    eprintln!(
        "initial AV held-SQL decoded video capture watermarks={watermarks:?} disjoint_conversation_writer={} refused_first={refuse}; audio proof is PCM advance only, not source-quantum attribution",
        unrelated.is_some()
    );
    sql.release().await?;
    let done = match done {
        Some(done) => done,
        None => timeout_at(until, &mut pending).await??,
    };
    let saved = selection(f)?;
    assert_eq!(saved.len(), 1, "{saved:?}");
    assert!(saved[0].succeeded_once(), "{saved:?}");
    assert_eq!(offers(f)?, before_offers);
    assert!(Instant::now() < until);
    Ok(done)
}
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn signed_initial_six_source_av_subscription_releases_both_busy_boundaries_without_replaying_original(
) {
    initial_six_source_av(Scenario::Durable).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn ephemeral_signed_initial_six_source_av_keeps_decoding_with_exclusive_sql() {
    initial_six_source_av(Scenario::EphemeralIsolation).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn ephemeral_signed_initial_six_source_av_revokes_only_the_affected_route() {
    initial_six_source_av(Scenario::EphemeralRevocation).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn durable_established_av_keeps_decoding_while_matching_writer_and_sql_are_held() {
    initial_six_source_av(Scenario::DurableEstablished).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn ephemeral_established_av_keeps_decoding_while_matching_writer_and_sql_are_held() {
    initial_six_source_av(Scenario::EphemeralEstablished).await;
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Scenario {
    Durable,
    EphemeralIsolation,
    EphemeralRevocation,
    DurableEstablished,
    EphemeralEstablished,
}

async fn initial_six_source_av(scenario: Scenario) {
    let ephemeral = !matches!(scenario, Scenario::Durable | Scenario::DurableEstablished);
    let established = matches!(
        scenario,
        Scenario::DurableEstablished | Scenario::EphemeralEstablished
    );
    let revoke = scenario == Scenario::EphemeralRevocation;
    assert_eq!(std::env::consts::ARCH, "aarch64");
    if std::env::var_os("RUST_LOG").is_some() {
        let _ = tracing_subscriber::fmt()
            .with_env_filter(tracing_subscriber::EnvFilter::try_from_default_env().unwrap())
            .with_test_writer()
            .try_init();
    }
    let entered = Instant::now();
    let f = if ephemeral {
        Fixture::with_ephemeral_native_end_scope("EdDSA", 16).await
    } else {
        Fixture::with_native_end_scope("EdDSA", 16).await
    };
    let mut clients: Vec<Client> = Vec::new();
    let mut sessions: Vec<sdk::Session> = Vec::new();
    let mut connections: Vec<sdk::Connection> = Vec::new();
    let mut works: Vec<Work> = Vec::new();
    let mut masters: Vec<programme::Source> = Vec::new();
    let mut prepared_encoders = Vec::with_capacity(6);
    let stop = CancellationToken::new();
    let initial_phase_stop = stop.child_token();
    let mut initial_phase_owners = Vec::new();
    let progress = (0..6)
        .map(|_| Arc::new(Mutex::new(Progress::default())))
        .collect::<Vec<_>>();
    let work=AssertUnwindSafe(async {
    let (binary, raw) = codec_inputs(f.temp.path()).await;
    let admin = f.server.store.authenticate(&f.admin).unwrap().credential_id;
    let mut identities = vec![f.client.identity_id.clone(), f.peer.identity_id.clone()];
    for n in 2..4 {
        let ProvisioningOutcome::Identity { identity_id, .. } = f
            .server
            .store
            .execute_provisioning(
                &admin,
                ProvisioningCommand::Identity {
                    operation_id: format!("representative-identity-{n}"),
                    alias: format!("representative-{n}"),
                    kind: IdentityKind::Human,
                    display_name: None,
                },
            )
            .unwrap()
        else {
            panic!("original identity provision")
        };
        identities.push(identity_id);
    }
    let mut participant_scope = Scope::collaboration(vec!["*".into()]);
    participant_scope.operations.extend([
        "stream.subscribe".into(),
        "stream.unsubscribe".into(),
        "connection.end".into(),
        "connection.update".into(),
    ]);
    let configs = identities
        .iter()
        .enumerate()
        .map(|(n, id)| {
            crate::canonical_native_connections::party_with_scope(
                &f,
                id,
                700 + n,
                vec!["audio".into(), "video".into(), "data".into()],
                participant_scope.clone(),
            )
        })
        .collect::<Vec<_>>();
    for config in &configs {
        clients.push(
            Client::connect_configured(configured(config.clone()))
                .await
                .unwrap(),
        );
    }
    let room = clients[0]
        .create_conversation(
            identities[1..].iter().map(|s| s.parse().unwrap()).collect(),
            ConversationPolicy::Persistent,
            mutation("representative-room"),
        )
        .await
        .unwrap()
        .wait(options())
        .await
        .unwrap()
        .value;
    let unrelated = if ephemeral {
        Some(clients[0].create_conversation(
            vec![identities[1].parse().unwrap()],
            ConversationPolicy::Persistent,
            mutation("ephemeral-disjoint-signalling-conversation"),
        ).await.unwrap().wait(options()).await.unwrap().value)
    } else {
        None
    };
    let view = room.refresh(options()).await.unwrap();
    assert_eq!(view.participants.len(), 4);
    let pids = identities
        .iter()
        .map(|identity| {
            view.participants
                .iter()
                .find(|p| p.identity_id.as_str() == identity)
                .unwrap()
                .id
                .clone()
        })
        .collect::<Vec<_>>();
    let caps = json!({"audio":["opus"],"video":["vp8"],"data":["reliable-ordered"]});
    for (sid, roles) in [vec![0usize, 1, 2, 3], vec![0, 1]].into_iter().enumerate() {
        let session = room
            .invite(
                format!("representative-session-{sid}").parse().unwrap(),
                roles[1..].iter().map(|&i| pids[i].clone()).collect(),
                sdk::SessionMedium::TextChat,
                "simultaneous real media integration".into(),
                caps.clone(),
                mutation(&format!("representative-invite-{sid}")),
            )
            .await
            .unwrap()
            .wait(options())
            .await
            .unwrap()
            .value;
        for &role in &roles[1..] {
            let peer = clients[role]
                .conversation_by_id(room.id().clone())
                .session_by_id(session.id().clone());
            let before = peer.refresh(options()).await.unwrap();
            peer.accept(
                caps.clone(),
                before.topology_revision,
                mutation(&format!("representative-accept-{sid}-{role}")),
            )
            .await
            .unwrap()
            .wait(options())
            .await
            .unwrap();
        }
        let before = session.refresh(options()).await.unwrap();
        assert_eq!(before.media, vec![Medium::Data]);
        session
            .update(
                sdk::SessionUpdate::MediumUpgrade(NonEmpty {
                    first: Medium::Audio,
                    rest: vec![Medium::Video],
                }),
                before.topology_revision,
                mutation(&format!("representative-upgrade-{sid}")),
            )
            .await
            .unwrap()
            .wait(options())
            .await
            .unwrap();
        let after = session.refresh(options()).await.unwrap();
        assert_eq!(
            after.media,
            vec![Medium::Audio, Medium::Data, Medium::Video]
        );
        sessions.push(session);
    }
    assert_eq!(sessions[0].conversation_id(), sessions[1].conversation_id());
    for index in 0..6 {
        let session = clients[OWNER[index]]
            .conversation_by_id(room.id().clone())
            .session_by_id(sessions[SESSION[index]].id().clone());
        let streams = NonEmpty {
            first: sdk::OfferedStream {
                id: format!("representative-audio-{index}").parse().unwrap(),
                kind: Medium::Audio,
                direction: Direction::Sendrecv,
                codecs: single("opus".into()),
            },
            rest: vec![
                sdk::OfferedStream {
                    id: format!("representative-data-{index}").parse().unwrap(),
                    kind: Medium::Data,
                    direction: Direction::Sendrecv,
                    codecs: single("binary".into()),
                },
                sdk::OfferedStream {
                    id: format!("representative-video-{index}").parse().unwrap(),
                    kind: Medium::Video,
                    direction: Direction::Sendonly,
                    codecs: single("vp8".into()),
                },
                sdk::OfferedStream {
                    id: format!("representative-incoming-{index}").parse().unwrap(),
                    kind: Medium::Video,
                    direction: Direction::Recvonly,
                    codecs: single("vp8".into()),
                },
            ],
        };
        connections.push(
            session
                .offer_connection(
                    format!("representative-connection-{index}")
                        .parse()
                        .unwrap(),
                    streams,
                    mutation(&format!("representative-offer-{index}")),
                )
                .await
                .unwrap()
                .wait(options())
                .await
                .unwrap()
                .value,
        );
        original_binding_diagnostics("after-offer", &connections[index], index);
    }

        let retirements=(0..6).map(|i|Arc::new(RetirementWitness{database:f.config.database.clone(),source:connections[i].id().as_str().into(),original:Mutex::new(None)})).collect::<Vec<_>>();
        encoder_ready::prepare(&binary,&raw,&mut prepared_encoders,Instant::now()+Duration::from_secs(8)).await.unwrap();
        let began=Instant::now()+Duration::from_millis(100);let source_until=began+Duration::from_secs(62);
        for i in 0..6 {
            let encoder=prepared_encoders.remove(0);
            let(master,owners)=programme::source(i,encoder,progress[i].clone(),stop.clone(),began,source_until);
            works.extend(owners);
            let (pool, cancel) = if revoke && i == revocation::AFFECTED {
                (&mut initial_phase_owners, &initial_phase_stop)
            } else {
                (&mut works, &stop)
            };
            pool.extend(spawn_publisher(&connections[i], i, &master, progress[i].clone(), cancel.clone(), retirements[i].clone(), began, source_until));
            masters.push(master);
        }
        // Pin the ONE original fault/read/command cap before baseline setup.
        // The deliberate CID Writer may withdraw authority for its bounded2s
        // admission wait; these SAME owners must survive and decode freshly
        // after release, with no new receiver or renewed read deadline.
        let until=Instant::now()+Duration::from_secs(8);
        for i in 0..TARGET {
            let revision=connections[i].refresh(programme::request(until)).await.unwrap().stream_revision.unwrap();
            connections[i].subscribe(av_selection(i),revision,programme::mutation_at(&format!("initial-av-baseline-select-{i}"),until)).await.unwrap().wait(programme::request(until)).await.unwrap();
            let (pool, cancel) = if revoke {
                (&mut initial_phase_owners, &initial_phase_stop)
            } else {
                (&mut works, &stop)
            };
            pool.push(spawn_original_receiver_with_read_cutoff(&connections[i], i, SOURCE_FOR_RECEIVER[i], &binary, progress[i].clone(), cancel.clone(), retirements[i].clone(), began, source_until, Some(until)));
            masters[SOURCE_FOR_RECEIVER[i]].force_key.store(true,Ordering::Release);
        }
        decoded(&progress,&OLD,None,until).await;
        let before=clone_progress(&progress);let original_offers=offers(&f).unwrap();
        let revision=connections[TARGET].refresh(programme::request(until)).await.unwrap().stream_revision.unwrap();
        let target=&connections[TARGET];
        let select=move || async move {
            let mut options=mutation(OPERATION);options.request=programme::request(until);
            let operation=target.subscribe(av_selection(TARGET),revision,options).await?;
            let reference=operation.reference_json();
            let done=operation.wait(programme::request(until)).await?;
            assert_eq!(done.snapshot.state,sdk::OperationState::Completed);
            assert_eq!(done.value.connection.id(),target.id());
            assert_eq!(done.value.connection_generation,1);assert!(done.value.resources_changed);
            assert_eq!(done.value.stream_revision.get(),revision.get()+1);
            assert_eq!(operation.reference_json(),reference);
            Ok::<_,sdk::Error>(done)
        };
        let done=faults(
            &f, room.id().as_str(), unrelated.as_ref().map(|other| other.id().as_str()),
            &progress, &masters, established, !established && !revoke, until, select,
        ).await.unwrap();
        let _=done;
        assert_eq!(offers(&f).unwrap(),original_offers);
        // This receiver follows the affected publisher. Its original decoder
        // still has to prove the prepared subscription before retirement.
        let (pool, cancel) = if revoke {
            (&mut initial_phase_owners, &initial_phase_stop)
        } else {
            (&mut works, &stop)
        };
        pool.push(spawn_original_receiver_with_read_cutoff(&connections[TARGET], TARGET, SOURCE_FOR_RECEIVER[TARGET], &binary, progress[TARGET].clone(), cancel.clone(), retirements[TARGET].clone(), began, source_until, Some(until)));
        masters[SOURCE_FOR_RECEIVER[TARGET]].force_key.store(true,Ordering::Release);
        decoded(&progress,&[0,2,TARGET],Some(&before),until).await;
        f.server.store.with_committed_sql_reader_for_test(|sql| {
        // The journal holds the one accepted selection, its one issue and the
        // one success that answers that issue. No device move was accepted.
        let rows=journal_attempts::attempts(sql,OPERATION).unwrap();
        assert_eq!(rows.len(),1,"{rows:?}");
        assert_eq!(rows[0].command,"StreamSubscribe");
        assert!(rows[0].succeeded_once(),"{rows:?}");
        assert_eq!(journal_attempts::accepted_commands(sql,"ConnectionReplace").unwrap(),0,"initial ordinary selection cannot be a replacement fixture");
        }).unwrap();
        assert!(Instant::now()<until,"all actual initial AV fault/SDK/decode/receipt proofs must finish before the ONE original eight-second cutoff");
        eprintln!("initial AV original subscription: actual_sources=6 sessions=2 identities=4 original_mutation_submissions=1 effect_attempts=1 refused_first={} decoded_old_routes=0,2 decoded_target=3; no full62/matrix claim",!established && !revoke);
        if revoke {
            // The initial phase's receive deadline stays unchanged. Join its
            // observers there and keep the original independent senders live.
            // The negative reads the SAME affected SDK queues afterward.
            assert_eq!(SOURCE_FOR_RECEIVER[TARGET], revocation::AFFECTED);
            initial_phase_stop.cancel();
            let mut joined = Vec::new();
            for owner in initial_phase_owners.drain(..) {
                joined.push(owner.await);
            }
            assert!(joined.iter().all(|result| matches!(result, Ok(Ok(())))), "initial phase owners did not join: {joined:?}");
            let cutoff = Instant::now() + Duration::from_secs(5);
            let retained = revocation::RETAINED;
            let revision = connections[retained].refresh(programme::request(cutoff)).await.unwrap().stream_revision.unwrap();
            connections[retained].subscribe(av_selection(retained), revision, programme::mutation_at("initial-ephemeral-revocation-retained", cutoff)).await.unwrap().wait(programme::request(cutoff)).await.unwrap();
            works.push(spawn_original_receiver_with_read_cutoff(&connections[retained], retained, SOURCE_FOR_RECEIVER[retained], &binary, progress[retained].clone(), stop.clone(), retirements[retained].clone(), began, source_until, Some(cutoff)));
            masters[SOURCE_FOR_RECEIVER[retained]].force_key.store(true, Ordering::Release);
            decoded(&progress, &[retained], None, cutoff).await;

            let affected = revocation::AFFECTED;
            revocation::verify(&f, &configs[OWNER[affected]].credential, &connections[affected], &progress, &masters[SOURCE_FOR_RECEIVER[affected]], cutoff).await;
        }
    }).catch_unwind().await;
    let cleanup = Instant::now();
    stop.cancel();
    works.append(&mut initial_phase_owners);
    let mut failures = Vec::new();
    for (index, closed) in encoder_ready::close_all(prepared_encoders)
        .await
        .into_iter()
        .enumerate()
    {
        if !matches!(closed, Ok(true)) {
            failures.push(format!(
                "untransferred original encoder cleanup index={index}: {closed:?}"
            ));
        }
    }
    for owner in works {
        match owner.await {
            Ok(Ok(())) => {}
            Ok(Err(e)) => failures.push(e),
            Err(e) => failures.push(e.to_string()),
        }
    }
    drop(masters);
    let mut cleanup_panics = Vec::new();
    for (i, session) in sessions.iter().enumerate() {
        let closed = AssertUnwindSafe(async {
            let view = session.refresh(options()).await?;
            if view.state != "ended" {
                session
                    .end(
                        0,
                        "initial AV fixture cleanup".into(),
                        view.topology_revision,
                        mutation(&format!("initial-av-session-end-{i}")),
                    )
                    .await?
                    .wait(options())
                    .await?;
            }
            Ok::<(), sdk::Error>(())
        })
        .catch_unwind()
        .await;
        match closed {
            Ok(Ok(())) => {}
            Ok(Err(e)) => failures.push(format!("original Session close: {e:?}")),
            Err(p) => {
                failures.push("original Session close panicked".into());
                cleanup_panics.push(p);
            }
        }
    }
    for client in clients {
        match AssertUnwindSafe(client.close(options()))
            .catch_unwind()
            .await
        {
            Ok(Ok(())) => {}
            Ok(Err(e)) => failures.push(format!("original SDK close: {e:?}")),
            Err(p) => {
                failures.push("original SDK close panicked".into());
                cleanup_panics.push(p);
            }
        }
    }
    let server_shutdown_returned_ok =
        match AssertUnwindSafe(f.server.shutdown()).catch_unwind().await {
            Ok(Ok(())) => true,
            Ok(Err(e)) => {
                failures.push(format!("original server shutdown: {e:?}"));
                false
            }
            Err(p) => {
                failures.push("original server shutdown panicked; successful join unproved".into());
                cleanup_panics.push(p);
                false
            }
        };
    if cleanup.elapsed() > Duration::from_secs(5) {
        failures.push("all original fixture owners exceeded unchanged5s cleanup".into());
    }
    eprintln!(
        "initial AV original cleanup failures={failures:?} server_shutdown_returned_ok={server_shutdown_returned_ok}"
    );
    if let Err(p) = work {
        std::panic::resume_unwind(p);
    }
    if let Some(p) = cleanup_panics.into_iter().next() {
        std::panic::resume_unwind(p);
    }
    assert!(failures.is_empty(), "{failures:?}");
    assert!(
        entered.elapsed() < Duration::from_secs(40),
        "bounded control completed late after all original joins"
    );
}
