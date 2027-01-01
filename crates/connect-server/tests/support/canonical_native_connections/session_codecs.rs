//! Actual initial and live Session codec policy, signed peer confirmation,
//! retained explicit routes, independent decoding and immutable replay.
use super::*;
use std::{collections::BTreeMap, sync::Arc};
use tokio::sync::watch;

// Register before either offer. The retained notification only schedules
// the next public read, never supplies authority or the operation result.
struct Changes(watch::Sender<BTreeMap<String, String>>);

impl connect_store::StoreChangeSignal for Changes {
    fn changed(&self, change: &connect_store::StoreChange) {
        if let connect_store::StoreChange::Operation(row) = change {
            if matches!(
                row.state.as_str(),
                "completed" | "failed" | "unknown" | "cancelled"
            ) {
                self.0.send_modify(|seen| {
                    seen.insert(row.operation_id.clone(), row.state.clone());
                });
            }
        }
    }
}

impl Changes {
    async fn observed(&self, operation: &str) {
        let mut seen = self.0.subscribe();
        tokio::time::timeout(
            Duration::from_secs(12),
            seen.wait_for(|events| events.contains_key(operation)),
        )
        .await
        .expect("committed operation hint")
        .unwrap();
    }
}

async fn get_original(f: &Fixture, credential: &str, cid: &str, id: &str) {
    let mut config = canonical_http_config(f);
    config.credential = credential.into();
    let mut client = CanonicalHttpClient::open(config).await.unwrap();
    let original = client
        .operation_get(
            id,
            CommandScope {
                conversation_id: Some(cid.into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        serde_json::to_value(original.state).unwrap(),
        json!("completed")
    );
}
#[path = "session_codecs/handshakes.rs"]
mod handshakes;
use handshakes::{collect_original_handshakes, OriginalHandshake};
#[tokio::test]
async fn production_session_codec_preferences_select_current_policy_switch_live_peers_preserve_fallback_routes_and_replay(
) {
    for algorithm in ["EdDSA", "ES256"] {
        for mode in ["preferred", "latest", "accepted-fallback"] {
            scenario(algorithm, mode).await;
        }
    }
}
#[tokio::test]
async fn production_session_codec_captured_success_retries_storage_without_another_offer() {
    for algorithm in ["EdDSA", "ES256"] {
        scenario(algorithm, "recording-recovery").await;
    }
}
#[tokio::test]
async fn production_session_codec_bad_confirmation_retains_partial_unknown_and_never_resubmits() {
    for algorithm in ["EdDSA", "ES256"] {
        scenario(algorithm, "bad-confirmation").await;
    }
}
async fn scenario(algorithm: &str, mode: &str) {
    let f = Fixture::with_native_stream_scope(algorithm, 12).await;
    ready_endpoint(&f).await;
    let changes = Arc::new(Changes(watch::channel(BTreeMap::new()).0));
    let signal: Arc<dyn connect_store::StoreChangeSignal> = changes.clone();
    f.server.store.register_store_changes(&signal).unwrap();
    let config = party_with_streams(&f, &f.peer.identity_id, 105, true);
    let mut target = CanonicalClient::open(f.client.clone()).await.unwrap();
    let mut source = CanonicalClient::open(config.clone()).await.unwrap();
    let both = json!({"audio":["g.711-mu","g.711-a"]});
    let cid = session_with_peer(
        &f,
        &mut target,
        Some(&mut source),
        "native",
        "voice",
        both.clone(),
        if mode == "accepted-fallback" {
            json!({"audio":["g.711-mu"]})
        } else {
            both
        },
    )
    .await;
    let first = Request {
        operation_id: "session-prefer-pcma".into(),
        conversation_id: cid.clone(),
        session_id: "native-session".into(),
        by_participant: None,
        expected_revision: Some(1),
        action: Action::Renegotiate {
            codec_preferences: vec!["g.711-a".into()],
        },
    };
    let original = target.session_command(first.clone()).await.unwrap();
    if mode == "latest" {
        target
            .session_command(Request {
                operation_id: "session-prefer-pcmu".into(),
                expected_revision: Some(2),
                action: Action::Renegotiate {
                    codec_preferences: vec!["g.711-mu".into()],
                },
                ..first.clone()
            })
            .await
            .unwrap();
        assert_eq!(
            target.session_command(first.clone()).await.unwrap(),
            original
        );
    }
    let caps = json!({"audio_codecs":[{"name":"pcmu","params":{"sample_rate":8000,"channels":1}},{"name":"pcma","params":{"sample_rate":8000,"channels":1}}],"max_streams_per_connection":8,"identity_assurance_offered":"identified"});
    let preferences = if mode == "latest" {
        json!(["g.711-a", "g.711-mu"])
    } else {
        json!(["g.711-mu", "g.711-a"])
    };
    let t=negotiate_media(&mut target,&cid,"policy-target-offer","policy-target",json!([{"id":"policy-monitor","kind":"audio","direction":"sendrecv","codec_preferences":preferences}]),caps.clone()).await;
    let s=negotiate_media(&mut source,&cid,"policy-source-offer","policy-source",json!([{"id":"policy-voice","kind":"audio","direction":"sendrecv","codec_preferences":preferences}]),caps).await;
    changes.observed("policy-target-offer").await;
    changes.observed("policy-source-offer").await;
    get_original(&f, &f.client.credential, &cid, "policy-target-offer").await;
    get_original(&f, &config.credential, &cid, "policy-source-offer").await;
    let target_codec = if mode == "latest" { "pcmu" } else { "pcma" };
    let source_codec = if matches!(
        mode,
        "preferred" | "recording-recovery" | "bad-confirmation"
    ) {
        "pcma"
    } else {
        "pcmu"
    };
    for (reply, codec) in [(&t, target_codec), (&s, source_codec)] {
        assert_eq!(
            reply.original()["payload"]["streams_answered"][0]["codec"]["name"],
            codec,
            "{algorithm}/{mode}"
        );
    }
    // A preference never narrows or rewrites the advertised capability grant.
    assert_eq!(
        t.original()["payload"]["capabilities"]["audio_codecs"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    let th = t.original()["payload"]["substrate_setup"]["streams"][0]["stream_local_id"]
        .as_u64()
        .unwrap() as u16;
    let sh = s.original()["payload"]["substrate_setup"]["streams"][0]["stream_local_id"]
        .as_u64()
        .unwrap() as u16;
    stream_control(
        &mut target,
        &cid,
        "policy-target",
        "policy-select-source",
        1,
        "stream.subscribe",
        json!({"subscriptions":[{"strm_id":"policy-voice"}]}),
    )
    .await;
    stream_control(
        &mut source,
        &cid,
        "policy-source",
        "policy-select-target",
        1,
        "stream.subscribe",
        json!({"subscriptions":[{"strm_id":"policy-monitor"}]}),
    )
    .await;
    let mut clients = vec![source, target];
    let sp = if source_codec == "pcma" { 8 } else { 0 };
    let tp = if target_codec == "pcma" { 8 } else { 0 };
    let (left, right) = clients.split_at_mut(1);
    codecs::decoded_audio(&left[0], &mut right[0], sh, sp, th, tp, 33000).await;
    let (left, right) = clients.split_at_mut(1);
    codecs::decoded_audio(&right[0], &mut left[0], th, tp, sh, sp, 33200).await;
    assert_eq!(
        clients[1].session_command(first.clone()).await.unwrap(),
        original
    );
    let (view, _) = current_session(&mut clients[1], &cid).await;
    let current = view["codec_preferences"].clone();
    let mut revision = view["topology_revision"].as_u64().unwrap();
    assert_eq!(
        f.server
            .store
            .original_codec_preferences_for_test(&cid, "native-session", &preferences)
            .unwrap(),
        2
    );
    assert_eq!(
        current,
        if mode == "latest" {
            json!(["g.711-mu"])
        } else {
            json!(["g.711-a"])
        }
    );
    if mode == "latest" {
        let participant = t.original()["payload"]["by_participant"]
            .as_str()
            .unwrap()
            .to_owned();
        let observer = Request {
            operation_id: "session-observer".into(),
            expected_revision: Some(revision),
            action: Action::Role {
                participant_id: participant.clone(),
                role: "observer".into(),
            },
            ..first.clone()
        };
        let old_role = clients[1].session_command(observer.clone()).await.unwrap();
        clients[1]
            .session_command(Request {
                operation_id: "session-agent".into(),
                expected_revision: Some(revision + 1),
                action: Action::Role {
                    participant_id: participant.clone(),
                    role: "agent".into(),
                },
                ..first.clone()
            })
            .await
            .unwrap();
        assert_eq!(
            clients[1].session_command(observer).await.unwrap(),
            old_role
        );
        revision += 2;
        let (current, appearances) = current_session(&mut clients[1], &cid).await;
        assert_eq!(current["topology_revision"], revision);
        let actor = appearances
            .iter()
            .find(|row| row["participant_id"] == participant)
            .unwrap();
        assert_eq!(actor["role"], "agent");
        let actor = f.server.store.authenticate(&f.client.credential).unwrap();
        let next = f
            .server
            .store
            .issue(
                &actor.identity_id,
                actor.scope.clone(),
                chrono::Utc::now().timestamp() + 300,
            )
            .unwrap();
        dtmf::bind_fixture_successor(&f, &f.client, &next.id, "bind-session-codec-successor");
        let authentication = clients[1].refresh_credential(next.token).await.unwrap();
        assert_eq!(authentication.identity_id, actor.identity_id);
    }
    // Switch the policy while both physical Connections and their independent
    // explicit subscriptions are live. A peer with an accepted PCMU-only
    // ceiling keeps its compatible binding and emits no codec reoffer.
    let desired = if target_codec == "pcma" {
        "pcmu"
    } else {
        "pcma"
    };
    let probe = f
        .server
        .service
        .observe_codec_batch_for_test(
            &f.client.identity_id,
            "live-session-codec-switch",
            mode == "recording-recovery",
        )
        .unwrap();
    let live = Request {
        operation_id: "live-session-codec-switch".into(),
        expected_revision: Some(revision),
        action: Action::Renegotiate {
            codec_preferences: vec![if desired == "pcma" {
                "g.711-a"
            } else {
                "g.711-mu"
            }
            .into()],
        },
        ..first.clone()
    };
    let decision = if mode == "bad-confirmation" {
        // A separately scoped HTTP manager gives this batch a short concrete
        // deadline without expiring either physical peer or borrowing its IO
        // permission. An invalid signed reply must not complete the waiter.
        let actor = f.server.store.authenticate(&f.client.credential).unwrap();
        let manager = f
            .server
            .store
            .issue(
                &actor.identity_id,
                Scope {
                    operations: vec!["session.update".into(), "operation.get".into()],
                    recipients: vec!["*".into()],
                },
                chrono::Utc::now().timestamp() + 6,
            )
            .unwrap();
        let mut config = canonical_http_config(&f);
        config.credential = manager.token;
        let mut manager = CanonicalHttpClient::open(config).await.unwrap();
        manager.session_command(live.clone()).await.unwrap()
    } else {
        clients[1].session_command(live.clone()).await.unwrap()
    };
    let Outcome::SessionControl(policy) = &decision else {
        panic!("wrong policy receipt")
    };
    let reference = policy
        .codec_reconciliation
        .as_ref()
        .expect("live reconciliation reference");
    let mut offers = Vec::new();
    let mut handles = [sh, th];
    let mut changed = 0;
    // Per-Connection workers have no source-before-target offer-order contract.
    // Drive each whole original signed handshake; cancelling a losing receive
    // future could retire a partial physical frame, so do not select/drop it.
    let offer_cutoff = tokio::time::Instant::now() + Duration::from_secs(8);
    let previous_handles = handles;
    let capabilities = [
        s.original()["payload"]["capabilities"].clone(),
        t.original()["payload"]["capabilities"].clone(),
    ];
    let work: Vec<OriginalHandshake<'_, (usize, u16, Value)>> = clients
        .iter_mut()
        .enumerate()
        .filter_map(|(index, client)| {
            if [source_codec, target_codec][index] == desired {
                return None;
            }
            let capabilities = capabilities[index].clone();
            Some(Box::pin(async move {
                let offer = tokio::time::timeout_at(offer_cutoff, client.receive_control())
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(offer.kind(), "connection.offer", "{:?}", offer.original());
                assert!(offer
                    .scope(rvoip_uctp::v2::Scope::Operation)
                    .unwrap()
                    .starts_with("scodec_child_"));
                let stream = &offer.original()["payload"]["substrate_setup"]["streams"][0];
                assert_eq!(stream["codec"]["name"], desired, "{algorithm}/{mode}");
                let handle = stream["stream_local_id"].as_u64().unwrap() as u16;
                assert_ne!(handle, previous_handles[index]);
                answer(
                    client,
                    &offer,
                    capabilities,
                    mode == "bad-confirmation" && index == 0,
                )
                .await;
                (index, handle, offer.original().clone())
            }) as OriginalHandshake<'_, (usize, u16, Value)>)
        })
        .collect();
    let completed = collect_original_handshakes(work).await;
    // All original receives/answers have settled before reporting a failure.
    // Preserve the first original panic, including through cleanup failure.
    let mut first_panic = None;
    for result in completed {
        match result {
            Ok((index, handle, offer)) => {
                handles[index] = handle;
                offers.push(offer);
                changed += 1;
            }
            Err(payload) if first_panic.is_none() => first_panic = Some(payload),
            Err(_) => (),
        }
    }
    if let Some(payload) = first_panic {
        use futures_util::FutureExt;
        for client in clients {
            client.close();
        }
        let _ = std::panic::AssertUnwindSafe(f.server.shutdown())
            .catch_unwind()
            .await;
        std::panic::resume_unwind(payload);
    }
    if mode == "bad-confirmation" {
        changes.observed(&reference.operation_id).await;
        assert_eq!(probe.dispatches(), 2);
        let mut partial = Vec::new();
        for offer in &offers {
            let index = usize::from(offer["connid"] == "policy-target");
            let row = clients[index]
                .operation_get(
                    offer["operation_id"].as_str().unwrap(),
                    CommandScope {
                        conversation_id: Some(cid.clone()),
                        session_id: Some("native-session".into()),
                        connection_id: Some(offer["connid"].as_str().unwrap().to_owned()),
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
            partial.push(
                serde_json::to_value(row.state)
                    .unwrap()
                    .as_str()
                    .unwrap()
                    .to_owned(),
            );
        }
        partial.sort();
        assert_eq!(partial, ["completed", "unknown"]);
        let observed = clients[1]
            .operation_get(
                &reference.operation_id,
                CommandScope {
                    conversation_id: Some(cid.clone()),
                    session_id: Some("native-session".into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(
            serde_json::to_value(observed.state).unwrap(),
            json!("unknown")
        );
        assert!(observed.result.is_none());
        write_worker_sample(
            algorithm,
            mode,
            &offers,
            &decision,
            serde_json::to_value(&observed).unwrap(),
        );
        let replays = [(live, decision), (first, original)];
        for (request, answer) in &replays {
            assert_eq!(
                &clients[1].session_command(request.clone()).await.unwrap(),
                answer
            );
        }
        assert_eq!(probe.dispatches(), 2);
        for client in clients {
            client.close();
        }
        starts_again(f, &cid, observed, &replays).await;
        return;
    }
    if mode == "recording-recovery" {
        tokio::time::timeout(Duration::from_secs(8), probe.rolled_back())
            .await
            .expect("verified aggregate rollback");
        assert_eq!(probe.dispatches(), 2);
        let observed = clients[1]
            .operation_get(
                &reference.operation_id,
                CommandScope {
                    conversation_id: Some(cid.clone()),
                    session_id: Some("native-session".into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(
            serde_json::to_value(observed.state).unwrap(),
            json!("preparing")
        );
        assert!(observed.result.is_none());
        let (left, right) = clients.split_at_mut(1);
        codecs::decoded_audio(&left[0], &mut right[0], handles[0], 0, handles[1], 0, 33300).await;
        probe.release();
    }
    changes.observed(&reference.operation_id).await;
    let settled = clients[1]
        .operation_get(
            &reference.operation_id,
            CommandScope {
                conversation_id: Some(cid.clone()),
                session_id: Some("native-session".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        serde_json::to_value(&settled.state).unwrap(),
        json!("completed"),
        "{algorithm}/{mode} dispatched {} original offers, child terminal hints {:?}",
        probe.dispatches(),
        offers
            .iter()
            .map(|offer| changes
                .0
                .borrow()
                .get(offer["operation_id"].as_str()?)
                .cloned())
            .collect::<Vec<_>>(),
    );
    assert_eq!(
        settled.record_id.as_ref().map(|v| v.as_str()),
        Some(reference.record_id.as_str())
    );
    write_worker_sample(
        algorithm,
        mode,
        &offers,
        &decision,
        serde_json::to_value(&settled).unwrap(),
    );
    let counts: connect_protocol::session_codecs::ReconciliationOutcome =
        serde_json::from_value(settled.result.clone().unwrap()).unwrap();
    assert_eq!(counts.counts.targets, 2);
    assert_eq!(counts.counts.updated, changed);
    assert_eq!(counts.counts.unchanged, 2 - changed);
    assert_eq!(
        counts.counts.refused + counts.counts.unknown + counts.counts.unavailable,
        0
    );
    assert_eq!(
        clients[1].session_command(live.clone()).await.unwrap(),
        decision
    );
    assert_eq!(
        clients[1].session_command(first.clone()).await.unwrap(),
        original
    );
    let pt = if desired == "pcma" { 8 } else { 0 };
    let (left, right) = clients.split_at_mut(1);
    codecs::decoded_audio(
        &left[0],
        &mut right[0],
        handles[0],
        pt,
        handles[1],
        pt,
        33400,
    )
    .await;
    let (left, right) = clients.split_at_mut(1);
    codecs::decoded_audio(
        &right[0],
        &mut left[0],
        handles[1],
        pt,
        handles[0],
        pt,
        33600,
    )
    .await;
    let (actual, _) = current_session(&mut clients[1], &cid).await;
    assert_eq!(
        actual["codec_preferences"],
        json!([if desired == "pcma" {
            "g.711-a"
        } else {
            "g.711-mu"
        }])
    );
    assert_eq!(
        f.server
            .store
            .original_codec_preferences_for_test(&cid, "native-session", &preferences)
            .unwrap(),
        2
    );
    assert_eq!(
        probe.dispatches() as u64,
        changed,
        "one physical attempt per changed target"
    );
    if let Some(path) = std::env::var_os("CONNECT_G6_SESSION_CODECS_SAMPLES")
        .filter(|_| matches!(mode, "preferred" | "latest" | "accepted-fallback"))
    {
        use std::io::Write;
        let mut file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .unwrap();
        writeln!(file,"{}",json!({"algorithm":algorithm,"mode":mode,"target":t.original(),"source":s.original(),"offered_preferences":preferences,"current_preferences":current})).unwrap();
    }
    for client in clients {
        client.close();
    }
    starts_again(f, &cid, settled, &[(live, decision), (first, original)]).await;
}

/// Stop, start, and read all of it again: the server must start with a codec
/// change in its journal, and give the same answers as before.
async fn starts_again(
    mut f: Fixture,
    cid: &str,
    saved: rvoip_uctp::v2::payloads::OperationUpdated,
    replays: &[(Request, Outcome)],
) {
    for _ in 0..2 {
        f.server.shutdown().await.unwrap();
        let mut config = f.config.clone();
        config.bind = f.client.endpoint;
        f.server = RunningCanonicalServer::start(config).await.unwrap();
        let scope = Scope {
            operations: vec!["session.update".into(), "operation.get".into()],
            recipients: vec!["*".into()],
        };
        let until = chrono::Utc::now().timestamp() + 300;
        let manager = f
            .server
            .store
            .issue(&f.client.identity_id, scope, until)
            .unwrap();
        let mut config = canonical_http_config(&f);
        config.credential = manager.token;
        let mut manager = CanonicalHttpClient::open(config).await.unwrap();
        let scope = CommandScope {
            conversation_id: Some(cid.into()),
            session_id: Some("native-session".into()),
            ..Default::default()
        };
        let read = manager
            .operation_get(saved.operation_id.as_str(), scope)
            .await
            .unwrap();
        assert_eq!(
            serde_json::to_value(read).unwrap(),
            serde_json::to_value(&saved).unwrap()
        );
        for (request, answer) in replays {
            assert_eq!(
                &manager.session_command(request.clone()).await.unwrap(),
                answer
            );
        }
    }
    f.server.shutdown().await.unwrap();
}

fn write_worker_sample(
    algorithm: &str,
    mode: &str,
    offers: &[Value],
    decision: &Outcome,
    observed: Value,
) {
    if let Some(path) = std::env::var_os("CONNECT_G6_SESSION_CODEC_WORKER_SAMPLES") {
        use std::io::Write;
        let mut file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .unwrap();
        writeln!(file,"{}",json!({"algorithm":algorithm,"mode":mode,"offers":offers,"decision":decision,"observed":observed})).unwrap();
    }
}

async fn answer(client: &mut CanonicalClient, offer: &Envelope, capabilities: Value, stale: bool) {
    let p = &offer.original()["payload"];
    let streams=p["substrate_setup"]["streams"].as_array().unwrap().iter().map(|s|json!({"id":s["strm_id"],"kind":s["kind"],"direction":match s["direction"].as_str().unwrap(){"sendonly"=>"recvonly","recvonly"=>"sendonly",_=>"sendrecv"},"codec":s["codec"]})).collect::<Vec<_>>();
    let mut payload = json!({"by_participant":p["by_participant"],"substrate":"quic","capabilities":capabilities,"streams_answered":streams,"substrate_setup":p["substrate_setup"]});
    if stale {
        payload["substrate_setup"]["revision"] = json!(999);
    }
    client
        .answer_connection_offer(
            offer,
            serde_json::from_value(payload).unwrap(),
            &CommandScope {
                conversation_id: offer
                    .scope(rvoip_uctp::v2::Scope::Conversation)
                    .map(str::to_owned),
                session_id: offer
                    .scope(rvoip_uctp::v2::Scope::Session)
                    .map(str::to_owned),
                connection_id: offer
                    .scope(rvoip_uctp::v2::Scope::Connection)
                    .map(str::to_owned),
                operation_id: offer
                    .scope(rvoip_uctp::v2::Scope::Operation)
                    .map(str::to_owned),
                expected_revision: offer.expected_revision(),
            },
        )
        .await
        .unwrap();
}
