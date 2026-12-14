//! An independent discriminator for the ordinary signed mute scenario.
//! Observe the exact two physical controllers without granting or stopping IO.
use super::*;
use connect_protocol::native_gates::GateObservation;
use rvoip_core::staged_streams::audio_diagnostic::AudioDiagnostics;
use tokio::time::Instant;

const INTERVAL: u64 = 700;

async fn observe(r: &Room) -> AudioDiagnostics {
    let service = &r.f.server.service;
    let runtime = |name| {
        service.private_audio_routes_for_test(name).unwrap()["runtime_connection"]
            .as_str()
            .unwrap()
            .to_owned()
    };
    let (host, guest) = (runtime("host-conn"), runtime("guest-conn"));
    assert_ne!(host, guest);
    let until = Instant::now() + Duration::from_secs(1);
    loop {
        match service.canonical_paused_audio_diagnostic_for_test(&host, &guest) {
            Ok(pair) => return pair,
            Err(e) if e.code == "authority-busy" && Instant::now() < until => {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            Err(e) => panic!("could not observe the original controllers: {e:?}"),
        }
    }
}

fn guest_markers(pair: &AudioDiagnostics) -> [u64; 3] {
    let snapshot = pair.snapshot();
    let [host, guest] = snapshot.entries.as_slice() else {
        panic!("expected an exact pair")
    };
    assert!(host.controller_alive && guest.controller_alive);
    assert_eq!(host.initial_audio_ports[0].0, "host-voice");
    assert_eq!(guest.initial_audio_ports[0].0, "guest-voice");
    let count = |stage: &str, code: &str| {
        let (_, _, marked, _) = guest.stages.iter().find(|(s, ..)| *s == stage).unwrap();
        marked[snapshot
            .outcome_names
            .iter()
            .position(|s| *s == code)
            .unwrap()]
    };
    [
        count("ingress-retain", "not-ready"),
        count("ingress-publish", "ok"),
        snapshot.missed_observations,
    ]
}

// The second fresh interval lies fully inside the current gate state.
async fn report(r: &mut Room, end: Instant) -> [u64; 3] {
    let since = chrono::Utc::now();
    let mut previous: Option<(Envelope, Instant)> = None;
    loop {
        let frame = tokio::time::timeout_at(end, r.guest.receive())
            .await
            .expect("two fresh signed quality reports")
            .unwrap();
        let now = Instant::now();
        if frame.kind() != "connection.quality" || frame.timestamp() < since {
            continue;
        }
        let wire = frame.original();
        assert_eq!(wire["cid"], r.cid);
        assert_eq!(wire["sid"], SESSION);
        assert_eq!(wire["connid"], "guest-conn");
        assert!(!frame.id().trim().is_empty());
        let ms = wire["payload"]["interval_ms"].as_u64().unwrap();
        assert!((INTERVAL..INTERVAL + 1500).contains(&ms));
        let [stream] = wire["payload"]["streams"].as_array().unwrap().as_slice() else {
            panic!("expected only guest-voice")
        };
        assert_eq!(stream["strm_id"], "guest-voice");
        if let Some((first, received)) = previous {
            assert_ne!(frame.id(), first.id());
            let stamped = (frame.timestamp() - first.timestamp()).to_std().unwrap();
            let delivered = now - received;
            for elapsed in [stamped, delivered] {
                assert!(elapsed.abs_diff(Duration::from_millis(ms)) <= Duration::from_millis(350));
            }
            let counters = ["packets_sent", "packets_received", "bitrate_bps"]
                .map(|name| stream[name].as_u64().unwrap());
            eprintln!("guest-voice measured_ms={ms} signed={stamped:?} delivery={delivered:?} sent_received_bps={counters:?}");
            return counters;
        }
        previous = Some((frame, now));
    }
}

async fn sample(media: &mut Probes, r: &mut Room, pair: &AudioDiagnostics, muted: bool) {
    let start = Instant::now() + Duration::from_millis(600);
    let end = start + Duration::from_millis(2 * INTERVAL + 1500);
    let (hp, gp) = (media.host.period, media.guest.period);
    let (host, guest, [sent, received, bps], before) = tokio::join!(
        media.host.measure(gp, start, end),
        media.guest.measure(hp, start, end),
        report(r, end),
        async {
            tokio::time::sleep_until(start).await;
            guest_markers(pair)
        }
    );
    let after = guest_markers(pair);
    let [rejected, accepted, missed] = std::array::from_fn(|i| after[i] - before[i]);
    eprintln!("muted={muted} guest ingress marked not-ready={rejected} published={accepted} diagnostic_misses={missed} at_host={host:?} at_guest={guest:?}");
    assert!(sent > 0 && bps > 0);
    assert!(host.sent > 20 && guest.sent > 20 && guest.matched > 20);
    if muted {
        assert_eq!(host.audible, 0, "guest mute leaked audio");
        assert!(
            rejected > 20,
            "no proof the muted guest actually reached Core"
        );
        assert_eq!(
            (accepted, received),
            (0, 0),
            "rejected RTP must not count as accepted ingress"
        );
    } else {
        assert!(host.matched > 20 && accepted > 20 && received > 0);
    }
}

fn guest_ack(receipt: &OperationUpdated, call: &Call, action: &str, muted: bool) {
    let gate: GateObservation = serde_json::from_value(receipt.result.clone().unwrap()).unwrap();
    assert_eq!(gate.connection_id, "guest-conn");
    assert_eq!(gate.action, action);
    let [stream] = gate.gate_streams.as_slice() else {
        panic!("expected one gate")
    };
    assert_eq!(stream.binding.stream_id, "guest-voice");
    assert_eq!(stream.binding.stream_local_id, call.guest_handle);
    assert_eq!(stream.source_muted, muted);
    eprintln!(
        "signed {action} guest-conn/guest-voice handle={} revision={} source_muted={muted}",
        call.guest_handle, gate.stream_revision
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn signed_mute_rejects_guest_ingress_without_counting_it_or_losing_playback() {
    let mut r = room(update_scope(), vec![]).await;
    let call = establish_call(&mut r).await;
    let pair = observe(&r).await;
    let mut media = Probes::new(&r, &call);
    let meter = r
        .guest
        .configure_native_quality(quality_scope(&r.cid, "guest-meter"), INTERVAL)
        .await
        .unwrap();
    completed(&meter, "guest-meter", 2);
    sample(&mut media, &mut r, &pair, false).await;
    let payload = json!({"action":"mute","streams":["guest-voice"]});
    let muted = gate(&mut r, &call, "guest-mute", 2, payload.clone()).await;
    guest_ack(&muted, &call, "mute", true);
    sample(&mut media, &mut r, &pair, true).await;
    let hold = gate(
        &mut r,
        &call,
        "guest-hold",
        3,
        json!({"action":"hold","details":{"direction":"inactive"}}),
    )
    .await;
    guest_ack(&hold, &call, "hold", true);
    media.check(&mut r, Audio::Held, None).await;
    let resume = gate(&mut r, &call, "guest-resume", 4, json!({"action":"resume"})).await;
    guest_ack(&resume, &call, "resume", true);
    sample(&mut media, &mut r, &pair, true).await;
    let unmute = gate(
        &mut r,
        &call,
        "guest-unmute",
        5,
        json!({"action":"unmute","streams":["guest-voice"]}),
    )
    .await;
    guest_ack(&unmute, &call, "unmute", false);
    let replay = gate(&mut r, &call, "guest-mute", 2, payload).await;
    assert_eq!(muted.record_id, replay.record_id);
    assert_eq!(muted.result, replay.result);
    sample(&mut media, &mut r, &pair, false).await;
    drop(pair);
    r.host.close();
    r.guest.close();
    r.f.server.shutdown().await.unwrap();
}
