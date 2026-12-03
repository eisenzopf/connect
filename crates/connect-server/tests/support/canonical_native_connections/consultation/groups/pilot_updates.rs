//! Compare physical signed revision-hint deliveries around the same native handoff.
use super::*;
use connect_service::session_update_pilot::{SessionUpdateMode, SessionUpdatePilot};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::Instant,
};
use tokio::sync::watch;

const SID: &str = "native-session";
const ACTIVE: [&str; 3] = ["retained", "outgoing_observer", "incoming"];
const UNRELATED: [&str; 4] = ["unrelated_1", "unrelated_2", "unrelated_3", "unrelated_4"];

pub(super) struct Setup {
    mode: SessionUpdateMode,
    extra: Vec<(String, CanonicalClientConfig)>,
}

impl Setup {
    pub(super) async fn enroll(f: &Fixture, cid: &str, owner: &mut CanonicalClient) -> Self {
        assert_eq!(
            std::env::var("CONNECT_NATIVE_SESSION_HANDOFF_COMPARISON").as_deref(),
            Ok("rust-owner")
        );
        let mode = match std::env::var("CONNECT_NATIVE_SESSION_UPDATE_MODE").as_deref() {
            Ok("broad") => SessionUpdateMode::Broad,
            Ok("selective") => SessionUpdateMode::Selective,
            _ => panic!("choose broad or selective"),
        };
        let mut extra = Vec::new();
        for (index, label) in UNRELATED.into_iter().enumerate() {
            // Actual Conversation enrollment and signed Session acceptance. No
            // media offer is issued by these four present members.
            let peer = super::enroll(f, owner, cid, label, 250 + index, false).await;
            assert_eq!(peer.handle, 0);
            extra.push((
                peer.participant,
                peer.config.expect("signed member configuration"),
            ));
            peer.client.shutdown().await.unwrap();
        }
        Self { mode, extra }
    }

    pub(super) async fn subscribe(self, f: &Fixture, cid: &str, active: &[Peer]) -> Pending {
        assert_eq!(active.len(), ACTIVE.len());
        let dispatcher = f
            .server
            .service
            .install_session_updates_pilot(cid, SID, self.mode)
            .unwrap();
        let mut subscribers = Vec::new();
        for (peer, label) in active.iter().zip(ACTIVE) {
            let config = peer.config.as_ref().unwrap();
            let client = CanonicalClient::open(config.clone()).await.unwrap();
            subscribers.push(Subscriber::open(label, &peer.participant, client, cid).await);
        }
        for ((participant, config), label) in self.extra.into_iter().zip(UNRELATED) {
            let client = CanonicalClient::open(config).await.unwrap();
            subscribers.push(Subscriber::open(label, &participant, client, cid).await);
        }
        let distinct: BTreeSet<_> = subscribers.iter().map(|s| s.participant.as_str()).collect();
        assert_eq!(distinct.len(), ACTIVE.len() + UNRELATED.len());
        let eligible: BTreeSet<_> = subscribers
            .iter()
            .filter(|s| self.mode == SessionUpdateMode::Broad || ACTIVE.contains(&s.label))
            .map(|s| s.participant.clone())
            .collect();
        assert_eq!(dispatcher.stats().registered, distinct.len());

        // Start the reads on independent authenticated QUIC peers. The marked
        // media decoder runs on the original Observer peer for the entire hold.
        let (release, late) = watch::channel(false);
        let (ready, fast) = watch::channel(false);
        let hold_started = Instant::now();
        let receipts = dispatcher.clone();
        let expected_writes = eligible.len();
        let fence = tokio::spawn(async move {
            // Let the owner finish recipient selection, then wait for the actual
            // write completions. The handoff and media never await this observer.
            tokio::time::timeout(Duration::from_secs(10), async {
                loop {
                    let written = receipts.written_revisions();
                    if written.len() >= expected_writes {
                        ready.send(true).unwrap();
                        return written;
                    }
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .expect("signed hints physically written")
        });
        // All seven are registered. Snapshot each physical control socket before
        // the handoff, after the signed enrollment and initial snapshot traffic.
        let counters: Vec<_> = subscribers
            .iter()
            .map(|s| s.client.received_quic_udp_bytes_for_test())
            .collect();
        let mut healthy = Vec::new();
        let mut observer = None;
        for (subscriber, udp_start) in subscribers.into_iter().zip(counters) {
            let is_observer = subscriber.label == ACTIVE[PA];
            let gate = if is_observer {
                late.clone()
            } else {
                fast.clone()
            };
            let reader = tokio::spawn(subscriber.read_through_barrier(gate, udp_start));
            if is_observer {
                assert!(observer.replace(reader).is_none());
            } else {
                healthy.push(reader);
            }
        }
        Pending {
            dispatcher,
            mode: self.mode,
            eligible,
            hold_started,
            healthy,
            observer: observer.unwrap(),
            fence,
            release,
            observer_config: active[PA].config.clone().unwrap(),
            observer_id: active[PA].participant.clone(),
        }
    }
}

#[derive(PartialEq, Debug)]
struct Appearance {
    role: String,
    epoch: u64,
    connection_count: usize,
    topology: u64,
}

async fn own_appearance(client: &mut CanonicalClient, cid: &str, participant: &str) -> Appearance {
    let mut next = None;
    let mut appearance = None;
    let mut topology = None;
    let mut connection_count = 0;
    loop {
        let page = client
            .conversation_snapshot(
                cid,
                serde_json::from_value(json!({"limit":100,"page":next})).unwrap(),
            )
            .await
            .unwrap();
        for item in page.items {
            let data = &item["data"];
            if item["kind"] == "session" && data["id"] == SID {
                assert!(
                    topology
                        .replace(data["topology_revision"].as_u64().unwrap())
                        .is_none()
                );
            }
            if data["session_id"] == SID && data["participant_id"] == participant {
                if item["kind"] == "session_participant" {
                    assert_eq!(data["state"], "present");
                    assert!(
                        appearance
                            .replace((
                                data["role"].as_str().unwrap().to_owned(),
                                data["membership_epoch"].as_u64().unwrap()
                            ))
                            .is_none()
                    );
                }
                if item["kind"] == "connection" {
                    connection_count += 1;
                }
            }
        }
        if !page.has_more {
            break;
        }
        next = Some(page.next_page.expect("snapshot continuation"));
    }
    let (role, epoch) = appearance
        .expect("signed snapshot must contain the member's own present Session appearance");
    Appearance {
        role,
        epoch,
        connection_count,
        topology: topology.expect("signed Session topology"),
    }
}

struct Subscriber {
    label: &'static str,
    participant: String,
    client: CanonicalClient,
    request: String,
    conversation: String,
    lifecycle_frames: usize,
    before: Appearance,
}

impl Subscriber {
    async fn open(
        label: &'static str,
        participant: &str,
        mut client: CanonicalClient,
        cid: &str,
    ) -> Self {
        let before = own_appearance(&mut client, cid, participant).await;
        if UNRELATED.contains(&label) {
            assert_eq!(before.connection_count, 0);
        }
        let ack = client
            .request_value(
                "conversation.subscribe",
                json!({"live":true, "lease_seconds":30, "session_owner_updates":SID}),
                CommandScope {
                    conversation_id: Some(cid.into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        ack.ack()
            .expect("authenticated Session update subscription");
        let marker = &ack.frames.last().unwrap().original()["payload"]["details"]["session_owner_subscription"];
        assert_eq!(
            marker,
            &json!({"session_id":SID,"participant_id":participant,"membership_epoch":before.epoch})
        );
        assert_eq!(client.session_update_wire_bytes_for_test(), 0);
        Self {
            label,
            participant: participant.into(),
            request: ack.request_id,
            conversation: cid.into(),
            lifecycle_frames: 0,
            client,
            before,
        }
    }

    fn update(&self, frame: &Envelope) -> u64 {
        assert_eq!(frame.kind(), "ack");
        assert_eq!(frame.original()["in_reply_to"], self.request);
        let details = &frame.original()["payload"]["details"];
        let revision = details["session_owner_update"]["revision"]
            .as_u64()
            .expect("signed revision hint");
        assert_eq!(
            details,
            &json!({"session_owner_update":{"session_id":SID,"revision":revision}}),
            "the hint must expose no private endpoint, consultation or participant fields"
        );
        revision
    }

    // The independent Session lifecycle worker may publish earlier signed
    // setup facts after the new connection opens. Only uncorrelated facts with
    // the exact fixture scope may be skipped, and they are counted separately.
    async fn next_control(&mut self) -> Envelope {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let frame = self.client.receive().await.unwrap();
                let wire = frame.original();
                if matches!(
                    frame.kind(),
                    "session.started" | "session.participant.joined"
                ) && wire.get("in_reply_to").is_none()
                    && wire["payload"]["details"]
                        .get("session_owner_update")
                        .is_none()
                {
                    assert_eq!(wire["sid"], SID);
                    assert_eq!(wire["cid"], self.conversation);
                    self.lifecycle_frames += 1;
                    assert!(self.lifecycle_frames <= 64, "unexpected setup fact flood");
                    continue;
                }
                return frame;
            }
        })
        .await
        .expect("timely signed control frame")
    }

    async fn read_through_barrier(
        mut self,
        mut release: watch::Receiver<bool>,
        udp_start: u64,
    ) -> Drained {
        let mut revisions = Vec::new();
        release.wait_for(|flag| *flag).await.unwrap();
        let resumed = Instant::now();
        let barrier_id = self.client.keepalive().await.unwrap();
        loop {
            let frame = self.next_control().await;
            if frame.original()["in_reply_to"] == barrier_id {
                assert_eq!(frame.kind(), "ack");
                break;
            }
            revisions.push(self.update(&frame));
        }
        let udp = self
            .client
            .received_quic_udp_bytes_for_test()
            .checked_sub(udp_start)
            .expect("monotonic per-connection received UDP traffic");
        let bytes = self.client.session_update_wire_bytes_for_test();
        assert_eq!(bytes > 0, !revisions.is_empty());
        Drained {
            subscriber: self,
            revisions,
            bytes,
            udp,
            resumed,
        }
    }
}

struct Drained {
    subscriber: Subscriber,
    revisions: Vec<u64>,
    bytes: u64,
    udp: u64,
    resumed: Instant,
}

pub(super) struct Pending {
    dispatcher: Arc<SessionUpdatePilot>,
    mode: SessionUpdateMode,
    eligible: BTreeSet<String>,
    healthy: Vec<tokio::task::JoinHandle<Drained>>,
    observer: tokio::task::JoinHandle<Drained>,
    fence: tokio::task::JoinHandle<BTreeMap<String, u64>>,
    release: watch::Sender<bool>,
    hold_started: Instant,
    observer_config: CanonicalClientConfig,
    observer_id: String,
}

impl Pending {
    pub(super) async fn finish(self, cid: &str, pilot: &PilotRun) {
        let submitted = pilot.mark_instant("sdk_submit").unwrap();
        let published = pilot.mark_instant("physical_published").unwrap();
        let terminal = pilot.mark_instant("sdk_terminal").unwrap();
        assert!(self.hold_started < submitted && submitted <= published && published <= terminal);
        assert!(
            pilot
                .mark_instant("slow_observer_audio_decoded_across_publication")
                .is_some()
        );
        let written = self.fence.await.unwrap();
        assert_eq!(
            written.keys().cloned().collect::<BTreeSet<_>>(),
            self.eligible
        );
        let revision = *written.values().next().unwrap();
        assert!(written.values().all(|r| *r == revision));
        let counters = self.dispatcher.stats();
        assert_eq!(counters.registered, ACTIVE.len() + UNRELATED.len());
        assert_eq!(counters.enqueued, self.eligible.len());
        assert_eq!((counters.full, counters.closed), (0, 0));

        // Each signed keepalive uses the same ordered control stream, after
        // the physical write receipts above. It fences both deliveries and
        // zero-delivery claims without a quiet-period heuristic.
        let mut drained = Vec::new();
        for reader in self.healthy {
            drained.push(
                tokio::time::timeout(Duration::from_secs(5), reader)
                    .await
                    .unwrap()
                    .unwrap(),
            );
        }
        assert_eq!(drained.len(), ACTIVE.len() + UNRELATED.len() - 1);
        self.release.send(true).unwrap();
        drained.push(
            tokio::time::timeout(Duration::from_secs(5), self.observer)
                .await
                .unwrap()
                .unwrap(),
        );
        let mut per_recipient = Vec::new();
        let mut total_bytes = 0;
        let mut total_udp = 0;
        let mut hold_us = None;
        for Drained {
            subscriber: mut s,
            revisions,
            bytes,
            udp,
            resumed,
        } in drained
        {
            assert_eq!(
                revisions.len(),
                usize::from(self.eligible.contains(&s.participant)),
                "{}",
                s.label
            );
            assert!(revisions.iter().all(|r| *r == revision));
            if s.label == ACTIVE[PA] {
                assert!(resumed > terminal);
                hold_us = Some(resumed.duration_since(self.hold_started).as_micros() as u64);
            }
            if UNRELATED.contains(&s.label) {
                let after = own_appearance(&mut s.client, cid, &s.participant).await;
                assert_eq!(
                    (after.epoch, after.role, after.connection_count),
                    (s.before.epoch, s.before.role, 0),
                    "unrelated member's local role or physical connections changed"
                );
            }
            let lifecycle_frames = s.lifecycle_frames;
            s.client.shutdown().await.unwrap();
            total_bytes += bytes;
            total_udp += udp;
            per_recipient.push(json!({"participant":s.label, "signed_updates":revisions.len(), "signed_framed_bytes":bytes, "control_received_udp_bytes":udp,
                "same_stream_barrier_ack":true, "setup_lifecycle_frames":lifecycle_frames}));
        }
        let mut fresh = CanonicalClient::open(self.observer_config).await.unwrap();
        let after = own_appearance(&mut fresh, cid, &self.observer_id).await;
        assert_eq!(after.role, "observer");
        assert_eq!(
            after.topology, revision,
            "fresh signed snapshot must recover the hinted committed topology"
        );
        fresh.shutdown().await.unwrap();
        let mode = if self.mode == SessionUpdateMode::Broad {
            "broad"
        } else {
            "selective"
        };
        eprintln!(
            "native-handoff-pilot-updates {}",
            json!({
                "mode":mode, "sessions":1, "active_media_endpoints":3, "accepted_control_only_members":4,
                "per_recipient":per_recipient, "total_signed_framed_bytes":total_bytes, "total_control_received_udp_bytes":total_udp,
                "written_updates":written.len(), "dispatcher":counters, "revision":revision,
                "observer_control_hold_us":hold_us.unwrap(),
                "observer_control_hold_through_terminal":true, "healthy_readers_drained_before_observer":6, "observer_decoded_audio_across_publication":true,
                "fresh_observer_snapshot_recovered":true, "unrelated_local_roles_and_connection_counts_unchanged":true,
            })
        );
    }
}
