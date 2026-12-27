//! Sound that was already queued when the right to send it ended.
//!
//! The grants are real current Store reads of a confirmed move, and Core's own
//! collector and queue decide what is played. The movement facts, negotiation
//! and transport are controlled; no physical packet is claimed.
use super::*;
use rvoip_core::{
    identity::{AuthenticatedPrincipal, AuthenticationMethod, IdentityAssurance},
    ids::{
        ConnectionId, ConversationId, DeviceId, EndpointId, IdentityId, ParticipantId, SessionId,
        StreamId,
    },
    participant::{ParticipantKind, ParticipantRole},
    relationships::{
        ConnectionBinding, EndpointBinding, IdentityBinding, Membership, SessionAppearance,
    },
    staged_streams::{test_support::ControlledAudioScene, *},
    stream::{MediaFrame, StreamKind},
    stream_lifecycle::*,
    Transport,
};
use std::{
    collections::{BTreeMap, BTreeSet},
    future::Future,
    panic::AssertUnwindSafe,
    sync::Mutex,
    time::{Duration, Instant},
};
use tokio_util::sync::CancellationToken;

async fn caught<F: Future>(future: F) -> std::thread::Result<F::Output> {
    let mut future = std::pin::pin!(future);
    std::future::poll_fn(|cx| {
        match std::panic::catch_unwind(AssertUnwindSafe(|| future.as_mut().poll(cx))) {
            Ok(std::task::Poll::Pending) => std::task::Poll::Pending,
            Ok(std::task::Poll::Ready(value)) => std::task::Poll::Ready(Ok(value)),
            Err(error) => std::task::Poll::Ready(Err(error)),
        }
    })
    .await
}
struct Cleanup;
#[async_trait::async_trait]
impl MediaPortCleanup for Cleanup {
    async fn close(&self) -> ControlResult<()> {
        Ok(())
    }
}
#[derive(Default)]
struct Adapter(Mutex<Option<AdapterMediaPort>>);
#[async_trait::async_trait]
impl StagedMediaAdapter for Adapter {
    async fn prepare(
        &self,
        ports: Vec<PortPreparation>,
        _: tokio::time::Instant,
        _: CancellationToken,
    ) -> ControlResult<()> {
        for p in ports {
            if p.is_new {
                p.port.install_cleanup(Arc::new(Cleanup))?;
                p.port
                    .observe_ready(&p.port.binding().negotiated.format, true, true, Some(0))?;
            }
            *self.0.lock().unwrap() = Some(p.port);
        }
        Ok(())
    }
}
fn principal(identity: &str) -> AuthenticatedPrincipal {
    AuthenticatedPrincipal {
        subject: identity.into(),
        tenant: Some("queued-sound".into()),
        issuer: Some("queued-sound".into()),
        scopes: vec![],
        expires_at: Some(chrono::Utc::now() + chrono::Duration::minutes(5)),
        method: AuthenticationMethod::Bearer,
        assurance: IdentityAssurance::Anonymous,
    }
}
// Controlled Core relationship objects are derived from exact current Store
// identity/session/participant/generation facts, not used as Store permission.
fn owner(view: &crate::PeerConnectionProjection) -> MediaOwner {
    let c = &view.connection;
    assert_eq!(
        c.membership_epoch, 1,
        "component supports this actual fixture epoch only"
    );
    assert!((1..=2).contains(&c.generation));
    let identity = &view.session.actor.identity_id;
    let now = chrono::Utc::now();
    let binding = IdentityBinding::from_authenticated(
        &principal(identity),
        IdentityId::from_string(identity),
        now,
    )
    .unwrap();
    let member = Membership::admit(
        binding.clone(),
        ConversationId::from_string(&c.conversation_id),
        ParticipantId::from_string(&c.participant_id),
        ParticipantKind::Human,
        ParticipantRole::Agent,
    )
    .unwrap();
    let presence =
        SessionAppearance::admit(&member, SessionId::from_string(&c.session_id), None).unwrap();
    let mut endpoint = EndpointBinding::provision(
        binding.clone(),
        EndpointId::from_string(&c.endpoint_id),
        DeviceId::from_string(&view.device_id),
        Transport::Quic,
        view.endpoint_address.clone(),
    )
    .unwrap();
    endpoint
        .verify(&binding, "controlled-component-endpoint".into(), now)
        .unwrap();
    let runtime = ConnectionId::from_string(&view.runtime_connection_id);
    let mut connection = ConnectionBinding::prepare(
        &member,
        &presence,
        &endpoint,
        if c.generation == 1 {
            runtime.clone()
        } else {
            ConnectionId::from_string("component-original-before-replacement")
        },
    )
    .unwrap();
    connection
        .observe_ready(&member, &presence, &endpoint, 1)
        .unwrap();
    connection.activate(&member, &presence, &endpoint).unwrap();
    if c.generation == 2 {
        let mut candidate = connection
            .replacement(&member, &presence, &endpoint, runtime)
            .unwrap();
        candidate
            .observe_ready(&member, &presence, &endpoint, 2)
            .unwrap();
        connection
            .commit_replacement(&mut candidate, &member, &presence, &endpoint)
            .unwrap();
        connection = candidate;
    }
    let capability = MediaCapability {
        medium: Medium::Audio,
        formats: vec![MediaFormat::Encoded {
            name: "pcmu".into(),
            clock_rate_hz: 8000,
            channels: 1,
            fmtp: None,
        }],
    };
    let profile = EndpointMediaCapabilities {
        send: vec![capability.clone()],
        receive: vec![capability],
        max_streams: 1,
        renegotiation: true,
    };
    MediaOwner {
        actor: member.clone(),
        member,
        presence,
        endpoint,
        connection,
        may_control: true,
        send_media: [Medium::Audio].into_iter().collect(),
        receive_media: [Medium::Audio].into_iter().collect(),
        local: profile.clone(),
        remote: profile,
        may_route_source: true,
    }
}
struct Epoch(crate::NativeMediaSnapshotEpoch);
impl PacketEpoch for Epoch {
    fn current(&self) -> bool {
        self.0.current()
    }
}
struct Lease {
    owner: MediaOwner,
    read: crate::NativeMediaRead,
}
impl MediaAuthorityLease for Lease {
    fn authority(&self) -> &MediaOwner {
        &self.owner
    }
    fn packet_epoch(&self) -> Option<Arc<dyn PacketEpoch>> {
        self.read
            .packet_epoch()
            .map(|e| Arc::new(Epoch(e)) as Arc<dyn PacketEpoch>)
    }
    fn expires_at(&self) -> Option<chrono::DateTime<chrono::Utc>> {
        chrono::DateTime::from_timestamp(self.read.expires_at(), 0)
    }
}
/// Each connection sends under its own current read. The listener receives
/// under the current read of exactly this pair.
struct Policy {
    speaker: ConnectionId,
    owners: BTreeMap<ConnectionId, MediaOwner>,
    own: BTreeMap<ConnectionId, crate::NativeMediaSnapshot>,
    pair: crate::NativeMediaSnapshot,
}
impl MediaPolicy for Policy {
    fn current(&self, scope: &MediaScope<'_>) -> ControlResult<Box<dyn MediaAuthorityLease>> {
        let owner = self
            .owners
            .get(scope.connection)
            .ok_or(StreamControlError::Authority)?;
        let snapshot = match scope.purpose {
            MediaPurpose::Publish | MediaPurpose::Control => &self.own[scope.connection],
            MediaPurpose::Receive { source }
                if source.connection == self.speaker && *scope.connection != self.speaker =>
            {
                &self.pair
            }
            _ => return Err(StreamControlError::Authority),
        };
        let read = snapshot.admit().map_err(|e| {
            if e.code == "authority-busy" {
                StreamControlError::NotReady
            } else {
                StreamControlError::Authority
            }
        })?;
        if !read.current() || read.target().runtime_connection_id != scope.connection.as_str() {
            return Err(StreamControlError::Authority);
        }
        Ok(Box::new(Lease {
            owner: owner.clone(),
            read,
        }))
    }
    fn current_queued(
        &self,
        scope: &MediaScope<'_>,
    ) -> ControlResult<Box<dyn MediaAuthorityLease>> {
        self.current(scope)
    }
}

fn snapshot(
    store: &Arc<crate::Store>,
    target: &Arc<NativeMediaOrigin>,
    source: Option<&Arc<NativeMediaOrigin>>,
) -> crate::NativeMediaSnapshot {
    let weak = Arc::downgrade(store);
    let (to, from) = (target.clone(), source.cloned());
    store
        .register_native_media_snapshot_for(target, source.map(AsRef::as_ref), move || {
            weak.upgrade()
                .ok_or_else(connect_protocol::Error::forbidden)?
                .try_native_media_read(&to, from.as_deref())
        })
        .unwrap()
}

/// A watcher may briefly own the metadata. Only that contention is retried.
fn admit(snapshot: &crate::NativeMediaSnapshot) -> crate::NativeMediaRead {
    let cutoff = Instant::now() + Duration::from_secs(2);
    loop {
        match snapshot.admit() {
            Ok(read) => return read,
            Err(e) if e.code == "authority-busy" && Instant::now() < cutoff => {
                std::thread::yield_now()
            }
            Err(e) => panic!("sound setup refused: {e}"),
        }
    }
}

fn publish(adapter: &Adapter, snapshot: &crate::NativeMediaSnapshot, timestamp: u32) {
    let read = admit(snapshot);
    let epoch = read
        .packet_epoch()
        .expect("clock source must be a real published interval");
    let source_clock = rvoip_core::stream::MediaSourceClock {
        source_id: 1,
        generation: read.target().connection.generation,
        anchor: None,
        supported: true,
        rtp_offset: 0,
        is_current: Arc::new(move || epoch.current()),
    };
    drop(read);
    let port = adapter.0.lock().unwrap().as_ref().unwrap().clone();
    port.try_publish(&MediaFrame {
        stream_id: port.binding().transport_id.clone(),
        kind: StreamKind::Audio,
        payload: vec![0xd5; 160].into(),
        timestamp_rtp: timestamp,
        source_clock: Some(source_clock),
        captured_at: chrono::Utc::now(),
        payload_type: Some(0),
    })
    .unwrap();
}
/// The size of the frame that is actually handed to the listener's device.
async fn heard(output: &mut tokio::sync::mpsc::Receiver<QueuedMedia>) -> Option<usize> {
    let mut size = None;
    if let Ok(queued) = output.try_recv() {
        queued
            .deliver(|frame| {
                size = Some(frame.payload.len());
                async { Ok(()) }
            })
            .await
            .unwrap();
    }
    size
}
struct Heard {
    first: Option<usize>,
    queued: Option<usize>,
    age: Duration,
}

/// Play one frame, queue a second, then let `end` run before the second is
/// collected and delivered.
async fn play<F, Fut>(
    store: &Arc<crate::Store>,
    speaker: &Arc<NativeMediaOrigin>,
    listener: &Arc<NativeMediaOrigin>,
    end: F,
) -> Heard
where
    F: FnOnce(Arc<StreamController>) -> Fut,
    Fut: Future<Output = ()>,
{
    // Read directly first, so that a refused setup names its own reason.
    for (target, source) in [(speaker, None), (listener, None), (listener, Some(speaker))] {
        let read = store.try_native_media_read(target, source.map(AsRef::as_ref));
        read.expect("sound setup");
    }
    let speaks = snapshot(store, speaker, None);
    let listens = snapshot(store, listener, None);
    let pair = snapshot(store, listener, Some(speaker));
    let mut watcher = store.start_media_authorization_watcher().unwrap();
    let mut scene = None;
    let mut controllers: Vec<Arc<StreamController>> = Vec::new();
    let mut outputs = Vec::new();
    let work = caught(async {
        assert!(admit(&pair).permits_subscriptions());
        let views = [&speaks, &listens].map(|s| admit(s).target().clone());
        let ids = [speaker, listener].map(|o| ConnectionId::from_string(o.runtime_connection_id()));
        let conversation = ConversationId::from_string(speaker.conversation_id());
        let session = SessionId::from_string(speaker.session_id());
        let policy = Arc::new(Policy {
            speaker: ids[0].clone(),
            owners: ids.iter().cloned().zip(views.iter().map(owner)).collect(),
            own: ids
                .iter()
                .cloned()
                .zip([speaks.clone(), listens.clone()])
                .collect(),
            pair: pair.clone(),
        });
        let scene = scene.insert(ControlledAudioScene::new(
            conversation.clone(),
            session.clone(),
            policy.clone(),
        ));
        let handles = Arc::new(StreamHandleAllocator::default());
        let limit = || tokio::time::Instant::now() + Duration::from_secs(2);
        let mut adapters = Vec::new();
        for (id, view) in ids.iter().zip(&views) {
            let adapter = Arc::new(Adapter::default());
            let controller = StreamController::new(
                conversation.clone(),
                session.clone(),
                id.clone(),
                principal(&view.session.actor.identity_id),
                policy.clone(),
                adapter.clone(),
                handles.clone(),
                2,
            )
            .unwrap();
            controllers.push(controller.clone());
            controller
                .change(
                    controller.revision(),
                    &[DesiredStream {
                        logical_id: StreamId::from_string("audio"),
                        medium: Medium::Audio,
                        direction: StreamDirection::Both,
                    }],
                    &BTreeSet::new(),
                    limit(),
                    CancellationToken::new(),
                )
                .await
                .unwrap();
            scene.attach(controller, limit()).await.unwrap();
            let port = adapter.0.lock().unwrap().as_ref().unwrap().clone();
            outputs.push(port.take_egress().unwrap());
            adapters.push(adapter);
        }
        scene
            .change_subscriptions(
                &ids[1],
                controllers[1].revision(),
                audio_subscriptions::AudioSubscriptionChange::Subscribe(vec![
                    audio_subscriptions::AudioSubscription::Connection(ids[0].clone()),
                ]),
                limit(),
            )
            .await
            .unwrap();
        publish(&adapters[0], &speaks, 0);
        scene.tick();
        let first = heard(&mut outputs[1]).await;
        // The second frame is accepted under a right that is still current.
        let queued = Instant::now();
        publish(&adapters[0], &speaks, 160);
        end(controllers[0].clone()).await;
        scene.tick();
        Heard {
            first,
            queued: heard(&mut outputs[1]).await,
            age: queued.elapsed(),
        }
    })
    .await;
    // Every owner is joined before a failed expectation can unwind.
    drop(scene);
    outputs.clear();
    let mut clean = true;
    for controller in &controllers {
        let limit = tokio::time::Instant::now() + Duration::from_secs(2);
        clean &= matches!(caught(controller.shutdown(limit)).await, Ok(0));
    }
    controllers.clear();
    let watched = watcher.shutdown();
    match work {
        Err(error) => std::panic::resume_unwind(error),
        Ok(heard) => {
            assert!(clean, "Core did not shut down");
            watched.unwrap();
            // An expired frame would be dropped for its age instead.
            assert!(heard.age < Duration::from_millis(200), "{:?}", heard.age);
            assert_eq!(heard.first, Some(160), "no sound before the change");
            heard
        }
    }
}

/// A call of three people whose first member moves to a new device.
struct Call {
    scene: Scene,
    third: Arc<NativeMediaOrigin>,
    _offers: Vec<crate::SessionOfferLease>,
}
impl Call {
    async fn new() -> Self {
        let mut f = Fixture::new();
        // Everyone in this call may hear the others.
        for actor in 0..3 {
            let identity = f.store.revalidate(&f.keys[actor]).unwrap().identity_id;
            f.keys[actor] = f
                .store
                .issue(&identity, listener(), crate::now() + 600)
                .unwrap()
                .id;
        }
        f.store.load_runtime_memberships().unwrap();
        f.store.endpoint_directory().unwrap();
        // Signed Session offers, as in the service.
        let mut offers = Vec::new();
        for actor in 0..3 {
            let request = f.native_request_for(actor, 600, &format!("call-{actor}"));
            offers.push(f.signed_consultation_offer(actor, &request).await);
        }
        let [source, retained, third] = [0, 1, 2].map(|n: usize| offers[n].origin().clone());
        f.engage_session();
        let endpoint = endpoint(&f, vec!["audio".into()], "replacement");
        let controller = key(&f);
        let scene = Scene::from_parts(
            f,
            source,
            retained,
            listener(),
            (controller, endpoint, "move-speaking-device".into()),
            1,
        );
        Self {
            scene,
            third,
            _offers: offers,
        }
    }
}

#[derive(Clone, Copy, Debug)]
enum End {
    Nothing,
    Credential,
    Device,
    Binding,
}

#[tokio::test(flavor = "current_thread")]
async fn sound_queued_by_the_new_device_is_dropped_when_its_access_ends() {
    for end in [End::Nothing, End::Credential, End::Device, End::Binding] {
        let mut call = Call::new().await;
        let scene = &mut call.scene;
        let draft = Move::accepted_after_handoff(scene).await;
        let _writer = draft.db.clone();
        let origin = draft.origin.clone();
        origin
            .confirm_runtime_successor(draft.commit().await)
            .unwrap();
        let credential = scene.request.credentials[0].clone();
        let device = scene.request.device.id.clone();
        let (admin_key, retained) = (scene.f.admin.clone(), scene.retained.clone());
        let store = Arc::new(call.scene.f.store);
        let owner = store.clone();
        let heard = play(&store, &origin, &retained, |speaker| async move {
            match end {
                End::Nothing => {}
                End::Credential => {
                    let admin = owner.revalidate(&admin_key).unwrap();
                    owner.revoke(&admin, &credential).unwrap();
                }
                End::Device => {
                    owner
                        .execute_provisioning(
                            &admin_key,
                            ProvisioningCommand::RevokeDevice {
                                operation_id: "revoke-new-device".into(),
                                device_id: device,
                                expected_revision: 0,
                            },
                        )
                        .unwrap();
                }
                End::Binding => {
                    speaker
                        .set_media_gate(
                            speaker.revision(),
                            &[StreamId::from_string("audio")].into_iter().collect(),
                            StreamGateAction::Mute,
                            tokio::time::Instant::now() + Duration::from_secs(2),
                        )
                        .await
                        .unwrap();
                }
            }
        })
        .await;
        let expected = matches!(end, End::Nothing).then_some(160);
        assert_eq!(heard.queued, expected, "{end:?}");
    }
}

/// The last step is refused after its result was written. The two people who
/// are not moving keep the sound that was queued between them.
#[tokio::test(flavor = "current_thread")]
async fn a_refused_last_step_keeps_the_sound_of_the_other_pair() {
    let Call {
        mut scene,
        third,
        _offers,
    } = Call::new().await;
    let mut draft = Move::accepted_after_handoff(&mut scene).await;
    let _writer = draft.db.clone();
    let origin = draft.origin.clone();
    draft.body["endpoint_id"] = json!("other");
    let retained = scene.retained.clone();
    let store = Arc::new(scene.f.store);
    let heard = play(&store, &retained, &third, |_| async {
        let refused = origin.confirm_runtime_successor(draft.commit().await);
        assert!(refused.is_err());
        assert!(store.try_native_media_read(&origin, None).is_err());
    })
    .await;
    assert_eq!(heard.queued, Some(160));
}

/// The device that left no longer decides anything about the one that stayed.
#[tokio::test(flavor = "current_thread")]
async fn revoking_the_old_device_leaves_the_new_one_in_the_call() {
    let mut call = Call::new().await;
    let scene = &mut call.scene;
    let draft = Move::accepted_after_handoff(scene).await;
    let _writer = draft.db.clone();
    let origin = draft.origin.clone();
    origin
        .confirm_runtime_successor(draft.commit().await)
        .unwrap();
    let store = &scene.f.store;
    scene.revoke(&scene.f.keys[0]);
    assert!(store.try_native_media_read(&scene.source, None).is_err());
    assert_eq!(origin.runtime_successor_current(), Some(true));
    for (target, source) in [
        (&origin, None),
        (&origin, Some(&scene.retained)),
        (&scene.retained, Some(&origin)),
    ] {
        let read = store.try_native_media_read(target, source.map(AsRef::as_ref));
        assert!(read.unwrap().current());
    }
}
