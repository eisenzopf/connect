//! Store admission only. Two controlled observations establish the origins.
//! The separate lifecycle publication comes from the Session owner in production.
use super::*;
use crate::{NativeMediaOrigin, RuntimeController, RuntimeReplacement};
use connect_protocol::transitions::{TransitionCommand, TransitionIntent};

struct Pair {
    room: Room,
    origins: [Arc<NativeMediaOrigin>; 2],
}

impl Pair {
    fn accepted() -> Self {
        let room = open_room(RoomKind::Movement, EndpointTransport::Quic);
        let f = &room.f;
        let mut retained = f.native_request_for(1, 600, "retained");
        let PeerCommand::NativeConnectionOffer(offer) = &mut retained.command else {
            panic!("expected an offer")
        };
        offer.expected_revision = None;
        offer.offer["streams_offered"][0]["codec_preferences"] = json!(["g.711-mu", "opus"]);
        let origins = [(0, &room.request), (1, &retained)].map(|(actor, request)| {
            native_wire::offer_statements::complete_offer(f, actor, request, &mut |_| {}).1
        });
        Self { room, origins }
    }

    fn publish(&self, state: &str, revision: u64, reconnect_deadline: Option<i64>) {
        let f = &self.room.f;
        let proof = f
            .store
            .admit_runtime_session(&f.keys[0], &self.room.invite, None)
            .unwrap();
        let mut roster = self
            .room
            .owner
            .lock()
            .unwrap()
            .projection(&proof, crate::now())
            .unwrap();
        assert_eq!(roster.session.state, "accepted");
        assert_eq!(roster.members.len(), 2);
        assert!(roster.members.iter().all(|m| m.state == "present"));
        // Preserve both original appearances to isolate the engagement
        // check, including during a terminal publication before cleanup.
        roster.session.state = state.into();
        roster.session.revision = revision;
        roster.reconnect_deadline = reconnect_deadline;
        if state == "ended" {
            roster.session.ended_reason = Some("completed".into());
        }
        f.store.publish_runtime_roster(roster).unwrap();
    }
}

impl Pair {
    /// The two live origins as the installed Session owner presents them, and
    /// the public command which names them.
    fn controller(&self, endpoint: &str) -> (RuntimeController, TransitionCommand) {
        let f = &self.room.f;
        let metadata = f.store.credential_metadata(&f.keys[0]).unwrap();
        let controller = RuntimeController {
            source: self.origins[0].clone().into(),
            retained: self.origins[1].clone().into(),
            target: f
                .store
                .endpoint_directory()
                .unwrap()
                .verified(endpoint)
                .unwrap(),
            candidate: None,
            tenant: metadata.tenant_id.clone(),
            durable_keys: metadata.durable_keys.unwrap(),
            initiator: metadata.actor.identity_id.clone(),
            retained_owner: f.store.revalidate(&f.keys[1]).unwrap().identity_id,
        };
        let command = TransitionCommand {
            operation_id: "move".into(),
            conversation_id: f.cid.clone(),
            session_id: self.room.invite.session_id.clone(),
            connection_id: Some(controller.source.connection_id().into()),
            expected_revision: 1,
            intent: TransitionIntent::Replace {
                endpoint_id: Some(endpoint.into()),
                candidate_connid: None,
                retained_connid: controller.retained.connection_id().into(),
                video: None,
            },
            payload_extensions: Default::default(),
        };
        (controller, command)
    }
}

impl Fixture {
    // The writer, live Rust roster and both observed offers precede the
    // replacement command owner. This interval must not admit standalone work.
    pub(in crate::connection_control::tests) fn pending_replacement_pair(
    ) -> (Arc<Self>, TransitionCommand, [Arc<NativeMediaOrigin>; 2]) {
        let pair = Pair::accepted();
        pair.publish("ready", 2, None);
        pair.publish("active", 3, None);
        let f = pair.room.f;
        let command = TransitionCommand {
            operation_id: "move-native-endpoint".into(),
            conversation_id: f.cid.clone(),
            session_id: pair.room.invite.session_id,
            connection_id: Some(pair.origins[0].connection_id().into()),
            // Only the second participant's Accept changed the topology.
            expected_revision: 1,
            intent: TransitionIntent::Replace {
                endpoint_id: Some(f.replacement_endpoint()),
                candidate_connid: None,
                retained_connid: pair.origins[1].connection_id().into(),
                video: None,
            },
            payload_extensions: Default::default(),
        };
        (f, command, pair.origins)
    }

    fn replacement_endpoint(&self) -> String {
        let identity_id = self.store.revalidate(&self.keys[0]).unwrap().identity_id;
        let ProvisioningOutcome::Endpoint {
            endpoint_id,
            revision,
            ..
        } = self
            .store
            .execute_provisioning(
                &self.admin,
                ProvisioningCommand::Endpoint {
                    operation_id: "provision-replacement".into(),
                    identity_id,
                    device: DeviceSpec {
                        id: "device-replacement".into(),
                        kind: "desktop".into(),
                        platform: "isolated-store-fixture".into(),
                    },
                    transport: EndpointTransport::Quic,
                    address: "quic://localhost:4555".into(),
                    capabilities: vec!["audio".into()],
                    secret_ref: None,
                },
            )
            .unwrap()
        else {
            panic!("expected an endpoint")
        };
        self.store
            .execute_provisioning(
                &self.admin,
                ProvisioningCommand::VerifyEndpoint {
                    operation_id: "verify-replacement".into(),
                    endpoint_id: endpoint_id.clone(),
                    expected_revision: revision,
                    evidence_ref: "controlled-store-fixture".into(),
                },
            )
            .unwrap();
        endpoint_id
    }
}

#[test]
fn only_active_engagement_admits_a_new_signed_or_http_move_and_replay_stays_separate() {
    let pair = Pair::accepted();
    let f = &pair.room.f;
    let store = &f.store;
    let metadata = store.credential_metadata(&f.keys[0]).unwrap();
    let actor = &metadata.actor;
    let endpoint = f.replacement_endpoint();
    let (controller, command) = pair.controller(&endpoint);
    let request = PeerAuthorityRequest {
        command: PeerCommand::Transition(command.clone()),
        ..pair.room.request.clone()
    };
    let wait = || AuthorityWait::new(Duration::from_secs(1));
    let signed = || store.admit_runtime_controller_peer(&request, &wait(), &controller);
    let http = || store.runtime_controller_membership(actor, &command, &controller);
    // The Store path pins this same generation for standalone or linked
    // handoff before reserving capacity on either transport.
    let movement = |cid: &str| {
        let connection = store.connection().unwrap();
        crate::runtime_membership::adapters::movement(&connection, cid, &command.session_id)
    };
    let refused = || {
        assert!(matches!(movement(&f.cid), Err(e) if e.code == "forbidden"));
        assert!(matches!(signed(), Err(e) if e.code == "forbidden"));
        assert!(matches!(http(), Err(e) if e.code == "forbidden"));
    };
    let counts = || ["journal", "operations", "connections"].map(|t| f.count(t));
    let before = counts();
    refused();
    pair.publish("ready", 2, None);
    refused();
    pair.publish("active", 3, None);
    let handoff = movement(&f.cid).unwrap();
    assert!(handoff.current());
    assert!(matches!(movement("other"), Err(e) if e.code == "forbidden"));
    let proof = signed().unwrap();
    let membership = http().unwrap();
    assert_eq!(proof.controller_record(&f.keys[0], &command).unwrap(), None);
    assert!(proof.current() && membership.current());
    // Last loss enters grace even while the previous public status says
    // active. An elapsed deadline cannot authorize a new move either.
    let now = chrono::Utc::now().timestamp_millis();
    // Simulate a target waiter armed just before grace. A later waiter
    // must also see the same withdrawal, even after a same-epoch rejoin.
    use std::future::Future;
    let mut pending = std::pin::pin!(membership.invalidated());
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    assert!(pending.as_mut().poll(&mut cx).is_pending());
    pair.publish("active", 4, Some(now + 30_000));
    assert!(pending.as_mut().poll(&mut cx).is_ready());
    assert!(!proof.current() && !membership.current() && !handoff.current());
    refused();
    pair.publish("active", 5, None);
    assert!(signed().unwrap().current() && http().unwrap().current());
    assert!(!proof.current() && !membership.current() && !handoff.current());
    assert!(std::pin::pin!(membership.invalidated())
        .poll(&mut cx)
        .is_ready());
    drop(proof);
    pair.publish("active", 6, Some(now - 1));
    refused();
    pair.publish("ended", 7, None);
    refused();

    // A retained original can still be observed under the exact epoch.
    let original = RuntimeReplacement {
        tenant: controller.tenant.clone(),
        owner: actor.identity_id.clone(),
        durable_keys: controller.durable_keys,
        operation: command.operation_id.clone(),
        record: "historical".into(),
        conversation: command.conversation_id.clone(),
        session: command.session_id.clone(),
        source: controller.source.connection_id().into(),
        retained: controller.retained.connection_id().into(),
        candidate: None,
        participant: controller.source.participant_id().into(),
        epoch: controller.source.membership_epoch(),
        initiator: controller.initiator.clone(),
        retained_owner: controller.retained_owner.clone(),
        target: None,
    };
    let replay = store
        .admit_runtime_replay_peer(&request, &wait(), &original)
        .unwrap();
    assert_eq!(
        replay.controller_record(&f.keys[0], &command).unwrap(),
        Some("historical")
    );
    let replay = store
        .admit_runtime_replay(&f.keys[0], actor.expires_at, &command, &original, &wait())
        .unwrap();
    assert_eq!(replay.replacement_record(), "historical");
    assert_eq!(counts(), before);
}

#[test]
fn replacement_preparation_refuses_swapped_foreign_and_revoked_physical_origins_despite_valid_control(
) {
    for denied in ["swapped", "foreign", "source-revoked", "remote-revoked"] {
        let pair = Pair::accepted();
        pair.publish("ready", 2, None);
        pair.publish("active", 3, None);
        let f = &pair.room.f;
        // The controller has its own credential, so losing one of the two
        // physical peers never takes away its right to ask.
        let owner = f.store.revalidate(&f.keys[0]).unwrap();
        let controller_key = f
            .store
            .issue(&owner.identity_id, owner.scope.clone(), crate::now() + 600)
            .unwrap()
            .id;
        let actor = f.store.revalidate(&controller_key).unwrap();
        let (mut controller, command) = pair.controller(&f.replacement_endpoint());
        let admitted = |c: &RuntimeController| {
            f.store
                .runtime_controller_membership(&actor, &command, c)
                .map(drop)
        };
        admitted(&controller).unwrap();
        let foreign = Pair::accepted();
        match denied {
            "swapped" => {
                let retained = controller.retained.device().unwrap().clone();
                controller.retained = controller.source.device().unwrap().clone().into();
                controller.source = retained.into();
                assert_eq!(admitted(&controller).unwrap_err().code, "forbidden");
            }
            "foreign" => {
                controller.source = foreign.origins[0].clone().into();
                assert_eq!(admitted(&controller).unwrap_err().code, "forbidden");
            }
            other => {
                let i = usize::from(other == "remote-revoked");
                f.revoke_key(&f.keys[i]);
                assert!(f.store.revalidate(&controller_key).is_ok());
                // Current controller metadata alone cannot replace either
                // physical peer's separately current signed media permission.
                assert!(admitted(&controller).is_ok());
                assert!(f
                    .store
                    .try_native_media_read(&pair.origins[i], None)
                    .is_err());
                assert!(f
                    .store
                    .try_native_media_read(&pair.origins[1 - i], None)
                    .is_ok());
                assert!(f
                    .store
                    .try_native_media_read(&pair.origins[1 - i], Some(&pair.origins[i]))
                    .is_err());
            }
        }
    }
}

#[test]
fn immutable_endpoint_intent_and_exact_replay_preserve_original_pcm_grant_until_real_revoke() {
    let pair = Pair::accepted();
    pair.publish("ready", 2, None);
    pair.publish("active", 3, None);
    let endpoint = pair.room.f.replacement_endpoint();
    let (controller, command) = pair.controller(&endpoint);
    let request = PeerAuthorityRequest {
        command: PeerCommand::Transition(command.clone()),
        ..pair.room.request.clone()
    };
    let origin = pair.origins[0].clone();
    let Pair { room, origins } = pair;
    let f = Arc::try_unwrap(room.f).ok().unwrap();
    let (admin, credential) = (f.admin.clone(), f.keys[0].clone());
    let actor = f.store.revalidate(&credential).unwrap().identity_id;
    let store = Arc::new(f.store);
    let (snapshot, mut watcher) = queued_capture::publication(&store, &origin);
    let io = queued_capture::current(&snapshot);
    assert!(io.target().offer["streams_offered"]
        .as_array()
        .unwrap()
        .iter()
        .any(|s| s["kind"] == "audio"));
    let stamp = io.snapshot_stamp().unwrap();
    let epoch = io.packet_epoch().unwrap();
    let admit = || {
        store
            .admit_runtime_controller_peer(
                &request,
                &AuthorityWait::new(Duration::from_millis(100)),
                &controller,
            )
            .unwrap()
    };
    let first = admit();
    assert_eq!(
        first.controller_record(&credential, &command).unwrap(),
        None
    );
    assert!(
        epoch.current(),
        "a replacement request revoked original queued PCM authority"
    );
    let old = snapshot.admit_original(stamp);
    // The same request again needs no SQLite writer.
    let external = rusqlite::Connection::open(store.path()).unwrap();
    external.execute_batch("BEGIN IMMEDIATE").unwrap();
    let replay = admit();
    external.execute_batch("ROLLBACK").unwrap();
    assert!(replay.current() && first.current());
    assert!(
        epoch.current() && old.as_ref().is_ok_and(|read| read.current()),
        "exact replay revoked original queued PCM authority"
    );
    drop((old, first, replay));
    let scope = crate::AuthorityScope::identity(&actor, crate::AuthorityMode::Write).unwrap();
    assert_eq!(
        store.try_acquire_authority(&[scope]).err().unwrap().code,
        "authority-busy"
    );
    assert!(!epoch.current());
    drop(io);
    // The real revocation takes the identity writer once the IO drained.
    store
        .revoke(&store.revalidate(&admin).unwrap(), &credential)
        .unwrap();
    assert!(snapshot.admit_original(stamp).is_err());
    assert!(!epoch.current());
    watcher.shutdown().unwrap();
    drop(origins);
}
