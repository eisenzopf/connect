use super::*;
use crate::session_runtime::durable_sink::OperationKey;
use connect_protocol::native_streams::CodecBinding;
use connect_store::NativeReadyObservation;
use tokio_util::sync::CancellationToken;

pub(super) fn observation(open: &Open) -> NativeReadyObservation {
    let actor = open.request.source.offer().unwrap();
    NativeReadyObservation {
        private_consultation: None,
        handoff_preparation: false,
        conversation_id: open.request.source.conversation_id.clone(),
        session_id: open.request.source.session_id.clone(),
        runtime_connection_id: "runtime-1".into(),
        participant_id: actor.actor_participant_id.clone(),
        membership_epoch: actor.actor_epoch,
        endpoint_id: "endpoint-1".into(),
        device_id: "device-1".into(),
        generation: 1,
        stream_revision: 2,
        participant_revision: 4,
        streams: vec!["mic".into()],
    }
}

pub(super) fn bindings() -> Vec<CodecBinding> {
    vec![CodecBinding {
        stream_id: "mic".into(),
        medium: "audio".into(),
        direction: "sendrecv".into(),
        codec: serde_json::json!({"name":"opus","params":{}}),
        stream_local_id: 3,
        stream_generation: 1,
        connection_generation: 1,
    }]
}

pub(super) fn register(open: &Open) -> Registered {
    register_for(open, "tnt")
}

pub(super) fn register_for(open: &Open, tenant: &str) -> Registered {
    let request = &open.request;
    let key = OperationKey {
        tenant: tenant.into(),
        owner: request.identity.clone(),
        operation: request.operation.clone(),
        keys: crate::session_runtime::durable_sink::DurableKeys {
            tenant: request.owner.tenant().get(),
            principal: request.owner.get(),
        },
    };
    Operations::default()
        .register(key, open, CancellationToken::new())
        .unwrap()
}

pub(super) fn claim(db: &durable::Durable, open: &Open) {
    let (handle, effect) = open.begun().unwrap();
    let dispatch = db.claim_offer(handle, effect).unwrap();
    assert_eq!(dispatch.source(), &open.request.source);
    assert_eq!(dispatch.owner(), open.request.owner);
    assert_eq!(dispatch.record_id(), db.ids().encode(open.op()));
    assert!(db.claim_offer(handle, effect).is_err());
}

pub(super) async fn activate(db: &durable::Durable, open: &Open) -> Registered {
    let active = register(open);
    assert!(open.begun().is_err());
    assert!(active.committing().is_err());
    let receipt = open.begin().wait().await.unwrap();
    assert_eq!(
        receipt.cost.data_statements(),
        1,
        "private attempt has no delivery"
    );
    eprintln!(
        "offer begin data statements={}",
        receipt.cost.data_statements()
    );
    claim(db, open);
    active.committing().unwrap();
    active
}

pub(super) struct Fixture {
    pub(super) world: TestStore,
    pub(super) request: Admission,
    pub(super) db: Arc<durable::Durable>,
    pub(super) rt: tokio::runtime::Runtime,
    pub(super) installation: Arc<connect_store::InstallationOwnership>,
    pub(super) _dir: tempfile::TempDir,
}

impl Fixture {
    pub(super) fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("offers.sqlite");
        let (world, installation) = TestStore::create_for_restart(&path);
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let db = Arc::new(durable::Durable::open(&path, durable_open::test_config(1)).unwrap());
        let request = rt.block_on(setup_on_writer(&world, &db));
        Self {
            world,
            request,
            db,
            rt,
            installation,
            _dir: dir,
        }
    }
    pub(super) fn open(&self, name: &str) -> Open {
        let mut request = self.request.clone();
        request.operation = name.into();
        let Reservation::New(open) = self
            .rt
            .block_on(request.reserve(&self.db, self.world.store.clone()))
            .unwrap()
            .value
        else {
            panic!("expected new offer")
        };
        open
    }
    pub(super) fn row(&self, name: &str) -> durable::OperationRecord {
        durable_open::test_stored(&self.db, &self.rt, name)
    }
    pub(super) fn settle(&self, open: &Open, outcome: OfferOutcome) -> durable::OperationRecord {
        self.rt
            .block_on(
                open.settle(self.world.store.clone(), outcome)
                    .unwrap()
                    .wait(),
            )
            .unwrap()
            .value
    }
}

#[test]
fn only_the_issued_connection_and_negotiated_streams_can_complete_the_offer() {
    let fixture = Fixture::new();
    let f = &fixture;
    let cursor = f.world.cursor();
    let open = f.open("ready");
    let journal = f.world.store.clone();
    let ready = observation(&open);
    let good = bindings();
    let check = |r: &NativeReadyObservation, b: &[CodecBinding]| open.ready(journal.clone(), r, b);
    assert!(check(&ready, &good).is_err());
    assert!(open
        .settle(journal.clone(), OfferOutcome::Completed)
        .is_err());
    let active = f.rt.block_on(activate(&f.db, &open));
    let changes: &[fn(&mut NativeReadyObservation)] = &[
        |v| v.runtime_connection_id.push('x'),
        |v| v.endpoint_id.push('x'),
        |v| v.device_id.push('x'),
        |v| v.conversation_id.push('x'),
        |v| v.session_id.push('x'),
        |v| v.participant_id.push('x'),
        |v| v.membership_epoch += 1,
        |v| v.generation += 1,
        |v| v.stream_revision = 0,
        |v| v.participant_revision = 0,
        |v| v.handoff_preparation = true,
        |v| v.private_consultation = Some("private".into()),
        |v| v.streams.clear(),
        |v| v.streams.push("mic".into()),
        |v| v.streams[0] = "other".into(),
    ];
    for change in changes {
        let mut invalid = ready.clone();
        change(&mut invalid);
        assert!(check(&invalid, &good).is_err());
    }
    let changes: &[fn(&mut CodecBinding)] = &[
        |b| b.stream_id.push('x'),
        |b| b.medium = "video".into(),
        |b| b.connection_generation += 1,
        |b| b.stream_generation = 0,
        |b| b.stream_local_id = 0,
    ];
    for change in changes {
        let mut invalid = bindings();
        change(&mut invalid[0]);
        assert!(check(&ready, &invalid).is_err());
    }
    assert_eq!(
        f.row("ready").status().unwrap(),
        durable::Status::Committing
    );
    assert_eq!(f.world.operation_events(&cursor).len(), 1);
    open.attempt
        .lose_finish
        .store(true, std::sync::atomic::Ordering::Release);
    let confirmed =
        f.rt.block_on(check(&ready, &good).unwrap().wait())
            .unwrap()
            .value;
    assert_eq!(confirmed, f.row("ready"));
    let mut altered = confirmed.clone();
    altered.revision += 1;
    assert!(active.publish(altered).is_err());
    active.publish(confirmed).unwrap();
    assert!(check(&ready, &good).is_err());
    assert_eq!(f.world.operation_events(&cursor).len(), 2);
}

#[test]
fn isolated_readiness_binds_the_exact_consultation_or_handoff_not_just_the_slot() {
    let fixture = Fixture::new();
    let open = fixture.open("isolated-ready");
    let mut admitted = fixture.request.clone();
    let mut ready = observation(&open);
    admitted.ready.as_mut().unwrap().private_consultation = Some("consult-a".into());
    assert!(!admitted.matches_ready(&ready));
    ready.private_consultation = Some("consult-b".into());
    assert!(!admitted.matches_ready(&ready));
    ready.private_consultation = Some("consult-a".into());
    assert!(admitted.matches_ready(&ready));
    ready.handoff_preparation = true;
    assert!(!admitted.matches_ready(&ready));
    admitted.ready.as_mut().unwrap().private_consultation = None;
    admitted.ready.as_mut().unwrap().handoff_preparation = true;
    assert!(!admitted.matches_ready(&ready));
    ready.private_consultation = None;
    assert!(admitted.matches_ready(&ready));
    ready.handoff_preparation = false;
    assert!(!admitted.matches_ready(&ready));
}
