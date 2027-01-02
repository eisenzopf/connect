#![allow(clippy::unwrap_used)]
use super::*;
mod assistant_context;
mod consultation_attempts;
mod consultation_audiences;
mod consultation_groups;
mod consultation_joins;
mod consultation_owner;
mod consultation_presence;
mod consultation_reads;
mod consultation_returns;
mod consultation_sql_contention;
mod control_receipt;
mod credential_refresh_writer;
mod handoff_custody;
mod handoff_lifetimes;
mod handoff_order;
mod handoff_phone;
mod handoff_preparation;
mod handoff_reads;
mod handoff_roles;
mod handoff_sources;
mod movement_restart;
mod native_operation_writer;
mod observation_routes;
mod open_movements;
mod private_consultation;
mod private_provider;
mod private_route_undo;
mod replacement_sources;
mod sip_consultation;
mod telephone_route;
use crate::Scope;
use connect_protocol::{
    provisioning::*,
    session_control::{Action, Request},
    Limits, Operation,
};
type SignalHistory = std::sync::Arc<
    std::sync::Mutex<
        Vec<(
            String,
            Request,
            connect_protocol::membership::MemberView,
            connect_protocol::transitions::OperationRecord,
        )>,
    >,
>;
/// Read the published Rust Session projection through a Store connection
/// bound to its installation (the retired `sessions` row's owner).
fn runtime_session_on(
    c: &rusqlite::Connection,
    sid: &str,
) -> std::sync::Arc<crate::session_control::SessionProjection> {
    crate::runtime_membership::adapters::live(c, sid).unwrap()
}
/// Controlled provisioning evidence only: these fixtures exercise durable
/// intent, not a physical native or media proof. The installed owner holds
/// endpoints, so a row edit would change nothing and report no error.
fn verify_endpoint(store: &Store, admin: &str, endpoint: &str) {
    store
        .execute_provisioning(
            admin,
            ProvisioningCommand::VerifyEndpoint {
                operation_id: format!("verify-{endpoint}"),
                endpoint_id: endpoint.into(),
                expected_revision: 0,
                evidence_ref: "controlled-store-fixture".into(),
            },
        )
        .unwrap();
}

struct Restarted {
    _host: native_stream_authority::TaskSessionHost,
    store: Store,
    _dir: tempfile::TempDir,
}
struct Fixture {
    // Original offer leases, kept as the runtime keeps them, so a test can
    // retire one physical slot with the real cleanup observation.
    offers: std::sync::Mutex<Vec<crate::NativeOfferLease>>,
    signal_history: SignalHistory,
    signal_writer: Option<std::sync::Arc<connect_durable::Durable>>,
    packet_scope: Option<crate::PacketObserverScope>,
    // The installed test Session host's reader (Session commands run in the
    // Rust runtime host; Store routes them there).
    _session_host: Option<native_stream_authority::TaskSessionHost>,
    _dir: tempfile::TempDir,
    admin: String,
    store: Store,
    keys: Vec<String>,
    pids: Vec<String>,
    endpoints: Vec<String>,
    cid: String,
}
fn operation_state_on(
    c: &rusqlite::Connection,
    record: &str,
) -> connect_protocol::transitions::OperationState {
    let state: String = c
        .query_row(
            "SELECT state FROM private_execution_operations WHERE record_id=?1",
            [record],
            |row| row.get(0),
        )
        .unwrap();
    serde_json::from_value(json!(state)).unwrap()
}
/// Count the current records of one kind. The Session owner keeps most of them
/// in its journal, where the old table would always count zero.
fn stored(store: &Store, table: &str) -> u64 {
    let source = match table {
        "native_handoffs" => "issued_native_handoffs",
        "native_offer_operations" => "current_native_admissions",
        "native_stream_operations" => "current_native_stream_ops",
        "native_connection_lifetimes" => "current_native_lifetimes",
        "connections" => "current_native_connections",
        "connection_offers" => "current_native_offers",
        "native_data_messages" => "current_native_data_messages",
        "native_data_recipients" => "current_native_data_recipients",
        table => table,
    };
    let c = store.connection().unwrap();
    let rows = |table: &str| -> u64 {
        c.query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |r| r.get(0))
            .unwrap()
    };
    // Consultations, returns and handoffs each have their own merged view.
    // Every view repeats the rows of the old table, so count each id once.
    let distinct = |id: &str, views: [&str; 3]| -> u64 {
        let union = views
            .map(|view| format!("SELECT {id} FROM {view}"))
            .join(" UNION ");
        c.query_row(&format!("SELECT COUNT(*) FROM ({union})"), [], |r| r.get(0))
            .unwrap()
    };
    match table {
        "operations" => {
            return distinct(
                "record_id",
                [
                    "current_native_operations",
                    "private_execution_operations",
                    "handoff_operations",
                ],
            )
        }
        "operation_effects" => {
            return distinct(
                "id",
                [
                    "current_native_effects",
                    "issued_consultation_effects",
                    "handoff_effects",
                ],
            )
        }
        _ => {}
    }
    let messages =
        || crate::messages::journal::index(&c).map_or((0, 0), |index| index.stored_for_test());
    rows(source) + match table {
        "journal" => {
            // A fact someone is told about. A reservation has no reader.
            c.query_row(
                "SELECT COUNT(DISTINCT seq) FROM durable_journal_deliveries",
                [],
                |r| r.get::<_, u64>(0),
            )
            .unwrap()
        }
        "messages" => messages().0,
        "message_audiences" => messages().1,
        "native_data_writes" => c
            .query_row(
                "SELECT COUNT(DISTINCT subject_k) FROM durable_journal_facts WHERE subject_kind=?1",
                [connect_durable::session_journal::SUBJECT_NATIVE_DATA_WRITE],
                |r| r.get(0),
            )
            .unwrap(),
        _ => 0,
    }
}

impl Fixture {
    // Controlled fixture DML uses the same actual Writer/SQL boundary as
    // production. Include original principals after membership withdrawal;
    // this does not grant media permission or bypass immutable SQL guards.
    fn change_fixture(&self) -> crate::installation_ownership::ConnectionGuard<'_> {
        let scopes = {
            let c = self.store.connection().unwrap();
            let mut scopes = crate::authority_admission::conversation_scopes(
                &c,
                &self.cid,
                crate::AuthorityMode::Write,
            )
            .unwrap();
            for key in &self.keys {
                let identity = crate::identity::actor_from_connection(&c, key)
                    .unwrap()
                    .identity_id;
                scopes.push(
                    crate::AuthorityScope::identity(&identity, crate::AuthorityMode::Write)
                        .unwrap(),
                );
            }
            scopes
        };
        let writer = self.store.try_acquire_authority(&scopes).unwrap();
        self.store.connection_with_authority(&writer).unwrap()
    }
    // Controlled fixture DML is still an actual coordinated mutation. This
    // supplies no runtime readiness observation and no raw SQL bypass.
    fn controlled_conversation_writer(
        &self,
        actor: usize,
    ) -> std::sync::Arc<crate::AuthorityGuardSet> {
        let owner = self
            .store
            .revalidate(&self.keys[actor])
            .unwrap()
            .identity_id;
        let mut scopes = {
            let c = self.store.connection().unwrap();
            crate::authority_admission::conversation_scopes(
                &c,
                &self.cid,
                crate::AuthorityMode::Write,
            )
            .unwrap()
        };
        scopes.push(crate::AuthorityScope::identity(&owner, crate::AuthorityMode::Write).unwrap());
        self.store
            .acquire_authority(
                &scopes,
                &crate::AuthorityWait::new(std::time::Duration::from_secs(1)),
            )
            .unwrap()
    }
    /// Play the Conversation owner after controlled provisioning setup
    /// (for example an identity kind change): republish the unchanged
    /// Session roster against the fresh member directory.
    fn republish_session(&self) {
        self.republish_session_named("session");
    }
    /// A change to the Conversation withdraws every Session's roster. The
    /// service publishes each one again.
    fn republish_session_named(&self, sid: &str) {
        self._session_host
            .as_ref()
            .unwrap()
            .republish(&self.keys[0], &self.cid, sid)
            .unwrap();
    }
    /// End this process and open the installation again. The Session host is
    /// rebuilt as the service does it, before any command is accepted.
    fn restart(self) -> Restarted {
        self.restart_after(|_| ()).unwrap()
    }
    /// End this process and open the installation again with the same fixture.
    fn reopened(mut self) -> Self {
        let path = self.store.path().to_path_buf();
        let host = self._session_host.take().unwrap();
        drop((self.signal_writer.take(), self.packet_scope.take()));
        self.offers.get_mut().unwrap().clear();
        drop(self.store);
        // The host's reader also holds this installation.
        let saved = host.stop_for_restart();
        self.store = Store::open_owned_for_test(&path, Limits::default()).unwrap();
        let host = self
            .store
            .restored_session_host_for_test(saved, &self.admin);
        self._session_host = Some(host);
        self
    }
    /// The same, with a change to the closed installation in between.
    fn restart_after(self, change: impl FnOnce(&std::path::Path)) -> Result<Restarted> {
        let path = self.store.path().to_path_buf();
        let Fixture {
            _dir,
            store,
            offers,
            signal_writer,
            packet_scope,
            _session_host,
            admin,
            ..
        } = self;
        drop((offers, packet_scope, signal_writer, store));
        // The host's reader also holds this installation.
        let saved = _session_host.unwrap().stop_for_restart();
        change(&path);
        let store = Store::open_owned_for_test(&path, Limits::default())?;
        let _host = store.restored_session_host_for_test(saved, &admin);
        Ok(Restarted { _host, store, _dir })
    }
    /// The published Rust Session projection (the retired `sessions` row's
    /// owner): its view and initiator Identity.
    fn runtime_session(&self) -> std::sync::Arc<crate::session_control::SessionProjection> {
        runtime_session_on(&self.store.connection().unwrap(), "session")
    }
    /// Public Session state now owned by the Rust Session projection: its
    /// state and topology revision, then each present appearance's
    /// participant, epoch, role and accepted capabilities.
    fn runtime_public_state(&self) -> Vec<String> {
        let c = self.store.connection().unwrap();
        let view = runtime_session_on(&c, "session");
        let roster = crate::runtime_membership::adapters::roster(&c, "session").unwrap();
        vec![
            json!([view.session.state, view.session.topology_revision]).to_string(),
            json!(roster
                .iter()
                .map(|m| json!([m.participant, m.epoch, m.role]))
                .collect::<Vec<_>>())
            .to_string(),
            json!(roster
                .iter()
                .map(|m| json!([m.participant, m.epoch, m.accepted.as_deref()]))
                .collect::<Vec<_>>())
            .to_string(),
        ]
    }
    fn new() -> Self {
        Self::with_endpoint_capabilities(vec!["audio".into(), "video".into()])
    }
    fn with_endpoint_capabilities(capabilities: Vec<String>) -> Self {
        Self::with_identity_kinds(
            capabilities,
            [
                IdentityKind::Ai,
                IdentityKind::External,
                IdentityKind::System,
            ],
        )
    }
    fn with_identity_kinds(capabilities: Vec<String>, kinds: [IdentityKind; 3]) -> Self {
        Self::provisioned(capabilities, kinds, None)
    }
    fn provisioned(
        capabilities: Vec<String>,
        kinds: [IdentityKind; 3],
        signal_transport: Option<EndpointTransport>,
    ) -> Self {
        Self::provisioned_session(
            capabilities,
            kinds,
            signal_transport,
            "voice",
            json!({"audio":["opus"],"video":["vp8"]}),
            json!({"audio":["opus"]}),
        )
    }
    // The Session's media and capabilities are owned by the runtime host:
    // they come from the original invitation and each acceptance.
    fn with_session(
        capabilities: Vec<String>,
        medium: &str,
        offer: serde_json::Value,
        accept: serde_json::Value,
    ) -> Self {
        Self::provisioned_session(
            capabilities,
            [
                IdentityKind::Ai,
                IdentityKind::External,
                IdentityKind::System,
            ],
            None,
            medium,
            offer,
            accept,
        )
    }
    fn provisioned_session(
        capabilities: Vec<String>,
        kinds: [IdentityKind; 3],
        signal_transport: Option<EndpointTransport>,
        medium: &str,
        offer: serde_json::Value,
        accept: serde_json::Value,
    ) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let store =
            Store::initialize_owned_for_test(&dir.path().join("state.sqlite3"), Limits::default())
                .unwrap();
        Self::provisioned_in(
            (dir, store),
            capabilities,
            kinds,
            signal_transport,
            medium,
            offer,
            accept,
        )
    }
    fn provisioned_in(
        (dir, store): (tempfile::TempDir, Store),
        capabilities: Vec<String>,
        kinds: [IdentityKind; 3],
        signal_transport: Option<EndpointTransport>,
        medium: &str,
        offer: serde_json::Value,
        accept: serde_json::Value,
    ) -> Self {
        Self::provisioned_accepting(
            (dir, store),
            capabilities,
            kinds,
            signal_transport,
            medium,
            offer,
            accept,
            &[1, 2, 3],
            &[1, 2, 3],
        )
    }
    /// The same, where only some people are invited and only some of them accept.
    fn provisioned_accepting(
        (dir, store): (tempfile::TempDir, Store),
        capabilities: Vec<String>,
        kinds: [IdentityKind; 3],
        signal_transport: Option<EndpointTransport>,
        medium: &str,
        offer: serde_json::Value,
        accept: serde_json::Value,
        invited: &[usize],
        accepting: &[usize],
    ) -> Self {
        let host = store.create_identity("host").unwrap().id;
        let admin = store
            .issue(&host, Scope::operator(), crate::now() + 3600)
            .unwrap()
            .id;
        let mut identities = vec![host];
        for (index, kind) in kinds.into_iter().enumerate() {
            let ProvisioningOutcome::Identity { identity_id, .. } = store
                .execute_provisioning(
                    &admin,
                    ProvisioningCommand::Identity {
                        operation_id: format!("identity-{index}"),
                        alias: format!("party-{index}"),
                        kind,
                        display_name: None,
                    },
                )
                .unwrap()
            else {
                panic!()
            };
            identities.push(identity_id);
        }
        let mut keys = vec![];
        let mut endpoints = vec![];
        for (index, identity) in identities.iter().enumerate() {
            keys.push(
                store
                    .issue(
                        identity,
                        Scope::collaboration(vec!["*".into()]),
                        crate::now() + 3600,
                    )
                    .unwrap()
                    .id,
            );
            let ProvisioningOutcome::Endpoint { endpoint_id, .. } = store
                .execute_provisioning(
                    &admin,
                    ProvisioningCommand::Endpoint {
                        operation_id: format!("endpoint-{index}"),
                        identity_id: identity.clone(),
                        device: DeviceSpec {
                            id: format!("device-{index}"),
                            kind: "desktop".into(),
                            platform: "isolated-store-fixture".into(),
                        },
                        transport: signal_transport.clone().unwrap_or(EndpointTransport::Quic),
                        address: if signal_transport == Some(EndpointTransport::Webrtc) {
                            format!("https://localhost:{}/connect", 4444 + index)
                        } else {
                            format!("quic://localhost:{}", 4444 + index)
                        },
                        capabilities: capabilities.clone(),
                        secret_ref: None,
                    },
                )
                .unwrap()
            else {
                panic!()
            };
            verify_endpoint(&store, &admin, &endpoint_id);
            endpoints.push(endpoint_id);
        }
        let Outcome::Conversation(room) = store
            .execute(
                &keys[0],
                &Operation::Create {
                    request_id: "room".into(),
                    request: connect_protocol::conversations::CreateRequest::persistent(
                        identities[1..].to_vec(),
                    ),
                },
            )
            .unwrap()
        else {
            panic!()
        };
        let members = store
            .membership_snapshot(&keys[0], &room.id)
            .unwrap()
            .participants;
        let pids = identities
            .iter()
            .map(|id| {
                members
                    .iter()
                    .find(|m| &m.identity_id == id)
                    .unwrap()
                    .participant_id
                    .clone()
            })
            .collect::<Vec<_>>();
        if signal_transport.is_some() {
            // Signal cases stage the real Rust owner after provisioning.
            // A telephone answer must consume its own pending invitation.
            store.load_runtime_memberships().unwrap();
            return Self {
                packet_scope: Some(store.retain_packet_observers().unwrap()),
                _session_host: None,
                offers: Default::default(),
                signal_history: Default::default(),
                signal_writer: None,
                _dir: dir,
                admin,
                store,
                keys,
                pids,
                endpoints,
                cid: room.id,
            };
        }
        // Session commands run in the Rust runtime host. Set up as the
        // signal fixture does: the durable journal writer, durable keys, the
        // runtime memberships, then the test host over the same reducer.
        let mut f = Self {
            _session_host: None,
            offers: Default::default(),
            signal_history: Default::default(),
            signal_writer: None,
            packet_scope: None,
            _dir: dir,
            admin,
            store,
            keys,
            pids,
            endpoints,
            cid: room.id,
        };
        f.signal_writer = Some(native_stream_authority::open_signal_writer(&f.store));
        native_stream_authority::provision_keys(&f);
        f.store.load_runtime_memberships().unwrap();
        f._session_host = Some(f.store.task_media_host_observed_for_test());
        f.store
            .execute(
                &f.keys[0],
                &Operation::SessionControl {
                    request: Request {
                        operation_id: "invite".into(),
                        conversation_id: f.cid.clone(),
                        session_id: "session".into(),
                        by_participant: None,
                        expected_revision: None,
                        action: Action::Invite {
                            participants: invited.iter().map(|&i| f.pids[i].clone()).collect(),
                            medium: medium.into(),
                            intent: "conference".into(),
                            capabilities: offer,
                        },
                    },
                },
            )
            .unwrap();
        for (accepted, &index) in accepting.iter().enumerate() {
            f.store
                .execute(
                    &f.keys[index],
                    &Operation::SessionControl {
                        request: Request {
                            operation_id: format!("accept-{index}"),
                            conversation_id: f.cid.clone(),
                            session_id: "session".into(),
                            by_participant: None,
                            expected_revision: Some(accepted as u64),
                            action: Action::Accept {
                                capabilities: accept.clone(),
                            },
                        },
                    },
                )
                .unwrap();
        }
        // The writer only provisioned durable keys. Release it, so a test
        // opens and binds its own Session writer as an installation would.
        f.signal_writer = None;
        f.packet_scope = Some(f.store.retain_packet_observers().unwrap());
        f
    }
    /// Session membership belongs to the runtime host. Change it with the
    /// Session command the member or manager would send.
    fn session_control(
        &self,
        actor: usize,
        operation_id: &str,
        expected_revision: u64,
        action: Action,
    ) -> Result<Outcome> {
        self.store.execute(
            &self.keys[actor],
            &Operation::SessionControl {
                request: Request {
                    operation_id: operation_id.into(),
                    conversation_id: self.cid.clone(),
                    session_id: "session".into(),
                    by_participant: None,
                    expected_revision: Some(expected_revision),
                    action,
                },
            },
        )
    }
    /// The participant `actor` leaves the fixture's accepted Session.
    fn leave_session(&self, actor: usize) {
        let participant_id = self.pids[actor].clone();
        self.session_control(
            actor,
            &format!("leave-{actor}"),
            self.runtime_session().session.topology_revision,
            Action::Leave { participant_id },
        )
        .unwrap();
    }
    /// Mark the fixture Session in active engagement through its host.
    fn engage_session(&self) {
        self._session_host.as_ref().unwrap().engage(
            &self.store,
            &self.keys[0],
            &self.cid,
            "session",
        );
    }
    fn request(&self, actor: usize, id: &str) -> PrepareRequest {
        PrepareRequest::new(
            OfferIntent {
                operation_id: format!("prepare-{id}"),
                conversation_id: self.cid.clone(),
                session_id: "session".into(),
                connection_id: format!("connection-{id}"),
                by_participant: Some(self.pids[actor].clone()),
                expected_revision: Some(0),
                offer: json!({"substrate":"quic","capabilities":{},"streams_offered":[{"id":"audio","kind":"audio","direction":"sendrecv","codec_preferences":["opus"]}]}),
            },
            self.endpoints[actor].clone(),
        )
    }
    fn apply(&self, actor: usize, request: PrepareRequest) -> Result<Outcome> {
        self.store
            .execute(&self.keys[actor], &Operation::ConnectionPrepare { request })
    }
    fn count(&self, table: &str) -> u64 {
        stored(&self.store, table)
    }
    /// The state of one private consultation or return.
    fn operation_state(&self, record: &str) -> connect_protocol::transitions::OperationState {
        operation_state_on(&self.store.connection().unwrap(), record)
    }
    /// The private audio that this completed consultation established.
    fn private_lifetime(
        &self,
        record: &str,
    ) -> Option<crate::transitions::private_execution::links::Lifetime> {
        let c = self.store.connection().unwrap();
        crate::transitions::private_execution::links::applied_lifetime(&c, record, true).unwrap()
    }
    /// Remove this person from the Conversation. The Session owner then
    /// publishes the call again without them.
    fn removed_from_the_call(&self, index: usize) {
        let host = self._session_host.as_ref().unwrap();
        let mut roster = host.roster_before_removal(&self.admin, &self.cid, "session");
        // Handoffs moved the call on without the test host.
        let current = {
            let c = self.store.connection().unwrap();
            crate::runtime_membership::adapters::roster(&c, "session").unwrap()
        };
        roster.session = self.runtime_session().session.clone();
        self.remove_member(index);
        for entry in &mut roster.members {
            let id = &entry.member.participant_id;
            if let Some(now) = current.iter().find(|now| &now.participant == id) {
                entry.role = now.role.clone();
            }
            if id == &self.pids[index] {
                entry.member.active = false;
                entry.state = "removed".into();
            }
        }
        // The administrator may be the one who is gone.
        let staying = &self.keys[(index + 1) % 3];
        let staying = self.store.revalidate(staying).unwrap().identity_id;
        let reader = self
            .store
            .issue(&staying, Scope::operator(), crate::now() + 600)
            .unwrap();
        let room = self.store.membership_snapshot(&reader.id, &self.cid);
        roster.conversation_revision = room.unwrap().revision;
        roster.session.revision += 1;
        roster.session.topology_revision += 1;
        self.store.publish_runtime_roster(roster).unwrap();
    }
    /// Setup steps of `phase` held in memory (decision D4).
    fn held(
        &self,
        phase: &str,
    ) -> Vec<crate::transitions::native_replacements::setup_memory::Step> {
        self.store.replacement_setup.held_for_test(phase)
    }
    /// Setup steps written or held: the durable rows plus the steps the
    /// switch-over will write.
    fn setup_steps(&self) -> u64 {
        self.count("native_replacement_steps")
            + ["allocate", "start"]
                .iter()
                .map(|phase| self.held(phase).len() as u64)
                .sum::<u64>()
    }
}
#[test]
fn six_durable_slots_for_four_members_replay_one_offer_and_stable_core_mapping_without_readiness() {
    let f = Fixture::new();
    let anchor = f
        .store
        .conversation_events(&f.keys[0], &f.cid, Default::default())
        .unwrap()
        .cursor;
    let requests = [0, 0, 1, 1, 2, 3]
        .into_iter()
        .enumerate()
        .map(|(slot, actor)| (actor, f.request(actor, &slot.to_string())))
        .collect::<Vec<_>>();
    let mut outcomes = vec![];
    for (actor, request) in &requests {
        let outcome = f.apply(*actor, request.clone()).unwrap();
        let Outcome::ConnectionPrepared(value) = &outcome else {
            panic!()
        };
        assert_eq!(value.state, "preparing");
        assert_eq!(value.generation, 1);
        assert_eq!(value.membership_epoch, 1);
        assert_eq!(value.revision, 0);
        assert_eq!(value.participant_id, f.pids[*actor]);
        outcomes.push(outcome);
    }
    assert_eq!(f.count("connections"), 6);
    assert_eq!(f.count("connection_offers"), 6);
    let c = f.store.connection().unwrap();
    let unique: u64 = c
        .query_row(
            "SELECT COUNT(DISTINCT runtime_connection_id) FROM connection_offers",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(unique, 6);
    let active:u64=c.query_row("SELECT COUNT(*) FROM connections WHERE state!='preparing' OR observed_runtime_id IS NOT NULL OR readiness_json IS NOT NULL",[],|r|r.get(0)).unwrap();
    assert_eq!(active, 0);
    drop(c);
    let before = Store::inspect_snapshot(f.store.path()).unwrap();
    for ((actor, request), outcome) in requests.iter().zip(&outcomes) {
        assert_eq!(&f.apply(*actor, request.clone()).unwrap(), outcome);
    }
    assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
    let backup = f._dir.path().join("backup.sqlite3");
    f.store.backup(&backup).unwrap();
    assert_eq!(
        Store::inspect_snapshot(&backup).unwrap().digest,
        before.digest
    );
    let events = f
        .store
        .conversation_events(
            &f.keys[0],
            &f.cid,
            connect_protocol::events::EventQuery {
                after: Some(anchor),
                limit: Some(100),
                ..Default::default()
            },
        )
        .unwrap();
    let prepared = events
        .events
        .iter()
        .filter(|e| {
            matches!(
                e.data,
                connect_protocol::events::JournalData::ConnectionPrepared(_)
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(prepared.len(), 6);
    assert!(prepared
        .iter()
        .all(|e| e.session_id.as_deref() == Some("session") && e.connection_id.is_some()));
    if let Ok(directory) = std::env::var("CONNECT_GATE6_CONNECTION_PREPARATION_SAMPLES") {
        let snapshot = f
            .store
            .conversation_snapshot(&f.keys[0], &f.cid, Default::default())
            .unwrap();
        std::fs::write(
            std::path::Path::new(&directory).join("connection-preparation-facts.json"),
            serde_json::to_vec_pretty(
                &json!({"snapshot":snapshot,"events":events,"prepared_results":outcomes}),
            )
            .unwrap(),
        )
        .unwrap();
    }
}
#[test]
fn camera_spoof_endpoint_and_stale_revision_refusals_do_not_create_connections() {
    let f = Fixture::new();
    let mut camera = f.request(0, "camera");
    camera.intent.offer["streams_offered"][0]["kind"] = json!("video");
    camera.intent.offer["streams_offered"][0]["codec_preferences"] = json!(["vp8"]);
    assert_eq!(
        f.apply(0, camera).unwrap_err().code,
        "unsupported-media-profile"
    );
    let mut spoof = f.request(0, "spoof");
    spoof.intent.by_participant = Some(f.pids[1].clone());
    assert_eq!(f.apply(0, spoof).unwrap_err().code, "forbidden");
    let mut endpoint = f.request(0, "endpoint");
    endpoint.endpoint_id = f.endpoints[1].clone();
    assert_eq!(f.apply(0, endpoint).unwrap_err().code, "forbidden");
    let mut stale = f.request(0, "stale");
    stale.intent.expected_revision = Some(1);
    let stale_id = stale.preparation_id.clone();
    assert_eq!(f.apply(0, stale).unwrap_err().code, "conflict");
    assert_eq!(f.count("current_native_connections"), 0);
    assert_eq!(f.count("current_native_offers"), 0);
    let refused = f
        .store
        .execute_operation_action(
            &f.keys[0],
            connect_protocol::transitions::OperationAction::Get {
                operation_id: stale_id,
            },
        )
        .unwrap();
    assert_eq!(
        refused.state,
        connect_protocol::transitions::OperationState::Failed
    );
    let metadata = (
        refused.session_id,
        refused.connection_id,
        refused.expected_revision,
    );
    assert_eq!(metadata, (Some("session".into()), None, Some(1)));
}
#[test]
fn failed_offer_storage_rolls_back_connection_receipt_and_journal_then_original_id_recovers() {
    let f = Fixture::new();
    let request = f.request(0, "recover");
    let before = Store::inspect_snapshot(f.store.path()).unwrap();
    f.store
        .connection()
        .unwrap()
        .execute_batch(&format!(
            "CREATE TRIGGER fixture_outage BEFORE INSERT ON durable_journal_facts
              WHEN NEW.subject_kind={}
              BEGIN SELECT RAISE(ABORT,'controlled outage'); END;",
            connect_durable::session_journal::SUBJECT_CONNECTION_PREPARATION
        ))
        .unwrap();
    assert_eq!(
        f.apply(0, request.clone()).unwrap_err().code,
        "storage-unavailable"
    );
    f.store
        .connection()
        .unwrap()
        .execute_batch("DROP TRIGGER fixture_outage")
        .unwrap();
    assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
    let original = f.apply(0, request.clone()).unwrap();
    assert_eq!(f.apply(0, request).unwrap(), original);
    assert_eq!(f.count("current_native_connections"), 1);
}
#[test]
fn leaving_one_participant_fences_only_their_preparing_slots_and_preserves_original_receipts() {
    let f = Fixture::new();
    let one = f.request(1, "one");
    let two = f.request(1, "two");
    let other = f.request(2, "other");
    let original = f.apply(1, one.clone()).unwrap();
    f.apply(1, two).unwrap();
    f.apply(2, other).unwrap();
    // The Session roster, not a slot row, decides which prepared slot may
    // still be opened. Take each slot's place there, as its offer does.
    f.store.load_runtime_memberships().unwrap();
    let place = |actor: usize, id: &str| {
        let metadata = f.store.credential_metadata(&f.keys[actor]).unwrap();
        f.store
            .require_runtime_owner()
            .unwrap()
            .memberships
            .prepare_offer(
                &metadata.actor,
                &metadata.tenant_id,
                &f.request(actor, id).intent,
                &f.pids[actor],
                1,
            )
    };
    let slots = [(1, "one"), (1, "two"), (2, "other")];
    let places = slots.map(|(actor, id)| place(actor, id).unwrap());
    assert!(places.iter().all(|p| p.generation.current()));
    f.store
        .execute(
            &f.keys[1],
            &Operation::SessionControl {
                request: Request {
                    operation_id: "leave".into(),
                    conversation_id: f.cid.clone(),
                    session_id: "session".into(),
                    by_participant: None,
                    expected_revision: Some(3),
                    action: Action::Leave {
                        participant_id: f.pids[1].clone(),
                    },
                },
            },
        )
        .unwrap();
    // The leaver's earlier places are gone for good. The other participant
    // takes its place again under the new roster.
    assert!(!places[0].generation.current() && !places[1].generation.current());
    assert_eq!(
        slots.map(|(actor, id)| place(actor, id).is_ok()),
        [false, false, true]
    );
    let c = f.store.connection().unwrap();
    let unaffected: String = c
        .query_row(
            "SELECT state FROM current_native_connections WHERE id='connection-other'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(unaffected, "preparing");
    drop(c);
    assert_eq!(f.apply(1, one).unwrap(), original);
    assert_eq!(
        f.apply(1, f.request(1, "after-leave")).unwrap_err().code,
        "forbidden"
    );
}

impl Fixture {
    fn native_request(&self, seconds: i64) -> crate::PeerAuthorityRequest {
        self.native_request_for(0, seconds, "native")
    }
    fn native_request_for(
        &self,
        actor: usize,
        seconds: i64,
        slot: &str,
    ) -> crate::PeerAuthorityRequest {
        use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
        use ring::signature::{Ed25519KeyPair, KeyPair};
        let key = Ed25519KeyPair::generate_pkcs8(&ring::rand::SystemRandom::new()).unwrap();
        let key = Ed25519KeyPair::from_pkcs8(key.as_ref()).unwrap();
        let identity = self
            .store
            .revalidate(&self.keys[actor])
            .unwrap()
            .identity_id;
        self.store
            .execute_provisioning(
                &self.admin,
                ProvisioningCommand::SigningKey {
                    operation_id: format!("signing-key-{actor}"),
                    identity_id: identity,
                    credential_id: self.keys[actor].clone(),
                    device_id: format!("device-{actor}"),
                    key_id: format!("native-key-{actor}"),
                    algorithm: SigningAlgorithm::EdDSA,
                    public_key: URL_SAFE_NO_PAD.encode(key.public_key().as_ref()),
                    not_before: crate::now() - 1,
                    expires_at: crate::now() + seconds,
                    expected_revision: None,
                },
            )
            .unwrap();
        self.enrolled_request(actor, slot)
    }

    fn enrolled_request(&self, actor: usize, slot: &str) -> crate::PeerAuthorityRequest {
        crate::PeerAuthorityRequest {
            credentials: vec![self.keys[actor].clone()],
            device: crate::PeerDeviceClaim {
                id: format!("device-{actor}"),
                kind: "desktop".into(),
                platform: "isolated-store-fixture".into(),
            },
            key_id: format!("native-key-{actor}"),
            algorithm: "EdDSA".into(),
            command: crate::PeerCommand::NativeConnectionOffer(self.request(actor, slot).intent),
        }
    }
    fn admit(&self, request: &crate::PeerAuthorityRequest) -> crate::PeerAuthorityGuard {
        self.store
            .admit_peer_authority(
                request,
                &crate::AuthorityWait::new(std::time::Duration::from_secs(1)),
            )
            .unwrap()
    }
}
#[test]
fn native_connection_preparation_requires_exact_current_device_key_and_store_proof() {
    let f = Fixture::new();
    let mut request = f.native_request(600);
    let intent = f.request(0, "native").intent;
    request.command = crate::PeerCommand::Binding;
    let binding = f.admit(&request);
    assert_eq!(
        f.store
            .prepare_connection_with_peer(
                &f.keys[0],
                intent.clone(),
                f.endpoints[0].clone(),
                &binding
            )
            .unwrap_err()
            .code,
        "forbidden"
    );
    drop(binding);
    request.command = crate::PeerCommand::NativeConnectionOffer(intent.clone());
    let proof = f.admit(&request);
    let original = f
        .store
        .prepare_connection_with_peer(&f.keys[0], intent.clone(), f.endpoints[0].clone(), &proof)
        .unwrap();
    assert_eq!(original.command_type, "connection.prepare");
    assert_ne!(original.operation_id, intent.operation_id);
    let c = f.store.connection().unwrap();
    let public_completed: u64 = c
        .query_row(
            "SELECT COUNT(*) FROM current_native_operations WHERE operation_id=?1",
            [&intent.operation_id],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(public_completed, 0);
    let wire_id: String = c
        .query_row(
            "SELECT operation_id FROM current_native_offers WHERE connection_id=?1",
            [&intent.connection_id],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(wire_id, intent.operation_id);
    drop(c);

    assert_eq!(
        original.state,
        connect_protocol::transitions::OperationState::Completed
    );
    assert_eq!(original.connection_id.as_deref(), Some("connection-native"));
    assert_eq!(original.session_id.as_deref(), Some("session"));
    assert_eq!(
        f.store
            .prepare_connection_with_peer(
                &f.keys[0],
                intent.clone(),
                f.endpoints[0].clone(),
                &proof
            )
            .unwrap(),
        original
    );
    let before = Store::inspect_snapshot(f.store.path()).unwrap();
    assert_eq!(
        f.store
            .prepare_connection_with_peer(
                &f.keys[1],
                intent.clone(),
                f.endpoints[0].clone(),
                &proof
            )
            .unwrap_err()
            .code,
        "forbidden"
    );
    assert_eq!(
        f.store
            .prepare_connection_with_peer(
                &f.keys[0],
                intent.clone(),
                f.endpoints[1].clone(),
                &proof
            )
            .unwrap_err()
            .code,
        "forbidden"
    );
    let mut changed = intent.clone();
    changed.offer["streams_offered"][0]["codec_preferences"] = json!(["g.711-mu"]);
    assert_eq!(
        f.store
            .prepare_connection_with_peer(
                &f.keys[0],
                changed.clone(),
                f.endpoints[0].clone(),
                &proof
            )
            .unwrap_err()
            .code,
        "forbidden"
    );
    let foreign = Fixture::new();
    assert_eq!(
        foreign
            .store
            .prepare_connection_with_peer(&foreign.keys[0], intent, f.endpoints[0].clone(), &proof)
            .unwrap_err()
            .code,
        "forbidden"
    );
    assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
    drop(proof);
    request.command = crate::PeerCommand::NativeConnectionOffer(changed);
    // The name belongs to the original preparation, so a changed offer is
    // refused at admission and never reaches the preparation ledger.
    assert_eq!(
        f.store
            .admit_peer_authority(
                &request,
                &crate::AuthorityWait::new(std::time::Duration::from_secs(1)),
            )
            .err()
            .unwrap()
            .code,
        "conflict"
    );
    assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
}
#[test]
fn native_connection_key_expiry_behind_sql_leaves_no_slot_offer_receipt_or_journal() {
    let f = std::sync::Arc::new(Fixture::new());
    let request = f.native_request(2);
    let proof = f.admit(&request);
    let before = Store::inspect_snapshot(f.store.path()).unwrap();
    let held = f.store.connection().unwrap();
    let worker = f.clone();
    let intent = f.request(0, "native").intent;
    let join = std::thread::spawn(move || {
        worker.store.prepare_connection_with_peer(
            &worker.keys[0],
            intent,
            worker.endpoints[0].clone(),
            &proof,
        )
    });
    std::thread::sleep(std::time::Duration::from_secs(3));
    drop(held);
    assert_eq!(join.join().unwrap().unwrap_err().code, "forbidden");
    assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
}

#[test]
fn retiring_preparations_keep_their_capacity_charge_until_cleanup_is_verified() {
    let mut f = Fixture::new();
    f.store.limits.connections = 2;
    f.apply(0, f.request(0, "capacity-one")).unwrap();
    f.apply(1, f.request(1, "capacity-two")).unwrap();
    f.store
        .execute(
            &f.keys[1],
            &Operation::SessionControl {
                request: Request {
                    operation_id: "capacity-leave".into(),
                    conversation_id: f.cid.clone(),
                    session_id: "session".into(),
                    by_participant: None,
                    expected_revision: Some(3),
                    action: Action::Leave {
                        participant_id: f.pids[1].clone(),
                    },
                },
            },
        )
        .unwrap();
    assert_eq!(
        f.apply(2, f.request(2, "over-capacity")).unwrap_err().code,
        "capacity-exceeded"
    );
    assert_eq!(f.count("connection_offers"), 2);
    assert_eq!(f.count("connections"), 2);
}

#[test]
fn native_connection_projection_requires_completed_exact_preparation_and_preserves_mapping() {
    let f = Fixture::new();
    let request = f.native_request(600);
    let proof = f.admit(&request);
    assert_eq!(
        f.store
            .project_connection_with_peer(&f.keys[0], &proof)
            .err()
            .unwrap()
            .code,
        "forbidden"
    );
    let intent = f.request(0, "native").intent;
    f.store
        .prepare_connection_with_peer(&f.keys[0], intent.clone(), f.endpoints[0].clone(), &proof)
        .unwrap();
    let first = f
        .store
        .project_connection_with_peer(&f.keys[0], &proof)
        .unwrap();
    let repeated = f
        .store
        .project_connection_with_peer(&f.keys[0], &proof)
        .unwrap();
    assert_eq!(first.runtime_connection_id, repeated.runtime_connection_id);
    assert_ne!(first.runtime_connection_id, intent.connection_id);
    assert_eq!(first.offer, intent.offer);
    assert_eq!(first.connection.connection_id, intent.connection_id);
    assert_eq!(first.connection.endpoint_id, f.endpoints[0]);
    assert_eq!(first.connection.participant_id, f.pids[0]);
    assert_eq!(
        first.session.actor.participant_id,
        first.connection.participant_id
    );
    assert!(first.session.present);
    assert_eq!(first.device_id, "device-0");
    assert!(first.endpoint_capabilities.contains(&"audio".into()));
    assert!(first.accepted_capabilities["audio"]
        .as_array()
        .unwrap()
        .contains(&json!("opus")));
    assert_eq!(first.connection.state, "preparing");
    let c = f.store.connection().unwrap();
    let unobserved: bool = c.query_row("SELECT observed_runtime_id IS NULL AND readiness_json IS NULL FROM current_native_connections WHERE id=?1", [&intent.connection_id], |r|r.get(0)).unwrap();
    assert!(unobserved);
}

#[test]
fn native_connection_projection_refuses_binding_other_credential_foreign_store_and_expiry() {
    let f = Fixture::new();
    let mut request = f.native_request(600);
    request.command = crate::PeerCommand::Binding;
    let binding = f.admit(&request);
    assert_eq!(
        f.store
            .project_connection_with_peer(&f.keys[0], &binding)
            .err()
            .unwrap()
            .code,
        "forbidden"
    );
    drop(binding);
    let intent = f.request(0, "native").intent;
    request.command = crate::PeerCommand::NativeConnectionOffer(intent.clone());
    let mut proof = f.admit(&request);
    f.store
        .prepare_connection_with_peer(&f.keys[0], intent, f.endpoints[0].clone(), &proof)
        .unwrap();
    assert_eq!(
        f.store
            .project_connection_with_peer(&f.keys[1], &proof)
            .err()
            .unwrap()
            .code,
        "forbidden"
    );
    let foreign = Fixture::new();
    assert_eq!(
        foreign
            .store
            .project_connection_with_peer(&foreign.keys[0], &proof)
            .err()
            .unwrap()
            .code,
        "forbidden"
    );
    assert!(proof.limit_expiry(crate::now()).is_err());
    assert_eq!(
        f.store
            .project_connection_with_peer(&f.keys[0], &proof)
            .err()
            .unwrap()
            .code,
        "forbidden"
    );
}

#[test]
fn native_connection_projection_rechecks_slot_generation_instead_of_replaying_receipt_facts() {
    let mut f = Fixture::new();
    let endpoint = native_wire::web_rtc_endpoint(&mut f);
    let request = native_wire::web_rtc_request(&f);
    let proof = f.admit(&request);
    let crate::PeerCommand::NativeConnectionOffer(intent) = request.command.clone() else {
        panic!()
    };
    f.store
        .prepare_connection_with_peer(&f.keys[0], intent.clone(), endpoint, &proof)
        .unwrap();
    assert!(f
        .store
        .project_connection_with_peer(&f.keys[0], &proof)
        .is_ok());
    // The slot is journal state. No SQL row exists that could move it.
    let sql = "UPDATE connections SET state='retiring',generation=generation+1 WHERE id=?1";
    assert_eq!(
        f.store
            .connection()
            .unwrap()
            .execute(sql, [&intent.connection_id])
            .unwrap(),
        0
    );
    f.store
        .accept_native_offer_with_peer(&f.keys[0], &proof)
        .unwrap();
    let (lease, _) = f
        .store
        .begin_native_offer_with_peer(&f.keys[0], &proof)
        .unwrap()
        .unwrap();
    let origin = f
        .store
        .native_media_origin_with_peer(&f.keys[0], &proof, &lease)
        .unwrap();
    f.offers.lock().unwrap().push(lease);
    assert_eq!(
        f.store
            .try_acquire_authority(&[crate::AuthorityScope::conversation(
                &f.cid,
                crate::AuthorityMode::Write
            )
            .unwrap()])
            .err()
            .unwrap()
            .code,
        "authority-busy"
    );
    assert!(f
        .store
        .project_connection_with_peer(&f.keys[0], &proof)
        .is_ok());
    drop(proof);
    // The original interval drained; the engine reports this slot gone.
    f.retire_offer(&origin);
    match f.store.admit_peer_authority(
        &request,
        &crate::AuthorityWait::new(std::time::Duration::from_secs(1)),
    ) {
        Ok(fresh) => assert_eq!(
            f.store
                .project_connection_with_peer(&f.keys[0], &fresh)
                .err()
                .unwrap()
                .code,
            "forbidden"
        ),
        // Changed on 2027-01-01: the new request under the released connection's name is refused
        // at admission, before anything could be shown, because the name stays reserved. The code
        // for that is "conflict", where this test expected "forbidden".
        Err(error) => assert_eq!(
            (error.code.as_str(), error.message.as_str()),
            ("conflict", "Connection name is already reserved")
        ),
    }
}

mod media_authority;

mod native_wire;

mod native_rejection;
mod native_stream_authority;
pub(crate) use native_stream_authority::TaskSessionHost;
