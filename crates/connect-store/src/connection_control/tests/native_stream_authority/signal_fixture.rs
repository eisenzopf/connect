//! Store-level signal fixture. Session decisions come from the Rust owner.
//! The routed SIP adapter answers the pending invitation with its own
//! credential. The controlled media observation exercises Store admission
//! and completion without claiming a physical call or a Service restart.
use super::*;
use crate::{RuntimeInvitation, RuntimeRoster, RuntimeRosterMember, RuntimeSessionAdmission};
use connect_protocol::{
    membership::MemberView,
    session_control::{ControlOutcome, SessionView},
    transitions::{OperationRecord, OperationState},
};
use connect_session_runtime::{
    membership::{
        self, ConversationId, Grant, IdentityId, Original, PresenceState, Role, SessionMembership,
    },
    OriginalId, ParticipantId, Session, SessionId,
};
use sha2::{Digest, Sha256};
use std::sync::{Arc, Mutex};

mod movement;
mod native_finish;
mod registration;
pub(super) use registration::{native_pair, CodecPair};

pub(super) struct Setup {
    pub f: Arc<Fixture>,
    pub native: Arc<crate::NativeMediaOrigin>,
    pub request: PeerAuthorityRequest,
    pub invite: Request,
    pub phone: Option<String>,
}

pub(super) fn setup(telephone: bool) -> Setup {
    setup_offer(telephone, None)
}

impl Store {
    // Keep the exact negotiated offer and Rust roster alive through completion.
    // Return only the stopped installation for offline backup verification.
    pub(crate) fn with_webrtc_custody_fixture<T>(
        original: &str,
        exercise: impl FnOnce(&Store, &str, PeerAuthorityRequest) -> T,
    ) -> (tempfile::TempDir, connect_durable::IdCodec, T) {
        let Setup {
            f, request, native, ..
        } = setup_offer(false, Some(original));
        let result = exercise(&f.store, &f.keys[0], request);
        drop(native);
        let ids = f.signal_writer.as_ref().unwrap().ids().clone();
        let Fixture { _dir, .. } = Arc::try_unwrap(f).ok().unwrap();
        (_dir, ids, result)
    }
}

enum RoomKind {
    Signal { telephone: bool },
    NativePair,
    CodecPair,
    Movement,
    Device,
    Handoff,
}

struct Room {
    f: Arc<Fixture>,
    owner: Arc<Mutex<Owner>>,
    request: PeerAuthorityRequest,
    invite: Request,
    phone: Option<String>,
}

fn open_room(kind: RoomKind, transport: EndpointTransport) -> Room {
    let telephone = matches!(kind, RoomKind::Signal { telephone: true });
    let movement = matches!(kind, RoomKind::Movement);
    let device = matches!(kind, RoomKind::Device);
    let pair = matches!(kind, RoomKind::NativePair | RoomKind::CodecPair);
    let mut f = Fixture::provisioned(
        vec!["audio".into(), "video".into()],
        [
            IdentityKind::Ai,
            IdentityKind::External,
            IdentityKind::System,
        ],
        Some(transport),
    );
    f.signal_writer = Some(open_signal_writer(&f.store));
    provision_keys(&f);
    let mut scope = Scope::collaboration(vec!["*".into()]);
    scope.operations.extend([
        "stream.subscribe".into(),
        "stream.unsubscribe".into(),
        "operation.cancel".into(),
        "dtmf.send".into(),
    ]);
    if matches!(kind, RoomKind::Handoff) {
        scope.operations.push("session.handoff".into());
    }
    if matches!(kind, RoomKind::CodecPair) {
        scope.operations.retain(|op| {
            !matches!(
                op.as_str(),
                "connection.update" | "stream.subscribe" | "stream.unsubscribe"
            )
        });
    }
    if device {
        scope = Scope::collaboration(vec!["*".into()]);
    }
    if telephone {
        scope.operations.push("dtmf.receive".into());
    }
    if movement {
        scope.operations.push("connection.replace".into());
    }
    let issuer = f.store.revalidate(&f.keys[0]).unwrap().identity_id;
    f.keys[0] = f
        .store
        .issue(&issuer, scope, crate::now() + 600)
        .unwrap()
        .id;
    let phone = telephone.then(|| provision_phone(&mut f));
    if pair {
        let recipient = f.store.revalidate(&f.keys[1]).unwrap().identity_id;
        let mut scope = Scope::collaboration(vec!["*".into()]);
        scope.operations.push("dtmf.receive".into());
        f.keys[1] = f
            .store
            .issue(&recipient, scope, crate::now() + 600)
            .unwrap()
            .id;
        // Enroll before the directory pins both signed principals.
        let _ = f.native_request_for(1, 600, "signal-recipient");
    }
    let mut request = f.native_request(600);
    let participants = if movement || device || pair {
        2
    } else {
        f.pids.len()
    };
    let mut invite = Request {
        operation_id: "invite".into(),
        conversation_id: f.cid.clone(),
        session_id: "session".into(),
        by_participant: None,
        expected_revision: None,
        action: Action::Invite {
            participants: f.pids[1..participants].to_vec(),
            medium: "voice".into(),
            intent: "conference".into(),
            capabilities: json!({"audio":["opus","g.711-mu"],"video":["vp8"]}),
        },
    };
    invite.normalize().unwrap();
    let f = Arc::new(f);
    let fixture = Arc::downgrade(&f);
    let owner = Arc::new(Mutex::new(Owner::new(&invite)));
    owner.lock().unwrap().device = device;
    observe(&f.store, &owner);
    let commands = owner.clone();
    f.store
        .install_runtime_session_commands(move |credential, request, implicit| {
            if implicit.is_some() {
                return Err(Error::forbidden());
            }
            let fixture = fixture.upgrade().ok_or_else(Error::storage)?;
            let proof = fixture
                .store
                .admit_runtime_session(&credential, &request, None)?;
            let record_id = format!("opr_{}", uuid::Uuid::new_v4().simple());
            let answer = commands.lock().unwrap().apply(
                &fixture.store,
                &proof,
                &request,
                record_id,
                crate::now(),
            )?;
            fixture.signal_history.lock().unwrap().push((
                credential,
                request,
                proof.member.clone(),
                answer.0.clone(),
            ));
            Ok(answer)
        })
        .unwrap();
    let mut view = f
        .store
        .run_routed_session_command(&f.keys[0], invite.clone())
        .unwrap();
    for actor in 1..participants {
        if telephone && actor == 1 {
            continue;
        }
        let mut accept = Request {
            operation_id: format!("accept-{actor}"),
            conversation_id: f.cid.clone(),
            session_id: invite.session_id.clone(),
            by_participant: None,
            expected_revision: Some(view.topology_revision),
            action: Action::Accept {
                capabilities: if movement {
                    json!({"audio":["opus","g.711-mu"]})
                } else {
                    json!({"audio":["opus"]})
                },
            },
        };
        accept.normalize().unwrap();
        view = f
            .store
            .run_routed_session_command(&f.keys[actor], accept)
            .unwrap();
    }
    // The Store's established controlled readiness witness selects G.711.
    let PeerCommand::NativeConnectionOffer(offer) = &mut request.command else {
        panic!()
    };
    offer.offer["streams_offered"][0]["codec_preferences"] = json!(["g.711-mu", "opus"]);
    Room {
        f,
        owner,
        request,
        invite,
        phone,
    }
}

impl Fixture {
    pub(in crate::connection_control::tests) fn ice_room(
        sdp: &str,
    ) -> (Arc<Self>, PeerAuthorityRequest, String) {
        let Setup {
            f, native, request, ..
        } = setup_offer(false, Some(sdp));
        (f, request, native.offer_record_id().into())
    }
    pub(in crate::connection_control::tests) fn restore_ice(
        &self,
        store: &Store,
    ) -> (
        Arc<connect_durable::Durable>,
        Arc<dyn crate::RuntimeSessionMedia>,
    ) {
        let writer = signal_writer(store);
        let owner = restore(store, &self.signal_history);
        (writer, owner)
    }
    pub(in crate::connection_control::tests) fn snapshot_room(sdp: &str) -> (Arc<Self>, String) {
        let Setup { f, request, .. } = setup_installed_offer(RoomKind::Device, Some(sdp));
        let PeerCommand::NativeConnectionOffer(intent) = request.command else {
            panic!("expected native offer");
        };
        (f, intent.connection_id)
    }

    // Keep the real Session roster and installed observer for cursor checks.
    // The fixture issues no physical offer or control.
    pub(in crate::connection_control::tests) fn device_journal_room() -> Arc<Self> {
        let room = open_room(RoomKind::Device, EndpointTransport::Quic);
        room.f
            .store
            .bind_session_writer(room.f.signal_writer.as_ref().unwrap())
            .unwrap();
        room.f
    }
}

fn setup_offer(telephone: bool, original_sdp: Option<&str>) -> Setup {
    setup_installed_offer(RoomKind::Signal { telephone }, original_sdp)
}

fn setup_installed_offer(kind: RoomKind, original_sdp: Option<&str>) -> Setup {
    let transport = if original_sdp.is_some() {
        EndpointTransport::Webrtc
    } else {
        EndpointTransport::Quic
    };
    let Room {
        f,
        mut request,
        invite,
        phone,
        ..
    } = open_room(kind, transport);
    let writer = f.signal_writer.as_ref().unwrap();
    if let Some(sdp) = original_sdp {
        let PeerCommand::NativeConnectionOffer(offer) = &mut request.command else {
            panic!()
        };
        offer.offer["substrate"] = json!("websocket+webrtc");
        offer.offer["substrate_setup"] = json!({"kind":"websocket+webrtc","sdp":sdp});
        // The first WebRTC preparation already needs protected custody.
        f.store.bind_session_writer(writer).unwrap();
    }
    let (_, native) = native_wire::offer_statements::complete_offer(&f, 0, &request, &mut |_| {});
    if original_sdp.is_none() {
        // This controlled QUIC offer is the incumbent. Do not route resumption
        // of that same attempt into the Service offer namespace.
        f.store.bind_session_writer(writer).unwrap();
    }
    Setup {
        f,
        native,
        request,
        invite,
        phone,
    }
}

fn provision_keys(f: &Fixture) {
    let writer = f.signal_writer.as_ref().unwrap();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    for key in &f.keys {
        let id = f.store.revalidate(key).unwrap().identity_id;
        let known = f.store.identity_durable_keys(&id).unwrap();
        if known.keys.is_some() {
            continue;
        }
        let principal = id.clone();
        let owner = rt
            .block_on(writer.write(move |tx| {
                let tenant = match tx.reads().tenant_by_id(&known.tenant_id)? {
                    Some(tenant) => tenant,
                    None => tx.provision_tenant(&known.tenant_id)?,
                };
                match tx.reads().principal_by_id(tenant, &principal)? {
                    Some(owner) => Ok(owner),
                    None => tx.provision_principal(tenant, &principal),
                }
            }))
            .unwrap()
            .value;
        f.store
            .record_identity_durable_keys(&id, owner.tenant().get(), owner.get())
            .unwrap();
    }
}

fn provision_phone(f: &mut Fixture) -> String {
    let identity = f.store.revalidate(&f.keys[1]).unwrap().identity_id;
    f.keys[1] = f
        .store
        .issue(&identity, Scope::operator(), crate::now() + 600)
        .unwrap()
        .id;
    let ProvisioningOutcome::Endpoint {
        endpoint_id,
        revision,
        ..
    } = f
        .store
        .execute_provisioning(
            &f.admin,
            ProvisioningCommand::Endpoint {
                operation_id: "signal-phone".into(),
                identity_id: identity,
                device: DeviceSpec {
                    id: "signal-phone-device".into(),
                    kind: "telephone".into(),
                    platform: "isolated-fixture".into(),
                },
                transport: EndpointTransport::Telephone,
                address: "+15555550111".into(),
                capabilities: vec!["audio".into()],
                secret_ref: Some("signal-trunk".into()),
            },
        )
        .unwrap()
    else {
        panic!()
    };
    f.store
        .execute_provisioning(
            &f.admin,
            ProvisioningCommand::VerifyEndpoint {
                operation_id: "verify-signal-phone".into(),
                endpoint_id: endpoint_id.clone(),
                expected_revision: revision,
                evidence_ref: "controlled-store-fixture".into(),
            },
        )
        .unwrap();
    endpoint_id
}

struct Owner {
    device: bool,
    // The installation registry keeps weak references. Retain the published
    // directory with the roster, never the admission's permission guards.
    _directory: Option<crate::RuntimeSessionDirectory>,
    routes: Session,
    roster: SessionMembership,
    invitation: Option<Arc<RuntimeInvitation>>,
    accepted: std::collections::BTreeMap<String, Value>,
    created: i64,
    phone: Option<crate::RuntimeTelephoneFlow>,
}

impl Owner {
    fn new(invite: &Request) -> Self {
        Self {
            device: false,
            _directory: None,
            routes: Session::new(8),
            roster: SessionMembership::new(
                ConversationId::new(&invite.conversation_id).unwrap(),
                SessionId::new(&invite.session_id).unwrap(),
                Default::default(),
            ),
            invitation: None,
            accepted: Default::default(),
            created: crate::now(),
            phone: None,
        }
    }

    fn grant(&self, member: &MemberView) -> Grant {
        Grant {
            conversation: self.roster.conversation().clone(),
            session: self.roster.session().clone(),
            participant: ParticipantId::new(&member.participant_id).unwrap(),
            identity: IdentityId::new(&member.identity_id).unwrap(),
            epoch: member.membership_epoch,
            role: Role::new(&member.role).unwrap(),
        }
    }

    fn apply(
        &mut self,
        store: &Store,
        proof: &RuntimeSessionAdmission,
        request: &Request,
        record_id: String,
        now: i64,
    ) -> Result<(OperationRecord, SessionView)> {
        let issuer = &proof.member;
        if !proof.current()
            || self.roster.session().as_str() != request.session_id
            || self.roster.conversation().as_str() != request.conversation_id
        {
            return Err(Error::forbidden());
        }
        let original = Original {
            id: OriginalId::new(&request.operation_id).unwrap(),
            digest: hex::encode(Sha256::digest(serde_jcs::to_vec(&request).unwrap())),
        };
        let grant = self.grant(issuer);
        let capabilities = match &request.action {
            Action::Invite {
                participants,
                capabilities,
                ..
            } if self.invitation.is_none() && request.expected_revision.is_none() => {
                self.created = now;
                let invited = participants
                    .iter()
                    .map(|pid| proof.resolve(pid).map(|row| self.grant(&row.member)))
                    .collect::<Result<Vec<_>>>()?;
                let targets = invited
                    .iter()
                    .map(|g| (g.participant.as_str().to_owned(), g.epoch))
                    .collect();
                let resources = invited
                    .iter()
                    .map(|g| g.identity.as_str().to_owned())
                    .chain(std::iter::once(issuer.identity_id.clone()))
                    .collect();
                let answer = self
                    .roster
                    .open(&mut self.routes, &original, grant, invited)
                    .map_err(|_| Error::forbidden())?;
                assert!(answer.decision().unwrap().intent.is_some());
                self.invitation = Some(Arc::new(RuntimeInvitation {
                    request: request.clone(),
                    gateway_digest: proof.gateway_digest(),
                    issuer: issuer.identity_id.clone(),
                    participant: issuer.participant_id.clone(),
                    epoch: issuer.membership_epoch,
                    record_id: record_id.clone(),
                    resources,
                    targets,
                }));
                capabilities
            }
            Action::Accept { capabilities } => {
                if !self.roster.presence(&grant.participant).is_some_and(|p| {
                    p.identity == grant.identity
                        && p.epoch == grant.epoch
                        && p.state == PresenceState::Invited
                }) {
                    return Err(Error::forbidden());
                }
                let answer = self
                    .roster
                    .accept(
                        &mut self.routes,
                        &original,
                        &membership::Actor::member(grant.identity),
                        request.expected_revision,
                    )
                    .map_err(|_| Error::forbidden())?;
                assert!(answer.decision().unwrap().intent.is_some());
                capabilities
            }
            _ => return Err(Error::forbidden()),
        };
        self.accepted
            .insert(issuer.participant_id.clone(), capabilities.clone());
        let roster = self.projection(proof, now)?;
        let view = roster.session.clone();
        store.publish_runtime_roster(roster)?;
        self._directory = Some(proof.directory());
        let result = Outcome::SessionControl(ControlOutcome {
            action: request.action.name().into(),
            operation_id: request.operation_id.clone(),
            session: view.clone(),
            codec_reconciliation: None,
        });
        let receipt = OperationRecord {
            operation_id: request.operation_id.clone(),
            record_id,
            command_type: request.action.required_scope().into(),
            conversation_id: Some(request.conversation_id.clone()),
            session_id: Some(request.session_id.clone()),
            connection_id: None,
            expected_revision: request.expected_revision,
            subscription_record_id: None,
            state: OperationState::Completed,
            revision: 0,
            expires_at: None,
            created_at: view.updated_at,
            updated_at: view.updated_at,
            cancel_requested: false,
            result: Some(serde_json::to_value(result).unwrap()),
            problem: None,
            effects: vec![],
            causal_event_ids: vec![],
            events_omitted: 0,
        };
        Ok((receipt, view))
    }

    fn projection(&self, proof: &RuntimeSessionAdmission, now: i64) -> Result<RuntimeRoster> {
        let invitation = self.invitation.as_ref().unwrap();
        let Action::Invite {
            medium,
            intent,
            capabilities,
            ..
        } = &invitation.request.action
        else {
            unreachable!()
        };
        let mut members = Vec::new();
        for (pid, p) in self.roster.presences() {
            let member = proof.resolve(pid.as_str())?.member.clone();
            if !member.active
                || member.membership_epoch != p.epoch
                || member.identity_id != p.identity.as_str()
            {
                return Err(Error::forbidden());
            }
            let state = match p.state {
                PresenceState::Invited => "invited",
                PresenceState::Accepted => "present",
                _ => return Err(Error::forbidden()),
            };
            members.push(RuntimeRosterMember {
                invitation: (pid.as_str() != invitation.participant).then(|| invitation.clone()),
                member,
                state: state.into(),
                role: p.role.as_str().into(),
                accepted: self.accepted.get(pid.as_str()).cloned(),
            });
        }
        let state = match self.roster.phase() {
            membership::Phase::Invited => "invited",
            membership::Phase::Accepted => "accepted",
            _ => return Err(Error::forbidden()),
        };
        let view = SessionView {
            id: self.roster.session().as_str().into(),
            conversation_id: self.roster.conversation().as_str().into(),
            state: state.into(),
            media: connect_protocol::session_control::media(medium)?,
            intent: Some(intent.clone()),
            capabilities_offer: Some(capabilities.clone()),
            codec_preferences: vec![],
            is_main: true,
            revision: self.roster.revision(),
            topology_revision: self.roster.revision(),
            created_at: self.created,
            updated_at: now,
            ended_reason: None,
        };
        if !proof.current() {
            return Err(Error::forbidden());
        }
        Ok(RuntimeRoster {
            closed: false,
            codec_policy: None,
            record_retention: None,
            terminal_reason_code: None,
            record_connections: vec![],
            counterpart_identity: proof
                .resolve(&invitation.targets[0].0)?
                .member
                .identity_id
                .clone(),
            session: view,
            reconnect_deadline: None,
            initiator_identity: invitation.issuer.clone(),
            conversation_k: proof.conversation_k,
            conversation_revision: proof.revision,
            tenant: proof.tenant.clone(),
            members,
        })
    }
}

// These are the confirmed fixture commands, not physical readiness. Reopen
// a new roster against fresh credentials and the exact original appearances.
// Signal recovery itself still reads only the real durable Store file.
pub(super) fn restore(
    store: &Store,
    history: &SignalHistory,
) -> Arc<dyn crate::RuntimeSessionMedia> {
    store.load_runtime_memberships().unwrap();
    let history = history.lock().unwrap();
    let mut owner = Owner::new(&history[0].1);
    for (credential, request, expected, receipt) in history.iter() {
        let proof = store
            .admit_runtime_session(credential, request, None)
            .unwrap();
        assert_eq!(&proof.member, expected);
        let (replayed, _) = owner
            .apply(
                store,
                &proof,
                request,
                receipt.record_id.clone(),
                receipt.updated_at,
            )
            .unwrap();
        assert_eq!(&replayed, receipt);
    }
    assert!(owner.phone.is_none());
    let owner = Arc::new(Mutex::new(owner));
    observe(store, &owner);
    owner
}

fn observe(store: &Store, owner: &Arc<Mutex<Owner>>) {
    let media: Arc<dyn crate::RuntimeSessionMedia> = owner.clone();
    store.install_runtime_media(Arc::downgrade(&media)).unwrap();
}

// Observe exactly one bound SIP leg. No unrelated Session history, native
// flow or lifecycle fact is supplied by this component fixture.
impl crate::RuntimeSessionMedia for Mutex<Owner> {
    fn connected(&self, sid: &str, flow: crate::RuntimeTelephoneFlow) -> Result<()> {
        let mut owner = self.lock().unwrap();
        let pid =
            ParticipantId::new(&flow.connection.participant_id).map_err(|_| Error::forbidden())?;
        if owner.roster.session().as_str() != sid
            || owner.phone.is_some()
            || flow.connection.transport != "sip-interop"
            || flow.generation != 1
            || flow.replaces.is_some()
            || flow.runtime_connection_id.is_empty()
            || flow.connection.connid.is_empty()
            || flow.expires <= crate::now()
            || !owner.roster.presence(&pid).is_some_and(|p| {
                p.epoch == flow.membership_epoch && p.state == PresenceState::Accepted
            })
        {
            return Err(Error::forbidden());
        }
        owner.phone = Some(flow);
        Ok(())
    }
    fn retired(&self, sid: &str, runtime: &str, generation: u64) {
        let mut owner = self.lock().unwrap();
        if owner.roster.session().as_str() == sid
            && owner
                .phone
                .as_ref()
                .is_some_and(|f| f.runtime_connection_id == runtime && f.generation == generation)
        {
            owner.phone = None;
        }
    }
    fn status(&self, sid: &str) -> Option<crate::RuntimeSessionStatus> {
        let owner = self.lock().unwrap();
        (owner.roster.session().as_str() == sid).then(|| crate::RuntimeSessionStatus {
            conversation: owner.roster.conversation().as_str().into(),
            connected: owner
                .phone
                .as_ref()
                .is_some_and(|f| f.expires > crate::now()),
            terminal: matches!(owner.roster.phase(), membership::Phase::Ended(_)),
            deadline: None,
        })
    }
    fn subjects(&self, after: &str, limit: usize) -> Vec<String> {
        let owner = self.lock().unwrap();
        let sid = owner.roster.session().as_str();
        (limit > 0 && sid > after)
            .then(|| sid.to_owned())
            .into_iter()
            .collect()
    }
    fn wake(&self, _: &str) {}
    fn joined(&self, _: &str, _: &str, _: u64) -> bool {
        false
    }
    fn snapshot_ready(&self, cid: &str) -> bool {
        let owner = self.lock().unwrap();
        owner.device && owner.roster.conversation().as_str() == cid
    }
    fn journal(
        &self,
        _: i64,
        _: i64,
        _: &[u8],
        _: &crate::Actor,
        _: &str,
        _: u64,
    ) -> Result<
        Option<(
            String,
            connect_protocol::events::JournalData,
            Option<String>,
        )>,
    > {
        Err(Error::forbidden())
    }
    fn event(
        &self,
        _: &str,
        _: &str,
    ) -> Option<(connect_protocol::events::JournalData, Vec<MemberView>)> {
        None
    }
}

impl Store {
    /// A Store-level media fixture uses the same Session reducer and public
    /// command admission as the signal fixture. Hold the joined reader only
    /// for setup so the command closure cannot retain the installation.
    pub(crate) fn task_media_host_for_test(&self) -> Arc<Store> {
        let reader = Arc::new(Store::open(self.path(), self.limits().clone()).unwrap());
        let weak = Arc::downgrade(&reader);
        let owner = Mutex::new(None::<Owner>);
        self.install_runtime_session_commands(move |credential, mut request, implicit| {
            let store = weak.upgrade().ok_or_else(Error::storage)?;
            // Mirror the routed adapter. Translated replies have no wire
            // revision, so bind them to the current roster in this owner turn.
            let mut owner = owner.lock().map_err(|_| Error::storage())?;
            if implicit.is_some() && !matches!(request.action, Action::Invite { .. }) {
                request.expected_revision = Some(
                    owner
                        .as_ref()
                        .ok_or_else(Error::forbidden)?
                        .roster
                        .revision(),
                );
            }
            request.normalize()?;
            let proof = store.admit_runtime_session(&credential, &request, None)?;
            if implicit.as_deref() != Some(proof.member.identity_id.as_str()) {
                return Err(Error::forbidden());
            }
            owner.get_or_insert_with(|| Owner::new(&request)).apply(
                &store,
                &proof,
                &request,
                format!("opr_{}", uuid::Uuid::new_v4().simple()),
                crate::now(),
            )
        })
        .unwrap();
        reader
    }
}
