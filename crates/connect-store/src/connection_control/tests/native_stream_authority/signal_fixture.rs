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

mod consultation;
mod lifecycle;
mod movement;
mod native_finish;
mod registration;
mod topology;
pub(super) use registration::{
    commanded_pair, commanded_trio, gateway_pair_room, gateway_room, native_pair,
    signal_pair_roster, signal_trio, signal_trio_late_listener, unpublished, withheld_source,
    CodecPair,
};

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
    Gateway,
    GatewayPair,
    NativePair,
    NativeTrio,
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
    let telephone = matches!(
        kind,
        RoomKind::Signal { telephone: true } | RoomKind::Gateway | RoomKind::GatewayPair
    );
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
    if matches!(kind, RoomKind::NativeTrio) {
        scope.operations.push("session.consult".into());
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
    if matches!(kind, RoomKind::NativeTrio | RoomKind::Gateway) {
        // The Gateway room's second person answers by telephone.
        let first = if telephone { 2 } else { 1 };
        for actor in first..3 {
            let person = f.store.revalidate(&f.keys[actor]).unwrap().identity_id;
            let mut scope = Scope::collaboration(vec!["*".into()]);
            scope
                .operations
                .extend(["dtmf.receive".into(), "stream.subscribe".into()]);
            f.keys[actor] = f
                .store
                .issue(&person, scope, crate::now() + 600)
                .unwrap()
                .id;
            let _ = f.native_request_for(actor, 600, "signal-recipient");
        }
    }
    let mut request = f.native_request(600);
    let participants = if movement || device || pair || matches!(kind, RoomKind::GatewayPair) {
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
            let fixture = fixture.upgrade().ok_or_else(Error::storage)?;
            let proof = fixture
                .store
                .admit_runtime_session(&credential, &request, None)?;
            // An explicit SessionControl names no issuer. The answer of a phone
            // does, and it must be the admitted member's own.
            if implicit
                .as_deref()
                .is_some_and(|issuer| issuer != proof.member.identity_id)
            {
                return Err(Error::forbidden());
            }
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

pub(in crate::connection_control::tests) fn provision_keys(f: &Fixture) {
    let identities = f
        .keys
        .iter()
        .map(|key| f.store.revalidate(key).unwrap().identity_id)
        .collect::<Vec<_>>();
    provision_identities(&f.store, f.signal_writer.as_ref().unwrap(), &identities);
}

/// Record each identity's durable tenant and principal, provisioning them
/// through `writer` when absent, as an installation does on activation.
fn provision_identities(store: &Store, writer: &connect_durable::Durable, identities: &[String]) {
    // Async tests build their fixture on a runtime thread, where a nested
    // runtime cannot block. Drive the same durable writes on a scoped thread.
    if tokio::runtime::Handle::try_current().is_ok() {
        return std::thread::scope(|scope| {
            scope
                .spawn(|| provision_identities(store, writer, identities))
                .join()
                .unwrap()
        });
    }
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    for id in identities {
        let known = store.identity_durable_keys(id).unwrap();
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
        store
            .record_identity_durable_keys(id, owner.tenant().get(), owner.get())
            .unwrap();
    }
}

impl Store {
    /// Start the Store-level test Session host as the connection-control
    /// fixture does: provision every credentialed identity's durable keys
    /// through the installation's journal writer, release that writer (a
    /// test may bind its own), load the runtime memberships and install the
    /// host as the Session command and media owner. Hold both returned
    /// values while the fixture serves Session commands.
    pub(crate) fn session_host_for_test(&self) -> TaskSessionHost {
        let identities = {
            let c = self.connection().unwrap();
            let mut q = c
                .prepare("SELECT DISTINCT identity_id FROM credentials ORDER BY identity_id")
                .unwrap();
            let rows = q.query_map([], |r| r.get::<_, String>(0)).unwrap();
            rows.collect::<rusqlite::Result<Vec<_>>>().unwrap()
        };
        let writer = super::open_signal_writer(self);
        provision_identities(self, &writer, &identities);
        drop(writer);
        self.load_runtime_memberships().unwrap();
        self.task_media_host_observed_for_test()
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

struct UpgradeReceipt {
    request: Request,
    issuer: Grant,
    receipt: OperationRecord,
    view: SessionView,
}

struct Owner {
    device: bool,
    // Active engagement is the runtime owner's observation of every
    // accepted Participant's flow. A Store fixture marks it explicitly.
    engaged: bool,
    upgrade: Option<UpgradeReceipt>,
    opening: Option<UpgradeReceipt>,
    added_media: Vec<String>,
    // The installation registry keeps weak references. Retain the published
    // directory with the roster, never the admission's permission guards.
    _directory: Option<crate::RuntimeSessionDirectory>,
    routes: Session,
    roster: SessionMembership,
    invitation: Option<Arc<RuntimeInvitation>>,
    /// A participant invited after the opening keeps its own source.
    later: std::collections::HashMap<String, Arc<RuntimeInvitation>>,
    accepted: std::collections::BTreeMap<String, Value>,
    created: i64,
    phone: Option<crate::RuntimeTelephoneFlow>,
    public_loss_deadline: Option<i64>,
    // The exact Session originals this owner committed for consultations and
    // movements, with what each one published. The host decodes only these.
    committed: Vec<CommittedControl>,
}

struct CommittedControl {
    body: Vec<u8>,
    issuer: String,
    operation: Option<String>,
    data: connect_protocol::events::JournalData,
}

// This fixture has no physical edges. A membership change whose decision
// would withdraw an actual route is refused, never claimed as joined.
fn unobserved(answer: &membership::Answer) -> Result<()> {
    let decision = answer.decision().ok_or_else(Error::forbidden)?;
    // Revision hints are notifications, not physical withdrawal.
    if decision.effects.iter().all(|effect| match effect {
        connect_session_runtime::Effect::FenceRoutes {
            removed, senders, ..
        } => removed.is_empty() && senders.is_empty(),
        connect_session_runtime::Effect::Hint { .. } => true,
        _ => false,
    }) {
        Ok(())
    } else {
        Err(Error::forbidden())
    }
}

impl Owner {
    fn new(invite: &Request) -> Self {
        Self {
            device: false,
            engaged: false,
            upgrade: None,
            opening: None,
            added_media: Vec::new(),
            _directory: None,
            routes: Session::new(8),
            roster: SessionMembership::new(
                ConversationId::new(&invite.conversation_id).unwrap(),
                SessionId::new(&invite.session_id).unwrap(),
                Default::default(),
            ),
            invitation: None,
            later: Default::default(),
            accepted: Default::default(),
            created: crate::now(),
            phone: None,
            public_loss_deadline: None,
            committed: Vec::new(),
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
        self.apply_bound(store, proof, request, record_id, now, None)
    }

    fn apply_bound(
        &mut self,
        store: &Store,
        proof: &RuntimeSessionAdmission,
        request: &Request,
        record_id: String,
        now: i64,
        task: Option<crate::RuntimeTaskSession>,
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
        if let Some(prior) = self
            .upgrade
            .as_ref()
            .filter(|u| u.request.operation_id == request.operation_id)
        {
            if &prior.request != request || prior.issuer != grant {
                return Err(Error::forbidden());
            }
            return Ok((prior.receipt.clone(), prior.view.clone()));
        }
        let resolved = proof.resolved_request(request)?;
        if let Some(prior) = self
            .opening
            .as_ref()
            .filter(|p| p.request.operation_id == request.operation_id)
        {
            if &prior.request != request
                || prior.issuer != grant
                || self.invitation.as_ref().is_none_or(|i| {
                    i.resources
                        .iter()
                        .any(|id| !proof.actor.permits_recipient(id))
                })
            {
                return Err(Error::forbidden());
            }
            return Ok((prior.receipt.clone(), prior.view.clone()));
        }
        let capabilities = match &resolved.action {
            Action::Invite {
                participants,
                medium,
                capabilities,
                ..
            } if self.invitation.is_none() && request.expected_revision.is_none() => {
                // As the service host does: at least one kind of the medium
                // must name a codec this installation carries.
                let kinds = connect_protocol::session_control::media(medium)?;
                if !crate::session_control::supports(capabilities, capabilities, &kinds) {
                    return Err(Error::new(
                        "unsupported-feature",
                        "Session media profile is unavailable",
                    ));
                }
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
                Some(capabilities)
            }
            // As the service host does, a manager may invite more people to an
            // open Session, or somebody who left it.
            Action::Invite { participants, .. } if request.expected_revision.is_some() => {
                let invited = participants
                    .iter()
                    .map(|pid| proof.resolve(pid).map(|row| self.grant(&row.member)))
                    .collect::<Result<Vec<_>>>()?;
                let source = Arc::new(RuntimeInvitation {
                    request: request.clone(),
                    gateway_digest: proof.gateway_digest(),
                    issuer: issuer.identity_id.clone(),
                    participant: issuer.participant_id.clone(),
                    epoch: issuer.membership_epoch,
                    record_id: record_id.clone(),
                    resources: invited
                        .iter()
                        .map(|g| g.identity.as_str().to_owned())
                        .chain(std::iter::once(issuer.identity_id.clone()))
                        .collect(),
                    targets: invited
                        .iter()
                        .map(|g| (g.participant.as_str().to_owned(), g.epoch))
                        .collect(),
                });
                let answer = self
                    .roster
                    .invite(
                        &mut self.routes,
                        &original,
                        &membership::Actor::member(grant.identity),
                        request.expected_revision,
                        invited,
                    )
                    .map_err(|_| Error::forbidden())?;
                unobserved(&answer)?;
                for (pid, _) in &source.targets {
                    self.accepted.remove(pid);
                    self.later.insert(pid.clone(), source.clone());
                }
                None
            }
            Action::Accept { capabilities } => {
                if let Some(Action::Invite {
                    medium,
                    capabilities: offer,
                    ..
                }) = self.invitation.as_ref().map(|v| &v.request.action)
                {
                    if medium == "voice"
                        && !crate::session_control::supports(offer, capabilities, &["audio".into()])
                    {
                        return Err(Error::new(
                            "unsupported-feature",
                            "Session codec was not offered",
                        ));
                    }
                }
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
                Some(capabilities)
            }
            Action::Upgrade { media } if self.engaged => {
                self.upgrade_media(proof, request, original, &grant, media)?;
                None
            }
            Action::End {
                reason_code,
                reason,
            } if self.phone.is_none() => {
                // The Store's own End admission: the caller must reach
                // everyone that this ending affects.
                store
                    .require_runtime_owner()?
                    .memberships
                    .session_end(&proof.actor, request)?;
                let membership::EndDispatch::Join { ticket, effects } = self
                    .roster
                    .begin_end(
                        &mut self.routes,
                        &original,
                        &membership::Actor::member(grant.identity),
                        request.expected_revision,
                        (*reason_code).try_into().map_err(|_| Error::forbidden())?,
                        reason,
                    )
                    .map_err(|_| Error::forbidden())?
                else {
                    return Err(Error::forbidden());
                };
                // This fixture has no physical edges. Never claim that an
                // unobserved media withdrawal has joined.
                if !matches!(effects.as_slice(),
                    [connect_session_runtime::Effect::FenceRoutes { removed, senders, .. }]
                        if removed.is_empty() && senders.is_empty())
                {
                    return Err(Error::forbidden());
                }
                self.roster
                    .end_joined(&mut self.routes, &ticket, true)
                    .map_err(|_| Error::forbidden())?;
                None
            }
            Action::Leave { participant_id } => {
                let target = ParticipantId::new(participant_id).map_err(|_| Error::forbidden())?;
                let answer = self
                    .roster
                    .leave(
                        &mut self.routes,
                        &original,
                        &membership::Actor::member(grant.identity),
                        request.expected_revision,
                        &target,
                    )
                    .map_err(|_| Error::forbidden())?;
                unobserved(&answer)?;
                // Nothing else observes the departed member's phone here.
                self.phone
                    .take_if(|flow| flow.connection.participant_id == *participant_id);
                None
            }
            Action::Role {
                participant_id,
                role,
            } => {
                let target = ParticipantId::new(participant_id).map_err(|_| Error::forbidden())?;
                let answer = self
                    .roster
                    .set_role(
                        &mut self.routes,
                        &original,
                        &membership::Actor::member(grant.identity),
                        request.expected_revision,
                        &target,
                        Role::new(role).map_err(|_| Error::forbidden())?,
                    )
                    .map_err(|_| Error::forbidden())?;
                unobserved(&answer)?;
                None
            }
            _ => return Err(Error::forbidden()),
        };
        if let Some(capabilities) = capabilities {
            self.accepted
                .insert(issuer.participant_id.clone(), capabilities.clone());
        }
        let roster = self.projection(proof, now)?;
        let view = roster.session.clone();
        if task.is_some() || proof.gateway_digest().is_some() {
            use connect_durable::session_journal::{Delivery, Fact, Phase};
            let writer = crate::transitions::native_streams::witness::writer(store)?;
            let key = connect_durable::movement_ledger::session_address(
                proof.tenant_k,
                proof.conversation_k,
                &request.session_id,
            );
            let mut deliveries = Vec::new();
            for row in &roster.members {
                deliveries.push(Delivery {
                    recipient_k: proof.resolve(&row.member.identity_id)?.principal_k,
                    membership_epoch: Some(row.member.membership_epoch.try_into().unwrap()),
                    projection: 1,
                });
            }
            deliveries.sort_unstable_by_key(|d| d.recipient_k);
            // The Store fixture drives the checked runtime membership turn
            // and real paired writer. Service catalog replay has its own test.
            let body = serde_json::to_vec(&match &task {
                Some(task)=>json!({"task_intent": task.intent(), "request": request}),
                None=>json!({"gateway_digest":proof.gateway_digest(),"original_request":request,"request":resolved}),
            }).unwrap();
            let parent = Fact {
                tenant_k: proof.tenant_k,
                conversation_k: Some(proof.conversation_k),
                session_k: Some(key),
                subject_kind: 7,
                subject_k: key,
                actor_k: proof.resolve(&issuer.identity_id)?.principal_k,
                revision: Some(view.topology_revision.try_into().unwrap()),
                occurred_ms: now * 1000,
                phase: Phase::Immediate {
                    mutation_id: request.operation_id.clone(),
                    digest: Sha256::digest(&body).into(),
                },
                body,
                deliveries,
            };
            if let Some(mut task) = task {
                let receipt = task.stage(&writer, &parent, &view)?;
                let admission = task.admission().clone();
                let written = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap()
                    .block_on(writer.write(move |tx| {
                        let seq = tx.append_task_session(&[parent, receipt])?;
                        tx.guard_session_commit(move || admission.current())?;
                        Ok(seq[0])
                    }))
                    .map_err(|error| match error {
                        connect_durable::Error::Busy => {
                            Error::new("capacity-exceeded", "Task journal capacity exhausted")
                        }
                        _ => Error::storage(),
                    })?;
                task.publish(written.value)?;
            } else {
                let admission = proof.clone();
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap()
                    .block_on(writer.write(move |tx| {
                        tx.append_session_facts(&[parent])?;
                        tx.guard_session_commit(move || admission.current())
                    }))
                    .map_err(|_| Error::storage())?;
            }
        }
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
            custody: None,
            events_omitted: 0,
        };
        if matches!(request.action, Action::Invite { .. }) && request.expected_revision.is_none() {
            self.opening = Some(UpgradeReceipt {
                request: request.clone(),
                issuer: self.grant(issuer),
                receipt: receipt.clone(),
                view: view.clone(),
            });
        }
        if matches!(request.action, Action::Upgrade { .. }) {
            self.upgrade = Some(UpgradeReceipt {
                request: request.clone(),
                issuer: self.grant(issuer),
                receipt: receipt.clone(),
                view: view.clone(),
            });
        }
        Ok((receipt, view))
    }

    // Keep this controlled owner on the runtime's v3 proposal and
    // application decisions. A rejected observation publishes no preview.
    fn upgrade_media(
        &mut self,
        proof: &RuntimeSessionAdmission,
        request: &Request,
        original: Original,
        grant: &Grant,
        media: &[String],
    ) -> Result<()> {
        use connect_orchestration::typed::connection_selection::{
            step, Event, GuardValues, SessionEngagement, SessionUpdate, State,
        };
        let (mut roster, mut routes) = self
            .roster
            .preview_for_test(&self.routes)
            .map_err(|_| Error::forbidden())?;
        let proposal = membership::MembershipRequest {
            original,
            actor: membership::Actor::member(grant.identity.clone()),
            expected: request.expected_revision,
            deadline: u64::MAX,
            action: membership::MembershipAction::Parameters { codec: false },
        };
        let answer = roster
            .decide_for_test(&mut routes, &proposal)
            .map_err(|_| Error::forbidden())?;
        unobserved(&answer)?;
        let intent = answer
            .decision()
            .and_then(|d| d.intent.as_ref())
            .ok_or_else(Error::forbidden)?;
        let Action::Invite { capabilities, .. } = &self
            .invitation
            .as_ref()
            .ok_or_else(Error::forbidden)?
            .request
            .action
        else {
            return Err(Error::forbidden());
        };
        let accepted = self
            .accepted
            .get(grant.participant.as_str())
            .ok_or_else(Error::forbidden)?;
        let compatible = media.iter().all(|kind| {
            capabilities
                .get(kind)
                .and_then(Value::as_array)
                .is_some_and(|offer| {
                    accepted
                        .get(kind)
                        .and_then(Value::as_array)
                        .is_some_and(|answer| answer.iter().any(|codec| offer.contains(codec)))
                })
        });
        let (_, row) = step(
            State {
                session_engagement: SessionEngagement::Active,
                session_update: SessionUpdate::Preparing,
                ..Default::default()
            },
            Event::SessionUpdateApplied,
            &GuardValues {
                event_custody_matches_fact_custody: request.operation_id == intent.original.as_str()
                    && intent.session.as_ref().is_some_and(|id| id.as_str() == request.session_id)
                    && request.conversation_id == intent.conversation.as_str(),
                event_applied_witness: compatible && matches!(&intent.fact,
                    membership::Fact::SessionPolicyChanged { by, codec: false } if by == &grant.participant),
                ..Default::default()
            },
        ).map_err(|_| Error::forbidden())?;
        if row.effects != [connect_orchestration::Effect::JournalRecordSessionUpdate]
            || !proof.current()
        {
            return Err(Error::forbidden());
        }
        self.roster = roster;
        self.routes = routes;
        self.added_media.extend_from_slice(media);
        Ok(())
    }

    fn projection(&self, proof: &RuntimeSessionAdmission, now: i64) -> Result<RuntimeRoster> {
        if !proof.current() {
            return Err(Error::forbidden());
        }
        let directory = proof.directory();
        let roster = self.published(&directory, now)?;
        directory
            .current()
            .then_some(roster)
            .ok_or_else(Error::forbidden)
    }

    /// The roster from a pinned directory, current or not. The commit of a
    /// role change withdraws its own directory before the roster is published.
    fn published(&self, proof: &crate::RuntimeSessionDirectory, now: i64) -> Result<RuntimeRoster> {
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
                PresenceState::Left => "left",
                PresenceState::Removed => "removed",
            };
            members.push(RuntimeRosterMember {
                invitation: (pid.as_str() != invitation.participant).then(|| {
                    let later = self.later.get(pid.as_str());
                    later.unwrap_or(invitation).clone()
                }),
                member,
                state: state.into(),
                role: p.role.as_str().into(),
                accepted: self.accepted.get(pid.as_str()).cloned(),
            });
        }
        let state = match self.roster.phase() {
            membership::Phase::Invited => "invited",
            membership::Phase::Accepted if self.engaged => "active",
            membership::Phase::Accepted => "accepted",
            membership::Phase::Ended(membership::EndKind::Ended) => "ended",
            _ => return Err(Error::forbidden()),
        };
        let mut media = connect_protocol::session_control::media(medium)?;
        media.extend_from_slice(&self.added_media);
        media.sort();
        media.dedup();
        let view = SessionView {
            id: self.roster.session().as_str().into(),
            conversation_id: self.roster.conversation().as_str().into(),
            state: state.into(),
            media,
            intent: Some(intent.clone()),
            capabilities_offer: Some(capabilities.clone()),
            codec_preferences: vec![],
            is_main: true,
            revision: self.roster.revision(),
            topology_revision: self.roster.revision(),
            created_at: self.created,
            updated_at: now,
            ended_reason: self.roster.ending().map(|end| end.reason.to_string()),
        };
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

impl Owner {
    fn media_connected(&mut self, sid: &str, flow: crate::RuntimeTelephoneFlow) -> Result<()> {
        let pid =
            ParticipantId::new(&flow.connection.participant_id).map_err(|_| Error::forbidden())?;
        if self.roster.session().as_str() != sid
            || self.phone.is_some()
            || flow.connection.transport != "sip-interop"
            || flow.generation != 1
            || flow.replaces.is_some()
            || flow.runtime_connection_id.is_empty()
            || flow.connection.connid.is_empty()
            || flow.expires <= crate::now()
            || !self.roster.presence(&pid).is_some_and(|p| {
                p.epoch == flow.membership_epoch && p.state == PresenceState::Accepted
            })
        {
            return Err(Error::forbidden());
        }
        self.phone = Some(flow);
        Ok(())
    }
    fn media_retired(&mut self, sid: &str, runtime: &str, generation: u64) {
        if self.roster.session().as_str() == sid
            && self
                .phone
                .as_ref()
                .is_some_and(|f| f.runtime_connection_id == runtime && f.generation == generation)
        {
            self.phone = None;
        }
    }
    fn media_status(&self, sid: &str) -> Option<crate::RuntimeSessionStatus> {
        (self.roster.session().as_str() == sid).then(|| crate::RuntimeSessionStatus {
            conversation: self.roster.conversation().as_str().into(),
            connected: self
                .phone
                .as_ref()
                .is_some_and(|f| f.expires > crate::now()),
            terminal: matches!(self.roster.phase(), membership::Phase::Ended(_)),
            deadline: self.public_loss_deadline,
        })
    }
}

// Observe exactly one bound SIP leg. No unrelated Session history, native
// flow or lifecycle fact is supplied by this component fixture.
impl crate::RuntimeSessionMedia for Mutex<Owner> {
    fn connected(&self, sid: &str, flow: crate::RuntimeTelephoneFlow) -> Result<()> {
        self.lock().unwrap().media_connected(sid, flow)
    }
    fn retired(&self, sid: &str, runtime: &str, generation: u64) {
        self.lock().unwrap().media_retired(sid, runtime, generation)
    }
    fn status(&self, sid: &str) -> Option<crate::RuntimeSessionStatus> {
        self.lock().unwrap().media_status(sid)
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

/// The Store-level test host's Sessions, observed as the service host's
/// media owner. Each command publishes its roster before it returns, so no
/// committed Session entry is ever pending publication. It decodes only the
/// Session originals that consultation joins and movements committed, and
/// refuses every other one. It supplies no physical flow.
pub(crate) struct HostedSessions(Mutex<std::collections::HashMap<String, Owner>>);

impl crate::RuntimeSessionMedia for HostedSessions {
    fn connected(&self, sid: &str, flow: crate::RuntimeTelephoneFlow) -> Result<()> {
        let mut owners = self.0.lock().unwrap();
        owners
            .get_mut(sid)
            .ok_or_else(Error::forbidden)?
            .media_connected(sid, flow)
    }
    fn retired(&self, sid: &str, runtime: &str, generation: u64) {
        if let Some(owner) = self.0.lock().unwrap().get_mut(sid) {
            owner.media_retired(sid, runtime, generation);
        }
    }
    fn status(&self, sid: &str) -> Option<crate::RuntimeSessionStatus> {
        self.0.lock().unwrap().get(sid)?.media_status(sid)
    }
    fn subjects(&self, after: &str, limit: usize) -> Vec<String> {
        let mut sids: Vec<_> = self
            .0
            .lock()
            .unwrap()
            .keys()
            .filter(|sid| sid.as_str() > after)
            .cloned()
            .collect();
        sids.sort_unstable();
        sids.truncate(limit);
        sids
    }
    fn wake(&self, _: &str) {}
    fn joined(&self, _: &str, _: &str, _: u64) -> bool {
        false
    }
    fn snapshot_ready(&self, _: &str) -> bool {
        true
    }
    fn journal(
        &self,
        subject: i64,
        _: i64,
        body: &[u8],
        actor: &crate::Actor,
        _: &str,
        _: u64,
    ) -> Result<
        Option<(
            String,
            connect_protocol::events::JournalData,
            Option<String>,
        )>,
    > {
        let owners = self.0.lock().unwrap();
        let Some((sid, control)) = owners
            .iter()
            .flat_map(|(sid, owner)| owner.committed.iter().map(move |c| (sid, c)))
            .find(|(_, c)| subject == 7 && c.body == body)
        else {
            return Err(Error::forbidden());
        };
        if !actor.permits("session_get") || !actor.permits_recipient(&control.issuer) {
            return Ok(None);
        }
        Ok(Some((
            sid.clone(),
            control.data.clone(),
            control
                .operation
                .clone()
                .filter(|_| control.issuer == actor.identity_id),
        )))
    }
    fn event(
        &self,
        _: &str,
        _: &str,
    ) -> Option<(connect_protocol::events::JournalData, Vec<MemberView>)> {
        None
    }
}

/// The installed test Session host: its joined reader and its owners.
/// A stopped host's Session owners, as a durable journal restore gives them.
pub(crate) struct SavedSessions(std::collections::HashMap<String, Owner>);

pub(crate) struct TaskSessionHost {
    pub(crate) reader: Arc<Store>,
    owners: Arc<HostedSessions>,
}

impl TaskSessionHost {
    /// Capture the authoritative hosted state even after a withdrawal has
    /// invalidated the former public Session reader. Never grants a lease.
    pub(crate) fn published_state_for_test(&self, sid: &str) -> Value {
        let owners = self.owners.0.lock().unwrap();
        let owner = &owners[sid];
        let members = owner
            .roster
            .presences()
            .map(|(pid, p)| {
                json!([
                    pid.as_str(),
                    p.epoch,
                    p.role.as_str(),
                    format!("{:?}", p.state),
                    owner.accepted.get(pid.as_str())
                ])
            })
            .collect::<Vec<_>>();
        json!([
            owner.roster.revision(),
            format!("{:?}", owner.roster.phase()),
            owner.engaged,
            members
        ])
    }

    /// The test has observed every public native transport's retirement.
    /// Keep the installed phone slot untouched. A public SIP appearance
    /// would still suppress the ordinary reconnect work at this deadline.
    pub(crate) fn public_loss_for_test(&self, sid: &str) {
        let mut owners = self.owners.0.lock().unwrap();
        let owner = owners.get_mut(sid).unwrap();
        assert!(owner.engaged);
        owner.public_loss_deadline = Some(chrono::Utc::now().timestamp_millis() - 1);
    }

    pub(crate) fn invited_for_test(&self, sid: &str, pid: &str) -> bool {
        let owners = self.owners.0.lock().unwrap();
        owners[sid]
            .roster
            .presence(&ParticipantId::new(pid).unwrap())
            .unwrap()
            .state
            == PresenceState::Invited
    }

    /// Capture the pre-change Session once. Guarded membership tests use the
    /// same owner publication API to apply a removal, keeping the old epoch
    /// only for historical references.
    pub(crate) fn roster_before_removal(
        &self,
        credential: &str,
        cid: &str,
        sid: &str,
    ) -> RuntimeRoster {
        let claim = crate::PeerOperationClaim {
            action: connect_protocol::transitions::OperationAction::Get {
                operation_id: "before-removal".into(),
            },
            conversation_id: Some(cid.into()),
            session_id: Some(sid.into()),
            connection_id: None,
        };
        let proof = self
            .reader
            .runtime_session_get_member(credential, &claim, cid, sid, None)
            .unwrap();
        let owners = self.owners.0.lock().unwrap();
        owners[sid].projection(&proof, crate::now()).unwrap()
    }
    /// Publish what this participant accepted, or that it accepts nothing, as
    /// the runtime owner does after its own journal commit.
    pub(crate) fn publish_accepted(
        &self,
        credential: &str,
        cid: &str,
        sid: &str,
        pid: &str,
        accepted: Option<Value>,
    ) {
        {
            let mut owners = self.owners.0.lock().unwrap();
            let held = &mut owners.get_mut(sid).unwrap().accepted;
            match accepted {
                Some(value) => drop(held.insert(pid.into(), value)),
                None => drop(held.remove(pid)),
            }
        }
        self.republish(credential, cid, sid).unwrap();
    }

    /// Publish active engagement for an accepted Session, as the runtime
    /// owner does once every accepted Participant has an observed flow. The
    /// Store fixture supplies no physical flow; this replaces the former
    /// controlled `UPDATE sessions SET state='active'` fixture step. The
    /// roster, revision and topology revision are unchanged.
    pub(crate) fn engage(&self, store: &Store, credential: &str, cid: &str, sid: &str) {
        let mut owners = self.owners.0.lock().unwrap();
        let owner = owners.get_mut(sid).unwrap();
        assert!(matches!(owner.roster.phase(), membership::Phase::Accepted));
        assert!(owner
            .roster
            .presences()
            .all(|(_, p)| p.state == PresenceState::Accepted));
        let claim = crate::PeerOperationClaim {
            action: connect_protocol::transitions::OperationAction::Get {
                operation_id: "engage-session".into(),
            },
            conversation_id: Some(cid.into()),
            session_id: Some(sid.into()),
            connection_id: None,
        };
        let proof = store
            .runtime_session_get_member(credential, &claim, cid, sid, None)
            .unwrap();
        owner.engaged = true;
        let roster = owner.projection(&proof, crate::now()).unwrap();
        store.publish_runtime_roster(roster).unwrap();
    }
}

impl Store {
    /// A Store-level media fixture uses the same Session reducer and public
    /// command admission as the signal fixture. Hold the joined reader only
    /// for setup so the command closure cannot retain the installation.
    pub(crate) fn task_media_host_for_test(&self) -> Arc<Store> {
        self.task_session_host_for_test().reader
    }

    /// The same host, also installed as the Session media owner as the
    /// service host is. Retain the returned host while the Store serves.
    pub(crate) fn task_media_host_observed_for_test(&self) -> TaskSessionHost {
        let host = self.task_session_host_for_test();
        let media: Arc<dyn crate::RuntimeSessionMedia> = host.owners.clone();
        self.install_runtime_media(Arc::downgrade(&media)).unwrap();
        host
    }

    /// Session history for a store no second reader can open, such as an
    /// ephemeral one. It has no Sessions and serves no command. Hold it
    /// while the fixture reads.
    pub(crate) fn empty_session_history_for_test(&self) -> Arc<dyn crate::RuntimeSessionMedia> {
        let media: Arc<dyn crate::RuntimeSessionMedia> =
            Arc::new(HostedSessions(Mutex::new(Default::default())));
        self.install_runtime_media(Arc::downgrade(&media)).unwrap();
        media
    }

    /// The same host as `task_media_host_for_test`, keeping its Session
    /// owners so a fixture can play the Conversation owner's republication.
    pub(crate) fn task_session_host_for_test(&self) -> TaskSessionHost {
        self.session_host_seeded(Default::default())
    }

    /// Restart the Session host on a successor installation of the same
    /// database. The successor loads the installation's memberships first,
    /// as service startup does before native recovery. The saved owners keep
    /// what a durable journal restore gives the runtime (roster, revision,
    /// invitation and acceptances); a fresh runtime has observed no physical
    /// flow, so routes and engagement start empty. Each restored roster is
    /// republished against the successor's member directory, which refuses
    /// a changed epoch or an inactive member: nothing is granted anew.
    pub(crate) fn restored_session_host_for_test(
        &self,
        saved: SavedSessions,
        credential: &str,
    ) -> TaskSessionHost {
        self.load_runtime_memberships().unwrap();
        let sessions: Vec<_> = saved
            .0
            .values()
            .map(|o| {
                (
                    o.roster.conversation().as_str().to_owned(),
                    o.roster.session().as_str().to_owned(),
                )
            })
            .collect();
        let host = self.session_host_seeded(saved.0);
        let media: Arc<dyn crate::RuntimeSessionMedia> = host.owners.clone();
        self.install_runtime_media(Arc::downgrade(&media)).unwrap();
        for (cid, sid) in sessions {
            host.republish(credential, &cid, &sid).unwrap();
        }
        host
    }

    fn session_host_seeded(
        &self,
        seed: std::collections::HashMap<String, Owner>,
    ) -> TaskSessionHost {
        // An ordinary open must save what it recovers, so it is refused while
        // the journal is full. Beside an offline repair, read without it.
        let reader = match Store::open(self.path(), self.limits().clone()) {
            Err(e) if e.code == "capacity-exceeded" => {
                Store::open_administration(self.path(), self.limits().clone())
            }
            opened => opened,
        };
        let reader = Arc::new(reader.unwrap());
        let weak = Arc::downgrade(&reader);
        let owners = Arc::new(HostedSessions(Mutex::new(seed)));
        let host = TaskSessionHost {
            reader: reader.clone(),
            owners: owners.clone(),
        };
        let peers = owners.clone();
        self.install_runtime_session_commands(move |credential, mut request, implicit| {
            let store = weak.upgrade().ok_or_else(Error::storage)?;
            let mut owners = peers.0.lock().map_err(|_| Error::storage())?;
            if implicit.is_some() && !matches!(request.action, Action::Invite { .. }) {
                request.expected_revision = Some(
                    owners
                        .get(&request.session_id)
                        .ok_or_else(Error::forbidden)?
                        .roster
                        .revision(),
                );
            }
            request.normalize()?;
            let proof = store.admit_runtime_session(&credential, &request, None)?;
            // An explicit SessionControl names no implicit issuer, as on the
            // signal fixture's host. A converted legacy command must be the
            // admitted member's own.
            if implicit
                .as_deref()
                .is_some_and(|issuer| issuer != proof.member.identity_id)
            {
                return Err(Error::forbidden());
            }
            let record_id = format!("opr_{}", uuid::Uuid::new_v4().simple());
            if let Some(owner) = owners.get_mut(&request.session_id) {
                return owner.apply(&store, &proof, &request, record_id, crate::now());
            }
            let mut owner = Owner::new(&request);
            let result = owner.apply(&store, &proof, &request, record_id, crate::now())?;
            owners.insert(request.session_id.clone(), owner);
            Ok(result)
        })
        .unwrap();
        let weak = Arc::downgrade(&reader);
        let tasks = owners.clone();
        self.install_runtime_task_sessions(move |task| {
            let store = weak.upgrade().ok_or_else(Error::storage)?;
            let mut owners = tasks.0.lock().map_err(|_| Error::storage())?;
            let proof = task.admission().clone();
            let mut request = task.request().clone();
            let initial = matches!(request.action, Action::Invite { .. });
            if !initial {
                request.expected_revision = Some(
                    owners
                        .get(&request.session_id)
                        .ok_or_else(Error::forbidden)?
                        .roster
                        .revision(),
                );
            }
            request.normalize()?;
            let result = owners
                .entry(request.session_id.clone())
                .or_insert_with(|| Owner::new(&request))
                .apply_bound(
                    &store,
                    &proof,
                    &request,
                    format!("opr_{}", uuid::Uuid::new_v4().simple()),
                    crate::now(),
                    Some(task),
                );
            if initial && result.is_err() {
                owners.remove(&request.session_id);
            }
            result.map(|_| ())
        })
        .unwrap();
        let weak = Arc::downgrade(&reader);
        let joined = owners.clone();
        self.install_runtime_consultation_joins(move |join| {
            let store = weak.upgrade().ok_or_else(Error::storage)?;
            let mut owners = joined.0.lock().map_err(|_| Error::storage())?;
            let owner = owners
                .get_mut(&join.commands()[0].1.session_id)
                .ok_or_else(Error::forbidden)?;
            owner.consultation_join(&store, join)
        })
        .unwrap();
        topology::install(self, &reader, &owners);
        host
    }
}

impl TaskSessionHost {
    /// A committed provisioning change (for example an identity kind)
    /// withdraws the published Session generation. In the service the
    /// Conversation owner then republishes its unchanged Rust roster against
    /// the fresh member directory. Do the same for this fixture's owner. It
    /// changes no membership or presence, and refuses a changed epoch or an
    /// inactive member exactly as the owner's projection does.
    /// Stop this host for a restart, keeping its Session owners as their
    /// durable restore. Drop the serving Store first.
    pub(crate) fn stop_for_restart(self) -> SavedSessions {
        let mut owners = std::mem::take(&mut *self.owners.0.lock().unwrap());
        for owner in owners.values_mut() {
            owner.routes = Session::new(8);
            owner.engaged = false;
            owner.phone = None;
            owner._directory = None;
        }
        SavedSessions(owners)
    }

    pub(crate) fn republish(&self, credential: &str, cid: &str, sid: &str) -> Result<()> {
        let claim = crate::PeerOperationClaim {
            action: connect_protocol::transitions::OperationAction::Get {
                operation_id: "fixture-republish".into(),
            },
            conversation_id: Some(cid.into()),
            session_id: Some(sid.into()),
            connection_id: None,
        };
        let proof = self
            .reader
            .runtime_session_get_member(credential, &claim, cid, sid, None)?;
        let mut owners = self.owners.0.lock().map_err(|_| Error::storage())?;
        let owner = owners.get_mut(sid).ok_or_else(Error::forbidden)?;
        let roster = owner.projection(&proof, crate::now())?;
        self.reader.publish_runtime_roster(roster)?;
        owner._directory = Some(proof.directory());
        Ok(())
    }
}
