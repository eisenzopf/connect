//! Two real signed offer dispatches and controlled readiness observations.
//! The DTMF sender must be one of the Session owner's live registrations.
use super::*;
use crate::{RuntimeJournalEntry, SessionOfferLease};
use connect_durable as durable;

pub(in crate::connection_control::tests::native_stream_authority) fn native_pair(
) -> (Fixture, PeerAuthorityRequest, [SessionOfferLease; 2]) {
    let room = open_room(RoomKind::NativePair, EndpointTransport::Quic);
    let (request, leases) = registered(&room);
    (Arc::try_unwrap(room.f).ok().unwrap(), request, leases)
}

/// The same pair with its room's command handler still installed.
pub(in crate::connection_control::tests::native_stream_authority) fn commanded_pair(
) -> (Arc<Fixture>, [SessionOfferLease; 2]) {
    let room = open_room(RoomKind::NativePair, EndpointTransport::Quic);
    let (_, leases) = registered(&room);
    (room.f, leases)
}

/// Three people, each with one ordinary connection held by the Session owner.
pub(in crate::connection_control::tests::native_stream_authority) fn commanded_trio(
) -> (Arc<Fixture>, [SessionOfferLease; 3]) {
    let room = open_room(RoomKind::NativeTrio, EndpointTransport::Quic);
    let others = [1, 2].map(|of| room.f.enrolled_request(of, &format!("signal-{of}")));
    let [second, third] = others;
    let requests = [room.request.clone(), second, third];
    let (_, leases) = registered_all(&room, requests);
    (room.f, leases)
}

fn registered(room: &Room) -> (PeerAuthorityRequest, [SessionOfferLease; 2]) {
    let target = room.f.enrolled_request(1, "signal-recipient");
    let ([request, _], leases) = registered_all(room, [room.request.clone(), target]);
    (request, leases)
}

fn registered_all<const N: usize>(
    room: &Room,
    mut requests: [PeerAuthorityRequest; N],
) -> ([PeerAuthorityRequest; N], [SessionOfferLease; N]) {
    let f = &room.f;
    for request in &mut requests {
        let PeerCommand::NativeConnectionOffer(offer) = &mut request.command else {
            panic!("expected an offer")
        };
        offer.expected_revision = None;
        offer.offer["streams_offered"][0]["codec_preferences"] = json!(["opus"]);
    }
    f.store
        .bind_session_writer(f.signal_writer.as_ref().unwrap())
        .unwrap();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let leases =
        std::array::from_fn(|actor| runtime.block_on(register(f, actor, &requests[actor])));
    (requests, leases)
}

fn event(member: &MemberView, revision: u64, data: &Value) -> RuntimeJournalEntry {
    let id = data["record_id"].as_str().unwrap();
    RuntimeJournalEntry::operation(
        format!("rt-{id}-{revision}-0"),
        member.identity_id.clone(),
        member.conversation_id.clone(),
        if revision == 1 {
            "operation_accepted"
        } else {
            "operation_updated"
        }
        .into(),
        data.to_string(),
        revision,
        Some((member.participant_id.clone(), member.membership_epoch)),
    )
}

async fn register(f: &Fixture, actor: usize, request: &PeerAuthorityRequest) -> SessionOfferLease {
    let writer = f.signal_writer.as_ref().unwrap();
    let proof = f.admit(request);
    let plan = f.store.plan_session_offer(&f.keys[actor], &proof).unwrap();
    let audience = plan.audience().unwrap();
    let recipients = audience.journal_recipients().unwrap();
    let (tenant, principal) = plan.keys().unwrap();
    let owner = durable::PrincipalKey::new(durable::TenantKey::new(tenant), principal);
    let conversation = plan.view().session.conversation_k;
    let member = plan.view().session.actor.clone();
    let endpoint = plan.view().connection.endpoint_id.clone();
    let device = plan.view().device_id.clone();
    let intent = plan.intent().clone();
    let names = plan.recipients().to_vec();
    let mut request_digest = [0; 32];
    hex::decode_to_slice(plan.digest().unwrap(), &mut request_digest).unwrap();
    let digest = durable::offer_audience_digest(&request_digest, &names);
    let source = durable::OperationSource {
        conversation_id: intent.conversation_id.clone(),
        session_id: intent.session_id.clone(),
        connection_id: Some(intent.connection_id.clone()),
        expected_revision: intent.expected_revision,
        authority: Some(durable::OperationAuthority::Offer(
            durable::OfferAuthority {
                actor_participant_id: member.participant_id.clone(),
                actor_epoch: member.membership_epoch,
                initiator_identity: member.identity_id.clone(),
            },
        )),
    };
    let until = proof.expires_at().min(crate::now() + 60) * 1000;
    let ids = writer.ids().clone();
    let unit = f.store.runtime_journal_unit().unwrap();
    let (handle, mut body) = writer
        .write_retained(move |tx| {
            let accepted = tx.accept_device_with_source(
                durable::AcceptIntent {
                    owner,
                    command: durable::Command::ConnectionOffer,
                    operation_id: intent.operation_id.as_bytes(),
                    digest: &digest,
                    session: None,
                    terminal_reserve: Some(1 + names.len() as u16),
                    journal: Some(conversation),
                    expires_at: Some(until),
                },
                &source,
                durable::device_ledger::Scope {
                    target: Some((&endpoint, &device)),
                    request_digest: &request_digest,
                    subjects: &names,
                    recipients: Some(&recipients),
                },
            )?;
            let durable::Accept::New(handle) = accepted else {
                panic!("duplicate test offer")
            };
            let body = json!({
                "record_id":ids.encode(handle.op()),"operation_id":intent.operation_id,
                "session_id":intent.session_id,"connection_id":intent.connection_id,
                "command_type":"connection.offer","accepted_revision":handle.revision(),
                "state":"accepted","offer_subjects":names
            });
            tx.append_transition_journal(&[event(&member, handle.revision(), &body)])?;
            Ok((handle, body))
        })
        .await
        .unwrap()
        .value;
    drop(unit);
    let (issued, effect) = writer
        .write_retained(move |tx| {
            tx.begin_effect_kept(
                &handle,
                durable::EffectIntent {
                    provider: durable::Provider::DeviceSignal,
                    provider_ref: None,
                },
            )
        })
        .await
        .unwrap()
        .value;
    let dispatch = writer.claim_offer(&issued, effect).unwrap();
    let lease = f
        .store
        .session_offer_lease(&plan, &proof, dispatch)
        .unwrap();
    drop(proof);
    let wait = crate::AuthorityWait::new(std::time::Duration::from_secs(1));
    let activation = f
        .store
        .resume_session_offer(&f.keys[actor], &lease, &wait)
        .unwrap();
    assert!(activation.session_activation_for(lease.origin()));
    let generation = lease.origin().generation();
    let ids = writer.ids().clone();
    let member = plan.view().session.actor.clone();
    body.as_object_mut().unwrap().remove("offer_subjects");
    body["state"] = json!("completed");
    let unit = f.store.runtime_journal_unit().unwrap();
    let published = writer
        .write_retained(move |tx| {
            let ready = br#"{"streams":["audio"],"stream_revision":1,"participant_revision":1}"#;
            let row = tx.finish_kept(&issued, durable::Outcome::Succeeded(Some(ready)))?;
            tx.settle_effect(effect, durable::Settlement::Confirmed, None)?;
            tx.record_device_registration(&row, generation)?;
            let mut events = vec![event(&member, row.revision, &body)];
            events.extend(audience.connection_events(&ids, &row, None).unwrap());
            tx.append_transition_journal(&events)?;
            Ok(row)
        })
        .await
        .unwrap()
        .value;
    drop(unit);
    lease.publish_ready(&published).unwrap();
    drop(activation);
    assert_eq!(lease.origin().session_offer_live(), Some(true));
    lease
}

/// The role split and both device registrations use ordinary Store grants.
/// Service tests commit and reopen the corresponding policy and batch facts.
pub(in crate::connection_control::tests::native_stream_authority) struct CodecPair {
    room: Room,
    pub f: Arc<Fixture>,
    pub request: PeerAuthorityRequest,
    pub leases: [SessionOfferLease; 2],
    pub manager: String,
}

impl CodecPair {
    pub fn new() -> Self {
        let room = open_room(RoomKind::CodecPair, EndpointTransport::Quic);
        let f = room.f.clone();
        let actor = f.store.revalidate(&f.keys[0]).unwrap();
        let manager = f
            .store
            .issue(
                &actor.identity_id,
                Scope {
                    operations: [
                        "session.update",
                        "operation.get",
                        "operation.cancel",
                        "session_get",
                    ]
                    .map(String::from)
                    .into(),
                    recipients: vec!["*".into()],
                },
                crate::now() + 600,
            )
            .unwrap()
            .id;
        let (request, leases) = registered(&room);
        Self {
            room,
            f,
            request,
            leases,
            manager,
        }
    }

    pub fn publish(&self, id: &str) -> Vec<crate::RuntimeCodecTarget> {
        let store = &self.f.store;
        let previous = store
            .session_view(&self.manager, &self.f.cid, "session")
            .unwrap();
        let mut request = Request {
            operation_id: id.into(),
            conversation_id: self.f.cid.clone(),
            session_id: "session".into(),
            expected_revision: Some(previous.topology_revision),
            by_participant: None,
            action: Action::Renegotiate {
                codec_preferences: vec!["opus".into()],
            },
        };
        request.normalize().unwrap();
        let proof = store
            .admit_runtime_session(&self.manager, &request, None)
            .unwrap();
        let candidates = store.runtime_codec_candidates(&proof).unwrap();
        assert_eq!(candidates.len(), 2);
        assert!(candidates
            .iter()
            .all(|target| !target.current() && store.read_runtime_codec(target).is_err()));
        assert!(store.runtime_codec_targets(&proof).is_err());
        let mut roster = self
            .room
            .owner
            .lock()
            .unwrap()
            .projection(&proof, crate::now())
            .unwrap();
        roster.session.topology_revision = previous.topology_revision + 1;
        roster.session.revision = previous.revision + 1;
        roster.session.codec_preferences = vec!["opus".into()];
        roster.codec_policy = Some(crate::RuntimeCodecPolicy {
            request,
            issuer: proof.actor.identity_id.clone(),
            participant: proof.member.participant_id.clone(),
            epoch: proof.member.membership_epoch,
            revision: roster.session.topology_revision,
        });
        store.publish_runtime_roster(roster).unwrap();
        let targets = store.runtime_codec_targets(&proof).unwrap();
        assert_eq!(targets.len(), 2);
        for job in &targets {
            let original = candidates
                .iter()
                .find(|c| c.operation() == job.operation())
                .unwrap();
            assert!(!original.current());
            assert_eq!(original.frozen_scope(), job.frozen_scope());
            assert_eq!(
                original.control_digest().unwrap(),
                job.control_digest().unwrap()
            );
            assert!(Arc::ptr_eq(original.origin(), job.origin()));
        }
        targets
    }

    pub fn first(&self, id: &str) -> crate::RuntimeCodecTarget {
        self.publish(id)
            .into_iter()
            .find(|j| j.origin().connection_id() == self.leases[0].origin().connection_id())
            .unwrap()
    }
}
