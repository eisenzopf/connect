//! Two real signed offer dispatches and controlled readiness observations.
//! The DTMF sender must be one of the Session owner's live registrations.
use super::*;
use crate::{RuntimeJournalEntry, SessionOfferLease};
use connect_durable as durable;

pub(in crate::connection_control::tests::native_stream_authority) fn native_pair(
) -> (Fixture, PeerAuthorityRequest, [SessionOfferLease; 2]) {
    let Room { f, mut request, .. } = open_room(RoomKind::NativePair, EndpointTransport::Quic);
    let mut target = f.enrolled_request(1, "signal-recipient");
    for request in [&mut request, &mut target] {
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
    let leases = [(0, &request), (1, &target)]
        .map(|(actor, offer)| runtime.block_on(register(&f, actor, offer)));
    (Arc::try_unwrap(f).ok().unwrap(), request, leases)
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
