//! A committed device receipt with no public registration. The fixture
//! exercises the normal two-insert writer and owner-only event projection.
use super::*;
use connect_durable as durable;
use connect_protocol::membership::MemberView;

pub(super) fn append(f: &Fixture, member: &MemberView, names: Vec<String>) -> Value {
    let writer = f.signal_writer.as_ref().unwrap();
    let (tenant, principal) = f
        .store
        .identity_durable_keys(&member.identity_id)
        .unwrap()
        .keys
        .unwrap();
    let owner = durable::PrincipalKey::new(durable::TenantKey::new(tenant), principal);
    let conversation = f.store.conversation_key(&f.cid).unwrap().unwrap();
    let address = member.clone();
    let source = durable::OperationSource {
        conversation_id: f.cid.clone(),
        session_id: "session".into(),
        connection_id: Some("connection-7".into()),
        expected_revision: None,
        authority: Some(durable::OperationAuthority::Offer(
            durable::OfferAuthority {
                actor_participant_id: address.participant_id.clone(),
                actor_epoch: address.membership_epoch,
                initiator_identity: address.identity_id.clone(),
            },
        )),
    };
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let _guard = f.store.runtime_journal_unit().unwrap();
    let ids = writer.ids().clone();
    let (handle,mut body)=rt.block_on(writer.write_retained(move |tx|{
        let request=[4;32];
        let digest=durable::offer_audience_digest(&request,&names);
        let accepted=tx.accept_device_with_source(
            durable::AcceptIntent{
                owner,operation_id:b"signed-7",command:durable::Command::ConnectionOffer,
                digest:&digest,session:None,terminal_reserve:Some(1+names.len() as u16),
                journal:Some(conversation),expires_at:Some((crate::now()+60)*1000),
            },
            &source,
            durable::device_ledger::Scope{target:None,request_digest:&request,subjects:&names,recipients:None},
        )?;
        let durable::Accept::New(handle)=accepted else {panic!("unexpected device replay")};
        let body=json!({
            "record_id":ids.encode(handle.op()),"operation_id":"signed-7","session_id":"session",
            "connection_id":"connection-7","command_type":"connection.offer",
            "accepted_revision":1,"state":"accepted", "offer_subjects":names
        });
        tx.append_transition_journal(&[event(&address,1,&body)])?;
        Ok((handle,body))
    })).unwrap().value;
    let (issued, effect) = rt
        .block_on(writer.write_retained(move |tx| {
            tx.begin_effect_kept(
                &handle,
                durable::EffectIntent {
                    provider: durable::Provider::DeviceSignal,
                    provider_ref: None,
                },
            )
        }))
        .unwrap()
        .value;
    body.as_object_mut().unwrap().remove("offer_subjects");
    body["state"] = json!("completed");
    let entry = event(member, 3, &body);
    rt.block_on(writer.write_retained(move |tx| {
        let receipt = br#"{"streams":["mic"],"stream_revision":1,"participant_revision":1}"#;
        tx.finish_kept(&issued, durable::Outcome::Succeeded(Some(receipt)))?;
        tx.settle_effect(effect, durable::Settlement::Confirmed, None)?;
        tx.append_transition_journal(&[entry])
    }))
    .unwrap();
    body
}

fn event(member: &MemberView, revision: u64, data: &Value) -> RuntimeJournalEntry {
    let record = data["record_id"].as_str().unwrap();
    RuntimeJournalEntry::operation(
        format!("rt-{record}-{revision}-0"),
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
