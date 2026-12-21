//! ALIGN-022/023. Exercise the same audience ceiling used on replay.
use super::*;
use crate::operations::application::Originals;

pub(super) fn address(id: i64) -> Address {
    Address {
        principal: id,
        identity: format!("id_{id}"),
        participant: format!("participant_{id}"),
        epoch: 1,
    }
}
pub(super) fn send() -> Change {
    Change {
        native_record: None,
        transcript: None,
        observation: None,
        task: None,
        reply: None,
        jobs: vec![],
        settlement: None,
        incoming: None,
        tenant: 1,
        tenant_name: "tenant".into(),
        conversation: 1,
        actor: address(1),
        operation: Operation::Send {
            request_id: "send".into(),
            conversation_id: "room".into(),
            message: MessageDraft::text_all("addressed once"),
        },
        recipients: vec![address(1), address(2), address(3)],
        message: Some("m".into()),
        legacy_anchor: 0,
        ordinary_anchor: None,
        at: 100,
        external: None,
        receipt: None,
        publish: true,
    }
}
fn report(id: &str, at: i64, read: bool) -> Change {
    Change {
        native_record: None,
        transcript: None,
        observation: None,
        task: None,
        reply: None,
        jobs: vec![],
        settlement: None,
        incoming: None,
        tenant: 1,
        tenant_name: "tenant".into(),
        conversation: 1,
        actor: address(2),
        operation: Operation::MessageReceipt {
            request_id: id.into(),
            conversation_id: "room".into(),
            message_id: "m".into(),
            state: if read {
                ClientReceiptState::Read
            } else {
                ClientReceiptState::Delivered
            },
        },
        recipients: vec![address(1), address(2)],
        message: None,
        external: None,
        legacy_anchor: 0,
        ordinary_anchor: None,
        at,
        receipt: Some(if read {
            DeliveryState::Read
        } else {
            DeliveryState::Delivered
        }),
        publish: true,
    }
}
#[test]
fn private_voice_never_widens_on_replay_or_a_new_membership_epoch() {
    let state = State::default();
    let mut v = send();
    v.recipients.pop();
    v.message = Some("pmsg_one".into());
    let Operation::Send {
        request_id,
        message,
        ..
    } = &mut v.operation
    else {
        unreachable!()
    };
    *request_id = "private_voice_pmsg_one".into();
    message.msg_id = v.message.clone();
    message.label = "voice_transcript".into();
    message.to =
        MessageAudience::Participants(v.recipients.iter().map(|r| r.participant.clone()).collect());
    v.transcript = Some(Transcript {
        root: "root".into(),
        candidate: "leg".into(),
        session: "session".into(),
        delivery: "delivery".into(),
        audience: v.recipients.clone(),
    });
    state.check(&v).unwrap();
    v.recipients.push(address(3));
    assert!(state.check(&v).is_err());
    v.recipients.pop();
    v.recipients[1].epoch += 1;
    assert!(state.check(&v).is_err());
    v.recipients[1].epoch -= 1;
    let Operation::Send { message, .. } = &mut v.operation else {
        unreachable!()
    };
    message.to = MessageDraft::text_all("").to;
    assert!(state.check(&v).is_err());
}
#[test]
fn a_session_report_keeps_its_audience_label_and_source_on_replay() {
    let state = State::default();
    let report = || {
        let mut v = send();
        v.recipients.pop();
        v.message = Some("voice:session:abc".into());
        let Operation::Send {
            request_id,
            message,
            ..
        } = &mut v.operation
        else {
            unreachable!()
        };
        *request_id = Observation::request("voice:session:abc");
        message.msg_id = v.message.clone();
        message.label = "voice_outcome".into();
        message.to = MessageAudience::Participants(
            v.recipients.iter().map(|r| r.participant.clone()).collect(),
        );
        v.observation = Some(Observation {
            session: "session".into(),
        });
        v
    };
    state.check(&report()).unwrap();
    let edit = |change: &dyn Fn(&mut Change)| {
        let mut v = report();
        change(&mut v);
        assert!(state.check(&v).is_err());
    };
    edit(&|v| v.recipients.push(address(3)));
    edit(&|v| {
        v.observation = Some(Observation {
            session: "other".into(),
        })
    });
    edit(&|v| v.native_record = Some("opr_x".into()));
    edit(&|v| v.actor = address(3));
    edit(&|v| {
        let Operation::Send { request_id, .. } = &mut v.operation else {
            unreachable!()
        };
        *request_id = Observation::request("voice:session:other");
    });
    let draft = |change: fn(&mut MessageDraft)| {
        let mut v = report();
        let Operation::Send { message, .. } = &mut v.operation else {
            unreachable!()
        };
        change(message);
        assert!(state.check(&v).is_err());
    };
    draft(|m| m.label = "message".into());
    draft(|m| m.label = "voice_outcome_correction".into());
    draft(|m| m.to = MessageDraft::text_all("").to);
    draft(|m| m.body.clear());
}
fn pref() -> Appearance {
    (address(2).participant, 1)
}

#[test]
fn receipt_replay_rejects_another_original_recipient_and_forged_principals() {
    let mut state = State::default();
    state.apply(1, send(), &Originals::default()).unwrap();
    let mut change = report("received", 101, false);
    assert!(state.check(&change).is_ok());
    change.recipients.push(address(3));
    assert!(
        state.check(&change).is_err(),
        "Another recipient of the message has no right to the reporter's receipt"
    );
    change.recipients = vec![address(1)];
    assert!(state.check(&change).is_err());
    change.recipients = vec![address(2)];
    assert!(state.check(&change).is_ok(), "A departed sender is omitted");
    change.actor.principal = 4;
    change.recipients[0].principal = 4;
    assert!(state.check(&change).is_err());
    change.actor = address(2);
    change.recipients = vec![address(1), address(2)];
    change.recipients[0].epoch = 2;
    assert!(state.check(&change).is_err());
}

#[test]
fn a_later_report_does_not_downgrade_read_or_leak_the_read_timestamp() {
    let mut state = State::default();
    let originals = Originals::default();
    state.apply(1, send(), &originals).unwrap();
    state.preferences.insert(pref(), (true, true));
    for (seq, change) in [
        (2, report("delivery", 102, false)),
        (3, report("read", 120, true)),
    ] {
        state.check(&change).unwrap();
        state.apply(seq, change, &originals).unwrap();
    }
    assert_eq!(
        state.decision("m", &pref(), ClientReceiptState::Delivered),
        (Some(DeliveryState::Delivered), false)
    );
    assert_eq!(
        state.decision("m", &pref(), ClientReceiptState::Read),
        (Some(DeliveryState::Read), false)
    );
    let mut candidate = report("late", 200, false).acknowledgement().unwrap();
    assert_eq!(
        state.visible_channel(candidate.clone()).unwrap().state,
        DeliveryState::Read
    );
    candidate.channel = "provider".into();
    candidate.state = DeliveryState::Unknown;
    assert_eq!(
        state.visible_channel(candidate.clone()).unwrap().state,
        DeliveryState::Unknown
    );
    state.preferences.insert(pref(), (true, false));
    candidate.channel = "native".into();
    let delivery = state.visible_channel(candidate.clone()).unwrap();
    assert_eq!(delivery.state, DeliveryState::Delivered);
    assert_eq!(delivery.observed_at, 102);
    state.preferences.insert(pref(), (false, false));
    assert!(state.visible_channel(candidate.clone()).is_none());
    candidate.channel = "provider".into();
    assert!(state.visible_channel(candidate).is_none());
    assert_eq!(
        state.decision("m", &pref(), ClientReceiptState::Read),
        (None, false)
    );
}

#[test]
fn revoked_sender_is_omitted_but_authority_failure_aborts_the_receipt() {
    let sender = address(1);
    assert!(reports::eligible(Err(Error::forbidden()), &sender)
        .unwrap()
        .is_none());
    for error in [
        Error::storage(),
        Error::new("authority-busy", "Grant changed"),
    ] {
        assert!(reports::eligible(Err(error), &sender).is_err());
    }
    let current = MemberView {
        identity_id: sender.identity.clone(),
        participant_id: sender.participant.clone(),
        conversation_id: "room".into(),
        membership_epoch: 2,
        role: "participant".into(),
        active: true,
        kind: connect_protocol::provisioning::IdentityKind::Human,
        removal_reason: None,
    };
    assert!(reports::eligible(Ok(current), &sender).unwrap().is_none());
}

#[test]
fn a_persisted_suppression_applies_to_its_own_epoch_only() {
    let c = Connection::open_in_memory().unwrap();
    c.execute_batch("CREATE TABLE receipt_preferences(participant_id,membership_epoch,delivery,read);
        CREATE TABLE messages(id,conversation_id);
        CREATE TABLE message_receipts(sequence,message_id,participant_id,membership_epoch,channel,kind,observed_at);
        INSERT INTO receipt_preferences VALUES('participant_2',1,0,0);").unwrap();
    let mut state = State::default();
    state.bootstrap_reports(&c).unwrap();
    assert_eq!(
        state.decision("m", &pref(), ClientReceiptState::Read),
        (None, false)
    );
    assert_eq!(state.flags(&(address(2).participant, 2)), (true, false));
    let mut hidden = report("suppressed", 101, true);
    hidden.publish = false;
    hidden.receipt = None;
    assert!(hidden.fact(vec![]).unwrap().deliveries.is_empty());
}

#[test]
fn provider_message_recovery_rejects_substituted_sender_even_if_resealed() {
    let c = Connection::open_in_memory().unwrap();
    c.execute_batch("CREATE TABLE messages(id,conversation_id,sender);
        CREATE TABLE identities(id,durable_principal_k,tenant_id);
        CREATE TABLE participants(conversation_id,participant_id,identity_id,tenant_id,membership_epoch);
        CREATE TABLE message_audiences(conversation_id,message_id,participant_id,membership_epoch,purpose);
        INSERT INTO messages VALUES('m','room','id_1');
        INSERT INTO identities VALUES('id_1',1,'t'),('id_2',2,'t');
        INSERT INTO participants VALUES('room','participant_1','id_1','t',2),('room','participant_2','id_2','t',1);
        INSERT INTO message_audiences VALUES('room','m','participant_1',1,'sender'),('room','m','participant_2',1,'recipient');").unwrap();
    let reporter = MemberView {
        identity_id: "id_2".into(),
        participant_id: "participant_2".into(),
        conversation_id: "room".into(),
        membership_epoch: 1,
        role: "participant".into(),
        active: true,
        kind: connect_protocol::provisioning::IdentityKind::Human,
        removal_reason: None,
    };
    let mut source = reports::External::load(&c, "room", "m", &reporter).unwrap();
    source.verify(&c).unwrap();
    assert_eq!(source.sender.epoch, 1);
    source.sender = address(3);
    assert!(source.verify(&c).is_err());
}

#[test]
fn native_history_freezes_the_addressed_message_without_a_second_control_receipt() {
    let mut state = State::default();
    let mut change = send();
    change.native_record = Some("opr_original".into());
    let Operation::Send {
        request_id,
        message,
        ..
    } = &mut change.operation
    else {
        unreachable!()
    };
    *request_id = "native_data_opr_original".into();
    message.msg_id = change.message.clone();
    message.to =
        MessageAudience::Participants(vec![address(2).participant, address(3).participant]);
    state.check(&change).unwrap();
    change.recipients.push(address(4));
    assert!(state.check(&change).is_err());
    change.recipients.pop();
    change.native_record = Some("opr_other".into());
    assert!(state.check(&change).is_err());
    change.native_record = Some("opr_original".into());
    state.apply(2, change, &Originals::default()).unwrap();
    assert_eq!(state.deliveries, 3);
    assert_eq!(state.messages.len(), 1);
    assert!(state.originals.is_empty());
    assert!(state.check(&send()).is_err());
}

/// ALIGN-023 M4/M5, on the installed path: with the session writer bound (as
/// canonical_runtime does) a receipt is decided by `prepare_message`, not the
/// SQL fallback. The sender never receipts its own message, and a credential
/// whose recipient scope excludes the sender never reports back to it.
///
/// Guards that cover for each other (found by removing them in a copy):
/// - Own message: the sender check in the receipt command, the sender check
///   in `check_report`, and its refusal of duplicate addresses. Without all
///   three the receipt is still refused, but as `storage-unavailable`.
/// - Excluded sender: `permits_recipient(sender)` and the owner check in
///   `audience::visible`. Without both the receipt is ACCEPTED.
#[test]
fn installed_receipts_exclude_the_sender_and_senders_outside_the_actor_scope() {
    use crate::Scope;
    use connect_protocol::conversations::CreateRequest;
    let dir = tempfile::tempdir().unwrap();
    let store =
        Store::initialize(&dir.path().join("receipts.sqlite3"), Default::default()).unwrap();
    let sender = store.create_identity("sender").unwrap().id;
    let reader = store.create_identity("reader").unwrap().id;
    let bystander = store.create_identity("bystander").unwrap().id;
    let issue = |who: &str, to: Vec<String>| {
        store
            .issue(who, Scope::collaboration(to), crate::now() + 600)
            .unwrap()
            .id
    };
    let sender_key = issue(&sender, vec!["*".into()]);
    let reader_key = issue(&reader, vec!["*".into()]);
    let excluding = issue(&reader, vec![reader.clone(), bystander.clone()]);
    let naming = issue(
        &reader,
        vec![reader.clone(), bystander.clone(), sender.clone()],
    );
    let _writer = crate::artifacts::bind_test_writer(&store, &[&sender, &reader, &bystander]);
    let Outcome::Conversation(room) = store
        .execute(
            &sender_key,
            &Operation::Create {
                request_id: "room".into(),
                request: CreateRequest::persistent(vec![reader.clone(), bystander.clone()]),
            },
        )
        .unwrap()
    else {
        panic!("conversation")
    };
    store
        .execute(
            &reader_key,
            &Operation::ReceiptPreferencesSet {
                request_id: "preferences".into(),
                conversation_id: room.id.clone(),
                delivery: true,
                read: true,
            },
        )
        .unwrap();
    let mut message = MessageDraft::text_all("installed source");
    message.msg_id = Some("installed-source".into());
    store
        .execute(
            &sender_key,
            &Operation::Send {
                request_id: "send".into(),
                conversation_id: room.id.clone(),
                message,
            },
        )
        .unwrap();
    let receipt = |id: &str| Operation::MessageReceipt {
        request_id: id.into(),
        conversation_id: room.id.clone(),
        message_id: "installed-source".into(),
        state: ClientReceiptState::Delivered,
    };
    let journaled = |id: &str| -> i64 {
        store
            .connection()
            .unwrap()
            .query_row(
                "SELECT count(*) FROM durable_journal_facts WHERE mutation_id=?1",
                [id],
                |r| r.get(0),
            )
            .unwrap()
    };
    {
        // The branch under test is selected, and holds this message itself.
        let c = store.connection().unwrap();
        let actor = crate::identity::actor_from_connection(&c, &sender_key).unwrap();
        assert!(store.local_message(&c, &actor, &receipt("own")).unwrap());
        let live = index(&c).expect("installed message index");
        let live = live.0.read().unwrap();
        assert_eq!(live.messages["installed-source"].1.actor.identity, sender);
        // The sender is in the message's own audience, so the audience check
        // alone would admit it.
        audience::require_original(
            &c,
            &actor,
            &room.id,
            ContentKind::Message,
            "installed-source",
        )
        .unwrap();
    }
    for (key, id) in [(&sender_key, "own"), (&excluding, "scoped")] {
        assert_eq!(
            store.execute(key, &receipt(id)).unwrap_err().code,
            "forbidden",
            "{id}"
        );
        assert_eq!(journaled(id), 0, "{id}");
    }
    // Positive control: the same narrowed reader, also naming the sender,
    // commits the same request through the journal and not through SQL.
    store.execute(&naming, &receipt("scoped")).unwrap();
    assert_eq!(journaled("scoped"), 1);
    let legacy: i64 = store
        .connection()
        .unwrap()
        .query_row("SELECT count(*) FROM message_receipts", [], |r| r.get(0))
        .unwrap();
    assert_eq!(legacy, 0, "the SQL fallback never ran");
}
