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
fn mounted_history_reserves_old_names_and_ranks_from_one_cold_fold() {
    let c = Connection::open_in_memory().unwrap();
    c.execute_batch(
        "CREATE TABLE messages(id,sequence,conversation_id,accepted_at,sender DEFAULT 'sender',
             body DEFAULT 'body',sender_participant_id,content_type DEFAULT 'text/plain',
             body_encoding DEFAULT 'utf8',label DEFAULT 'message',in_reply_to_msg_id);
         CREATE TABLE conversations(id,tenant_id);
         CREATE TABLE participants(conversation_id,participant_id,identity_id,tenant_id);
         CREATE TABLE identities(id,tenant_id,durable_principal_k);
         CREATE TABLE audience_resources(kind,id,conversation_id,owner_id);
         CREATE TABLE message_audiences(message_id,conversation_id,participant_id,membership_epoch,purpose);
         CREATE TABLE resource_audiences(kind,id,conversation_id,participant_id,membership_epoch);
         CREATE TABLE message_attachments(message_id,conversation_id,artifact_id,content_type,size_bytes);
         INSERT INTO conversations VALUES('room','t'),('other','t');
         INSERT INTO identities VALUES('sender','t',NULL);
         INSERT INTO messages(id,sequence,conversation_id,accepted_at)
             VALUES('first',8,'room',45),('m',3,'room',23),('third',9,'other',11);
         INSERT INTO audience_resources SELECT 'message',id,conversation_id,sender FROM messages;
         INSERT INTO messages(id,sequence,conversation_id,accepted_at)
             VALUES('unaddressed',7,'reserved',35);",
    ).unwrap();
    let mut state = State::default();
    state.restore_history(&c).unwrap();
    drop(c);
    assert_eq!(state.historical_high, 9);
    assert!(state.unaddressed.contains("unaddressed"));
    assert!(!state.historical.contains_key("unaddressed"));
    assert_eq!(state.last_activity["room"], 45);
    assert_eq!(state.last_activity["other"], 11);
    let mut next = send();
    next.legacy_anchor = state.historical_high;
    assert!(matches!(state.check(&next), Err(e) if e.code == "conflict"));
    next.message = Some("fresh".into());
    state.check(&next).unwrap();
    state.apply(1, next, &Originals::default()).unwrap();
    assert_eq!(state.messages["fresh"].0, 10);
    assert_eq!(
        state.history_bounds("room", 7).unwrap().prefix_after,
        Some(7)
    );
    assert_eq!(state.history_bounds("room", 8).unwrap().prefix_after, None);
    assert_eq!(
        state.history_bounds("other", 8).unwrap().prefix_after,
        Some(8)
    );
    let fresh = state.history_bounds("new-room", 0).unwrap();
    assert_eq!((fresh.maximum, fresh.prefix_after), (10, None));
    // A replayed send anchored before the final prefix occupies rank 4.
    state.anchors = vec![3, 9];
    assert_eq!(
        state.history_bounds("room", 4).unwrap().prefix_after,
        Some(3)
    );
    assert_eq!(state.history_bounds("room", 9).unwrap().prefix_after, None);
    assert_eq!(
        state.history_bounds("other", 9).unwrap().prefix_after,
        Some(8)
    );
    assert_eq!(
        state.history_bounds("other", 10).unwrap().prefix_after,
        None
    );
}

#[test]
fn mounted_history_and_replies_page_without_legacy_message_sql() {
    use connect_protocol::{
        conversations::CreateRequest,
        tasks::{TaskCommand, TaskOutcome, TaskRequest},
    };
    let dir = tempfile::tempdir().unwrap();
    let store = Store::initialize(&dir.path().join("history.sqlite3"), Default::default()).unwrap();
    let sender = store.create_identity("sender").unwrap().id;
    let reader = store.create_identity("reader").unwrap().id;
    let issue = |who: &str, recipients: Vec<String>| {
        let mut scope = crate::Scope::collaboration(recipients);
        scope.operations.push("task_replies".into());
        store.issue(who, scope, crate::now() + 600).unwrap().id
    };
    let owner = issue(&sender, vec!["*".into()]);
    let key = issue(&reader, vec!["*".into()]);
    let restricted = issue(&reader, vec![reader.clone()]);
    let _writer = crate::artifacts::bind_test_writer(&store, &[&sender, &reader]);
    let Outcome::Conversation(room) = store
        .execute(
            &owner,
            &Operation::Create {
                request_id: "history-room".into(),
                request: CreateRequest::persistent(vec![reader.clone()]),
            },
        )
        .unwrap()
    else {
        panic!("conversation")
    };
    for id in ["first-message", "second-message"] {
        let mut message = MessageDraft::text_all(id);
        message.msg_id = Some(id.into());
        store
            .execute(
                &owner,
                &Operation::Send {
                    request_id: format!("send-{id}"),
                    conversation_id: room.id.clone(),
                    message,
                },
            )
            .unwrap();
    }
    thread_local! { static SQL: std::cell::Cell<u32> = const { std::cell::Cell::new(0) }; }
    let mut c = store.connection().unwrap();
    let actor = crate::identity::actor_from_connection(&c, &key).unwrap();
    let excluded = crate::identity::actor_from_connection(&c, &restricted).unwrap();
    assert!(index(&c).is_some());
    SQL.set(0);
    c.trace(Some(|sql| {
        let sql = sql.to_ascii_lowercase();
        if sql.contains("from messages")
            || sql.contains("join messages")
            || sql.contains("main.messages")
            || sql.contains("content_audiences")
        {
            SQL.set(SQL.get() + 1);
        }
    }));
    let page = |who: &Actor, cursor: Option<String>, since_msg_id: Option<&str>| {
        crate::conversation_queries::history_query(
            &c,
            who,
            &room.id,
            &HistoryQuery {
                cursor,
                since_msg_id: since_msg_id.map(str::to_owned),
                limit: Some(1),
                ..Default::default()
            },
            100,
        )
    };
    let Outcome::History { messages, next } = page(&actor, None, None).unwrap() else {
        panic!("first page")
    };
    assert_eq!(messages.len(), 1);
    assert_eq!(messages[0].id, "first-message");
    assert!(next.is_some());
    for result in [
        page(&actor, next, None),
        page(&actor, None, Some("first-message")),
    ] {
        assert!(matches!(result, Ok(Outcome::History { messages, .. })
            if messages.len() == 1 && messages[0].id == "second-message"));
    }
    for (who, id) in [(&actor, "missing"), (&excluded, "first-message")] {
        assert!(matches!(page(who, None, Some(id)), Err(e) if e.code == "forbidden"));
    }
    let future = crate::cursor::encode(&c, &reader, &format!("history:{}", room.id), 3).unwrap();
    assert!(matches!(page(&actor, Some(future), None), Err(e) if e.code == "invalid-request"));
    drop(c);
    let replies = store
        .execute_task(
            &key,
            &TaskRequest::new(TaskCommand::Replies {
                conversation_id: room.id,
                after: None,
                limit: 10,
            }),
        )
        .unwrap();
    store.connection().unwrap().trace(None);
    assert!(matches!(replies, TaskOutcome::Replies { items, .. } if items.len() == 2));
    assert_eq!(SQL.get(), 0);
}

#[test]
fn yaml_send_requires_live_authority_reservations_and_an_exact_commit() {
    let env = Envelope {
        change: send(),
        seal: [5; 32],
    };
    let fact = env.change.fact(serde_json::to_vec(&env).unwrap()).unwrap();
    let group = std::slice::from_ref(&fact);
    let admit = || rule::admit_staged(group, true, true).unwrap().unwrap();
    assert!(rule::admit_staged(group, false, true).is_err());
    assert!(rule::admit_staged(group, true, false).is_err());
    assert!(admit().commit(group, 0).is_err());
    assert!(admit().commit(&[], 1).is_err());
    for alter in [
        (|f: &mut Fact| f.actor_k += 1) as fn(&mut Fact),
        |f| f.tenant_k += 1,
        |f| f.conversation_k = Some(8),
        |f| f.deliveries[1].membership_epoch = Some(3),
        |f| f.body.push(0),
        |f| f.revision = Some(9),
    ] {
        let mut crossed = fact.clone();
        alter(&mut crossed);
        assert!(admit().commit(&[crossed], 5).is_err());
    }
    let mut crossed = fact.clone();
    crossed.deliveries[1].membership_epoch = Some(2);
    assert!(rule::admit_staged(&[crossed], true, true).is_err());
    let mut crossed = fact.clone();
    let Phase::Immediate { digest, .. } = &mut crossed.phase else {
        unreachable!()
    };
    digest[0] ^= 1;
    assert!(rule::admit_staged(&[crossed], true, true).is_err());
    let mut empty = send();
    let Operation::Send { message, .. } = &mut empty.operation else {
        unreachable!()
    };
    message.body.clear();
    assert!(rule::submit(&fact, &empty, true, true).is_err());
    let replay = |change: &Change| {
        let entry = Entry {
            seq: 5,
            fact: change.fact(vec![1]).unwrap(),
        };
        rule::restore(&entry, change, None)
    };
    assert!(replay(&empty).is_err());
    let mut unnamed = send();
    unnamed.message = Some(String::new());
    assert!(replay(&unnamed).is_err());
    replay(&env.change).unwrap();
    admit().commit(group, 5).unwrap();
}

#[test]
fn yaml_receipt_requires_the_right_lane_and_positive_commit_witness() {
    use DeliveryState::{Accepted, Delivered, Failed, Queued, Read, Unknown};
    for (prior, next, provider) in [
        (Queued, Delivered, false),
        (Queued, Read, false),
        (Delivered, Read, false),
        (Queued, Delivered, true),
        (Accepted, Delivered, true),
        (Unknown, Delivered, true),
    ] {
        let select =
            |matched, visible| rule::Advance::select(prior, next, provider, matched, visible);
        assert!(select(false, true).is_err());
        assert!(select(true, false).is_err());
        let observed = || select(true, true).unwrap().unwrap();
        assert!(observed().commit(true, 0).is_err());
        assert!(observed().commit(false, 1).is_err());
        observed().commit(true, 1).unwrap();
    }
    assert!(rule::Advance::select(Queued, Read, true, true, true).is_err());
    assert!(rule::Advance::select(Failed, Delivered, true, true, true).is_err());
    for (prior, next) in [(Delivered, Delivered), (Read, Read), (Read, Delivered)] {
        assert!(rule::Advance::select(prior, next, false, true, true)
            .unwrap()
            .is_none());
    }
}

#[test]
fn yaml_receipt_replay_checks_the_private_answer_even_when_delivery_is_suppressed() {
    let mut state = State::default();
    let originals = Originals::default();
    state.apply(1, send(), &originals).unwrap();
    let mut v = report("read", 200, true);
    // No read opt-in. The visible acknowledgement is only delivery.
    assert!(state.check(&v).is_err());
    v.receipt = Some(DeliveryState::Delivered);
    let verify = |s: &State, seq| {
        let entry = Entry {
            seq,
            fact: v.fact(vec![1]).unwrap(),
        };
        rule::restore(&entry, &v, s.check(&v).unwrap())
    };
    assert!(verify(&state, 0).is_err());
    verify(&state, 2).unwrap();
    state.preferences.insert(pref(), (false, false));
    assert!(state.check(&v).is_err());
    v.receipt = None;
    v.publish = false;
    state.check(&v).unwrap();
    v.actor.epoch += 1;
    assert!(state.check(&v).is_err());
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
        state
            .report(
                &report("later", 200, false),
                "m",
                ClientReceiptState::Delivered
            )
            .unwrap()
            .result(),
        (Some(DeliveryState::Delivered), false)
    );
    assert_eq!(
        state
            .report(&report("later", 200, true), "m", ClientReceiptState::Read)
            .unwrap()
            .result(),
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
        state
            .report(&report("later", 200, true), "m", ClientReceiptState::Read)
            .unwrap()
            .result(),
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
    state.apply(1, send(), &Originals::default()).unwrap();
    assert_eq!(
        state
            .report(
                &report("suppressed", 101, true),
                "m",
                ClientReceiptState::Read
            )
            .unwrap()
            .result(),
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
    c.execute_batch("CREATE TABLE messages(id,conversation_id,sender,sequence DEFAULT 1,
            accepted_at DEFAULT 1,body DEFAULT 'body',sender_participant_id,content_type DEFAULT 'text/plain',
            body_encoding DEFAULT 'utf8',label DEFAULT 'message',in_reply_to_msg_id);
        CREATE TABLE conversations(id,tenant_id);
        CREATE TABLE audience_resources(kind,id,conversation_id,owner_id);
        CREATE TABLE resource_audiences(kind,id,conversation_id,participant_id,membership_epoch);
        CREATE TABLE message_attachments(message_id,conversation_id,artifact_id,content_type,size_bytes);
        CREATE TABLE identities(id,durable_principal_k,tenant_id);
        CREATE TABLE participants(conversation_id,participant_id,identity_id,tenant_id,membership_epoch);
        CREATE TABLE message_audiences(conversation_id,message_id,participant_id,membership_epoch,purpose);
        INSERT INTO conversations VALUES('room','t');
        INSERT INTO messages(id,conversation_id,sender) VALUES('m','room','id_1');
        INSERT INTO audience_resources VALUES('message','m','room','id_1');
        INSERT INTO resource_audiences VALUES('message','m','room','participant_2',2);
        INSERT INTO main.identities VALUES('id_1',NULL,'t'),('id_2',NULL,'t');
        CREATE TEMP VIEW identities AS
            SELECT id,CASE WHEN id='id_1' THEN 1 ELSE 2 END AS durable_principal_k,tenant_id
            FROM main.identities;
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
    let mut state = State::default();
    state.restore_history(&c).unwrap();
    let mut later = reporter.clone();
    later.membership_epoch = 2;
    assert!(state.historical["m"].matches(&later));
    for (cid, id, member) in [
        ("room", "m", &later),
        ("other", "m", &reporter),
        ("room", "missing", &reporter),
    ] {
        assert!(matches!(state.receipt_source(cid, id, member), Err(e) if e.code == "forbidden"));
    }
    let (_, source) = state.receipt_source("room", "m", &reporter).unwrap();
    let mut source = source.unwrap();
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
