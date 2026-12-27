//! The installed audio route of a public assistant. Each test takes away one
//! right the audio depends on and expects this route to end with that commit,
//! not at some later read.
use super::*;
use crate::{
    AssistantProviderApplied, AssistantProviderContext, AssistantProviderMediaRoute, AuthorityMode,
    AuthorityScope, AuthorityWait,
};
use connect_protocol::{membership::*, messages::*, session_control::Action};
use std::time::{Duration, Instant};

struct Call {
    f: Fixture,
    lease: crate::SessionOfferLease,
    target: usize,
    endpoint: String,
    context_key: String,
    context: AssistantProviderContext,
    created: crate::AssistantProviderCreated,
    /// Exactly what the provider was given.
    given: String,
    applied: Arc<AssistantProviderApplied>,
    route: AssistantProviderMediaRoute,
    _watcher: crate::MediaAuthorizationWatcher,
}

fn wait() -> AuthorityWait {
    AuthorityWait::new(Duration::from_secs(2))
}

async fn call() -> Call {
    call_after(|_, _| ()).await.0
}

/// An assistant whose native call only the live Session owner holds.
async fn call_after<T>(before: impl FnOnce(&Fixture, usize) -> T) -> (Call, T) {
    let (mut f, endpoint, target) = setup_without_offer(true);
    let identity = f.store.revalidate(&f.keys[target]).unwrap().identity_id;
    let mut scope = Scope::collaboration(vec!["*".into()]);
    scope.operations.push("stream.subscribe".into());
    f.keys[target] = f
        .store
        .issue(&identity, scope, crate::now() + 600)
        .unwrap()
        .id;
    let writer = native_wire::session_dispatch::open(&f);
    let _ = f.store.bind_session_writer(&writer);
    let _ = f.store.load_runtime_memberships();
    let _ = f.store.endpoint_directory();
    let mut request = f.native_request_for(target, 600, "public-ai");
    let crate::PeerCommand::NativeConnectionOffer(offer) = &mut request.command else {
        panic!()
    };
    offer.expected_revision = None;
    let lease = f
        .store
        .register_offer_for_test(&f.keys[target], &request, true)
        .await;
    let given = before(&f, target);
    let owner = f.store.revalidate(&f.keys[0]).unwrap();
    let context_key = f
        .store
        .issue(&owner.identity_id, owner.scope, crate::now() + 600)
        .unwrap()
        .id;
    let read = f
        .store
        .try_native_assistant_context_read(lease.origin(), &context_key, &endpoint)
        .unwrap();
    let context = f
        .store
        .prepare_native_assistant_provider("public-audio", read)
        .unwrap();
    let (created, json, applied) = delivered(&f, &context);
    let applied = Arc::new(applied);
    let watcher = f.store.start_media_authorization_watcher().unwrap();
    let route = f
        .store
        .install_native_assistant_media_route(&context, &applied, &wait())
        .unwrap();
    assert!(route.current());
    let call = Call {
        f,
        lease,
        target,
        endpoint,
        context_key,
        context,
        created,
        given: json,
        applied,
        route,
        _watcher: watcher,
    };
    (call, given)
}

fn delivered(
    f: &Fixture,
    context: &AssistantProviderContext,
) -> (
    crate::AssistantProviderCreated,
    String,
    AssistantProviderApplied,
) {
    let read = f.store.try_native_assistant_provider_read(context).unwrap();
    let (attempt, read) = f
        .store
        .begin_native_assistant_provider(context.clone(), read)
        .unwrap();
    drop(read);
    let created = attempt.created("public-audio-provider".into()).unwrap();
    f.store
        .record_native_assistant_provider_created(&created)
        .unwrap();
    let read = f.store.try_native_assistant_provider_read(context).unwrap();
    let json = read.context_json().unwrap().to_owned();
    let (export, read) = f
        .store
        .begin_native_assistant_export(context.clone(), read)
        .unwrap();
    drop(read);
    let applied = export.acknowledged(&json).unwrap();
    f.store.record_native_assistant_delivered(&applied).unwrap();
    (created, json, applied)
}

impl Call {
    /// Neither the context owner nor the assistant.
    fn listener(&self) -> usize {
        3 - self.target
    }
    fn install(&self) -> crate::Result<AssistantProviderMediaRoute> {
        self.f
            .store
            .install_native_assistant_media_route(&self.context, &self.applied, &wait())
    }
    fn revoke(&self, credential: &str) {
        let operator = self.f.store.revalidate(&self.f.admin).unwrap();
        self.f.store.revoke(&operator, credential).unwrap();
    }
    fn session(&self, member: usize, action: Action) {
        let revision = self.f.runtime_session().session.topology_revision;
        self.f
            .session_control(member, "session-change", revision, action)
            .unwrap();
    }
    fn leave(&self) {
        let participant_id = self.f.pids[self.listener()].clone();
        self.session(self.listener(), Action::Leave { participant_id });
    }
    fn provision(&self, command: ProvisioningCommand) {
        self.f
            .store
            .execute_provisioning(&self.f.admin, command)
            .unwrap();
    }
    /// The commit itself ended this route, and nothing can bring it back.
    fn assert_lost(&self) {
        assert!(self.route.ended(), "the commit left the audio route open");
        assert!(!self.route.current());
        assert!(self.install().is_err());
    }
    fn assert_kept(&self) {
        assert!(self.route.current(), "an unrelated commit ended the audio");
    }
}

fn say(f: &Fixture, member: usize, request: &str, audience: MessageAudience) -> String {
    let Outcome::Accepted { message_id, .. } = f
        .store
        .execute(
            &f.keys[member],
            &Operation::Send {
                request_id: request.into(),
                conversation_id: f.cid.clone(),
                message: MessageDraft::text(audience, "text the model may be given"),
            },
        )
        .unwrap()
    else {
        panic!()
    };
    message_id
}

fn membership(f: &Fixture, member: usize, id: &str, change: MembershipAction) -> MembershipOutcome {
    let revision = f
        .store
        .membership_snapshot(&f.keys[member], &f.cid)
        .unwrap()
        .revision;
    f.store
        .execute_membership(
            &f.keys[member],
            MembershipRequest {
                operation_id: id.into(),
                conversation_id: f.cid.clone(),
                expected_revision: revision,
                change,
            },
        )
        .unwrap()
}

/// Publish the next Session roster with one member present or gone, as the
/// Session host does when its in-memory topology changes.
fn listener_is(f: &Fixture, member: usize, state: &str) {
    let now = f.runtime_session();
    let mut session = now.session.clone();
    session.revision += 1;
    session.topology_revision += 1;
    let ids = f
        .keys
        .iter()
        .map(|key| f.store.revalidate(key).unwrap().identity_id)
        .collect::<Vec<_>>();
    let c = f.store.connection().unwrap();
    let present = crate::runtime_membership::adapters::roster(&c, "session").unwrap();
    let members = f
        .pids
        .iter()
        .enumerate()
        .filter_map(|(of, pid)| {
            let was = present.iter().find(|m| m.participant == *pid);
            let state = match of == member {
                true => state,
                false => was.map(|_| "present")?,
            };
            Some(crate::RuntimeRosterMember {
                invitation: None,
                member: crate::audience::member(&c, &ids[of], &f.cid, true).unwrap(),
                state: state.into(),
                role: was.map_or("participant".into(), |m| m.role.to_string()),
                accepted: was.and_then(|m| m.accepted.as_deref().cloned()),
            })
        })
        .collect();
    let tenant = c
        .query_row(
            "SELECT tenant_id FROM conversations WHERE id=?1",
            [&f.cid],
            |r| r.get(0),
        )
        .unwrap();
    drop(c);
    f.store
        .publish_runtime_roster(crate::RuntimeRoster {
            closed: false,
            codec_policy: None,
            record_retention: None,
            terminal_reason_code: None,
            record_connections: vec![],
            counterpart_identity: ids[1].clone(),
            session,
            reconnect_deadline: None,
            initiator_identity: now.initiator_identity.clone(),
            conversation_k: now.conversation_k,
            conversation_revision: now.conversation_revision,
            tenant,
            members,
        })
        .unwrap();
}

#[tokio::test]
async fn a_held_writer_and_held_sql_do_not_pause_the_assistant() {
    let call = call().await;
    let scope = AuthorityScope::conversation(&call.f.cid, AuthorityMode::Write).unwrap();
    let memory_read = || {
        call.f
            .store
            .try_native_assistant_memory_read(&call.context, &call.applied)
    };
    assert!(memory_read().is_ok());
    let writer = call.f.store.acquire_authority(&[scope], &wait()).unwrap();
    // The former check answers busy for the whole time.
    assert_eq!(memory_read().unwrap_err().code, "authority-busy");
    for _ in 0..1000 {
        assert!(call.route.current());
    }
    drop(writer);
    let sql = call.f.store.connection().unwrap();
    for _ in 0..1000 {
        assert!(call.route.current());
    }
    drop(sql);
    call.assert_kept();
}

#[tokio::test]
async fn the_assistant_outlives_the_short_deadline_of_one_read() {
    let call = call().await;
    assert!(call.route.expires_at() > crate::now() + 30);
    let until = Instant::now() + Duration::from_secs(6);
    while Instant::now() < until {
        assert!(call.route.current());
        std::thread::sleep(Duration::from_millis(20));
    }
}

#[tokio::test]
async fn a_new_message_or_another_role_keeps_the_assistant() {
    let call = call().await;
    say(&call.f, 0, "later", MessageAudience::All(AllAudience::All));
    call.assert_kept();
    call.session(
        0,
        Action::Role {
            participant_id: call.f.pids[call.listener()].clone(),
            role: "observer".into(),
        },
    );
    call.assert_kept();
}

#[tokio::test]
async fn a_rolled_back_change_gives_the_assistant_back() {
    let call = call().await;
    {
        let c = call.f.change_fixture();
        c.execute_batch("SAVEPOINT refused").unwrap();
        c.execute(
            "UPDATE endpoints SET verification_state='revoked' WHERE id=?1",
            [&call.endpoint],
        )
        .unwrap();
        c.execute_batch("ROLLBACK TO refused; RELEASE refused")
            .unwrap();
    }
    call.assert_kept();
}

#[tokio::test]
async fn the_people_who_remain_keep_the_same_call_when_someone_leaves() {
    // A message the listener never saw becomes visible for the others only.
    let (call, _) = call_after(|f, target| {
        let pids = [0, target].map(|n| f.pids[n].clone());
        say(f, 0, "both", MessageAudience::All(AllAudience::All));
        say(f, 0, "aside", MessageAudience::Participants(pids.into()));
    })
    .await;
    call.leave();
    assert!(call.route.ended(), "audio went on before the new check");
    assert!(call.context.group_changed());
    let route = call.install().unwrap();
    assert!(route.current() && !call.context.group_changed());
    assert!(!call.given.contains("aside"));

    // What the model learns now is only between the people who remain.
    let sending = call.update();
    call.applied.sending(&sending.update).unwrap();
    let export = call.export(&sending);
    call.f
        .store
        .record_native_assistant_update_delivered(&export.acknowledged(&sending.json).unwrap())
        .unwrap();
    assert!(route.current());
    let receipts = |member: usize| {
        let request = connect_protocol::Operation::ContextDeliveries {
            conversation_id: call.f.cid.clone(),
            before: None,
            limit: 10,
        };
        let seen = call.f.store.execute(&call.f.keys[member], &request);
        serde_json::to_string(&seen.unwrap()).unwrap()
    };
    let update = sending.update.delivery_id();
    assert!(receipts(0).contains(update));
    assert!(!receipts(call.listener()).contains(update));
}

#[tokio::test]
async fn a_right_lost_while_someone_leaves_ends_the_assistant() {
    let call = call().await;
    call.leave();
    call.revoke(&call.context_key);
    call.assert_lost();
}

#[tokio::test]
async fn someone_joining_ends_this_call_for_good() {
    let (call, _) = call_after(|f, target| listener_is(f, 3 - target, "left")).await;
    listener_is(&call.f, call.listener(), "present");
    call.assert_lost();
    assert!(call.context.group_changed());
    // The call heard speech the newcomer did not. It does not come back
    // when they leave again; a new call takes over.
    listener_is(&call.f, call.listener(), "left");
    call.assert_lost();
    assert!(call.context.group_changed());
}

#[tokio::test]
async fn someone_who_comes_back_ends_the_call_that_went_on_without_them() {
    let call = call().await;
    listener_is(&call.f, call.listener(), "left");
    assert!(call.install().unwrap().current());
    listener_is(&call.f, call.listener(), "present");
    assert!(call.install().is_err());
    assert!(call.context.group_changed());
}

#[tokio::test]
async fn waiting_for_another_group_needs_no_timer() {
    let call = call().await;
    let session = call.lease.origin().session_id();
    let group = call.f.store.assistant_group(session).unwrap();
    let changed = group.changed();
    tokio::pin!(changed);
    say(&call.f, 0, "talk", MessageAudience::All(AllAudience::All));
    let nothing = tokio::time::timeout(Duration::from_millis(50), &mut changed).await;
    assert!(nothing.is_err(), "a message is not another group");
    call.leave();
    let left = tokio::time::timeout(Duration::from_secs(1), changed).await;
    assert!(left.is_ok(), "nobody told the waiting assistant");
}

#[tokio::test]
async fn removing_someone_silences_the_assistant_until_the_smaller_group_is_known() {
    let call = call().await;
    membership(
        &call.f,
        call.listener(),
        "leave",
        MembershipAction::Leave {},
    );
    assert!(call.route.ended(), "audio went on before the new check");
    // The Session host has not published the smaller group yet.
    assert_eq!(call.install().unwrap_err().code, "authority-busy");
}

#[tokio::test]
async fn losing_a_credential_the_assistant_uses_ends_it() {
    for own in [false, true] {
        let call = call().await;
        let lost = if own {
            &call.f.keys[call.target]
        } else {
            &call.context_key
        };
        call.revoke(lost);
        call.assert_lost();
    }
}

#[tokio::test]
async fn losing_the_provider_endpoint_or_device_ends_the_assistant() {
    for device in [false, true] {
        let call = call().await;
        call.provision(if device {
            ProvisioningCommand::RevokeDevice {
                operation_id: "device-withdrawn".into(),
                device_id: "assistant-context-provider".into(),
                expected_revision: 0,
            }
        } else {
            ProvisioningCommand::RevokeEndpoint {
                operation_id: "endpoint-withdrawn".into(),
                endpoint_id: call.endpoint.clone(),
                expected_revision: 1,
            }
        });
        call.assert_lost();
    }
}

#[tokio::test]
async fn losing_shared_history_the_assistant_was_given_ends_it() {
    let (call, sharing) = call_after(|f, target| {
        let own = MessageAudience::Participants(vec![f.pids[target].clone()]);
        let id = say(f, target, "assistant-only", own);
        let others = (0..f.pids.len()).filter(|n| *n != target);
        let MembershipOutcome::Sharing { sharing_id, .. } = membership(
            f,
            target,
            "share-with-everyone",
            MembershipAction::ShareHistory {
                resources: vec![ContentRef {
                    kind: ContentKind::Message,
                    id,
                }],
                participants: others.map(|n| f.pids[n].clone()).collect(),
                provenance: "history for one call".into(),
            },
        ) else {
            panic!()
        };
        sharing_id
    })
    .await;
    membership(
        &call.f,
        call.target,
        "stop-sharing",
        MembershipAction::RevokeHistoryShare {
            sharing_id: sharing,
        },
    );
    call.assert_lost();
}

#[tokio::test]
async fn deleting_a_record_the_assistant_was_given_ends_it() {
    let (call, (uuid, scope)) = call_after(|f, _| {
        let everyone = (0..f.pids.len()).collect::<Vec<_>>();
        private_provider::record_custody::ready_record_for(f, &everyone)
    })
    .await;
    let store = &call.f.store;
    let record = store
        .read_record(&scope, Some(&uuid), None, None)
        .unwrap()
        .unwrap();
    let handle = record.handle.clone();
    drop(record);
    call.assert_kept();
    assert!(call.given.contains("private Record custody"));
    store
        .mutate_record(
            &scope,
            "delete-given-record",
            crate::records::RecordMutationKind::Delete,
            "delete-given-record-fingerprint",
            &handle,
            |_| Ok(None),
        )
        .unwrap()
        .unwrap();
    call.assert_lost();
}

#[tokio::test]
async fn the_assistants_call_ending_ends_its_audio() {
    let call = call().await;
    call.lease.retire();
    call.assert_lost();
}

#[tokio::test]
async fn ending_the_session_ends_the_assistant() {
    let call = call().await;
    call.f
        .store
        .execute(
            &call.f.keys[0],
            &Operation::SessionEnd {
                request_id: "end".into(),
                conversation_id: call.f.cid.clone(),
                session_id: "session".into(),
                reason: None,
            },
        )
        .unwrap();
    call.assert_lost();
}

#[tokio::test]
async fn asking_the_provider_to_end_ends_the_assistant() {
    let call = call().await;
    call.f
        .store
        .begin_native_assistant_end(&call.created)
        .unwrap();
    call.assert_lost();
}

/// An update of a running instance, up to its export.
struct Sending {
    update: crate::AssistantProviderUpdate,
    json: String,
}

impl Call {
    fn update(&self) -> Sending {
        let (store, context, applied) = (&self.f.store, &self.context, &self.applied);
        let read = store
            .try_native_assistant_memory_read(context, applied)
            .unwrap();
        let update = store
            .prepare_native_assistant_update("more-context", context, applied, read)
            .unwrap();
        let read = store
            .try_native_assistant_update_read(&update, applied)
            .unwrap();
        let json = read.context_json().unwrap().to_owned();
        Sending { update, json }
    }
    fn export(&self, sending: &Sending) -> crate::AssistantProviderUpdateExport {
        let store = &self.f.store;
        let read = store
            .try_native_assistant_update_read(&sending.update, &self.applied)
            .unwrap();
        store
            .begin_native_assistant_update(&sending.update, read)
            .unwrap()
    }
}

#[tokio::test]
async fn the_assistant_keeps_talking_while_a_new_message_is_sent_to_it() {
    let call = call().await;
    say(&call.f, 0, "news", MessageAudience::All(AllAudience::All));
    let sending = call.update();
    call.assert_kept();
    call.applied.sending(&sending.update).unwrap();
    let export = call.export(&sending);
    call.assert_kept();
    // What the assistant says meanwhile can still be recorded.
    assert!(call
        .f
        .store
        .try_native_assistant_memory_read(&call.context, &call.applied)
        .is_ok());
    // Its right can also be installed again before the provider answers.
    assert!(call.install().unwrap().current());
    call.f
        .store
        .record_native_assistant_update_delivered(&export.acknowledged(&sending.json).unwrap())
        .unwrap();
    call.assert_kept();
    assert!(call.install().unwrap().current());
}

#[tokio::test]
async fn a_message_nobody_waits_for_ends_the_assistant() {
    let call = call().await;
    say(&call.f, 0, "news", MessageAudience::All(AllAudience::All));
    let _export = call.export(&call.update());
    call.assert_lost();
}

#[tokio::test]
async fn an_unconfirmed_or_cut_off_message_ends_the_assistant() {
    for cut_off in [false, true] {
        let call = call().await;
        say(&call.f, 0, "news", MessageAudience::All(AllAudience::All));
        let sending = call.update();
        call.applied.sending(&sending.update).unwrap();
        let export = call.export(&sending);
        call.assert_kept();
        let store = &call.f.store;
        if cut_off {
            let rejected = export.rejected(crate::AssistantContextFailure::Truncated);
            store
                .record_native_assistant_update_rejected(&rejected)
                .unwrap();
        } else {
            store.native_assistant_update_uncertain(&export).unwrap();
        }
        call.assert_lost();
    }
}

#[tokio::test]
async fn a_message_that_was_never_sent_keeps_the_assistant() {
    let call = call().await;
    say(&call.f, 0, "news", MessageAudience::All(AllAudience::All));
    let sending = call.update();
    call.applied.sending(&sending.update).unwrap();
    call.f
        .store
        .record_native_assistant_update_rejected(&sending.update.not_exported())
        .unwrap();
    call.assert_kept();
    assert!(call.install().unwrap().current());
}

/// The new message counts from the moment it is sent, not from the answer.
#[tokio::test]
async fn losing_the_new_message_while_it_is_sent_ends_the_assistant() {
    let call = call().await;
    let (f, target) = (&call.f, call.target);
    let own = MessageAudience::Participants(vec![f.pids[target].clone()]);
    let id = say(f, target, "assistant-only", own);
    let MembershipOutcome::Sharing { sharing_id, .. } = membership(
        f,
        target,
        "share-with-everyone",
        MembershipAction::ShareHistory {
            resources: vec![ContentRef {
                kind: ContentKind::Message,
                id,
            }],
            participants: (0..f.pids.len())
                .filter(|n| *n != target)
                .map(|n| f.pids[n].clone())
                .collect(),
            provenance: "history for one update".into(),
        },
    ) else {
        panic!()
    };
    let sending = call.update();
    assert!(sending.json.contains("text the model may be given"));
    call.applied.sending(&sending.update).unwrap();
    let _export = call.export(&sending);
    call.assert_kept();
    membership(
        f,
        target,
        "stop-sharing",
        MembershipAction::RevokeHistoryShare { sharing_id },
    );
    call.assert_lost();
}
