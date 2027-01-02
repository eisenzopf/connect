#![allow(clippy::unwrap_used)]
use super::*;
use crate::changed_rows::Changed as _;
use crate::{Route, Scope};
use connect_protocol::{Limits, Operation, Outcome};
pub(crate) struct Fixture {
    pub(crate) dir: tempfile::TempDir,
    pub(crate) store: Arc<Store>,
    pub(crate) sender: String,
    pub(crate) key: String,
    pub(crate) bot: String,
    pub(crate) admin: String,
    pub(crate) cid: String,
}
impl Fixture {
    pub(crate) fn new() -> Self {
        Self::with_route_credential_lasting(600)
    }
    /// The route's own credential is a real grant that ends after `seconds`.
    pub(crate) fn with_route_credential_lasting(seconds: i64) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(
            Store::initialize_owned_for_test(&dir.path().join("state.sqlite3"), Limits::default())
                .unwrap(),
        );
        let sender = store.create_identity("sender").unwrap().id;
        let bot = store.create_identity("bot").unwrap().id;
        let admin = store
            .issue(&sender, Scope::operator(), crate::now() + 600)
            .unwrap()
            .id;
        let key = store
            .issue(&sender, Scope::operator(), crate::now() + 600)
            .unwrap()
            .id;
        let bot_key = store
            .issue(&bot, Scope::operator(), crate::now() + seconds)
            .unwrap()
            .id;
        let Outcome::Conversation(conv) = store
            .execute(
                &key,
                &Operation::Create {
                    request_id: "conversation".into(),
                    request: connect_protocol::conversations::CreateRequest::persistent(vec![
                        bot.clone()
                    ]),
                },
            )
            .unwrap()
        else {
            panic!()
        };
        store
            .configure_route(
                &admin,
                &Route {
                    id: "route".into(),
                    identity_id: bot.clone(),
                    credential_id: bot_key.clone(),
                    conversation_id: conv.id.clone(),
                    connector: "vapi".into(),
                    target: "12345678-1234-1234-1234-123456789012".into(),
                    source: None,
                    enabled: true,
                    incoming_to: connect_protocol::messages::MessageAudience::all(),
                },
            )
            .unwrap();
        Self {
            dir,
            store,
            sender,
            key,
            bot,
            admin,
            cid: conv.id,
        }
    }
    pub(crate) fn send(&self, id: &str) {
        self.store
            .execute(
                &self.key,
                &Operation::Send {
                    request_id: id.into(),
                    conversation_id: self.cid.clone(),
                    message: connect_protocol::messages::MessageDraft::text_all(id),
                },
            )
            .unwrap();
    }
    pub(crate) fn claim(&self) -> ProviderJob {
        self.send("first");
        self.store.claim_provider_job().unwrap().unwrap()
    }
    pub(crate) fn admit(
        &self,
        role: &Arc<ProviderWorkerOwnership>,
        job: &ProviderJob,
    ) -> Result<DispatchPermit> {
        self.store
            .admit_provider_dispatch(role, job, &AuthorityWait::new(Duration::from_secs(1)))
    }
    pub(crate) fn state(&self, id: &str) -> String {
        state(&self.store, id)
    }
    /// Later sends use a real grant that ends after `seconds`.
    pub(crate) fn expire_sender_after(&mut self, seconds: i64) {
        self.key = self
            .store
            .issue(&self.sender, Scope::operator(), crate::now() + seconds)
            .unwrap()
            .id;
    }
}
/// The one original job, as the installed owner answers it.
fn stored(store: &Store, id: &str) -> installed::Job {
    installed::job(&store.connection().unwrap(), id)
        .unwrap()
        .unwrap()
}
fn state(store: &Store, id: &str) -> String {
    stored(store, id).state
}
#[test]
fn dispatch_is_single_use_exact_claim_and_body_bound_with_no_foreign_role_fallback() {
    let f = Fixture::new();
    let job = f.claim();
    let role = f.store.acquire_provider_worker().unwrap();
    let before = Store::inspect_snapshot(f.store.path()).unwrap();
    let mut copied = job.clone();
    copied.body.push_str(" tampered");
    assert_eq!(f.admit(&role, &copied).unwrap_err().code, "forbidden");
    copied = job.clone();
    copied.context = None;
    assert_eq!(f.admit(&role, &copied).unwrap_err().code, "forbidden");
    copied = job.clone();
    copied.previous_chat_id = Some("borrowed-chat".into());
    assert_eq!(f.admit(&role, &copied).unwrap_err().code, "conflict");
    let other = Fixture::new();
    let foreign = other.store.acquire_provider_worker().unwrap();
    assert_eq!(f.admit(&foreign, &job).unwrap_err().code, "forbidden");
    assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
    let permit = f.admit(&role, &job).unwrap();
    assert!(permit.check().is_ok());
    let admitted = Store::inspect_snapshot(f.store.path()).unwrap();
    assert_eq!(f.admit(&role, &job).unwrap_err().code, "conflict");
    assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), admitted);
    permit.admit_effect().unwrap();
    assert_eq!(
        permit.clone().admit_effect(),
        Err(connect_connector_api::Failure::Uncertain)
    );
    drop(permit);
    assert_eq!(
        f.store.reject_provider_claim(&job).unwrap_err().code,
        "forbidden"
    );
}
#[test]
fn current_source_changes_between_claim_and_dispatch_deny_without_admission() {
    for mode in ["credential", "route", "member"] {
        let f = Fixture::new();
        let job = f.claim();
        let role = f.store.acquire_provider_worker().unwrap();
        match mode {
            "credential" => {
                let actor =
                    actor_from_connection(&f.store.connection().unwrap(), &f.admin).unwrap();
                f.store.revoke(&actor, &f.key).unwrap();
            }
            "route" => {
                let mut route = job.route.clone();
                route.enabled = false;
                f.store.configure_route(&f.admin, &route).unwrap();
            }
            _ => {
                use connect_protocol::membership::*;
                let snap = f.store.membership_snapshot(&f.admin, &f.cid).unwrap();
                let part = snap
                    .participants
                    .iter()
                    .find(|p| p.identity_id == f.bot)
                    .unwrap();
                f.store
                    .execute_membership(
                        &f.admin,
                        MembershipRequest {
                            operation_id: "remove".into(),
                            conversation_id: f.cid.clone(),
                            expected_revision: snap.revision,
                            change: MembershipAction::Remove {
                                participant_id: part.participant_id.clone(),
                                reason: None,
                            },
                        },
                    )
                    .unwrap();
            }
        }
        let before = Store::inspect_snapshot(f.store.path()).unwrap();
        assert!(f.admit(&role, &job).is_err(), "{mode}");
        assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
        f.store.reject_provider_claim(&job).unwrap();
        assert_eq!(f.state(&job.id), "cancelled");
    }
}
#[test]
fn retired_worker_keeps_pending_authority_until_last_transport_clone_and_does_not_adopt() {
    let f = Fixture::new();
    let job = f.claim();
    let role = f.store.acquire_provider_worker().unwrap();
    let permit = f.admit(&role, &job).unwrap();
    let transport = permit.clone();
    drop(permit);
    let ended = transport.ended();
    assert!(!ended.is_cancelled());
    role.retire();
    drop(role);
    assert!(ended.is_cancelled());
    assert!(transport.check().is_err());
    assert_eq!(
        f.store.acquire_provider_worker().unwrap_err().code,
        "runtime-role-busy"
    );
    let before = Store::inspect_snapshot(f.store.path()).unwrap();
    std::thread::scope(|threads| {
        let writer = threads.spawn(|| {
            let actor = actor_from_connection(&f.store.connection().unwrap(), &f.admin)?;
            f.store.revoke(&actor, &f.key)
        });
        crate::authority_fences::test_wait_for_writer(
            &f.store,
            &AuthorityScope::identity(&f.sender, AuthorityMode::Write).unwrap(),
        );
        assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
        drop(transport);
        writer.join().unwrap().unwrap();
    });
    f.store.acquire_provider_worker().unwrap();
}
// Only the Session owner in connect-service writes Session facts, so the
// Session half of this rule is checked there by
// `a_claimed_provider_request_keeps_the_session_state_it_selected`.
#[test]
fn context_revalidation_is_watermark_bounded_and_does_not_export_changed_session_metadata() {
    let f = Fixture::new();
    let job = f.claim();
    f.send("later-source");
    let role = f.store.acquire_provider_worker().unwrap();
    let permit = f.admit(&role, &job).unwrap();
    assert!(permit.check().is_ok());
    let context = job.context.as_deref().unwrap();
    assert!(context.contains("first") && !context.contains("later-source"));

    // Each receipt tells how far its own selection reached.
    let reached = |job: &str| {
        let page = f.store.execute(
            &f.key,
            &Operation::ContextDeliveries {
                conversation_id: f.cid.clone(),
                before: None,
                limit: 100,
            },
        );
        let Outcome::ContextDeliveries(page) = page.unwrap() else {
            panic!("context deliveries")
        };
        let id = format!("provider-job:{job}");
        let mut found = page.deliveries.into_iter().filter(|d| d.id == id);
        found.next().unwrap().watermark
    };
    let first = reached(&job.id);
    assert!(first > 0);
    drop(permit);
    f.store
        .finish_provider_job(&job, "completed", Some("remote"), None)
        .unwrap();
    let later = f.store.claim_provider_job().unwrap().unwrap();
    assert!(reached(&later.id) > first);
    assert_eq!(reached(&job.id), first);
}
#[test]
fn recovery_distinguishes_unadmitted_local_claims_from_possible_effects_and_restored_pending() {
    let f = Fixture::new();
    let job = f.claim();
    assert_eq!(f.store.recover_provider_jobs().unwrap(), 1);
    assert_eq!(f.state(&job.id), "cancelled");
    let f = Fixture::new();
    let job = f.claim();
    let role = f.store.acquire_provider_worker().unwrap();
    let permit = f.admit(&role, &job).unwrap();
    drop(permit);
    assert_eq!(f.store.recover_provider_jobs().unwrap(), 1);
    assert_eq!(f.state(&job.id), "uncertain");
    assert!(f.store.claim_provider_job().unwrap().is_none());
    let f = Fixture::new();
    f.send("pending-at-backup");
    let backup = f.dir.path().join("copy.sqlite3");
    f.store.backup(&backup).unwrap();
    let original = f.store.claim_provider_job().unwrap().unwrap();
    let role = f.store.acquire_provider_worker().unwrap();
    let permit = f.admit(&role, &original).unwrap();
    drop(permit);
    let copy = Store::open_owned_for_test(&backup, Limits::default()).unwrap();
    // Only claimed work needs recovery. The copy cannot know whether its
    // queued job was sent since the backup, so its claim settles it instead.
    assert_eq!(copy.recover_provider_jobs().unwrap(), 0);
    assert_eq!(state(&copy, &original.id), "pending");
    assert!(copy.claim_provider_job().unwrap().is_none());
    assert_eq!(state(&copy, &original.id), "uncertain");
    assert!(!stored(&copy, &original.id).admitted);
    assert!(copy.claim_provider_job().unwrap().is_none());
    assert_eq!(f.state(&original.id), "sending");
}
#[test]
fn admitted_custody_and_queued_route_order_survive_backup_without_a_second_creation() {
    let f = Fixture::new();
    let first = f.claim();
    f.send("second");
    assert!(f.store.claim_provider_job().unwrap().is_none());
    let role = f.store.acquire_provider_worker().unwrap();
    let permit = f.admit(&role, &first).unwrap();
    drop(permit);
    let backup = f.dir.path().join("admitted-copy.sqlite3");
    let snap = f.store.backup(&backup).unwrap();
    assert_eq!(snap, Store::inspect_snapshot(&backup).unwrap());
    let copy = Store::open_owned_for_test(&backup, Limits::default()).unwrap();
    let c = copy.connection().unwrap();
    let sender = actor_from_connection(&c, &f.key).unwrap();
    let jobs: Vec<_> = crate::providers::status(&c, &sender, &f.cid, 10)
        .unwrap()
        .into_iter()
        .map(|delivery| delivery.job_id)
        .filter(|id| id != &first.id)
        .collect();
    drop(c);
    let [second] = jobs.try_into().unwrap();
    assert_eq!(copy.recover_provider_jobs().unwrap(), 1);
    assert_eq!(state(&copy, &first.id), "uncertain");
    // The unresolved first send keeps its place ahead of the second.
    assert!(copy.claim_provider_job().unwrap().is_none());
    assert_eq!(state(&copy, &second), "pending");
    // Settling the first releases the route. The copy still cannot send the
    // second, because the original installation may have.
    copy.apply_connector_receipt(
        "vapi",
        &crate::providers::sms_final_receipt(&first.id, "remote", "settled", "delivered"),
    )
    .unwrap();
    assert!(copy.claim_provider_job().unwrap().is_none());
    assert_eq!(state(&copy, &second), "uncertain");
    assert!(stored(&copy, &first.id).admitted);
    assert!(!stored(&copy, &second).admitted);
}

#[test]
fn restored_provider_recovery_drains_1030_conversations_in_bounded_exact_batches() {
    // Queued jobs a prior installation stored in SQL, each with its own
    // room, route, message and enqueue-time file identity stamp.
    let dir = tempfile::tempdir().unwrap();
    let prior = Store::initialize(&dir.path().join("prior.sqlite3"), Limits::default()).unwrap();
    let sender = prior.create_identity("sender").unwrap().id;
    let bot = prior.create_identity("bot").unwrap().id;
    let issue = |id: &str| {
        prior
            .issue(id, Scope::operator(), crate::now() + 600)
            .unwrap()
            .id
    };
    let (key, bot_key) = (issue(&sender), issue(&bot));
    let room = |n: usize| format!("recovery-cid-{n}");
    for rooms in (0..1030).collect::<Vec<_>>().chunks(64) {
        let scopes: Vec<_> = rooms
            .iter()
            .map(|n| AuthorityScope::conversation(&room(*n), AuthorityMode::Write).unwrap())
            .chain(
                [&sender, &bot]
                    .map(|id| AuthorityScope::identity(id, AuthorityMode::Write).unwrap()),
            )
            .collect();
        let writer = prior.try_acquire_authority(&scopes).unwrap();
        let mut c = prior.connection_with_authority(&writer).unwrap();
        let tx = c.transaction().unwrap();
        for n in rooms {
            let cid = room(*n);
            let route = format!("recovery-route-{n}");
            let msg = format!("recovery-msg-{n}");
            let job = format!("recovery-job-{n}");
            tx.execute("INSERT INTO main.conversations(id,tenant_id,creator_identity,opened_at) VALUES(?1,'tnt_default',?2,?3)", params![cid,sender,crate::now()]).changed();
            tx.execute("INSERT INTO main.participants(conversation_id,identity_id,tenant_id,kind,role) SELECT ?1,id,tenant_id,kind,CASE id WHEN ?2 THEN 'owner' ELSE 'participant' END FROM main.identities WHERE id IN(?2,?3)", params![cid,sender,bot]).changed();
            tx.execute("INSERT INTO main.connector_routes(id,identity_id,credential_id,conversation_id,connector,target) VALUES(?1,?2,?3,?4,'vapi','12345678-1234-1234-1234-123456789012')", params![route,bot,bot_key,cid]).changed();
            tx.execute("INSERT INTO main.messages(id,conversation_id,sender,body,sender_participant_id) SELECT ?1,?2,?3,'fixture',participant_id FROM main.participants WHERE conversation_id=?2 AND identity_id=?3", params![msg,cid,sender]).changed();
            tx.execute("INSERT INTO main.provider_jobs(id,route_id,message_id,credential_id,state) VALUES(?1,?2,?3,?4,'pending')", params![job,route,msg,key]).changed();
            tx.execute(
                "INSERT INTO main.provider_dispatch(job_id,state_identity) VALUES(?1,?2)",
                params![job, prior.authority.state_identity()],
            )
            .changed();
        }
        tx.commit().unwrap();
    }
    let backup = dir.path().join("large-provider-copy.sqlite3");
    prior.backup(&backup).unwrap();
    let copy = Store::open_owned_for_test(&backup, Limits::default()).unwrap();
    let before = Store::inspect_snapshot(copy.path()).unwrap();
    let reader = copy
        .acquire_authority(
            &[AuthorityScope::conversation(&room(0), AuthorityMode::Read).unwrap()],
            &AuthorityWait::new(Duration::from_secs(1)),
        )
        .unwrap();
    assert_eq!(
        copy.recover_provider_batch().unwrap_err().code,
        "authority-busy"
    );
    assert_eq!(Store::inspect_snapshot(copy.path()).unwrap(), before);
    drop(reader);
    assert_eq!(copy.recover_provider_batch().unwrap(), 64);
    assert_eq!(copy.recover_provider_jobs().unwrap(), 966);
    assert_eq!(copy.recover_provider_jobs().unwrap(), 0);
    let c = copy.connection().unwrap();
    let states: (usize, usize) = c
        .query_row(
            "SELECT COUNT(*),SUM(state='uncertain') FROM provider_jobs",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(states, (1030, 1030));
    assert_eq!(
        c.query_row("SELECT SUM(admitted) FROM provider_dispatch", [], |r| r
            .get::<_, usize>(
            0
        ))
        .unwrap(),
        0
    );
    drop(c);
    assert!(copy.claim_provider_job().unwrap().is_none());
}

#[test]
fn dispatch_deadline_is_bounded_by_the_original_credential_expiry() {
    let mut f = Fixture::new();
    f.expire_sender_after(2);
    let job = f.claim();
    let role = f.store.acquire_provider_worker().unwrap();
    let permit = f.admit(&role, &job).unwrap();
    assert!(permit.deadline().saturating_duration_since(Instant::now()) <= Duration::from_secs(2));
    std::thread::sleep(
        permit.deadline().saturating_duration_since(Instant::now()) + Duration::from_millis(10),
    );
    assert!(permit.check().is_err());
    assert!(permit.admit_effect().is_err());
    drop(permit);
    assert_eq!(f.store.recover_provider_jobs().unwrap(), 1);
    assert_eq!(f.state(&job.id), "uncertain");
}

/// The provider's answer reaches settlement after the sender's key ended. What
/// is known is recorded with its reason, and the answer is not delivered.
#[test]
fn an_answer_settled_after_the_sender_s_key_ended_is_recorded_and_not_delivered() {
    use connect_connector_api::lifecycle::{
        Apply, MessageReceipt, MessageState, Observation, State, Verification,
    };
    let mut f = Fixture::new();
    f.expire_sender_after(2);
    let job = f.claim();
    let role = f.store.acquire_provider_worker().unwrap();
    let permit = f.admit(&role, &job).unwrap();
    std::thread::sleep(
        permit.deadline().saturating_duration_since(Instant::now()) + Duration::from_millis(1100),
    );
    drop(permit);
    let receipt = MessageReceipt {
        observation: Observation {
            mutation_id: job.id.clone(),
            external_id: Some("remote-late".into()),
            event_id: format!("reply:{}", job.id),
            state: State::Message(MessageState::Delivered),
            verification: Verification::AuthenticatedResponse,
        },
        reply: Some("Late answer".into()),
        reply_sources: vec![],
    };
    assert_eq!(
        f.store.apply_connector_receipt("vapi", &receipt).unwrap(),
        Apply::Applied
    );
    let saved = stored(&f.store, &job.id);
    assert!(saved.observation.is_some());
    assert!(!saved.replied, "no answer is delivered for an ended key");
    let c = f.store.connection().unwrap();
    let reader = actor_from_connection(&c, &f.admin).unwrap();
    let deliveries = crate::providers::status(&c, &reader, &f.cid, 10).unwrap();
    let [delivery] = deliveries.try_into().ok().unwrap();
    assert_eq!(delivery.job_id, job.id);
    assert_eq!(
        delivery.refusal_code.as_deref(),
        Some("sender-authority-ended")
    );
    drop(c);
    let Outcome::History { messages, .. } = f
        .store
        .execute(
            &f.admin,
            &Operation::History {
                conversation_id: f.cid.clone(),
                after: None,
                limit: 50,
            },
        )
        .unwrap()
    else {
        panic!()
    };
    assert!(messages
        .iter()
        .all(|message| !format!("{message:?}").contains("Late answer")));
}

/// While a claim waits for a conversation, its message can stop being the next
/// one. The next one is in another conversation, so the claim is asked again:
/// it is busy, and not a lost Store that ends the worker.
#[test]
fn a_claim_whose_message_was_taken_while_it_waited_is_busy_and_finds_the_next_one() {
    let f = Fixture::new();
    let request = Operation::Create {
        request_id: "another-conversation".into(),
        request: connect_protocol::conversations::CreateRequest::persistent(vec![f.bot.clone()]),
    };
    let Outcome::Conversation(other) = f.store.execute(&f.key, &request).unwrap() else {
        panic!()
    };
    let bot_key = f
        .store
        .issue(&f.bot, Scope::operator(), crate::now() + 600)
        .unwrap();
    f.store
        .configure_route(
            &f.admin,
            &Route {
                id: "another-route".into(),
                identity_id: f.bot.clone(),
                credential_id: bot_key.id,
                conversation_id: other.id.clone(),
                connector: "vapi".into(),
                target: "12345678-1234-1234-1234-123456789013".into(),
                source: None,
                enabled: true,
                incoming_to: connect_protocol::messages::MessageAudience::all(),
            },
        )
        .unwrap();
    f.send("first");
    let second = Operation::Send {
        request_id: "second".into(),
        conversation_id: other.id.clone(),
        message: connect_protocol::messages::MessageDraft::text_all("second"),
    };
    f.store.execute(&f.key, &second).unwrap();
    let held = f
        .store
        .acquire_authority(
            &[AuthorityScope::conversation(&f.cid, AuthorityMode::Write).unwrap()],
            &AuthorityWait::new(Duration::from_secs(1)),
        )
        .unwrap();
    let claims: Vec<_> = (0..2)
        .map(|_| {
            let store = f.store.clone();
            std::thread::spawn(move || store.claim_provider_job())
        })
        .collect();
    // Both have chosen the first message and wait for its conversation.
    std::thread::sleep(Duration::from_millis(300));
    drop(held);
    let (taken, refused): (Vec<_>, Vec<_>) = claims
        .into_iter()
        .map(|claim| claim.join().unwrap())
        .partition(Result::is_ok);
    let taken: Vec<_> = taken.into_iter().map(|job| job.unwrap().unwrap()).collect();
    assert_eq!(taken.len(), 1);
    assert_eq!(taken[0].route.conversation_id, f.cid);
    let refused = refused.into_iter().next().unwrap().err().unwrap();
    assert_eq!(refused.code, "authority-busy", "{refused:?}");
    let next = f.store.claim_provider_job().unwrap().unwrap();
    assert_eq!(next.route.conversation_id, other.id);
}

/// A message queued by a key that then really runs out is cancelled before
/// any provider request, and the refusal writes nothing. The same wait with
/// a key that is still current is admitted, so it is the key's end that
/// refuses.
#[test]
fn a_sender_key_that_ran_out_before_dispatch_cancels_the_queued_job_without_admission() {
    for (lifetime, admitted) in [(600, true), (2, false)] {
        let mut f = Fixture::new();
        f.expire_sender_after(lifetime);
        let job = f.claim();
        let role = f.store.acquire_provider_worker().unwrap();
        std::thread::sleep(Duration::from_millis(3100));
        if admitted {
            drop(f.admit(&role, &job).unwrap());
            continue;
        }
        let before = Store::inspect_snapshot(f.store.path()).unwrap();
        assert_eq!(f.admit(&role, &job).unwrap_err().code, "unauthorized");
        assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
        f.store.reject_provider_claim(&job).unwrap();
        assert_eq!(f.state(&job.id), "cancelled");
    }
}

#[test]
fn mounted_discard_revalidates_the_operator_without_sql_reads() {
    let f = Fixture::new();
    let job = f.claim();
    f.store
        .finish_provider_job(&job, "failed", None, None)
        .unwrap();
    let key = f
        .store
        .issue(&f.sender, Scope::operator(), crate::now() + 600)
        .unwrap();
    let stale = f.store.revalidate(&key.id).unwrap();
    let current = f.store.revalidate(&f.admin).unwrap();
    f.store.revoke(&current, &key.id).unwrap();

    let discard = |actor, label, expected| {
        let (result, cost) = crate::append_budget::measure_cost(&f.store, label, expected, || {
            f.store.discard_failed_chat_job(actor, &job.id)
        });
        assert_eq!(cost.reads, 0, "{label}");
        result
    };
    assert!(discard(&stale, "provider.discard-revoked", (0, 0)).is_err());
    discard(&current, "provider.discard", (1, 1)).unwrap();
    assert!(discard(&current, "provider.discard-again", (0, 0)).is_err());
    let c = f.store.connection().unwrap();
    let stored = installed::job(&c, &job.id).unwrap().unwrap();
    assert_eq!(stored.state, "cancelled");
    assert!(stored.external.is_none());
}
