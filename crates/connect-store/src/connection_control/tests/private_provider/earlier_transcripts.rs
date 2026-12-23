//! What a later private consultation may read of an earlier one: the
//! transcript, for exactly the same two people, while both may still read it.
use super::*;
use connect_protocol::membership::*;
use connect_protocol::ContextView;

const LINE: &str = "earlier private line";

struct Earlier {
    f: Fixture,
    /// The original three connections, then the consultant's private one.
    connections: Vec<Arc<NativeMediaOrigin>>,
    endpoint: String,
    message: String,
    /// The Session owner keeps the member directory of its last publication.
    directory: Option<crate::RuntimeSessionDirectory>,
}

/// One finished exchange between person 0 and the assistant, person 2.
fn earlier() -> Earlier {
    earlier_in(fixture())
}
fn earlier_in((f, sources, candidate, origin, _, endpoint): ProviderFixture) -> Earlier {
    let context = prepared(&f, &sources, &candidate, &origin, &endpoint);
    let receipt = delivered(&f, &context);
    let native = established(&f, &sources, &candidate, &origin);
    f.store.record_native_consultation_decoded(&native).unwrap();
    f.store
        .complete_native_consultation(&native)
        .unwrap()
        .unwrap();
    let before = hidden_from(&f);
    let message = f
        .store
        .record_private_provider_transcript(&context, &receipt, "line", "user", "final", LINE)
        .unwrap()
        .unwrap()
        .id;
    assert_eq!(hidden_from(&f), before);
    let mut connections = sources;
    connections.push(candidate);
    Earlier {
        f,
        connections,
        endpoint,
        message,
        directory: None,
    }
}

/// Every view that must never show, count or date a private transcript: the
/// caller on hold, the assistant's own memory, another member, public provider
/// memory for the same assistant, and a task.
fn hidden_from(f: &Fixture) -> Vec<ContextView> {
    let mut views: Vec<_> = (1..4)
        .map(|actor| view(f, &f.keys[actor], None, false))
        .collect();
    views.push(view(f, &f.keys[0], Some(&f.keys[2]), false));
    views.push(view(f, &f.keys[0], None, true));
    for view in &views {
        assert!(!has_line(view));
    }
    views
}
fn view(f: &Fixture, key: &str, assistant: Option<&str>, task: bool) -> ContextView {
    let actor = f.store.revalidate(key).unwrap();
    let assistant = assistant.map(|key| f.store.revalidate(key).unwrap());
    let c = f.store.connection().unwrap();
    if task {
        return crate::context::task_view(&f.store, &c, &actor, &f.cid, 1000).unwrap();
    }
    crate::context::view_for_scope(
        &f.store,
        &c,
        &actor,
        &f.cid,
        1000,
        assistant.as_ref().map(|a| a.identity_id.as_str()),
        assistant.as_ref(),
    )
    .unwrap()
}
fn has_line(view: &ContextView) -> bool {
    view.items.iter().any(|item| item.body.contains(LINE))
}

impl Earlier {
    /// `person` consults the assistant again on new connections, with `held`
    /// on hold. `current` are the older connections that still exist.
    fn again(
        &self,
        person: usize,
        held: usize,
        current: &[usize],
        context_key: &str,
    ) -> PrivateProviderContext {
        self.try_again(person, held, current, context_key).unwrap()
    }
    fn try_again(
        &self,
        person: usize,
        held: usize,
        current: &[usize],
        context_key: &str,
    ) -> crate::Result<PrivateProviderContext> {
        let f = &self.f;
        let primary = ready_named(f, person, "again-primary");
        let remote = ready_named(f, held, "again-remote");
        let command = connect_protocol::transitions::TransitionCommand {
            operation_id: "consult-again".into(),
            conversation_id: f.cid.clone(),
            session_id: "session".into(),
            connection_id: Some(primary.connection_id().into()),
            expected_revision: f.runtime_session().session.topology_revision,
            intent: connect_protocol::transitions::TransitionIntent::Consult {
                retained_connid: remote.connection_id().into(),
                private_participants: vec![f.pids[person].clone(), f.pids[2].clone()],
                hold_treatment: connect_protocol::transitions::HoldTreatment::Silence,
            },
            payload_extensions: Default::default(),
        };
        f.store
            .admit_transition_command(&f.keys[person], command.clone())
            .unwrap();
        let origin = f
            .store
            .native_consultation_origin(&f.keys[person], command)
            .unwrap();
        let private = consultation_audiences::candidate_named(f, &origin, "again-private");
        let outside: Vec<_> = current
            .iter()
            .map(|&i| self.connections[i].clone())
            .collect();
        let remote = crate::ConsultationMediaOrigin::Native(remote);
        let pair = [primary, private].map(crate::ConsultationMediaOrigin::Native);
        // A clock step or a late publication answers busy. Read again then.
        let until = std::time::Instant::now() + std::time::Duration::from_secs(2);
        loop {
            let prepared = f
                .store
                .try_native_consultation_scene_read(&origin, &remote, &pair, &outside, &[])
                .and_then(|read| {
                    f.store
                        .prepare_private_provider_context(read, context_key, &self.endpoint)
                });
            match prepared {
                Err(e) if e.code == "authority-busy" && std::time::Instant::now() < until => {
                    std::thread::sleep(std::time::Duration::from_millis(1));
                }
                answer => return answer,
            }
        }
    }
    /// What the provider of this consultation is given. Nothing left out of
    /// it is counted or dated.
    fn selected(&self, context: &PrivateProviderContext) -> ContextView {
        let _creation = created(&self.f, context, "again-private-call");
        let read = unbusy(|| self.f.store.try_private_provider_read(context));
        let view: ContextView = serde_json::from_str(&read.json().unwrap()).unwrap();
        assert_eq!(view.omitted, 0);
        assert_eq!(
            view.watermark,
            view.items.iter().map(|item| item.sequence).max().unwrap()
        );
        view
    }
    fn exported(&self, context: &PrivateProviderContext) -> PrivateProviderApplied {
        let proof = export_attempt(&self.f, context).delivered();
        self.f
            .store
            .record_private_provider_delivered(&proof)
            .unwrap();
        proof
    }
    fn share(&self, manager: &str, person: usize) -> String {
        self.share_as("share-the-line", manager, person)
    }
    fn share_as(&self, id: &str, manager: &str, person: usize) -> String {
        let MembershipOutcome::Sharing { sharing_id, .. } = self.membership(
            manager,
            id,
            MembershipAction::ShareHistory {
                resources: vec![ContentRef {
                    kind: ContentKind::Message,
                    id: self.message.clone(),
                }],
                participants: vec![self.f.pids[person].clone()],
                provenance: "explicit grant of one private transcript".into(),
            },
        ) else {
            panic!("shared transcript")
        };
        assert!(self.may_read(person));
        sharing_id
    }
    fn membership(&self, key: &str, id: &str, change: MembershipAction) -> MembershipOutcome {
        let store = &self.f.store;
        store
            .execute_membership(
                key,
                MembershipRequest {
                    operation_id: id.into(),
                    conversation_id: self.f.cid.clone(),
                    expected_revision: store
                        .membership_snapshot(key, &self.f.cid)
                        .unwrap()
                        .revision,
                    change,
                },
            )
            .unwrap()
    }
    /// Give this person a credential that may reach every other member.
    fn reaches_everyone(&mut self, person: usize) {
        let store = &self.f.store;
        let identity = store.revalidate(&self.f.keys[person]).unwrap().identity_id;
        let mut scope = Scope::collaboration(vec!["*".into()]);
        scope
            .operations
            .extend(["stream.subscribe".into(), "session.consult".into()]);
        let issued = store.issue(&identity, scope, crate::now() + 600).unwrap();
        self.f.keys[person] = issued.id;
    }
    fn may_read(&self, person: usize) -> bool {
        // A removed person's credential still names them.
        let who = self.f.store.revalidate(&self.f.keys[person]).unwrap();
        crate::audience::visible_to_identity(
            &self.f.store.connection().unwrap(),
            &who.identity_id,
            &self.f.cid,
            ContentKind::Message,
            &self.message,
        )
        .unwrap()
    }
    /// This person leaves the conversation and comes back at a later epoch.
    /// Their old devices are gone. The Session owner publishes the call again.
    fn rejoined(&mut self, person: usize, viewer: usize, devices: &[usize]) {
        let f = &self.f;
        let host = f._session_host.as_ref().unwrap();
        let mut roster = host.roster_before_removal(&f.keys[viewer], &f.cid, "session");
        readers::rejoin(f, person);
        for &device in devices {
            f.retire_offer(&self.connections[device]);
        }
        let room = f
            .store
            .membership_snapshot(&f.keys[viewer], &f.cid)
            .unwrap();
        let entry = roster
            .members
            .iter_mut()
            .find(|m| m.member.participant_id == f.pids[person])
            .unwrap();
        let identity = &entry.member.identity_id;
        entry.member = room
            .participants
            .iter()
            .find(|m| m.active && &m.identity_id == identity)
            .unwrap()
            .clone();
        roster.conversation_revision = room.revision;
        roster.session.revision += 1;
        roster.session.topology_revision += 1;
        f.store.publish_runtime_roster(roster).unwrap();
        let claim = crate::PeerOperationClaim {
            action: connect_protocol::transitions::OperationAction::Get {
                operation_id: "after-the-change".into(),
            },
            conversation_id: Some(f.cid.clone()),
            session_id: Some("session".into()),
            connection_id: None,
        };
        let proof = f
            .store
            .runtime_session_get_member(&f.keys[viewer], &claim, &f.cid, "session", None)
            .unwrap();
        self.directory = Some(proof.directory());
    }
}

#[test]
fn a_later_consultation_of_the_same_two_people_reads_their_earlier_transcript() {
    let e = earlier();
    let f = &e.f;
    let context = e.again(0, 3, &[0, 1, 2, 3], &f.keys[0]);
    assert!(has_line(&e.selected(&context)));
    // Selecting it told nobody else.
    hidden_from(f);
    let receipt = e.exported(&context);
    assert!(f
        .store
        .try_private_provider_media_read(&context, &receipt)
        .is_ok());
    hidden_from(f);
}

/// Both credentials must reach both speakers. One that cannot is refused
/// before anything is selected.
#[test]
fn a_context_credential_that_may_not_reach_both_people_selects_nothing() {
    let e = earlier();
    let f = &e.f;
    let remote = f.store.revalidate(&f.keys[1]).unwrap().identity_id;
    let narrow = readers::narrowed(f, 2, vec![remote]);
    assert!(e.may_read(0) && e.may_read(2));
    let refused = e.try_again(0, 3, &[0, 1, 2, 3], &narrow);
    assert_eq!(refused.unwrap_err().code, "forbidden");
}

#[test]
fn a_person_who_rejoined_loses_the_earlier_transcript_until_it_is_shared_with_them() {
    for shared in [false, true] {
        let mut e = earlier();
        e.rejoined(2, 0, &[2, 3]);
        let f = &e.f;
        assert!(e.may_read(0) && !e.may_read(2));
        let share = shared.then(|| e.share(&f.keys[0], 2));
        let context = e.again(0, 3, &[0, 1], &f.keys[0]);
        assert_eq!(has_line(&e.selected(&context)), shared);
        let receipt = e.exported(&context);
        let reuse = || f.store.try_private_provider_media_read(&context, &receipt);
        assert!(reuse().is_ok());
        let Some(sharing_id) = share else {
            continue;
        };
        // Access lost after selection stops the memory that already holds it.
        e.membership(
            &f.keys[0],
            "withdraw-the-line",
            MembershipAction::RevokeHistoryShare { sharing_id },
        );
        assert!(e.may_read(0) && !e.may_read(2));
        assert!(reuse().is_err());
        assert!(f
            .store
            .record_private_provider_transcript(
                &context,
                &receipt,
                "after-loss",
                "assistant",
                "final",
                "derived from the withdrawn line",
            )
            .is_err());
    }
}

#[test]
fn another_person_consulting_the_same_assistant_never_reads_the_earlier_transcript() {
    // Person 3 may read the line through an explicit share, and so may the
    // assistant. Person 0, whose consultation it was, is not in the new one,
    // whether or not they may still read it themselves.
    for original_lost_it in [false, true] {
        let mut e = earlier();
        e.reaches_everyone(3);
        e.share(&e.f.keys[0], 3);
        if original_lost_it {
            e.rejoined(0, 1, &[0, 3]);
        }
        let f = &e.f;
        assert_eq!(e.may_read(0), !original_lost_it);
        assert!(e.may_read(2) && e.may_read(3));
        let current: &[usize] = if original_lost_it {
            &[1, 2]
        } else {
            &[0, 1, 2, 3]
        };
        // The assistant owns this context, so only the person differs.
        let context = e.again(3, 1, current, &f.keys[2]);
        assert!(!has_line(&e.selected(&context)));
    }
}

/// The consultation that would read a private line must be of exactly its own
/// people. A share, or a third person beside them, never changes that.
#[test]
fn a_private_line_is_exported_only_for_its_own_two_people() {
    let e = earlier();
    e.share(&e.f.keys[0], 3);
    let names = [0, 1, 2, 3].map(|i| {
        let store = &e.f.store;
        store.revalidate(&e.f.keys[i]).unwrap().identity_id
    });
    let c = e.f.store.connection().unwrap();
    let people = |who: &[usize]| -> Vec<_> {
        who.iter()
            .map(|&i| crate::audience::member(&c, &names[i], &e.f.cid, true).unwrap())
            .collect()
    };
    let exports = |who: Option<&[usize]>| {
        let who = who.map(people);
        crate::messages::journal::exportable(&c, &e.f.cid, &e.message, who.as_deref()).unwrap()
    };
    assert!(exports(Some(&[0, 2])) && exports(Some(&[2, 0])));
    assert!(!exports(None));
    for others in [&[0, 3][..], &[2, 3], &[0], &[0, 0], &[0, 2, 3]] {
        assert!(!exports(Some(others)), "{others:?}");
    }
}

/// A share is for a person to read. Tasks, public provider memory and the own
/// view of an assistant or a system stay exactly as they were before it.
#[test]
fn a_shared_private_line_reaches_only_the_persons_own_view() {
    // Person 1 was on hold, person 2 is the assistant and person 3 a system.
    let mut e = earlier_in(readers::person_on_hold());
    // Only someone the line was not recorded for needs a share.
    e.rejoined(2, 0, &[2, 3]);
    for reader in 1..4 {
        e.reaches_everyone(reader);
    }
    let never = |f: &Fixture| -> Vec<ContextView> {
        let [_, person, assistant, system, ..] = &f.keys[..] else {
            unreachable!()
        };
        let tasks = [person, assistant, system].map(|key| view(f, key, None, true));
        let own = [assistant, system].map(|key| view(f, key, None, false));
        let provider = view(f, person, Some(assistant), false);
        tasks.into_iter().chain(own).chain([provider]).collect()
    };
    let own = |f: &Fixture| view(f, &f.keys[1], None, false);
    let before = never(&e.f);
    assert!(!has_line(&own(&e.f)));
    for reader in 1..4 {
        e.share_as(&format!("share-with-{reader}"), &e.f.keys[0], reader);
    }
    assert!(has_line(&own(&e.f)));
    let after = never(&e.f);
    assert!(!after.iter().any(has_line));
    assert_eq!(after, before);
}
