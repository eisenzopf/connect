//! The lookup is made while the foreground writer is occupied and the SQL
//! authorizer is disabled nowhere. Only changes made under real custody count.
use super::*;
use crate::runtime_membership::Generation;

pub(super) fn change(
    f: &Fixture,
    original: &RuntimeReplacement,
    action: impl FnOnce(&Arc<crate::AuthorityGuardSet>),
) {
    // Rejoining members are absent from the active room roster.
    change_with(f, original, &original.owner, action);
}

pub(super) fn change_with(
    f: &Fixture,
    original: &RuntimeReplacement,
    absent: &str,
    action: impl FnOnce(&Arc<crate::AuthorityGuardSet>),
) {
    let scopes = f
        .store
        .stable_authority(&wait(), || {
            let c = f.store.connection()?;
            let mut scopes = crate::authority_admission::conversation_scopes(
                &c,
                &original.conversation,
                AuthorityMode::Write,
            )?;
            scopes.push(crate::AuthorityScope::identity(
                absent,
                AuthorityMode::Write,
            )?);
            crate::AuthorityScope::merged(&scopes)
        })
        .unwrap();
    action(&scopes);
}

fn generation(f: &Fixture, original: &RuntimeReplacement) -> Generation {
    let owner = f.store.require_runtime_owner().unwrap();
    let actor = f.store.revalidate(&f.user).unwrap();
    let _held = f.store.connection().unwrap();
    owner
        .memberships
        .permit(&actor, original)
        .unwrap()
        .expect("active, loaded original")
}

fn allowed(f: &Fixture, original: &RuntimeReplacement) -> bool {
    let claim = claim(original, false);
    let mut req = f.request.clone();
    req.command = PeerCommand::Operation(claim.clone());
    let signed = f
        .store
        .admit_runtime_peer(&req, &wait(), original)
        .is_ok_and(|g| g.current());
    let bearer = f
        .store
        .admit_runtime_operation(&f.user, crate::now() + 60, &claim, original, &wait())
        .is_ok_and(|g| g.current());
    assert_eq!(signed, bearer, "the two transports must agree");
    signed
}

// The installed membership writer fences dependent Sessions in its
// precommit step. Keep the actual guard until the test observes the fence.
fn mutate(
    store: &Store,
    held: &Arc<crate::AuthorityGuardSet>,
    admin: &str,
    original: &RuntimeReplacement,
    join: bool,
) -> connect_protocol::Result<connect_protocol::membership::MembershipOutcome> {
    let expected_revision =
        crate::membership::provisioned_revision(&*store.connection()?, &original.conversation)?;
    let change = if join {
        MembershipAction::Add {
            identity_id: original.owner.clone(),
            kind: IdentityKind::Human,
            role: "participant".into(),
        }
    } else {
        MembershipAction::Remove {
            participant_id: original.participant.clone(),
            reason: None,
        }
    };
    store.execute_membership_with_authority(
        admin,
        MembershipRequest {
            operation_id: if join {
                "rejoin".into()
            } else {
                "withdraw".into()
            },
            conversation_id: original.conversation.clone(),
            expected_revision,
            change,
        },
        held,
    )
}

pub(super) fn revoke(
    f: &Fixture,
    held: &Arc<crate::AuthorityGuardSet>,
    original: &RuntimeReplacement,
) {
    let connect_protocol::membership::MembershipOutcome::Participant { participant, .. } =
        mutate(&f.store, held, &f.admin, original, false).unwrap()
    else {
        panic!("expected a withdrawal")
    };
    assert!(!participant.active);
    assert_eq!(participant.participant_id, original.participant);
    assert_eq!(participant.membership_epoch, original.epoch);
}

pub(super) fn rejoin(f: &Fixture, original: &RuntimeReplacement) {
    change(f, original, |held| {
        let connect_protocol::membership::MembershipOutcome::Participant { participant, .. } =
            mutate(&f.store, held, &f.admin, original, true).unwrap()
        else {
            panic!("expected a readmission")
        };
        assert!(participant.active);
        assert_eq!(participant.participant_id, original.participant);
        assert_eq!(participant.membership_epoch, original.epoch + 1);
    });
    let mut next = roster(f, original, 2);
    assert_eq!(
        actor_member(&mut next, original).member.membership_epoch,
        original.epoch + 1
    );
    f.store.publish_runtime_roster(next).unwrap();
}

fn ended_roster(f: &Fixture, original: &RuntimeReplacement) -> crate::RuntimeRoster {
    let mut ended = roster(f, original, 2);
    ended.session.state = "ended".into();
    ended.session.ended_reason = Some("completed".into());
    for entry in &mut ended.members {
        entry.state = "left".into();
    }
    ended
}

fn terminal(f: &Fixture, original: &RuntimeReplacement) {
    f.store
        .publish_runtime_roster(ended_roster(f, original))
        .unwrap();
}

#[test]
fn rollback_preserves_but_commit_fences_before_the_writer_returns() {
    let (f, mut original) = setup();
    let prior = generation(&f, &original);
    let owner = f.store.require_runtime_owner().unwrap();
    let actor = f.store.revalidate(&f.user).unwrap();
    change(&f, &original, |held| {
        // Inject the failure after the withdrawal fact, on the addressed
        // insert. A rollback must preserve the exact live generation.
        f.store
            .connection_with_authority(held)
            .unwrap()
            .execute_batch(&format!(
                "CREATE TRIGGER fail_withdrawal BEFORE INSERT ON durable_journal_deliveries
             WHEN EXISTS(SELECT 1 FROM durable_journal_facts WHERE seq=NEW.seq
                AND subject_kind={} AND mutation_id='withdraw')
             BEGIN SELECT RAISE(ABORT,'refuse withdrawal delivery'); END;",
                connect_durable::session_journal::SUBJECT_MEMBERSHIP
            ))
            .unwrap();
        let failure = mutate(&f.store, held, &f.admin, &original, false)
            .err()
            .unwrap();
        assert_eq!(failure.code, "storage-unavailable");
        let c = f.store.connection_with_authority(held).unwrap();
        c.execute_batch("DROP TRIGGER fail_withdrawal").unwrap();
        assert_eq!(
            c.query_row(
                "SELECT count(*) FROM durable_journal_facts WHERE mutation_id='withdraw'",
                [],
                |r| r.get::<_, i64>(0)
            )
            .unwrap(),
            0
        );
        assert!(prior.current());
    });
    assert!(prior.current() && allowed(&f, &original));
    assert!(generation(&f, &original).same(&prior));
    change(&f, &original, |c| {
        revoke(&f, c, &original);
        assert!(
            !prior.current(),
            "old grant still usable under committed writer"
        );
        let denied = owner.memberships.permit(&actor, &original).err().unwrap();
        assert_eq!(
            denied.code, "forbidden",
            "committed withdrawal invalidates the resident generation before the writer returns"
        );
    });
    assert!(!allowed(&f, &original));
    rejoin(&f, &original);
    assert!(!allowed(&f, &original));
    original.epoch += 1;
    assert!(allowed(&f, &original));
    let after = generation(&f, &original);
    assert!(after.current() && !after.same(&prior));
    assert!(
        !prior.current(),
        "revocation and regrant never revive held credentials"
    );
}

#[tokio::test]
async fn assistant_read_waits_for_its_session_ticket_then_for_presence_publication() {
    use crate::media_authorization::established::Key;
    use crate::runtime_membership::Suspended;

    let (f, original) = setup();
    let owner = f.store.require_runtime_owner().unwrap();
    let actor = f.store.revalidate(&f.user).unwrap();
    let presence = owner
        .memberships
        .presence_for_test(&original.session, &original.participant);
    let mut next = roster(&f, &original, 2);
    next.members
        .retain(|m| m.member.participant_id != original.participant);
    let suspend = |kind| {
        let mut pending = Suspended::new();
        let key = Key::new(kind, &original.session, None);
        owner
            .memberships
            .suspend(&[key].into(), &mut pending)
            .unwrap();
        pending
    };
    let read = || Store::assistant_attempt(|| owner.memberships.permit(&actor, &original));
    let observation = suspend("session-observation");
    let (refusal, mut first) = read();
    assert_eq!(refusal.err().unwrap().code, "authority-busy");
    assert!(first.blocked());
    let removal = suspend("session-participant");
    // A newer ticket overtook this attempt before its first poll.
    tokio::time::timeout(Duration::from_secs(1), first.released())
        .await
        .unwrap();
    let (refusal, mut second) = read();
    assert_eq!(refusal.err().unwrap().code, "authority-busy");
    assert!(second.blocked());
    let (refusal, mut media) = Store::assistant_attempt(|| presence.require_active());
    assert_eq!(refusal.unwrap_err().code, "authority-busy");
    assert!(media.blocked());
    owner
        .memberships
        .settle(&f.store.connection().unwrap(), observation, true);
    tokio::select! { biased;
        _ = second.released() => panic!("stale ticket woke the new owner"),
        _ = std::future::ready(()) => {}
    }
    owner
        .memberships
        .settle(&f.store.connection().unwrap(), removal, true);
    tokio::time::timeout(Duration::from_secs(1), second.released())
        .await
        .unwrap();
    tokio::select! { biased;
        _ = media.released() => panic!("SQL release preceded roster publication"),
        _ = std::future::ready(()) => {}
    }
    f.store.publish_runtime_roster(next).unwrap();
    tokio::time::timeout(Duration::from_secs(1), media.released())
        .await
        .unwrap();
    let (loss, wake) = Store::assistant_attempt(|| presence.require_active());
    assert_eq!(loss.unwrap_err().code, "forbidden");
    assert!(!wake.blocked(), "loss of membership cannot be retried");
}

/// The commit that suspended a presence has already released SQL. Only the
/// later publication makes it readable again, so that must wake the wait.
#[test]
fn installing_a_changed_roster_wakes_a_read_refused_for_the_suspended_presence() {
    for publish in [true, false] {
        let (f, original) = setup();
        let owner = f.store.require_runtime_owner().unwrap();
        let presence = owner
            .memberships
            .presence_for_test(&original.session, &original.participant);
        assert!(presence.active());
        // Read before the revocation, which also ends this reader's access.
        let mut next = roster(&f, &original, 2);
        next.members
            .retain(|entry| entry.member.participant_id != original.participant);
        change(&f, &original, |c| revoke(&f, c, &original));
        assert!(!presence.active(), "committed change did not suspend");
        // As a reader whose attempt starts now, after the commit's release.
        let scope = f.store.release_scope();
        scope.enter(|| assert!(!presence.active()));
        let mut wait = scope.busy();
        assert!(!wait.already_released());
        let waker = std::task::Waker::noop();
        let mut poll = || {
            std::pin::Pin::new(&mut wait)
                .poll(&mut std::task::Context::from_waker(waker))
                .is_ready()
        };
        use std::future::Future;
        assert!(!poll(), "nothing was installed");
        if publish {
            f.store.publish_runtime_roster(next).unwrap();
        } else {
            f.store.withdraw_runtime_roster(&original.session).unwrap();
        }
        assert!(
            !presence.active() && poll(),
            "publish {publish}: the settled presence woke nobody"
        );
    }
}

#[test]
fn first_session_after_startup_is_indexed_and_does_not_evict_an_unrelated_grant() {
    let (f, first) = setup();
    let before = generation(&f, &first);
    let next = original_for(&f, "another");
    f.store
        .publish_runtime_roster(roster(&f, &next, 1))
        .unwrap();
    assert!(before.current());
    let issued = generation(&f, &next);
    assert!(issued.current());
    assert!(allowed(&f, &next));
    let mut changed = roster(&f, &next, 2);
    actor_member(&mut changed, &next).role = "observer".into();
    f.store.publish_runtime_roster(changed).unwrap();
    assert!(before.current(), "only changed graph reloaded");
    assert!(generation(&f, &first).same(&before));
    assert!(!issued.current());
    assert!(generation(&f, &next).current() && allowed(&f, &next));
    assert_no_legacy(&f);
}

#[test]
fn actor_revocation_and_rejoin_cannot_reuse_the_original_epoch() {
    let (f, mut original) = setup();
    let prior = generation(&f, &original);
    change(&f, &original, |c| revoke(&f, c, &original));
    assert!(!prior.current() && !allowed(&f, &original));
    rejoin(&f, &original);
    assert!(
        !allowed(&f, &original),
        "same identity but different membership epoch"
    );
    original.epoch += 1;
    assert!(allowed(&f, &original) && !prior.current());
}

#[test]
fn terminal_history_is_authorized_independently_of_current_devices() {
    let (f, original) = setup();
    let prior = generation(&f, &original);
    terminal(&f, &original);
    assert!(!prior.current());
    assert!(allowed(&f, &original));
    let ended = generation(&f, &original);
    change(&f, &original, |c| revoke(&f, c, &original));
    assert!(!ended.current() && !allowed(&f, &original));
}

#[test]
fn closed_replacement_history_requires_the_current_original_and_distinct_legs() {
    let (f, mut original) = setup();
    let before = generation(&f, &original);
    let mut ended = ended_roster(&f, &original);
    ended.closed = true;
    f.store.publish_runtime_roster(ended).unwrap();
    assert!(!before.current() && allowed(&f, &original));
    let current = generation(&f, &original);
    let other = original.retained_owner.clone();
    original.retained_owner = original.owner.clone();
    assert!(!allowed(&f, &original));
    original.retained_owner = other;
    original.initiator = original.retained_owner.clone();
    assert!(!allowed(&f, &original));
    original.initiator = original.owner.clone();
    original.durable_keys.1 += 1;
    assert!(!allowed(&f, &original));
    original.durable_keys.1 -= 1;
    original.epoch += 1;
    assert!(!allowed(&f, &original));
    original.epoch -= 1;
    original.candidate = Some(original.source.clone());
    assert!(!allowed(&f, &original));
    original.candidate = None;
    let retained = std::mem::replace(&mut original.retained, original.source.clone());
    assert!(!allowed(&f, &original));
    original.retained = retained;
    assert!(allowed(&f, &original));
    change(&f, &original, |c| revoke(&f, c, &original));
    assert!(!current.current() && !allowed(&f, &original));
    assert_no_legacy(&f);
}

#[test]
fn closing_after_owner_withdrawal_cannot_revive_replacement_access() {
    let (f, original) = setup();
    let prior = generation(&f, &original);
    let mut ended = ended_roster(&f, &original);
    change(&f, &original, |c| revoke(&f, c, &original));
    assert!(!prior.current() && !allowed(&f, &original));
    ended.closed = true;
    actor_member(&mut ended, &original).member.active = false;
    f.store.publish_runtime_roster(ended).unwrap();
    assert!(!prior.current() && !allowed(&f, &original));
}

#[test]
fn a_receipt_does_not_grant_target_membership_even_with_a_stale_present_role() {
    let (f, mut original) = setup();
    let owner = f.store.require_runtime_owner().unwrap();
    let actor = f.store.revalidate(&f.user).unwrap();
    // Isolate the membership gate. Endpoint verification is a separate
    // requirement for a signed offer and cannot give a missing role back.
    let permitted = |scope: &RuntimeReplacement| {
        let _held = f.store.connection().unwrap();
        owner
            .memberships
            .permit(&actor, scope)
            .is_ok_and(|v| v.is_some())
    };
    original.target = Some(RuntimeTarget {
        source_phone: None,
        runtime_connection_id: "target".into(),
        endpoint: "endpoint".into(),
        endpoint_revision: 1,
        device: "device".into(),
        route_owner: f.identity.clone(),
        generation: None,
        transport: EndpointTransport::Quic,
        controller: f.user.clone(),
        controller_witness: None,
        expires_at: crate::now() + 60,
    });
    assert!(permitted(&original));
    let mut ended = ended_roster(&f, &original);
    ended.closed = true;
    actor_member(&mut ended, &original).state = "present".into();
    f.store.publish_runtime_roster(ended).unwrap();
    assert!(!permitted(&original));
    original.target = None;
    assert!(allowed(&f, &original));
}

#[test]
fn replacement_history_during_close_requires_the_exact_join_and_a_live_owner() {
    use crate::RuntimeConversationClose::{Closed, Closing};
    for (pending, crossed) in [(true, false), (false, true), (false, false)] {
        let (f, original) = setup();
        let ended = ended_roster(&f, &original);
        let publication = if pending {
            Closing
        } else {
            Closed {
                sequence: 3,
                revision: 1,
                event: connect_protocol::events::ConversationClosed {
                    conversation_id: if crossed {
                        f.cid.clone()
                    } else {
                        original.conversation.clone()
                    },
                    reason_code: 200,
                    reason: "released".into(),
                    closed_at: 1,
                },
            }
        };
        let media: Arc<dyn crate::RuntimeSessionMedia> =
            Arc::new(Observed(ended.session.clone(), Some(publication)));
        f.store
            .install_runtime_media(Arc::downgrade(&media))
            .unwrap();
        f.store.publish_runtime_roster(ended).unwrap();
        assert_eq!(allowed(&f, &original), !pending && !crossed);
        let c = f.store.connection().unwrap();
        assert!(crate::runtime_membership::adapters::movement(
            &c,
            &original.conversation,
            &original.session
        )
        .is_err());
        drop(c);
        drop(media);
        assert!(!allowed(&f, &original));
    }
}

/// The Session limit is on rosters that have not ended. An ended roster
/// stays in the list and holds no place, also after the list is loaded again.
#[test]
fn an_ended_roster_holds_no_place_under_the_session_limit() {
    let (mut f, original) = unloaded();
    let other = original_for(&f, "other");
    let third = original_for(&f, "third");
    let limits = f.store.limits().clone();
    let path = f.store.path().to_owned();
    drop(f.store);
    let mut limited = Store::open(&path, limits).unwrap();
    limited.limits.sessions = 1;
    f.store = Arc::new(limited.owned_for_test().unwrap());
    f.store.load_runtime_memberships().unwrap();
    let full = |f: &Fixture, call: &RuntimeReplacement| {
        f.store
            .publish_runtime_roster(roster(f, call, 1))
            .map_err(|e| e.code)
    };
    full(&f, &other).unwrap();
    assert_eq!(full(&f, &original).unwrap_err(), "capacity-exceeded");
    let mut ended = roster(&f, &other, 2);
    ended.session.state = "ended".into();
    ended.session.ended_reason = Some("finished".into());
    ended.terminal_reason_code = Some(200);
    for member in &mut ended.members {
        member.state = "left".into();
        member.accepted = None;
    }
    f.store.publish_runtime_roster(ended.clone()).unwrap();
    // The ended roster is still listed, and its place is free.
    full(&f, &original).unwrap();
    assert!(allowed(&f, &original));
    // Publishing the same end again gives no second place back.
    f.store.publish_runtime_roster(ended).unwrap();
    assert_eq!(full(&f, &third).unwrap_err(), "capacity-exceeded");
    f.store.load_runtime_memberships().unwrap();
    assert_eq!(full(&f, &third).unwrap_err(), "capacity-exceeded");
}

#[test]
fn roster_capacity_refusal_preserves_siblings_and_a_later_valid_load_recovers() {
    let (mut f, original) = unloaded();
    let other = original_for(&f, "other");
    assert!(
        !allowed(&f, &original),
        "unloaded graph must not consult cold history"
    );
    let limits = f.store.limits().clone();
    let path = f.store.path().to_owned();
    // Installation copies the limits when the journal writer binds.
    // Mutating a Store facade later cannot resize a live directory.
    drop(f.store);
    let mut limited = Store::open(&path, limits.clone()).unwrap();
    limited.limits.sessions = 1;
    f.store = Arc::new(limited.owned_for_test().unwrap());
    f.store.load_runtime_memberships().unwrap();
    f.store
        .publish_runtime_roster(roster(&f, &other, 1))
        .unwrap();
    let sibling = generation(&f, &other);
    assert_eq!(
        f.store
            .publish_runtime_roster(roster(&f, &original, 1))
            .unwrap_err()
            .code,
        "capacity-exceeded"
    );
    assert!(!allowed(&f, &original), "no partially published Session");
    assert!(sibling.current() && allowed(&f, &other));
    drop(f.store);
    let mut limited = Store::open(&path, limits.clone()).unwrap();
    limited.limits.participants = 1;
    f.store = Arc::new(limited.owned_for_test().unwrap());
    f.store.load_runtime_memberships().unwrap();
    assert_eq!(
        f.store
            .publish_runtime_roster(roster(&f, &original, 1))
            .unwrap_err()
            .code,
        "capacity-exceeded"
    );
    assert!(!allowed(&f, &original), "no partial audience");
    drop(f.store);
    f.store = Arc::new(Store::open_owned_for_test(&path, limits).unwrap());
    f.store.load_runtime_memberships().unwrap();
    assert!(!allowed(&f, &original), "activation alone grants no rights");
    f.store
        .publish_runtime_roster(roster(&f, &original, 1))
        .unwrap();
    f.store
        .publish_runtime_roster(roster(&f, &other, 1))
        .unwrap();
    let first = generation(&f, &original);
    f.store.load_runtime_memberships().unwrap();
    assert!(
        first.current() && allowed(&f, &original) && allowed(&f, &other),
        "idempotent activation"
    );
}

#[test]
fn joined_handle_updates_are_seen_by_the_runtime_without_a_second_installation() {
    let (f, original) = setup();
    let owner = f.store.require_runtime_owner().unwrap();
    let joined =
        Store::open_with_ownership(f.store.path(), f.store.limits().clone(), &owner).unwrap();
    let current = generation(&f, &original);
    let writer = joined
        .stable_authority(&wait(), || {
            let c = joined.connection()?;
            crate::authority_admission::conversation_scopes(
                &c,
                &original.conversation,
                AuthorityMode::Write,
            )
        })
        .unwrap();
    mutate(&joined, &writer, &f.admin, &original, false).unwrap();
    assert!(!current.current());
    drop(writer);
    assert!(!allowed(&f, &original));
}

// Preserve the owner's positive terminal observation after the indexed
// Session is withdrawn. Absence alone is never an end-of-Session signal.
struct Observed(
    connect_protocol::session_control::SessionView,
    Option<crate::RuntimeConversationClose>,
);

impl crate::RuntimeSessionMedia for Observed {
    fn conversation_close(
        &self,
        _: &str,
    ) -> connect_protocol::Result<Option<crate::RuntimeConversationClose>> {
        Ok(self.1.clone())
    }
    fn status(&self, sid: &str) -> Option<crate::RuntimeSessionStatus> {
        (self.0.id == sid).then(|| crate::RuntimeSessionStatus {
            conversation: self.0.conversation_id.clone(),
            connected: false,
            terminal: self.0.state == "ended",
            deadline: None,
        })
    }
    fn subjects(&self, after: &str, limit: usize) -> Vec<String> {
        (limit > 0 && self.0.id.as_str() > after)
            .then(|| self.0.id.clone())
            .into_iter()
            .collect()
    }
    fn wake(&self, _: &str) {
        panic!("missing or terminal Sessions cannot schedule reconnect");
    }
    fn connected(&self, _: &str, _: crate::RuntimeTelephoneFlow) -> connect_protocol::Result<()> {
        Err(connect_protocol::Error::forbidden())
    }
    fn retired(&self, _: &str, _: &str, _: u64) {
        panic!("unexpected physical retirement");
    }
    fn joined(&self, _: &str, _: &str, _: u64) -> bool {
        false
    }
    fn snapshot_ready(&self, _: &str) -> bool {
        false
    }
    fn journal(
        &self,
        _: i64,
        _: i64,
        _: &[u8],
        _: &crate::Actor,
        _: &str,
        _: u64,
    ) -> connect_protocol::Result<
        Option<(
            String,
            connect_protocol::events::JournalData,
            Option<String>,
        )>,
    > {
        Err(connect_protocol::Error::forbidden())
    }
    fn event(
        &self,
        _: &str,
        _: &str,
    ) -> Option<(
        connect_protocol::events::JournalData,
        Vec<connect_protocol::membership::MemberView>,
    )> {
        None
    }
}

#[test]
fn overflow_suppresses_active_duplicates_and_requires_a_positive_terminal_observation() {
    let (f, original) = setup();
    let candidates = || {
        let _held = f.store.connection().unwrap();
        let mut ids = vec!["missing".to_owned(), original.session.clone()];
        f.store.retain_unindexed_sessions(&mut ids).unwrap();
        ids
    };
    assert_eq!(candidates(), ["missing"]);
    terminal(&f, &original);
    assert_eq!(
        candidates(),
        ["missing"],
        "a resident terminal generation still has an owner"
    );
    let projected = f
        .store
        .require_runtime_owner()
        .unwrap()
        .memberships
        .projected(&original.conversation, &original.session)
        .unwrap();
    let media: Arc<dyn crate::RuntimeSessionMedia> = Arc::new(Observed(projected.session, None));
    f.store
        .install_runtime_media(Arc::downgrade(&media))
        .unwrap();
    f.store.withdraw_runtime_roster(&original.session).unwrap();
    assert_eq!(candidates(), ["missing", &original.session]);
    assert_eq!(
        f.store.reconnect_observation("missing").unwrap(),
        (crate::Reconnect::Idle, None)
    );
    assert_eq!(
        f.store.reconnect_observation(&original.session).unwrap(),
        (
            crate::Reconnect::Ended {
                conversation: original.conversation.clone()
            },
            Some(original.conversation)
        )
    );
}

fn present(
    f: &Fixture,
    original: &RuntimeReplacement,
    who: &str,
) -> crate::runtime_membership::RoleGrant {
    f.store
        .require_runtime_owner()
        .unwrap()
        .memberships
        .presence_for_test(&original.session, who)
        .grant_for_test()
}

fn other(f: &Fixture, original: &RuntimeReplacement) -> String {
    f.store
        .membership_snapshot(&f.user, &original.conversation)
        .unwrap()
        .participants
        .into_iter()
        .find(|m| m.participant_id != original.participant)
        .unwrap()
        .participant_id
}

fn absent(f: &Fixture, original: &RuntimeReplacement, who: &str) -> bool {
    !f.store
        .require_runtime_owner()
        .unwrap()
        .memberships
        .present_for_test(&original.session, who)
}

/// The change is saved, but its roster never arrives. The old one stays and
/// still names the old role, so what it allowed has to end by itself.
#[test]
fn a_lost_roster_ends_only_what_it_would_have_narrowed() {
    let (f, original) = setup();
    let other = other(&f, &original);
    let gone = present(&f, &original, &original.participant);
    let stays = present(&f, &original, &other);
    let demoted = || {
        let mut next = roster(&f, &original, 2);
        actor_member(&mut next, &original).role = "observer".into();
        next
    };
    f.store.lose_next_runtime_roster_for_test();
    assert!(f.store.publish_runtime_roster(demoted()).is_err());
    assert!(gone.current(), "the old roster is still in place");

    let lose = |next| {
        f.store
            .lose_runtime_roster(&original.session, next, true)
            .unwrap()
    };
    lose(Some(demoted()));
    assert!(!gone.current() && gone.terminal());
    assert!(absent(&f, &original, &original.participant));
    assert!(stays.current(), "nobody else loses audio");

    // A second change, lost as well, computed from a projection that already
    // holds the first. Neither loss forgets the other.
    let mut second = roster(&f, &original, 3);
    actor_member(&mut second, &original).role = "observer".into();
    second
        .members
        .iter_mut()
        .find(|m| m.member.participant_id == other)
        .unwrap()
        .state = "left".into();
    lose(Some(second));
    assert!(!gone.current() && !stays.current());
    assert!(absent(&f, &original, &original.participant) && absent(&f, &original, &other));

    // The change was saved, so the next roster is true. It gives a new
    // appearance with the new role and never the old one back.
    let mut next = demoted();
    next.session.revision = 4;
    next.session.topology_revision = 4;
    f.store.publish_runtime_roster(next).unwrap();
    assert!(!gone.current() && !stays.current());
    assert!(present(&f, &original, &original.participant).current());
    assert!(present(&f, &original, &other).current());
}

/// Somebody is removed during a call, added again, invited and accepts. Each
/// of these rosters ends only what it withdrew: the person who stayed keeps
/// one and the same appearance throughout. The old appearance of the person
/// who comes back stays ended, and nothing of it is carried into the new one.
#[test]
fn a_readmission_ends_only_the_old_appearance_of_the_person_who_comes_back() {
    let (f, original) = setup();
    let other = other(&f, &original);
    let stays = present(&f, &original, &original.participant);
    let before = present(&f, &original, &other);
    let publish = |revision, change: &dyn Fn(&mut crate::RuntimeRosterMember)| {
        let mut next = roster(&f, &original, revision);
        let member = next
            .members
            .iter_mut()
            .find(|m| m.member.participant_id == other);
        change(member.unwrap());
        f.store.publish_runtime_roster(next).unwrap();
    };
    let kept = || {
        let now = present(&f, &original, &original.participant);
        stays.current() && now.current() && now.same(&stays)
    };

    publish(2, &|member| {
        member.state = "removed".into();
        member.member.active = false;
    });
    assert!(kept(), "a removal ends only the removed person");
    assert!(!before.current() && before.terminal());
    assert!(absent(&f, &original, &other));

    // The same participant at the next membership epoch, not yet answering.
    publish(3, &|member| {
        member.state = "invited".into();
        member.member.membership_epoch += 1;
        member.accepted = None;
    });
    assert!(kept(), "an invitation withdraws nothing from the others");
    assert!(!before.current() && absent(&f, &original, &other));

    publish(4, &|member| member.member.membership_epoch += 1);
    assert!(kept(), "an acceptance withdraws nothing from the others");
    let again = present(&f, &original, &other);
    assert!(again.current() && !again.same(&before));
    assert!(!before.current() && before.terminal());
}

/// The same participant comes straight back under a new membership, and no
/// roster in between ever showed the removal. The new membership still is a
/// different appearance: the old one ends, and only that one.
#[test]
fn a_new_membership_without_a_removal_in_between_ends_the_old_appearance() {
    for state in ["present", "invited"] {
        let (f, original) = setup();
        let other = other(&f, &original);
        let stays = present(&f, &original, &original.participant);
        let before = present(&f, &original, &other);
        let mut next = roster(&f, &original, 2);
        let member = next
            .members
            .iter_mut()
            .find(|m| m.member.participant_id == other)
            .unwrap();
        member.member.membership_epoch += 1;
        member.state = state.into();
        f.store.publish_runtime_roster(next).unwrap();

        assert!(!before.current() && before.terminal(), "{state}");
        let kept = present(&f, &original, &original.participant);
        assert!(stays.current() && kept.same(&stays), "{state}");
        if state == "present" {
            let again = present(&f, &original, &other);
            assert!(again.current() && !again.same(&before));
        } else {
            assert!(absent(&f, &original, &other));
        }
    }
}

/// A handoff for the whole Conversation can leave the role in the Session as
/// it was. Whoever loses only the Conversation role loses all the same.
#[test]
fn a_lost_change_of_only_the_conversation_role_ends_that_persons_grants() {
    for projected in [true, false] {
        let (f, original) = setup();
        let other = other(&f, &original);
        let gone = present(&f, &original, &original.participant);
        let stays = present(&f, &original, &other);
        let mut next = roster(&f, &original, 2);
        let member = actor_member(&mut next, &original);
        assert_ne!(member.member.role, "observer");
        member.member.role = "observer".into();
        f.store
            .lose_runtime_roster(&original.session, Some(next), projected)
            .unwrap();
        assert!(!gone.current() && gone.terminal());
        assert!(absent(&f, &original, &original.participant));
        assert!(stays.current());
    }
}

/// What was prepared under the old roster ends with it: the open sockets of
/// the person who lost, and every command, wait and move for the old group.
#[test]
fn a_lost_change_ends_the_sockets_and_work_prepared_under_the_old_roster() {
    let (f, original) = setup();
    let owner = f.store.require_runtime_owner().unwrap();
    let index = &owner.memberships;
    let people = f
        .store
        .membership_snapshot(&f.user, &original.conversation)
        .unwrap()
        .participants;
    for member in &people {
        index
            .bind_socket(
                &original.session,
                &format!("socket-{}", member.participant_id),
                member,
                #[cfg(feature = "test-support")]
                "subject",
            )
            .unwrap();
    }
    let actor = f.store.revalidate(&f.user).unwrap();
    use crate::runtime_membership::Access;
    let control = |access| {
        index
            .connection_control(
                &actor,
                crate::runtime_membership::ConnectionScope {
                    tenant: &original.tenant,
                    conversation: &original.conversation,
                    session: &original.session,
                    participant: &original.participant,
                    epoch: original.epoch,
                    subjects: std::slice::from_ref(&original.retained_owner),
                    epochs: None,
                },
                access,
            )
            .unwrap()
    };
    let (lifetime, settling) = index
        .projection_lifetime(&original.session)
        .unwrap()
        .unwrap();
    assert!(!settling);
    let prepared = [
        control(Access::End),
        control(Access::Roster),
        index.permit_status(&actor, &original).unwrap().unwrap(),
        lifetime,
    ];
    assert!(prepared.iter().all(Generation::current));
    let mut next = roster(&f, &original, 2);
    actor_member(&mut next, &original).state = "left".into();
    f.store
        .lose_runtime_roster(&original.session, Some(next), true)
        .unwrap();
    for (i, grant) in prepared.iter().enumerate() {
        assert!(!grant.current(), "grant {i} outlived the roster");
    }
    for member in &people {
        let socket = format!("socket-{}", member.participant_id);
        assert_eq!(
            index.unbind_socket(&socket).unwrap().is_some(),
            member.participant_id != original.participant,
        );
    }
}

/// Nobody can say if the change was saved. It counts as saved for taking a
/// right away. A later projection of the old role does not give it back.
#[test]
fn an_unclear_change_takes_the_role_for_good_and_gives_none() {
    let (f, original) = setup();
    let other = other(&f, &original);
    let gone = present(&f, &original, &original.participant);
    let stays = present(&f, &original, &other);
    let mut next = roster(&f, &original, 2);
    actor_member(&mut next, &original).role = "observer".into();
    f.store
        .lose_runtime_roster(&original.session, Some(next), false)
        .unwrap();
    assert!(!gone.current() && stays.current());
    f.store
        .publish_runtime_roster(roster(&f, &original, 3))
        .unwrap();
    assert!(!present(&f, &original, &original.participant).current());
    assert!(stays.current());
}

/// Narrowed media and a lost end concern everybody, and so does a change
/// that nobody can compare.
#[test]
fn a_lost_narrowing_end_or_unknown_roster_ends_everybody() {
    type Change = fn(&mut crate::RuntimeRoster);
    let changes: [Option<Change>; 3] = [
        Some(|next| next.session.media.clear()),
        Some(|next| next.session.state = "ended".into()),
        None,
    ];
    for change in changes {
        let (f, original) = setup();
        let people = [original.participant.clone(), other(&f, &original)];
        let grants = people.each_ref().map(|who| present(&f, &original, who));
        let next = change.map(|change| {
            let mut next = roster(&f, &original, 2);
            change(&mut next);
            next
        });
        f.store
            .lose_runtime_roster(&original.session, next, true)
            .unwrap();
        assert!(grants.iter().all(|grant| !grant.current()));
    }
}

/// Somebody accepts and the roster naming them is lost. They are not in the
/// call here, so an assistant that speaks to the group does not reach them.
/// Once a roster names them, the group the assistant spoke to has ended.
#[test]
fn a_lost_join_gives_no_presence_and_keeps_the_group() {
    let (f, original) = setup();
    let joiner = other(&f, &original);
    let mut before = roster(&f, &original, 2);
    let state = |next: &mut crate::RuntimeRoster, state: &str| {
        let member = next
            .members
            .iter_mut()
            .find(|m| m.member.participant_id == joiner)
            .unwrap();
        member.state = state.into();
    };
    state(&mut before, "invited");
    f.store.publish_runtime_roster(before).unwrap();
    let speaking = present(&f, &original, &original.participant);
    let group = f.store.assistant_group(&original.session).unwrap();
    f.store.lose_next_runtime_roster_for_test();
    assert!(f
        .store
        .publish_runtime_roster(roster(&f, &original, 3))
        .is_err());
    for saved in [true, false] {
        f.store
            .lose_runtime_roster(&original.session, Some(roster(&f, &original, 3)), saved)
            .unwrap();
        assert!(absent(&f, &original, &joiner));
        assert!(speaking.current() && group.current());
    }
    f.store
        .publish_runtime_roster(roster(&f, &original, 4))
        .unwrap();
    assert!(!absent(&f, &original, &joiner));
    assert!(speaking.current() && !group.current());
}

/// A person who got in after the change was computed is not in it. An
/// assistant that spoke to somebody who is lost has to start again.
#[test]
fn a_person_the_lost_roster_does_not_know_loses_too() {
    let (f, original) = setup();
    let late = other(&f, &original);
    let grant = present(&f, &original, &late);
    let stays = present(&f, &original, &original.participant);
    let group = f.store.assistant_group(&original.session).unwrap();
    let mut next = roster(&f, &original, 2);
    next.members.retain(|m| m.member.participant_id != late);
    f.store
        .lose_runtime_roster(&original.session, Some(next), true)
        .unwrap();
    assert!(!grant.current() && absent(&f, &original, &late));
    assert!(stays.current() && !group.current());
}

/// A writer still holds everybody suspended while a change is lost. Its
/// release wakes the others, never the person who lost.
#[test]
fn a_lost_person_stays_silent_when_a_held_writer_releases() {
    let (f, original) = setup();
    let owner = f.store.require_runtime_owner().unwrap();
    let other = other(&f, &original);
    let gone = present(&f, &original, &original.participant);
    let stays = present(&f, &original, &other);
    let mut held = Default::default();
    owner
        .memberships
        .suspend(
            &[crate::media_authorization::established::Key::new(
                "conversation",
                &original.conversation,
                None,
            )]
            .into(),
            &mut held,
        )
        .unwrap();
    assert!(!gone.current() && !stays.current());
    let demoted = |revision| {
        let mut next = roster(&f, &original, revision);
        actor_member(&mut next, &original).role = "observer".into();
        next
    };
    f.store
        .lose_runtime_roster(&original.session, Some(demoted(2)), true)
        .unwrap();
    owner
        .memberships
        .settle(&f.store.connection().unwrap(), held, true);
    assert!(!gone.current() && gone.terminal() && !stays.terminal());
    f.store.publish_runtime_roster(demoted(3)).unwrap();
    assert!(!gone.current() && stays.current());
}

#[test]
fn a_role_change_wakes_only_the_frozen_membership_generation() {
    use std::{
        future::Future,
        pin::pin,
        task::{Context, Waker},
    };
    let (f, original) = setup();
    let before = generation(&f, &original);
    let mut cx = Context::from_waker(Waker::noop());
    let mut waiting = pin!(before.invalidated());
    assert!(waiting.as_mut().poll(&mut cx).is_pending());
    let mut next = roster(&f, &original, 2);
    actor_member(&mut next, &original).role = "observer".into();
    change(&f, &original, |_| {
        f.store.publish_runtime_roster(next).unwrap();
        assert!(!before.current());
        assert!(waiting.poll(&mut cx).is_ready());
    });
    let after = generation(&f, &original);
    assert!(after.current() && !before.current() && !after.same(&before));
    assert!(pin!(after.invalidated()).poll(&mut cx).is_pending());
    assert!(pin!(before.invalidated()).poll(&mut cx).is_ready());
}

#[test]
fn connection_end_survives_its_own_grace_deadline_and_still_fences_changed_authority() {
    use crate::runtime_membership::{Access, ConnectionScope};
    let (f, original) = setup();
    let owner = f.store.require_runtime_owner().unwrap();
    let actor = f.store.revalidate(&f.user).unwrap();
    let admit = |access| {
        owner
            .memberships
            .connection_control(
                &actor,
                ConnectionScope {
                    tenant: &original.tenant,
                    conversation: &original.conversation,
                    session: &original.session,
                    participant: &original.participant,
                    epoch: original.epoch,
                    subjects: std::slice::from_ref(&original.retained_owner),
                    epochs: None,
                },
                access,
            )
            .unwrap()
    };
    let end = admit(Access::End);
    let other = admit(Access::Roster);
    let mut grace = roster(&f, &original, 1);
    grace.reconnect_deadline = Some(crate::now() * 1000 + 30_000);
    f.store.publish_runtime_roster(grace).unwrap();
    assert!(end.current());
    assert!(!other.current());
    let mut changed = roster(&f, &original, 1);
    actor_member(&mut changed, &original).state = "left".into();
    f.store.publish_runtime_roster(changed).unwrap();
    assert!(!end.current());
    f.store
        .publish_runtime_roster(roster(&f, &original, 1))
        .unwrap();
    assert!(!end.current());
    let fresh = admit(Access::End);
    f.store.withdraw_runtime_roster(&original.session).unwrap();
    assert!(!fresh.current());
}

#[test]
fn resident_close_status_uses_the_same_pinned_roster_on_both_routes_without_sql() {
    use connect_protocol::transitions::{OperationRecord, OperationState};
    use std::cell::Cell;
    thread_local! { static SQL: Cell<usize> = const { Cell::new(0) }; }
    let (f, original) = unloaded();
    let cid = &original.conversation;
    let earlier_expiry = crate::now() + 180;
    let earlier = f
        .store
        .issue(
            &f.identity,
            Scope {
                operations: vec!["close".into(), "operation.get".into()],
                recipients: vec!["*".into()],
            },
            earlier_expiry,
        )
        .unwrap();
    // Bind the second credential to the original key via the installed
    // provisioning owner. A SQL row alone cannot grant a resident proof.
    let signing = f
        .store
        .resolve_peer_signing_key(&f.user, &original.tenant, "key", "EdDSA")
        .unwrap();
    f.store
        .execute_provisioning(
            &f.admin,
            ProvisioningCommand::SigningKey {
                operation_id: "bind-earlier".into(),
                identity_id: f.identity.clone(),
                credential_id: earlier.id.clone(),
                device_id: signing.device_id,
                key_id: "key".into(),
                algorithm: signing.algorithm,
                public_key: URL_SAFE_NO_PAD.encode(signing.public_key),
                not_before: signing.not_before,
                expires_at: signing.expires_at,
                expected_revision: Some(0),
            },
        )
        .unwrap();
    f.store
        .resolve_peer_signing_key(&earlier.id, &original.tenant, "key", "EdDSA")
        .unwrap();
    f.store.load_runtime_memberships().unwrap();
    f.store
        .publish_runtime_roster(roster(&f, &original, 1))
        .unwrap();
    let issue = |scope| {
        f.store
            .issue(&f.identity, scope, crate::now() + 600)
            .unwrap()
    };
    let reader = issue(Scope::operator());
    let limited = issue(Scope::collaboration(vec![]));
    let admin = f.store.revalidate(&f.admin).unwrap();
    let directory = f.store.runtime_session_directory(cid).unwrap();
    let at = crate::now();
    let closed = crate::RuntimeConversationClose::Closed {
        sequence: 4,
        revision: directory.revision + 1,
        event: connect_protocol::events::ConversationClosed {
            conversation_id: cid.clone(),
            reason_code: 200,
            reason: "released".into(),
            closed_at: at,
        },
    };
    let media: Arc<dyn crate::RuntimeSessionMedia> =
        Arc::new(Observed(ended_roster(&f, &original).session, Some(closed)));
    f.store
        .install_runtime_media(Arc::downgrade(&media))
        .unwrap();
    let expected =
        crate::conversation_control::view(&f.store.connection().unwrap(), &admin, cid).unwrap();
    assert!(expected.closed);
    assert_eq!(expected.participants.len(), 2);
    let record = OperationRecord {
        operation_id: "close-status".into(),
        record_id: "original-close".into(),
        command_type: "close".into(),
        conversation_id: Some(cid.clone()),
        session_id: None,
        connection_id: None,
        expected_revision: None,
        subscription_record_id: None,
        state: OperationState::Completed,
        revision: 0,
        expires_at: None,
        created_at: at,
        updated_at: at,
        cancel_requested: false,
        result: None,
        problem: None,
        effects: Vec::new(),
        causal_event_ids: Vec::new(),
        custody: None,
        events_omitted: 0,
    };
    let claim = PeerOperationClaim {
        action: OperationAction::Get {
            operation_id: record.operation_id.clone(),
        },
        conversation_id: Some(cid.clone()),
        session_id: None,
        connection_id: None,
    };
    let mut request = f.request.clone();
    request.command = PeerCommand::Operation(claim.clone());
    // Keep the primary connection occupied throughout both admissions and
    // projections. A resident request must never queue behind its writer.
    let mut occupied = f.store.connection().unwrap();
    occupied.trace(Some(|_| SQL.set(SQL.get() + 1)));
    SQL.set(0);
    let (_, token) = f.store.admit_http_credential(&reader.token).unwrap();
    let (_, limited_token) = f.store.admit_http_credential(&limited.token).unwrap();
    let token = token.unwrap();
    let limited_token = limited_token.unwrap();
    let signed = f
        .store
        .admit_runtime_session_status(&request, &f.identity, &record, &wait())
        .unwrap();
    let get = |id: &str,
               peer: Option<&crate::PeerAuthorityGuard>,
               bearer: Option<&crate::RuntimeHttpCredential>| {
        f.store
            .runtime_close_status(id, &claim, &record.operation_id, cid, peer, bearer)
    };
    {
        for _ in 0..2 {
            for (proof, view) in [
                get(&f.user, Some(&signed), None).unwrap(),
                get(&reader.id, None, Some(&token)).unwrap(),
            ] {
                assert_eq!(proof.generation, directory.generation);
                assert_eq!(proof.member.membership_epoch, original.epoch);
                assert_eq!(view, expected);
            }
        }
        assert!(get(&limited.id, None, Some(&limited_token)).is_err());
        assert!(get(&reader.id, Some(&signed), Some(&token)).is_err());
        assert!(f
            .store
            .runtime_close_status(&reader.id, &claim, "other", cid, None, Some(&token))
            .is_err());
    }
    let mut refresh = request.clone();
    refresh.credentials.insert(0, earlier.id.clone());
    {
        let renewed = f
            .store
            .admit_runtime_session_status(&refresh, &f.identity, &record, &wait())
            .unwrap();
        let (held, view) = get(&f.user, Some(&renewed), None).unwrap();
        assert_eq!(view, expected);
        assert_eq!(renewed.expires_at(), earlier_expiry);
        assert!(!held.actor.permits("connection.replace"));
        assert!(signed.metadata.actor.permits("connection.replace"));
    }
    let mut crossed = request.clone();
    crossed.device.platform = "crossed".into();
    assert!(f
        .store
        .admit_runtime_session_status(&crossed, &f.identity, &record, &wait())
        .is_err());
    assert_eq!(SQL.get(), 0);
    drop(signed);
    occupied.trace(None);
    drop(occupied);
    f.store.revoke(&admin, &earlier.id).unwrap();
    assert!(f
        .store
        .admit_runtime_session_status(&refresh, &f.identity, &record, &wait())
        .is_err());
    assert!(f
        .store
        .admit_runtime_session_status(&request, &f.identity, &record, &wait())
        .is_ok());
    f.store.revoke(&admin, &reader.id).unwrap();
    f.store
        .connection()
        .unwrap()
        .trace(Some(|_| SQL.set(SQL.get() + 1)));
    SQL.set(0);
    assert!(get(&reader.id, None, Some(&token)).is_err());
    assert_eq!(SQL.get(), 0);
    f.store.connection().unwrap().trace(None);
}

#[test]
fn signed_close_releases_the_only_writer_before_join_and_honors_revocation() {
    let (f, original) = setup();
    let peer_keys = f
        .store
        .identity_durable_keys(&original.retained_owner)
        .unwrap()
        .keys
        .unwrap();
    assert_eq!(peer_keys.0, original.durable_keys.0);
    assert_ne!(peer_keys.1, original.durable_keys.1);
    let media: Arc<dyn crate::RuntimeSessionMedia> =
        Arc::new(Observed(roster(&f, &original, 1).session, None));
    f.store
        .install_runtime_media(Arc::downgrade(&media))
        .unwrap();
    let admin = f.store.revalidate(&f.admin).unwrap();
    let close = Operation::Close {
        request_id: "close-signed".into(),
        conversation_id: original.conversation.clone(),
        options: connect_protocol::conversations::CloseOptions {
            expected_revision: None,
            reason_code: None,
            reason: None,
        },
    };
    let mut request = f.request.clone();
    request.command = PeerCommand::Conversation(PeerConversationCommand {
        operation: close.clone(),
        candidate_cid: None,
    });
    let proof = Arc::new(f.admit(&request).unwrap());
    let envelope = proof.clone();
    f.store.held_peer_enrollment(&proof, &f.user).unwrap();
    let writers = [
        AuthorityScope::identity(&f.identity, AuthorityMode::Write).unwrap(),
        AuthorityScope::conversation(&original.conversation, AuthorityMode::Write).unwrap(),
    ];
    assert!(f.store.try_acquire_authority(&writers).is_err());
    let mut changed = close.clone();
    if let Operation::Close { request_id, .. } = &mut changed {
        *request_id = "other".into();
    }
    assert!(f
        .store
        .admit_conversation_close(&f.user, &changed, Some(&proof))
        .is_err());
    let (admission, _, cut) = f
        .store
        .admit_conversation_close(&f.user, &close, Some(&proof))
        .unwrap();
    assert!(admission.current() && envelope.current());
    assert!(f.store.authority_covers(&cut, &writers));
    assert!(f.store.try_acquire_authority(&writers).is_err());
    drop(cut);
    // Model the blocked physical join with both the original signed envelope
    // and the retained invocation still live. Neither may own the writer.
    drop(f.store.try_acquire_authority(&writers).unwrap());
    assert!(f
        .store
        .admit_conversation_close(&f.user, &close, Some(&envelope))
        .is_err());
    f.store.revoke(&admin, &f.user).unwrap();
    assert!(!admission.current() && !envelope.current() && !proof.current());
}

/// Conversation-scoped handoff seals a receive-only role, then publishes the
/// exact movement roster before the committing writer releases its ticket.
#[test]
fn published_observer_survives_its_own_role_writer_but_not_a_withdrawal() {
    handoff_publication(false, true, true);
}

#[test]
fn unconfirmed_or_unclean_movement_cannot_resume_a_physical_role() {
    handoff_publication(false, false, true);
    handoff_publication(false, true, false);
}

#[test]
fn confirmed_leave_does_not_reopen_the_outgoing_observer() {
    handoff_publication(true, true, true);
}

fn handoff_publication(leave: bool, confirmed: bool, clean: bool) {
    use crate::media_authorization::established::Key;
    use crate::runtime_membership::{adapters, Suspended};
    let (f, original) = setup();
    let owner = f.store.require_runtime_owner().unwrap();
    let stale = roster(&f, &original, 1);
    let mut next = roster(&f, &original, 2);
    let old = &original.participant;
    let sid = &original.session;
    let other = next
        .members
        .iter()
        .find(|m| m.member.participant_id != *old)
        .unwrap()
        .member
        .clone();
    let participant = actor_member(&mut next, &original);
    participant.role = "observer".into();
    if leave {
        participant.state = "left".into();
        participant.accepted = None;
    }
    let handoff = crate::ConfirmedHandoff {
        retirements: Vec::new(),
        conversation_revision: Some(next.conversation_revision + 1),
        incoming: other.participant_id.clone(),
        epoch: other.membership_epoch,
        role: other.role.clone(),
        outgoing: old.clone(),
        prior_epoch: original.epoch,
        leave,
    };
    let changes = [
        Key::new("conversation-view", &original.conversation, None),
        Key::new("participant", old, None),
        Key::new("participant", &other.participant_id, None),
    ]
    .into();
    change(&f, &original, |held| {
        let c = f.store.connection_with_authority(held).unwrap();
        let read = || adapters::granted(&c, sid, old, original.epoch);
        let (_, before) = read().unwrap();
        let observer = before.given("observer");
        let mut ticket = Suspended::new();
        owner.memberships.suspend(&changes, &mut ticket).unwrap();
        assert_eq!(read().err().unwrap().code, "authority-busy");
        let movement = ticket.get(sid).unwrap();
        movement.committed_roles(&next.session, &handoff).unwrap();
        assert!(movement.confirm_roles().is_err());
        assert_eq!(
            f.store.publish_runtime_roster(stale).unwrap_err().code,
            "forbidden"
        );
        assert!(!before.current() && !observer.current());
        f.store.publish_runtime_roster(next).unwrap();
        assert!(!before.current() && !observer.current());
        assert_eq!(read().err().unwrap().code, "authority-busy");
        if confirmed {
            movement.confirm_roles().unwrap();
        }
        assert!(!observer.current());
        owner.memberships.settle(&c, ticket, clean);
        if !confirmed || !clean || leave {
            assert!(!before.current() && !observer.current());
            assert!(read().is_err());
            return;
        }
        let (member, current) = read().expect("confirmed movement roster must remain available");
        assert_eq!(member.role, "observer");
        assert!(observer.current() && observer.same(&current));
        assert!(!before.current());
        let mut withdrawal = Suspended::new();
        owner
            .memberships
            .suspend(&changes, &mut withdrawal)
            .unwrap();
        assert!(!observer.current());
        owner.memberships.settle(&c, withdrawal, true);
        assert!(!observer.current());
        assert_eq!(read().err().unwrap().code, "authority-busy");
        // Without an owner to publish the next roster the loss is final.
        f.store
            .refuse_awaited_rosters(&original.conversation, None)
            .unwrap();
        assert_eq!(read().err().unwrap().code, "forbidden");
    });
}

#[test]
fn fresh_handoff_distinguishes_waiting_for_media_from_a_crossed_session() {
    use crate::runtime_membership::adapters::handoff_admission;
    let (f, original) = unloaded();
    f.store.load_runtime_memberships().unwrap();
    for (index, state) in ["accepted", "ready", "active"].into_iter().enumerate() {
        let mut next = roster(&f, &original, index as u64 + 1);
        next.session.state = state.into();
        f.store.publish_runtime_roster(next).unwrap();
        let c = f.store.connection().unwrap();
        assert_eq!(
            handoff_admission(&c, "another", &original.session)
                .err()
                .unwrap()
                .code,
            "forbidden"
        );
        let current = handoff_admission(&c, &original.conversation, &original.session);
        if state == "active" {
            assert!(current.unwrap().current());
        } else {
            assert_eq!(current.err().unwrap().code, "not-ready");
        }
    }
    let mut ended = ended_roster(&f, &original);
    ended.session.revision = 4;
    ended.session.topology_revision = 4;
    f.store.publish_runtime_roster(ended).unwrap();
    let c = f.store.connection().unwrap();
    assert_eq!(
        handoff_admission(&c, &original.conversation, &original.session)
            .err()
            .unwrap()
            .code,
        "forbidden"
    );
}
