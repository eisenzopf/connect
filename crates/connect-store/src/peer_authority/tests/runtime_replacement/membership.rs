//! The lookup is made while the foreground writer is occupied and the SQL
//! authorizer is disabled nowhere. Only changes made under real custody count.
use super::*;
use crate::runtime_membership::Generation;

pub(super) fn change(
    f: &Fixture,
    original: &RuntimeReplacement,
    action: impl FnOnce(&rusqlite::Connection),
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
            // Rejoining members are absent from the active room roster.
            scopes.push(crate::AuthorityScope::identity(
                &original.owner,
                AuthorityMode::Write,
            )?);
            crate::AuthorityScope::merged(&scopes)
        })
        .unwrap();
    let c = f.store.connection_with_authority(&scopes).unwrap();
    action(&c);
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

// Only Conversation provisioning uses this writer. Session membership
// changes are published by the runtime owner after a confirmed receipt.
pub(super) fn revoke(c: &rusqlite::Connection, original: &RuntimeReplacement) {
    assert_eq!(
        c.execute(
            "UPDATE participants SET active=0 WHERE conversation_id=?1 AND participant_id=?2 AND active=1 AND membership_epoch=?3",
            params![original.conversation, original.participant, original.epoch],
        ).unwrap(),
        1
    );
}

pub(super) fn rejoin(f: &Fixture, original: &RuntimeReplacement) {
    change(f, original, |c| {
        assert_eq!(
            c.execute(
                "UPDATE participants SET active=1,membership_epoch=membership_epoch+1 WHERE conversation_id=?1 AND participant_id=?2 AND active=0 AND membership_epoch=?3",
                params![original.conversation, original.participant, original.epoch],
            ).unwrap(),
            1
        );
    });
    let mut next = roster(f, original, 2);
    assert_eq!(
        actor_member(&mut next, original).member.membership_epoch,
        original.epoch + 1
    );
    f.store.publish_runtime_roster(next).unwrap();
}

fn terminal(f: &Fixture, original: &RuntimeReplacement) {
    let mut ended = roster(f, original, 2);
    ended.session.state = "ended".into();
    ended.session.ended_reason = Some("completed".into());
    for entry in &mut ended.members {
        entry.state = "left".into();
    }
    f.store.publish_runtime_roster(ended).unwrap();
}

#[test]
fn rollback_preserves_but_commit_fences_before_the_writer_returns() {
    let (f, mut original) = setup();
    let prior = generation(&f, &original);
    let owner = f.store.require_runtime_owner().unwrap();
    let actor = f.store.revalidate(&f.user).unwrap();
    change(&f, &original, |c| {
        let tx = c.unchecked_transaction().unwrap();
        revoke(&tx, &original);
        tx.rollback().unwrap();
        assert!(prior.current());
    });
    assert!(prior.current() && allowed(&f, &original));
    assert!(generation(&f, &original).same(&prior));
    change(&f, &original, |c| {
        revoke(c, &original);
        assert!(
            !prior.current(),
            "old grant still usable under committed writer"
        );
        let denied = owner.memberships.permit(&actor, &original).err().unwrap();
        assert_eq!(
            denied.code, "authority-busy",
            "no historical fallback under a dirty generation"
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
    change(&f, &original, |c| revoke(c, &original));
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
    change(&f, &original, |c| revoke(c, &original));
    assert!(!ended.current() && !allowed(&f, &original));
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
    // Installation reserves the directory. Capacity is enforced per receipt.
    Arc::get_mut(&mut f.store).unwrap().limits.sessions = 1;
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
    f.store = Arc::new(Store::open(&path, limits.clone()).unwrap());
    Arc::get_mut(&mut f.store).unwrap().limits.participants = 1;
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
    f.store = Arc::new(Store::open(&path, limits).unwrap());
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
    let c = joined.connection_with_authority(&writer).unwrap();
    revoke(&c, &original);
    assert!(!current.current());
    drop(c);
    drop(writer);
    assert!(!allowed(&f, &original));
}

// Preserve the owner's positive terminal observation after the indexed
// Session is withdrawn. Absence alone is never an end-of-Session signal.
struct Observed(connect_protocol::session_control::SessionView);

impl crate::RuntimeSessionMedia for Observed {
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
    let media: Arc<dyn crate::RuntimeSessionMedia> = Arc::new(Observed(projected.session));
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
