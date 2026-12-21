use super::*;
use connect_durable::session_invitations::{TargetKey, TargetRecord};

pub(super) fn key(f: &Context, target: &Target) -> TargetKey {
    TargetKey {
        conversation: f.fx.conversation,
        session: f.fx.session,
        invitation_id: target.source.invitation_id.clone(),
        member: target.member.clone(),
    }
}

pub(super) async fn fetch(d: &Durable, key: &TargetKey) -> Result<Done<Option<TargetRecord>>> {
    let key = key.clone();
    d.read(move |r| r.session_invitation_target(&key)).await
}

#[tokio::test]
async fn cold_lookup_recovers_the_exact_decline_and_later_cancellation_after_history_is_purged() {
    let path = db("invitation-lookup");
    let d = open(&path);
    let f = Context::new(&d, 4).await;
    let request = f.on_accepted_session(&d).await;
    let initial = submit(&d, &request).await.unwrap().value;
    let mut pending = targets(&initial);
    let original = key(&f, &pending[0]);
    let before = fetch(&d, &original).await.unwrap().value.unwrap();
    assert_eq!(before.target, original);
    assert_eq!(before.source, pending[0].source);
    let Action::Issue { offer, .. } = initial.action else {
        unreachable!()
    };
    assert_eq!(before.offer, offer);
    assert_eq!(before.decision, None);
    let decline = f.request(
        "busy",
        1,
        Some(1),
        Action::Decline {
            source: pending[0].source.clone(),
            reason: reason(486, "occupied"),
        },
    );
    submit(&d, &decline).await.unwrap();
    let issue = f.request(
        "another",
        2,
        Some(2),
        issue("sinv_later", vec![pending[0].member.clone()]),
    );
    pending[0] = targets(&submit(&d, &issue).await.unwrap().value).remove(0);
    let later = key(&f, &pending[0]);
    assert_eq!(
        fetch(&d, &later).await.unwrap().value.unwrap().decision,
        None
    );
    assert!(submit(&d, &f.cancel(3, pending.clone())).await.is_err());
    let (other, current) = f.pending_session(&d).await;
    let cancelled_key = key(&other, &current[0]);
    let mut cancel = other.cancel(0, current);
    cancel.original.actor = f.people[3].clone();
    submit(&d, &cancel).await.unwrap();
    d.close_period().await.unwrap();
    d.drop_period(1).await.unwrap();
    assert_eq!(d.purge_operations(i64::MAX, 2).await.unwrap().removed, 0);
    d.close();
    let d = open(&path);
    let old = fetch(&d, &original).await.unwrap().value.unwrap();
    assert_eq!(old.source, before.source);
    let rejected = old.decision.unwrap();
    assert_eq!(rejected.command, Command::SessionReject);
    assert_eq!(rejected.operation_id, b"busy");
    assert_eq!(rejected.actor, f.people[1]);
    assert_eq!(rejected.revision, 2);
    assert_eq!(rejected.reason, reason(486, "occupied"));
    let newer = fetch(&d, &later).await.unwrap().value.unwrap();
    assert_eq!(newer.source, pending[0].source);
    assert_eq!(newer.source.issuer, f.people[2]);
    assert_eq!(newer.decision, None);
    let cancelled = fetch(&d, &cancelled_key)
        .await
        .unwrap()
        .value
        .unwrap()
        .decision
        .unwrap();
    assert_eq!(cancelled.command, Command::SessionCancel);
    assert_eq!(cancelled.actor, f.people[3]);
    assert_eq!(cancelled.operation_id, b"cancel");
    assert_eq!(cancelled.revision, 1);
    assert_eq!(cancelled.reason, reason(487, "invitation withdrawn"));
    assert_eq!(count(&path, "durable_journal_events_p2"), 0);
    d.write(move |tx| {
        tx.member_depart(MemberWrite {
            conversation: f.fx.conversation,
            principal: f.people[2].principal,
            base_revision: f.revision,
        })
    })
    .await
    .unwrap();
    assert!(
        fetch(&d, &later).await.unwrap().value.is_none(),
        "stale original issuer"
    );
    assert_eq!(
        fetch(&d, &original).await.unwrap().value.unwrap().decision,
        Some(rejected)
    );
}

#[tokio::test]
async fn a_public_invitation_name_never_substitutes_for_the_exact_current_target() {
    let path = db("invitation-target");
    let d = open(&path);
    let f = Context::new(&d, 4).await;
    let pending = targets(&submit(&d, &f.open()).await.unwrap().value);
    let fx = f.fx;
    let selected = key(&f, &pending[0]);
    for field in 0..8 {
        let mut bad = selected.clone();
        match field {
            0 => bad.member = f.people[0].clone(),
            1 => bad.invitation_id.push('!'),
            2 => bad.conversation = fx.new_conversation_key(),
            3 => bad.session = fx.new_session_key(),
            4 => bad.member.epoch += 1,
            5 => bad.member.participant = f.people[2].participant.clone(),
            6 => bad.member.principal = f.people[2].principal,
            _ => {
                bad.member.principal = connect_durable::PrincipalKey::new(
                    connect_durable::TenantKey::new(fx.tenant.get() + 1),
                    bad.member.principal.get(),
                )
            }
        }
        assert!(
            fetch(&d, &bad).await.unwrap().value.is_none(),
            "mismatch {field}"
        );
    }
    let mut bad = selected.clone();
    bad.invitation_id.clear();
    assert!(matches!(fetch(&d, &bad).await, Err(Error::Invalid(_))));
    let done = fetch(&d, &selected).await.unwrap();
    assert_eq!(done.cost.data_statements(), 0);
    assert_eq!(done.value.unwrap().source, pending[0].source);
}

#[tokio::test]
async fn incomplete_decisions_never_reopen_a_terminal_invitation() {
    for damage in [
        "UPDATE durable_journal_facts SET body=x'00' WHERE subject_kind=20 AND subject_k=?1",
        "UPDATE durable_journal_facts SET revision=revision+1 WHERE subject_kind=20 AND subject_k=?1",
        "UPDATE durable_journal_facts SET digest=zeroblob(32) WHERE subject_kind=20 AND subject_k=?1",
        "UPDATE durable_journal_facts SET actor_k=actor_k+1 WHERE subject_kind=20 AND subject_k=?1",
        "DELETE FROM durable_journal_deliveries WHERE seq IN (SELECT seq FROM durable_journal_facts WHERE subject_kind=20 AND subject_k=?1)",
    ] {
        let path = db("damaged-decision");
        let d = open(&path);
        let f = Context::new(&d, 3).await;
        let pending = targets(&submit(&d, &f.open()).await.unwrap().value);
        let close = f.cancel(0, pending);
        let result = submit(&d, &close).await.unwrap();
        d.close();
        let db = rusqlite::Connection::open(&path).unwrap();
        assert!(
            db.execute(damage, [result.value.operation.op.get()])
                .unwrap()
                > 0
        );
        drop(db);
        assert!(Durable::open(&path,metered()).is_err(),"worker accepted corrupt invitation evidence after {damage}");
        assert_eq!(invitation_facts(&path), 2);
    }
}
