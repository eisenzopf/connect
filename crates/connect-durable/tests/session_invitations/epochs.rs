use super::*;

#[tokio::test]
async fn readmission_cannot_adopt_an_earlier_invitation_or_its_cancellation_scope() {
    let path = db("invitation-epoch");
    let d = open(&path);
    let mut f = Context::new(&d, 3).await;
    let request = f.on_accepted_session(&d).await;
    let mut old = targets(&exercise(&d, &request, 2).await);
    let original = f.cancel(1, old.clone());
    let mut membership = MemberWrite {
        conversation: f.fx.conversation,
        principal: f.people[1].principal,
        base_revision: f.revision,
    };
    f.revision = d
        .write(move |tx| {
            membership.base_revision = tx.member_depart(membership)?;
            tx.member_admit(membership, Role::Member, 2)
        })
        .await
        .unwrap()
        .value;
    f.people[1].epoch = 2;
    let mut prior = lookup::key(&f, &old[0]);
    assert!(lookup::fetch(&d, &prior).await.unwrap().value.is_none());
    prior.member.epoch = 2;
    assert!(lookup::fetch(&d, &prior).await.unwrap().value.is_none());
    assert!(read(&d, &request).await.is_err());
    assert!(submit(&d, &original).await.is_err());
    let second = f.request(
        "reinvite",
        0,
        Some(1),
        issue("sinv_epoch2", vec![f.people[1].clone()]),
    );
    let new = exercise(&d, &second, 2).await;
    assert_eq!(new.audience[1].epoch, 2);
    assert!(submit(&d, &f.cancel(2, old.clone())).await.is_err());
    old[0].member.epoch = 2;
    assert!(submit(&d, &f.cancel(2, old.clone())).await.is_err());
    old[0] = targets(&new).remove(0);
    assert!(submit(&d, &f.cancel(2, old.clone())).await.is_err());
    let decline = f.request(
        "epoch2-decline",
        1,
        Some(2),
        Action::Decline {
            source: old[0].source.clone(),
            reason: reason(486, "busy"),
        },
    );
    let rejected = exercise(&d, &decline, 2).await;
    assert_eq!(rejected.audience[1].epoch, 2);
    assert!(!rejected.ended);
    let recipient = f.people[1].principal;
    let cid = f.fx.conversation;
    let epochs: Vec<_> = d
        .read(move |r| r.journal_after(recipient, &[cid], 0, 10))
        .await
        .unwrap()
        .value
        .into_iter()
        .map(|row| row.recipient_epoch)
        .collect();
    assert_eq!(epochs, [Some(1), Some(2), Some(2)]);
    let (other, pending) = f.pending_session(&d).await;
    assert!(submit(&d, &other.cancel(0, old)).await.is_err());
    let cancelled = exercise(&d, &other.cancel(0, pending), 2).await;
    assert!(cancelled.ended);
    assert_eq!(cancelled.audience[1].epoch, 2);
}

#[tokio::test]
async fn unrelated_history_cannot_change_the_cost_of_one_live_cancellation() {
    let mut costs = Vec::new();
    let mut reads = Vec::new();
    for rounds in [0, 96] {
        let path = db("invitation-history");
        let d = open(&path);
        let f = Context::new(&d, 3).await;
        let request = f.on_accepted_session(&d).await;
        let mut pending = targets(&submit(&d, &request).await.unwrap().value);
        for n in 0..rounds {
            let decline = f.request(
                &format!("decline-{n}"),
                1,
                Some(2 * n + 1),
                Action::Decline {
                    source: pending[0].source.clone(),
                    reason: reason(486, "busy"),
                },
            );
            submit(&d, &decline).await.unwrap();
            let issue = f.request(
                &format!("issue-{n}"),
                0,
                Some(2 * n + 2),
                issue(&format!("sinv_{n}"), vec![f.people[1].clone()]),
            );
            pending[0] = targets(&submit(&d, &issue).await.unwrap().value).remove(0);
        }
        let (other, current) = f.pending_session(&d).await;
        let selected = lookup::key(&other, &current[0]);
        let before = lookup::fetch(&d, &selected).await.unwrap();
        assert_eq!(before.cost.data_statements(), 0);
        assert_eq!(before.value.unwrap().decision, None);
        let cancellation = other.cancel(0, current);
        let done = submit(&d, &cancellation).await.unwrap();
        assert_eq!(done.cost.data_statements(), 2);
        assert_eq!(
            read(&d, &cancellation).await.unwrap().as_ref(),
            Some(&done.value)
        );
        costs.push(done.cost.vm_steps);
        let after = lookup::fetch(&d, &selected).await.unwrap();
        assert_eq!(after.cost.data_statements(), 0);
        assert_eq!(
            after.value.unwrap().decision.unwrap().command,
            Command::SessionCancel
        );
        reads.push((before.cost.vm_steps, after.cost.vm_steps));
    }
    println!("R2 cancellation after 0 and 96 reissues {costs:?}");
    assert!(costs[1] <= costs[0] + 100, "history scan {costs:?}");
    println!("R2 pending and resolved lookups after 0 and 96 reissues {reads:?}");
    assert!(
        reads[1].0 <= reads[0].0 + 50 && reads[1].1 <= reads[0].1 + 50,
        "history lookup scan {reads:?}"
    );
}

#[tokio::test]
async fn last_decline_is_terminal_and_cannot_change_to_a_cancel() {
    let path = db("last-decline");
    let d = open(&path);
    let f = Context::new(&d, 2).await;
    let first = exercise(&d, &f.open(), 2).await;
    let pending = targets(&first);
    let decline = f.request(
        "decline",
        1,
        Some(0),
        Action::Decline {
            source: pending[0].source.clone(),
            reason: reason(65535, "declined"),
        },
    );
    let result = exercise(&d, &decline, 2).await;
    assert!(result.ended);
    assert!(submit(&d, &f.cancel(1, pending)).await.is_err());
    assert_eq!(count(&path, "durable_operations"), 0);
    assert_eq!(invitation_facts(&path), 2);
    d.close();
    let d = open(&path);
    assert_eq!(exercise(&d, &decline, 0).await, result);
    assert_eq!(invitation_facts(&path), 2);
}
