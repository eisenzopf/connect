use super::*;

/// Controlled owner evidence. Only the configured Store issuer can sign a
/// real private parent. Here we exercise the exact proposals and rollback
/// without inventing any such proof or publishing a child on its own.
#[tokio::test]
async fn configured_join_stages_only_the_named_target_and_revocation_discards_both() {
    let tmp = tempfile::tempdir().unwrap();
    let w = writer(&tmp.path().join("session.sqlite"));
    let d = room();
    w.execute(
        admission(&d, 1, true),
        req("create", None, invite(&["pid2"])),
        || true,
        |_, _| {},
    )
    .await
    .unwrap();
    w.execute(
        admission(&d, 2, false),
        req("accepted", Some(0), accept()),
        || true,
        |_, _| {},
    )
    .await
    .unwrap();
    for _ in 0..2 {
        let first = admission(&d, 1, false);
        let second = admission(&d, 3, false);
        let delegate = connect_store::Actor {
            identity_id: "id3".into(),
            credential_id: "controlled".into(),
            scope: connect_store::Scope::collaboration(vec!["*".into()]),
            expires_at: i64::MAX,
        };
        let Stage::Append(slot, stamp, _, opening, intent) = w
            .turn()
            .stage_after(
                &w.runtime,
                first.clone(),
                req("pvj_join_invite", Some(1), invite(&["pid3"])),
                Some(&w),
                None,
                None,
                Some("parent".into()),
            )
            .unwrap()
        else {
            panic!("expected a fresh invite")
        };
        let invitation = w.views.stage(&first, &opening.request, &intent).unwrap();
        let consent = req("pvj_join_accept", Some(2), accept());
        assert!(w
            .turn()
            .stage_after(
                &w.runtime,
                admission(&d, 4, false),
                consent.clone(),
                Some(&w),
                None,
                Some(&stamp),
                Some("parent".into()),
            )
            .is_err());
        let Stage::Append(_, accepted, _, response, next) = w
            .turn()
            .stage_after(
                &w.runtime,
                second.clone(),
                consent,
                Some(&w),
                None,
                Some(&stamp),
                Some("parent".into()),
            )
            .unwrap()
        else {
            panic!("expected a fresh acceptance")
        };
        let mut denied = delegate.clone();
        denied.scope.recipients.clear();
        assert!(w
            .views
            .stage_after(
                &second,
                &response.request,
                &next,
                Some((&invitation, &denied))
            )
            .is_err());
        let answer = w
            .views
            .stage_after(
                &second,
                &response.request,
                &next,
                Some((&invitation, &delegate)),
            )
            .unwrap();
        assert_eq!(answer.session_view().topology_revision, 3);
        assert_eq!(
            w.runtime.read_membership(slot, |m| m.revision()).unwrap(),
            1
        );
        assert!(w
            .runtime
            .precommit_membership(&accepted, tick(w.clock), true)
            .is_err());
        assert_eq!(
            w.runtime.precommit_membership(&stamp, tick(w.clock), false),
            Err(Refusal::Forbidden)
        );
        assert!(stamp.confirmed_original().is_none());
        assert!(accepted.confirmed_original().is_none());
        assert!(w.views.operation("id1", "pvj_join_invite").is_none());
        assert!(w.views.operation("id3", "pvj_join_accept").is_none());
    }
    assert_eq!(
        w.journal
            .read(|r| r.session_history(9, 11, 0, 16))
            .await
            .unwrap()
            .value
            .len(),
        2
    );
}

#[tokio::test]
async fn configured_join_child_cannot_append_or_recover_without_its_binding() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("session.sqlite");
    let w = writer(&path);
    let d = room();
    first(&w, &d).await;
    // The prefix alone must not reserve an ordinary public mutation ID.
    w.execute(
        admission(&d, 2, false),
        req("pvj_public_accept", Some(0), accept()),
        || true,
        |_, _| {},
    )
    .await
    .unwrap();
    Catalog::load(&w.journal).await.unwrap();
    let Stage::Append(_, _, child, _, _) = w
        .turn()
        .stage_after(
            &w.runtime,
            admission(&d, 3, false),
            req("pvj_child_accept", Some(1), accept()),
            Some(&w),
            None,
            None,
            Some("private".into()),
        )
        .unwrap()
    else {
        panic!("expected a fresh proposal")
    };
    assert!(matches!(
        w.journal
            .write(move |tx| tx.append_session_facts(&[child]))
            .await,
        Err(Storage::Invalid("standalone consultation child"))
    ));
    drop(w);
    // Simulate a cut journal tail beneath the writer. Both startup scans must
    // refuse even if all other public fields still decode.
    let c = rusqlite::Connection::open(&path).unwrap();
    assert_eq!(c.execute("UPDATE durable_journal_facts SET body=CAST(json_set(CAST(body AS TEXT),'$.consultation_parent','private') AS BLOB) WHERE mutation_id='pvj_public_accept'",[]).unwrap(),1);
    drop(c);
    let w = writer(&path);
    assert!(Catalog::load(&w.journal).await.is_err());
    let sid = SessionId::new("call").unwrap();
    assert!(w
        .recover(d.clone(), sid.clone(), 101, || true)
        .await
        .is_err());
    assert!(w
        .runtime
        .resolve(&SessionKey {
            tenant: d.tenant.clone(),
            session: sid
        })
        .is_err());
}
