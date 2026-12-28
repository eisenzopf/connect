use super::*;

#[tokio::test]
async fn restart_after_commit_without_a_release_never_reconstitutes_a_live_offer() {
    let mut f = Fixture::new();
    let (db, audience, handle, effect, lease) = original(&f).await;
    let ids = db.ids().clone();
    let guard = f.store.runtime_journal_unit().unwrap();
    let row = db
        .write_retained(move |tx| {
            let body = br#"{"streams":["audio"],"stream_revision":5,"participant_revision":2}"#;
            let row = issuer::settle(tx, &ids, &audience, &handle, effect, Some(body))?;
            Ok((row, guard))
        })
        .await
        .unwrap()
        .value;
    drop(row.1);
    assert_eq!(before_the_listing(&f, &f.keys[1]), "authority-busy");
    lease.publish_ready(&row.0).unwrap();
    assert_eq!(observed(&f, &f.keys[1])[0].state, "ready");
    let count = f.count("journal");
    let previous = f.store.runtime_epoch().to_owned();
    drop(lease);
    drop(db);
    f = f.reopened();
    assert_ne!(f.store.runtime_epoch(), previous);
    let db = issuer::writer(&f);
    for key in &f.keys {
        let items = observed(&f, key);
        assert_eq!(items.len(), 1);
        let old = &items[0];
        assert_eq!(old.state, "retired");
        assert_eq!(
            (old.generation, old.revision, old.stream_revision),
            (2, 2, None)
        );
    }
    assert!(f
        .store
        .session_origins(&f.cid, "session")
        .unwrap()
        .is_empty());
    assert_eq!(f.count("journal"), count);
    assert_eq!(f.count("connections"), 0);
    drop(db);
}
