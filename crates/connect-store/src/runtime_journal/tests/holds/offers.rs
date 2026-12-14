//! Meter the actual shared ledger and its typed quota callbacks. These
//! rows exercise counts only. Physical media evidence belongs to service.
use super::*;
use d::statement_probe::count_here;

fn held(store: &Store) -> u64 {
    crate::session_control::ending::budget::pending(&store.connection().unwrap()).0
}

async fn admit(store: &Store, db: &d::Durable, id: &str, cid: &str) -> d::Result<d::Accepted> {
    let tenant = store.identity_durable_keys(id).unwrap().tenant_id;
    let issuer = id.to_owned();
    let owner = db
        .write(move |tx| {
            let t = tx.provision_tenant(&tenant)?;
            tx.provision_principal(t, &issuer)
        })
        .await
        .unwrap()
        .value;
    let scope = d::OperationSource {
        conversation_id: cid.to_owned(),
        session_id: "runtime-session".into(),
        connection_id: Some("runtime-connection".into()),
        expected_revision: Some(1),
        authority: Some(d::OperationAuthority::Offer(d::OfferAuthority {
            actor_participant_id: "peer".into(),
            actor_epoch: 1,
            initiator_identity: id.to_owned(),
        })),
    };
    let journal = store.conversation_key(cid).unwrap();
    let row = entry("rt-admit", id, cid);
    Ok(db
        .write(move |tx| {
            let input = d::AcceptIntent {
                owner,
                operation_id: b"controlled-offer",
                command: d::Command::ConnectionOffer,
                digest: &[9; 32],
                session: None,
                terminal_reserve: Some(3),
                expires_at: Some(i64::MAX),
                journal,
            };
            let d::Accept::New(handle) = tx.accept_with_source(input, Some(&scope))? else {
                panic!("new offer")
            };
            tx.append_transition_journal(&[row])?;
            Ok(handle)
        })
        .await?
        .value)
}

#[tokio::test]
async fn acceptance_also_reserves_retirement_and_cancellation_releases_both_promises() {
    for available in [5, 6] {
        let (_dir, mut store, id, _, cid) = fixture();
        let before = count(&store);
        store.limits.journal_events = before + available;
        let db = writer(&store);
        let accepted = admit(&store, &db, &id, &cid).await;
        if available == 5 {
            assert!(matches!(accepted, Err(d::Error::Busy)));
            assert_eq!(held(&store), 0);
            assert_eq!(db.counters().live_operations, 0);
            assert_eq!(count(&store), before);
            continue;
        }
        let handle = accepted.unwrap();
        assert_eq!(held(&store), 5);
        let rows = ["rt-cancel", "rt-left-1", "rt-left-2"].map(|tag| entry(tag, &id, &cid));
        db.write(move |tx| {
            tx.finish(handle, d::Outcome::Cancelled(None))?;
            tx.append_transition_journal(&rows)
        })
        .await
        .unwrap();
        assert_eq!(held(&store), 0);
        assert_eq!(count(&store), before + 4);
        assert!(fits_one(&store));
    }
}

#[tokio::test]
async fn a_finished_offer_keeps_only_its_exact_lifetime_until_retirement_commits() {
    for unknown in [false, true] {
        let (_dir, mut store, id, _, cid) = fixture();
        let before = count(&store);
        store.limits.journal_events = before + 7;
        let db = writer(&store);
        let handle = admit(&store, &db, &id, &cid).await.unwrap();
        assert_eq!(held(&store), 5);
        let extra = entry("rt-ordinary", &id, &cid);
        db.write(move |tx| {
            let (result, cost) = count_here(|| tx.append_transition_journal(&[extra]));
            result?;
            assert_eq!(cost.statements, 1, "one append while an offer is open");
            Ok(())
        })
        .await
        .unwrap();
        assert!(!fits_one(&store));
        let finish = ["rt-done", "rt-ready-1", "rt-ready-2"].map(|tag| entry(tag, &id, &cid));
        let original = db
            .write(move |tx| {
                let row = if unknown {
                    let (begun, _) = tx.begin_effect_kept(
                        &handle,
                        d::EffectIntent {
                            provider: d::Provider::DeviceSignal,
                            provider_ref: None,
                        },
                    )?;
                    tx.close_operation(
                        begun.op(),
                        d::OperationState::Committing,
                        begun.revision(),
                        d::Close::Unknown,
                    )?
                } else {
                    tx.finish(handle, d::Outcome::Succeeded(None))?
                };
                let rows = if unknown { &finish[..1] } else { &finish[..] };
                let (result, cost) = count_here(|| tx.append_transition_journal(rows));
                result?;
                assert_eq!(cost.statements, 1, "a held finish never rescans");
                Ok(row)
            })
            .await
            .unwrap()
            .value;
        assert_eq!(held(&store), 2);
        let mut foreign = original.clone();
        foreign.revision += 1;
        let bad = db.write(move |tx| tx.retiring_offer(&foreign, 2)).await;
        assert!(matches!(bad, Err(d::Error::Conflict(_))));
        let missing = original.clone();
        let bad = db.write(move |tx| tx.retiring_offer(&missing, 2)).await;
        assert!(matches!(bad, Err(d::Error::Conflict(_))));
        let rows = ["rt-release-1", "rt-release-2"].map(|tag| entry(tag, &id, &cid));
        let incomplete = original.clone();
        let short = rows[0].clone();
        let bad = db
            .write(move |tx| {
                tx.retiring_offer(&incomplete, 2)?;
                let _ = tx.append_transition_journal(&[short]);
                Ok(())
            })
            .await;
        assert!(matches!(bad, Err(d::Error::Conflict(_))));
        for rollback in [true, false] {
            assert_eq!(held(&store), 2);
            let row = original.clone();
            let rows = rows.clone();
            let result = db
                .write(move |tx| {
                    let (outcome, cost) = count_here(|| {
                        tx.retiring_offer(&row, rows.len())?;
                        tx.append_transition_journal(&rows)
                    });
                    outcome?;
                    assert_eq!(cost.statements, 1, "a held release never rescans");
                    if rollback {
                        return Err(d::Error::Invalid("rollback retirement"));
                    }
                    Ok(())
                })
                .await;
            if rollback {
                assert!(matches!(result, Err(d::Error::Invalid(_))));
            } else {
                result.unwrap();
            }
        }
        assert_eq!(held(&store), 0);
        assert_eq!(count(&store), before + if unknown { 5 } else { 7 });
        let retry = db.write(move |tx| tx.retiring_offer(&original, 2)).await;
        assert!(matches!(retry, Err(d::Error::Conflict(_))));
    }
}
