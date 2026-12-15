//! The fixture chooses its own Conversation discriminator. All three codecs
//! and the close decision are the same ones used by the installation.
use super::*;
use close_journal::{Cut, Ordered};
use connect_protocol::events::{JournalData, SessionJoinedParticipant, SessionParticipantJoined};

const AT: i64 = 1_765_432_100_050;

fn historical(cut: Cut) -> Result<Directory, Refusal> {
    assert_eq!(
        (cut.tenant_k, cut.conversation_k, cut.sequence, cut.revision),
        (9, 11, 6, 0)
    );
    Arc::try_unwrap(room()).map_err(|_| Refusal::Unavailable)
}

fn joined(w: &Writer) -> Fact {
    let actor = member(1);
    let event = JournalData::SessionParticipantJoined(SessionParticipantJoined {
        fact_id: "first-appearance".into(),
        session: w.views.session("call").unwrap(),
        membership_epoch: actor.epoch,
        participant: SessionJoinedParticipant {
            participant_id: actor.participant.clone(),
            identity_id: actor.identity.clone(),
            kind: actor.kind.clone(),
            role: actor.role.clone(),
            display_name: "Caller".into(),
            joined_at: AT / 1000,
        },
        via_connection: "device".into(),
    });
    let published: delivery::Published = serde_json::from_value(json!({
        "members": [actor], "terminal": false, "data": event,
    }))
    .unwrap();
    published.seal([9, 11, 101], 1, AT).unwrap()
}

async fn append(w: &Writer, fact: Fact) -> i64 {
    w.journal
        .write(move |tx| tx.append_session_facts(&[fact]))
        .await
        .unwrap()
        .value[0]
}

async fn reopen(path: &std::path::Path) -> (Writer, Ordered) {
    let mut w = writer(path);
    let (catalog, mut index) = Catalog::load_registered(&w.journal, subject(), 3)
        .await
        .unwrap();
    w.catalog = Arc::new(catalog);
    w.views.seed(&w.catalog);
    let directory = room();
    for (sid, key) in [("call", 101), ("second", 102)] {
        index
            .recover_session(
                &w,
                directory.clone(),
                SessionId::new(sid).unwrap(),
                key,
                || true,
            )
            .await
            .unwrap();
    }
    (w, index)
}

#[tokio::test]
async fn ordered_close_requires_two_verified_ends_and_the_original_directory() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("mixed.sqlite");
    let w = writer(&path);
    let d = room();
    let mut children = Vec::new();
    for (sid, key) in [("call", 101), ("second", 102)] {
        for (actor, initial, mut request) in [
            (1, true, req(&format!("open-{sid}"), None, invite(&["id2"]))),
            (2, false, req(&format!("accept-{sid}"), Some(0), accept())),
        ] {
            request.session_id = sid.into();
            let mut proof = admission(&d, actor, initial);
            proof.session_k = key;
            w.execute(proof, request, || true, |_, _| {}).await.unwrap();
        }
        children.push(Child {
            session: SessionId::new(sid).unwrap(),
            generation: key as u64,
            operation: OriginalId::new(format!("end-{sid}")).unwrap(),
        });
    }
    assert_eq!(append(&w, joined(&w)).await, 5);
    let roster = w.directory_sessions(&d).unwrap();
    let checkpoint = Checkpoint {
        subject: subject(),
        original: &d,
        owned: &roster,
    };
    let scope = checkpoint.scope("id1", "close-two", &options()).unwrap();
    let Close::Reserve(ticket) = d
        .owner
        .lock()
        .unwrap()
        .start_close(scope, Some(0), true, children.clone(), 3)
        .unwrap()
    else {
        panic!("missing reservation")
    };
    let reservation = checkpoint.first(&ticket, options(), AT).unwrap();
    let sequence = append(&w, reservation).await;
    assert_eq!(sequence, 6);
    d.owner
        .lock()
        .unwrap()
        .observe_close(&ticket, Observation::Admitted(sequence))
        .unwrap();
    assert!(Catalog::load(&w.journal).await.is_err());
    assert!(Catalog::load_registered(&w.journal, subject(), 2)
        .await
        .is_err());
    let (_, missing) = Catalog::load_registered(&w.journal, subject(), 3)
        .await
        .unwrap();
    assert!(matches!(
        missing.restore(historical, AT).await,
        Err(Refusal::Unavailable)
    ));

    // Release in the opposite order from hydration. Only journal order is
    // admissible in the final receipt, even when subjects are read separately.
    let mut ends = Vec::new();
    for child in children.iter().rev() {
        let mut proof = admission(&d, 1, false);
        proof.session_k = child.generation as i64;
        proof.closing = Some(ticket.clone());
        proof.record_retention = Some(Default::default());
        let mut request = end();
        request.session_id = child.session.as_str().into();
        request.operation_id = child.operation.as_str().into();
        let Outcome::Applied { seq, .. } =
            w.execute(proof, request, || true, |_, _| {}).await.unwrap()
        else {
            panic!("missing child release")
        };
        ends.push(seq);
        d.owner
            .lock()
            .unwrap()
            .observe_close(
                &ticket,
                Observation::Joined {
                    child: child.clone(),
                    release_sequence: seq,
                },
            )
            .unwrap();
    }
    drop(w);
    let (cold, index) = reopen(&path).await;
    assert!(matches!(
        index.restore(|_| Err(Refusal::StaleEpoch), AT).await,
        Err(Refusal::StaleEpoch)
    ));
    drop(cold);
    let (cold, index) = reopen(&path).await;
    let mut groups = index.restore(historical, AT).await.unwrap();
    assert_eq!(groups.len(), 1);
    let staged = groups.pop().unwrap();
    assert!(matches!(staged.recovery, Recovery::Finalize(_)));
    assert!(staged.directory.owner.lock().unwrap().is_fenced());
    let final_fact = staged.finalize.unwrap();
    let body: serde_json::Value = serde_json::from_slice(&final_fact.body).unwrap();
    assert_eq!(body["joined"], json!(ends));
    assert_eq!(final_fact.deliveries.len(), 4);
    let terminal = append(&cold, final_fact).await;
    drop(cold);
    let (_writer, index) = reopen(&path).await;
    let restored = index.restore(historical, AT).await.unwrap().pop().unwrap();
    assert!(
        matches!(restored.recovery, Recovery::Closed { revision: 1, sequence } if sequence == terminal)
    );
    assert!(restored.finalize.is_none());
}

#[tokio::test]
async fn registration_never_accepts_an_unrecognized_or_crossed_subject() {
    for kind in [0, -1, SUBJECT_SESSION, delivery::SUBJECT_LIFECYCLE] {
        assert!(Subject::register(kind).is_err());
    }
    let tmp = tempfile::tempdir().unwrap();
    for kind in [SUBJECT, SUBJECT_SESSION, delivery::SUBJECT_LIFECYCLE, 999] {
        let w = writer(&tmp.path().join(format!("bad-{kind}.sqlite")));
        first(&w, &room()).await;
        let mut forged = joined(&w);
        forged.subject_kind = kind;
        forged.deliveries.clear();
        append(&w, forged).await;
        assert!(Catalog::load(&w.journal).await.is_err());
        assert!(Catalog::load_registered(&w.journal, subject(), 2)
            .await
            .is_err());
    }
}
