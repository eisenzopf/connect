use connect_durable::{
    session_journal::{Fact, Phase},
    Durable, Error,
};

/// A public subject may not occupy an installed writer's next phase.
/// Use the real address and keys so only the owner check can reject it.
pub async fn reject_foreign_followups(d: &Durable, base: i64, expected: i64) {
    let mut page = d
        .read(move |r| r.session_recovery(base, 8))
        .await
        .unwrap()
        .value;
    assert_eq!(page.len(), 1);
    let first = page.pop().unwrap();
    assert_eq!(first.fact.subject_kind, expected);
    assert!(matches!(first.fact.phase, Phase::Admission { .. }));
    let original_seq = first.seq;
    assert_eq!(original_seq, base + 1);
    for phase in [
        Phase::Observation { original_seq },
        Phase::Attempt { original_seq },
        Phase::Final { original_seq },
    ] {
        let forged = Fact {
            subject_kind: 7,
            revision: Some(2),
            phase,
            deliveries: vec![],
            body: vec![7],
            ..first.fact.clone()
        };
        let result = d.write(move |tx| tx.append_session_facts(&[forged])).await;
        assert!(matches!(
            result,
            Err(Error::Invalid(_) | Error::Conflict(_))
        ));
    }
    assert_eq!(
        d.read(move |r| r.session_recovery(base, 8))
            .await
            .unwrap()
            .value
            .len(),
        1
    );
}
