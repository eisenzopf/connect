#![allow(clippy::unwrap_used)]
use super::*;
use Change::*;

fn target() -> Target {
    Target {
        owner: "owner".into(),
        runtime: "first".into(),
        conversation: "room".into(),
        session: "voice".into(),
        credential: "key".into(),
        connection: "link".into(),
        generation: 2,
        participant: "speaker".into(),
        epoch: 9,
        delegate: "assistant".into(),
        endpoint: "device".into(),
        endpoint_json: "{}".into(),
        initialization: false,
        ready_record: Some("original".into()),
        ready_sequence: 5,
        audience: vec![
            ("assistant".into(), "speaker".into(), 9),
            ("owner".into(), "participant".into(), 2),
        ],
    }
}
fn prepare(target: Target, child: bool) -> Change {
    prepare_for(target, child, vec![4, 3])
}
fn prepare_for(target: Target, child: bool, principals: Vec<i64>) -> Change {
    let seed = Seed {
        target,
        operation: if child { "update" } else { "start" }.into(),
        attempt: "attempt".into(),
        expires: 200,
        selection:
            serde_json::json!({"conversation_id":"room","watermark":42,"items":[],"omitted":0})
                .to_string(),
        watermark: 42,
        parent: child.then(|| "original".into()),
    };
    Prepare {
        admission: Box::new(Admission {
            seed,
            principals,
            anchor: 12,
        }),
    }
}
fn apply(rows: &mut Rows, id: &str, runtime: &str, change: Change) -> Result<Option<bool>> {
    let old = rows.by_id.get(id);
    let version = old.map_or(1, |r| r.version + 1);
    let d = Decision {
        installation: "fixture".into(),
        seq: version + if id == "original" { 0 } else { 20 },
        id: id.into(),
        version,
        at: 100 + version,
        runtime: runtime.into(),
        tenant: 1,
        actor: 3,
        room: 2,
        previous: old.map(|r| r.digest),
        change,
    };
    let Some((mut next, event)) = rows.apply(&d)? else {
        return Ok(None);
    };
    next.digest = Sha256::digest(serde_json::to_vec(&d).unwrap()).into();
    rows.publish(next, d.seq, d.at, event);
    Ok(Some(event))
}
fn original(rows: &mut Rows, change: Change) -> Result<Option<bool>> {
    apply(rows, "original", "first", change)
}

#[test]
fn interrupted_creation_holds_the_exact_provider_and_never_admits_a_second_call() {
    let mut rows = Rows::default();
    assert_eq!(
        original(&mut rows, prepare(target(), false)).unwrap(),
        Some(true)
    );
    assert_eq!(
        original(&mut rows, Create { until: 120 }).unwrap(),
        Some(false)
    );
    assert!(original(&mut rows, Create { until: 121 }).is_err());
    assert_eq!(original(&mut rows, Interrupt).unwrap(), None);
    assert_eq!(
        apply(&mut rows, "original", "restart", Interrupt).unwrap(),
        Some(true)
    );
    assert_eq!(
        apply(&mut rows, "original", "restart", Interrupt).unwrap(),
        None
    );
    assert!(apply(&mut rows, "original", "restart", Create { until: 140 }).is_err());
    let r = &rows.by_id["original"];
    assert_eq!(r.state(), "uncertain");
    assert!(r.held());
    assert_eq!(
        r.deliveries()
            .unwrap()
            .iter()
            .map(|d| (d.recipient_k, d.membership_epoch))
            .collect::<Vec<_>>(),
        vec![(3, Some(2)), (4, Some(9))]
    );
    assert!(rows.deadlines.is_empty());
    assert_eq!(rows.notices.len(), 2);
}

#[test]
fn exact_initialization_and_child_export_use_the_frozen_attempt_and_only_closed_releases() {
    let mut rows = Rows::default();
    let mut t = target();
    t.initialization = true;
    original(&mut rows, prepare(t.clone(), false)).unwrap();
    original(&mut rows, Create { until: 140 }).unwrap();
    let created = || Created {
        reference: "provider".into(),
    };
    original(&mut rows, created()).unwrap();
    assert_eq!(original(&mut rows, created()).unwrap(), None);
    assert_eq!(rows.by_id["original"].exporting, Some(140));
    assert!(original(
        &mut rows,
        Delivered {
            reference: "substitute".into()
        }
    )
    .is_err());
    original(
        &mut rows,
        Delivered {
            reference: "provider".into(),
        },
    )
    .unwrap();
    let mut crossed = t.clone();
    crossed.generation += 1;
    assert!(apply(&mut rows, "child", "first", prepare(crossed, true)).is_err());
    apply(&mut rows, "child", "first", prepare(t, true)).unwrap();
    let export = || Export {
        reference: "provider".into(),
        until: 141,
    };
    apply(&mut rows, "child", "first", export()).unwrap();
    assert!(apply(&mut rows, "child", "first", export()).is_err());
    apply(&mut rows, "child", "restart", Interrupt).unwrap();
    assert_eq!(rows.by_id["child"].state(), "uncertain");
    let end = || End {
        reference: "provider".into(),
        until: 142,
    };
    original(&mut rows, end()).unwrap();
    assert!(original(&mut rows, end()).is_err());
    assert!(rows.by_id["original"].held());
    assert!(original(
        &mut rows,
        Closed {
            reference: "other".into()
        }
    )
    .is_err());
    original(
        &mut rows,
        Closed {
            reference: "provider".into(),
        },
    )
    .unwrap();
    assert!(!rows.by_id["original"].held());
    assert!(rows.pending.is_empty());
}

/// Both ways an end becomes unknown: the end exchange was lost, or its
/// deadline passed. The exact confirmation then settles it once.
#[test]
fn a_late_exact_confirmation_settles_an_unknown_end_and_nothing_reopens() {
    for by_deadline in [false, true] {
        let mut rows = Rows::default();
        let provider = || String::from("provider");
        let closed = |reference: &str| Closed {
            reference: reference.into(),
        };
        let unknown = || EndUnknown {
            reference: provider(),
        };
        original(&mut rows, prepare(target(), false)).unwrap();
        original(&mut rows, Create { until: 120 }).unwrap();
        original(
            &mut rows,
            Created {
                reference: provider(),
            },
        )
        .unwrap();
        // Nothing was asked to end, so nothing can have ended.
        assert!(original(&mut rows, closed("provider")).is_err());
        original(
            &mut rows,
            End {
                reference: provider(),
                until: 105,
            },
        )
        .unwrap();
        let lost = if by_deadline { Interrupt } else { unknown() };
        assert_eq!(original(&mut rows, lost).unwrap(), Some(true));
        let before = rows.by_id["original"].clone();
        assert!(before.end_unknown && before.held());
        assert!(original(&mut rows, closed("other")).is_err());
        assert!(apply(&mut rows, "original", "restart", closed("provider")).is_err());

        assert_eq!(original(&mut rows, closed("provider")).unwrap(), Some(true));
        let after = rows.by_id["original"].clone();
        assert!(after.closed && !after.end_unknown);
        let kept = |r: &Row| {
            (
                (r.creating, r.created, r.reference.clone(), r.exporting),
                (r.delivered, r.rejected, r.uncertain, r.problem.clone()),
                r.ending,
            )
        };
        assert_eq!(kept(&before), kept(&after));
        assert!(!after.held() && !after.live());

        assert_eq!(original(&mut rows, closed("provider")).unwrap(), None);
        assert!(original(&mut rows, unknown()).is_err());
        assert_eq!(original(&mut rows, Interrupt).unwrap(), None);
        assert!(original(
            &mut rows,
            End {
                reference: provider(),
                until: 140
            }
        )
        .is_err());
        assert!(rows.pending.is_empty() && rows.deadlines.is_empty());
    }
}

#[test]
fn definitive_non_submission_releases_without_accepting_a_later_success() {
    let mut rows = Rows::default();
    original(&mut rows, prepare(target(), false)).unwrap();
    original(&mut rows, Create { until: 120 }).unwrap();
    let rejection = || Reject {
        reference: None,
        export: false,
        problem: "incomplete".into(),
    };
    original(&mut rows, rejection()).unwrap();
    assert_eq!(original(&mut rows, rejection()).unwrap(), None);
    assert!(original(
        &mut rows,
        Created {
            reference: "provider".into()
        }
    )
    .is_err());
    assert!(!rows.by_id["original"].held());
}

#[test]
fn imported_sequence_gaps_and_both_operation_names_survive_without_provider_authority() {
    let c = Connection::open_in_memory().unwrap();
    c.execute_batch(
        "CREATE TABLE context_deliveries(sequence INTEGER);
        INSERT INTO context_deliveries VALUES(2),(12);
        CREATE TABLE native_assistant_providers(owner_id TEXT,operation_id TEXT);
        CREATE TABLE native_assistant_context_updates(owner_id TEXT,operation_id TEXT);
        INSERT INTO native_assistant_providers VALUES('owner','start');
        INSERT INTO native_assistant_context_updates VALUES('owner','update');",
    )
    .unwrap();
    let mut rows = Rows::default();
    assert_eq!(import_prior(&c, &mut rows).unwrap(), 12);
    assert!(rows.by_id.is_empty() && rows.references.is_empty() && rows.pending.is_empty());
    for operation in ["start", "update"] {
        let mut change = prepare(target(), false);
        let Prepare { admission } = &mut change else {
            unreachable!()
        };
        admission.seed.operation = operation.into();
        assert_eq!(original(&mut rows, change).unwrap_err().code, "conflict");
    }
    assert!(rows.anchors.is_empty());
    c.execute_batch("INSERT INTO native_assistant_context_updates VALUES('owner','start')")
        .unwrap();
    assert!(import_prior(&c, &mut Rows::default()).is_err());
}

#[test]
fn an_update_names_the_same_listeners_or_fewer_and_never_others() {
    let mut rows = Rows::default();
    let mut t = target();
    let listener = |name: &str, epoch| (name.to_owned(), format!("{name}-participant"), epoch);
    t.audience
        .extend([listener("third", 4), listener("fourth", 6)]);
    original(&mut rows, prepare_for(t.clone(), false, vec![4, 3, 8, 9])).unwrap();
    let provider = || String::from("provider");
    original(&mut rows, Create { until: 120 }).unwrap();
    original(
        &mut rows,
        Created {
            reference: provider(),
        },
    )
    .unwrap();
    original(
        &mut rows,
        Export {
            reference: provider(),
            until: 130,
        },
    )
    .unwrap();
    original(
        &mut rows,
        Delivered {
            reference: provider(),
        },
    )
    .unwrap();
    let present = |rest: &[(String, String, u64)]| Target {
        audience: [&t.audience[..2], rest].concat(),
        ..t.clone()
    };
    let (third, fourth) = (listener("third", 4), listener("fourth", 6));
    for (what, rest, principals) in [
        ("somebody new", vec![listener("new", 1)], vec![4, 3, 10]),
        (
            "somebody new in place of a listener",
            vec![third.clone(), listener("new", 1)],
            vec![4, 3, 8, 9],
        ),
        (
            "somebody who came back",
            vec![listener("third", 5)],
            vec![4, 3, 8],
        ),
        (
            "another person's receipt",
            vec![third.clone()],
            vec![4, 3, 9],
        ),
        ("a missing receipt", vec![third.clone()], vec![4, 3]),
        ("an extra receipt", vec![third.clone()], vec![4, 3, 8, 9]),
    ] {
        let update = prepare_for(present(&rest), true, principals);
        assert!(
            apply(&mut rows, "child", "first", update).is_err(),
            "accepted {what}"
        );
    }
    let mut other = present(std::slice::from_ref(&fourth));
    other.session = "elsewhere".into();
    let update = prepare_for(other, true, vec![4, 3, 9]);
    assert!(apply(&mut rows, "child", "first", update).is_err());

    let update = prepare_for(present(&[fourth]), true, vec![4, 3, 9]);
    apply(&mut rows, "child", "first", update).unwrap();
    let receipts = rows.by_id["child"].deliveries().unwrap();
    assert_eq!(
        receipts.iter().map(|d| d.recipient_k).collect::<Vec<_>>(),
        vec![3, 4, 9]
    );
}
