//! Database lineage at physical retirement and subsequent native publication.
use super::*;

fn insert_successor(
    db: &rusqlite::Connection,
    source: &str,
    candidate: &str,
    generation: i64,
) -> rusqlite::Result<usize> {
    db.execute(
        "INSERT INTO connections(id, session_id, participant_id, membership_epoch, identity_id,
             tenant_id, endpoint_id, generation, replaces, state)
         SELECT ?2,session_id,participant_id,membership_epoch,identity_id,tenant_id,endpoint_id,
             ?3,id,'preparing' FROM connections WHERE id=?1",
        rusqlite::params![source, candidate, generation],
    )
}

fn assert_lineage_error(result: rusqlite::Result<usize>) {
    let err = result.unwrap_err();
    assert_eq!(
        err.sqlite_error_code(),
        Some(rusqlite::ErrorCode::ConstraintViolation)
    );
    assert_eq!(
        err.to_string(),
        "invalid connection lineage generation",
        "a different constraint rejected the candidate"
    );
}

#[test]
fn unrecorded_successor_cannot_reuse_a_retired_phone_lifetime() {
    let (f, origin, sources, _, key) = setup_runtime(true);
    let (_, capture) = attempt(&f, &origin, &sources, &key);
    f.store
        .record_telephone_replacement_committed(&capture)
        .unwrap();
    let phone = f
        .store
        .project_telephone_replacement_committed(&capture)
        .unwrap();
    let sip = phone.snapshot();
    assert_eq!(sip.generation, 2);
    {
        let mut db = fixture_change(&f, &[]);
        let tx = db.transaction().unwrap();
        // The ordinary live generation comparison still accepts the next generation.
        assert_eq!(
            insert_successor(&tx, &sip.connection_id, "live-next", 3).unwrap(),
            1
        );
        assert_lineage_error(insert_successor(&tx, &sip.connection_id, "live-same", 2));
        // Moving the original native connection to the phone retired its physical
        // generation one. The existing native admission still witnesses that lineage.
        assert_eq!(
            insert_successor(&tx, sources[0].connection_id(), "native-next", 2).unwrap(),
            1
        );
        tx.rollback().unwrap();
    }
    f.store
        .settle_telephone_connection_cleanup(
            &phone,
            &Absent {
                id: sip.runtime_connection_id.clone(),
                generation: sip.generation,
            },
        )
        .unwrap();
    let mut db = fixture_change(&f, &[]);
    let tx = db.transaction().unwrap();
    let retired: (String, i64, i64, bool) = tx
        .query_row(
            "SELECT c.state,c.generation,l.generation,l.retired FROM connections c
         JOIN telephone_connection_lifetimes l ON l.connection_id=c.id WHERE c.id=?1",
            [&sip.connection_id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )
        .unwrap();
    assert_eq!(retired, ("retired".into(), 3, 2, true));
    assert_lineage_error(insert_successor(
        &tx,
        &sip.connection_id,
        "unrecorded-return",
        3,
    ));
    tx.rollback().unwrap();
}

// Isolate the production trigger from all other constraints so each negative
// identifies the specific lineage condition. The public server case separately
// supplies all of these records through a signed SIP-to-native return.
#[test]
fn retired_phone_requires_the_exact_captured_return() {
    let f = Fixture::new();
    let trigger: String = f.store.connection().unwrap().query_row(
        "SELECT sql FROM sqlite_schema WHERE type='trigger' AND name='connection_lineage_generation'",
        [], |r| r.get(0),
    ).unwrap();
    let mut db = rusqlite::Connection::open_in_memory().unwrap();
    db.execute(
        "ATTACH DATABASE ?1 AS migrated",
        [f.store.path().to_str().unwrap()],
    )
    .unwrap();
    for table in [
        "connections",
        "native_admission_sources",
        "operations",
        "native_replacements",
        "operation_effects",
        "native_replacement_steps",
        "telephone_connection_lifetimes",
    ] {
        db.execute_batch(&format!(
            "CREATE TABLE {table} AS SELECT * FROM migrated.{table} WHERE 0;"
        ))
        .unwrap();
    }
    db.execute_batch("DETACH DATABASE migrated").unwrap();
    db.execute_batch(&trigger).unwrap();
    db.execute_batch(
        "INSERT INTO connections(id,session_id,participant_id,membership_epoch,identity_id,
             tenant_id,endpoint_id,generation,state)
           VALUES ('phone','session','member',1,'identity','tenant','phone-endpoint',3,'retired');
         INSERT INTO telephone_connection_lifetimes(operation_record_id,connection_id,runtime_epoch,generation,retired)
           VALUES ('move-to-phone','phone','epoch',2,1);
         INSERT INTO operations(record_id,command_type,state,connection_id)
           VALUES ('return','connection.replace','preparing','phone');
         INSERT INTO native_replacements(operation_record_id,candidate_connection_id,candidate_runtime_id,
             generation,runtime_epoch,selection_json)
           VALUES ('return','native','target-runtime',3,'epoch',
              json_object('source',json_object('kind','telephone','operation_record_id','move-to-phone',
                 'snapshot',json_object('generation',2,'runtime_connection_id','phone-runtime'))));
         INSERT INTO operation_effects(id,operation_record_id,provider,state,observation_json)
           VALUES ('cut','return','native-replacement-commit','confirmed',
             json_object('source','phone-runtime','candidate','target-runtime','generation',3,'endpoint','native-endpoint'));
         INSERT INTO native_replacement_steps(operation_record_id,phase,effect_id,started,observation_json)
           SELECT 'return','commit','cut',1,json_object('movement',json(observation_json)) FROM operation_effects;"
    ).unwrap();
    let insert = |db: &rusqlite::Connection| {
        db.execute(
        "INSERT INTO connections(id,session_id,participant_id,membership_epoch,identity_id,
             tenant_id,endpoint_id,generation,replaces,state)
           VALUES ('native','session','member',1,'identity','tenant','native-endpoint',3,'phone','ready')",
        [],
    )
    };
    let tx = db.transaction().unwrap();
    assert_eq!(insert(&tx).unwrap(), 1);
    tx.rollback().unwrap();

    for change in [
        "UPDATE native_replacements SET candidate_connection_id='another-candidate'",
        "UPDATE native_replacements SET generation=4",
        "UPDATE operations SET connection_id='different-phone'",
        "UPDATE telephone_connection_lifetimes SET retired=0",
        "UPDATE telephone_connection_lifetimes SET operation_record_id='different-original'",
        "UPDATE telephone_connection_lifetimes SET generation=3",
        "UPDATE telephone_connection_lifetimes SET runtime_epoch='another-epoch'",
        "UPDATE native_replacements SET candidate_runtime_id='another-runtime'",
        "UPDATE native_replacements SET selection_json=json_set(selection_json,'$.source.snapshot.runtime_connection_id','another-phone-runtime')",
        "UPDATE connections SET membership_epoch=2",
        "UPDATE native_replacement_steps SET started=0",
        "UPDATE operation_effects SET state='submitted'",
        "UPDATE native_replacement_steps SET observation_json='{}'",
        "UPDATE operation_effects SET observation_json=json_set(observation_json,'$.endpoint','another-endpoint');
         UPDATE native_replacement_steps SET observation_json=json_object('movement',json((SELECT observation_json FROM operation_effects)))",
    ] {
        let tx = db.transaction().unwrap();
        tx.execute_batch(change).unwrap();
        assert_lineage_error(insert(&tx));
        tx.rollback().unwrap();
    }
}
