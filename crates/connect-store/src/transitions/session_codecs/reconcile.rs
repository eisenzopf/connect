//! Observe an original child without scheduling its submission again.
use super::*;

/// An unknown batch with only unresolved children needs no writer. Its
/// original may still settle later, including a captured refusal. Recover
/// a lagging parent too, even after its last unknown child was resolved.
pub(super) fn candidates(c: &Connection, limit: usize) -> Result<Vec<String>> {
    let mut q = c
        .prepare(
            "SELECT b.operation_record_id
             FROM session_codec_batches b JOIN operations o ON o.record_id=b.operation_record_id
             WHERE o.state IN ('accepted','preparing')
                OR (o.state='unknown' AND (
                    NOT EXISTS (SELECT 1 FROM session_codec_targets t
                                WHERE t.batch_record_id=b.operation_record_id AND t.state='unknown')
                    OR EXISTS (SELECT 1 FROM session_codec_targets t
                               LEFT JOIN operations child ON child.record_id=t.native_operation_record_id
                               WHERE t.batch_record_id=b.operation_record_id
                                 AND (t.state IN ('queued','preparing')
                                      OR (t.state='unknown' AND child.state IN ('completed','failed','cancelled'))))))
             ORDER BY CASE WHEN o.state='unknown' THEN 1 ELSE 0 END,o.rowid LIMIT ?1",
        )
        .map_err(|_| Error::storage())?;
    let ids = q
        .query_map([limit as u64], |r| r.get::<_, String>(0))
        .map_err(|_| Error::storage())?
        .collect::<rusqlite::Result<Vec<_>>>()
        .map_err(|_| Error::storage())?;
    Ok(ids)
}

/// Recheck the child inside the transaction. A sibling may have advanced
/// while this one remains uncertain. Do not rewrite the same uncertainty.
pub(super) fn observe_children(c: &Connection, batch: &str) -> Result<()> {
    c.execute(
        "UPDATE session_codec_targets AS t SET state=CASE
            WHEN child.state='completed' THEN
                CASE WHEN COALESCE(json_extract(child.result_json,'$.resources_changed'),1)=1
                     THEN 'updated' ELSE 'unchanged' END
            WHEN child.state IN ('failed','cancelled') THEN
                CASE WHEN (SELECT cancel_requested FROM operations WHERE record_id=?1)=1
                     THEN 'cancelled' ELSE 'refused' END
            ELSE 'unknown' END
         FROM operations AS child
         WHERE t.batch_record_id=?1 AND t.native_operation_record_id=child.record_id
           AND t.state IN ('preparing','unknown')
           AND (child.state IN ('completed','failed','cancelled')
                OR (t.state='preparing' AND child.state IN ('unknown','interrupted')))",
        [batch],
    )
    .map_err(|_| Error::storage())?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn one_late_result_must_not_rewrite_unresolved_siblings_or_hide_lagging_parent() {
        verify_late_sibling(false, "refused");
        verify_late_sibling(true, "cancelled");
    }

    fn verify_late_sibling(cancelled: bool, failed: &str) {
        let c = Connection::open_in_memory().unwrap();
        c.execute_batch(
            "CREATE TABLE operations(record_id TEXT PRIMARY KEY,state,result_json,cancel_requested);
             CREATE TABLE session_codec_batches(operation_record_id TEXT PRIMARY KEY);
             CREATE TABLE session_codec_targets(batch_record_id,native_operation_record_id,state);
             INSERT INTO session_codec_batches VALUES ('batch');
             INSERT INTO operations VALUES ('batch','unknown',NULL,0),('A','unknown',NULL,0),
                                           ('B','interrupted',NULL,0),('C','unknown',NULL,0);
             INSERT INTO session_codec_targets VALUES ('batch','A','unknown'),('batch','B','unknown'),
                                                      ('batch','C','unknown');
             CREATE TRIGGER no_repeat BEFORE UPDATE OF state ON session_codec_targets
             WHEN OLD.state=NEW.state BEGIN SELECT RAISE(ABORT,'unchanged'); END;",
        )
        .unwrap();
        c.execute(
            "UPDATE operations SET cancel_requested=?1 WHERE record_id='batch'",
            [cancelled],
        )
        .unwrap();
        assert!(candidates(&c, 1).unwrap().is_empty());
        c.execute_batch(
            r#"UPDATE operations SET state='failed' WHERE record_id='A';
               UPDATE operations SET state='completed',result_json='{"resources_changed":false}'
               WHERE record_id='B';"#,
        )
        .unwrap();
        assert_eq!(candidates(&c, 1).unwrap(), ["batch"]);
        observe_children(&c, "batch").unwrap();
        let states = || {
            c.query_row(
                "SELECT group_concat(state) FROM
                 (SELECT state FROM session_codec_targets ORDER BY native_operation_record_id)",
                [],
                |row| row.get::<_, String>(0),
            )
            .unwrap()
        };
        assert_eq!(states(), format!("{failed},unchanged,unknown"));
        assert!(candidates(&c, 1).unwrap().is_empty());
        c.execute(
            "UPDATE operations SET state='completed' WHERE record_id='C'",
            [],
        )
        .unwrap();
        assert_eq!(candidates(&c, 1).unwrap(), ["batch"]);
        observe_children(&c, "batch").unwrap();
        assert_eq!(states(), format!("{failed},unchanged,updated"));
        assert_eq!(candidates(&c, 1).unwrap(), ["batch"]);
        c.execute(
            "UPDATE operations SET state='completed' WHERE record_id='batch'",
            [],
        )
        .unwrap();
        assert!(candidates(&c, 1).unwrap().is_empty());
    }
}
