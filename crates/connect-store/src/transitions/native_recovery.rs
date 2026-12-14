//! Journal candidate reads for the remaining native recovery coordinator.

pub(super) const STREAMS: &str = "SELECT o.record_id
    FROM operations o JOIN native_stream_operations n ON n.operation_record_id=o.record_id
    WHERE o.state NOT IN ('completed','cancelled','failed','unknown')
      AND (o.expires_at<=?1 OR (n.effect_started=1 AND (n.attempt_runtime IS NOT ?2 OR o.lease_expires_at IS NULL OR o.lease_expires_at<=?1)))
    ORDER BY o.created_at,o.record_id LIMIT ?3";

pub(super) const BATCHES: &str = "SELECT b.operation_record_id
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
    ORDER BY CASE WHEN o.state='unknown' THEN 1 ELSE 0 END,o.rowid LIMIT ?1";

#[cfg(test)]
mod tests;
