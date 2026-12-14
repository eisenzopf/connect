//! Journal candidate reads for the remaining native recovery coordinator.
//! SQLite preserves CROSS JOIN order. Start from the existing open-attempt
//! index, then read each matching operation by key.
//! A close is atomic with a terminal result or retained DTMF uncertainty,
//! neither of which can be selected by the stream recovery worker.

pub(super) const STREAMS: &str = "SELECT o.record_id
    FROM native_stream_operations n CROSS JOIN operations o ON n.operation_record_id=o.record_id
    WHERE n.closed=0 AND o.state NOT IN ('completed','cancelled','failed','unknown')
      AND (o.expires_at<=?1 OR (n.effect_started=1 AND (n.attempt_runtime IS NOT ?2 OR o.lease_expires_at IS NULL OR o.lease_expires_at<=?1)))
    ORDER BY o.created_at,o.record_id LIMIT ?3";

mod pending;

#[cfg(test)]
mod tests;
