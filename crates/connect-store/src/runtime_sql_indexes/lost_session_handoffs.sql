SELECT o.record_id, o.owner_id, o.conversation_id
FROM operations AS o INDEXED BY unreserved_session_handoffs
CROSS JOIN operation_observations AS b ON b.source = ?1 AND b.source_event_id = o.record_id
CROSS JOIN native_consultation_attempts AS n
    ON n.operation_record_id = json_extract(o.intent_json,'$.payload_extensions.consultation_record_id')
WHERE o.command_type = 'session.handoff' AND o.ledger_version = 1 AND o.state = 'accepted'
  AND o.worker_generation = 0 AND o.lease_owner IS NULL
  AND o.cancel_requested = 0 AND o.tombstoned = 0
  AND o.record_id > ?2 AND b.operation_record_id = o.record_id AND n.runtime_epoch <> ?3
ORDER BY o.record_id
LIMIT 32
