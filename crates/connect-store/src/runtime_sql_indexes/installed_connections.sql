SELECT c.id
FROM connections c
JOIN native_connection_lifetimes l
  ON l.connection_id=c.id AND l.generation=c.generation
 AND l.runtime_epoch=c.observed_runtime_id AND l.retired=0
WHERE c.session_id=?1 AND c.observed_runtime_id=?2 AND c.state IN ('ready','active')
