-- A lifetime is an SQL row, sought by its connection, or a signed offer. One
-- shared view of both cannot be sought here and would scan every old row.
SELECT c.id
FROM current_native_connections c
WHERE c.session_id=?1 AND c.observed_runtime_id=?2 AND c.state IN ('ready','active')
  AND (EXISTS(
        SELECT 1 FROM main.native_connection_lifetimes l
        WHERE l.connection_id=c.id AND l.generation=c.generation
          AND l.runtime_epoch=?2 AND l.retired=0)
    OR (c.id,c.generation) IN (
        SELECT connect_native_field_v1(i.value,'connection'),
               connect_native_field_v1(i.value,'generation')
        FROM json_each(connect_native_ids_v1('life')) i
        WHERE connect_native_field_v1(i.value,'runtime')=?2
          AND connect_native_field_v1(i.value,'retired')=0))
