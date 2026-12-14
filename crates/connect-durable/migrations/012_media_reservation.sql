-- The same immutable source slot is used by disjoint command types.
-- BLOB affinity preserves existing video bytes and binds a selection
-- operation key as INTEGER without coercing a text lookalike.
ALTER TABLE durable_operations RENAME COLUMN video_reservation TO media_reservation;
