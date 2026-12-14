-- One optional immutable setup fact on the original acceptance. SQL never
-- inspects it. The operation source decoder checks its version and bounds.
ALTER TABLE durable_operations ADD COLUMN video_reservation BLOB;
