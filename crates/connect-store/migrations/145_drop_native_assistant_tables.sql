-- D6 commands C1/C2: assistant sessions and context updates are owned by the
-- Session runtime (live state) and connect-durable (operations, effects and
-- receipts). Their Store tables and the triggers that guarded them go
-- together. The rules those triggers enforced are the runtime's now
-- (connect-session-runtime assistant.rs, with counter-tests): a session binds
-- its accepted destination once; initialization precedes creation; an update
-- needs a delivered, live, unfenced instance and stops at 16; the provider
-- reference is captured once and must be fresh in every lane
-- (record_assistant_reference); the receipt selection is written once.
-- Pre-alpha: existing rows are dropped without migration.
DROP TRIGGER IF EXISTS native_assistant_initialization_binding;
DROP TRIGGER IF EXISTS native_assistant_initialization_retained;
DROP TRIGGER IF EXISTS native_assistant_initialization_identity;
DROP TRIGGER IF EXISTS native_assistant_update_binding;
DROP TRIGGER IF EXISTS native_assistant_update_identity;
DROP TRIGGER IF EXISTS native_assistant_update_retained;
DROP TRIGGER IF EXISTS native_assistant_update_selection;
DROP TRIGGER IF EXISTS native_assistant_update_custody;
DROP TRIGGER IF EXISTS native_assistant_provider_binding;
DROP TRIGGER IF EXISTS native_assistant_provider_immutable;
DROP TRIGGER IF EXISTS native_assistant_provider_retained;
DROP TRIGGER IF EXISTS native_assistant_delivery_selection;
DROP TRIGGER IF EXISTS native_assistant_delivery_custody;
DROP TABLE native_assistant_context_updates;
DROP TABLE native_assistant_initializations;
DROP TABLE native_assistant_providers;
PRAGMA user_version=145;
