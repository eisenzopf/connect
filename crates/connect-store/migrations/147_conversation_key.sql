-- The conversation table created by 002 now declares a durable integer
-- primary key. Connect initializes only fresh schema and refuses an older
-- database before opening it. No in-place conversion of historical keys.
PRAGMA user_version=147;
