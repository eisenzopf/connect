CREATE TABLE session_participant_facts (
 fact_k INTEGER PRIMARY KEY,
 fact_id TEXT NOT NULL UNIQUE,
 conversation_id TEXT NOT NULL REFERENCES conversations(id),
 session_id TEXT NOT NULL REFERENCES sessions(id),
 participant_id TEXT NOT NULL,
 membership_epoch INTEGER NOT NULL CHECK(membership_epoch>0),
 kind TEXT NOT NULL CHECK(kind IN ('session_participant_joined','session_participant_left')),
 fact_json TEXT NOT NULL CHECK(json_valid(fact_json) AND length(CAST(fact_json AS BLOB))<=65536),
 audience_json TEXT NOT NULL CHECK(json_valid(audience_json)),
 FOREIGN KEY(session_id,conversation_id) REFERENCES sessions(id,conversation_id),
 FOREIGN KEY(session_id,participant_id,membership_epoch)
 REFERENCES session_participants(session_id,participant_id,membership_epoch),
 CHECK(json_extract(fact_json,'$.kind') IS kind AND json_extract(fact_json,'$.data.fact_id') IS fact_id
 AND json_extract(fact_json,'$.data.session.id') IS session_id
 AND json_extract(fact_json,'$.data.session.conversation_id') IS conversation_id
 AND json_type(fact_json,'$.data.membership_epoch') IS 'integer'
 AND json_extract(fact_json,'$.data.membership_epoch') IS membership_epoch
 AND CASE kind WHEN 'session_participant_joined' THEN json_extract(fact_json,'$.data.participant.participant_id')
               ELSE json_extract(fact_json,'$.data.participant_id') END IS participant_id)
);
CREATE TRIGGER session_participant_fact_immutable BEFORE UPDATE ON session_participant_facts
 BEGIN SELECT RAISE(ABORT,'original participant fact is immutable'); END;
CREATE TRIGGER session_participant_fact_reserved BEFORE DELETE ON session_participant_facts
 BEGIN SELECT RAISE(ABORT,'original participant fact remains reserved'); END;
CREATE TABLE session_lifecycle_hints (
 sequence INTEGER PRIMARY KEY AUTOINCREMENT,
 kind TEXT NOT NULL,
 fact_id TEXT NOT NULL,
 conversation_id TEXT NOT NULL,
 session_id TEXT NOT NULL,
 UNIQUE(kind,fact_id)
);
CREATE TRIGGER session_start_hint AFTER INSERT ON session_started_facts BEGIN
 INSERT INTO session_lifecycle_hints(kind,fact_id,conversation_id,session_id)
 VALUES('session_started',NEW.session_id,NEW.conversation_id,NEW.session_id);
END;
CREATE TRIGGER session_participant_hint AFTER INSERT ON session_participant_facts BEGIN
 INSERT INTO session_lifecycle_hints(kind,fact_id,conversation_id,session_id)
 VALUES(NEW.kind,NEW.fact_id,NEW.conversation_id,NEW.session_id);
END;
PRAGMA user_version=94;
