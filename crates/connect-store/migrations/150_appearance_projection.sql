-- The append is the only authority for a connected appearance. fact_k is an
-- explicit integer key so that VACUUM cannot reorder two facts for one epoch.
CREATE INDEX appearance_latest ON session_participant_facts(
 session_id,participant_id,membership_epoch,fact_k DESC
);
CREATE INDEX participant_sessions ON session_participants(
 participant_id,membership_epoch,session_id
);
CREATE VIEW session_connected_presence AS
 SELECT sp.session_id,sp.participant_id,sp.membership_epoch,
 CASE f.kind WHEN 'session_participant_joined' THEN 'joined' ELSE 'left' END AS state,
 f.fact_id
 FROM session_participants sp JOIN session_participant_facts f ON f.fact_k=(
   SELECT newest.fact_k FROM session_participant_facts newest
   WHERE newest.session_id=sp.session_id AND newest.participant_id=sp.participant_id
     AND newest.membership_epoch=sp.membership_epoch
   ORDER BY newest.fact_k DESC LIMIT 1
 );
PRAGMA user_version=150;
