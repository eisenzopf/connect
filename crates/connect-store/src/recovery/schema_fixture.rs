//! Gate 6 snapshot / constraint fixture. Only these fixed mutations on
//! fixture IDs are available under test-support. No raw connection or
//! authority is exported.
use crate::{AuthorityMode, AuthorityScope, Store};

#[derive(Clone, Copy, Debug)]
pub enum SchemaStep {
    Seed,
    RebindParticipant,
    ChangeEpochWithoutRemoval,
    OutOfRangeRevision,
    UnknownWithResult,
    StolenConnection,
    StaleReceipt,
    StaleReplacement,
    ChangeVerification,
    ChangeProviderRef,
    ChangeObservation,
    ChangeAudience,
    ChangeFence,
    ChangeReceipt,
    SetPreferences,
    Remove,
    RejoinWithoutEpoch,
    Rejoin,
    IncrementSnapshotPairing,
    RestoreSnapshotPairing,
    ChangeSnapshotManifest,
}

impl Store {
    pub fn apply_schema_fixture_for_test(&self, step: SchemaStep) -> rusqlite::Result<()> {
        let write = AuthorityMode::Write;
        let authority = self
            .try_acquire_authority(&[
                AuthorityScope::identity("id_alice", write).expect("alice"),
                AuthorityScope::identity("id_bob", write).expect("bob"),
                AuthorityScope::conversation("conv_one", write).expect("conversation"),
            ])
            .expect("fixture authority");
        let mut c = self
            .connection_with_authority(&authority)
            .expect("fixture unit");
        let tx = c.transaction()?;
        let statement = match step {
            SchemaStep::Seed => "INSERT INTO identities(id,alias,capabilities) VALUES('id_alice','alice','[]'),('id_bob','bob','[]');
         INSERT INTO conversations(id) VALUES('conv_one');
         INSERT INTO participants(conversation_id,identity_id,participant_id,role)
          VALUES('conv_one','id_alice','part_alice','agent'),('conv_one','id_bob','part_bob','customer');
         INSERT INTO devices(id,identity_id,tenant_id,kind,platform) VALUES('dev_alice','id_alice','tnt_default','browser','fixture');
         INSERT INTO endpoints(id,identity_id,tenant_id,device_id,transport,address,capabilities_json,verification_state,verification_evidence,verified_at)
          VALUES('ep_alice','id_alice','tnt_default','dev_alice','webrtc','private-endpoint-address','{}','verified','proof_one',100);
         INSERT INTO sessions(id,conversation_id,initiator_id,participant_id,state,media,created_at,updated_at)
          VALUES('sess_one','conv_one','id_alice','id_bob','active','[\"audio\"]',100,100);
         INSERT INTO session_participants VALUES('sess_one','conv_one','tnt_default','part_alice',1,'agent','present');
         INSERT INTO connections(id,session_id,participant_id,membership_epoch,identity_id,tenant_id,endpoint_id,generation,state,observed_runtime_id,observed_at,readiness_json)
          VALUES('conn_retained','sess_one','part_alice',1,'id_alice','tnt_default','ep_alice',3,'active','old_runtime',100,'{}');
         INSERT INTO messages(id,conversation_id,sender,body,sender_participant_id,audience_mode) VALUES('msg_private','conv_one','id_alice','private content','part_alice','explicit');
         INSERT INTO message_audiences VALUES('msg_private','conv_one','part_alice',1,'sender'),('msg_private','conv_one','part_bob',1,'recipient');
         INSERT INTO operations(record_id,tenant_id,owner_id,operation_id,digest,command_type,conversation_id,session_id,connection_id,intent_json,state,created_at,updated_at)
          VALUES('opr_one','tnt_default','id_alice','op_one','aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa','connection.replace','conv_one','sess_one','conn_retained','{}','unknown',100,100);
         INSERT INTO operation_resources VALUES('opr_one','tnt_default','session','sess_one',1);
         INSERT INTO operation_effects(id,operation_record_id,provider,correlation_key,idempotency_mode,state,attempt,provider_ref,observation_json) VALUES('effect_one','opr_one','fixture','correlation_one','none','unknown',1,'provider_reference',NULL);
         INSERT INTO operation_observations VALUES('observation_one','opr_one','fixture','event_one','bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb','id_alice','{}',100);",
            SchemaStep::RebindParticipant => "UPDATE participants SET identity_id='id_bob' WHERE participant_id='part_alice'",
            SchemaStep::ChangeEpochWithoutRemoval => "UPDATE participants SET membership_epoch=2 WHERE participant_id='part_alice'",
            SchemaStep::OutOfRangeRevision => "UPDATE conversations SET revision=9007199254740992",
            SchemaStep::UnknownWithResult => "UPDATE operations SET result_json='{\"completed\":true}' WHERE state='unknown'",
            SchemaStep::StolenConnection => "INSERT INTO connections(id,session_id,participant_id,membership_epoch,identity_id,tenant_id,endpoint_id,generation,state) VALUES('conn_stolen','sess_one','part_alice',1,'id_bob','tnt_default','ep_alice',1,'preparing')",
            SchemaStep::StaleReceipt => "INSERT INTO message_receipts(message_id,participant_id,membership_epoch,channel,delivery_id,kind,provenance,observed_at) VALUES('msg_private','part_alice',2,'native','part_alice','read','client_reported',100)",
            SchemaStep::StaleReplacement => "INSERT INTO connections(id,session_id,participant_id,membership_epoch,identity_id,tenant_id,endpoint_id,generation,state,replaces) VALUES('conn_stale','sess_one','part_alice',1,'id_alice','tnt_default','ep_alice',2,'preparing','conn_retained')",
            SchemaStep::ChangeVerification => "UPDATE endpoints SET verification_evidence='changed-private-proof'",
            SchemaStep::ChangeProviderRef => "UPDATE operation_effects SET provider_ref='changed-provider-reference'",
            SchemaStep::ChangeObservation => "UPDATE operation_observations SET data_json='{\"changed\":true}'",
            SchemaStep::ChangeAudience => "UPDATE message_audiences SET purpose='sender' WHERE participant_id='part_bob'",
            SchemaStep::ChangeFence => "UPDATE operation_resources SET fencing_generation=2",
            SchemaStep::ChangeReceipt => "UPDATE message_receipts SET observed_at=observed_at+1",
            SchemaStep::SetPreferences => "INSERT INTO receipt_preferences VALUES('part_bob',1,1,1)",
            SchemaStep::Remove => "UPDATE participants SET active=0 WHERE participant_id='part_bob'",
            SchemaStep::RejoinWithoutEpoch => "UPDATE participants SET active=1 WHERE participant_id='part_bob'",
            SchemaStep::Rejoin => "UPDATE participants SET active=1,membership_epoch=2 WHERE participant_id='part_bob'",
            SchemaStep::IncrementSnapshotPairing => "UPDATE contact_pairings SET attempts=1 WHERE attempts=0 AND state='pending' AND (SELECT count(*) FROM contact_pairings)=1",
            SchemaStep::RestoreSnapshotPairing => "UPDATE contact_pairings SET attempts=0 WHERE attempts=1 AND state='pending' AND (SELECT count(*) FROM contact_pairings)=1",
            SchemaStep::ChangeSnapshotManifest => "UPDATE connector_manifests SET manifest='{}' WHERE name='snapshot-fixture'",
        };
        tx.execute_batch(statement)?;
        tx.commit()
    }
}
