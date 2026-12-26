//! SQLite foreign keys cannot name a view, and persistent triggers cannot
//! see TEMP relations. Resolve participant, call and incoming credential
//! parents against their installed owners. Other keys stay in SQLite.
//! This is part of *fresh* initialization, never an upgrade program.
use super::{storage, Connection, Error, Result};
use std::collections::{BTreeMap, BTreeSet};

const BASE: &str = include_str!("../../../migrations/162_conversation_addresses.sql");
/// The journal append checks its own rows, so the table keeps only a guard.
const APPEND: &str = include_str!("../../../migrations/163_checks_in_the_journal_append.sql");
const VIEW: &str = "connect_current_participants_v161";

pub(crate) fn require_empty(c: &Connection) -> Result<()> {
    let version: u32 = c
        .query_row("PRAGMA main.user_version", [], |r| r.get(0))
        .map_err(storage)?;
    let used: bool = c
        .query_row("SELECT EXISTS(SELECT 1 FROM main.sqlite_schema)", [], |r| {
            r.get(0)
        })
        .map_err(storage)?;
    if c.is_autocommit() || version != 0 || used {
        return Err(Error::storage());
    }
    Ok(())
}

/// Operates only on the indicated compiled migration sources, before
/// SQLite parses their DDL. There is no table rebuild, DDL from a prior
/// installation, writable_schema, foreign_keys toggle or data copy.
pub(crate) fn declarations(source: &'static str) -> String {
    source
      .replace("    recipient TEXT NOT NULL REFERENCES identities(id),\n    conversation_id TEXT NOT NULL REFERENCES conversations(id),\n    kind TEXT NOT NULL,","    recipient TEXT NOT NULL,\n    conversation_id TEXT NOT NULL,\n    kind TEXT NOT NULL,")
      .replace(" id TEXT PRIMARY KEY, owner TEXT NOT NULL REFERENCES identities(id),\n peer TEXT NOT NULL REFERENCES identities(id), credential TEXT NOT NULL REFERENCES credentials(id),"," id TEXT PRIMARY KEY, owner TEXT NOT NULL,\n peer TEXT NOT NULL, credential TEXT NOT NULL,")
      .replace(" peer_credential TEXT REFERENCES credentials(id)\n"," peer_credential TEXT\n")
      .replace("actor TEXT NOT NULL REFERENCES identities(id),operation_id TEXT NOT NULL);","actor TEXT NOT NULL,operation_id TEXT NOT NULL);")
      .replace(" delivery_id TEXT NOT NULL REFERENCES context_deliveries(id),\n memory_kind"," delivery_id TEXT NOT NULL,\n memory_kind")
      .replace(",\n FOREIGN KEY(participant_id,conversation_id) REFERENCES participants(participant_id,conversation_id)","")
      .replace(",\n FOREIGN KEY(participant_id,identity_id,tenant_id) REFERENCES participants(participant_id,identity_id,tenant_id)","")
      .replace(" REFERENCES participants(participant_id)","")
      .replace("provider_call_id TEXT REFERENCES provider_session_voice(id)","provider_call_id TEXT")
      .replace("actor_credential_id TEXT NOT NULL REFERENCES credentials(id)","actor_credential_id TEXT NOT NULL")
      .replace("creator_identity TEXT REFERENCES identities(id)","creator_identity TEXT")
      .replace(" credential_id TEXT NOT NULL REFERENCES credentials(id),\n actor_id TEXT NOT NULL REFERENCES identities(id),\n destination TEXT NOT NULL,", " credential_id TEXT NOT NULL,\n actor_id TEXT NOT NULL,\n destination TEXT NOT NULL,")
      .replace(" credential_id TEXT REFERENCES credentials(id),\n wire_request_id TEXT,", " credential_id TEXT,\n wire_request_id TEXT,")
      .replace(" owner_id TEXT NOT NULL REFERENCES identities(id),\n PRIMARY KEY(kind,id), UNIQUE(kind,id,conversation_id)", " owner_id TEXT NOT NULL,\n PRIMARY KEY(kind,id), UNIQUE(kind,id,conversation_id)")
      .replace(" FOREIGN KEY(owner_id,tenant_id) REFERENCES identities(id,tenant_id),\n FOREIGN KEY(conversation_id,tenant_id)", " FOREIGN KEY(conversation_id,tenant_id)")
}

/// Preserve the original join, credential, role, active, epoch and tenant
/// predicates of each stored program. Do not change trigger targets.
pub(crate) fn bind_reads(sql: &str) -> String {
    let signed = sql
        .replace(
            "JOIN credential_signing_keys ",
            "JOIN issued_signing_bindings ",
        )
        .replace(
            "FROM credential_signing_keys ",
            "FROM issued_signing_bindings ",
        );
    let signed = signed
        .replace(
            "LEFT JOIN operations parent ON NEW.parent_kind='consultation'",
            "LEFT JOIN issued_consultation_parents parent ON NEW.parent_kind='consultation'",
        )
        .replace(
            "FROM native_consultation_legs",
            "FROM issued_native_consultation_legs",
        )
        .replace(
            "JOIN native_consultation_legs",
            "JOIN issued_native_consultation_legs",
        )
        .replace(
            "FROM sip_consultation_reservations",
            "FROM issued_sip_consultation_reservations",
        )
        .replace(
            "JOIN sip_consultation_reservations",
            "JOIN issued_sip_consultation_reservations",
        );
    let signed = if signed.starts_with("CREATE TRIGGER incoming_contact_delivery_binding ")
        && !signed.contains("connect_inbound_v161")
    {
        let legacy="EXISTS(SELECT 1 FROM provider_session_voice v WHERE v.id=NEW.provider_call_id AND v.direction='inbound' AND v.provider_id=r.provider_id AND v.ingress_id=json_extract(NEW.candidate_json,'$.view.route_id') AND json_extract(v.source_json,'$.request.conversation_id')=json_extract(NEW.candidate_json,'$.view.conversation_id'))";
        // The mandatory incoming actor trigger below proves the exact owner
        // for every delivery, including one without a hold.
        signed.replace(" AND EXISTS(SELECT 1 FROM credentials k WHERE k.id=NEW.actor_credential_id AND k.identity_id=r.owner_id)", "")
            .replace(legacy,&format!("({legacy} OR (json_extract(connect_inbound_v161(NEW.provider_call_id),'$.provider')=r.provider_id AND json_extract(connect_inbound_v161(NEW.provider_call_id),'$.route')=json_extract(NEW.candidate_json,'$.view.route_id') AND json_extract(connect_inbound_v161(NEW.provider_call_id),'$.room')=json_extract(NEW.candidate_json,'$.view.conversation_id')))"))
    } else {
        signed
    };
    // Journal readers join the recipient's identity and its source owner. An
    // identity issued by the installed owner has no row in main: ask the
    // directory, and read the rows only when no directory is installed.
    let signed = signed
        .replace(
            "\n JOIN identities i ON i.id=p.identity_id AND i.tenant_id=p.tenant_id AND i.revoked=0\n WHERE (j.message_id",
            &format!("\n WHERE {LIVE_READER} AND (j.message_id"),
        )
        .replace(
            "EXISTS(SELECT 1 FROM identities source_identity WHERE source_identity.id=source_owner AND source_identity.tenant_id=p.tenant_id)",
            "COALESCE(connect_journal_identity_v1(source_owner,p.tenant_id),(SELECT 1 FROM identities source_identity WHERE source_identity.id=source_owner AND source_identity.tenant_id=p.tenant_id),0)",
        )
        .replace(
            "FROM participants p JOIN identities i ON i.id=p.identity_id AND i.revoked=0 LEFT JOIN receipt_preferences pref ON pref.participant_id=p.participant_id AND pref.membership_epoch=p.membership_epoch\n WHERE ",
            &format!("FROM participants p LEFT JOIN receipt_preferences pref ON pref.participant_id=p.participant_id AND pref.membership_epoch=p.membership_epoch\n WHERE {LIVE_READER} AND "),
        );
    let sql = signed.as_str();
    let mut result = String::new();
    let mut remaining = sql;
    while let Some((prefix, rest)) = remaining.split_once("participants") {
        result.push_str(prefix);
        let token = result
            .trim_end()
            .split_ascii_whitespace()
            .next_back()
            .unwrap_or("");
        if matches!(token, "FROM" | "JOIN")
            && !rest.starts_with(|ch: char| ch.is_ascii_alphanumeric() || ch == '_')
        {
            result.push_str(VIEW);
        } else {
            result.push_str("participants");
        }
        remaining = rest;
    }
    result.push_str(remaining);
    result
}

const LIVE_READER: &str = "COALESCE(connect_identity_parent_v161(p.identity_id,p.tenant_id),(SELECT 1 FROM identities i WHERE i.id=p.identity_id AND i.tenant_id=p.tenant_id AND i.revoked=0),0)";
const PID: &str = "participant_id";
const ROOM: &str = "NEW.conversation_id";
const EPOCH: &str = "NEW.membership_epoch";
const ID: &str = "NEW.identity_id";
const OP: &str = "(SELECT conversation_id FROM operations WHERE record_id=NEW.operation_record_id)";
const CREDENTIAL: &str = "(SELECT identity_id FROM credentials WHERE id=NEW.credential_id)";
const ENDPOINT: &str = "(SELECT identity_id FROM endpoints WHERE id=NEW.endpoint_id)";
const NONE: &str = "NULL";

/// Each surviving participant FK, including both composite forms. Historical
/// facts can name a prior appearance. Live grants require an exact epoch.
/// Columns are table, participant, room, identity, epoch and history flag.
const LINKS: &[(&str, &str, &str, &str, &str, bool)] = &[
    (
        "messages",
        "sender_participant_id",
        ROOM,
        "NEW.sender",
        NONE,
        false,
    ),
    ("message_audiences", PID, ROOM, NONE, EPOCH, false),
    ("artifact_audiences", PID, ROOM, NONE, EPOCH, false),
    ("resource_audiences", PID, ROOM, NONE, EPOCH, true),
    ("history_share_items", PID, ROOM, NONE, EPOCH, false),
    ("connections", PID, NONE, ID, EPOCH, false),
    (
        "journal",
        "recipient_participant_id",
        ROOM,
        "NEW.recipient",
        "NEW.recipient_epoch",
        true,
    ),
    ("receipt_preferences", PID, NONE, NONE, EPOCH, false),
    ("operation_members", PID, OP, ID, EPOCH, false),
    (
        "operation_control_receipts",
        "actor_participant_id",
        OP,
        "(SELECT owner_id FROM operations WHERE record_id=NEW.operation_record_id)",
        "NEW.actor_membership_epoch",
        false,
    ),
    ("native_offer_operations", PID, OP, CREDENTIAL, EPOCH, false),
    (
        "native_stream_operations",
        PID,
        OP,
        CREDENTIAL,
        EPOCH,
        false,
    ),
    ("native_data_recipients", PID, OP, ID, EPOCH, false),
    (
        "native_consultation_joins",
        PID,
        OP,
        "(SELECT identity_id FROM credentials WHERE id=NEW.delegate_credential_id)",
        EPOCH,
        false,
    ),
    (
        "initial_telephone_operations",
        "target_participant_id",
        OP,
        ENDPOINT,
        "json_extract(NEW.source_json,'$.target.membership_epoch')",
        false,
    ),
    (
        "initial_telephone_receive_projections",
        PID,
        OP,
        NONE,
        EPOCH,
        true,
    ),
    (
        "provider_session_voice",
        "target_participant_id",
        "json_extract(NEW.source_json,'$.request.conversation_id')",
        ENDPOINT,
        "json_extract(NEW.source_json,'$.target.membership_epoch')",
        false,
    ),
    (
        "session_record_audiences",
        PID,
        "(SELECT conversation_id FROM session_record_intents WHERE uuid=NEW.uuid)",
        NONE,
        EPOCH,
        true,
    ),
    (
        "record_ready_audiences",
        PID,
        "(SELECT conversation_id FROM record_ready_facts WHERE uuid=NEW.uuid)",
        ID,
        EPOCH,
        true,
    ),
    (
        "native_connection_flow_facts",
        PID,
        ROOM,
        "(SELECT identity_id FROM connections WHERE id=NEW.connection_id)",
        EPOCH,
        true,
    ),
    (
        "sip_consultation_reservations",
        PID,
        OP,
        ENDPOINT,
        EPOCH,
        false,
    ),
    (
        "initial_telephone_private_acceptances",
        PID,
        OP,
        ENDPOINT,
        EPOCH,
        false,
    ),
];

/// Incoming SMS and voice share immutable account custody. A credential
/// issued after activation has no main.credentials row. Require a live,
/// same-owner grant at insertion and retain the old deletion restriction.
fn incoming_actors(definitions: &mut BTreeMap<String, String>) {
    let mut references = Vec::new();
    for table in [
        "incoming_contact_deliveries",
        "incoming_contact_audit",
        "incoming_contact_rejections",
    ] {
        let resource = if table == "incoming_contact_deliveries" {
            "NEW.resource_id"
        } else {
            "(SELECT resource_id FROM incoming_contact_holds WHERE id=NEW.hold_id)"
        };
        let name = format!("connect_parent_v161_{table}_actor");
        let sql = format!("CREATE TRIGGER {name} BEFORE INSERT ON {table}
            WHEN NOT EXISTS(SELECT 1 FROM incoming_contact_resources r
                JOIN identities i ON i.id=r.owner_id AND i.tenant_id=r.tenant_id AND i.revoked=0
                WHERE r.id={resource} AND r.owner_id=NEW.actor_identity_id)
            OR connect_withdrawn_v1(NEW.actor_identity_id,NEW.actor_credential_id)
            OR NOT EXISTS(
                WITH issued(value) AS MATERIALIZED (SELECT connect_issued_credential_v1(NEW.actor_credential_id))
                SELECT 1 FROM issued WHERE CASE WHEN value IS NULL THEN
                    EXISTS(SELECT 1 FROM credentials k WHERE k.id=NEW.actor_credential_id
                        AND k.identity_id=NEW.actor_identity_id AND k.revoked=0
                        AND k.issued_at<=NEW.created_at AND k.expires_at>NEW.created_at)
                ELSE json_extract(value,'$.id')=NEW.actor_credential_id
                    AND json_extract(value,'$.identity_id')=NEW.actor_identity_id
                    AND json_extract(value,'$.revoked')=0
                    AND json_extract(value,'$.issued_at')<=NEW.created_at
                    AND json_extract(value,'$.expires_at')>NEW.created_at END)
            BEGIN SELECT RAISE(ABORT,'incoming credential owner mismatch'); END");
        definitions.insert(name, sql);
        references.push(format!(
            "EXISTS(SELECT 1 FROM {table} WHERE actor_credential_id=OLD.id)"
        ));
    }
    let name = "connect_parent_v161_incoming_credential";
    let refs = references.join(" OR ");
    definitions.insert(name.into(),format!("CREATE TRIGGER {name} BEFORE DELETE ON credentials WHEN {refs} BEGIN SELECT RAISE(ABORT,'incoming credential still referenced'); END"));
}

/// SQL parent guards can see bootstrap rows and journal grants, never
/// resurrect a departed member or fall back from a withdrawn grant. The
/// caller supplies only fixed expressions from the trigger compiler.
pub(crate) fn sip_issuer(row: &str) -> String {
    format!(
        "NOT connect_withdrawn_v1({row}.actor_id,{row}.credential_id)
         AND EXISTS(
          WITH issued(value) AS MATERIALIZED (SELECT connect_issued_credential_v1({row}.credential_id))
          SELECT 1 FROM issued WHERE CASE WHEN value IS NULL THEN
              EXISTS(SELECT 1 FROM credentials k WHERE k.id={row}.credential_id
                  AND k.identity_id={row}.actor_id AND k.revoked=0
                  AND k.issued_at<={row}.created_at AND k.expires_at>{row}.created_at)
          ELSE json_extract(value,'$.id')={row}.credential_id
              AND json_extract(value,'$.identity_id')={row}.actor_id
              AND json_extract(value,'$.revoked')=0
              AND json_extract(value,'$.issued_at')<={row}.created_at
              AND json_extract(value,'$.expires_at')>{row}.created_at END)"
    )
}

fn media_parents(definitions: &mut BTreeMap<String, String>) {
    // The issuer of an end can differ from the dialer. Retain the exact
    // issuer for the final dispatch check and reject reassignment.
    let name = "connect_parent_v161_media_end_issuer";
    definitions.insert(name.into(), format!("CREATE TRIGGER {name} BEFORE INSERT ON media_end_intents
        WHEN NEW.credential_id IS NOT NULL AND NOT EXISTS(
          WITH issued(value) AS MATERIALIZED (SELECT connect_issued_credential_v1(NEW.credential_id))
          SELECT 1 FROM issued WHERE CASE WHEN value IS NULL THEN
              EXISTS(SELECT 1 FROM credentials k WHERE k.id=NEW.credential_id
                  AND NOT connect_withdrawn_v1(k.identity_id,k.id) AND k.revoked=0
                  AND k.issued_at<=unixepoch() AND k.expires_at>unixepoch())
          ELSE json_extract(value,'$.id')=NEW.credential_id
              AND NOT connect_withdrawn_v1(json_extract(value,'$.identity_id'),NEW.credential_id)
              AND json_extract(value,'$.revoked')=0
              AND json_extract(value,'$.issued_at')<=unixepoch()
              AND json_extract(value,'$.expires_at')>unixepoch() END)
        BEGIN SELECT RAISE(ABORT,'media end issuer missing'); END"));
    let name = "connect_parent_v161_sip_issuer";
    let valid = sip_issuer("NEW");
    definitions.insert(
        name.into(),
        format!(
            "CREATE TRIGGER {name} BEFORE INSERT ON sip_legs
        WHEN NOT ({valid})
        BEGIN SELECT RAISE(ABORT,'SIP actor and issuer mismatch'); END"
        ),
    );
    for (table, column, tenant) in [
        (
            "sip_legs",
            "actor_id",
            "(SELECT tenant_id FROM conversations WHERE id=NEW.conversation_id)",
        ),
        (
            "audience_resources",
            "owner_id",
            "(SELECT tenant_id FROM conversations WHERE id=NEW.conversation_id)",
        ),
    ] {
        let name = format!("connect_parent_v161_{table}_identity");
        definitions.insert(name.clone(),format!("CREATE TRIGGER {name} BEFORE INSERT ON {table}
            WHEN NOT COALESCE(connect_identity_parent_v161(NEW.{column},{tenant}),
                EXISTS(SELECT 1 FROM identities i WHERE i.id=NEW.{column} AND i.tenant_id={tenant} AND i.revoked=0))
            BEGIN SELECT RAISE(ABORT,'invalid identity parent'); END"));
    }
    // Standalone provisioning writes the receipt after revoking the
    // administrator. Only that completed, same-tenant self-revocation
    // describes a historical owner. It cannot create work or a grant.
    let name = "connect_parent_v161_operations_identity";
    definitions.insert(
        name.into(),
        format!(
            "CREATE TRIGGER {name} BEFORE INSERT ON operations
        WHEN NOT COALESCE(connect_identity_parent_v161(NEW.owner_id,NEW.tenant_id),
            EXISTS(SELECT 1 FROM identities i WHERE i.id=NEW.owner_id AND i.tenant_id=NEW.tenant_id
                AND (i.revoked=0 OR (
                    NEW.command_type='identity.revoke' AND NEW.ledger_version=0
                    AND NEW.state='completed' AND NEW.tombstoned=0 AND NEW.conversation_id IS NULL
                    AND json_extract(NEW.intent_json,'$.type')='revoke_identity'
                    AND json_extract(NEW.intent_json,'$.identity_id')=i.id
                    AND json_extract(NEW.intent_json,'$.expected_revision')=i.revision-1
                    AND json_extract(NEW.result_json,'$.kind')='identity'
                    AND json_extract(NEW.result_json,'$.identity_id')=i.id
                    AND json_type(NEW.result_json,'$.revoked')='true'
                    AND json_extract(NEW.result_json,'$.revision')=i.revision
                    AND NOT EXISTS(SELECT 1 FROM operations o
                        WHERE o.tenant_id=i.tenant_id AND o.owner_id=i.id
                          AND o.command_type='identity.revoke'
                          AND (o.digest=NEW.digest OR json_extract(o.intent_json,'$.identity_id')=i.id))))))
        BEGIN SELECT RAISE(ABORT,'invalid operation owner'); END"
        ),
    );
    // Operation ownership is already fixed by operation_intent_immutable.
    for (table, columns) in [
        (
            "sip_legs",
            "actor_id,credential_id,conversation_id,session_id",
        ),
        ("media_end_intents", "credential_id"),
        ("audience_resources", "owner_id,conversation_id"),
    ] {
        let name = format!("connect_parent_v161_{table}_fixed");
        let changed = columns
            .split(',')
            .map(|column| format!("NEW.{column} IS NOT OLD.{column}"))
            .collect::<Vec<_>>()
            .join(" OR ");
        definitions.insert(
            name.clone(),
            format!(
                "CREATE TRIGGER {name} BEFORE UPDATE OF {columns} ON {table}
            WHEN {changed} BEGIN SELECT RAISE(ABORT,'immutable media source'); END"
            ),
        );
    }
    for (table, columns, refs) in [
        ("identities", "id,tenant_id",
         "EXISTS(SELECT 1 FROM sip_legs WHERE actor_id=OLD.id) OR EXISTS(SELECT 1 FROM audience_resources WHERE owner_id=OLD.id) OR EXISTS(SELECT 1 FROM operations WHERE owner_id=OLD.id AND tenant_id=OLD.tenant_id)"),
        ("credentials", "id,identity_id",
         "EXISTS(SELECT 1 FROM sip_legs WHERE credential_id=OLD.id) OR EXISTS(SELECT 1 FROM media_end_intents WHERE credential_id=OLD.id)"),
    ] {
        let changed = columns.split(',').map(|column| format!("NEW.{column} IS NOT OLD.{column}")).collect::<Vec<_>>().join(" OR ");
        for (suffix, event, condition) in [
            ("delete", "DELETE".into(), "1".into()),
            ("move", format!("UPDATE OF {columns}"), changed),
        ] {
            let name = format!("connect_parent_v161_{table}_media_{suffix}");
            definitions.insert(name.clone(),format!("CREATE TRIGGER {name} BEFORE {event} ON {table}
                WHEN ({condition}) AND ({refs}) BEGIN SELECT RAISE(ABORT,'media parent still referenced'); END"));
        }
    }
}

fn programs() -> BTreeMap<String, String> {
    let mut definitions = BTreeMap::new();
    incoming_actors(&mut definitions);
    media_parents(&mut definitions);
    // SQLite cannot declare a foreign key to the runtime directory. Its
    // assignment is immutable, and a new room requires a live same-tenant
    // creator. Keep the parent restriction on deletion or reassignment.
    for (suffix, event) in [("insert", "INSERT"), ("tenant", "UPDATE OF tenant_id")] {
        let name = format!("connect_parent_v161_creator_{suffix}");
        definitions.insert(name.clone(),format!("CREATE TRIGGER {name} BEFORE {event} ON conversations
            WHEN NEW.creator_identity IS NOT NULL AND NOT COALESCE(
              connect_identity_parent_v161(NEW.creator_identity,NEW.tenant_id),
              EXISTS(SELECT 1 FROM identities i WHERE i.id=NEW.creator_identity AND i.tenant_id=NEW.tenant_id AND i.revoked=0))
            BEGIN SELECT RAISE(ABORT,'conversation creator missing'); END"));
    }
    for (suffix, event, changed) in [
        ("delete", "DELETE", "1"),
        (
            "move",
            "UPDATE OF id,tenant_id",
            "(NEW.id IS NOT OLD.id OR NEW.tenant_id IS NOT OLD.tenant_id)",
        ),
    ] {
        let name = format!("connect_parent_v161_creator_{suffix}");
        definitions.insert(
            name.clone(),
            format!(
                "CREATE TRIGGER {name} BEFORE {event} ON identities
           WHEN {changed} AND EXISTS(SELECT 1 FROM conversations WHERE creator_identity=OLD.id)
           BEGIN SELECT RAISE(ABORT,'conversation creator still referenced'); END"
            ),
        );
    }
    let mut references = Vec::new();
    for &(table, pid, room, identity, epoch, history) in LINKS {
        let mut invalid = Vec::<String>::new();
        let mut fallback=format!("p.participant_id=NEW.{pid} AND NOT connect_grant_covered(p.conversation_id,1,p.identity_id)");
        for (expr, column) in [
            (room, "conversation_id"),
            (identity, "identity_id"),
            (epoch, "membership_epoch"),
        ] {
            if expr == NONE {
                continue;
            }
            invalid.push(format!("{expr} IS NULL"));
            if column == "membership_epoch" && history {
                fallback.push_str(&format!(" AND {expr} BETWEEN 1 AND p.{column}"));
            } else {
                fallback.push_str(&format!(" AND p.{column}={expr}"));
            }
        }
        let mut fields = BTreeSet::from([pid]);
        for expr in [room, identity, epoch] {
            if let Some((_, tail)) = expr.split_once("NEW.") {
                fields.insert(
                    tail.split(|ch: char| !ch.is_ascii_alphanumeric() && ch != '_')
                        .next()
                        .unwrap(),
                );
            }
        }
        if table == "connections" {
            fields.extend(["tenant_id", "session_id", "replaces"]);
            // Preserve the original composite tenant binding even on rows
            // where the endpoint is replaced in this same statement.
            invalid.push("NOT EXISTS(SELECT 1 FROM identities i WHERE i.id=NEW.identity_id AND i.tenant_id=NEW.tenant_id)".into());
            // Replacements retain the direct (replaces,session_id,
            // participant_id) lineage FK even after the Session ends.
            invalid.push(format!("(NEW.replaces IS NULL AND NOT connect_connection_parent_v161(NEW.session_id,NEW.{pid},(SELECT conversation_id FROM participants WHERE participant_id=NEW.{pid})))"));
        }
        invalid.push(format!("NOT COALESCE(connect_participant_binding_v161(NEW.{pid},{room},{identity},{epoch},{}), EXISTS(SELECT 1 FROM participants p WHERE {fallback}))",u8::from(history)));
        let reject = invalid.join(" OR ");
        let columns = fields.into_iter().collect::<Vec<_>>().join(",");
        for (action, kind) in [
            ("insert", "INSERT".into()),
            ("update", format!("UPDATE OF {columns}")),
        ] {
            // `checked_rows!` in journal_append.rs states this check for new events.
            if table == "journal" && action == "insert" {
                continue;
            }
            let name = format!("connect_parent_v161_{table}_{action}");
            let sql=format!("CREATE TRIGGER {name} BEFORE {kind} ON {table} WHEN NEW.{pid} IS NOT NULL AND ({reject}) BEGIN SELECT RAISE(ABORT,'participant parent mismatch'); END");
            definitions.insert(name, sql);
        }
        references.push(format!(
            "EXISTS(SELECT 1 FROM {table} WHERE {pid}=OLD.participant_id)"
        ));
    }
    let name = "connect_parent_v161_referenced";
    let refs = references.join(" OR ");
    definitions.insert(name.into(),format!("CREATE TRIGGER {name} BEFORE DELETE ON participants WHEN {refs} BEGIN SELECT RAISE(ABORT,'participant parent still referenced'); END"));
    let name = "connect_parent_v161_incoming_call";
    definitions.insert(name.into(),format!("CREATE TRIGGER {name} BEFORE INSERT ON incoming_contact_deliveries WHEN NEW.provider_call_id IS NOT NULL AND (NEW.hold_id IS NULL OR (NOT EXISTS(SELECT 1 FROM provider_session_voice WHERE id=NEW.provider_call_id) AND connect_inbound_v161(NEW.provider_call_id) IS NULL)) BEGIN SELECT RAISE(ABORT,'missing incoming voice call'); END"));
    let name = "connect_parent_v161_owned";
    definitions.insert(name.into(),format!("CREATE TRIGGER {name} BEFORE INSERT ON participants WHEN connect_participant_binding_v161(NEW.participant_id,NULL,NULL,NULL,0) IS NOT NULL OR connect_grant_covered(NEW.conversation_id,1,NEW.identity_id) BEGIN SELECT RAISE(ABORT,'participant parent already installed'); END"));
    definitions
}

/// The lifetime and adoption predicates originally joined SQL effect
/// rows for both public and protected transports. For protected setup the
/// exact confirmed descriptor belongs to the writing transaction only.
/// A malformed SQL row must never be rescued by the protected branch.
fn replacement_guards() -> Result<BTreeMap<String, String>> {
    let start = "native_replacement_lifetime_binding";
    let transfer = "native_candidate_transfer_authority";
    let lifetime = include_str!("../../../migrations/057_native_replacement_lifetimes.sql")
        .split_once("CREATE TRIGGER native_replacement_lifetime_binding ")
        .and_then(|(_, s)| s.split_once(" END;"))
        .map(|(sql, _)| format!("CREATE TRIGGER {start} {sql} END"))
        .ok_or_else(Error::storage)?;
    let lifetime=bind_reads(&lifetime)
        .replace(" JOIN native_replacement_steps start ON", " LEFT JOIN native_replacement_steps start ON")
        .replace(" JOIN operation_effects start_effect ON"," LEFT JOIN operation_effects start_effect ON")
        .replace("start_effect.observation_json","(CASE WHEN start.operation_record_id IS NULL THEN connect_scoped_capture_v161(n.operation_record_id,'start') ELSE start_effect.observation_json END)");
    let adoption = include_str!("../../../migrations/114_native_candidate_adoption.sql")
        .split_once("CREATE VIEW native_candidate_transfer_authority AS")
        .and_then(|(_, s)| s.split_once(';'))
        .map(|(sql, _)| format!("CREATE VIEW {transfer} AS{sql}"))
        .ok_or_else(Error::storage)?;
    let allocation="(CASE WHEN allocated.operation_record_id IS NULL THEN connect_scoped_capture_v161(n.operation_record_id,'allocate') ELSE allocation.observation_json END)";
    let mut adoption = bind_reads(&adoption)
        .replace(
            " JOIN native_replacement_steps allocated ON",
            " LEFT JOIN native_replacement_steps allocated ON",
        )
        .replace(
            " AND allocated.phase='allocate' AND allocated.started=1",
            " AND allocated.phase='allocate'",
        )
        .replace(
            " JOIN operation_effects allocation ON",
            " LEFT JOIN operation_effects allocation ON allocated.started=1 AND",
        )
        .replace(
            "allocation.observation_json AS target_json",
            &format!("{allocation} AS target_json"),
        );
    adoption.push_str(&format!(" AND {allocation} IS NOT NULL"));
    if !lifetime.contains("connect_scoped_capture_v161")
        || !adoption.contains("LEFT JOIN operation_effects allocation ON allocated.started=1 AND")
    {
        return Err(Error::storage());
    }
    Ok(BTreeMap::from([
        (start.into(), lifetime),
        (transfer.into(), adoption),
    ]))
}

fn schema(c: &Connection) -> Result<Vec<(String, String, String)>> {
    let mut q=c.prepare("SELECT type,name,sql FROM main.sqlite_schema WHERE type IN ('view','trigger') AND sql IS NOT NULL ORDER BY rowid").map_err(storage)?;
    let rows = q
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
        .map_err(storage)?;
    rows.collect::<rusqlite::Result<_>>().map_err(storage)
}

pub(crate) fn install(c: &Connection) -> Result<()> {
    let version: u32 = c
        .query_row("PRAGMA main.user_version", [], |r| r.get(0))
        .map_err(storage)?;
    let populated: bool = c
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM identities UNION ALL SELECT 1 FROM conversations)",
            [],
            |r| r.get(0),
        )
        .map_err(storage)?;
    if c.is_autocommit() || version != 160 || populated {
        return Err(Error::storage());
    }
    // The transaction started on an empty database. Only its own earlier
    // compiled migrations have produced stored SQL at this point.
    let prior = schema(c)?;
    c.execute_batch(BASE).map_err(storage)?;
    for sql in crate::transitions::private_execution::links::views().values() {
        c.execute_batch(sql).map_err(storage)?;
    }
    let mut guards = replacement_guards()?;
    for (kind, name, sql) in prior {
        if name == "issued_signing_bindings" {
            continue;
        }
        let rebound = guards.remove(&name).unwrap_or_else(|| bind_reads(&sql));
        if rebound == sql {
            continue;
        }
        if !name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_') {
            return Err(Error::storage());
        }
        c.execute_batch(&format!("DROP {kind} main.\"{name}\"; {rebound}"))
            .map_err(storage)?;
    }
    if !guards.is_empty() {
        return Err(Error::storage());
    }
    for sql in programs().values() {
        c.execute_batch(sql).map_err(storage)?;
    }
    c.execute_batch(APPEND).map_err(storage)?;
    validate(c)
}

/// Never trust a version number alone, or attempt to repair a partially
/// installed schema on open. Check guards before writer enrollment.
pub(crate) fn validate(c: &Connection) -> Result<()> {
    let stale:bool=c.query_row("SELECT EXISTS(SELECT 1 FROM main.sqlite_schema t, pragma_foreign_key_list(t.name,'main') fk
        WHERE t.type='table' AND (fk.\"table\"='participants' OR
        (t.name='conversations' AND fk.\"from\"='creator_identity') OR
        (t.name='journal' AND fk.\"from\" IN('recipient','conversation_id')) OR
        (t.name='journal_context' AND fk.\"from\"='actor') OR
        (t.name='contact_pairings' AND fk.\"from\" IN('owner','peer','credential','peer_credential')) OR
        (t.name='sip_legs' AND fk.\"from\" IN('actor_id','credential_id')) OR
        (t.name='agent_observation_contracts' AND fk.\"from\"='delivery_id') OR
        (t.name='media_end_intents' AND fk.\"from\"='credential_id') OR
        (t.name IN('audience_resources','operations') AND fk.\"from\"='owner_id') OR
        (t.name IN('incoming_contact_deliveries','incoming_contact_audit','incoming_contact_rejections')
            AND fk.\"from\" IN('actor_credential_id','provider_call_id'))))",[],|r|r.get(0)).map_err(storage)?;
    if stale {
        return Err(Error::storage());
    }
    let mut expected = programs();
    let delivery = "incoming_contact_delivery_binding";
    let original = include_str!("../../../migrations/073_incoming_contact_routing.sql")
        .split_once("CREATE TRIGGER incoming_contact_delivery_binding ")
        .and_then(|(_, tail)| tail.split_once(" END;"))
        .map(|(body, _)| format!("CREATE TRIGGER {delivery} {body} END"))
        .ok_or_else(Error::storage)?;
    expected.insert(delivery.into(), bind_reads(&original));
    expected.extend(replacement_guards()?);
    expected.extend(crate::transitions::private_execution::links::views());
    expected.insert(
        "issued_signing_bindings".into(),
        crate::peer_credentials::bindings::VIEW_SQL.into(),
    );
    let start = BASE.find("CREATE VIEW ").ok_or_else(Error::storage)?;
    let view = BASE[start..].split_once(';').ok_or_else(Error::storage)?.0;
    expected.insert(VIEW.into(), view.into());
    for (_, name, sql) in schema(c)? {
        if let Some(definition) = expected.remove(&name) {
            if sql != definition {
                return Err(Error::storage());
            }
        } else if name.starts_with("connect_parent_v161_") || bind_reads(&sql) != sql {
            return Err(Error::storage());
        }
    }
    if !expected.is_empty() {
        return Err(Error::storage());
    }
    Ok(())
}

#[cfg(any(test, feature = "test-support"))]
impl crate::Store {
    /// Seed an existing room for restart tests that claim the journal only
    /// after importing membership. Live room creation always requires its owner.
    #[doc(hidden)]
    pub fn import_prior_room_for_test(&self, cid: &str, owner: &str, peer: &str) {
        assert!(
            !self.has_session_journal(),
            "import must precede installation"
        );
        seed_prior_room(self, cid, owner, Some((peer, 1)), false);
    }
}

/// A pre-installation import, never a live command. Exercise the same
/// coordinated writer and parent constraints as an actual stored room.
#[cfg(any(test, feature = "test-support"))]
pub(super) fn seed_prior_room(
    store: &crate::Store,
    cid: &str,
    alice: &str,
    other: Option<(&str, u64)>,
    with_message: bool,
) {
    use crate::{AuthorityMode, AuthorityScope};
    use rusqlite::params;
    let mut scopes = vec![
        AuthorityScope::conversation(cid, AuthorityMode::Write).unwrap(),
        AuthorityScope::identity(alice, AuthorityMode::Write).unwrap(),
    ];
    if let Some((bob, _)) = other {
        scopes.push(AuthorityScope::identity(bob, AuthorityMode::Write).unwrap());
    }
    let proof = store.try_acquire_authority(&scopes).unwrap();
    let mut c = store.connection_with_authority(&proof).unwrap();
    let tx = c.transaction().unwrap();
    tx.execute("INSERT INTO main.conversations(id,tenant_id,creator_identity,opened_at) VALUES(?1,'tnt_default',?2,?3)",params![cid,alice,crate::now()]).unwrap();
    for (who, epoch, role) in std::iter::once((alice, 1, "owner"))
        .chain(other.map(|(id, epoch)| (id, epoch, "participant")))
    {
        assert_eq!(tx.execute("INSERT INTO main.participants(conversation_id,identity_id,tenant_id,kind,role,membership_epoch)
            SELECT ?1,id,tenant_id,kind,?3,?4 FROM identities WHERE id=?2",params![cid,who,role,epoch]).unwrap(),1);
    }
    if with_message {
        assert_eq!(tx.execute("INSERT INTO main.messages(id,conversation_id,sender,body,sender_participant_id,accepted_at,audience_mode)
            SELECT 'source',?1,?2,'source',participant_id,?3,'explicit' FROM main.participants
            WHERE conversation_id=?1 AND identity_id=?2",params![cid,alice,crate::now()]).unwrap(),1);
    }
    tx.commit().unwrap();
}

#[cfg(test)]
mod tests {
    mod mixed_history;
    use super::*;
    use crate::Store;
    use connect_protocol::{conversations::CreateRequest, Limits, Operation, Outcome};

    #[test]
    fn prior_state_and_partial_installation_are_never_adopted() {
        let mut c = Connection::open_in_memory().unwrap();
        let tx = c.transaction().unwrap();
        require_empty(&tx).unwrap();
        tx.execute_batch("CREATE TABLE prior(id INTEGER); INSERT INTO prior VALUES(9)")
            .unwrap();
        assert!(require_empty(&tx).is_err());
        tx.execute_batch("PRAGMA user_version=160").unwrap();
        assert!(install(&tx).is_err());
        assert_eq!(
            tx.query_row("SELECT id FROM prior", [], |r| r.get::<_, u64>(0))
                .unwrap(),
            9
        );
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.sqlite3");
        drop(Store::initialize_owned_for_test(&path, Limits::default()).unwrap());
        let c = Connection::open(&path).unwrap();
        validate(&c).unwrap();
        c.execute_batch("DROP TRIGGER connect_parent_v161_connections_insert")
            .unwrap();
        assert!(validate(&c).is_err());
        drop(c);
        assert!(Store::open_owned_for_test(&path, Limits::default()).is_err());
        let c = Connection::open(&path).unwrap();
        c.execute_batch(&programs()["connect_parent_v161_connections_insert"])
            .unwrap();
        validate(&c).unwrap();
        c.execute_batch("DROP VIEW issued_signing_bindings; CREATE VIEW issued_signing_bindings AS SELECT credential_id,key_id FROM credential_signing_keys").unwrap();
        assert!(validate(&c).is_err());
    }

    #[test]
    fn stored_programs_resolve_exact_journal_appearances_without_participant_writes() {
        let dir = tempfile::tempdir().unwrap();
        let store =
            Store::initialize_owned_for_test(&dir.path().join("state.sqlite3"), Limits::default())
                .unwrap();
        let alice = store.create_identity("alice").unwrap().id;
        let bob = store.create_identity("bob").unwrap().id;
        let key = store
            .issue(&alice, crate::Scope::operator(), crate::now() + 600)
            .unwrap()
            .id;
        let _writer = crate::artifacts::bind_test_writer(&store, &[&alice, &bob]);
        let create = |name: &str| {
            let cmd = Operation::Create {
                request_id: name.into(),
                request: CreateRequest::persistent(vec![bob.clone()]),
            };
            let Outcome::Conversation(v) = store.execute(&key, &cmd).unwrap() else {
                panic!()
            };
            v
        };
        let first = create("room-a");
        let other = create("room-b");
        let pid = &first
            .participants
            .iter()
            .find(|m| m.identity_id == alice)
            .unwrap()
            .participant_id;
        let c = store.connection().unwrap();
        let lookup = |cid: &str, identity: &str, epoch: u64| {
            c.query_row(
                "SELECT connect_participant_binding_v161(?1,?2,?3,?4,0)",
                rusqlite::params![pid, cid, identity, epoch],
                |r| r.get::<_, bool>(0),
            )
            .unwrap()
        };
        assert!(lookup(&first.id, &alice, 1));
        assert!(!lookup(&first.id, &bob, 1));
        assert!(!lookup(&other.id, &alice, 1));
        assert!(!lookup(&first.id, &alice, 2));
        assert!(!lookup(&first.id, &alice, 0));
        let rows:(i64,i64)=c.query_row("SELECT
             (SELECT count(*) FROM main.participants WHERE participant_id=?1),
             (SELECT count(*) FROM main.connect_current_participants_v161 WHERE participant_id=?1 AND identity_id=?2 AND conversation_id=?3 AND membership_epoch=1 AND active=1)",
             rusqlite::params![pid,alice,first.id],|r|Ok((r.get(0)?,r.get(1)?))).unwrap();
        assert_eq!(rows, (0, 1));
    }

    struct Room {
        _dir: tempfile::TempDir,
        store: Store,
        alice: String,
        bob: String,
        key: String,
        cid: String,
    }
    impl Room {
        /// A Conversation whose members are SQL rows from before any journal.
        fn seeded(bob_epoch: u64) -> Self {
            let dir = tempfile::tempdir().unwrap();
            let store =
                Store::initialize(&dir.path().join("state.sqlite3"), Limits::default()).unwrap();
            let alice = store.create_identity("alice").unwrap().id;
            let bob = store.create_identity("bob").unwrap().id;
            let key = store
                .issue(&alice, crate::Scope::operator(), crate::now() + 600)
                .unwrap()
                .id;
            let cid = String::from("seeded");
            super::seed_prior_room(&store, &cid, &alice, Some((&bob, bob_epoch)), true);
            Self {
                _dir: dir,
                store,
                alice,
                bob,
                key,
                cid,
            }
        }
        fn member(&self, identity: &str) -> connect_protocol::membership::MemberView {
            self.store
                .membership_snapshot(&self.key, &self.cid)
                .unwrap()
                .participants
                .into_iter()
                .find(|m| m.identity_id == identity)
                .unwrap()
        }
        fn change(&self, id: &str, change: connect_protocol::membership::MembershipAction) {
            let revision = self
                .store
                .membership_snapshot(&self.key, &self.cid)
                .unwrap()
                .revision;
            self.store
                .execute_membership(
                    &self.key,
                    connect_protocol::membership::MembershipRequest {
                        operation_id: id.into(),
                        conversation_id: self.cid.clone(),
                        expected_revision: revision,
                        change,
                    },
                )
                .unwrap();
        }
        fn readmit_bob(&self) {
            use connect_protocol::membership::MembershipAction;
            let bob = self.member(&self.bob);
            self.change(
                "remove-bob",
                MembershipAction::Remove {
                    participant_id: bob.participant_id,
                    reason: None,
                },
            );
            self.change(
                "readmit-bob",
                MembershipAction::Add {
                    identity_id: self.bob.clone(),
                    kind: bob.kind,
                    role: bob.role,
                },
            );
        }
    }

    /// OPS-006, TX-012, TX-021. The readers ask the installed directory about
    /// the person at read time. A membership that is still active never keeps
    /// a revoked person's journal or receipts readable, and a person whom the
    /// directory does not know is not replaced by an unrevoked row.
    #[test]
    fn journal_and_receipt_readers_refuse_a_revoked_or_unknown_identity() {
        use crate::{
            journal_append::{append, JournalRow},
            AuthorityMode, AuthorityScope,
        };
        let r = Room::seeded(1);
        let peer = |id: &str| {
            let scope = crate::Scope::collaboration(vec!["*".into()]);
            r.store.issue(id, scope, crate::now() + 600).unwrap();
            r.member(id).participant_id
        };
        let bob = peer(&r.bob);
        {
            let held = r
                .store
                .try_acquire_authority(&[
                    AuthorityScope::conversation(&r.cid, AuthorityMode::Write).unwrap(),
                    AuthorityScope::identity(&r.alice, AuthorityMode::Write).unwrap(),
                    AuthorityScope::identity(&r.bob, AuthorityMode::Write).unwrap(),
                ])
                .unwrap();
            let mut c = r.store.connection_with_authority(&held).unwrap();
            let tx = c.transaction().unwrap();
            tx.execute(
                "INSERT INTO main.message_audiences(message_id,conversation_id,participant_id,membership_epoch,purpose)
                 SELECT 'source',conversation_id,participant_id,membership_epoch,'recipient'
                 FROM main.participants WHERE conversation_id=?1",
                [&r.cid],
            )
            .unwrap();
            let receipt = serde_json::json!({"receipt":{"message_id":"source","participant_id":bob,
                "membership_epoch":1,"channel":"native","delivery_id":"d","state":"delivered",
                "provenance":"test"}});
            for (id, who, data) in [
                ("own", &r.bob, serde_json::json!({})),
                ("plain", &r.alice, serde_json::json!({})),
                ("receipt", &r.alice, receipt),
            ] {
                append(
                    &tx,
                    JournalRow {
                        data_json: Some(data.to_string()),
                        ..JournalRow::new(id, who, &r.cid, "conversation_updated")
                    },
                )
                .unwrap();
            }
            tx.commit().unwrap();
        }
        let _writer = crate::artifacts::bind_test_writer(&r.store, &[&r.alice, &r.bob]);
        let visible = || {
            let c = r.store.connection().unwrap();
            let mut rows = c
                .prepare(
                    "SELECT id FROM visible_journal WHERE id IN ('own','plain','receipt')
                     ORDER BY sequence",
                )
                .unwrap();
            let rows = rows.query_map([], |r| r.get::<_, String>(0)).unwrap();
            rows.map(|id| id.unwrap()).collect::<Vec<_>>()
        };
        let live = |id: &str, tenant: &str| {
            let sql =
                format!("SELECT {LIVE_READER} FROM (SELECT ?1 AS identity_id,?2 AS tenant_id) p");
            let c = r.store.connection().unwrap();
            c.query_row(&sql, [id, tenant], |r| r.get::<_, bool>(0))
                .unwrap()
        };
        assert_eq!(visible(), ["own", "plain", "receipt"]);
        assert!(live(&r.bob, "tnt_default"));
        assert!(!live(&r.bob, "tnt_other"));
        assert!(!live("usr_nobody", "tnt_default"));

        // A full revocation also ends the memberships. Revoke only the
        // person, so that nothing but the identity check can refuse.
        let owner = r.store.require_runtime_owner().unwrap();
        owner
            .identities
            .get()
            .unwrap()
            .revoke_person_for_test(&r.bob);
        let active: bool = r
            .store
            .connection()
            .unwrap()
            .query_row(
                "SELECT active FROM main.connect_current_participants_v161 WHERE participant_id=?1",
                [&bob],
                |r| r.get(0),
            )
            .unwrap();
        assert!(active, "the identity check must be the one that refuses");
        // Bob's own row and the receipt about Bob go; Alice's stays.
        assert_eq!(visible(), ["plain"]);
        assert!(!live(&r.bob, "tnt_default"));
        assert!(live(&r.alice, "tnt_default"));
    }

    /// ALIGN-022/052. An imported address never follows a person into a
    /// later appearance. A new grant can restore only that named source.
    #[test]
    fn mounted_history_merges_imports_and_checks_live_grants_before_paging() {
        use crate::{AuthorityMode, AuthorityScope};
        use connect_protocol::{
            membership::{
                ContentKind, ContentRef, MembershipAction, MembershipOutcome, MembershipRequest,
            },
            messages::{HistoryQuery, MessageDraft},
        };
        let r = Room::seeded(1);
        let peer = r
            .store
            .issue(
                &r.bob,
                crate::Scope::collaboration(vec!["*".into()]),
                crate::now() + 600,
            )
            .unwrap()
            .id;
        {
            let held = r
                .store
                .try_acquire_authority(&[
                    AuthorityScope::conversation(&r.cid, AuthorityMode::Write).unwrap(),
                    AuthorityScope::identity(&r.alice, AuthorityMode::Write).unwrap(),
                    AuthorityScope::identity(&r.bob, AuthorityMode::Write).unwrap(),
                ])
                .unwrap();
            let mut c = r.store.connection_with_authority(&held).unwrap();
            let tx = c.transaction().unwrap();
            assert_eq!(tx.execute(
                "INSERT INTO main.message_audiences(message_id,conversation_id,participant_id,membership_epoch,purpose)
                 SELECT 'source',conversation_id,participant_id,membership_epoch,
                    CASE WHEN identity_id=?2 THEN 'sender' ELSE 'recipient' END
                 FROM main.participants WHERE conversation_id=?1",
                rusqlite::params![r.cid, r.alice],
            ).unwrap(), 2);
            tx.commit().unwrap();
        }
        let _writer = crate::artifacts::bind_test_writer(&r.store, &[&r.alice, &r.bob]);
        let send = |id: &str| {
            let mut message = MessageDraft::text_all(id);
            message.msg_id = Some(id.into());
            r.store
                .execute(
                    &r.key,
                    &Operation::Send {
                        request_id: format!("send-{id}"),
                        conversation_id: r.cid.clone(),
                        message,
                    },
                )
                .unwrap();
        };
        let page = |cursor: Option<String>, since: Option<&str>, limit| {
            let mut c = r.store.connection().unwrap();
            let actor = crate::identity::actor_from_connection(&c, &peer).unwrap();
            thread_local! { static SQL: std::cell::Cell<u32> = const { std::cell::Cell::new(0) }; }
            SQL.set(0);
            c.trace(Some(|_| SQL.set(SQL.get() + 1)));
            let result = crate::conversation_queries::history_query(
                &c,
                &actor,
                &r.cid,
                &HistoryQuery {
                    cursor,
                    since_msg_id: since.map(str::to_owned),
                    limit: Some(limit),
                    ..Default::default()
                },
                100,
            );
            c.trace(None);
            assert_eq!(
                SQL.get(),
                0,
                "mounted mixed history must use only runtime state"
            );
            result
        };
        let ids = |cursor, since, limit| {
            let Outcome::History { messages, next } = page(cursor, since, limit).unwrap() else {
                panic!("history")
            };
            (messages.into_iter().map(|m| m.id).collect::<Vec<_>>(), next)
        };
        send("current");
        let Outcome::History { messages, next } = page(None, None, 1).unwrap() else {
            panic!("history")
        };
        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0].id, "source");
        assert_eq!(messages[0].body, "source");
        assert_eq!(messages[0].sender, r.alice);
        assert_eq!(messages[0].audience.len(), 2);
        assert!(next.is_some());
        assert_eq!(ids(next, None, 1).0, ["current"]);
        assert_eq!(ids(None, Some("source"), 1).0, ["current"]);
        assert_eq!(ids(None, None, 2).0, ["source", "current"]);
        r.readmit_bob();
        let current = r.member(&r.bob);
        assert!(current.membership_epoch > 1);
        assert!(ids(None, None, 1).0.is_empty());
        assert!(matches!(page(None, Some("source"), 1),Err(e) if e.code=="forbidden"));
        send("new-epoch");
        assert_eq!(ids(None, None, 1).0, ["new-epoch"]);
        let grant = r
            .store
            .execute_membership(
                &r.key,
                MembershipRequest {
                    operation_id: "share-import".into(),
                    conversation_id: r.cid.clone(),
                    expected_revision: r
                        .store
                        .membership_snapshot(&r.key, &r.cid)
                        .unwrap()
                        .revision,
                    change: MembershipAction::ShareHistory {
                        resources: vec![ContentRef {
                            kind: ContentKind::Message,
                            id: "source".into(),
                        }],
                        participants: vec![current.participant_id],
                        provenance: "one source".into(),
                    },
                },
            )
            .unwrap();
        let MembershipOutcome::Sharing {
            sharing_id,
            active: true,
            ..
        } = grant
        else {
            panic!("grant")
        };
        assert_eq!(ids(None, None, 2).0, ["source", "new-epoch"]);
        assert_eq!(ids(None, Some("source"), 1).0, ["new-epoch"]);
        {
            let c = r.store.connection().unwrap();
            let actor = crate::identity::actor_from_connection(&c, &peer).unwrap();
            assert!(
                matches!(crate::audience::require_original(&c, &actor, &r.cid, ContentKind::Message, "source"),
                Err(e) if e.code == "forbidden")
            );
        }
        r.change(
            "revoke-import",
            MembershipAction::RevokeHistoryShare { sharing_id },
        );
        assert_eq!(ids(None, None, 1).0, ["new-epoch"]);
        assert!(matches!(page(None, Some("source"), 1),Err(e) if e.code=="forbidden"));
    }

    /// ALIGN-021 M-021a: once a journal grant covers an identity, its older
    /// SQL participant row is never read beside the journaled appearance.
    #[test]
    fn a_journaled_grant_replaces_the_older_sql_participant_in_the_view() {
        let r = Room::seeded(1);
        let _writer = crate::artifacts::bind_test_writer(&r.store, &[&r.alice, &r.bob]);
        let before = r.member(&r.bob);
        let epochs = |source: &str, identity: &str| -> Vec<u64> {
            r.store
                .connection()
                .unwrap()
                .prepare(&format!(
                    "SELECT membership_epoch FROM {source}
                     WHERE conversation_id=?1 AND identity_id=?2"
                ))
                .unwrap()
                .query_map([&r.cid, identity], |row| row.get(0))
                .unwrap()
                .collect::<rusqlite::Result<_>>()
                .unwrap()
        };
        assert_eq!(epochs(VIEW, &r.bob), [before.membership_epoch]);
        r.readmit_bob();
        let after = r.member(&r.bob);
        assert_ne!(after.membership_epoch, before.membership_epoch);
        // The old row is still stored, so only the view can hide it.
        assert_eq!(
            epochs("main.participants", &r.bob),
            [before.membership_epoch]
        );
        assert_eq!(epochs(VIEW, &r.bob), [after.membership_epoch]);
        // An identity without a journal grant keeps its one SQL row.
        assert_eq!(epochs(VIEW, &r.alice).len(), 1);
    }

    /// The append reads the membership of the moment it runs. An epoch that is
    /// refused now is accepted once the member has it, by the same statement.
    #[test]
    fn a_journal_append_checks_the_current_membership_each_time() {
        use crate::journal_append::{append_new, JournalRow};
        let r = Room::seeded(1);
        let _writer = crate::artifacts::bind_test_writer(&r.store, &[&r.alice, &r.bob]);
        let bob = r.member(&r.bob);
        let append = |complete: bool, epoch: u64| {
            let mut row = JournalRow::new(
                format!("{complete}-{epoch}"),
                &r.bob,
                &r.cid,
                "conversation_changed",
            );
            row.recipient_participant_id = Some(&bob.participant_id);
            row.recipient_epoch = Some(epoch);
            if complete {
                row.resource_revision = Some(1);
                row.source_json = Some(r#"{"kind":"probe","correlation_id":"probe"}"#.into());
                row.data_json = Some("{}".into());
            }
            let c = r.store.connection_for_local_mutation().unwrap();
            append_new(&c, &[row])
        };
        let next = bob.membership_epoch + 1;
        assert!(append(false, next).is_err() && append(true, next).is_err());
        r.readmit_bob();
        let now = r.member(&r.bob);
        assert_eq!(now.participant_id, bob.participant_id);
        assert_eq!(now.membership_epoch, next);
        assert_eq!(append(false, next).unwrap(), 1);
        assert_eq!(append(true, next).unwrap(), 1);
        assert!(append(false, next + 1).is_err() && append(true, next + 1).is_err());
    }

    /// ALIGN-021 M-021b: a message audience row names the participant's exact
    /// current epoch, whether SQL or the journal owns the membership.
    #[test]
    fn a_message_audience_row_requires_the_exact_participant_epoch() {
        for journaled in [false, true] {
            // Either epoch 2 was already present at import or the mounted
            // writer advanced the original SQL appearance by readmission.
            let r = Room::seeded(if journaled { 1 } else { 2 });
            let _writer = crate::artifacts::bind_test_writer(&r.store, &[&r.alice, &r.bob]);
            if journaled {
                r.readmit_bob();
            }
            let bob = r.member(&r.bob);
            assert!(bob.membership_epoch > 1);
            // The coordinated writer, so only the parent guard can refuse.
            let held = {
                let c = r.store.connection().unwrap();
                let scopes = crate::authority_admission::conversation_scopes(
                    &c,
                    &r.cid,
                    crate::AuthorityMode::Write,
                )
                .unwrap();
                drop(c);
                r.store.try_acquire_authority(&scopes).unwrap()
            };
            let mut c = r.store.connection_with_authority(&held).unwrap();
            let tx = c.transaction().unwrap();
            let insert = |epoch: u64| {
                tx.execute(
                    "INSERT INTO message_audiences(message_id,conversation_id,participant_id,membership_epoch,purpose)
                     VALUES('source',?1,?2,?3,'sender')",
                    rusqlite::params![r.cid, bob.participant_id, epoch],
                )
            };
            for stale in [bob.membership_epoch - 1, bob.membership_epoch + 1] {
                let refused = insert(stale).unwrap_err().to_string();
                assert!(
                    refused.contains("participant parent mismatch"),
                    "journaled={journaled} epoch={stale}: {refused}"
                );
            }
            assert_eq!(insert(bob.membership_epoch).unwrap(), 1);
        }
    }

    #[test]
    fn stored_reads_keep_the_credential_predicate_and_the_exact_epoch() {
        let original="SELECT p.participant_id FROM participants p JOIN credential_signing_keys k ON k.credential_id=NEW.credential_id WHERE p.membership_epoch=NEW.membership_epoch";
        assert_eq!(bind_reads(original),"SELECT p.participant_id FROM connect_current_participants_v161 p JOIN issued_signing_bindings k ON k.credential_id=NEW.credential_id WHERE p.membership_epoch=NEW.membership_epoch");
        assert_eq!(
            bind_reads("UPDATE participants SET active=0"),
            "UPDATE participants SET active=0"
        );
    }
}
