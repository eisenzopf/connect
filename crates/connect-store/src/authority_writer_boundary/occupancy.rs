//! Translate each resulting Store row into the change in its outstanding
//! obligations. No SQL is issued inside the callback. The two savepoint
//! users save the same mark as operation notices.
use super::*;
use crate::session_control::ending::budget::occupancy::Delta;

const ACCOUNT: &str = "connect_occupancy_v1";
const BODY: &str = "connect_message_bytes_v1";

#[derive(Default)]
pub(super) struct Changes {
    pub(super) pending: Delta,
    proposed: bool,
}

impl Slot {
    fn debit(&mut self, delta: Delta) -> Result<()> {
        let Some(owner) = self.owner.as_ref() else {
            return Ok(());
        };
        if !self.active || self.failed || !owner.current() {
            return Err(Error::forbidden());
        }
        let pending = self.occupancy.pending.add(delta)?;
        owner.facts().session_budget().adjust(delta)?;
        self.occupancy.pending = pending;
        self.occupancy.proposed = false;
        Ok(())
    }

    pub(super) fn restore_debit(&mut self, mark: Delta) -> Result<()> {
        let delta = mark.add(-self.occupancy.pending)?;
        if delta != Delta::default() {
            self.debit(delta)?;
        }
        Ok(())
    }

    pub(super) fn propose_debit(&mut self) {
        self.occupancy.proposed = self.occupancy.pending != Delta::default();
        self.occupancy.pending = Delta::default();
    }

    pub(super) fn rollback_debit(&mut self) {
        let change = std::mem::take(&mut self.occupancy);
        let Some(owner) = &self.owner else { return };
        let book = owner.facts().session_budget();
        // A rollback immediately after commit_hook can be a veto or a new
        // empty transaction. Never spend the disputed credit until rebuild.
        if change.proposed || book.adjust(-change.pending).is_err() {
            book.invalidate_occupancy();
        }
    }
}

// Mirror the *obligations* of a live native command, including the separate
// cancellation receipt. Already addressed events cannot fund later cleanup.
fn operation(state: &str, ledger: bool, cancelled: bool, reserve: u64, stream: bool) -> Delta {
    if matches!(state, "completed" | "cancelled" | "failed") {
        return Delta::default();
    }
    let base = i128::from(ledger);
    let mut result = Delta {
        events: base,
        receipts: base,
        bytes: 0,
    };
    if reserve != 0 {
        let reserve = i128::from(reserve);
        result.events += if state == "unknown" {
            reserve
        } else {
            2 * reserve + 1
        };
        result.events += i128::from(!cancelled);
        result.receipts += i128::from(!cancelled);
    }
    if stream {
        result.events += match state {
            "accepted" => 3,
            "preparing" => 2,
            _ => 1,
        };
        result.events += 2 * i128::from(!cancelled);
        result.receipts += i128::from(!cancelled);
    }
    result
}

impl State {
    pub(crate) fn task_obligation(&self, change: i128) -> Result<()> {
        self.slot
            .lock()
            .map_err(|_| Error::storage())?
            .debit(Delta {
                events: change,
                receipts: change,
                bytes: 0,
            })
    }

    pub(super) fn register_occupancy(self: &Arc<Self>, c: &Connection) -> Result<()> {
        let owner = self.clone();
        c.create_scalar_function(ACCOUNT, 7, FunctionFlags::SQLITE_UTF8, move |args| {
            let sign: i64 = args.get(0)?;
            let events: u64 = args.get(1)?;
            let mut delta = match args.get::<Option<String>>(2)? {
                None => Delta {
                    events: events.into(),
                    receipts: i128::from(args.get::<bool>(3)?),
                    bytes: 0,
                },
                Some(state) => {
                    let mut change = operation(
                        &state,
                        args.get(3)?,
                        args.get(4)?,
                        args.get(5)?,
                        args.get(6)?,
                    );
                    // An operation always owns one receipt, even when terminal.
                    // A native child adds only its extra cancellation promise.
                    change.receipts += i128::from(events);
                    change
                }
            };
            if sign < 0 {
                delta = -delta;
            }
            if delta != Delta::default()
                && !owner
                    .slot
                    .lock()
                    .is_ok_and(|mut slot| slot.debit(delta).is_ok())
            {
                return Err(rusqlite::Error::UserFunctionError(Box::new(
                    std::io::Error::other("installation capacity unavailable"),
                )));
            }
            Ok(1_i64)
        })
        .map_err(|_| Error::storage())?;
        let owner = self.clone();
        c.create_scalar_function(BODY, 2, FunctionFlags::SQLITE_UTF8, move |args| {
            let sign: i64 = args.get(0)?;
            let bytes: u64 = args.get(1)?;
            let delta = Delta {
                bytes: i128::from(sign.signum()) * i128::from(bytes),
                ..Default::default()
            };
            if bytes != 0
                && !owner
                    .slot
                    .lock()
                    .is_ok_and(|mut slot| slot.debit(delta).is_ok())
            {
                return Err(rusqlite::Error::UserFunctionError(Box::new(
                    std::io::Error::other("installation capacity unavailable"),
                )));
            }
            Ok(1_i64)
        })
        .map_err(|_| Error::storage())
    }
}

/// The callbacks only debit Rust state. Indexed lookups for a native
/// operation use its exact record, never an installation-wide recount.
pub(crate) fn install(c: &Connection) -> Result<()> {
    let mut ddl = String::new();
    let mut observe = |table: &str, columns: &str, fields: &str| {
        for (verb, refs) in [
            ("INSERT", &[("NEW", 1)][..]),
            ("DELETE", &[("OLD", -1)][..]),
            ("UPDATE", &[("OLD", -1), ("NEW", 1)][..]),
        ] {
            let update = if verb == "UPDATE" {
                if columns.is_empty() {
                    continue;
                }
                format!(" OF {columns}")
            } else {
                String::new()
            };
            ddl.push_str(&format!(
                "CREATE TEMP TRIGGER IF NOT EXISTS connect_budget_{table}_{verb}
                 AFTER {verb}{update} ON main.{table} BEGIN "
            ));
            for &(row, sign) in refs {
                let expression = if table == "operations" && verb == "INSERT" {
                    // The child source cannot precede its operation.
                    "1,NEW.state,NEW.ledger_version=1,NEW.cancel_requested,0,0".to_owned()
                } else {
                    fields.replace('@', row)
                };
                ddl.push_str(&format!("SELECT {ACCOUNT}({sign},{expression});"));
            }
            ddl.push_str(" END;");
        }
    };
    for table in ["journal", "task_events"] {
        observe(table, "", "1,NULL,0,0,0,0");
    }
    observe("task_requests", "", "0,NULL,1,0,0,0");
    observe("tasks", "state",
        "@.state IN ('ready','running','waiting'),NULL,@.state IN ('ready','running','waiting'),0,0,0");
    for table in [
        "native_data_writes",
        "native_dtmf_recipients",
        "native_dtmf_gateways",
        "native_dtmf_established_gateways",
    ] {
        observe(table, "disposition", "@.disposition IS NULL,NULL,0,0,0,0");
    }
    // No child can predate its operation. When a native source is inserted
    // its own trigger transfers the additional promise to the live ledger.
    observe("operations", "ledger_version,state,cancel_requested",
        "1,@.state,@.ledger_version=1,@.cancel_requested,
         COALESCE((SELECT terminal_reserve FROM native_offer_operations WHERE operation_record_id=@.record_id),
                  (SELECT json_array_length(resources_json)+1 FROM native_replacement_lifetimes WHERE operation_record_id=@.record_id),0),
         EXISTS(SELECT 1 FROM native_stream_operations WHERE operation_record_id=@.record_id)");
    for (table, reserve, stream) in [
        ("native_offer_operations", "@.terminal_reserve", 0),
        (
            "native_replacement_lifetimes",
            "json_array_length(@.resources_json)+1",
            0,
        ),
        ("native_stream_operations", "0", 1),
    ] {
        observe(
            table,
            "",
            &format!(
                "0,(SELECT state FROM operations WHERE record_id=@.operation_record_id),0,
             (SELECT cancel_requested FROM operations WHERE record_id=@.operation_record_id),
             {reserve},{stream}"
            ),
        );
    }
    observe("native_connection_lifetimes", "retired",
        "CASE WHEN @.retired=1 THEN 0 ELSE COALESCE(
            (SELECT terminal_reserve FROM native_offer_operations WHERE operation_record_id=@.operation_record_id),
            (SELECT json_array_length(resources_json)+1 FROM native_replacement_lifetimes WHERE operation_record_id=@.operation_record_id)
         ) END,NULL,0,0,0,0");
    // Measure a body exactly as the bootstrap fold does.
    let size = |row: &str| format!("length(CAST({row}.body AS BLOB))");
    for (verb, changes) in [
        ("INSERT", &[("NEW", 1)][..]),
        ("DELETE", &[("OLD", -1)][..]),
        ("UPDATE OF body", &[("OLD", -1), ("NEW", 1)][..]),
    ] {
        let name = &verb[..6];
        ddl.push_str(&format!(
            "CREATE TEMP TRIGGER IF NOT EXISTS connect_budget_messages_{name}
             AFTER {verb} ON main.messages BEGIN "
        ));
        for &(row, sign) in changes {
            ddl.push_str(&format!("SELECT {BODY}({sign},{});", size(row)));
        }
        ddl.push_str(" END;");
    }
    c.execute_batch(&ddl).map_err(|_| Error::storage())
}
