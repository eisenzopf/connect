//! The only writer of `durable_call_records`: one row written when a call is
//! answered and updated once when it ends. A running call writes nothing.
use crate::check::{self, storage};
use crate::operations::OperationLink;
use crate::worker::{Reads, Tx};
use crate::{Error, Result};
use rusqlite::{params, Connection, OptionalExtension, Row};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Direction {
    Inbound,
    Outbound,
}

impl Direction {
    fn as_str(self) -> &'static str {
        match self {
            Self::Inbound => "inbound",
            Self::Outbound => "outbound",
        }
    }
    fn parse(text: &str) -> rusqlite::Result<Self> {
        match text {
            "inbound" => Ok(Self::Inbound),
            "outbound" => Ok(Self::Outbound),
            _ => Err(rusqlite::Error::InvalidQuery),
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct CallAnswered<'a> {
    pub call_id: &'a str,
    pub tenant_id: &'a str,
    pub conversation_id: &'a str,
    pub session_id: Option<&'a str>,
    pub operation: Option<&'a OperationLink>,
    pub direction: Direction,
    pub from_uri: &'a str,
    pub to_uri: &'a str,
    /// Milliseconds since the Unix epoch.
    pub answered_at: i64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CallRecord {
    pub call_id: String,
    pub tenant_id: String,
    pub conversation_id: String,
    pub session_id: Option<String>,
    pub operation_record_id: Option<i64>,
    pub direction: Direction,
    pub from_uri: String,
    pub to_uri: String,
    pub answered_at: i64,
    pub ended_at: Option<i64>,
    pub end_reason: Option<String>,
}

const COLUMNS: &str = "call_id,tenant_id,conversation_id,session_id,operation_record_id,direction,from_uri,to_uri,answered_at,ended_at,end_reason";

fn record(r: &Row<'_>) -> rusqlite::Result<CallRecord> {
    Ok(CallRecord {
        call_id: r.get(0)?,
        tenant_id: r.get(1)?,
        conversation_id: r.get(2)?,
        session_id: r.get(3)?,
        operation_record_id: r.get(4)?,
        direction: Direction::parse(&r.get::<_, String>(5)?)?,
        from_uri: r.get(6)?,
        to_uri: r.get(7)?,
        answered_at: r.get(8)?,
        ended_at: r.get(9)?,
        end_reason: r.get(10)?,
    })
}

fn read(c: &Connection, call_id: &str) -> Result<Option<CallRecord>> {
    c.prepare_cached(&format!(
        "SELECT {COLUMNS} FROM durable_call_records WHERE call_id=?1"
    ))
    .map_err(storage)?
    .query_row([call_id], record)
    .optional()
    .map_err(storage)
}

impl Tx<'_> {
    /// Rules C1 and C2: one INSERT when the call is answered, once.
    pub fn call_answered(&mut self, call: CallAnswered<'_>) -> Result<()> {
        check::id(call.call_id, "call_id")?;
        check::id(call.tenant_id, "tenant_id")?;
        check::id(call.conversation_id, "conversation_id")?;
        check::optional_id(call.session_id, "session_id")?;
        check::id(call.from_uri, "from_uri")?;
        check::id(call.to_uri, "to_uri")?;
        check::time(call.answered_at, "answered_at")?;
        let inserted = self
            .sql
            .prepare_cached("INSERT INTO durable_call_records(call_id,tenant_id,conversation_id,session_id,operation_record_id,direction,from_uri,to_uri,answered_at) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9) ON CONFLICT(call_id) DO NOTHING")
            .map_err(storage)?
            .execute(params![
                call.call_id,
                call.tenant_id,
                call.conversation_id,
                call.session_id,
                call.operation.map(|o| o.record_id),
                call.direction.as_str(),
                call.from_uri,
                call.to_uri,
                call.answered_at
            ])
            .map_err(storage)?;
        if inserted != 1 {
            return Err(Error::Conflict("call was already answered"));
        }
        Ok(())
    }

    /// Rules C3 and C4: one UPDATE when the answered call ends, once, no
    /// earlier than its answer.
    pub fn call_ended(&mut self, call_id: &str, ended_at: i64, reason: &str) -> Result<CallRecord> {
        check::id(call_id, "call_id")?;
        check::time(ended_at, "ended_at")?;
        check::token(reason, "end_reason")?;
        let ended = self
            .sql
            .prepare_cached(&format!("UPDATE durable_call_records SET ended_at=?2,end_reason=?3 WHERE call_id=?1 AND ended_at IS NULL RETURNING {COLUMNS}"))
            .map_err(storage)?
            .query_row(params![call_id, ended_at, reason], record)
            .optional()
            .map_err(storage)?;
        let Some(ended) = ended else {
            return match read(&self.sql, call_id)? {
                None => Err(Error::NotFound),
                Some(_) => Err(Error::Conflict("call has already ended")),
            };
        };
        if ended_at < ended.answered_at {
            return self.poison(Error::Invalid("call cannot end before its answer"));
        }
        Ok(ended)
    }
}

impl Reads<'_> {
    pub fn call(&self, call_id: &str) -> Result<Option<CallRecord>> {
        check::id(call_id, "call_id")?;
        read(self.sql, call_id)
    }
}
