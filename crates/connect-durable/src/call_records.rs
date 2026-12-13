//! The only writer of `durable_call_answers` and `durable_call_ends`.
//! Append-only: an answered leg is one INSERT at answer and one INSERT at
//! its end, never an UPDATE of a page written hours earlier. A running call
//! writes nothing. Every answered leg gets its own row, consult legs
//! included, linked through `parent`.
//!
//! The SIP Call-ID is stored as plain text with no index: a Call-ID can
//! repeat across legs, and legs are addressed by their [`CallKey`].
//! Matching a retransmit by Call-ID uses the runtime's in-memory index of
//! live calls, never this table. `call_k` is runtime-assigned from a reserved
//! block ([`crate::blocks`]); a key used twice is refused by the primary key.
use crate::blocks;
use crate::check::{self, storage};
use crate::codes::{Direction, EndReason, KeyKind};
use crate::keys::{CallKey, ConversationKey, OpKey, SessionKey, TenantKey};
use crate::operations::OperationLink;
use crate::worker::{Reads, Tx};
use crate::{Error, Result};
use rusqlite::{params, Connection, OptionalExtension, Row};

#[derive(Clone, Copy, Debug)]
pub struct CallAnswered<'a> {
    /// The leg's key, taken by the runtime from a reserved block.
    pub call: CallKey,
    /// The SIP Call-ID.
    pub call_id: &'a str,
    pub tenant: TenantKey,
    pub conversation: ConversationKey,
    pub session: Option<SessionKey>,
    pub operation: Option<&'a OperationLink>,
    /// The leg this consult leg belongs to.
    pub parent: Option<CallKey>,
    pub direction: Direction,
    pub from_uri: &'a str,
    pub to_uri: &'a str,
    /// Milliseconds since the Unix epoch.
    pub answered_at: i64,
}

/// An answered leg, as needed to end it. Made only by
/// [`Tx::call_answered`] or a read, so the answer time cannot be misstated.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AnsweredCall {
    pub(crate) call: i64,
    pub(crate) answered_at: i64,
}

impl AnsweredCall {
    pub fn call(&self) -> CallKey {
        CallKey(self.call)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CallRecord {
    pub call: CallKey,
    pub call_id: String,
    pub tenant: TenantKey,
    pub conversation: ConversationKey,
    pub session: Option<SessionKey>,
    pub op: Option<OpKey>,
    pub parent: Option<CallKey>,
    pub direction: Direction,
    pub from_uri: String,
    pub to_uri: String,
    pub answered_at: i64,
    pub ended_at: Option<i64>,
    pub end_reason: Option<EndReason>,
}

impl CallRecord {
    pub fn answered(&self) -> AnsweredCall {
        AnsweredCall {
            call: self.call.0,
            answered_at: self.answered_at,
        }
    }
}

fn record(r: &Row<'_>) -> rusqlite::Result<CallRecord> {
    Ok(CallRecord {
        call: CallKey(r.get(0)?),
        call_id: r.get(1)?,
        tenant: TenantKey(r.get(2)?),
        conversation: ConversationKey(r.get(3)?),
        session: r.get::<_, Option<i64>>(4)?.map(SessionKey),
        op: r.get::<_, Option<i64>>(5)?.map(OpKey),
        parent: r.get::<_, Option<i64>>(6)?.map(CallKey),
        direction: r.get(7)?,
        from_uri: r.get(8)?,
        to_uri: r.get(9)?,
        answered_at: r.get(10)?,
        ended_at: r.get(11)?,
        end_reason: r.get(12)?,
    })
}

fn read(c: &Connection, call: i64) -> Result<Option<CallRecord>> {
    c.prepare_cached("SELECT a.call_k,a.call_id,a.tenant_k,a.conversation_k,a.session_k,a.op_k,a.parent_call_k,a.direction,a.from_uri,a.to_uri,a.answered_at,e.ended_at,e.end_reason FROM durable_call_answers a LEFT JOIN durable_call_ends e ON e.call_k=a.call_k WHERE a.call_k=?1")
        .map_err(storage)?
        .query_row([call], record)
        .optional()
        .map_err(storage)
}

impl Tx<'_> {
    /// Rules C1 and C2: one INSERT when a leg is answered.
    pub fn call_answered(&mut self, call: CallAnswered<'_>) -> Result<AnsweredCall> {
        check::id(call.call_id, "call_id")?;
        check::id(call.from_uri, "from_uri")?;
        check::id(call.to_uri, "to_uri")?;
        check::time(call.answered_at, "answered_at")?;
        check::assigned(call.tenant.0, self.keys.tenant, "tenant key")?;
        blocks::reserved(
            self.keys,
            KeyKind::Conversation,
            call.conversation.0,
            "conversation key",
        )?;
        if let Some(session) = call.session {
            blocks::reserved(self.keys, KeyKind::Session, session.0, "session key")?;
        }
        if let Some(parent) = call.parent {
            blocks::reserved(self.keys, KeyKind::Call, parent.0, "parent call key")?;
        }
        blocks::reserved(self.keys, KeyKind::Call, call.call.0, "call key")?;
        let key = call.call.0;
        let inserted = self.sql
            .prepare_cached("INSERT INTO durable_call_answers(call_k,call_id,tenant_k,conversation_k,session_k,op_k,parent_call_k,direction,from_uri,to_uri,answered_at) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11)")
            .map_err(storage)?
            .execute(params![
                key,
                call.call_id,
                call.tenant.0,
                call.conversation.0,
                call.session.map(|s| s.0),
                call.operation.map(|o| o.op),
                call.parent.map(|p| p.0),
                call.direction,
                call.from_uri,
                call.to_uri,
                call.answered_at
            ]);
        match inserted {
            Ok(1) => {}
            Err(error) if check::is_unique_violation(&error) => {
                return Err(Error::Conflict("call key is already used"))
            }
            _ => return Err(Error::Storage),
        }
        self.bytes += 64 + call.call_id.len() + call.from_uri.len() + call.to_uri.len();
        Ok(AnsweredCall {
            call: key,
            answered_at: call.answered_at,
        })
    }

    /// Rules C3 and C4: one INSERT when the leg ends, once, no earlier than
    /// its answer (checked before the write, from the handle).
    pub fn call_ended(
        &mut self,
        call: AnsweredCall,
        ended_at: i64,
        reason: EndReason,
    ) -> Result<()> {
        check::time(ended_at, "ended_at")?;
        if ended_at < call.answered_at {
            return Err(Error::Invalid("call cannot end before its answer"));
        }
        let inserted = self
            .sql
            .prepare_cached(
                "INSERT INTO durable_call_ends(call_k,ended_at,end_reason) VALUES(?1,?2,?3)",
            )
            .map_err(storage)?
            .execute(params![call.call, ended_at, reason]);
        match inserted {
            Ok(1) => {
                self.bytes += 24;
                Ok(())
            }
            Err(error) if check::is_unique_violation(&error) => {
                Err(Error::Conflict("call has already ended"))
            }
            _ => Err(Error::Storage),
        }
    }
}

impl Reads<'_> {
    pub fn call(&self, call: CallKey) -> Result<Option<CallRecord>> {
        read(self.sql, call.0)
    }
}
