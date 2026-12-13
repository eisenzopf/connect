//! The only writer of `durable_key_blocks`: runtime keyspaces handed out in
//! durable blocks of 2^20 keys.
//!
//! The runtime assigns `conversation_k`, `session_k` and `call_k` itself
//! from a [`KeyAllocator`] (pure memory, held by the runtime). When the
//! allocator runs dry it asks for the next block with
//! [`Tx::reserve_block`]: one INSERT, once per 2^20 keys, never per call.
//! At start-up the runtime reserves a fresh block for every keyspace before
//! it assigns anything, so a key handed out before a crash, committed or
//! not, is never handed out again. Gaps are the price and cost nothing.
//!
//! Writers that take a runtime key refuse one outside every block reserved
//! so far (an in-memory comparison, no read). A key reused inside a block is
//! refused by the row's primary key.
use crate::check::{now_ms, storage};
use crate::codes::KeyKind;
use crate::keys::{Keys, BLOCK_BITS, BLOCK_KEYS};
use crate::worker::Tx;
use crate::{Error, Result};
use rusqlite::{params, Connection};

/// A reserved block: keys `block * 2^20 .. (block + 1) * 2^20`. Block
/// numbers start at 1, so no key is 0.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct KeyBlock {
    pub kind: KeyKind,
    pub block: i64,
}

impl KeyBlock {
    pub fn first(self) -> i64 {
        self.block << BLOCK_BITS
    }
    /// One past the last key.
    pub fn end(self) -> i64 {
        (self.block + 1) << BLOCK_BITS
    }
}

/// Hands out one keyspace's keys from reserved blocks. Pure memory: the
/// runtime holds one per keyspace and asks the durable writer for a block
/// only when [`KeyAllocator::take`] returns None.
#[derive(Clone, Copy, Debug)]
pub struct KeyAllocator {
    kind: KeyKind,
    next: i64,
    end: i64,
}

impl KeyAllocator {
    /// An empty allocator: the first [`KeyAllocator::take`] needs a block.
    pub fn new(kind: KeyKind) -> Self {
        Self {
            kind,
            next: 0,
            end: 0,
        }
    }

    pub fn kind(&self) -> KeyKind {
        self.kind
    }

    /// The next key, or None when a new block must be reserved.
    pub fn take(&mut self) -> Option<i64> {
        if self.next >= self.end {
            return None;
        }
        let key = self.next;
        self.next += 1;
        Some(key)
    }

    /// Continue from a newly reserved block. Keys left in the old block are
    /// abandoned.
    pub fn fill(&mut self, block: KeyBlock) -> Result<()> {
        if block.kind != self.kind {
            return Err(Error::Invalid("block of another keyspace"));
        }
        self.next = block.first();
        self.end = block.end();
        Ok(())
    }

    /// Keys left in the current block.
    pub fn remaining(&self) -> i64 {
        self.end - self.next
    }
}

pub(crate) fn seed(c: &Connection, keys: &mut Keys) -> Result<()> {
    let mut statement = c
        .prepare("SELECT kind,max(block) FROM durable_key_blocks GROUP BY kind")
        .map_err(storage)?;
    let rows = statement
        .query_map([], |r| Ok((r.get::<_, KeyKind>(0)?, r.get::<_, i64>(1)?)))
        .map_err(storage)?;
    for row in rows {
        let (kind, block) = row.map_err(storage)?;
        keys.blocks[kind.slot()] = block;
    }
    Ok(())
}

/// A runtime key lies inside a block reserved so far.
pub(crate) fn reserved(keys: &Keys, kind: KeyKind, key: i64, what: &'static str) -> Result<()> {
    if key < BLOCK_KEYS || (key >> BLOCK_BITS) > keys.block(kind) {
        return Err(Error::Invalid(what));
    }
    Ok(())
}

impl Tx<'_> {
    /// Rule B1: reserve the next block of a runtime keyspace. One INSERT.
    /// A rolled-back job returns the block number to the counter; the block
    /// was never handed out because the caller got an error.
    pub fn reserve_block(&mut self, kind: KeyKind) -> Result<KeyBlock> {
        let block = self.keys.block(kind) + 1;
        if block > (i64::MAX >> BLOCK_BITS) - 1 {
            return Err(Error::Invalid("keyspace exhausted"));
        }
        self.sql
            .prepare_cached(
                "INSERT INTO durable_key_blocks(kind,block,reserved_at) VALUES(?1,?2,?3)",
            )
            .map_err(storage)?
            .execute(params![kind, block, now_ms()])
            .map_err(storage)?;
        self.keys.blocks[kind.slot()] = block;
        self.bytes += 24;
        Ok(KeyBlock { kind, block })
    }
}
