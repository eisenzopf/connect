//! One installation order for ordinary events and Session facts.
//!
//! Session row s is inserted after exactly its ordinary_anchor allocation
//! slots. Its rank is s + ordinary_anchor. Ordinary row j comes after every
//! Session row with ordinary_anchor < j, so its rank is j plus that prefix.
//! Both ranks are immutable. Pruning, hidden deliveries and conflict gaps
//! never renumber them. Only the single sealed rank crosses the wire.
use super::*;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize)]
pub(super) struct Through(i64);

impl<'de> Deserialize<'de> for Through {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        match serde_json::Value::deserialize(deserializer)? {
            serde_json::Value::Number(n) if n.is_i64() => Ok(Self(n.as_i64().unwrap_or(-1))),
            // An authenticated pre-migration cursor cannot establish a
            // common order. Require a new authorized snapshot, never a guess.
            serde_json::Value::Object(_) => Ok(Self(-1)),
            _ => Err(serde::de::Error::custom("invalid installation cursor")),
        }
    }
}

impl Through {
    pub(super) fn capture(c: &Connection) -> Result<Self> {
        Ok(Window::capture(c, None)?.end)
    }
}

/// These are local query bounds derived in the same snapshot as the page.
/// They never serve as resume positions.
#[derive(Clone, Copy)]
pub(super) struct Window {
    pub(super) end: Through,
    pub(super) session_end: i64,
    pub(super) ordinary_end: i64,
    pub(super) session_after: i64,
    pub(super) ordinary_after: i64,
    pub(super) lost: bool,
}

impl Window {
    pub(super) fn capture(c: &Connection, after: Option<Through>) -> Result<Self> {
        let active = crate::authority_facts::active_owner(c)
            .is_some_and(|owner| owner.session_media.get().is_some());
        let rank = after.map_or(0, |v| v.0);
        let (ordinary_end, session_end, session_after, floor): (i64, i64, i64, i64) =
            if active {
                // journal_position finds the Session prefix at the opaque
                // boundary, including facts not addressed to this reader.
                c.prepare_cached(
                    "SELECT coalesce((SELECT seq FROM main.sqlite_sequence WHERE name='journal'),0),
                     coalesce((SELECT max(seq) FROM durable_journal_facts),0),
                     coalesce((SELECT seq FROM durable_journal_facts WHERE seq + ordinary_anchor<=?1
                       ORDER BY seq + ordinary_anchor DESC LIMIT 1),0),floor
                     FROM journal_retention WHERE singleton=1"
                ).and_then(|mut stmt| stmt.query_row([rank], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))))
            } else {
                // Standalone Store installations have no Session host. Do
                // not issue an ordinary-only cursor over recorded facts.
                let (end, floor, installed): (i64,i64,bool) = c.prepare_cached(
                    "SELECT coalesce((SELECT seq FROM main.sqlite_sequence WHERE name='journal'),0),
                     floor,EXISTS(SELECT 1 FROM main.sqlite_schema WHERE name='durable_journal_facts')
                     FROM journal_retention WHERE singleton=1"
                ).and_then(|mut stmt| stmt.query_row([], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?))))
                    .map_err(|_| Error::storage())?;
                if installed && c.query_row("SELECT EXISTS(SELECT 1 FROM durable_journal_facts)", [], |r| r.get::<_,bool>(0))
                    .map_err(|_| Error::storage())? {
                    return Err(Error::new("unavailable", "Session history is not installed"));
                }
                Ok((end,0,0,floor))
            }.map_err(|_| Error::storage())?;
        let end = Through(
            ordinary_end
                .checked_add(session_end)
                .ok_or_else(Error::storage)?,
        );
        let ordinary_after = rank.checked_sub(session_after).ok_or_else(Error::storage)?;
        Ok(Self {
            end,
            session_end,
            ordinary_end,
            session_after,
            ordinary_after,
            lost: after.is_some_and(|value| value > end || ordinary_after < floor),
        })
    }
}

pub(super) fn next_rank(previous: Through, sequence: i64, end: Through) -> Result<Through> {
    let rank = Through(sequence);
    if rank <= previous || rank > end {
        return Err(Error::storage());
    }
    Ok(rank)
}
