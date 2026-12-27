use super::*;

pub(super) fn shared_sources(
    c: &Connection,
    cid: &str,
    resources: &[connect_protocol::membership::ContentRef],
) -> Result<Vec<connect_protocol::membership::ContentRef>> {
    let mut expanded = resources.to_vec();
    for source in resources.iter().filter(|s| s.kind == ContentKind::Session) {
        let mut records = vec![];
        if !journal::room(c, cid)?.journal {
            let mut q=c.prepare("SELECT uuid FROM session_record_intents WHERE conversation_id=?1 AND session_id=?2 AND state='ready' ORDER BY uuid LIMIT 65").map_err(|_|Error::storage())?;
            records = q
                .query_map(params![cid, source.id], |r| r.get::<_, String>(0))
                .map_err(|_| Error::storage())?
                .collect::<rusqlite::Result<Vec<_>>>()
                .map_err(|_| Error::storage())?;
        }
        if let Some(id) = crate::records::objects::for_session(c, cid, &source.id)? {
            if crate::records::objects::current(c, &id)?.is_some_and(|d| d.epochs.is_some()) {
                records.push(id)
            }
        }
        if records.len() > 64 || expanded.len() + records.len() > 1024 {
            return Err(Error::new(
                "capacity-exceeded",
                "Shared record source budget exceeded",
            ));
        }
        expanded.extend(
            records
                .into_iter()
                .map(|id| connect_protocol::membership::ContentRef {
                    kind: ContentKind::Record,
                    id,
                }),
        );
    }
    let mut seen = std::collections::BTreeSet::new();
    expanded.retain(|source| seen.insert((source.kind.as_str(), source.id.clone())));
    Ok(expanded)
}
