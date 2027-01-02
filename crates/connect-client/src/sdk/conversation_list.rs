//! The caller's Conversations, one page for one call. This is the canonical
//! `conversation.list` command on the client's signed connection.
use super::*;
use crate::canonical::Scope;
use connect_protocol::conversations::{ListPage, ListQuery};

impl Client {
    pub async fn list_conversations(
        &self,
        query: ListQuery,
        options: RequestOptions,
    ) -> Result<ListPage> {
        let fail = |kind| Error::request(kind, None, false);
        query.validate().map_err(|_| fail(ErrorKind::Validation))?;
        let payload = payload(&query).ok_or_else(|| fail(ErrorKind::Validation))?;
        let batch = self
            .request(
                "conversation.list",
                payload,
                Default::default(),
                None,
                options,
            )
            .await?;
        let ack = batch.ack().map_err(|e| Error::transport(e, None))?;
        let page: ListPage = ack
            .details
            .as_ref()
            .and_then(|details| details.get("page"))
            .cloned()
            .and_then(|page| serde_json::from_value(page).ok())
            .ok_or_else(|| fail(ErrorKind::Protocol))?;
        // The page is the acknowledgement's; the signed facts beside it must
        // be exactly its Conversations, in its order.
        let mut facts = batch.frames[..batch.frames.len() - 1].iter();
        for item in &page.conversations {
            for kind in std::iter::once("conversation.opened")
                .chain(item.closed.then_some("conversation.closed"))
            {
                if !facts.next().is_some_and(|fact| {
                    fact.kind() == kind && fact.scope(Scope::Conversation) == Some(item.id.as_str())
                }) {
                    return Err(fail(ErrorKind::Protocol));
                }
            }
        }
        if facts.next().is_some() || ack.next_cursor != page.next_cursor {
            return Err(fail(ErrorKind::Protocol));
        }
        Ok(page)
    }
}

/// The command's payload: absent fields are left out, as the wire demands.
fn payload(query: &ListQuery) -> Option<serde_json::Value> {
    fn present(value: &mut serde_json::Value) {
        if let serde_json::Value::Object(map) = value {
            map.retain(|_, v| !v.is_null());
            map.values_mut().for_each(present);
        }
    }
    let mut value = serde_json::to_value(query).ok()?;
    present(&mut value);
    Some(value)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_list_query_forms_a_valid_command() {
        for query in [
            ListQuery::default(),
            ListQuery {
                cursor: Some("c".into()),
                limit: Some(1),
                ..Default::default()
            },
        ] {
            let envelope = serde_json::json!({"v":2,"id":"list","ts":chrono::Utc::now(),
                "type":"conversation.list","payload":payload(&query).unwrap()});
            crate::canonical::Envelope::from_value(envelope).unwrap();
        }
    }
}
