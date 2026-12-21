//! TX-010. Only one signed invite, acceptance and private binding can
//! enter this lane. No other private subject enters the Session writer.
use super::*;
use sha2::{Digest, Sha256};

/// Only the authenticated parent field marks a Session decision as a
/// configured child. The public operation prefix is only a fast rejection.
pub fn consultation_child(fact: &Fact) -> Result<bool> {
    if fact.subject_kind != 7
        || !matches!(&fact.phase,Phase::Immediate{mutation_id,..} if mutation_id.starts_with("pvj_"))
    {
        return Ok(false);
    }
    #[derive(serde::Deserialize)]
    struct Marker {
        consultation_parent: Option<String>,
    }
    let marker: Marker = serde_json::from_slice(&fact.body)
        .map_err(|_| Error::Invalid("malformed consultation child"))?;
    Ok(marker.consultation_parent.is_some())
}

pub(super) fn standalone(facts: &[Fact]) -> Result<()> {
    for fact in facts {
        if consultation_child(fact)? {
            return Err(Error::Invalid("standalone consultation child"));
        }
    }
    Ok(())
}

/// Cold verification only. The signed binding immediately follows both
/// Session decisions in a single fact INSERT. Never infer a missing child.
pub fn consultation_children(sql: &Connection, binding: i64) -> Result<Vec<Fact>> {
    if binding < 3 {
        return Err(Error::Storage);
    }
    let rows = page_in(
        sql,
        "WHERE f.seq BETWEEN ?1 AND ?2 AND f.subject_kind=7 ORDER BY f.seq",
        [binding - 2, binding - 1],
        None,
    )?;
    if rows.len() != 2 {
        return Err(Error::Storage);
    }
    Ok(rows.into_iter().map(|row| row.fact).collect())
}

fn fingerprint(f: &Fact) -> Result<[u8; 32]> {
    let data = serde_json::to_vec(&(
        f.tenant_k,
        f.conversation_k,
        f.session_k,
        f.subject_kind,
        f.subject_k,
        f.revision,
        f.actor_k,
        f.occurred_ms,
        &f.phase,
        <[u8; 32]>::from(Sha256::digest(&f.body)),
        &f.deliveries,
    ))
    .map_err(|_| Error::Storage)?;
    Ok(Sha256::digest(data).into())
}

pub fn consultation_children_digest(children: &[Fact]) -> Result<[[u8; 32]; 2]> {
    let [first, second] = children else {
        return Err(Error::Storage);
    };
    Ok([fingerprint(first)?, fingerprint(second)?])
}

/// The issuing owner authenticates both addressed commands and the exact
/// private fact. The worker checks the seal on the final submitted order.
pub fn consultation_join_input(facts: &[Fact]) -> Result<Vec<u8>> {
    let invalid = || Error::Invalid("unmatched consultation join");
    let [invite, accept, link] = facts else {
        return Err(invalid());
    };
    let Phase::Immediate {
        mutation_id: first, ..
    } = &invite.phase
    else {
        return Err(invalid());
    };
    let Phase::Immediate {
        mutation_id: second,
        ..
    } = &accept.phase
    else {
        return Err(invalid());
    };
    let Phase::Immediate {
        mutation_id: binding,
        digest,
    } = &link.phase
    else {
        return Err(invalid());
    };
    let id = first.strip_suffix("_invite").ok_or_else(invalid)?;
    if !consultation_child(invite)?
        || !consultation_child(accept)?
        || second.strip_suffix("_accept") != Some(id)
        || !binding.starts_with("private_exec_link_")
        || !binding.ends_with("_1")
        || invite.actor_k == accept.actor_k
        || invite.actor_k != link.actor_k
        || link.subject_kind != SUBJECT_PRIVATE_CONSULTATION
        || link.revision != Some(1)
        || link.session_k.is_some()
        || !link.deliveries.is_empty()
        || link.conversation_k.is_none()
        || *digest != <[u8; 32]>::from(Sha256::digest(&link.body))
        || invite.revision.is_none()
        || invite.revision.and_then(|n| n.checked_add(1)) != accept.revision
        || [invite, accept].iter().any(|fact| {
            fact.subject_kind != 7
                || fact.tenant_k != link.tenant_k
                || fact.conversation_k != link.conversation_k
                || fact.session_k != Some(invite.subject_k)
                || fact.subject_k != invite.subject_k
                || fact.deliveries.is_empty()
        })
    {
        return Err(invalid());
    }
    serde_json::to_vec(&(
        "consultation-join/v1",
        consultation_children_digest(&facts[..2])?,
        fingerprint(link)?,
    ))
    .map_err(|_| invalid())
}

impl Tx<'_> {
    pub fn append_consultation_join(
        &mut self,
        facts: &[Fact],
        witness: &[u8; 32],
    ) -> Result<Vec<i64>> {
        if std::mem::replace(&mut self.session_appended, true) {
            return self.poison(Error::Conflict("one Session journal batch per job"));
        }
        #[cfg(feature = "fault-injection")]
        self.arm_commit_fault(facts)?;
        match consultation_join_input(facts).and_then(|input| {
            let ids = self.live.moves.ids.as_ref().ok_or(Error::Storage)?;
            if !ids.verify_close_witness(self.installation, &input, witness) {
                return Err(Error::Invalid("wrong consultation join witness"));
            }
            self.append_session_batch(facts)
        }) {
            Ok(sequences) => Ok(sequences),
            Err(error) => self.poison(error),
        }
    }
}
