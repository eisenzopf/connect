//! Seal delivery addresses from the signed Session projection before queueing.
//! No directory access is needed inside the ordered writer or on retirement.
use super::{durable, Admission};
use durable::device_ledger::Recipient;
use std::collections::HashSet;

impl Admission {
    pub(super) fn journal_recipients(&self) -> durable::Result<Option<Vec<Recipient>>> {
        // Controls publish an owner receipt only. Their affected subjects and
        // any publisher epochs are still bound by the control acceptance.
        if self.ready.is_none() {
            return Ok(None);
        }
        let Some(audience) = &self.audience else {
            // Component writers deliberately have no public reservation.
            // They must still use the device ledger for the owner's operation.
            #[cfg(test)]
            return Ok(None);
            #[cfg(not(test))]
            return Err(durable::Error::Forbidden("missing signed offer audience"));
        };
        let issuer = self
            .source
            .offer()
            .ok_or(durable::Error::Invalid("missing offer issuer"))?;
        let recipients = audience
            .journal_recipients()
            .map_err(|_| durable::Error::Forbidden("offer delivery no longer current"))?;
        verify(self.owner, issuer, &self.subjects, &recipients)?;
        Ok(Some(recipients))
    }
}

fn verify(
    owner: durable::PrincipalKey,
    issuer: &durable::OfferAuthority,
    subjects: &[String],
    recipients: &[Recipient],
) -> durable::Result<()> {
    // Bind each address to its position. The order also determines the stable
    // public event ID. Never sort or silently drop a malformed address.
    let bad = durable::Error::Forbidden("inconsistent offer delivery");
    if recipients.len() != subjects.len() || subjects.is_empty() || subjects.len() > 256 {
        return Err(bad);
    }
    let mut principals = HashSet::with_capacity(recipients.len());
    let mut participants = HashSet::with_capacity(recipients.len());
    let mut found = false;
    for (subject, address) in subjects.iter().zip(recipients) {
        if subject != &address.identity
            || address.principal.tenant() != owner.tenant()
            || address.principal.get() <= 0
            || address.epoch == 0
            || address.epoch > i64::MAX as u64
            || address.participant.is_empty()
            || !principals.insert(address.principal)
            || !participants.insert(address.participant.as_str())
        {
            return Err(bad);
        }
        if subject == &issuer.initiator_identity {
            if found
                || address.principal != owner
                || address.participant != issuer.actor_participant_id
                || address.epoch != issuer.actor_epoch
            {
                return Err(bad);
            }
            found = true;
        }
    }
    found.then_some(()).ok_or(bad)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn offer_addresses_bind_the_order_issuer_epoch_and_principal_namespace() {
        let key = |tenant, principal| {
            durable::PrincipalKey::new(durable::TenantKey::new(tenant), principal)
        };
        let issuer = durable::OfferAuthority {
            initiator_identity: "guest".into(),
            actor_participant_id: "guest-participant".into(),
            actor_epoch: 9,
        };
        let names: Vec<String> = vec!["creator".into(), "guest".into()];
        let addresses = || {
            vec![
                Recipient {
                    identity: names[0].clone(),
                    participant: "creator-participant".into(),
                    principal: key(2, 1),
                    epoch: 1,
                },
                Recipient {
                    identity: names[1].clone(),
                    participant: issuer.actor_participant_id.clone(),
                    principal: key(2, 5),
                    epoch: 9,
                },
            ]
        };
        let check = |rows: &[Recipient]| verify(key(2, 5), &issuer, &names, rows);
        check(&addresses()).unwrap();
        assert!(check(&addresses()[..1]).is_err());
        let mut rows = addresses();
        rows.reverse();
        assert!(check(&rows).is_err());
        for principal in [key(2, 5), key(3, 1), key(2, 0)] {
            let mut rows = addresses();
            rows[0].principal = principal;
            assert!(check(&rows).is_err());
        }
        let mut rows = addresses();
        rows[0].participant = issuer.actor_participant_id.clone();
        assert!(check(&rows).is_err());
        let mut rows = addresses();
        rows[1].epoch += 1;
        assert!(check(&rows).is_err());
        let mut rows = addresses();
        rows[1].principal = key(2, 7);
        assert!(check(&rows).is_err());
    }
}
