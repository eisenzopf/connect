//! Resolve each physical receiver against the sealed plan. A late result
//! may record the audience cut without reviving a retired generation.
use super::*;
use connect_protocol::native_audience::AudienceMetadata;
use serde_json::Value;

pub(super) struct Observation<'a> {
    runtime: &'a str,
    session: &'a str,
    returning: bool,
    plan: Value,
    selected: Vec<Value>,
    observed: Value,
}
impl<'a> Observation<'a> {
    /// What Core did to each receiver, if this change says so. The server's
    /// own end restores the call by its own plan, not the consultation's.
    pub(super) fn of(attempt: &'a Attempt, change: &Change) -> Result<Option<Self>> {
        match change {
            Change::Applied(observation) => {
                let own = attempt.plan.as_ref().ok_or_else(Error::storage)?;
                let returning = attempt.origin.restore;
                Self::parse(attempt, returning, &own.plan, &own.selection, observation).map(Some)
            }
            Change::Ended(end) => {
                Self::parse(attempt, true, &end.plan, &end.selection, &end.observation).map(Some)
            }
            _ => Ok(None),
        }
    }

    fn parse(
        attempt: &'a Attempt,
        returning: bool,
        plan: &str,
        selection: &str,
        observation: &str,
    ) -> Result<Self> {
        let plan = json(plan)?;
        let selection = json(selection)?;
        let observed = json(observation)?;
        if observed["operation_id"] != plan["operation_id"]
            || observed["receiver_revisions"].as_object().is_none()
            || plan["expected_receiver_revisions"].as_object().is_none()
        {
            return Err(Error::storage());
        }
        let selected = if returning {
            selection.as_array().ok_or_else(Error::storage)?.clone()
        } else {
            let mut physical = vec![selection["remote"].clone()];
            for field in ["private", "outside", "outside_sip"] {
                if field == "outside_sip" && selection.get(field).is_none() {
                    continue;
                }
                physical.extend_from_slice(selection[field].as_array().ok_or_else(Error::storage)?);
            }
            physical
        };
        Ok(Self {
            runtime: &attempt.runtime,
            session: &attempt.origin.session,
            returning,
            plan,
            selected,
            observed,
        })
    }

    pub(super) fn capture(
        &self,
        c: &Connection,
        metadata: &AudienceMetadata,
    ) -> Result<Vec<media::Shift>> {
        let mut changes = Vec::new();
        for binding in &self.selected {
            let receiver = binding["runtime_connection_id"]
                .as_str()
                .ok_or_else(Error::storage)?;
            let previous = self.plan["expected_receiver_revisions"][receiver]
                .as_u64()
                .ok_or_else(Error::storage)?;
            let Some(revision) = self.observed["receiver_revisions"][receiver].as_u64() else {
                // A return may include a known departed connection.
                if self.returning {
                    continue;
                }
                return Err(Error::storage());
            };
            if binding.get("source_kind").is_some()
                && !matches!(
                    binding["source_kind"].as_str(),
                    Some(
                        "initial-sip" | "private-initial-sip" | "established-sip" | "installed-sip"
                    )
                )
            {
                return Err(Error::storage());
            }
            // The live Session owns the line and its stream. No row follows it.
            if binding["source_kind"] == "installed-sip" {
                continue;
            }
            if let Some(change) = media::capture(
                c,
                self.session,
                binding,
                self.runtime,
                previous,
                revision,
                metadata.get(receiver).ok_or_else(Error::storage)?,
            )? {
                changes.push(change);
            }
        }
        Ok(changes)
    }

    pub(super) fn fold(
        &self,
        c: &Connection,
        prior: &media::Index,
        media: &[media::Shift],
    ) -> Result<Vec<Arc<media::Projection>>> {
        media::project(
            c,
            prior,
            self.runtime,
            &self.plan,
            &self.selected,
            &self.observed,
            media,
        )
    }
}
