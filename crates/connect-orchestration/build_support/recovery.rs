//! Compile the reviewed, directional native handoff history policy for one release.
use serde::Deserialize;
use std::collections::BTreeSet;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Catalog {
    models: Vec<Release>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Release {
    version: u32,
    sha256: String,
    readable_predecessors: Vec<u32>,
    /// Frozen V3 writers for historical observations only.
    #[serde(default)]
    readable_original_sha256: Vec<String>,
}

impl Catalog {
    pub fn predecessors(&self, version: u32, digest: &str) -> Result<Vec<(u32, &str)>, String> {
        let mut versions = BTreeSet::new();
        let mut digests = BTreeSet::new();
        for model in &self.models {
            if model.version == 0 || !versions.insert(model.version) {
                return Err(format!(
                    "invalid or duplicate model version {}",
                    model.version
                ));
            }
            if model.sha256.len() != 64
                || !model
                    .sha256
                    .bytes()
                    .all(|c| c.is_ascii_digit() || matches!(c, b'a'..=b'f'))
                || !digests.insert(&model.sha256)
            {
                return Err(format!(
                    "invalid or duplicate model digest for version {}",
                    model.version
                ));
            }
        }
        let mut supported = Vec::new();
        for model in &self.models {
            let mut seen = BTreeSet::new();
            for predecessor in &model.readable_predecessors {
                let release = self
                    .models
                    .iter()
                    .find(|r| r.version == *predecessor)
                    .ok_or_else(|| {
                        format!("unregistered predecessor of model {}", model.version)
                    })?;
                if *predecessor >= model.version || !seen.insert(predecessor) {
                    return Err(format!("invalid predecessor of model {}", model.version));
                }
                if model.version == version {
                    supported.push((release.version, release.sha256.as_str()));
                }
            }
            let originals: &[&str] = match model.version {
                3 => &[
                    "72bd0ef495451e6244c0efb14ec160dbd624d83c7d2d7fd581eaa7ecdc3be44e",
                    "d1acc79b476c51636960a5486930052dab0bb3d75d9f0e372a101a66db3b3aa1",
                    "366a0ee7d68f44550aa78d0c4ef6156589a6c285ce44177d5002e5f75c48de7b",
                    // Membership-only additions preserve the original handoff rules.
                    "2c6a7fe0085e67527c3a4b91680ff2a8ee7af748ed3040f2d09da97200abb252",
                    // The contact region adds no native handoff inputs or transitions.
                    "185d3e1ecdd5b3218fc3f3a38d7508cc6fa43a21496f52bd4dc89283d0df2d9b",
                    // One completion row for a cancelled or expired operation. No handoff
                    // input or transition changes.
                    "c21ad759349e333150b62ef6f563e391c438c0f3ebfd38db7fe6ffade74ef4de",
                    // Rows for a person who is gone from a private consultation. The two
                    // rows a handoff runs, begin-linked and handoff-published, are unchanged.
                    "d0bdcf53c922a2f6cf959991692362cf14df553b4600acbfe8afe2aa48b9468f",
                    // A handoff out of a private consultation also needs that its audio was
                    // heard. Until this release a consultation completed only when it was, so
                    // every original handoff that a journal holds has that fact.
                    "d33012af706e85e485ceb4fa2ff4aab46592aac636b62ad5cfd251c411b4d722",
                    // Lost calls add no native handoff inputs or transitions.
                    "d4d7cca86ea764901309e1503d58587b1907e0d04c0f0c2651b19a07b51dc9c4",
                ],
                _ => &[],
            };
            if model.readable_original_sha256 != originals {
                return Err("unreviewed same-version native handoff predecessors".into());
            }
            for original in &model.readable_original_sha256 {
                if !digests.insert(original) {
                    return Err("duplicate native handoff predecessor".into());
                }
                if model.version == version {
                    supported.push((model.version, original.as_str()));
                }
            }
        }
        if !self
            .models
            .iter()
            .any(|r| r.version == version && r.sha256 == digest)
        {
            return Err(format!(
                "chart version {version} and its exact SHA-256 must match one reviewed release"
            ));
        }
        Ok(supported)
    }
}
