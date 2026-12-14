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
    /// The frozen initial V3 writer. Recovery only, never a build identity.
    #[serde(default)]
    readable_original_sha256: Option<String>,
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
            if let Some(original) = &model.readable_original_sha256 {
                if model.version != 3
                    || original
                        != "72bd0ef495451e6244c0efb14ec160dbd624d83c7d2d7fd581eaa7ecdc3be44e"
                    || !digests.insert(original)
                {
                    return Err("unreviewed same-version native handoff predecessor".into());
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
