//! A replacement's setup steps, held in memory only.
//!
//! Setup is not a durable result. The in-process Core resources it prepares end
//! with the process, so after a restart there is nothing to resume: the client
//! retries with the same operation ID. Only acceptance, the switch-over and the
//! end of a replacement are written to the database.
use arc_swap::ArcSwap;
use connect_protocol::{Error, Result};
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// Replacements in setup at once. A full map refuses new setup.
const MAX_SETUPS: usize = 4_096;
/// Far beyond any replacement's own deadline: a setup this old was abandoned.
const ABANDONED: Duration = Duration::from_secs(600);

/// Changes whenever any held commit step changes, so a memo keyed by the
/// database version also notices a change that wrote nothing.
static COMMIT_EPOCH: AtomicU64 = AtomicU64::new(0);

/// The current commit epoch, without a lock.
pub(crate) fn commit_epoch() -> u64 {
    COMMIT_EPOCH.load(Ordering::Acquire)
}

#[derive(Default)]
pub(crate) struct SetupMemory {
    setups: Mutex<HashMap<String, Setup>>,
    /// Each held commit step, published for packet readers. Reading it takes
    /// no lock; it is replaced, under the setup mutex, on every change.
    commits: ArcSwap<HashMap<String, Arc<Step>>>,
}

struct Setup {
    began: Instant,
    media: HashMap<&'static str, Media>,
    /// The activation's audience capture, as the commit reads it.
    activation_audience: Option<(String, String)>,
    /// The commit's audience capture, once the commit is confirmed.
    commit_audience: Option<String>,
}

/// One setup step: a media phase, or the allocation or start of the
/// candidate's resources.
struct Media {
    attempt: String,
    effect: String,
    expected: String,
    /// Some once confirmed.
    observation: Option<String>,
    /// Its result was lost: it is never confirmed or begun again.
    unknown: bool,
}

const MEDIA_PHASES: [&str; 3] = ["attach", "activate", "readiness"];

impl Media {
    fn step(&self) -> Step {
        Step {
            attempt: self.attempt.clone(),
            effect: self.effect.clone(),
            expected: self.expected.clone(),
            observation: self.observation.clone(),
            unknown: self.unknown,
        }
    }
}

/// The commit's audience capture as the switch-over records it, and each
/// retained connection's readiness before and after its stream revision.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct FinalAudience {
    pub(crate) json: String,
    pub(crate) connections: Vec<(String, String, String)>,
}

/// A setup step as readers see it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Step {
    pub(crate) attempt: String,
    pub(crate) effect: String,
    pub(crate) expected: String,
    pub(crate) observation: Option<String>,
    pub(crate) unknown: bool,
}
impl Step {
    /// Begun with these ids and expectation, and not lost.
    pub(crate) fn begun(&self, attempt: &str, effect: &str, expected: &str) -> bool {
        !self.unknown
            && self.attempt == attempt
            && self.effect == effect
            && self.expected == expected
    }
    /// For a commit: the observed movement's candidate and generation, if
    /// confirmed. Parsed in memory; no lock or SQL.
    pub(crate) fn movement(&self) -> Option<(String, u64)> {
        let value: serde_json::Value = serde_json::from_str(self.observation.as_deref()?).ok()?;
        Some((
            value["movement"]["candidate"].as_str()?.to_owned(),
            value["movement"]["generation"].as_u64()?,
        ))
    }
    /// For a commit: the expected candidate and generation it was begun for.
    pub(crate) fn expected_movement(&self) -> Option<(String, u64)> {
        let value: serde_json::Value = serde_json::from_str(&self.expected).ok()?;
        Some((
            value["candidate"].as_str()?.to_owned(),
            value["generation"].as_u64()?,
        ))
    }
    /// The same, and confirmed with this observation.
    pub(crate) fn confirmed(
        &self,
        attempt: &str,
        effect: &str,
        expected: &str,
        observation: &str,
    ) -> bool {
        self.begun(attempt, effect, expected) && self.observation.as_deref() == Some(observation)
    }
}

impl SetupMemory {
    fn with<T>(&self, act: impl FnOnce(&mut HashMap<String, Setup>) -> Result<T>) -> Result<T> {
        let mut setups = self.setups.lock().map_err(|_| Error::storage())?;
        act(&mut setups)
    }
    /// Publish `record`'s commit step as it now stands. Called with the setup
    /// mutex held, so publications follow the order of the changes.
    fn publish_commit(&self, setups: &HashMap<String, Setup>, record: &str) {
        let step = setups
            .get(record)
            .and_then(|setup| setup.media.get("commit"))
            .map(Media::step);
        let mut commits = HashMap::clone(&self.commits.load());
        match step {
            Some(step) => commits.insert(record.to_owned(), Arc::new(step)),
            None => commits.remove(record),
        };
        self.commits.store(Arc::new(commits));
        COMMIT_EPOCH.fetch_add(1, Ordering::AcqRel);
    }
    /// The commit step held for `record`, without a lock. For packet readers.
    pub(crate) fn commit_view(&self, record: &str) -> Option<Arc<Step>> {
        self.commits.load().get(record).cloned()
    }
    /// Begin the commit step once, after the allocation and start and every
    /// media phase are confirmed. Only a held setup can begin it.
    pub(crate) fn begin_commit(
        &self,
        record: &str,
        attempt: &str,
        effect: &str,
        expected: &str,
    ) -> Result<()> {
        self.with(|setups| {
            let setup = setups.get_mut(record).ok_or_else(Error::forbidden)?;
            if setup.media.contains_key("commit") {
                return Err(Error::new(
                    "reconciliation-required",
                    "Replacement movement was already attempted",
                ));
            }
            let confirmed = |phase: &str| {
                setup
                    .media
                    .get(phase)
                    .is_some_and(|step| !step.unknown && step.observation.is_some())
            };
            if !["allocate", "start"].into_iter().all(confirmed)
                || !MEDIA_PHASES.into_iter().all(confirmed)
            {
                return Err(Error::new(
                    "not-ready",
                    "Replacement setup is not confirmed",
                ));
            }
            setup.media.insert(
                "commit",
                Media {
                    attempt: attempt.to_owned(),
                    effect: effect.to_owned(),
                    expected: expected.to_owned(),
                    observation: None,
                    unknown: false,
                },
            );
            self.publish_commit(setups, record);
            Ok(())
        })
    }
    /// Confirm the begun commit with its observation and audience capture.
    /// The same confirmation again changes nothing and returns false; a
    /// different one is a conflict; a lost or foreign step is refused.
    pub(crate) fn confirm_commit(
        &self,
        record: &str,
        attempt: &str,
        effect: &str,
        expected: &str,
        observation: &str,
        audience: Option<&str>,
    ) -> Result<bool> {
        self.with(|setups| {
            let setup = setups.get_mut(record).ok_or_else(Error::forbidden)?;
            let step = setup
                .media
                .get_mut("commit")
                .filter(|step| {
                    !step.unknown
                        && step.attempt == attempt
                        && step.effect == effect
                        && step.expected == expected
                })
                .ok_or_else(Error::forbidden)?;
            match &step.observation {
                Some(old) if old == observation && setup.commit_audience.as_deref() == audience => {
                    Ok(false)
                }
                Some(_) => Err(Error::new("conflict", "Replacement commit differs")),
                None => {
                    step.observation = Some(observation.to_owned());
                    setup.commit_audience = audience.map(str::to_owned);
                    self.publish_commit(setups, record);
                    Ok(true)
                }
            }
        })
    }
    /// Record that the begun commit was never submitted to Core, with the
    /// given negative observation. Repeating it changes nothing; any other
    /// recorded outcome is a conflict.
    pub(crate) fn commit_not_submitted(
        &self,
        record: &str,
        attempt: &str,
        effect: &str,
        expected: &str,
        observation: &str,
    ) -> Result<bool> {
        self.with(|setups| {
            let step = setups
                .get_mut(record)
                .and_then(|setup| setup.media.get_mut("commit"))
                .filter(|step| {
                    step.attempt == attempt && step.effect == effect && step.expected == expected
                })
                .ok_or_else(Error::forbidden)?;
            match &step.observation {
                Some(old) if old == observation => Ok(false),
                Some(_) => Err(Error::new("conflict", "Replacement commit differs")),
                None => {
                    step.observation = Some(observation.to_owned());
                    step.unknown = false;
                    self.publish_commit(setups, record);
                    Ok(true)
                }
            }
        })
    }
    /// The commit's audience capture, if confirmed with one.
    pub(crate) fn commit_audience(&self, record: &str) -> Option<String> {
        self.with(|setups| {
            Ok(setups
                .get(record)
                .and_then(|setup| setup.commit_audience.clone()))
        })
        .ok()
        .flatten()
    }
    /// Begin a media step once, after its previous step is confirmed.
    pub(crate) fn begin_media(
        &self,
        record: &str,
        phase: &'static str,
        previous: Option<&'static str>,
        attempt: &str,
        effect: &str,
        expected: &str,
    ) -> Result<()> {
        if phase == "commit" {
            return Err(Error::forbidden());
        }
        self.with(|setups| {
            if !setups.contains_key(record) && setups.len() >= MAX_SETUPS {
                setups.retain(|_, setup| setup.began.elapsed() < ABANDONED);
                if setups.len() >= MAX_SETUPS {
                    return Err(Error::new(
                        "authority-busy",
                        "Too many replacements in setup",
                    ));
                }
            }
            let setup = setups.entry(record.to_owned()).or_insert_with(|| Setup {
                began: Instant::now(),
                media: HashMap::new(),
                activation_audience: None,
                commit_audience: None,
            });
            if let Some(previous) = previous {
                if setup
                    .media
                    .get(previous)
                    .map_or(true, |step| step.observation.is_none())
                {
                    return Err(Error::new(
                        "not-ready",
                        "Previous replacement setup step is not confirmed",
                    ));
                }
            }
            if setup.media.contains_key(phase) {
                return Err(Error::new(
                    "reconciliation-required",
                    "Replacement media phase was already attempted",
                ));
            }
            if setup.media.contains_key("commit") {
                return Err(Error::new(
                    "reconciliation-required",
                    "Replacement may have entered movement commit",
                ));
            }
            setup.media.insert(
                phase,
                Media {
                    attempt: attempt.to_owned(),
                    effect: effect.to_owned(),
                    expected: expected.to_owned(),
                    observation: None,
                    unknown: false,
                },
            );
            Ok(())
        })
    }
    /// Confirm a begun step. Repeating the same confirmation changes nothing;
    /// a different one, or a step this setup did not begin, is refused.
    pub(crate) fn confirm_media(
        &self,
        record: &str,
        phase: &'static str,
        attempt: &str,
        effect: &str,
        expected: &str,
        observation: &str,
    ) -> Result<bool> {
        self.with(|setups| {
            let step = setups
                .get_mut(record)
                .and_then(|setup| setup.media.get_mut(phase))
                .filter(|step| {
                    !step.unknown
                        && step.attempt == attempt
                        && step.effect == effect
                        && step.expected == expected
                })
                .ok_or_else(Error::forbidden)?;
            match &step.observation {
                Some(old) if old == observation => Ok(false),
                Some(_) => Err(Error::new("conflict", "Replacement media phase differs")),
                None => {
                    step.observation = Some(observation.to_owned());
                    Ok(true)
                }
            }
        })
    }
    /// Whether this exact step was begun and is not yet confirmed.
    pub(crate) fn media_pending(
        &self,
        record: &str,
        phase: &'static str,
        attempt: &str,
        effect: &str,
        expected: &str,
    ) -> bool {
        self.with(|setups| {
            Ok(setups
                .get(record)
                .and_then(|setup| setup.media.get(phase))
                .is_some_and(|step| {
                    !step.unknown
                        && step.attempt == attempt
                        && step.effect == effect
                        && step.expected == expected
                        && step.observation.is_none()
                }))
        })
        .unwrap_or(false)
    }
    /// Confirmed media steps among `phases`.
    pub(crate) fn confirmed_media(&self, record: &str, phases: &[&str]) -> usize {
        self.with(|setups| {
            Ok(setups.get(record).map_or(0, |setup| {
                phases
                    .iter()
                    .filter(|phase| {
                        setup
                            .media
                            .get(**phase)
                            .is_some_and(|step| step.observation.is_some())
                    })
                    .count()
            }))
        })
        .unwrap_or(0)
    }
    /// Mark a begun step's result lost. Returns whether it was pending.
    pub(crate) fn mark_unknown(
        &self,
        record: &str,
        phase: &'static str,
        attempt: &str,
        effect: &str,
    ) -> bool {
        self.with(|setups| {
            let pending = setups
                .get_mut(record)
                .and_then(|setup| setup.media.get_mut(phase))
                .filter(|step| step.attempt == attempt && step.effect == effect)
                .is_some_and(|step| {
                    let pending = !step.unknown && step.observation.is_none();
                    step.unknown |= pending;
                    pending
                });
            if pending && phase == "commit" {
                self.publish_commit(setups, record);
            }
            Ok(pending)
        })
        .unwrap_or(false)
    }
    /// The allocation, start and commit the switch-over writes, in that
    /// order: only when all were confirmed and no result was lost.
    pub(crate) fn confirmed_setup(&self, record: &str) -> Option<Vec<(&'static str, Step)>> {
        ["allocate", "start", "commit"]
            .into_iter()
            .map(|phase| {
                self.step(record, phase)
                    .filter(|step| !step.unknown && step.observation.is_some())
                    .map(|step| (phase, step))
            })
            .collect()
    }
    /// Whether this setup is held here. Without it, readers use the rows the
    /// switch-over wrote.
    pub(crate) fn holds(&self, record: &str) -> bool {
        self.with(|setups| Ok(setups.contains_key(record)))
            .unwrap_or(false)
    }
    /// A setup step, if this setup is held and began it.
    pub(crate) fn step(&self, record: &str, phase: &str) -> Option<Step> {
        self.with(|setups| {
            Ok(setups
                .get(record)
                .and_then(|setup| setup.media.get(phase))
                .map(Media::step))
        })
        .ok()
        .flatten()
    }
    pub(crate) fn set_activation_audience(
        &self,
        record: &str,
        effect: &str,
        capture: &str,
    ) -> Result<()> {
        self.with(|setups| {
            let setup = setups.get_mut(record).ok_or_else(Error::forbidden)?;
            match &setup.activation_audience {
                Some((old_effect, old)) if old_effect == effect && old == capture => Ok(()),
                Some(_) => Err(Error::new("conflict", "Replacement audience differs")),
                None => {
                    setup.activation_audience = Some((effect.to_owned(), capture.to_owned()));
                    Ok(())
                }
            }
        })
    }
    /// The activation's audience capture and its effect.
    pub(crate) fn activation_audience(&self, record: &str) -> Option<(String, String)> {
        self.with(|setups| {
            Ok(setups
                .get(record)
                .and_then(|setup| setup.activation_audience.clone()))
        })
        .ok()
        .flatten()
    }
    /// Media steps begun, and the attempt and effect of `phase` if begun.
    #[cfg(test)]
    pub(crate) fn begun_media(
        &self,
        record: &str,
        phase: &str,
    ) -> (usize, Option<(String, String)>) {
        self.with(|setups| {
            Ok(setups.get(record).map_or((0, None), |setup| {
                let ids = setup
                    .media
                    .get(phase)
                    .map(|step| (step.attempt.clone(), step.effect.clone()));
                let begun = setup
                    .media
                    .keys()
                    .filter(|phase| MEDIA_PHASES.contains(phase))
                    .count();
                (begun, ids)
            }))
        })
        .unwrap_or((0, None))
    }
    /// Forget a setup that ended, whichever way.
    pub(crate) fn end(&self, record: &str) {
        let _ = self.with(|setups| {
            if setups.remove(record).is_some() {
                self.publish_commit(setups, record);
            }
            Ok(())
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn steps_run_once_in_order_and_confirm_once() {
        let m = SetupMemory::default();
        assert_eq!(
            m.begin_media("r", "activate", Some("attach"), "a2", "e2", "x")
                .unwrap_err()
                .code,
            "not-ready"
        );
        m.begin_media("r", "attach", None, "a1", "e1", "x").unwrap();
        assert_eq!(
            m.begin_media("r", "attach", None, "a9", "e9", "x")
                .unwrap_err()
                .code,
            "reconciliation-required"
        );
        assert!(m.media_pending("r", "attach", "a1", "e1", "x"));
        assert!(m
            .confirm_media("r", "attach", "a1", "e1", "x", "x")
            .unwrap());
        assert!(!m
            .confirm_media("r", "attach", "a1", "e1", "x", "x")
            .unwrap());
        assert!(m
            .confirm_media("r", "attach", "a1", "e1", "x", "y")
            .is_err());
        assert!(m
            .confirm_media("r", "attach", "a1", "e9", "x", "x")
            .is_err());
        m.begin_media("r", "activate", Some("attach"), "a2", "e2", "x")
            .unwrap();
        assert_eq!(m.confirmed_media("r", &["attach", "activate"]), 1);
        m.end("r");
        assert_eq!(m.confirmed_media("r", &["attach"]), 0);
    }

    #[test]
    fn the_commit_is_held_once_confirmed_once_and_seen_without_a_lock() {
        let m = SetupMemory::default();
        let mut previous = None;
        for phase in ["allocate", "start", "attach", "activate", "readiness"] {
            assert_eq!(
                m.begin_commit("r", "c", "ec", "x").unwrap_err().code,
                if previous.is_none() {
                    "forbidden"
                } else {
                    "not-ready"
                }
            );
            m.begin_media("r", phase, previous, phase, phase, "x")
                .unwrap();
            m.confirm_media("r", phase, phase, phase, "x", "o").unwrap();
            previous = Some(phase);
        }
        let epoch = commit_epoch();
        m.begin_commit("r", "c", "ec", "x").unwrap();
        assert!(commit_epoch() > epoch);
        assert!(m
            .commit_view("r")
            .is_some_and(|step| step.observation.is_none()));
        assert_eq!(
            m.begin_commit("r", "c", "ec", "x").unwrap_err().code,
            "reconciliation-required"
        );
        assert!(m
            .confirm_commit("r", "c", "ec", "x", "moved", Some("audience"))
            .unwrap());
        // A late capture replays: the same changes nothing, another conflicts.
        assert!(!m
            .confirm_commit("r", "c", "ec", "x", "moved", Some("audience"))
            .unwrap());
        assert!(m
            .confirm_commit("r", "c", "ec", "x", "other", None)
            .is_err());
        assert!(m
            .confirm_commit("r", "c", "e9", "x", "moved", None)
            .is_err());
        assert_eq!(m.commit_audience("r").as_deref(), Some("audience"));
        assert_eq!(
            m.commit_view("r")
                .and_then(|step| step.observation.clone())
                .as_deref(),
            Some("moved")
        );
        assert_eq!(m.confirmed_setup("r").map(|setup| setup.len()), Some(3));
        m.end("r");
        assert!(m.commit_view("r").is_none());
    }
}

#[cfg(test)]
impl SetupMemory {
    /// Change the held commit (attempt, observation, lost outcome) as a
    /// foreign or changed ledger would, for tests of readers that must refuse it.
    pub(crate) fn change_commit_for_test(
        &self,
        record: &str,
        attempt: Option<&str>,
        observation: Option<&str>,
        unknown: bool,
    ) {
        let _ = self.with(|setups| {
            if let Some(step) = setups
                .get_mut(record)
                .and_then(|setup| setup.media.get_mut("commit"))
            {
                if let Some(attempt) = attempt {
                    step.attempt = attempt.to_owned();
                }
                if let Some(observation) = observation {
                    step.observation = Some(observation.to_owned());
                }
                step.unknown |= unknown;
            }
            self.publish_commit(setups, record);
            Ok(())
        });
    }
    pub(crate) fn foreign_commit_attempt_for_test(&self, record: &str, attempt: &str) {
        self.change_commit_for_test(record, Some(attempt), None, false);
    }
    /// Every held step of `phase`, over all setups, for tests.
    pub(crate) fn held_for_test(&self, phase: &str) -> Vec<Step> {
        self.with(|setups| {
            Ok(setups
                .values()
                .filter_map(|setup| setup.media.get(phase))
                .map(Media::step)
                .collect())
        })
        .unwrap_or_default()
    }
}
