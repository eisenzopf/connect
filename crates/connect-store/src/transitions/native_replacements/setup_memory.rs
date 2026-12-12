//! A replacement's setup steps, held in memory only.
//!
//! Setup is not a durable result. The in-process Core resources it prepares end
//! with the process, so after a restart there is nothing to resume: the client
//! retries with the same operation ID. Only acceptance, the switch-over and the
//! end of a replacement are written to the database.
use connect_protocol::{Error, Result};
use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

/// Replacements in setup at once. A full map refuses new setup.
const MAX_SETUPS: usize = 4_096;
/// Far beyond any replacement's own deadline: a setup this old was abandoned.
const ABANDONED: Duration = Duration::from_secs(600);

#[derive(Default)]
pub(crate) struct SetupMemory(Mutex<HashMap<String, Setup>>);

struct Setup {
    began: Instant,
    media: HashMap<&'static str, Media>,
    /// The activation's audience capture, as the commit reads it.
    activation_audience: Option<(String, String)>,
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
        let mut setups = self.0.lock().map_err(|_| Error::storage())?;
        act(&mut setups)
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
            Ok(setups
                .get_mut(record)
                .and_then(|setup| setup.media.get_mut(phase))
                .filter(|step| step.attempt == attempt && step.effect == effect)
                .is_some_and(|step| {
                    let pending = !step.unknown && step.observation.is_none();
                    step.unknown |= pending;
                    pending
                }))
        })
        .unwrap_or(false)
    }
    /// Whether this setup is held here. Without it, readers use the rows the
    /// switch-over wrote.
    /// The allocation and start the switch-over writes, in that order: only
    /// when both were confirmed and neither result was lost.
    pub(crate) fn confirmed_setup(&self, record: &str) -> Option<Vec<(&'static str, Step)>> {
        ["allocate", "start"]
            .into_iter()
            .map(|phase| {
                self.step(record, phase)
                    .filter(|step| !step.unknown && step.observation.is_some())
                    .map(|step| (phase, step))
            })
            .collect()
    }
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
                .map(|step| Step {
                    attempt: step.attempt.clone(),
                    effect: step.effect.clone(),
                    expected: step.expected.clone(),
                    observation: step.observation.clone(),
                    unknown: step.unknown,
                }))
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
        let _ = self.with(|setups| Ok(setups.remove(record)));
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
}

#[cfg(test)]
impl SetupMemory {
    /// Every held step of `phase`, over all setups, for tests.
    pub(crate) fn held_for_test(&self, phase: &str) -> Vec<Step> {
        self.with(|setups| {
            Ok(setups
                .values()
                .filter_map(|setup| setup.media.get(phase))
                .map(|step| Step {
                    attempt: step.attempt.clone(),
                    effect: step.effect.clone(),
                    expected: step.expected.clone(),
                    observation: step.observation.clone(),
                    unknown: step.unknown,
                })
                .collect())
        })
        .unwrap_or_default()
    }
}
