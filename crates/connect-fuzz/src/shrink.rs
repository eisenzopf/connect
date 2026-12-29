//! Delta debugging over a case's steps. The driver owns the (async) run, so
//! this is a plain state machine: ask for a candidate, run it, report whether
//! the same check still fails.
use crate::case::Case;

#[derive(Debug, Clone)]
pub struct Shrinker {
    best: Case,
    /// Size of the block of steps removed next, and where.
    block: usize,
    at: usize,
    pending: Option<Case>,
}

impl Shrinker {
    pub fn new(failing: Case) -> Self {
        let block = failing.steps.len().div_ceil(2).max(1);
        Self {
            best: failing,
            block,
            at: 0,
            pending: None,
        }
    }
    /// The next smaller case to try, or `None` when no step can be dropped.
    pub fn candidate(&mut self) -> Option<Case> {
        loop {
            if self.best.steps.len() <= 1 {
                return None;
            }
            if self.at >= self.best.steps.len() {
                if self.block == 1 {
                    return None;
                }
                self.block = self.block.div_ceil(2);
                self.at = 0;
                continue;
            }
            let end = (self.at + self.block).min(self.best.steps.len());
            let mut smaller = self.best.clone();
            smaller.steps.drain(self.at..end);
            // A step sent "with the next" needs a next step.
            if let Some(last) = smaller.steps.last_mut() {
                last.with_next = false;
            }
            self.pending = Some(smaller.clone());
            return Some(smaller);
        }
    }
    /// Report the last candidate: `true` when it still fails the same check.
    pub fn report(&mut self, still_fails: bool) {
        let Some(candidate) = self.pending.take() else {
            return;
        };
        if still_fails {
            self.best = candidate;
            // Same position now holds the following steps.
        } else {
            self.at += self.block;
        }
    }
    pub fn best(&self) -> &Case {
        &self.best
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn shrinks_to_the_two_steps_that_matter() {
        let case = crate::generate(
            11,
            &crate::Profile {
                steps: 40,
                ..Default::default()
            },
        );
        let (a, b) = (case.steps[7].clone(), case.steps[31].clone());
        let fails = |candidate: &Case| {
            let first = candidate.steps.iter().position(|step| *step == a);
            let second = candidate.steps.iter().rposition(|step| *step == b);
            matches!((first, second), (Some(x), Some(y)) if x < y)
        };
        assert!(fails(&case));
        let mut shrinker = Shrinker::new(case);
        let mut runs = 0;
        while let Some(candidate) = shrinker.candidate() {
            shrinker.report(fails(&candidate));
            runs += 1;
            assert!(runs < 500, "shrinking does not end");
        }
        assert!(fails(shrinker.best()));
        assert!(
            shrinker.best().steps.len() <= 3,
            "{}",
            shrinker.best().steps.len()
        );
    }
}
