//! Deterministic simulation testing for the engine.
//!
//! Milestone M3 fills this in: a seeded scheduler, simulated workers that
//! crash at random points, a fault-injecting SQLite VFS that drops unsynced
//! writes on a simulated power cut, and a history checker for the guarantees
//! in `spec/guarantees.md`. Every failure must print the seed that reproduces it.

pub mod flows;
pub mod workload;

use belaydb_core::{ManualClock, SplitMix64};

/// Everything nondeterministic in one simulated run, derived from one seed.
#[derive(Debug)]
pub struct SimEnv {
    /// The seed this run was built from. Print it on failure.
    pub seed: u64,
    /// Simulated time.
    pub clock: ManualClock,
    /// Simulated randomness.
    pub rng: SplitMix64,
}

impl SimEnv {
    /// Fixed wall-clock start for every simulated run: 2026-01-01T00:00:00Z.
    pub const START_UNIX_MS: u64 = 1_767_225_600_000;

    /// Build a simulated environment from a seed.
    pub fn new(seed: u64) -> Self {
        Self {
            seed,
            clock: ManualClock::new(Self::START_UNIX_MS),
            rng: SplitMix64::from_seed(seed),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use belaydb_core::{Clock, RandomSource};

    #[test]
    fn same_seed_gives_identical_runs() {
        let run = |seed| {
            let mut env = SimEnv::new(seed);
            let mut trace = Vec::new();
            for _ in 0..50 {
                let jump = env.rng.next_below(1_000);
                env.clock.advance(std::time::Duration::from_millis(jump));
                trace.push(env.clock.now_unix_ms());
            }
            trace
        };
        assert_eq!(run(99), run(99));
        assert_ne!(run(99), run(100));
    }
}
