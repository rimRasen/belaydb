//! Core of the durable execution engine.
//!
//! Architecture rule: this crate never touches the real clock, randomness,
//! the file system or threads' sleep directly. Everything nondeterministic
//! comes in through the traits in [`clock`] and [`rng`], so the deterministic
//! simulator (`engine-sim`) can drive it with fake time and seeded randomness.
//! `clippy.toml` enforces this by disallowing the std calls that would bypass it.

pub mod clock;
pub mod rng;

pub use clock::{Clock, ManualClock, SystemClock};
pub use rng::{RandomSource, SplitMix64};
