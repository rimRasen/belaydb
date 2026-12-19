//! Time, behind a trait so tests and the simulator control it.
//!
//! Two kinds of time, on purpose (PLAN.md §5.7):
//! - **Wall-clock** (`now_unix_ms`): meaningful across restarts, so it is what
//!   gets persisted (timer deadlines, lease expiry stored in the database).
//!   It can jump backward or forward (NTP correction, laptop sleep).
//! - **Monotonic** (`monotonic`): never goes backward, but means nothing
//!   after a restart. Used for in-process timing such as lease renewal.

use std::sync::Mutex;
use std::time::Duration;

/// Source of time for the engine.
pub trait Clock: Send + Sync {
    /// Wall-clock time in milliseconds since the Unix epoch. May jump.
    fn now_unix_ms(&self) -> u64;
    /// Time since an arbitrary origin fixed when the clock was created.
    /// Never decreases.
    fn monotonic(&self) -> Duration;
}

/// The real system clock. The only place the engine reads real time.
#[derive(Debug)]
pub struct SystemClock {
    origin: std::time::Instant,
}

impl SystemClock {
    /// Create a system clock whose monotonic origin is now.
    #[allow(clippy::disallowed_methods)] // the one sanctioned place
    pub fn new() -> Self {
        Self {
            origin: std::time::Instant::now(),
        }
    }
}

impl Default for SystemClock {
    fn default() -> Self {
        Self::new()
    }
}

impl Clock for SystemClock {
    #[allow(clippy::disallowed_methods)] // the one sanctioned place
    fn now_unix_ms(&self) -> u64 {
        let since_epoch = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            // A system clock set before 1970 is treated as the epoch itself.
            .unwrap_or(Duration::ZERO);
        u64::try_from(since_epoch.as_millis()).unwrap_or(u64::MAX)
    }

    #[allow(clippy::disallowed_methods)] // the one sanctioned place
    fn monotonic(&self) -> Duration {
        self.origin.elapsed()
    }
}

/// A clock moved only by hand. Used by tests and the simulator.
///
/// `advance` moves both kinds of time forward together. `set_wall_ms` moves
/// only wall-clock time, in either direction, to simulate clock jumps.
#[derive(Debug)]
pub struct ManualClock {
    state: Mutex<ManualState>,
}

#[derive(Debug, Clone, Copy)]
struct ManualState {
    wall_ms: u64,
    mono: Duration,
}

impl ManualClock {
    /// Create a manual clock at the given wall-clock time, monotonic zero.
    pub fn new(start_unix_ms: u64) -> Self {
        Self {
            state: Mutex::new(ManualState {
                wall_ms: start_unix_ms,
                mono: Duration::ZERO,
            }),
        }
    }

    /// Move both wall-clock and monotonic time forward by `by`.
    pub fn advance(&self, by: Duration) {
        let mut s = self.lock();
        let by_ms = u64::try_from(by.as_millis()).unwrap_or(u64::MAX);
        s.wall_ms = s.wall_ms.saturating_add(by_ms);
        s.mono = s.mono.saturating_add(by);
    }

    /// Jump wall-clock time to `unix_ms` (forward or backward).
    /// Monotonic time is unchanged, as on a real machine.
    pub fn set_wall_ms(&self, unix_ms: u64) {
        self.lock().wall_ms = unix_ms;
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, ManualState> {
        // A poisoned lock only means a test panicked mid-update; the state
        // is two plain integers and still usable.
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }
}

impl Clock for ManualClock {
    fn now_unix_ms(&self) -> u64 {
        self.lock().wall_ms
    }

    fn monotonic(&self) -> Duration {
        self.lock().mono
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn manual_clock_advances_both_times() {
        let c = ManualClock::new(1_000);
        c.advance(Duration::from_millis(250));
        assert_eq!(c.now_unix_ms(), 1_250);
        assert_eq!(c.monotonic(), Duration::from_millis(250));
    }

    #[test]
    fn wall_jump_backward_leaves_monotonic_alone() {
        let c = ManualClock::new(10_000);
        c.advance(Duration::from_secs(1));
        c.set_wall_ms(5_000);
        assert_eq!(c.now_unix_ms(), 5_000);
        assert_eq!(c.monotonic(), Duration::from_secs(1));
    }

    #[test]
    fn system_clock_monotonic_never_decreases() {
        let c = SystemClock::new();
        let mut prev = c.monotonic();
        for _ in 0..1_000 {
            let now = c.monotonic();
            assert!(now >= prev);
            prev = now;
        }
    }

    #[test]
    fn system_clock_wall_time_is_after_2020() {
        // 2020-01-01T00:00:00Z
        assert!(SystemClock::new().now_unix_ms() > 1_577_836_800_000);
    }
}
