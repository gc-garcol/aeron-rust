//! Idle strategies (Agrona `IdleStrategy` equivalents).

use std::time::Duration;

/// Strategy applied by an agent duty cycle when it performs little or no work.
pub trait IdleStrategy: Send {
    /// Idles if `work_count` is zero, otherwise resets the strategy.
    #[inline]
    fn idle_work(&mut self, work_count: i32) {
        if work_count > 0 {
            self.reset();
        } else {
            self.idle();
        }
    }

    /// Idles unconditionally (one step of the strategy).
    fn idle(&mut self);

    /// Resets internal state after work was done.
    fn reset(&mut self) {}

    /// Short name, as reported by Agrona (`"noop"`, `"spin"`, `"yield"`, `"sleep-ns"`,
    /// `"backoff"`).
    fn alias(&self) -> &'static str;
}

/// Does nothing; the duty cycle spins at full speed without a CPU hint.
#[derive(Debug, Default, Clone, Copy)]
pub struct NoOpIdleStrategy;

impl IdleStrategy for NoOpIdleStrategy {
    #[inline]
    fn idle(&mut self) {}

    fn alias(&self) -> &'static str {
        "noop"
    }
}

/// Busy-spins with a CPU spin-loop hint.
#[derive(Debug, Default, Clone, Copy)]
pub struct BusySpinIdleStrategy;

impl IdleStrategy for BusySpinIdleStrategy {
    #[inline]
    fn idle(&mut self) {
        std::hint::spin_loop();
    }

    fn alias(&self) -> &'static str {
        "spin"
    }
}

/// Yields the thread.
#[derive(Debug, Default, Clone, Copy)]
pub struct YieldingIdleStrategy;

impl IdleStrategy for YieldingIdleStrategy {
    #[inline]
    fn idle(&mut self) {
        std::thread::yield_now();
    }

    fn alias(&self) -> &'static str {
        "yield"
    }
}

/// Sleeps for a fixed period.
#[derive(Debug, Clone, Copy)]
pub struct SleepingIdleStrategy {
    period: Duration,
}

impl SleepingIdleStrategy {
    /// Default sleep period (1 ms), as in Agrona's `SleepingMillisIdleStrategy` default.
    pub const DEFAULT_SLEEP_PERIOD: Duration = Duration::from_millis(1);

    /// Creates a strategy sleeping for `period` when idle.
    pub fn new(period: Duration) -> Self {
        Self { period }
    }

    /// Sleep period.
    pub fn period(&self) -> Duration {
        self.period
    }
}

impl Default for SleepingIdleStrategy {
    fn default() -> Self {
        Self::new(Self::DEFAULT_SLEEP_PERIOD)
    }
}

impl IdleStrategy for SleepingIdleStrategy {
    fn idle(&mut self) {
        std::thread::sleep(self.period);
    }

    fn alias(&self) -> &'static str {
        "sleep-ns"
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BackoffState {
    NotIdle,
    Spinning,
    Yielding,
    Parking,
}

/// Spins, then yields, then parks with exponential backoff (Agrona `BackoffIdleStrategy`).
#[derive(Debug, Clone)]
pub struct BackoffIdleStrategy {
    max_spins: u64,
    max_yields: u64,
    min_park_period: Duration,
    max_park_period: Duration,
    state: BackoffState,
    spins: u64,
    yields: u64,
    park_period: Duration,
}

impl BackoffIdleStrategy {
    /// Agrona default max spins.
    pub const DEFAULT_MAX_SPINS: u64 = 10;
    /// Agrona default max yields.
    pub const DEFAULT_MAX_YIELDS: u64 = 5;
    /// Agrona default min park period (1 µs).
    pub const DEFAULT_MIN_PARK_PERIOD: Duration = Duration::from_micros(1);
    /// Agrona default max park period (1 ms).
    pub const DEFAULT_MAX_PARK_PERIOD: Duration = Duration::from_millis(1);

    /// Creates a backoff strategy.
    pub fn new(
        max_spins: u64,
        max_yields: u64,
        min_park_period: Duration,
        max_park_period: Duration,
    ) -> Self {
        Self {
            max_spins,
            max_yields,
            min_park_period,
            max_park_period: max_park_period.max(min_park_period),
            state: BackoffState::NotIdle,
            spins: 0,
            yields: 0,
            park_period: min_park_period,
        }
    }

    /// Current park period (exposed for tests and diagnostics).
    pub fn park_period(&self) -> Duration {
        self.park_period
    }
}

impl Default for BackoffIdleStrategy {
    fn default() -> Self {
        Self::new(
            Self::DEFAULT_MAX_SPINS,
            Self::DEFAULT_MAX_YIELDS,
            Self::DEFAULT_MIN_PARK_PERIOD,
            Self::DEFAULT_MAX_PARK_PERIOD,
        )
    }
}

impl IdleStrategy for BackoffIdleStrategy {
    fn idle(&mut self) {
        match self.state {
            BackoffState::NotIdle => {
                self.state = BackoffState::Spinning;
                self.spins += 1;
            }
            BackoffState::Spinning => {
                std::hint::spin_loop();
                self.spins += 1;
                if self.spins > self.max_spins {
                    self.state = BackoffState::Yielding;
                    self.yields = 0;
                }
            }
            BackoffState::Yielding => {
                self.yields += 1;
                if self.yields > self.max_yields {
                    self.state = BackoffState::Parking;
                    self.park_period = self.min_park_period;
                } else {
                    std::thread::yield_now();
                }
            }
            BackoffState::Parking => {
                std::thread::park_timeout(self.park_period);
                self.park_period = (self.park_period * 2).min(self.max_park_period);
            }
        }
    }

    fn reset(&mut self) {
        self.spins = 0;
        self.yields = 0;
        self.park_period = self.min_park_period;
        self.state = BackoffState::NotIdle;
    }

    fn alias(&self) -> &'static str {
        "backoff"
    }
}

impl IdleStrategy for Box<dyn IdleStrategy> {
    fn idle_work(&mut self, work_count: i32) {
        (**self).idle_work(work_count)
    }

    fn idle(&mut self) {
        (**self).idle()
    }

    fn reset(&mut self) {
        (**self).reset()
    }

    fn alias(&self) -> &'static str {
        (**self).alias()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn backoff_progresses_through_states_and_resets() {
        let mut s =
            BackoffIdleStrategy::new(2, 1, Duration::from_nanos(10), Duration::from_nanos(40));
        for _ in 0..10 {
            s.idle();
        }
        assert_eq!(s.state, BackoffState::Parking);
        assert_eq!(s.park_period(), Duration::from_nanos(40));
        s.idle_work(1);
        assert_eq!(s.state, BackoffState::NotIdle);
        assert_eq!(s.park_period(), Duration::from_nanos(10));
    }

    #[test]
    fn aliases() {
        assert_eq!(BusySpinIdleStrategy.alias(), "spin");
        assert_eq!(YieldingIdleStrategy.alias(), "yield");
        assert_eq!(SleepingIdleStrategy::default().alias(), "sleep-ns");
        assert_eq!(BackoffIdleStrategy::default().alias(), "backoff");
        assert_eq!(NoOpIdleStrategy.alias(), "noop");
    }
}
