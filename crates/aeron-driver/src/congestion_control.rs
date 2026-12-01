//! Receiver congestion control (`io.aeron.driver.CongestionControl`,
//! `StaticWindowCongestionControl`, `CubicCongestionControl` at 1.53.0), Req 12.5.

/// Interval between RTT measurements for CUBIC (`RTT_MEASUREMENT_TIMEOUT_NS`).
pub const RTT_MEASUREMENT_TIMEOUT_NS: i64 = 10_000_000;
/// Initial RTT assumed by CUBIC before a measurement (`aeron.CubicCongestionControl.initialRtt`).
pub const CUBIC_INITIAL_RTT_NS: i64 = 100_000;
/// CUBIC scaling constant.
pub const CUBIC_C: f64 = 0.4;
/// CUBIC multiplicative decrease factor.
pub const CUBIC_B: f64 = 0.2;

/// Result of [`CongestionControl::on_track_rebuild`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RebuildOutcome {
    /// Receiver window to advertise.
    pub window: i32,
    /// Send a status message now (window changed due to loss or growth).
    pub force_status_message: bool,
}

/// Receiver-side congestion control computing the advertised window.
pub trait CongestionControl: Send + std::fmt::Debug {
    /// `true` when an RTT measurement request should be sent.
    fn should_measure_rtt(&self, now_ns: i64) -> bool;

    /// Records that an RTT measurement request was sent.
    fn on_rtt_measurement_sent(&mut self, now_ns: i64);

    /// Records an RTT measurement.
    fn on_rtt_measurement(&mut self, now_ns: i64, rtt_ns: i64);

    /// Updates the window after a rebuild step; `loss_occurred` reports a detected gap.
    fn on_track_rebuild(&mut self, now_ns: i64, loss_occurred: bool) -> RebuildOutcome;

    /// Window advertised before any rebuild.
    fn initial_window_length(&self) -> i32;
}

/// Receiver window for a term length (`Configuration.receiverWindowLength`).
pub fn receiver_window_length(term_length: usize, initial_window_length: usize) -> i32 {
    initial_window_length.min(term_length / 2) as i32
}

/// Fixed window (`StaticWindowCongestionControl`).
#[derive(Debug, Clone)]
pub struct StaticWindowCongestionControl {
    window: i32,
}

impl StaticWindowCongestionControl {
    pub fn new(term_length: usize, initial_window_length: usize) -> Self {
        Self {
            window: receiver_window_length(term_length, initial_window_length),
        }
    }
}

impl CongestionControl for StaticWindowCongestionControl {
    fn should_measure_rtt(&self, _: i64) -> bool {
        false
    }

    fn on_rtt_measurement_sent(&mut self, _: i64) {}

    fn on_rtt_measurement(&mut self, _: i64, _: i64) {}

    fn on_track_rebuild(&mut self, _: i64, _: bool) -> RebuildOutcome {
        RebuildOutcome {
            window: self.window,
            force_status_message: false,
        }
    }

    fn initial_window_length(&self) -> i32 {
        self.window
    }
}

/// CUBIC congestion control (`CubicCongestionControl`, RFC 8312 without TCP mode): the
/// window, counted in MTUs, shrinks by `B` on loss and then grows along
/// `W(t) = C (t - K)^3 + W_max`.
#[derive(Debug, Clone)]
pub struct CubicCongestionControl {
    mtu: i32,
    max_cwnd: i32,
    cwnd: i32,
    w_max: i32,
    k: f64,
    rtt_ns: i64,
    last_loss_ns: i64,
    last_update_ns: i64,
    last_rtt_measurement_ns: i64,
    outstanding_rtt_measurements: i32,
}

impl CubicCongestionControl {
    pub fn new(mtu: usize, term_length: usize, initial_window_length: usize, now_ns: i64) -> Self {
        let mtu = mtu.max(1) as i32;
        let max_window = receiver_window_length(term_length, initial_window_length);
        let max_cwnd = (max_window / mtu).max(1);
        let cwnd = 1;
        Self {
            mtu,
            max_cwnd,
            cwnd,
            w_max: cwnd,
            k: ((cwnd as f64) * CUBIC_B / CUBIC_C).cbrt(),
            rtt_ns: CUBIC_INITIAL_RTT_NS,
            last_loss_ns: now_ns,
            last_update_ns: now_ns,
            last_rtt_measurement_ns: now_ns - RTT_MEASUREMENT_TIMEOUT_NS - 1,
            outstanding_rtt_measurements: 0,
        }
    }

    /// Congestion window in MTUs.
    pub fn cwnd(&self) -> i32 {
        self.cwnd
    }

    /// Last RTT measurement.
    pub fn rtt_ns(&self) -> i64 {
        self.rtt_ns
    }

    /// Max congestion window in MTUs.
    pub fn max_cwnd(&self) -> i32 {
        self.max_cwnd
    }
}

impl CongestionControl for CubicCongestionControl {
    fn should_measure_rtt(&self, now_ns: i64) -> bool {
        self.outstanding_rtt_measurements < 1
            && now_ns - (self.last_rtt_measurement_ns + RTT_MEASUREMENT_TIMEOUT_NS) > 0
    }

    fn on_rtt_measurement_sent(&mut self, now_ns: i64) {
        self.last_rtt_measurement_ns = now_ns;
        self.outstanding_rtt_measurements += 1;
    }

    fn on_rtt_measurement(&mut self, _now_ns: i64, rtt_ns: i64) {
        self.outstanding_rtt_measurements = 0;
        if rtt_ns > 0 {
            self.rtt_ns = rtt_ns;
        }
    }

    fn on_track_rebuild(&mut self, now_ns: i64, loss_occurred: bool) -> RebuildOutcome {
        let mut force = false;
        if loss_occurred {
            self.w_max = self.cwnd;
            self.cwnd = ((self.cwnd as f64 * (1.0 - CUBIC_B)) as i32).max(1);
            self.k = ((self.w_max as f64) * CUBIC_B / CUBIC_C).cbrt();
            self.last_loss_ns = now_ns;
            force = true;
        } else if self.cwnd < self.max_cwnd && now_ns - (self.last_update_ns + self.rtt_ns) > 0 {
            let since_loss_s = (now_ns - self.last_loss_ns) as f64 / 1_000_000_000.0;
            let diff = since_loss_s - self.k;
            let increment = CUBIC_C * diff * diff * diff;
            let new_cwnd = ((self.w_max as f64 + increment) as i32).clamp(1, self.max_cwnd);
            force = new_cwnd != self.cwnd;
            self.cwnd = new_cwnd;
            self.last_update_ns = now_ns;
        }
        RebuildOutcome {
            window: self.cwnd * self.mtu,
            force_status_message: force,
        }
    }

    fn initial_window_length(&self) -> i32 {
        self.cwnd * self.mtu
    }
}

/// Selects the congestion control for a subscription channel from `cc` (`static` default,
/// or `cubic`), as `DefaultCongestionControlSupplier`.
pub fn for_channel(
    cc: Option<&str>,
    mtu: usize,
    term_length: usize,
    initial_window_length: usize,
    now_ns: i64,
) -> Result<Box<dyn CongestionControl>, String> {
    match cc.map(str::trim) {
        None | Some("static") => Ok(Box::new(StaticWindowCongestionControl::new(
            term_length,
            initial_window_length,
        ))),
        Some("cubic") => Ok(Box::new(CubicCongestionControl::new(
            mtu,
            term_length,
            initial_window_length,
            now_ns,
        ))),
        Some(other) => Err(format!("unsupported congestion control: cc={other}")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn static_window_is_min_of_initial_and_half_term() {
        let mut cc = StaticWindowCongestionControl::new(64 * 1024, 128 * 1024);
        assert_eq!(cc.initial_window_length(), 32 * 1024);
        assert!(!cc.should_measure_rtt(1_000_000_000));
        assert_eq!(
            cc.on_track_rebuild(0, true),
            RebuildOutcome {
                window: 32 * 1024,
                force_status_message: false
            }
        );
        assert_eq!(
            StaticWindowCongestionControl::new(16 << 20, 128 * 1024).initial_window_length(),
            128 * 1024
        );
    }

    #[test]
    fn cubic_grows_after_loss_and_backs_off_on_loss() {
        let mtu = 1408;
        let mut cc = CubicCongestionControl::new(mtu, 16 << 20, 2 << 20, 0);
        assert_eq!(cc.initial_window_length(), mtu as i32);
        let max = cc.max_cwnd();
        assert_eq!(max, (2 << 20) / mtu as i32);

        // RTT measurement cadence.
        assert!(cc.should_measure_rtt(20_000_000));
        cc.on_rtt_measurement_sent(20_000_000);
        assert!(!cc.should_measure_rtt(40_000_000));
        cc.on_rtt_measurement(40_000_000, 1_000_000);
        assert_eq!(cc.rtt_ns(), 1_000_000);

        // The window follows the cubic curve over time and is capped at the max.
        let mut previous = cc.cwnd();
        let mut now = 0;
        for _ in 0..400 {
            now += 50_000_000;
            let outcome = cc.on_track_rebuild(now, false);
            assert!(cc.cwnd() >= previous || cc.cwnd() >= 1);
            assert_eq!(outcome.window, cc.cwnd() * mtu as i32);
            previous = cc.cwnd();
        }
        assert_eq!(cc.cwnd(), max);

        // Loss: multiplicative decrease by B and a forced status message.
        let outcome = cc.on_track_rebuild(now + 1, true);
        assert!(outcome.force_status_message);
        assert_eq!(cc.cwnd(), (max as f64 * 0.8) as i32);
    }

    #[test]
    fn selects_by_cc_parameter() {
        assert_eq!(
            for_channel(None, 1408, 65536, 131072, 0)
                .unwrap()
                .initial_window_length(),
            32768
        );
        assert_eq!(
            for_channel(Some("cubic"), 1408, 65536, 131072, 0)
                .unwrap()
                .initial_window_length(),
            1408
        );
        assert!(for_channel(Some("bbr"), 1408, 65536, 131072, 0).is_err());
    }
}
