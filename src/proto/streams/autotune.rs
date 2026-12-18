use crate::proto::{WindowSize, MAX_WINDOW_SIZE};
use crate::{GrowthBudget, ReceiveAutotune};

use std::time::Duration;
use tokio::time::Instant;

const RTT_FLOOR: Duration = Duration::from_millis(1);
const RTT_BUCKET: Duration = Duration::from_secs(150);
const GROW_WITHIN_RTTS: u32 = 2;
const IDLE_AFTER_RTTS: u32 = 8;

#[derive(Debug, Default)]
pub(super) struct Epoch {
    start: Option<Instant>,
    bytes: u64,
}

impl Epoch {
    pub(super) fn begin(&mut self, now: Instant) {
        self.start.get_or_insert(now);
    }

    fn restart(&mut self, now: Instant) {
        self.start = Some(now);
        self.bytes = 0;
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Verdict {
    Grow,
    Shrink,
    Keep,
}

#[derive(Debug, Default)]
struct MinRtt {
    current: Option<Duration>,
    previous: Option<Duration>,
    bucket: Option<Instant>,
    latest: Option<Duration>,
}

impl MinRtt {
    fn sample(&mut self, rtt: Duration, now: Instant) {
        let age = self
            .bucket
            .map_or(RTT_BUCKET * 2, |at| now.saturating_duration_since(at));
        if age >= RTT_BUCKET * 2 {
            self.previous = None;
            self.current = None;
        } else if age >= RTT_BUCKET {
            self.previous = self.current.take();
        }
        if self.current.is_none() {
            self.bucket = Some(now);
        }
        self.current = Some(self.current.map_or(rtt, |min| min.min(rtt)));
        self.latest = Some(rtt);
    }

    fn judge(
        &self,
        epoch: &mut Epoch,
        window: WindowSize,
        bytes: WindowSize,
        now: Instant,
    ) -> Verdict {
        let start = *epoch.start.get_or_insert(now);
        epoch.bytes += u64::from(bytes);
        let elapsed = now.saturating_duration_since(start);
        let full = epoch.bytes >= u64::from(window);
        let Some(min) = self.min() else {
            if full {
                epoch.restart(now);
            }
            return Verdict::Keep;
        };
        if full && elapsed <= min * GROW_WITHIN_RTTS {
            epoch.restart(now);
            return Verdict::Grow;
        }
        let rtt = self.latest.map_or(min, |latest| latest.max(min));
        if !full && elapsed > rtt * IDLE_AFTER_RTTS {
            epoch.restart(now);
            return Verdict::Shrink;
        }
        if full {
            epoch.restart(now);
        }
        Verdict::Keep
    }

    fn min(&self) -> Option<Duration> {
        let min = match (self.current, self.previous) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        };
        min.map(|rtt| rtt.max(RTT_FLOOR))
    }
}

#[derive(Debug)]
pub(super) struct Autotune {
    max_window: WindowSize,
    budget: GrowthBudget,
    held: usize,
    rtt: MinRtt,
    connection: Epoch,
}

impl Autotune {
    pub(super) fn new(config: &ReceiveAutotune) -> Self {
        Autotune {
            max_window: config.max_window(),
            budget: config.budget().clone(),
            held: 0,
            rtt: MinRtt::default(),
            connection: Epoch::default(),
        }
    }

    pub(super) fn rtt_sample(&mut self, rtt: Duration, now: Instant) {
        self.rtt.sample(rtt, now);
    }

    pub(super) fn judge(
        &self,
        epoch: &mut Epoch,
        window: WindowSize,
        bytes: WindowSize,
        now: Instant,
    ) -> Verdict {
        self.rtt.judge(epoch, window, bytes, now)
    }

    pub(super) fn judge_connection(
        &mut self,
        window: WindowSize,
        bytes: WindowSize,
        now: Instant,
    ) -> Verdict {
        self.rtt.judge(&mut self.connection, window, bytes, now)
    }

    pub(super) fn grow(&mut self, window: WindowSize) -> WindowSize {
        let want = window.min(self.max_window.saturating_sub(window));
        let got = self.budget.take(want as usize);
        self.held += got;
        got as WindowSize
    }

    pub(super) fn give_back(&mut self, bytes: WindowSize) {
        self.held -= bytes as usize;
        self.budget.put(bytes as usize);
    }

    pub(super) fn connection_limit(&self) -> WindowSize {
        let limit = (self.max_window as usize).saturating_add(self.budget.size());
        limit.min(MAX_WINDOW_SIZE as usize) as WindowSize
    }
}

impl Drop for Autotune {
    fn drop(&mut self) {
        self.budget.put(self.held);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const RTT: Duration = Duration::from_millis(50);

    fn autotune(max: WindowSize, budget: &GrowthBudget) -> Autotune {
        let mut tune = Autotune::new(&ReceiveAutotune::new(max, budget.clone()));
        tune.rtt_sample(RTT, Instant::now());
        tune
    }

    #[test]
    fn a_window_consumed_within_two_rtts_grows_and_a_slower_one_does_not() {
        let budget = GrowthBudget::new(1 << 20);
        let tune = autotune(1 << 20, &budget);
        let start = Instant::now();
        let mut epoch = Epoch::default();
        epoch.begin(start);
        assert_eq!(tune.judge(&mut epoch, 65535, 32768, start), Verdict::Keep);
        let fast = start + RTT * 2;
        assert_eq!(tune.judge(&mut epoch, 65535, 32767, fast), Verdict::Grow);
        let slow = fast + RTT * 2 + Duration::from_millis(1);
        assert_eq!(tune.judge(&mut epoch, 65535, 65535, slow), Verdict::Keep);
    }

    #[test]
    fn without_an_rtt_nothing_grows() {
        let budget = GrowthBudget::new(1 << 20);
        let tune = Autotune::new(&ReceiveAutotune::new(1 << 20, budget));
        let now = Instant::now();
        let mut epoch = Epoch::default();
        epoch.begin(now);
        assert_eq!(tune.judge(&mut epoch, 65535, 65535, now), Verdict::Keep);
    }

    #[test]
    fn a_stream_that_leaves_its_window_unused_for_eight_rtts_shrinks() {
        let budget = GrowthBudget::new(1 << 20);
        let tune = autotune(1 << 20, &budget);
        let start = Instant::now();
        let mut epoch = Epoch::default();
        epoch.begin(start);
        let late = start + RTT * 8;
        assert_eq!(tune.judge(&mut epoch, 65535, 100, late), Verdict::Keep);
        let later = late + Duration::from_millis(1);
        assert_eq!(tune.judge(&mut epoch, 65535, 100, later), Verdict::Shrink);
    }

    #[test]
    fn a_window_limited_stream_behind_a_long_queue_keeps_its_window() {
        let budget = GrowthBudget::new(1 << 20);
        let mut tune = autotune(1 << 20, &budget);
        let start = Instant::now();
        tune.rtt_sample(RTT * 10, start);
        let mut epoch = Epoch::default();
        epoch.begin(start);
        let late = start + RTT * 9;
        assert_eq!(tune.judge(&mut epoch, 65535, 60000, late), Verdict::Keep);
        let full = start + RTT * 10;
        assert_eq!(tune.judge(&mut epoch, 65535, 5535, full), Verdict::Keep);
    }

    #[test]
    fn the_min_rtt_is_the_least_sample_of_up_to_two_buckets() {
        let mut rtt = MinRtt::default();
        let start = Instant::now();
        rtt.sample(RTT, start);
        rtt.sample(RTT * 3, start + Duration::from_secs(1));
        assert_eq!(rtt.min(), Some(RTT));
        rtt.sample(RTT * 2, start + RTT_BUCKET);
        assert_eq!(rtt.min(), Some(RTT));
        rtt.sample(RTT * 4, start + RTT_BUCKET * 2);
        assert_eq!(rtt.min(), Some(RTT * 2));
        rtt.sample(RTT * 5, start + RTT_BUCKET * 5);
        assert_eq!(rtt.min(), Some(RTT * 5));
        rtt.sample(Duration::from_micros(30), start + RTT_BUCKET * 5);
        assert_eq!(rtt.min(), Some(RTT_FLOOR));
    }

    #[test]
    fn growth_doubles_up_to_the_maximum_and_the_budget_and_returns_on_drop() {
        let budget = GrowthBudget::new(200_000);
        let mut tune = autotune(300_000, &budget);
        assert_eq!(tune.grow(65535), 65535);
        assert_eq!(tune.grow(131070), 131070);
        assert_eq!(tune.grow(262140), 3395);
        assert_eq!(budget.available(), 0);
        tune.give_back(1000);
        assert_eq!(budget.available(), 1000);
        drop(tune);
        assert_eq!(budget.available(), 200_000);
        let roomy = GrowthBudget::new(1 << 30);
        assert_eq!(autotune(300_000, &roomy).grow(262140), 300_000 - 262140);
    }
}
