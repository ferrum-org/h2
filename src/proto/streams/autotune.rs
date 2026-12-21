use super::store;
use crate::frame::StreamId;
use crate::proto::{WindowSize, MAX_WINDOW_SIZE};
use crate::{GrowthBudget, ReceiveAutotune};

use std::collections::VecDeque;
use std::time::Duration;
use tokio::time::Instant;

const RTT_FLOOR: Duration = Duration::from_millis(1);
const RTT_PROBE_AFTER: Duration = Duration::from_secs(10);
const RTT_SOFT_FOR: Duration = Duration::from_secs(3);
const RATE_ROUNDS: usize = 6;
const FLAT_ROUNDS: u8 = 3;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Gain(u64, u64);

const STARTUP_GAIN: Gain = Gain(4, 1);
const STEADY_GAIN: Gain = Gain(9, 8);
const SOFT_GAIN: Gain = Gain(1, 1);
const SEND_GAIN: Gain = Gain(2, 1);
const LONGEST_CREDIT_LOOP: Gain = Gain(8, 1);
const LEAST_STREAM_WINDOW: WindowSize = 32 * 1024;

#[derive(Debug, Default)]
pub(super) struct PathModel {
    round_start: Option<Instant>,
    round_bytes: u64,
    round_held: WindowSize,
    gap: Option<(u64, Duration)>,
    held: WindowSize,
    rates: [u64; RATE_ROUNDS],
    next: usize,
    full_rate: u64,
    flat_rounds: u8,
    full: bool,
}

impl PathModel {
    pub(super) fn begin(&mut self, now: Instant) {
        self.round_start.get_or_insert(now);
    }

    fn deliver(
        &mut self,
        bytes: WindowSize,
        held: WindowSize,
        now: Instant,
        rtt: Duration,
    ) -> Option<u64> {
        let start = *self.round_start.get_or_insert(now);
        self.round_bytes += u64::from(bytes);
        self.round_held = self.round_held.max(held);
        let elapsed = now.saturating_duration_since(start);
        if elapsed < rtt {
            return None;
        }
        let (bytes, span) = match self.gap.take() {
            Some((bytes, span)) => (bytes + self.round_bytes, span + elapsed),
            None => (self.round_bytes, elapsed),
        };
        if elapsed >= rtt * 2 {
            self.gap = Some((self.round_bytes, elapsed));
        }
        let rate = u128::from(bytes) * 1_000_000_000 / span.as_nanos().max(1);
        self.rates[self.next] = rate.min(u128::from(u64::MAX)) as u64;
        self.next = (self.next + 1) % RATE_ROUNDS;
        self.round_start = Some(now);
        self.round_bytes = 0;
        self.held = std::mem::take(&mut self.round_held);
        let max = self.max_rate();
        if !self.full {
            if max > self.full_rate.saturating_add(self.full_rate / 4) {
                self.full_rate = max;
                self.flat_rounds = 0;
            } else {
                self.flat_rounds += 1;
                self.full = self.flat_rounds >= FLAT_ROUNDS;
            }
        }
        Some(max)
    }

    fn max_rate(&self) -> u64 {
        self.rates.iter().copied().max().unwrap_or(0)
    }

    fn gain(&self, soft: bool) -> Gain {
        match (self.full, soft) {
            (true, true) => SOFT_GAIN,
            (true, false) => STEADY_GAIN,
            (false, _) => STARTUP_GAIN,
        }
    }
}

fn window_for(rate: u64, rtt: Duration, Gain(num, den): Gain) -> WindowSize {
    let bytes =
        u128::from(rate) * rtt.as_nanos() / 1_000_000_000 * u128::from(num) / u128::from(den);
    bytes.min(u128::from(MAX_WINDOW_SIZE)) as WindowSize
}

#[derive(Debug, Default)]
pub(super) struct MinRtt {
    min: Option<Duration>,
    confirmed: Option<Instant>,
}

impl MinRtt {
    pub(super) fn sample(&mut self, rtt: Duration, now: Instant) {
        let min = self.min.map_or(rtt, |min| min.min(rtt));
        if rtt <= min + min / 8 {
            self.confirmed = Some(now);
        }
        self.min = Some(min);
    }

    pub(super) fn probed(&mut self, rtt: Duration, now: Instant) {
        self.min = Some(rtt);
        self.confirmed = Some(now);
    }

    pub(super) fn probe_due(&self, now: Instant) -> bool {
        self.unconfirmed_for(now) >= RTT_PROBE_AFTER + RTT_SOFT_FOR
    }

    fn sized_since(&self, bound: Option<Instant>) -> bool {
        bound.map_or(false, |at| {
            self.confirmed.map_or(true, |confirmed| at >= confirmed)
        })
    }

    fn soft(&self, now: Instant) -> bool {
        let unconfirmed = self.unconfirmed_for(now);
        unconfirmed >= RTT_PROBE_AFTER && unconfirmed < RTT_PROBE_AFTER + RTT_SOFT_FOR
    }

    fn unconfirmed_for(&self, now: Instant) -> Duration {
        self.confirmed
            .map_or(Duration::ZERO, |at| now.saturating_duration_since(at))
    }

    fn min(&self) -> Option<Duration> {
        self.min.map(|rtt| rtt.max(RTT_FLOOR))
    }
}

#[derive(Debug)]
pub(super) struct Autotune {
    max_window: WindowSize,
    budget: GrowthBudget,
    held: usize,
    rtt: MinRtt,
    bound: Option<Instant>,
    connection: PathModel,
}

impl Autotune {
    pub(super) fn new(config: &ReceiveAutotune) -> Self {
        Autotune {
            max_window: config.max_window(),
            budget: config.budget().clone(),
            held: 0,
            rtt: MinRtt::default(),
            bound: None,
            connection: PathModel::default(),
        }
    }

    pub(super) fn rtt_sample(&mut self, rtt: Duration, now: Instant) {
        self.rtt.sample(rtt, now);
    }

    pub(super) fn rtt_probed(&mut self, rtt: Duration, now: Instant) {
        self.rtt.probed(rtt, now);
    }

    pub(super) fn rtt_probe_due(&self, now: Instant) -> bool {
        self.rtt.sized_since(self.bound) && self.rtt.probe_due(now)
    }

    pub(super) fn stream_window(
        &mut self,
        model: &mut PathModel,
        initial: WindowSize,
        (read, unclaimed): (WindowSize, WindowSize),
        now: Instant,
    ) -> Option<WindowSize> {
        let rtt = self.rtt.min()?;
        let rate = model.deliver(read, unclaimed, now, rtt)?;
        let gain = model.gain(self.rtt.soft(now));
        let window = window_for(rate, rtt, gain).saturating_add(model.held);
        let least = initial.min(LEAST_STREAM_WINDOW);
        if model.full && window > least {
            self.bound = Some(now);
        }
        Some(window.clamp(least, initial.max(self.max_window)))
    }

    pub(super) fn connection_window(
        &mut self,
        credited: WindowSize,
        now: Instant,
    ) -> Option<WindowSize> {
        let rtt = self.rtt.min()?;
        let rate = self.connection.deliver(credited, 0, now, rtt)?;
        Some(window_for(rate, rtt, STARTUP_GAIN).min(self.connection_limit()))
    }

    pub(super) fn grow(&mut self, want: WindowSize) -> WindowSize {
        let got = self.budget.take(want as usize);
        self.held += got;
        got as WindowSize
    }

    pub(super) fn give_back(&mut self, bytes: WindowSize) {
        self.held -= bytes as usize;
        self.budget.put(bytes as usize);
    }

    fn connection_limit(&self) -> WindowSize {
        let limit = (self.max_window as usize).saturating_add(self.budget.size());
        limit.min(MAX_WINDOW_SIZE as usize) as WindowSize
    }
}

impl Drop for Autotune {
    fn drop(&mut self) {
        self.budget.put(self.held);
    }
}

/// How much DATA each stream may have out: sent and not credited, or
/// assigned to be sent. A stream always has `floor`; past it, it borrows
/// from the connection's `budget`.
#[derive(Debug)]
pub(super) struct SendCap {
    floor: WindowSize,
    budget: u64,
    /// The sum of the streams' `send_growth`.
    lent: u64,
    /// Streams at their floor that wait for the budget, first come first
    /// served.
    waiting: VecDeque<StreamId>,
    /// The peer credits as it reads, so a stream goes on at any cap.
    early_credit: bool,
    /// The peer's SETTINGS_INITIAL_WINDOW_SIZE.
    peer_initial: WindowSize,
    rtt: MinRtt,
    bound: Option<Instant>,
}

/// What a peer that credits at half its window must be sent past the half.
const PAST_HALF: WindowSize = 16 * 1024;

impl SendCap {
    pub(super) fn new(
        floor: WindowSize,
        budget: Option<WindowSize>,
        peer_initial: WindowSize,
    ) -> Self {
        SendCap {
            floor,
            budget: budget.map_or(u64::MAX, u64::from),
            lent: 0,
            waiting: VecDeque::new(),
            early_credit: false,
            peer_initial,
            rtt: MinRtt::default(),
            bound: None,
        }
    }

    pub(super) fn peer_initial_window(&mut self, size: WindowSize) {
        self.peer_initial = size;
    }

    fn cap(&self, stream: &store::Ptr) -> WindowSize {
        self.floor.saturating_add(stream.send_growth)
    }

    /// The least a stream must borrow to be sure of credit. A peer may
    /// credit nothing before half its window is read (Chromium), and it
    /// looks like a stopped reader until then: less than this would leave
    /// it stuck.
    fn least_growth(&self) -> WindowSize {
        if self.early_credit {
            return 0;
        }
        (self.peer_initial / 2)
            .saturating_add(PAST_HALF)
            .saturating_sub(self.floor)
    }

    fn wanted_growth(&self, stream: &store::Ptr) -> WindowSize {
        let earned = stream.send_cap.saturating_sub(self.floor);
        earned.max(self.least_growth())
    }

    /// Whether the budget covers a first loan of the least growth. The only
    /// borrower gets it whatever the budget, or it would never go on.
    fn covers_least(&self) -> bool {
        self.lent == 0 || self.budget.saturating_sub(self.lent) >= u64::from(self.least_growth())
    }

    /// Lends to a stream held at its cap. One that needs the least growth
    /// waits its turn until the budget covers it.
    pub(super) fn borrow(&mut self, stream: &mut store::Ptr) {
        let first_loan = stream.send_growth == 0 && self.least_growth() > 0;
        if first_loan && !(self.waiting.is_empty() && self.covers_least()) {
            if !self.waiting.contains(&stream.id) {
                self.waiting.push_back(stream.id);
            }
            return;
        }
        self.lend(stream);
    }

    /// The next stream in the queue, once the budget covers it.
    pub(super) fn next_waiting(&mut self) -> Option<StreamId> {
        if self.covers_least() {
            self.waiting.pop_front()
        } else {
            None
        }
    }

    /// Lends `stream` what it wants as far as the budget goes, and never
    /// less than the least growth.
    pub(super) fn lend(&mut self, stream: &mut store::Ptr) {
        let free = self.budget.saturating_sub(self.lent);
        let least = self.least_growth().saturating_sub(stream.send_growth);
        let want = self
            .wanted_growth(stream)
            .saturating_sub(stream.send_growth);
        let lent = u64::from(want).min(free.max(u64::from(least)));
        stream.send_growth += lent as WindowSize;
        self.lent += lent;
    }

    /// Takes back what `stream` no longer wants, and never what it has out.
    /// It keeps only that when the budget is overdrawn, or when others wait
    /// and it has nothing out past its floor.
    fn take_back(&mut self, stream: &mut store::Ptr) {
        let out = (self.out(stream) - i64::from(self.floor)).max(0) as WindowSize;
        let others_first = out == 0 && !self.waiting.is_empty();
        let keep = if others_first || self.lent > self.budget {
            out
        } else {
            out.max(self.wanted_growth(stream))
        };
        let back = stream.send_growth.saturating_sub(keep);
        stream.send_growth -= back;
        self.lent -= u64::from(back);
    }

    /// `stream` sends no more.
    pub(super) fn release(&mut self, stream: &mut store::Ptr) {
        self.lent -= u64::from(std::mem::take(&mut stream.send_growth));
    }

    pub(super) fn rtt_sample(&mut self, rtt: Duration, now: Instant) {
        self.rtt.sample(rtt, now);
    }

    pub(super) fn rtt_probed(&mut self, rtt: Duration, now: Instant) {
        self.rtt.probed(rtt, now);
    }

    pub(super) fn rtt_probe_due(&self, now: Instant) -> bool {
        self.rtt.sized_since(self.bound) && self.rtt.probe_due(now)
    }

    /// `stream` wants more than its cap.
    pub(super) fn capped(&mut self, stream: &mut store::Ptr, now: Instant) {
        stream.send_limited = true;
        if stream.send_model.full {
            self.bound = Some(now);
        }
    }

    fn out(&self, stream: &store::Ptr) -> i64 {
        stream.send_unacked + i64::from(stream.send_flow.available().as_size())
    }

    pub(super) fn room(&self, stream: &store::Ptr) -> WindowSize {
        let room = i64::from(self.cap(stream)) - self.out(stream);
        room.clamp(0, i64::from(MAX_WINDOW_SIZE)) as WindowSize
    }

    pub(super) fn sent(&self, stream: &mut store::Ptr, len: WindowSize, now: Instant) {
        stream.send_unacked += i64::from(len);
        stream.send_model.begin(now);
    }

    /// A WINDOW_UPDATE of `credit` for `stream`.
    pub(super) fn credited(&mut self, stream: &mut store::Ptr, credit: WindowSize, now: Instant) {
        let sent = stream.send_unacked.clamp(0, i64::from(MAX_WINDOW_SIZE)) as WindowSize;
        // Peers that credit late return a quarter of the window or more at
        // once, x/net every 4 KiB. An increment past what was sent opens
        // the window (Chromium's, right after its HEADERS): nothing was read.
        self.early_credit |= credit <= sent && credit <= self.peer_initial / 8;
        stream.send_unacked -= i64::from(credit);
        self.follow_rate(stream, credit.min(sent), now);
        self.take_back(stream);
    }

    /// Moves `stream.send_cap`, what the stream's credit earns, after
    /// `acked` bytes of it.
    fn follow_rate(&self, stream: &mut store::Ptr, acked: WindowSize, now: Instant) {
        let Some(rtt) = self.rtt.min() else {
            return;
        };
        let Some(rate) = stream.send_model.deliver(acked, 0, now, rtt) else {
            return;
        };
        let model = window_for(rate, rtt, SEND_GAIN);
        let cap = self.cap(stream);
        let limited = std::mem::take(&mut stream.send_limited)
            && !stream.send_model.full
            && model < cap
            && window_for(rate, rtt, LONGEST_CREDIT_LOOP) >= cap;
        if rate < stream.send_paid / 2 {
            stream.send_cap = model;
            stream.send_paid = rate;
        } else if limited && rate >= stream.send_paid.saturating_add(stream.send_paid / 4) {
            let doubled = cap.saturating_mul(2);
            stream.send_cap = model.max(doubled.min(MAX_WINDOW_SIZE));
            stream.send_paid = rate;
        } else {
            stream.send_cap = stream.send_cap.max(model);
        }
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
    fn a_round_lasts_a_min_rtt_and_the_window_holds_four_rounds_until_the_rate_stops_rising() {
        let budget = GrowthBudget::new(1 << 30);
        let mut tune = autotune(1 << 30, &budget);
        let mut model = PathModel::default();
        let mut now = Instant::now();
        model.begin(now);
        assert_eq!(tune.stream_window(&mut model, 65535, (65535, 0), now), None);
        now += RTT - Duration::from_millis(1);
        assert_eq!(tune.stream_window(&mut model, 65535, (1, 0), now), None);
        now += Duration::from_millis(1);
        let grown = tune.stream_window(&mut model, 65535, (0, 0), now);
        assert_eq!(grown, Some(4 * 65536));
        for _ in 1..FLAT_ROUNDS {
            now += RTT;
            let window = tune
                .stream_window(&mut model, 65535, (65536, 0), now)
                .unwrap();
            assert!(window >= 2 * 65535, "{window}");
        }
        now += RTT;
        let steady = tune.stream_window(&mut model, 65535, (65536, 0), now);
        assert_eq!(steady, Some(65536 * 9 / 8));
    }

    #[test]
    fn a_rate_that_keeps_rising_keeps_the_startup_gain() {
        let budget = GrowthBudget::new(1 << 30);
        let mut tune = autotune(1 << 30, &budget);
        let mut model = PathModel::default();
        let mut now = Instant::now();
        model.begin(now);
        let mut read = 65536;
        for _ in 0..5 {
            now += RTT;
            let window = tune
                .stream_window(&mut model, 65535, (read, 0), now)
                .unwrap();
            assert_eq!(window, read * 4);
            read = window;
        }
    }

    #[test]
    fn a_slow_or_idle_reader_falls_to_the_least_window_once_its_fast_rounds_age_out() {
        let budget = GrowthBudget::new(1 << 30);
        let mut tune = autotune(1 << 30, &budget);
        let mut model = PathModel::default();
        let mut now = Instant::now();
        model.begin(now);
        now += RTT;
        assert!(
            tune.stream_window(&mut model, 65535, (1 << 20, 0), now)
                .unwrap()
                > 65535
        );
        for _ in 0..RATE_ROUNDS - 1 {
            now += RTT * 20;
            assert!(
                tune.stream_window(&mut model, 65535, (100, 0), now)
                    .unwrap()
                    > 65535
            );
        }
        now += RTT * 20;
        assert_eq!(
            tune.stream_window(&mut model, 65535, (100, 0), now),
            Some(LEAST_STREAM_WINDOW)
        );
    }

    #[test]
    fn a_window_below_the_initial_one_follows_the_rate_down_to_32_kib() {
        let budget = GrowthBudget::new(1 << 30);
        let mut tune = autotune(1 << 30, &budget);
        let mut model = PathModel::default();
        let mut now = Instant::now();
        model.begin(now);
        let mut window = 0;
        for _ in 0..FLAT_ROUNDS + 1 {
            now += RTT;
            window = tune
                .stream_window(&mut model, 65535, (40_000, 0), now)
                .unwrap();
        }
        assert_eq!(window, 45_000);
        assert_eq!(
            tune.stream_window(&mut model, 16_384, (40_000, 0), now + RTT),
            Some(45_000)
        );
        let mut slow = PathModel::default();
        slow.begin(now);
        for _ in 0..FLAT_ROUNDS + 1 {
            now += RTT;
            window = tune
                .stream_window(&mut slow, 65535, (10_000, 0), now)
                .unwrap();
        }
        assert_eq!(window, LEAST_STREAM_WINDOW);
        assert_eq!(
            tune.stream_window(&mut slow, 16_384, (10_000, 0), now + RTT),
            Some(16_384)
        );
    }

    #[test]
    fn a_burst_after_a_gap_is_measured_over_the_gap_too() {
        let budget = GrowthBudget::new(1 << 30);
        let mut tune = autotune(1 << 30, &budget);
        let mut model = PathModel::default();
        let mut now = Instant::now();
        model.begin(now);
        for _ in 0..FLAT_ROUNDS + 1 {
            now += RTT;
            tune.stream_window(&mut model, 65535, (10_000, 0), now);
        }
        now += RTT * 12;
        tune.stream_window(&mut model, 65535, (10_000, 0), now);
        now += RTT;
        let burst = tune.stream_window(&mut model, 65535, (120_000, 0), now);
        assert_eq!(burst, Some(LEAST_STREAM_WINDOW));
        now += RTT;
        let next = tune.stream_window(&mut model, 65535, (120_000, 0), now);
        assert_eq!(next, Some(135_000));
    }

    #[test]
    fn credit_the_reader_holds_back_is_added_to_the_window() {
        let budget = GrowthBudget::new(1 << 30);
        let mut tune = autotune(1 << 30, &budget);
        let mut model = PathModel::default();
        let mut now = Instant::now();
        model.begin(now);
        assert_eq!(
            tune.stream_window(&mut model, 65535, (30_000, 30_000), now),
            None
        );
        now += RTT;
        let window = tune.stream_window(&mut model, 65535, (35_536, 5_000), now);
        assert_eq!(window, Some(4 * 65536 + 30_000));
    }

    #[test]
    fn without_an_rtt_nothing_grows() {
        let budget = GrowthBudget::new(1 << 20);
        let mut tune = Autotune::new(&ReceiveAutotune::new(1 << 20, budget));
        let now = Instant::now();
        let mut model = PathModel::default();
        model.begin(now);
        let later = now + Duration::from_secs(1);
        assert_eq!(
            tune.stream_window(&mut model, 65535, (65535, 0), later),
            None
        );
    }

    #[test]
    fn growth_stops_at_the_maximum_window() {
        let budget = GrowthBudget::new(1 << 30);
        let mut tune = autotune(300_000, &budget);
        let mut model = PathModel::default();
        let now = Instant::now();
        model.begin(now);
        let grown = tune.stream_window(&mut model, 65535, (1 << 24, 0), now + RTT);
        assert_eq!(grown, Some(300_000));
    }

    #[test]
    fn the_min_rtt_falls_with_any_sample_and_rises_only_by_a_probe() {
        let mut rtt = MinRtt::default();
        let start = Instant::now();
        assert!(!rtt.probe_due(start + RTT_PROBE_AFTER * 10));
        rtt.sample(RTT * 2, start);
        rtt.sample(RTT, start + Duration::from_secs(1));
        assert_eq!(rtt.min(), Some(RTT));
        rtt.sample(RTT * 6, start + Duration::from_secs(2));
        assert_eq!(rtt.min(), Some(RTT));
        rtt.probed(RTT * 6, start + Duration::from_secs(3));
        assert_eq!(rtt.min(), Some(RTT * 6));
        rtt.sample(RTT * 3, start + Duration::from_secs(4));
        assert_eq!(rtt.min(), Some(RTT * 3));
        rtt.sample(Duration::from_micros(30), start + Duration::from_secs(5));
        assert_eq!(rtt.min(), Some(RTT_FLOOR));
    }

    #[test]
    fn a_probe_is_due_once_no_sample_came_near_the_min_for_a_while() {
        let mut rtt = MinRtt::default();
        let start = Instant::now();
        rtt.sample(RTT, start);
        rtt.sample(RTT * 9 / 8, start + RTT_PROBE_AFTER / 2);
        let confirmed = start + RTT_PROBE_AFTER / 2;
        for i in 1..20 {
            rtt.sample(RTT * 5 / 4, confirmed + Duration::from_millis(500 * i));
        }
        let due = confirmed + RTT_PROBE_AFTER + RTT_SOFT_FOR;
        assert!(!rtt.soft(confirmed + RTT_PROBE_AFTER - Duration::from_millis(1)));
        assert!(rtt.soft(confirmed + RTT_PROBE_AFTER));
        assert!(!rtt.probe_due(due - Duration::from_millis(1)));
        assert!(!rtt.soft(due));
        assert!(rtt.probe_due(due));
        rtt.probed(RTT * 5 / 4, due);
        assert!(!rtt.probe_due(due + RTT_PROBE_AFTER + RTT_SOFT_FOR - Duration::from_millis(1)));
    }

    #[test]
    fn a_sample_near_the_min_in_the_soft_spell_spares_the_probe() {
        let mut rtt = MinRtt::default();
        let start = Instant::now();
        rtt.sample(RTT, start);
        let soft = start + RTT_PROBE_AFTER + Duration::from_secs(1);
        assert!(rtt.soft(soft));
        rtt.sample(RTT * 9 / 8, soft);
        assert!(!rtt.soft(soft));
        assert!(!rtt.probe_due(start + RTT_PROBE_AFTER + RTT_SOFT_FOR));
    }

    #[test]
    fn in_the_soft_spell_a_steady_window_holds_one_round_of_its_rate() {
        let budget = GrowthBudget::new(1 << 30);
        let mut tune = autotune(1 << 30, &budget);
        let start = Instant::now();
        let mut model = PathModel::default();
        model.begin(start);
        let mut now = start;
        let mut window = None;
        for _ in 0..FLAT_ROUNDS + 1 {
            now += RTT;
            window = tune.stream_window(&mut model, 65535, (80_000, 0), now);
        }
        assert_eq!(window, Some(90_000));
        now = start + RTT_PROBE_AFTER;
        window = tune.stream_window(&mut model, 65535, (80_000, 0), now);
        assert_eq!(window, Some(80_000));
        now = start + RTT_PROBE_AFTER + RTT_SOFT_FOR;
        window = tune.stream_window(&mut model, 65535, (80_000, 0), now);
        assert_eq!(window, Some(90_000));
    }

    #[test]
    fn only_a_steady_window_its_rate_sized_since_the_min_was_confirmed_makes_a_probe_due() {
        let budget = GrowthBudget::new(1 << 30);
        let mut tune = autotune(1 << 30, &budget);
        let start = Instant::now();
        let due = start + RTT_PROBE_AFTER + RTT_SOFT_FOR;
        let mut model = PathModel::default();
        model.begin(start);
        let mut now = start;
        for _ in 0..FLAT_ROUNDS {
            now += RTT;
            tune.stream_window(&mut model, 65535, (1 << 20, 0), now);
        }
        assert!(!tune.rtt_probe_due(due));
        now += RTT;
        tune.stream_window(&mut model, 65535, (1 << 20, 0), now);
        assert!(tune.rtt_probe_due(due));
        tune.rtt_probed(RTT, due);
        let mut slow = PathModel::default();
        slow.begin(due);
        now = due;
        for _ in 0..FLAT_ROUNDS + 2 {
            now += RTT;
            let window = tune.stream_window(&mut slow, 65535, (100, 0), now);
            assert_eq!(window, Some(LEAST_STREAM_WINDOW));
        }
        assert!(!tune.rtt_probe_due(due + RTT_PROBE_AFTER + RTT_SOFT_FOR));
    }

    #[test]
    fn growth_comes_from_the_budget_and_returns_on_drop() {
        let budget = GrowthBudget::new(200_000);
        let mut tune = autotune(1 << 20, &budget);
        assert_eq!(tune.grow(150_000), 150_000);
        assert_eq!(tune.grow(150_000), 50_000);
        assert_eq!(budget.available(), 0);
        tune.give_back(1000);
        assert_eq!(budget.available(), 1000);
        drop(tune);
        assert_eq!(budget.available(), 200_000);
    }

    #[test]
    fn the_connection_window_holds_four_rounds_up_to_the_maximum_and_budget() {
        let budget = GrowthBudget::new(1 << 20);
        let mut tune = autotune(1 << 20, &budget);
        let now = Instant::now();
        tune.connection.begin(now);
        assert_eq!(tune.connection_window(500_000, now + RTT), Some(2_000_000));
        let flood = tune.connection_window(1 << 30, now + RTT * 2);
        assert_eq!(flood, Some(2 << 20));
    }
}
