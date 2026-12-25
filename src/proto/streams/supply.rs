use super::WindowSize;

use std::collections::VecDeque;
use tokio::time::Instant;

const PAUSED_PART: u32 = 8;

#[derive(Debug, Default)]
pub(super) struct Supply {
    later: VecDeque<WindowSize>,
    later_sum: WindowSize,
    round: Option<Instant>,
    spent: Option<Instant>,
    before_growth: usize,
}

impl Supply {
    pub fn granted(&mut self, credit: WindowSize, left: WindowSize) {
        if left == 0 {
            self.pass(true);
        } else {
            self.later.push_back(credit);
            self.later_sum += credit;
        }
    }

    pub fn arrived(&mut self, left: WindowSize, reader_waits: bool) -> bool {
        let round = *self.round.get_or_insert_with(Instant::now);
        let paused = self.spent.take().is_some_and(|spent| {
            let now = Instant::now();
            self.round = Some(now);
            reader_waits && (now - spent) * PAUSED_PART > now - round
        });
        let starved = paused && self.before_growth == 0;
        if starved {
            self.before_growth = self.later.len() + 2;
        }
        while left <= self.later_sum {
            let Some(credit) = self.later.pop_front() else {
                break;
            };
            self.pass(left == self.later_sum);
            self.later_sum -= credit;
        }
        starved
    }

    fn pass(&mut self, spent: bool) {
        let now = Instant::now();
        if spent {
            self.spent = Some(now);
        } else {
            self.round = Some(now);
        }
        self.before_growth = self.before_growth.saturating_sub(1);
    }
}
