use super::growth::Pool;
use super::*;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::sync::Arc;
use tokio::sync::Notify;
use tokio::time::Instant;

pub(super) const COPIED_PAST: WindowSize = 64 << 10;
pub(super) const WHOLE_FRAME: usize = 8 << 10;
const CONNECTIONS: usize = 16;
const OWN: usize = 1 << 20;
const READ_WITHIN: Duration = Duration::from_secs(1);
const FREELY: WindowSize = 1 << 20;
const READ_IN_ROUND_TRIPS: u32 = 2;

/// XRAY PATCH (section 31): memory for the DATA streams hold past their first
/// 64 KiB, shared by the connections given it.
#[derive(Debug)]
pub struct ReceiveBudget {
    pool: Pool,
    freed: Notify,
}

impl ReceiveBudget {
    /// A budget of `size` bytes.
    pub fn new(size: usize) -> Arc<Self> {
        Arc::new(ReceiveBudget {
            pool: Pool::new(size),
            freed: Notify::new(),
        })
    }

    /// The bytes no stream holds or may be sent.
    pub fn free(&self) -> usize {
        self.pool.free()
    }
}

/// XRAY PATCH (section 36): the use of a [`ReceiveBudget`] by a connection that
/// is not HTTP/2's, under the same rules.
#[derive(Debug)]
pub struct ReceiveAccount {
    account: Account,
    refused: Notify,
}

impl ReceiveAccount {
    /// A new connection's.
    pub fn new(budget: &Arc<ReceiveBudget>) -> Self {
        ReceiveAccount {
            account: Account::new(budget.clone()),
            refused: Notify::new(),
        }
    }

    /// How far a window that has grown by `growth` may be grown in all.
    pub fn growth(&self, growth: usize) -> usize {
        self.account.growth_of(growth)
    }

    /// Takes up to `most` bytes for the growth of a window.
    pub fn take_growth(&self, most: usize) -> usize {
        self.account.take_for_growth(most)
    }

    /// Takes up to `most` bytes for unread data.
    pub fn take_unread(&self, most: usize) -> usize {
        let taken = self
            .account
            .take_shared(self.account.unread_room().min(most));
        if taken < most {
            self.refused.notify_one();
        }
        taken
    }

    /// Waits until unread data was refused bytes and the budget has some again.
    pub async fn room(&self) {
        self.refused.notified().await;
        loop {
            let mut freed = std::pin::pin!(self.account.budget.freed.notified());
            freed.as_mut().enable();
            if self.account.unread_room() > 0 {
                return;
            }
            freed.await;
        }
    }

    /// Gives `bytes` taken before back.
    pub fn give(&self, bytes: usize) {
        self.account.give(bytes)
    }
}

#[derive(Clone, Debug)]
pub(super) struct Account {
    budget: Arc<ReceiveBudget>,
    used: Arc<AtomicUsize>,
    own: Arc<AtomicUsize>,
    max: WindowSize,
    round_trip: Option<Duration>,
}

impl Account {
    pub(super) fn new(budget: Arc<ReceiveBudget>) -> Self {
        Account {
            budget,
            used: Default::default(),
            own: Default::default(),
            max: 0,
            round_trip: None,
        }
    }

    pub(super) fn grow_to(&mut self, max: WindowSize) {
        self.max = max;
    }

    pub(super) fn max(&self) -> WindowSize {
        self.max
    }

    fn own_left(&self) -> usize {
        OWN - self.own.load(SeqCst)
    }

    fn credit_took(&mut self, took: Duration) {
        self.round_trip = Some(self.round_trip.map_or(took, |least| least.min(took)));
    }

    fn growth_of(&self, growth: usize) -> usize {
        let room = self.budget.free() + 2 * growth;
        let shared = room.saturating_sub(self.used.load(SeqCst)) / 6;
        shared.max(growth + self.own_left())
    }

    fn unread_room(&self) -> usize {
        (3 * self.budget.free()).saturating_sub(self.used.load(SeqCst)) / 4
    }

    pub(super) fn part(&self, most: WindowSize) -> u64 {
        let part = (self.budget.free() + self.used.load(SeqCst)) / CONNECTIONS;
        part.max(OWN).min(most as usize) as u64
    }

    fn take_for_growth(&self, most: usize) -> usize {
        let own = most.min(self.own_left());
        self.own.fetch_add(own, SeqCst);
        self.used.fetch_add(own, SeqCst);
        own + self.take_shared(most - own)
    }

    fn take_shared(&self, most: usize) -> usize {
        let taken = self.budget.pool.take(most);
        self.used.fetch_add(taken, SeqCst);
        taken
    }

    fn give(&self, bytes: usize) {
        let own = bytes.min(self.own.load(SeqCst));
        self.own.fetch_sub(own, SeqCst);
        self.used.fetch_sub(bytes, SeqCst);
        self.budget.pool.give(bytes - own);
        self.budget.freed.notify_waiters();
    }
}

#[derive(Debug, Default)]
pub(super) struct Loan {
    account: Option<Account>,
    counted: WindowSize,
    growth: WindowSize,
    earned: WindowSize,
    read: WindowSize,
    since: Option<Instant>,
    credit: Option<Credit>,
}

/// The oldest WINDOW_UPDATE whose bytes did not come yet.
#[derive(Debug)]
struct Credit {
    window_before: WindowSize,
    sent_at: Instant,
}

impl Loan {
    pub(super) fn earned(&self) -> WindowSize {
        self.earned
    }

    pub(super) fn growth(&self) -> WindowSize {
        self.growth
    }

    pub(super) fn credited(&mut self, window_before: WindowSize) {
        self.credit.get_or_insert_with(|| Credit {
            window_before,
            sent_at: Instant::now(),
        });
    }

    pub(super) fn resized(&mut self) {
        self.credit = None;
    }

    pub(super) fn arrived(&mut self, account: &mut Account, bytes: WindowSize) {
        let Some(credit) = &mut self.credit else {
            return;
        };
        if bytes <= credit.window_before {
            credit.window_before -= bytes;
            return;
        }
        account.credit_took(credit.sent_at.elapsed());
        self.credit = None;
    }

    pub(super) fn receive(&mut self, account: &Account, held: WindowSize) -> WindowSize {
        let need = held.saturating_sub(self.counted);
        if need == 0 {
            return 0;
        }
        let taken = account.take_shared(account.unread_room().min(need as usize)) as WindowSize;
        self.count(account, self.counted + taken);
        need - taken
    }

    pub(super) fn release(
        &mut self,
        account: &Account,
        start: WindowSize,
        read: WindowSize,
        held: WindowSize,
    ) -> WindowSize {
        self.weigh(start, account, read);
        let credit = self.resize(account, read);
        self.settle(held);
        credit
    }

    pub(super) fn inherit(
        &mut self,
        account: &Account,
        start: WindowSize,
        window: WindowSize,
    ) -> WindowSize {
        self.earned = window.min(account.max).saturating_sub(start);
        self.resize(account, 0)
    }

    pub(super) fn close(&mut self, held: WindowSize) {
        self.growth = 0;
        self.settle(held);
    }

    fn weigh(&mut self, start: WindowSize, account: &Account, read: WindowSize) {
        let (max, round_trip) = (account.max, account.round_trip);
        let now = Instant::now();
        let since = *self.since.get_or_insert(now);
        let window = start + self.growth;
        self.read = self.read.saturating_add(read);
        if now.duration_since(since) >= READ_WITHIN {
            self.earned = self.earned.min(self.growth / 2);
            self.since = Some(now);
            self.read = 0;
        } else if self.read >= window {
            let took = now.duration_since(since);
            let short = |round_trip| took < round_trip * READ_IN_ROUND_TRIPS;
            if window < FREELY || round_trip.is_some_and(short) {
                let window = window.saturating_mul(2).min(max);
                self.earned = self.earned.max(window.saturating_sub(start));
            }
            self.since = Some(now);
            self.read = 0;
        }
    }

    fn resize(&mut self, account: &Account, read: WindowSize) -> WindowSize {
        let allowed =
            (account.growth_of(self.growth as usize)).min(self.earned as usize) as WindowSize;
        if allowed <= self.growth {
            let back = read.min(self.growth - allowed);
            self.growth -= back;
            return read - back;
        }
        let covered = self.counted.saturating_sub(self.growth);
        let more = allowed - self.growth;
        let taken = account.take_for_growth(more.saturating_sub(covered) as usize) as WindowSize;
        self.count(account, self.counted + taken);
        let more = more.min(covered + taken);
        self.growth += more;
        read + more
    }

    fn count(&mut self, account: &Account, bytes: WindowSize) {
        self.counted = bytes;
        self.account.get_or_insert_with(|| account.clone());
    }

    fn settle(&mut self, held: WindowSize) {
        let counted = self.growth.max(held).min(self.counted);
        if counted == self.counted {
            return;
        }
        if let Some(account) = &self.account {
            account.give((self.counted - counted) as usize);
        }
        self.counted = counted;
    }
}

impl Drop for Loan {
    fn drop(&mut self) {
        self.close(0);
    }
}
