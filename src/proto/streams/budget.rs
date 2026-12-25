use super::*;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::Relaxed, Ordering::SeqCst};
use std::sync::Arc;
use tokio::sync::Notify;
use tokio::time::Instant;

pub(super) const COPIED_PAST: WindowSize = 64 << 10;
const CONNECTIONS: usize = 16;
pub(super) const OWN: usize = 1 << 20;
const READ_WITHIN: Duration = Duration::from_secs(1);
const TIMED_EVERY: WindowSize = 64 << 10;
const FREELY: WindowSize = 1 << 20;
const WAITED_PART: u32 = 4;
const STREAM_PART: usize = 4;

#[derive(Debug)]
struct Pool {
    size: usize,
    used: AtomicUsize,
}

impl Pool {
    fn new(size: usize) -> Self {
        Pool {
            size,
            used: AtomicUsize::new(0),
        }
    }

    fn take(&self, most: usize) -> usize {
        let more = |used: usize| Some(used + most.min(self.size.saturating_sub(used)));
        let used = self.used.try_update(SeqCst, SeqCst, more);
        used.map_or(0, |used| most.min(self.size.saturating_sub(used)))
    }

    fn give(&self, bytes: usize) {
        self.used.fetch_sub(bytes, SeqCst);
    }

    fn free(&self) -> usize {
        self.size.saturating_sub(self.used.load(SeqCst))
    }
}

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

/// XRAY PATCH (section 31): how long a connection had nothing to read, counted
/// once one of its streams may hold 1 MiB.
#[derive(Debug, Default)]
pub(crate) struct NetworkWait {
    counted: AtomicBool,
    nanos: AtomicU64,
}

impl NetworkWait {
    pub(crate) fn is_counted(&self) -> bool {
        self.counted.load(Relaxed)
    }

    pub(crate) fn add(&self, waited: Duration) {
        self.nanos.fetch_add(waited.as_nanos() as u64, Relaxed);
    }

    fn total(&self) -> Duration {
        Duration::from_nanos(self.nanos.load(Relaxed))
    }
}

#[derive(Clone, Debug)]
pub(super) struct Account {
    budget: Arc<ReceiveBudget>,
    used: Arc<AtomicUsize>,
    own: Arc<AtomicUsize>,
    max: WindowSize,
    network_wait: Arc<NetworkWait>,
}

impl Account {
    pub(super) fn new(budget: Arc<ReceiveBudget>) -> Self {
        Account {
            budget,
            used: Default::default(),
            own: Default::default(),
            max: 0,
            network_wait: Default::default(),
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

    pub(super) fn count_waits_from(&self, start: WindowSize) {
        if start >= FREELY && start < self.max {
            self.network_wait.counted.store(true, Relaxed);
        }
    }

    pub(super) fn network_wait(&self) -> &Arc<NetworkWait> {
        &self.network_wait
    }

    fn growth_of(&self, growth: usize) -> usize {
        let room = self.budget.free() + 2 * growth;
        let shared = room.saturating_sub(self.used.load(SeqCst)) / STREAM_PART;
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
pub(super) struct Pace {
    read: WindowSize,
    since: Option<Instant>,
}

impl Pace {
    pub(super) fn keeps_up(&mut self, read: WindowSize, window: WindowSize) -> bool {
        let since = *self.since.get_or_insert_with(Instant::now);
        self.read = self.read.saturating_add(read);
        if self.read < window {
            return false;
        }
        let now = Instant::now();
        self.read = 0;
        self.since = Some(now);
        now - since < READ_WITHIN
    }
}

#[derive(Debug, Default)]
pub(super) struct Loan {
    account: Option<Account>,
    counted: WindowSize,
    growth: WindowSize,
    earned: WindowSize,
    read: WindowSize,
    timed: WindowSize,
    since: Option<Instant>,
    waited: Duration,
    dry: Option<Dry>,
}

/// The reader has read all there was.
#[derive(Debug)]
struct Dry {
    since: Instant,
    network_wait: Duration,
}

impl Loan {
    pub(super) fn earned(&self) -> WindowSize {
        self.earned
    }

    pub(super) fn growth(&self) -> WindowSize {
        self.growth
    }

    pub(super) fn ran_dry(&mut self, account: &Account) {
        if self.dry.is_none() && account.network_wait.is_counted() {
            self.dry = Some(Dry {
                since: Instant::now(),
                network_wait: account.network_wait.total(),
            });
        }
    }

    pub(super) fn arrived(&mut self, account: &Account) {
        if let Some(dry) = self.dry.take() {
            let network = account.network_wait.total() - dry.network_wait;
            self.waited += network.min(dry.since.elapsed());
        }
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
        read: WindowSize,
        held: WindowSize,
    ) -> WindowSize {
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

    pub(super) fn earn_twice(&mut self, start: WindowSize, account: &Account) -> WindowSize {
        let window = (start + self.growth).saturating_mul(2).min(account.max);
        self.earned = self.earned.max(window.saturating_sub(start));
        window
    }

    pub(super) fn weigh(&mut self, start: WindowSize, account: &Account, read: WindowSize) {
        let window = start + self.growth;
        self.read = self.read.saturating_add(read);
        if self.since.is_some() && self.read < window && self.read - self.timed < TIMED_EVERY {
            return;
        }
        self.timed = self.read;
        let now = Instant::now();
        let since = *self.since.get_or_insert(now);
        let took = now.duration_since(since);
        let slow = took >= READ_WITHIN;
        if !slow && self.read < window {
            return;
        }
        if slow {
            self.earned = self.earned.min(self.growth / 2);
        } else if window < FREELY || self.waited * WAITED_PART > took {
            if self.earn_twice(start, account) >= FREELY {
                account.network_wait.counted.store(true, Relaxed);
            }
        }
        self.since = Some(now);
        self.read = 0;
        self.timed = 0;
        self.waited = Duration::ZERO;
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
