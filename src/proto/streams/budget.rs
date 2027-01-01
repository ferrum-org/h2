use super::streams::Inner;
use super::*;
use std::cmp::Reverse;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::Relaxed, Ordering::SeqCst};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use tokio::sync::Notify;
use tokio::time::Instant;

pub(super) const COPIED_PAST: WindowSize = 64 << 10;
const CONNECTIONS: usize = 16;
pub(super) const OWN: usize = 1 << 20;
const OWN_OF_READERS: usize = 4 << 20;
const OWN_OF_A_READER: usize = 2 << 20;
const READ_WITHIN: Duration = Duration::from_secs(1);
const TIMED_EVERY: WindowSize = 64 << 10;
const FREELY: WindowSize = 1 << 20;
/// A shrinking window's bytes go back an eighth of it at a time.
const GIVEN_BACK_PART: usize = 8;
const WAITED_PART: u32 = 4;
const STREAM_PART: usize = 4;
const NOT_FOR_GROWTH: usize = 8;
const SHARE: usize = 256 << 10;
const FEW_STAND: usize = 8;
const COUNTED_EVERY: usize = 64 << 10;
const UNREAD_FOR: Duration = Duration::from_secs(30);
const TAKERS_ASKED_EVERY: Duration = Duration::from_secs(15);
const NEVER_READ: u64 = 1 << 20;
const ASKED_WHEN_FULL_EVERY: Duration = Duration::from_secs(2);

#[derive(Debug)]
struct Pool {
    size: usize,
    used: AtomicUsize,
    shared: OnceLock<Shared>,
}

struct Shared(Box<dyn Fn(usize) -> usize + std::marker::Send + Sync>);

impl std::fmt::Debug for Shared {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Shared")
    }
}

impl Pool {
    fn new(size: usize) -> Self {
        Pool {
            size,
            used: AtomicUsize::new(0),
            shared: OnceLock::new(),
        }
    }

    fn size_with(&self, used: usize) -> usize {
        let of_all = self.shared.get();
        of_all.map_or(self.size, |Shared(left)| left(used).min(self.size))
    }

    fn take(&self, most: usize) -> usize {
        let more = |used: usize| Some(used + most.min(self.size.saturating_sub(used)));
        let used = self.used.try_update(SeqCst, SeqCst, more);
        used.map_or(0, |used| most.min(self.size.saturating_sub(used)))
    }

    fn add(&self, bytes: usize) {
        self.used.fetch_add(bytes, SeqCst);
    }

    fn is_half_spent(&self) -> bool {
        let used = self.used.load(SeqCst);
        used >= self.size_with(used) / 2
    }

    fn is_full(&self) -> bool {
        let used = self.used.load(SeqCst);
        used >= self.size_with(used)
    }

    fn give(&self, bytes: usize) -> bool {
        let used = self.used.fetch_sub(bytes, SeqCst);
        let size = self.size_with(used - bytes);
        used >= size && used - bytes < size
    }

    fn free(&self) -> usize {
        let used = self.used.load(SeqCst);
        self.size_with(used).saturating_sub(used)
    }
}

/// XRAY PATCH (section 31): memory for the DATA streams hold unread, shared by
/// the connections given it.
#[derive(Debug)]
pub struct ReceiveBudget {
    stream_part: usize,
    pool: Pool,
    unread: Pool,
    most_unread: usize,
    promised: Pool,
    unread_seconds: u64,
    own: Option<Pool>,
    standing: AtomicUsize,
    silent: Mutex<Silent>,
    start: Instant,
    freed: Notify,
    holders: Mutex<BTreeMap<usize, Weak<Mutex<Inner>>>>,
    fullness_changed: Notify,
    watched: AtomicBool,
}

#[derive(Debug)]
pub(super) struct Unread {
    pub(super) since: u64,
    pub(super) held: WindowSize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct Turn {
    wait: u64,
    held: Reverse<WindowSize>,
    since: u64,
}

impl Unread {
    pub(super) fn turn(self, now: u64, unread_seconds: u64) -> Turn {
        Turn {
            wait: (self.since + unread_seconds).saturating_sub(now),
            held: Reverse(self.held),
            since: self.since,
        }
    }
}

pub(super) struct Taker {
    taken: Box<dyn Fn() -> u64 + std::marker::Send + Sync>,
    seen: Option<u64>,
    grown_at: Option<u64>,
}

impl Taker {
    pub(super) fn new(taken: Box<dyn Fn() -> u64 + std::marker::Send + Sync>) -> Self {
        Taker {
            taken,
            seen: None,
            grown_at: None,
        }
    }

    pub(super) fn has_taken(&mut self) -> bool {
        let taken = (self.taken)();
        self.seen.replace(taken) != Some(taken)
    }

    pub(super) fn grew(&mut self) {
        self.grown_at = None;
    }

    fn has_never_read(&self) -> bool {
        self.seen < Some(NEVER_READ)
    }

    fn has_taken_since_growth(&mut self, window: WindowSize) -> bool {
        let taken = (self.taken)();
        taken.saturating_sub(*self.grown_at.get_or_insert(taken)) >= u64::from(window)
    }
}

impl std::fmt::Debug for Taker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("Taker").field(&self.seen).finish()
    }
}

struct Watch<'a>(&'a ReceiveBudget);

impl Watch<'_> {
    async fn until_there_is_room(self) {
        let Watch(budget) = self;
        loop {
            let mut room = std::pin::pin!(budget.fullness_changed.notified());
            room.as_mut().enable();
            budget.ask_takers();
            let wait = if budget.unread.is_full() {
                (budget.cancel_longest_unread()).map(|turn| turn.min(ASKED_WHEN_FULL_EVERY))
            } else {
                if !budget.unread.is_half_spent() {
                    budget.pay_connections();
                    return;
                }
                Some(TAKERS_ASKED_EVERY)
            };
            if !budget.is_spent() {
                budget.pay_connections();
            }
            match wait {
                None => tokio::task::yield_now().await,
                Some(wait) => {
                    let _ = tokio::time::timeout(wait, room).await;
                }
            }
        }
    }
}

impl Drop for Watch<'_> {
    fn drop(&mut self) {
        self.0.watched.store(false, SeqCst);
    }
}

#[derive(Debug, Default)]
struct Silent {
    second: u64,
    this_second: usize,
    last_second: usize,
}

impl ReceiveBudget {
    /// A budget of `size` bytes.
    pub fn new(size: usize) -> Arc<Self> {
        Self::with_unread_for(size, UNREAD_FOR)
    }

    /// The same, but once full it resets streams unread for `unread_for`, not 30 s.
    pub fn with_unread_for(size: usize, unread_for: Duration) -> Arc<Self> {
        Self::with_stream_part(size, size, unread_for, STREAM_PART)
    }

    /// The same, but connections are refused credit only once `most_unread` bytes are
    /// unread, and a stream may take one part of `stream_part` of what is left, not a
    /// quarter: a small budget has few streams that need more than the others.
    pub fn with_stream_part(
        size: usize,
        most_unread: usize,
        unread_for: Duration,
        stream_part: usize,
    ) -> Arc<Self> {
        Self::with_own_for_all(size, most_unread, unread_for, stream_part, None)
    }

    /// The same, but `own` bytes are all that its connections have of their own past
    /// the budget, not 1 MiB each, and 4 MiB for streams that are read.
    pub fn with_own_for_all(
        size: usize,
        most_unread: usize,
        unread_for: Duration,
        stream_part: usize,
        own: Option<usize>,
    ) -> Arc<Self> {
        Arc::new(ReceiveBudget {
            stream_part,
            own: own.map(Pool::new),
            pool: Pool::new(size),
            unread: Pool::new(size),
            most_unread,
            promised: Pool::new(size),
            unread_seconds: unread_for.as_secs() + 1,
            standing: Default::default(),
            silent: Default::default(),
            start: Instant::now(),
            freed: Notify::new(),
            holders: Default::default(),
            fullness_changed: Notify::new(),
            watched: Default::default(),
        })
    }

    /// Memory for unread data shared with others than its connections: `left` is told
    /// what these hold unread each time that is counted, and says how much they may.
    pub fn share_unread(&self, left: impl Fn(usize) -> usize + std::marker::Send + Sync + 'static) {
        let _ = self.unread.shared.set(Shared(Box::new(left)));
    }

    /// The bytes no stream holds or may be sent.
    pub fn free(&self) -> usize {
        self.pool.free()
    }

    fn free_for_growth(&self) -> usize {
        self.free().saturating_sub(self.pool.size / NOT_FOR_GROWTH)
    }

    fn give(&self, bytes: usize) {
        self.pool.give(bytes);
        self.freed.notify_waiters();
    }

    fn is_spent(&self) -> bool {
        match self.unread.shared.get() {
            Some(_) => self.unread.is_full(),
            None => self.unread.used.load(SeqCst) >= self.most_unread,
        }
    }

    fn take_unread(&self, bytes: usize) {
        let was_full = self.unread.is_full();
        self.unread.add(bytes);
        if !was_full && self.unread.is_full() {
            self.fullness_changed.notify_waiters();
        }
    }

    fn give_unread(&self, bytes: usize) {
        if self.unread.give(bytes) {
            self.fullness_changed.notify_waiters();
        }
    }

    fn second(&self) -> u64 {
        self.start.elapsed().as_secs() + 1
    }

    /// How many connections use it.
    pub fn open_connections(&self) -> usize {
        self.holders.lock().unwrap().len()
    }

    fn watch(self: &Arc<Self>) {
        if self.watched.load(SeqCst) || self.watched.swap(true, SeqCst) {
            return;
        }
        let budget = self.clone();
        tokio::spawn(async move {
            Watch(&budget).until_there_is_room().await;
            while budget.unread.is_half_spent() && !budget.watched.swap(true, SeqCst) {
                Watch(&budget).until_there_is_room().await;
            }
        });
    }

    fn connections(&self) -> Vec<Arc<Mutex<Inner>>> {
        let holders = self.holders.lock().unwrap();
        holders.values().filter_map(Weak::upgrade).collect()
    }

    fn pay_connections(&self) {
        for connection in self.connections() {
            if let Ok(mut connection) = connection.lock() {
                connection.pay_connection();
            }
        }
    }

    fn ask_takers(&self) {
        let now = self.second();
        for connection in self.connections() {
            if let Ok(mut connection) = connection.lock() {
                connection.ask_takers(now);
            }
        }
    }

    fn cancel_longest_unread(&self) -> Option<Duration> {
        let now = self.second();
        let connections = self.connections();
        let first = connections.iter().filter_map(|connection| {
            let turn = connection.lock().ok()?.first_unread(now)?;
            Some((turn, connection))
        });
        let Some((turn, connection)) = first.min_by_key(|first| first.0) else {
            return Some(Duration::from_secs(self.unread_seconds));
        };
        if turn.wait > 0 {
            return Some(Duration::from_secs(turn.wait));
        }
        if let Ok(mut connection) = connection.lock() {
            connection.cancel_unread(turn, now);
        }
        None
    }

    fn fall_silent(&self, bytes: usize, now: Instant) -> u64 {
        let mut silent = self.silent.lock().unwrap();
        self.forget_silent(&mut silent, now);
        silent.this_second += bytes;
        silent.second
    }

    fn speak(&self, silent_since: u64, bytes: usize) {
        let mut silent = self.silent.lock().unwrap();
        match silent.second - silent_since {
            0 => silent.this_second -= bytes,
            1 => silent.last_second -= bytes,
            _ => self.pool.add(bytes),
        }
    }

    fn forget_silent(&self, silent: &mut Silent, now: Instant) {
        let second = now.duration_since(self.start).as_secs();
        let passed = second.saturating_sub(silent.second);
        if passed == 0 {
            return;
        }
        let mut forgotten = std::mem::take(&mut silent.last_second);
        let last = std::mem::take(&mut silent.this_second);
        if passed == 1 {
            silent.last_second = last;
        } else {
            forgotten += last;
        }
        silent.second = second;
        if forgotten > 0 {
            self.give(forgotten);
        }
    }
}

/// XRAY PATCH (section 36): the use of a [`ReceiveBudget`] by a connection that
/// is not HTTP/2's: the growth of its windows is taken from it as well.
#[derive(Debug)]
pub struct ReceiveAccount {
    budget: Arc<ReceiveBudget>,
    used: AtomicUsize,
    own: AtomicUsize,
    unread: AtomicUsize,
    refused: Notify,
}

impl ReceiveAccount {
    /// A new connection's.
    pub fn new(budget: &Arc<ReceiveBudget>) -> Self {
        ReceiveAccount {
            budget: budget.clone(),
            used: Default::default(),
            own: Default::default(),
            unread: Default::default(),
            refused: Notify::new(),
        }
    }

    /// How far a window that has grown by `growth` may be grown in all.
    pub fn growth(&self, growth: usize) -> usize {
        let room = self.budget.free() + 2 * growth;
        let shared = room.saturating_sub(self.used.load(SeqCst)) / self.budget.stream_part;
        shared.max(growth + self.own_left())
    }

    /// Takes up to `most` bytes for the growth of a window.
    pub fn take_growth(&self, most: usize) -> usize {
        let own = most.min(self.own_left());
        self.own.fetch_add(own, SeqCst);
        self.used.fetch_add(own, SeqCst);
        let promised = self.budget.promised.take(most - own);
        let shared = self.take_shared(promised);
        self.budget.promised.give(promised - shared);
        own + shared
    }

    /// Takes up to `most` bytes for unread data.
    pub fn take_unread(&self, most: usize) -> usize {
        let taken = self.take_shared(self.unread_room().min(most));
        self.unread.fetch_add(taken, SeqCst);
        self.budget.unread.add(taken);
        if taken < most {
            self.refused.notify_one();
        }
        taken
    }

    /// Waits until unread data was refused bytes and the budget has some again.
    pub async fn room(&self) {
        self.refused.notified().await;
        loop {
            let mut freed = std::pin::pin!(self.budget.freed.notified());
            freed.as_mut().enable();
            if self.unread_room() > 0 {
                return;
            }
            freed.await;
        }
    }

    /// Gives `bytes` taken before back.
    pub fn give(&self, bytes: usize) {
        let own = bytes.min(self.own.load(SeqCst));
        self.own.fetch_sub(own, SeqCst);
        self.used.fetch_sub(bytes, SeqCst);
        self.budget.give(bytes - own);
        let unread = (bytes - own).min(self.unread.load(SeqCst));
        self.unread.fetch_sub(unread, SeqCst);
        self.budget.give_unread(unread);
        self.budget.promised.give(bytes - own - unread);
    }

    fn own_left(&self) -> usize {
        OWN - self.own.load(SeqCst)
    }

    fn unread_room(&self) -> usize {
        (3 * self.budget.free()).saturating_sub(self.used.load(SeqCst)) / 4
    }

    fn take_shared(&self, most: usize) -> usize {
        let taken = self.budget.pool.take(most);
        self.used.fetch_add(taken, SeqCst);
        taken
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

/// A stream that holds a lowered window or more unread.
#[derive(Debug)]
pub(super) struct Standing {
    budget: Arc<ReceiveBudget>,
}

impl Standing {
    pub(super) fn new(account: &Account) -> Self {
        let budget = account.budget.clone();
        budget.standing.fetch_add(1, SeqCst);
        Standing { budget }
    }
}

impl Drop for Standing {
    fn drop(&mut self) {
        self.budget.standing.fetch_sub(1, SeqCst);
    }
}

/// What a connection lends its streams past the budget.
#[derive(Debug)]
struct Own {
    budget: Arc<ReceiveBudget>,
    lent: AtomicUsize,
}

impl Own {
    fn left(&self, of: usize) -> usize {
        let left = of.saturating_sub(self.lent.load(SeqCst));
        let of_all = self.budget.own.as_ref();
        of_all.map_or(left, |own| left.min(own.free()))
    }

    fn left_for_a_reader(&self, growth: usize) -> usize {
        match &self.budget.own {
            None => self
                .left(OWN_OF_READERS)
                .min(OWN_OF_A_READER.saturating_sub(growth)),
            Some(own) => (own.free() / 2).saturating_sub(growth),
        }
    }

    fn lend(&self, most: usize) -> usize {
        let of_all = self.budget.own.as_ref();
        let lent = of_all.map_or(most, |own| own.take(most));
        self.lent.fetch_add(lent, SeqCst);
        lent
    }

    fn give(&self, bytes: usize) {
        self.lent.fetch_sub(bytes, SeqCst);
        if let Some(own) = &self.budget.own {
            own.give(bytes);
        }
    }
}

#[derive(Debug)]
pub(super) struct Account {
    budget: Arc<ReceiveBudget>,
    own: Arc<Own>,
    unread: usize,
    past_share_since: u64,
    max: WindowSize,
    network_wait: Arc<NetworkWait>,
}

impl Account {
    pub(super) fn new(budget: Arc<ReceiveBudget>) -> Self {
        let own = Own {
            budget: budget.clone(),
            lent: Default::default(),
        };
        Account {
            budget,
            own: Arc::new(own),
            unread: 0,
            past_share_since: 0,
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

    pub(super) fn connection_max(&self) -> WindowSize {
        let promised = self.budget.promised.free() / self.budget.stream_part;
        (OWN + promised).min(self.max as usize) as WindowSize
    }

    pub(super) fn count_waits_from(&self, start: WindowSize) {
        if start >= FREELY && start < self.max {
            self.network_wait.counted.store(true, Relaxed);
        }
    }

    pub(super) fn network_wait(&self) -> &Arc<NetworkWait> {
        &self.network_wait
    }

    pub(super) fn count_unread(&mut self, unread: u64) {
        let unread = unread as usize;
        if unread >= self.unread + COUNTED_EVERY {
            self.budget.take_unread(unread - self.unread);
            if self.unread <= SHARE && unread > SHARE {
                self.past_share_since = self.budget.second();
            }
        } else if unread + COUNTED_EVERY <= self.unread {
            self.budget.give_unread(self.unread - unread);
        } else {
            return;
        }
        self.unread = unread;
    }

    pub(super) fn is_half_spent(&self) -> bool {
        self.budget.unread.is_half_spent()
    }

    pub(super) fn room(&self) -> WindowSize {
        let part = self.budget.unread.free() / self.budget.open_connections().max(1);
        part.min(MAX_WINDOW_SIZE as usize) as WindowSize
    }

    pub(super) fn is_over(&self) -> bool {
        self.unread > SHARE && self.budget.unread.is_full()
    }

    pub(super) fn is_full_of_many(&self) -> bool {
        self.is_over() && self.budget.standing.load(SeqCst) > FEW_STAND
    }

    pub(super) fn is_refused(&self) -> bool {
        self.unread > SHARE && self.budget.is_spent()
    }

    pub(super) fn unread_seconds(&self, taker: Option<&Taker>) -> u64 {
        let budget = &self.budget;
        let is_past_budget = budget.is_spent() && budget.most_unread > budget.unread.size;
        if is_past_budget && taker.is_some_and(Taker::has_never_read) {
            budget.unread_seconds.min(UNREAD_FOR.as_secs() + 1)
        } else {
            budget.unread_seconds
        }
    }

    pub(super) fn watch(&self) {
        self.budget.watch();
    }

    pub(super) fn hold_for(&self, connection: &Arc<Mutex<Inner>>) {
        let mut holders = self.budget.holders.lock().unwrap();
        holders.insert(self.id(), Arc::downgrade(connection));
    }

    pub(super) fn now_if_past_share(&self) -> Option<u64> {
        (self.unread > SHARE).then(|| self.budget.second())
    }

    pub(super) fn past_share_since(&self) -> Option<u64> {
        (self.unread > SHARE).then_some(self.past_share_since)
    }

    fn id(&self) -> usize {
        Arc::as_ptr(&self.own) as usize
    }

    pub(super) fn part(&self, most: WindowSize) -> u64 {
        let part = (self.budget.free() + self.unread) / CONNECTIONS;
        part.max(OWN).min(most as usize) as u64
    }
}

impl Drop for Account {
    fn drop(&mut self) {
        self.budget.holders.lock().unwrap().remove(&self.id());
        self.budget.give_unread(self.unread);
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
    lender: Option<Arc<Own>>,
    own: usize,
    shared: usize,
    promised: usize,
    silent_since: Option<u64>,
    growth: WindowSize,
    earned: WindowSize,
    read: WindowSize,
    timed: WindowSize,
    since: Option<Instant>,
    waited: Duration,
    dry: Option<Dry>,
    proven: Option<bool>,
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

    pub(super) fn prove(&mut self, account: &Account, start: WindowSize, taker: &mut Taker) {
        let grows_past_budget = self.earned > self.growth && account.budget.free_for_growth() == 0;
        self.proven = grows_past_budget.then(|| taker.has_taken_since_growth(start + self.growth));
    }

    pub(super) fn leave_own(&mut self, held: WindowSize) {
        let Some(lender) = self.lender.as_ref().filter(|_| self.own > 0) else {
            return;
        };
        lender.give(self.own);
        lender.budget.pool.add(self.own);
        self.speak();
        self.shared += std::mem::take(&mut self.own);
        if held == 0 {
            self.fall_silent(Instant::now());
        }
    }

    fn own_left(&self, account: &Account) -> usize {
        match self.proven {
            None => account.own.left(OWN),
            Some(false) => 0,
            Some(true) => account.own.left_for_a_reader(self.growth as usize),
        }
    }

    pub(super) fn ran_dry(&mut self, account: &Account) {
        let is_timed = self.dry.is_none() && account.network_wait.is_counted();
        let falls_silent = self.shared > 0 && self.silent_since.is_none();
        if !is_timed && !falls_silent {
            return;
        }
        let now = Instant::now();
        self.fall_silent(now);
        if is_timed {
            self.dry = Some(Dry {
                since: now,
                network_wait: account.network_wait.total(),
            });
        }
    }

    pub(super) fn arrived(&mut self, account: &Account) {
        self.speak();
        if let Some(dry) = self.dry.take() {
            let network = account.network_wait.total() - dry.network_wait;
            self.waited += network.min(dry.since.elapsed());
        }
    }

    pub(super) fn receive(&mut self, account: &Account, held: WindowSize) {
        let more = (held as usize).saturating_sub(self.own + self.shared);
        if more > 0 {
            account.budget.pool.add(more);
            self.borrow(account, 0, more);
        }
    }

    pub(super) fn release(
        &mut self,
        account: &Account,
        read: WindowSize,
        held: WindowSize,
    ) -> WindowSize {
        let is_due = self.read == self.timed;
        let waits = || !is_due && self.most_growth(account) >= self.growth;
        if self.earned <= self.growth || waits() {
            let back = read.min(self.growth.saturating_sub(self.earned));
            let spare = self.own + self.shared - self.growth.max(held) as usize + back as usize;
            if spare <= self.growth as usize / GIVEN_BACK_PART {
                self.growth -= back;
                return read - back;
            }
        }
        let silent = self.speak();
        let credit = self.resize(account, read);
        self.settle(held);
        if silent {
            self.fall_silent(Instant::now());
        }
        credit
    }

    pub(super) fn inherit(
        &mut self,
        account: &Account,
        start: WindowSize,
        window: WindowSize,
    ) -> WindowSize {
        self.speak();
        self.earned = window.min(account.max).saturating_sub(start);
        self.resize(account, 0)
    }

    pub(super) fn earn(&mut self, account: &Account, more: WindowSize) -> WindowSize {
        self.speak();
        self.earned = self.earned.saturating_add(more).min(account.max);
        self.resize(account, 0)
    }

    pub(super) fn unearn(&mut self, less: WindowSize) {
        self.earned = self.earned.saturating_sub(less);
    }

    pub(super) fn close(&mut self, held: WindowSize) {
        self.speak();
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
        let mut allowed = self.most_growth(account);
        if allowed < self.earned {
            let mut silent = account.budget.silent.lock().unwrap();
            account.budget.forget_silent(&mut silent, Instant::now());
            allowed = self.most_growth(account);
        }
        if allowed <= self.growth {
            let back = read.min(self.growth - allowed);
            self.growth -= back;
            return read - back;
        }
        let more = (allowed - self.growth) as usize;
        let past_part = match account.budget.own {
            Some(_) => more.min((allowed as usize).saturating_sub(self.part(account))),
            None => 0,
        };
        let covered = (more - past_part).min(self.own + self.shared - self.growth as usize);
        let own = (more - covered).min(self.own_left(account));
        let own = account.own.lend(own);
        let wanted = (more - covered - own).min(account.budget.free_for_growth());
        let shared = account.budget.pool.take(wanted);
        self.borrow(account, own, shared);
        let more = (covered + own + shared) as WindowSize;
        self.growth += more;
        self.count_promised();
        read + more
    }

    fn count_promised(&mut self) {
        let past_own = (self.growth as usize).saturating_sub(OWN);
        if let Some(lender) = &self.lender {
            lender.budget.promised.add(past_own);
            lender.budget.promised.give(self.promised);
            self.promised = past_own;
        }
    }

    fn part(&self, account: &Account) -> usize {
        let budget = &account.budget;
        let part = (budget.free_for_growth() + self.shared) / budget.stream_part;
        let promised = (budget.promised.free() + self.promised) / budget.stream_part;
        part.min(OWN + promised)
    }

    fn most_growth(&self, account: &Account) -> WindowSize {
        let most = self
            .part(account)
            .max(self.growth as usize + self.own_left(account));
        most.min(self.earned as usize) as WindowSize
    }

    fn borrow(&mut self, account: &Account, own: usize, shared: usize) {
        self.own += own;
        self.shared += shared;
        self.lender.get_or_insert_with(|| account.own.clone());
    }

    fn settle(&mut self, held: WindowSize) {
        if self.promised > 0 {
            self.count_promised();
        }
        let counted = self.own + self.shared;
        let back = counted.saturating_sub(self.growth.max(held) as usize);
        let Some(lender) = self.lender.as_ref().filter(|_| back > 0) else {
            return;
        };
        let own = match lender.budget.own {
            Some(_) => back.saturating_sub(self.shared),
            None => back.min(self.own),
        };
        lender.give(own);
        lender.budget.give(back - own);
        self.own -= own;
        self.shared -= back - own;
    }

    fn fall_silent(&mut self, now: Instant) {
        if let Some(lender) = &self.lender {
            if self.shared > 0 && self.silent_since.is_none() {
                self.silent_since = Some(lender.budget.fall_silent(self.shared, now));
            }
        }
    }

    fn speak(&mut self) -> bool {
        let since = self.silent_since.take();
        if let (Some(lender), Some(since)) = (&self.lender, since) {
            lender.budget.speak(since, self.shared);
        }
        since.is_some()
    }
}

impl Drop for Loan {
    fn drop(&mut self) {
        self.close(0);
    }
}
