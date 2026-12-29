use super::*;
use atomic_waker::AtomicWaker;
use std::cmp::Reverse;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use tokio::time::Instant;

const LEAST: usize = 64 << 10;
const FIRST_GROWTH: usize = 64 << 10;
const MOST_GROWTH: usize = 16 << 20;
const RECENT: usize = 8;
const STOPPED: Duration = Duration::from_secs(1);
const LAPS: usize = 4;
const READ_WITHIN: Duration = Duration::from_secs(1);

/// XRAY PATCH (section 41): what one client may be sent and leave unread, on
/// all the connections given this.
#[derive(Debug)]
pub struct UnreadShare {
    size: usize,
    held: AtomicUsize,
    is_awaited: AtomicBool,
    line: Mutex<Line>,
}

/// XRAY PATCH (section 41): whose share a stream's DATA counts against, once
/// that is known.
pub type UnreadOwner = Arc<OnceLock<Arc<UnreadShare>>>;

#[derive(Debug, Default)]
struct Line {
    waiters: Vec<Waiter>,
    beyond: Option<Beyond>,
    stopped_at: Option<Instant>,
    failed_at: Option<Instant>,
    failed_opened_at: Option<Instant>,
    timed_at: Option<Instant>,
}

#[derive(Debug)]
struct Beyond {
    held: Weak<()>,
    since: Instant,
    opened_at: Instant,
    active_at: Instant,
}

#[derive(Debug)]
struct Waiter {
    stream: StreamId,
    bytes: usize,
    holds: usize,
    needs: usize,
    is_read: bool,
    is_proved: bool,
    opened_at: Instant,
    active_at: Instant,
    beyond_at: Option<Instant>,
    room: Weak<Room>,
}

#[derive(Debug, Default)]
struct Room {
    given: Mutex<Vec<(StreamId, Held)>>,
    is_given: AtomicBool,
    task: AtomicWaker,
}

#[derive(Debug)]
pub(super) struct Held {
    share: Arc<UnreadShare>,
    bytes: usize,
    beyond: Option<Arc<()>>,
}

impl UnreadShare {
    pub fn new(size: usize) -> Arc<Self> {
        Arc::new(UnreadShare {
            size,
            held: AtomicUsize::new(0),
            is_awaited: AtomicBool::new(false),
            line: Mutex::default(),
        })
    }

    pub fn held(&self) -> usize {
        self.held.load(SeqCst)
    }

    fn free_beside(&self, own: usize) -> usize {
        self.size.saturating_sub(self.held().saturating_sub(own))
    }

    fn wait(self: &Arc<Self>, waiter: Waiter) {
        self.line.lock().unwrap().waiters.push(waiter);
        self.is_awaited.store(true, SeqCst);
    }

    fn forget(&self, stream: StreamId, room: &Arc<Room>) {
        let is_other = |waiter: &Waiter| {
            waiter.stream != stream || !std::ptr::eq(waiter.room.as_ptr(), &**room)
        };
        self.line.lock().unwrap().waiters.retain(is_other);
    }

    /// Those nearest to a whole step go first, or all of them would stop half
    /// way. One at a time may go beyond the share, so that they never wait for
    /// each other.
    fn give(self: &Arc<Self>) {
        let mut given = Vec::new();
        let mut line = self.line.lock().unwrap();
        line.waiters.retain(|waiter| waiter.room.strong_count() > 0);
        while let Some(next) = line.next() {
            if line.waiters[next].needs > self.free_beside(0) {
                break;
            }
            let waiter = line.waiters.remove(next);
            let held = Held::new(self, waiter.needs);
            given.push((waiter, held));
        }
        while let Some(next) = self.next_beyond(&mut line) {
            let waiter = line.waiters.remove(next);
            let mut held = Held::new(self, waiter.needs);
            let beyond = Arc::new(());
            line.beyond = Some(Beyond {
                held: Arc::downgrade(&beyond),
                since: Instant::now(),
                opened_at: waiter.opened_at,
                active_at: waiter.active_at,
            });
            held.beyond = Some(beyond);
            given.push((waiter, held));
        }
        self.is_awaited.store(!line.waiters.is_empty(), SeqCst);
        drop(line);
        for (waiter, held) in given {
            waiter.take(held);
        }
    }

    /// Who returned nothing for a whole step was stopped, and so were those
    /// last read before it. They wait longest, and in vain far past the share.
    /// One that returned credit for its last step beyond goes on for a while
    /// after a try of another failed.
    fn next_beyond(self: &Arc<Self>, line: &mut Line) -> Option<usize> {
        let waiting: usize = line.waiters.iter().map(|waiter| waiter.holds).sum();
        let is_near = self.held().saturating_sub(waiting) <= self.size + self.size / 8;
        let stopped_at = line.stopped_at;
        let is_stopped =
            |one: &Waiter| one.is_read && !one.is_proved && Some(one.active_at) <= stopped_at;
        let is_try = line.failed_at.is_none_or(|at| at.elapsed() >= 4 * STOPPED);
        let failed_opened_at = line.failed_opened_at;
        let is_in_vain = |one: &Waiter| {
            let is_older = Some(one.opened_at) <= failed_opened_at;
            !is_near && !one.is_proved && is_older && Some(one.active_at) <= stopped_at
        };
        let waiters = line.waiters.iter().enumerate();
        let (next, waiter) =
            waiters
                .filter(|(_, one)| !is_in_vain(one))
                .min_by_key(|(_, one)| {
                    let beyond_at = one.beyond_at.filter(|_| is_near || one.is_proved);
                    (
                        is_stopped(one),
                        one.is_proved == is_try,
                        beyond_at,
                        Reverse(one.active_at),
                    )
                })?;
        let Some(beyond) = &line.beyond else {
            return Some(next);
        };
        let is_out = beyond.held.strong_count() > 0;
        let is_behind = is_stopped(waiter) || is_out && waiter.active_at <= beyond.active_at;
        let wait = match self.held() > self.size {
            true if is_out && waiter.is_proved => STOPPED,
            true if is_behind => STOPPED,
            true if is_out && !is_near => 4 * STOPPED,
            _ if is_out => STOPPED,
            _ => Duration::ZERO,
        };
        let until = beyond.since + wait;
        if Instant::now() < until {
            self.give_at(until, &mut line.timed_at);
            return None;
        }
        if is_out {
            line.stopped_at = stopped_at.max(Some(beyond.active_at));
            line.failed_at = Some(Instant::now());
            line.failed_opened_at = failed_opened_at.max(Some(beyond.opened_at));
        }
        Some(next)
    }

    fn give_at(self: &Arc<Self>, at: Instant, timed_at: &mut Option<Instant>) {
        if timed_at.is_some_and(|timed_at| timed_at <= at) {
            return;
        }
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        *timed_at = Some(at);
        let share = Arc::downgrade(self);
        runtime.spawn(async move {
            tokio::time::sleep_until(at).await;
            if let Some(share) = share.upgrade() {
                share.line.lock().unwrap().timed_at = None;
                share.give();
            }
        });
    }
}

impl Line {
    fn next(&self) -> Option<usize> {
        let waiters = self.waiters.iter().enumerate().rev();
        Some(waiters.max_by_key(|(_, waiter)| waiter.bytes)?.0)
    }
}

impl Waiter {
    fn take(&self, held: Held) {
        if let Some(room) = self.room.upgrade() {
            room.given.lock().unwrap().push((self.stream, held));
            room.is_given.store(true, SeqCst);
            room.task.wake();
        }
    }
}

impl Held {
    fn new(share: &Arc<UnreadShare>, bytes: usize) -> Self {
        share.held.fetch_add(bytes, SeqCst);
        Held {
            share: share.clone(),
            bytes,
            beyond: None,
        }
    }

    fn bytes_are(&mut self, bytes: usize) -> usize {
        let old = std::mem::replace(&mut self.bytes, bytes);
        if old != bytes {
            self.share.held.fetch_add(bytes.wrapping_sub(old), SeqCst);
        }
        old
    }

    fn set(&mut self, bytes: usize) {
        if bytes < self.bytes_are(bytes) && self.share.is_awaited.load(SeqCst) {
            self.share.give();
        }
    }
}

impl Drop for Held {
    fn drop(&mut self) {
        self.set(0);
    }
}

/// What the streams a client reads hold. Those that return nothing while
/// another is read [`LAPS`] times over what it holds were stopped.
#[derive(Debug, Default)]
struct Read {
    held: [usize; 2],
    turn: usize,
}

#[derive(Debug, Default)]
struct Turn {
    turn: usize,
    held: usize,
    read: usize,
}

impl Read {
    fn held_beside(&self, own: &Turn) -> usize {
        let own = if self.has(own) { own.held } else { 0 };
        self.held[0] + self.held[1] - own
    }

    fn has(&self, own: &Turn) -> bool {
        self.turn - own.turn < 2
    }

    fn set(&mut self, own: &mut Turn, held: usize) {
        if self.has(own) {
            let sum = &mut self.held[own.turn % 2];
            *sum = *sum - own.held + held;
        }
        own.held = held;
    }

    fn renew(&mut self, own: &mut Turn) {
        let held = own.held;
        self.set(own, 0);
        if own.turn != self.turn {
            (own.turn, own.read) = (self.turn, 0);
        }
        self.set(own, held);
    }

    fn read(&mut self, own: &mut Turn, bytes: usize) {
        self.renew(own);
        own.read += bytes;
        if own.read > LAPS * own.held.max(LEAST) {
            self.turn += 1;
            self.held[self.turn % 2] = 0;
        }
    }
}

/// What a connection knows of how its client returns credit.
#[derive(Debug)]
pub(super) struct Reads {
    share: Option<Arc<UnreadShare>>,
    initial: WindowSize,
    windows: usize,
    recent: VecDeque<WindowSize>,
    step: Option<usize>,
    guess: Option<usize>,
    is_step_new: bool,
    ran_dry: usize,
    path: usize,
    read: Read,
    given: Arc<()>,
    room: Arc<Room>,
}

impl Reads {
    pub(super) fn new(config: &Config) -> Self {
        Reads {
            share: config.unread_size.map(UnreadShare::new),
            initial: config.remote_init_window_sz,
            windows: 0,
            recent: VecDeque::new(),
            step: None,
            guess: None,
            is_step_new: false,
            ran_dry: 0,
            path: 0,
            read: Read::default(),
            given: Arc::default(),
            room: Arc::default(),
        }
    }

    /// A client with a new window returns credit by another step, for what it
    /// was sent since. Till it is seen it is taken for the same part of the
    /// window.
    pub(super) fn set_initial(&mut self, size: WindowSize) {
        let old = self.initial.max(1) as usize;
        let known = self.step.or(self.guess);
        let size_now = size as usize;
        self.guess = known.map(|step| (step * size_now / old).min(size_now / 2));
        self.initial = size;
        self.windows += 1;
        self.recent.clear();
        self.is_step_new = self.step.take().is_some();
    }

    pub(super) fn ran_dry(&mut self) {
        self.ran_dry = self.ran_dry.wrapping_add(1);
    }

    pub(super) fn wake_with(&self, waker: &std::task::Waker) {
        if self.share.is_some() {
            self.room.task.register(waker);
            if self.room.is_given.load(SeqCst) {
                waker.wake_by_ref();
            }
        }
    }

    pub(super) fn given(&self) -> Option<(StreamId, Held)> {
        if !self.room.is_given.load(SeqCst) {
            return None;
        }
        let mut given = self.room.given.lock().unwrap();
        let next = given.pop();
        self.room.is_given.store(!given.is_empty(), SeqCst);
        next
    }

    pub(super) fn step(&self) -> usize {
        let most = self.share.as_ref().map_or(0, |share| share.size / 2);
        let guess = self.guess.unwrap_or(self.initial as usize / 2).min(most);
        self.step.unwrap_or(guess.max(LEAST))
    }

    /// A client that waits for a step before it returns credit never returns
    /// less, but may return more: a reader that fell behind reads much at once.
    /// Chromium also gives credit every 5 s for less than its step.
    fn learn_step(&mut self, bytes: WindowSize) {
        if self.recent.len() == RECENT {
            self.recent.pop_front();
        }
        self.recent.push_back(bytes);
        let least = self.recent.iter().min().map_or(0, |least| *least as usize);
        let (old, new) = (self.step(), least.max(LEAST));
        if self.step.is_none() || new > old || new < old / 4 * 3 {
            self.step = Some(new);
            self.is_step_new = true;
        }
    }

    pub(super) fn is_step_new(&mut self) -> bool {
        std::mem::take(&mut self.is_step_new)
    }
}

#[derive(Debug, Default)]
pub(super) struct Unread {
    pub(super) owner: Option<UnreadOwner>,
    held: Option<Held>,
    turn: Turn,
    balance: i64,
    windows: usize,
    before_window: i64,
    most: usize,
    growth: Option<usize>,
    read: usize,
    read_since: Option<Instant>,
    credited_at: Option<Instant>,
    opened_at: Option<Instant>,
    beyond_at: Option<Instant>,
    capped_at: Option<usize>,
    is_starved: bool,
    is_settled: bool,
    tried: Option<Tried>,
    unproven: usize,
    given: Option<Arc<()>>,
    is_waiting: bool,
}

#[derive(Debug)]
struct Tried {
    growth: usize,
    enough: f64,
}

impl Unread {
    fn bytes(&self) -> usize {
        self.balance.max(0) as usize
    }

    pub(super) fn sent(&mut self, reads: &Reads, bytes: WindowSize, is_all: bool) {
        if reads.share.is_none() {
            return;
        }
        self.meet_window(reads);
        self.balance += i64::from(bytes);
        self.most = self.most.max(self.bytes());
        self.read_since.get_or_insert_with(Instant::now);
        if is_all {
            self.step_back(reads.step());
        }
    }

    fn meet_window(&mut self, reads: &Reads) {
        if self.windows != reads.windows {
            self.windows = reads.windows;
            self.before_window = self.balance;
        }
    }

    pub(super) fn end(&mut self, reads: &mut Reads) {
        reads.read.set(&mut self.turn, 0);
        self.given = None;
        self.held = None;
    }

    /// Nothing is left to send, so others need not wait for its credit.
    pub(super) fn sent_all(&mut self) {
        if let Some(held) = &mut self.held {
            held.beyond = None;
            held.share.give();
        }
    }

    pub(super) fn step_back(&mut self, step: usize) {
        self.given = None;
        let bytes = self.bytes();
        if let Some(held) = &mut self.held {
            held.set(bytes.saturating_sub(step));
        }
    }

    /// Credit past what was sent is for what comes: grpc-go gives it for a
    /// large message at once, and none as it reads that.
    pub(super) fn credited(&mut self, reads: &mut Reads, bytes: WindowSize) {
        let read = self.bytes().min(bytes as usize);
        if reads.share.is_none() {
            return;
        }
        self.meet_window(reads);
        self.balance -= i64::from(bytes);
        self.before_window -= i64::from(bytes);
        if read == 0 {
            return;
        }
        reads.read.read(&mut self.turn, read);
        if let Some(held) = &mut self.held {
            held.beyond = None;
        }
        let now = Instant::now();
        let before = self.credited_at.replace(now);
        let is_soon = before.is_some_and(|at| now - at < READ_WITHIN);
        let is_since = self.before_window < 0;
        if is_since && read == bytes as usize {
            if is_soon {
                reads.learn_step(bytes);
            } else if bytes >= reads.initial / 3 {
                reads.learn_step(bytes.max(reads.initial / 2));
            }
        }
        self.is_starved |= self.capped_at.is_some_and(|at| at != reads.ran_dry);
        self.capped_at = None;
        self.read += read - read.min(self.unproven);
        self.unproven = self.unproven.saturating_sub(read);
        if self.unproven > 0 || self.read == 0 {
            self.read_since = Some(now);
        } else if self.read >= self.enough_to_judge(reads.step()) {
            let since = self.read_since.replace(now).unwrap_or(now);
            self.grow(reads.step(), now - since);
            reads.path = self.growth() * Arc::strong_count(&reads.given);
            self.is_starved = false;
            self.read = 0;
            self.most = self.bytes();
        }
        if self.bytes() == 0 {
            self.read = 0;
            self.read_since = None;
        }
        let is_awaited = |held: &Held| held.share.is_awaited.load(SeqCst);
        if self.held.as_ref().is_some_and(is_awaited) {
            self.given = None;
        }
    }

    fn give(&mut self, reads: &Reads) {
        self.given = Some(reads.given.clone());
        self.is_waiting = false;
        let share_of_path = reads.path / Arc::strong_count(&reads.given);
        if reads.step.is_some() {
            self.growth.get_or_insert(share_of_path.max(FIRST_GROWTH));
        }
    }

    fn growth(&self) -> usize {
        self.growth.unwrap_or(FIRST_GROWTH)
    }

    fn enough_to_judge(&self, step: usize) -> usize {
        let is_little = self.is_settled && self.tried.is_some();
        (self.growth() + step) * if is_little { 2 } else { 1 }
    }

    /// `took` is how long the client read what it may leave unread. More of
    /// that is worth it only while it makes the client read faster.
    fn grow(&mut self, step: usize, took: Duration) {
        let growth = self.growth();
        let rate = self.read as f64 / took.as_secs_f64().max(1e-6);
        let within = READ_WITHIN.mul_f64(self.read as f64 / (growth + LEAST) as f64);
        let is_small = step == LEAST;
        let more = match (self.is_settled, is_small) {
            (true, _) => (growth + LEAST.max(step / 4)) / 4,
            (false, true) => growth + LEAST,
            (false, false) => growth + step / 4,
        };
        let tried = self.tried.take();
        let is_vain = |tried: &Tried| rate < tried.enough;
        self.growth = Some(match tried.filter(is_vain) {
            _ if took > 2 * within => growth / 2,
            Some(Tried { growth, .. }) => {
                let more = if self.is_settled { 0 } else { growth / 4 };
                self.is_settled = true;
                growth + more
            }
            None if self.is_starved && took <= within => {
                if is_small {
                    let gain = more as f64 / (growth + step) as f64;
                    let enough = rate * (1.0 + gain / 4.0);
                    self.tried = Some(Tried { growth, enough });
                    self.unproven = self.bytes();
                }
                (growth + more).min(MOST_GROWTH)
            }
            None if self.is_starved => growth,
            None => {
                self.is_settled = true;
                let used = self.most * 5 / 4;
                used.saturating_sub(step).min(growth)
            }
        });
    }

    /// How much of `window` the stream may use when it wants `wanted`. A client
    /// has read half of a large step it returned no credit for, on average.
    pub(super) fn window(
        &mut self,
        reads: &mut Reads,
        stream: StreamId,
        window: WindowSize,
        wanted: WindowSize,
    ) -> WindowSize {
        let Some(own) = &reads.share else {
            return window;
        };
        let mut held = self.held.take().unwrap_or_else(|| {
            let owner = self.owner.as_ref().and_then(|owner| owner.get());
            Held::new(owner.unwrap_or(own), 0)
        });
        let bytes = self.bytes();
        let step = reads.step();
        let free = held.share.free_beside(held.bytes);
        let read = if step > LEAST { step / 2 } else { 0 };
        let whole = match reads.step {
            Some(_) => step - read,
            None => step,
        };
        let is_more = wanted > 0 && bytes + wanted as usize > LEAST;
        if wanted == 0 {
            self.given = None;
        }
        if is_more && self.given.is_none() && !self.is_waiting {
            let is_free = !held.share.is_awaited.load(SeqCst) && free >= whole;
            if is_free || held.beyond.is_some() {
                self.give(reads);
            }
        }
        if bytes == 0 {
            reads.read.renew(&mut self.turn);
        }
        let others = reads.read.held_beside(&self.turn);
        let spare = (held.share.size / 2).saturating_sub(others);
        let spare = match reads.read.has(&self.turn) {
            true => spare.min(free.saturating_sub(2 * step)) * 2 / 3,
            false => 0,
        };
        let limit = match (&self.given, reads.step) {
            (None, _) => LEAST,
            (Some(_), None) if free >= held.share.size / 2 => step.max(held.share.size / 2),
            (Some(_), None) => step,
            (Some(_), Some(_)) => step + spare.min(self.growth.unwrap_or(FIRST_GROWTH)),
        };
        let room = (limit as i64 - self.balance).clamp(0, i64::from(window)) as WindowSize;
        let bytes = (self.balance + i64::from(wanted.min(room))).max(0) as usize;
        let hold = match (&self.given, reads.step) {
            (None, _) if is_more => bytes - read.min(bytes / 2),
            (None, _) => bytes.saturating_sub(step),
            (Some(_), None) => bytes.max(step),
            (Some(_), Some(_)) => bytes.max(step) - read,
        };
        reads.read.set(&mut self.turn, hold);
        self.capped_at = (wanted > room).then(|| self.capped_at.unwrap_or(reads.ran_dry));
        if is_more && self.given.is_none() && !self.is_waiting {
            self.is_waiting = true;
            let opened_at = *self.opened_at.get_or_insert_with(Instant::now);
            let waiter = Waiter {
                stream,
                bytes,
                holds: hold,
                needs: whole.saturating_sub(hold),
                is_read: self.credited_at.is_some(),
                is_proved: self.beyond_at.is_some() && self.credited_at > self.beyond_at,
                opened_at,
                active_at: self.credited_at.unwrap_or(opened_at),
                beyond_at: self.beyond_at,
                room: Arc::downgrade(&reads.room),
            };
            held.share.wait(waiter);
            held.bytes_are(hold);
            held.share.give();
        } else {
            held.set(hold);
        }
        self.held = Some(held);
        room
    }

    pub(super) fn meet_new_step(&mut self, reads: &Reads, stream: StreamId) {
        if self.growth.is_none() {
            let past = self.bytes().saturating_sub(reads.step());
            self.growth = Some(past.max(FIRST_GROWTH));
        }
        if let Some(held) = self.held.as_ref().filter(|_| self.is_waiting) {
            held.share.forget(stream, &reads.room);
            self.is_waiting = false;
        }
    }

    /// Whole steps are given by [`UnreadShare::give`], a stream at a time.
    pub(super) fn take_step(&mut self, reads: &Reads, held: Held) {
        if self.is_waiting {
            if held.beyond.is_some() {
                self.beyond_at = Some(Instant::now());
            }
            self.held = Some(held);
            self.give(reads);
        }
    }
}
