use super::*;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, OnceLock};
use tokio::time::Instant;

const LEAST: usize = 192 << 10;
const PROMPT: Duration = Duration::from_secs(1);

#[derive(Debug)]
pub struct UnreadShare {
    size: usize,
    held: AtomicUsize,
}

pub type UnreadOwner = Arc<OnceLock<Arc<UnreadShare>>>;

impl UnreadShare {
    pub fn new(size: usize) -> Arc<Self> {
        let held = AtomicUsize::new(0);
        Arc::new(UnreadShare { size, held })
    }

    pub fn held(&self) -> usize {
        self.held.load(Relaxed)
    }
}

#[derive(Debug)]
struct Held {
    share: Arc<UnreadShare>,
    bytes: usize,
}

impl Held {
    fn set(&mut self, bytes: usize) {
        let change = bytes.wrapping_sub(self.bytes);
        self.share.held.fetch_add(change, Relaxed);
        self.bytes = bytes;
    }
}

impl Drop for Held {
    fn drop(&mut self) {
        self.set(0);
    }
}

#[derive(Debug)]
pub(super) struct Unread {
    pub(super) owner: Option<UnreadOwner>,
    held: Option<Held>,
    credited_at: Instant,
    sent_before_raise: i64,
}

impl Unread {
    pub(super) fn new() -> Self {
        Unread {
            owner: None,
            held: None,
            credited_at: Instant::now(),
            sent_before_raise: 0,
        }
    }
}

#[derive(Debug)]
pub(super) struct Credit {
    own: Option<Arc<UnreadShare>>,
    initial: WindowSize,
    enough: Option<usize>,
    is_raised: bool,
}

impl Credit {
    pub(super) fn new(config: &Config) -> Self {
        Credit {
            own: config.unread_size.map(UnreadShare::new),
            initial: config.remote_init_window_sz,
            enough: None,
            is_raised: false,
        }
    }

    pub(super) fn set_initial(&mut self, size: WindowSize) {
        let old = u64::from(std::mem::replace(&mut self.initial, size));
        self.is_raised |= self.enough.is_some();
        self.enough = self
            .enough
            .filter(|_| old > 0 && size > 0)
            .map(|enough| (enough as u64 * u64::from(size)).div_ceil(old) as usize);
    }

    pub(super) fn raised(&self, stream: &mut Stream, by: WindowSize) {
        let unread = stream.send_flow.unread_of(self.initial) - i64::from(by);
        stream.unread.sent_before_raise = unread.max(0);
    }

    pub(super) fn returned(&mut self, stream: &mut Stream, credit: WindowSize) {
        let window = self.initial as usize;
        let is_known = |enough| enough <= LEAST.min(window / 3);
        if self.own.is_none() || self.enough.is_some_and(is_known) {
            return;
        }
        let now = Instant::now();
        let last = std::mem::replace(&mut stream.unread.credited_at, now);
        let is_of_old = stream.unread.sent_before_raise >= i64::from(credit);
        let is_prompt = !is_of_old && (self.is_raised || now - last < PROMPT);
        stream.unread.sent_before_raise -= i64::from(credit).min(stream.unread.sent_before_raise);
        let unread = stream.send_flow.unread_of(self.initial).max(0) as usize;
        let least = match is_prompt {
            true => unread.min(window / 3),
            false => window / 2,
        };
        let enough = least.max(credit as usize) + window / 64;
        self.enough = Some(self.enough.map_or(enough, |known| known.min(enough)));
    }

    pub(super) fn count(&self, stream: &mut Stream) {
        let Some(own) = &self.own else {
            return;
        };
        let share = stream.unread.owner.as_ref().and_then(|owner| owner.get());
        let share = share.unwrap_or(own);
        let is_over = stream.state.is_send_closed() && stream.buffered_send_data == 0;
        if is_over || self.enough.is_none_or(|enough| enough > share.size) {
            stream.unread.held = None;
            return;
        }
        let bytes = stream.send_flow.unread_of(self.initial).max(0) as usize;
        match &mut stream.unread.held {
            Some(held) if Arc::ptr_eq(&held.share, share) => held.set(bytes),
            held => {
                let share = share.clone();
                held.insert(Held { share, bytes: 0 }).set(bytes);
            }
        }
    }

    pub(super) fn window(&self, stream: &Stream) -> WindowSize {
        let window = stream.send_flow.window_size();
        let (Some(held), Some(enough)) = (&stream.unread.held, self.enough) else {
            return window;
        };
        let free = held.share.size.saturating_sub(held.share.held());
        let limit = free.max(enough).max(LEAST) as i64;
        let room = limit - stream.send_flow.unread_of(self.initial);
        room.clamp(0, i64::from(window)) as WindowSize
    }

    pub(super) fn forget(&self, stream: &mut Stream) {
        stream.unread.held = None;
    }
}
