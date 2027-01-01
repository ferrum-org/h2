use super::*;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, OnceLock};
use tokio::time::Instant;

const LEAST: usize = 192 << 10;
const PROMPT: Duration = Duration::from_secs(20);
const PROOF: u32 = 64;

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
pub(super) struct Held {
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
    pub(super) held: Option<Held>,
    small: u32,
    since: Instant,
}

impl Unread {
    pub(super) fn new() -> Self {
        Unread {
            owner: None,
            held: None,
            small: 0,
            since: Instant::now(),
        }
    }
}

#[derive(Debug)]
pub(super) struct Credit {
    own: Option<Arc<UnreadShare>>,
    initial: WindowSize,
    set_at: Instant,
    largest: WindowSize,
    is_prompt: bool,
}

impl Credit {
    pub(super) fn new(config: &Config) -> Self {
        Credit {
            own: config.unread_size.map(UnreadShare::new),
            initial: config.remote_init_window_sz,
            set_at: Instant::now(),
            largest: 0,
            is_prompt: false,
        }
    }

    pub(super) fn set_initial(&mut self, size: WindowSize) {
        self.initial = size;
        self.set_at = Instant::now();
        self.is_prompt = false;
    }

    pub(super) fn returned(&mut self, stream: &mut Stream, credit: &frame::WindowUpdate) {
        let largest = credit.largest();
        self.largest = self.largest.max(largest);
        let is_small = largest as usize <= LEAST && largest < stream.send_flow.window_size() / 4;
        if self.own.is_none() || self.is_prompt || !is_small {
            return;
        }
        let now = Instant::now();
        let unread = &mut stream.unread;
        if unread.since <= self.set_at || now - unread.since > PROMPT {
            unread.since = now;
            unread.small = 0;
        }
        unread.small += credit.merged();
        self.is_prompt = unread.small >= PROOF;
    }

    fn step(&self) -> usize {
        let half = self.initial / 2 + self.initial / 64;
        let least = if self.is_prompt { LEAST } else { half as usize };
        least.max(self.largest as usize)
    }

    pub(super) fn count(&self, stream: &mut Stream) {
        let Some(own) = &self.own else {
            return;
        };
        let share = stream.unread.owner.as_ref().and_then(|owner| owner.get());
        let share = share.unwrap_or(own);
        let is_over = stream.state.is_send_closed() && stream.buffered_send_data == 0;
        if is_over {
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
        let Some(held) = &stream.unread.held else {
            return window;
        };
        if self.largest == 0 && self.initial as usize > held.share.size / 2 {
            return window;
        }
        let free = held.share.size.saturating_sub(held.share.held());
        let limit = free.max(self.step()) as i64;
        let room = limit - stream.send_flow.unread_of(self.initial);
        room.clamp(0, i64::from(window)) as WindowSize
    }
}
