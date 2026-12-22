use super::*;
use crate::{SendCap, WindowGrowth};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use tokio::time::Instant;

const SEND_START: WindowSize = 256 << 10;
const SEND_MAX: WindowSize = 4 << 20;
const XNET_STREAM: WindowSize = 4 << 20;
const XNET_CONNECTION: WindowSize = 1 << 30;
const FRAME: WindowSize = 16 << 10;
const READ_WITHIN: Duration = Duration::from_secs(1);

#[derive(Debug, Default)]
pub(super) struct Reader {
    grown: WindowSize,
    pool: Option<&'static AtomicUsize>,
    read: WindowSize,
    since: Option<Instant>,
    slow: bool,
}

impl Reader {
    /// Whether these bytes end a whole limit read within a second.
    fn keeps_up(&mut self, limit: WindowSize, read: WindowSize) -> bool {
        let now = Instant::now();
        let since = *self.since.get_or_insert(now);
        if now.duration_since(since) >= READ_WITHIN {
            self.slow = self.read < limit / 2;
            self.since = Some(now);
            self.read = 0;
        }
        self.read = self.read.saturating_add(read);
        if self.read < limit {
            return false;
        }
        self.slow = false;
        self.since = None;
        self.read = 0;
        true
    }

    /// What `read` bytes give back to the peer.
    pub(super) fn credit(
        &mut self,
        start: WindowSize,
        growth: WindowGrowth,
        read: WindowSize,
        unread: WindowSize,
    ) -> WindowSize {
        let limit = start + self.grown;
        let keeps_up = self.keeps_up(limit, read);
        if self.slow && unread > limit / 2 {
            let back = read.min(self.grown);
            self.grown -= back;
            growth.pool.fetch_add(back as usize, Relaxed);
            return read - back;
        }
        let grows = keeps_up
            && limit <= growth.stream / 2
            && growth
                .pool
                .try_update(Relaxed, Relaxed, |free| free.checked_sub(limit as usize))
                .is_ok();
        if !grows {
            return read;
        }
        self.pool = Some(growth.pool);
        self.grown += limit;
        read + limit
    }
}

impl Drop for Reader {
    fn drop(&mut self) {
        if let Some(pool) = self.pool {
            pool.fetch_add(self.grown as usize, Relaxed);
        }
    }
}

#[derive(Debug)]
pub(super) struct Cap {
    cap: Option<SendCap>,
    initial: WindowSize,
    xnet: bool,
}

impl Cap {
    pub(super) fn new(config: &Config) -> Self {
        Cap {
            cap: config.send_cap,
            initial: config.remote_init_window_sz,
            xnet: false,
        }
    }

    pub(super) fn set_initial(&mut self, size: WindowSize) {
        self.initial = size;
    }

    pub(super) fn connection_credit(&mut self, inc: WindowSize) {
        self.xnet |= inc == XNET_CONNECTION;
    }

    fn rule(&self) -> Option<(WindowSize, WindowSize)> {
        match self.cap? {
            SendCap::XNet { shared } => {
                (self.xnet && self.initial == XNET_STREAM).then(|| (SEND_START, shared))
            }
            SendCap::HalfWindow { shared } => {
                Some((SEND_START.max(self.initial / 2 + FRAME), shared))
            }
        }
    }

    pub(super) fn window(&self, stream: &Stream) -> WindowSize {
        let limit = self
            .rule()
            .map_or(self.initial, |(start, _)| start + stream.send_reader.grown);
        let window = stream.send_flow.window_size();
        window.saturating_sub(self.initial.saturating_sub(limit))
    }

    pub(super) fn credit(&self, inc: WindowSize, stream: &mut store::Ptr) {
        let Some((start, shared)) = self.rule() else {
            return;
        };
        let limit = start + stream.send_reader.grown;
        if !stream.send_reader.keeps_up(limit, inc) || limit > SEND_MAX / 2 {
            return;
        }
        let mut grown = limit;
        stream
            .store_mut()
            .for_each(|stream| grown += stream.send_reader.grown);
        if grown <= shared {
            stream.send_reader.grown += limit;
        }
    }
}
