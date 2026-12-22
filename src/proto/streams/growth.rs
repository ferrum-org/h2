use super::*;
use crate::frame::DEFAULT_INITIAL_WINDOW_SIZE;
use crate::{MemoryPool, WindowGrowth};
use std::sync::Arc;
use tokio::time::Instant;

const SEND_START: WindowSize = 256 << 10;
const SEND_MAX: WindowSize = 4 << 20;
const XNET_STREAM: WindowSize = 4 << 20;
const XNET_CONNECTION: WindowSize = 1 << 30;
const SHARE: usize = 16;
const READ_WITHIN: Duration = Duration::from_secs(1);

pub(super) fn is_past_share(free: usize, connection: usize, stream: usize) -> bool {
    connection > 3 * free && stream > (free / SHARE).max(DEFAULT_INITIAL_WINDOW_SIZE as usize)
}

#[derive(Debug, Default)]
pub(super) struct Reader {
    grown: WindowSize,
    read: WindowSize,
    since: Option<Instant>,
    promised: WindowSize,
    held: WindowSize,
    pool: Option<Arc<MemoryPool>>,
}

impl Reader {
    fn keeps_up(&mut self, limit: WindowSize, read: WindowSize) -> bool {
        let now = Instant::now();
        let since = *self.since.get_or_insert(now);
        if now.duration_since(since) >= READ_WITHIN {
            self.since = Some(now);
            self.read = 0;
        }
        self.read = self.read.saturating_add(read);
        if self.read < limit {
            return false;
        }
        self.since = None;
        self.read = 0;
        true
    }

    fn read(&mut self, start: WindowSize, max: WindowSize, read: WindowSize) {
        let limit = start + self.grown;
        if self.keeps_up(limit, read) && limit <= max / 2 {
            self.grown += limit;
        }
    }

    fn allowed(&self, pool: &MemoryPool) -> WindowSize {
        let most = pool.free().saturating_mul(SHARE);
        most.min(self.grown as usize) as WindowSize
    }

    pub(super) fn credit(
        &mut self,
        start: WindowSize,
        growth: &WindowGrowth,
        room: usize,
        read: WindowSize,
    ) -> WindowSize {
        self.read(start, growth.stream, read);
        let allowed = room.min(self.grown as usize) as WindowSize;
        let credit = (read + allowed).saturating_sub(self.promised);
        self.promised = self.promised + credit - read;
        credit
    }

    pub(super) fn hold(&mut self, pool: &Arc<MemoryPool>, bytes: WindowSize) -> WindowSize {
        let before = std::mem::replace(&mut self.held, bytes);
        if bytes != before {
            pool.replace(before, bytes);
            self.pool.get_or_insert_with(|| pool.clone());
        }
        before
    }
}

impl Drop for Reader {
    fn drop(&mut self) {
        if let Some(pool) = &self.pool {
            pool.replace(self.held, 0);
        }
    }
}

#[derive(Debug)]
pub(super) struct Cap {
    pool: Option<Arc<MemoryPool>>,
    initial: WindowSize,
    xnet: bool,
}

impl Cap {
    pub(super) fn new(config: &Config) -> Self {
        Cap {
            pool: config.go_send_growth.map(|n| MemoryPool::new(n as usize)),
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

    fn pool(&self) -> Option<&Arc<MemoryPool>> {
        (self.pool.as_ref()).filter(|_| self.xnet && self.initial == XNET_STREAM)
    }

    pub(super) fn window(&self, stream: &Stream) -> WindowSize {
        let window = stream.send_flow.window_size();
        let Some(pool) = self.pool() else {
            return window;
        };
        let reader = &stream.send_reader;
        let free = pool.free().min(SEND_MAX as usize) as WindowSize;
        let limit = SEND_START + reader.allowed(pool).min(reader.held + free);
        window.saturating_sub(self.initial.saturating_sub(limit))
    }

    pub(super) fn read(&self, inc: WindowSize, stream: &mut Stream) {
        if self.pool().is_some() {
            stream.send_reader.read(SEND_START, SEND_MAX, inc);
        }
    }

    pub(super) fn hold(&self, stream: &mut Stream) {
        let Some(pool) = self.pool() else {
            return;
        };
        let flow = &stream.send_flow;
        let sent = self.initial.saturating_sub(flow.window_size());
        let used = sent + flow.available().as_size();
        let over = match stream.state.is_send_closed() && stream.buffered_send_data == 0 {
            true => 0,
            false => used.saturating_sub(SEND_START),
        };
        stream.send_reader.hold(pool, over);
    }
}
