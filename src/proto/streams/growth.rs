use super::*;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::sync::Arc;
use tokio::time::Instant;

const SEND_START: WindowSize = 256 << 10;
const SEND_MAX: WindowSize = 4 << 20;
const XNET_STREAM: WindowSize = 4 << 20;
const XNET_CONNECTION: WindowSize = 1 << 30;
const SHARE: usize = 16;
const READ_WITHIN: Duration = Duration::from_secs(1);

#[derive(Debug)]
pub(super) struct Pool {
    size: usize,
    used: AtomicUsize,
}

impl Pool {
    pub(super) fn new(size: usize) -> Self {
        Pool {
            size,
            used: AtomicUsize::new(0),
        }
    }

    pub(super) fn take(&self, most: usize) -> usize {
        let more = |used: usize| Some(used + most.min(self.size.saturating_sub(used)));
        let used = self.used.try_update(SeqCst, SeqCst, more);
        used.map_or(0, |used| most.min(self.size.saturating_sub(used)))
    }

    pub(super) fn size(&self) -> usize {
        self.size
    }

    pub(super) fn add(&self, bytes: usize) {
        self.used.fetch_add(bytes, SeqCst);
    }

    pub(super) fn is_full(&self) -> bool {
        self.used.load(SeqCst) >= self.size
    }

    pub(super) fn give(&self, bytes: usize) -> bool {
        let used = self.used.fetch_sub(bytes, SeqCst);
        used >= self.size && used - bytes < self.size
    }

    pub(super) fn free(&self) -> usize {
        self.size.saturating_sub(self.used.load(SeqCst))
    }

    fn replace(&self, old: WindowSize, new: WindowSize) {
        let change = (new as usize).wrapping_sub(old as usize);
        self.used.fetch_add(change, SeqCst);
    }
}

#[derive(Debug, Default)]
pub(super) struct Reader {
    grown: WindowSize,
    read: WindowSize,
    since: Option<Instant>,
    held: WindowSize,
    pool: Option<Arc<Pool>>,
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

    fn allowed(&self, pool: &Pool) -> WindowSize {
        let most = pool.free().saturating_mul(SHARE);
        most.min(self.grown as usize) as WindowSize
    }

    fn hold(&mut self, pool: &Arc<Pool>, bytes: WindowSize) {
        if bytes != self.held {
            pool.replace(self.held, bytes);
            self.held = bytes;
            self.pool.get_or_insert_with(|| pool.clone());
        }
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
    pool: Option<Arc<Pool>>,
    initial: WindowSize,
    xnet: bool,
}

impl Cap {
    pub(super) fn new(config: &Config) -> Self {
        Cap {
            pool: (config.go_send_growth).map(|size| Arc::new(Pool::new(size as usize))),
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

    fn pool(&self) -> Option<&Arc<Pool>> {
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
