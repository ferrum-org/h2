use super::*;
use crate::Reason;

#[derive(Debug)]
pub(super) struct Counts {
    pub(super) due: std::sync::Arc<Due>,

    /// Acting as a client or server. This allows us to track which values to
    /// inc / dec.
    peer: peer::Dyn,

    /// Maximum number of locally initiated streams
    max_send_streams: usize,

    /// Current number of remote initiated streams
    num_send_streams: usize,

    /// Maximum number of remote initiated streams
    max_recv_streams: usize,

    /// Current number of locally initiated streams
    num_recv_streams: usize,

    /// Maximum number of pending locally reset streams
    max_local_reset_streams: usize,

    /// Current number of pending locally reset streams
    num_local_reset_streams: usize,

    /// XRAY PATCH (section 33): streams the peer opened and reset in this
    /// round whose users still hold them.
    num_held_cancelled: usize,
    num_unsent_closed: usize,
    cancelled_round: u32,

    /// Maximum number of locally reset streams due to protocol error across
    /// the lifetime of the connection.
    ///
    /// When this gets exceeded, we issue GOAWAYs.
    max_local_error_reset_streams: Option<usize>,

    /// Total number of locally reset streams due to protocol error across the
    /// lifetime of the connection.
    num_local_error_reset_streams: usize,

    /// XRAY PATCH (section 11): bytes of the frames this connection received
    /// that carry nothing to anyone: empty, non-final DATA and late HEADERS.
    recv_useless: u64,

    /// XRAY PATCH (section 11): DATA payload this connection received, and
    /// `OPENED_STREAM` for each stream this side opened.
    useful: u64,
}

impl Counts {
    /// Create a new `Counts` using the provided configuration values.
    pub fn new(peer: peer::Dyn, config: &Config) -> Self {
        Counts {
            due: Default::default(),
            peer,
            max_send_streams: config.initial_max_send_streams,
            num_send_streams: 0,
            max_recv_streams: config.remote_max_initiated.unwrap_or(usize::MAX),
            num_recv_streams: 0,
            max_local_reset_streams: config.local_reset_max,
            num_local_reset_streams: 0,
            num_held_cancelled: 0,
            num_unsent_closed: 0,
            cancelled_round: 0,
            max_local_error_reset_streams: config.local_max_error_reset_streams,
            num_local_error_reset_streams: 0,
            recv_useless: 0,
            useful: 0,
        }
    }

    /// XRAY PATCH (section 11): counts a DATA frame that does not end its
    /// stream.
    pub fn record_data_frame(&mut self, payload_len: usize, flow_len: usize) -> Result<(), Error> {
        self.useful += payload_len as u64;
        match payload_len {
            0 => self.record_useless(flow_len),
            _ => Ok(()),
        }
    }

    /// XRAY PATCH (section 11): counts a frame that carries nothing. An error
    /// once they are a flood, by nginx's measure.
    pub fn record_useless(&mut self, len: usize) -> Result<(), Error> {
        self.recv_useless += (crate::frame::HEADER_LEN + len) as u64;
        if self.recv_useless / 8 <= self.useful + USELESS_ALLOWANCE {
            return Ok(());
        }
        tracing::debug!("too many useless frames");
        Err(Error::library_go_away_data(
            Reason::ENHANCE_YOUR_CALM,
            "too_many_useless_frames",
        ))
    }

    /// Returns true when the next opened stream will reach capacity of outbound streams
    ///
    /// The number of client send streams is incremented in prioritize; send_request has to guess if
    /// it should wait before allowing another request to be sent.
    pub fn next_send_stream_will_reach_capacity(&self) -> bool {
        self.max_send_streams <= (self.num_send_streams + 1)
    }

    /// Returns the current peer
    pub fn peer(&self) -> peer::Dyn {
        self.peer
    }

    #[cfg(feature = "unstable")]
    pub fn num_protocol_active_streams(&self) -> usize {
        self.num_send_streams + self.num_recv_streams
    }

    pub fn has_streams(&self) -> bool {
        self.num_send_streams != 0 || self.num_recv_streams != 0
    }

    /// Returns true if we can issue another local reset due to protocol error.
    pub fn can_inc_num_local_error_resets(&self) -> bool {
        if let Some(max) = self.max_local_error_reset_streams {
            max > self.num_local_error_reset_streams
        } else {
            true
        }
    }

    pub fn inc_num_local_error_resets(&mut self) {
        assert!(self.can_inc_num_local_error_resets());

        // Increment the number of remote initiated streams
        self.num_local_error_reset_streams += 1;
    }

    pub(crate) fn max_local_error_resets(&self) -> Option<usize> {
        self.max_local_error_reset_streams
    }

    /// XRAY PATCH (section 25).
    pub fn set_max_recv_streams(&mut self, max: usize) {
        self.max_recv_streams = max;
    }

    /// Returns true if the receive stream concurrency can be incremented
    pub fn can_inc_num_recv_streams(&self) -> bool {
        self.max_recv_streams > self.num_recv_streams
    }

    pub fn is_unsent_behind(&self) -> bool {
        self.num_unsent_closed >= UNSENT_CLOSED_MAX
    }

    /// Increments the number of concurrent receive streams.
    ///
    /// # Panics
    ///
    /// Panics on failure as this should have been validated before hand.
    pub fn inc_num_recv_streams(&mut self, stream: &mut store::Ptr) {
        assert!(self.can_inc_num_recv_streams());
        assert!(!stream.is_counted);

        // Increment the number of remote initiated streams
        self.num_recv_streams += 1;
        stream.is_counted = true;
    }

    /// Returns true if the send stream concurrency can be incremented
    pub fn can_inc_num_send_streams(&self) -> bool {
        self.max_send_streams > self.num_send_streams
    }

    /// Increments the number of concurrent send streams.
    ///
    /// # Panics
    ///
    /// Panics on failure as this should have been validated before hand.
    pub fn inc_num_send_streams(&mut self, stream: &mut store::Ptr) {
        assert!(self.can_inc_num_send_streams());
        assert!(!stream.is_counted);
        self.useful += OPENED_STREAM;

        // Increment the number of remote initiated streams
        self.num_send_streams += 1;
        stream.is_counted = true;
    }

    /// Returns true if the number of pending reset streams can be incremented.
    pub fn can_inc_num_reset_streams(&self) -> bool {
        self.max_local_reset_streams > self.num_local_reset_streams
    }

    /// Increments the number of pending reset streams.
    ///
    /// # Panics
    ///
    /// Panics on failure as this should have been validated before hand.
    pub fn inc_num_reset_streams(&mut self) {
        assert!(self.can_inc_num_reset_streams());

        self.num_local_reset_streams += 1;
    }

    /// XRAY PATCH (section 33).
    pub fn hold_cancelled(&mut self, stream: &mut Stream) {
        let held = stream.is_pending_accept || stream.ref_count > 0;
        if held && stream.cancelled_in.is_none() && !self.peer.is_local_init(stream.id) {
            stream.cancelled_in = Some(self.cancelled_round);
            self.num_held_cancelled += 1;
            self.due.set_users(true);
        }
    }

    /// XRAY PATCH (section 33).
    pub fn release_cancelled(&mut self, stream: &mut Stream) {
        if stream.cancelled_in.take() == Some(self.cancelled_round) {
            self.num_held_cancelled -= 1;
        }
    }

    /// XRAY PATCH (section 33).
    pub fn is_cancelled_behind(&self) -> bool {
        self.num_held_cancelled >= HELD_CANCELLED_MAX
    }

    /// XRAY PATCH (section 33): those held now count no more.
    pub fn forgive_cancelled(&mut self) {
        self.cancelled_round = self.cancelled_round.wrapping_add(1);
        self.num_held_cancelled = 0;
    }

    pub fn apply_remote_settings(&mut self, settings: &frame::Settings, is_initial: bool) {
        match settings.max_concurrent_streams() {
            Some(val) => self.max_send_streams = val as usize,
            None if is_initial => self.max_send_streams = usize::MAX,
            None => {}
        }
    }

    /// Run a block of code that could potentially transition a stream's state.
    ///
    /// If the stream state transitions to closed, this function will perform
    /// all necessary cleanup.
    ///
    /// TODO: Is this function still needed?
    pub fn transition<F, U>(&mut self, mut stream: store::Ptr, f: F) -> U
    where
        F: FnOnce(&mut Self, &mut store::Ptr) -> U,
    {
        // TODO: Does this need to be computed before performing the action?
        let is_pending_reset = stream.is_pending_reset_expiration();

        // Run the action
        let ret = f(self, &mut stream);

        self.transition_after(stream, is_pending_reset);

        ret
    }

    // TODO: move this to macro?
    pub fn transition_after(&mut self, mut stream: store::Ptr, is_reset_counted: bool) {
        tracing::trace!(
            "transition_after; stream={:?}; state={:?}; is_closed={:?}; \
             pending_send_empty={:?}; buffered_send_data={}; \
             num_recv={}; num_send={}",
            stream.id,
            stream.state,
            stream.is_closed(),
            stream.pending_send.is_empty(),
            stream.buffered_send_data,
            self.num_recv_streams,
            self.num_send_streams
        );

        if stream.is_closed() {
            if !stream.is_pending_reset_expiration() {
                stream.unlink();
                if is_reset_counted {
                    self.dec_num_reset_streams();
                }
            }

            let is_request = self.peer.is_server() && !self.peer.is_local_init(stream.id);
            if stream.is_counted && (is_request || !stream.state.is_scheduled_reset()) {
                tracing::trace!("dec_num_streams; stream={:?}", stream.id);
                self.dec_num_streams(&mut stream);
            }
            if is_request && stream.is_unsent_closed != stream.is_pending_send {
                stream.is_unsent_closed = stream.is_pending_send;
                if stream.is_pending_send {
                    self.num_unsent_closed += 1;
                    if self.is_unsent_behind() {
                        self.due.set_users(true);
                    }
                } else {
                    self.num_unsent_closed -= 1;
                }
            }
        }

        // Release the stream if it requires releasing
        if stream.is_released() {
            stream.remove();
        }
    }

    /// Returns the maximum number of streams that can be initiated by this
    /// peer.
    pub(crate) fn max_send_streams(&self) -> usize {
        self.max_send_streams
    }

    /// Returns the maximum number of streams that can be initiated by the
    /// remote peer.
    pub(crate) fn max_recv_streams(&self) -> usize {
        self.max_recv_streams
    }

    fn dec_num_streams(&mut self, stream: &mut store::Ptr) {
        assert!(stream.is_counted);

        if self.peer.is_local_init(stream.id) {
            assert!(self.num_send_streams > 0);
            self.num_send_streams -= 1;
            stream.is_counted = false;
        } else {
            assert!(self.num_recv_streams > 0);
            self.num_recv_streams -= 1;
            stream.is_counted = false;
        }
    }

    fn dec_num_reset_streams(&mut self) {
        assert!(self.num_local_reset_streams > 0);
        self.num_local_reset_streams -= 1;
    }
}

impl Drop for Counts {
    fn drop(&mut self) {
        use std::thread;

        if !thread::panicking() {
            debug_assert!(!self.has_streams());
            debug_assert_eq!(self.num_unsent_closed, 0);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::frame::DEFAULT_INITIAL_WINDOW_SIZE;

    fn counts_config() -> Config {
        Config {
            initial_max_send_streams: 0,
            local_max_buffer_size: 0,
            local_next_stream_id: 2.into(),
            local_push_enabled: false,
            extended_connect_protocol_enabled: false,
            local_reset_duration: Duration::ZERO,
            local_reset_max: 0,
            remote_reset_max: 0,
            remote_init_window_sz: DEFAULT_INITIAL_WINDOW_SIZE,
            remote_max_initiated: None,
            local_max_error_reset_streams: None,
            window_updates: crate::Refresh::Half,
            connection_window_on_receive: false,
            receive_budget: None,
            stream_boost: 0,
            answer_malformed: false,
            browser: None,
            refuse_over_limit: false,
            peer_sized_data_frames: false,
            go_send_growth: None,
        }
    }

    fn counts() -> Counts {
        Counts::new(peer::Dyn::Server, &counts_config())
    }

    #[test]
    fn empty_data_frames_are_a_flood_where_nginx_says_so() {
        for (payload, padding) in [(1, 0), (1 << 20, 0), (1, 256)] {
            let mut counts = counts();
            counts.record_data_frame(payload, payload).unwrap();
            let allowed = 8 * (payload as u64 + USELESS_ALLOWANCE + 1);
            let frames = (allowed - 1) / (crate::frame::HEADER_LEN + padding) as u64;
            for _ in 0..frames {
                counts.record_data_frame(0, padding).unwrap();
            }
            assert!(counts.record_data_frame(0, padding).is_err());
        }
    }
}
