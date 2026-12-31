use super::budget::{Account, Pace, Standing, Turn, Unread};
use super::supply::Supply;
use super::*;
use crate::codec::UserError;
use crate::frame::{BufferUse, PushPromiseHeaderError, Reason, DEFAULT_INITIAL_WINDOW_SIZE};
use crate::proto;

use bytes::BytesMut;
use http::{HeaderMap, Request, Response};

use std::cmp::Ordering;
use std::io;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::Relaxed};
use std::sync::Arc;
use std::task::{Context, Poll, Waker};
use std::time::Instant;

/// XRAY PATCH (section 31): what a peer may send past the credit it had when
/// SETTINGS went out before it must have acknowledged them.
const UNACKNOWLEDGED: u64 = 1 << 20;

/// XRAY PATCH (section 31): the INITIAL_WINDOW_SIZE of a connection that holds
/// too much unread: a new tunnel's first request fits.
const LOWERED_WINDOW: WindowSize = 16 << 10;
/// A stream's own part of the full one, where the rest is lent.
const LENT_PAST: WindowSize = 64 << 10;

const LEFT_FOR_READERS: WindowSize = 256 << 10;

#[derive(Debug, Default)]
pub(crate) struct Due {
    initial_window: AtomicBool,
    users: AtomicBool,
}

impl Due {
    pub(crate) fn initial_window(&self) -> bool {
        self.initial_window.load(Relaxed)
    }

    pub(crate) fn users(&self) -> bool {
        self.users.load(Relaxed)
    }

    pub(super) fn set_users(&self, due: bool) {
        self.users.store(due, Relaxed);
    }
}

/// XRAY PATCH (section 18): what windows grow to with credit of `pool`.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Growth {
    pub pool: &'static AtomicUsize,
    pub stream: WindowSize,
    pub connection: WindowSize,
}

#[derive(Debug)]
pub(super) struct Recv {
    pub(super) due: Arc<Due>,

    /// Initial window size of remote initiated streams
    init_window_sz: WindowSize,

    full_init_window_sz: WindowSize,

    stalled_past: WindowSize,

    lowered_to: Option<WindowSize>,
    lent_past: WindowSize,
    least_window: Option<WindowSize>,

    unacknowledged: Option<u64>,

    /// Connection level flow control governing received data
    flow: FlowControl,

    /// Amount of connection window capacity currently used by outstanding streams.
    in_flight_data: WindowSize,

    /// The lowest stream ID that is still idle
    next_stream_id: Result<StreamId, StreamIdOverflow>,

    /// The stream ID of the last processed stream
    last_processed_id: StreamId,

    /// Any streams with a higher ID are ignored.
    ///
    /// This starts as MAX, but is lowered when a GOAWAY is received.
    ///
    /// > After sending a GOAWAY frame, the sender can discard frames for
    /// > streams initiated by the receiver with identifiers higher than
    /// > the identified last stream.
    max_stream_id: StreamId,

    /// Streams that have pending window updates
    pending_window_updates: store::Queue<stream::NextWindowUpdate>,

    /// New streams to be accepted
    pending_accept: store::Queue<stream::NextAccept>,

    /// XRAY PATCH (section 33): how many streams that is, and past how many
    /// the connection stops reading.
    accept_waiting: usize,
    accept_max: usize,

    /// Locally reset streams that should be reaped when they expire
    pending_reset_expired: store::Queue<stream::NextResetExpire>,

    /// XRAY PATCH (section 27): the connection ended, nothing takes streams
    /// from the queues any more.
    is_over: bool,

    /// How long locally reset streams should ignore received frames
    reset_duration: Duration,

    /// Holds frames that are waiting to be read
    buffer: Buffer<Event>,

    /// If push promises are allowed to be received.
    is_push_enabled: bool,

    /// XRAY PATCH: when credit goes back (upstream's, x/net's or Chrome's).
    window_updates: crate::Refresh,

    /// XRAY PATCH: connection credit returns when DATA arrives (grpc-go), so
    /// a stream whose reader stalls holds only its own stream window.
    connection_window_on_receive: bool,

    /// XRAY PATCH (§14): what the streams hold unread.
    unread: u64,

    /// XRAY PATCH (§18): the shared pool of window growth and the windows
    /// it may give. `None`: windows stay at the initial size.
    pub(super) window_growth: Option<Growth>,

    pub(super) account: Option<Account>,

    /// XRAY PATCH (section 23): [`crate::BrowserReceive::stream_boost`].
    stream_boost: WindowSize,

    supply: Supply,

    pace: Pace,

    widened: WindowSize,

    /// XRAY PATCH (section 24): [`crate::server::Builder::answer_malformed`].
    answer_malformed: bool,

    /// If extended connect protocol is enabled.
    is_extended_connect_protocol_enabled: bool,
}

#[derive(Debug)]
pub(super) enum Event {
    Headers(peer::PollMessage),
    Data(DataEvent),
    Trailers(HeaderMap),
    InformationalHeaders(peer::PollMessage),
}

#[derive(Debug)]
pub(super) enum DataEvent {
    Frame(Bytes),
    /// XRAY PATCH (section 11): small frames, copied.
    Joined(BytesMut),
}

impl DataEvent {
    fn len(&self) -> usize {
        match self {
            DataEvent::Frame(payload) => payload.len(),
            DataEvent::Joined(payload) => payload.len(),
        }
    }

    pub(super) fn into_bytes(self) -> Bytes {
        match self {
            DataEvent::Frame(payload) => payload,
            DataEvent::Joined(payload) => payload.freeze(),
        }
    }

    /// Whether the small `payload` is now part of this event.
    fn join(&mut self, payload: &[u8]) -> bool {
        match self {
            _ if payload.is_empty() => true,
            DataEvent::Joined(joined) if joined.len() < JOINED_DATA => {
                joined.extend_from_slice(payload);
                true
            }
            DataEvent::Frame(first) if first.len() < SMALL_DATA => {
                let mut joined = BytesMut::with_capacity(SMALL_DATA * 2);
                joined.extend_from_slice(first);
                joined.extend_from_slice(payload);
                *self = DataEvent::Joined(joined);
                true
            }
            _ => false,
        }
    }
}

#[derive(Debug)]
pub(super) enum RecvHeaderBlockError {
    Oversize,
    State(Error),
}

#[derive(Debug)]
pub(crate) enum Open {
    PushPromise,
    Headers,
}

impl Recv {
    pub fn new(peer: peer::Dyn, config: &Config) -> Self {
        let next_stream_id = if peer.is_server() { 1 } else { 2 };

        let mut flow = FlowControl::new();

        // connections always have the default window size, regardless of
        // settings
        flow.inc_window(DEFAULT_INITIAL_WINDOW_SIZE)
            .expect("invalid initial remote window size");
        flow.assign_capacity(DEFAULT_INITIAL_WINDOW_SIZE).unwrap();
        flow.begin(tokio::time::Instant::now());

        Recv {
            due: Default::default(),
            init_window_sz: DEFAULT_INITIAL_WINDOW_SIZE,
            full_init_window_sz: DEFAULT_INITIAL_WINDOW_SIZE,
            stalled_past: 0,
            lowered_to: None,
            lent_past: WindowSize::MAX,
            least_window: None,
            unacknowledged: Some(u64::from(DEFAULT_INITIAL_WINDOW_SIZE) + UNACKNOWLEDGED),
            flow,
            in_flight_data: 0 as WindowSize,
            next_stream_id: Ok(next_stream_id.into()),
            pending_window_updates: store::Queue::new(),
            last_processed_id: StreamId::ZERO,
            max_stream_id: StreamId::MAX,
            pending_accept: store::Queue::new(),
            accept_waiting: 0,
            accept_max: config.remote_reset_max,
            pending_reset_expired: store::Queue::new(),
            is_over: false,
            reset_duration: config.local_reset_duration,
            buffer: Buffer::new(),
            is_push_enabled: config.local_push_enabled,
            is_extended_connect_protocol_enabled: config.extended_connect_protocol_enabled,
            window_updates: config.window_updates,
            connection_window_on_receive: config.connection_window_on_receive,
            unread: 0,
            window_growth: None,
            account: config.receive_budget.clone().map(Account::new),
            stream_boost: config.stream_boost,
            supply: Supply::default(),
            pace: Pace::default(),
            widened: 0,
            answer_malformed: config.answer_malformed,
        }
    }

    /// XRAY PATCH (section 23): what a new local stream's window grows by
    /// after its HEADERS.
    pub fn stream_boost(&self) -> WindowSize {
        match self.is_lowered() {
            true => 0,
            false => self.stream_boost,
        }
    }

    fn is_lowered(&self) -> bool {
        self.init_window_sz < self.full_init_window_sz
    }

    pub fn open_window(&self, stream: &mut Stream) {
        if self.is_lowered() {
            let start = self.lent_past.min(self.full_init_window_sz);
            stream.taken_back = i64::from(start - self.init_window_sz);
            stream.short = self.start_window() - start;
        }
    }

    /// Returns the initial receive window size
    pub fn init_window_sz(&self) -> WindowSize {
        self.init_window_sz
    }

    /// Returns the ID of the last processed stream
    pub fn last_processed_id(&self) -> StreamId {
        self.last_processed_id
    }

    /// Update state reflecting a new, remotely opened stream
    ///
    /// Returns the stream state if successful. `None` if refused
    pub fn open(
        &mut self,
        id: StreamId,
        mode: Open,
        counts: &mut Counts,
    ) -> Result<Option<StreamId>, Error> {
        counts.peer().ensure_can_open(id, mode)?;

        let next_id = self.next_stream_id()?;
        if id < next_id {
            proto_err!(conn: "id ({:?}) < next_id ({:?})", id, next_id);
            return Err(Error::library_go_away(Reason::PROTOCOL_ERROR));
        }

        self.next_stream_id = id.next_id();

        if !counts.can_inc_num_recv_streams() {
            return Ok(None);
        }

        Ok(Some(id))
    }

    /// Transition the stream state based on receiving headers
    ///
    /// The caller ensures that the frame represents headers and not trailers.
    pub fn recv_headers(
        &mut self,
        frame: frame::Headers,
        stream: &mut store::Ptr,
        counts: &mut Counts,
    ) -> Result<(), RecvHeaderBlockError> {
        tracing::trace!("opening stream; init_window={}", self.init_window_sz);
        let is_initial = stream.state.recv_open(&frame)?;

        // Informational responses do not transition a remotely reserved stream
        // out of `ReservedRemote`. As a result, `recv_open` reports each of them
        // as initial. Only account for the stream once.
        if is_initial {
            if !counts.peer().is_local_init(frame.stream_id()) {
                self.open_window(stream);
            }
            if frame.stream_id() > self.last_processed_id {
                self.last_processed_id = frame.stream_id();
            }

            if !stream.is_counted {
                // Increment the number of concurrent streams
                counts.inc_num_recv_streams(stream);
            }
        }

        let mut malformed = self.answer_malformed && frame.is_malformed();
        {
            use super::stream::ContentLength;
            use http::header;

            let mut first_content_length = None;
            for content_length in frame.fields().get_all(header::CONTENT_LENGTH) {
                let content_length = match frame::parse_u64(content_length.as_bytes()) {
                    Ok(v) => v,
                    Err(_) if self.answer_malformed => {
                        malformed = true;
                        first_content_length = None;
                        break;
                    }
                    Err(_) => {
                        proto_err!(stream: "could not parse content-length; stream={:?}", stream.id);
                        return Err(Error::library_reset(stream.id, Reason::PROTOCOL_ERROR).into());
                    }
                };

                if let Some(first) = first_content_length {
                    if content_length != first {
                        proto_err!(stream: "conflicting content-length headers; stream={:?}", stream.id);
                        return Err(Error::library_reset(stream.id, Reason::PROTOCOL_ERROR).into());
                    }
                } else {
                    first_content_length = Some(content_length);
                }
            }

            if let Some(content_length) =
                first_content_length.filter(|_| !stream.content_length.is_head())
            {
                stream.content_length = ContentLength::Remaining(content_length);
                // END_STREAM on headers frame with non-zero content-length is malformed.
                // https://datatracker.ietf.org/doc/html/rfc9113#section-8.1.1
                if frame.is_end_stream()
                    && content_length > 0
                    && frame
                        .pseudo()
                        .status
                        .map_or(true, |status| status != 204 && status != 304)
                {
                    if !self.answer_malformed {
                        proto_err!(stream: "recv_headers with END_STREAM: content-length is not zero; stream={:?};", stream.id);
                        return Err(Error::library_reset(stream.id, Reason::PROTOCOL_ERROR).into());
                    }
                    malformed = true;
                }
            }
        }

        if frame.is_over_size() {
            // A frame is over size if the decoded header block was bigger than
            // SETTINGS_MAX_HEADER_LIST_SIZE.
            //
            // > A server that receives a larger header block than it is willing
            // > to handle can send an HTTP 431 (Request Header Fields Too
            // > Large) status code [RFC6585]. A client can discard responses
            // > that it cannot process.
            //
            // So, if peer is a server, we'll send a 431. In either case,
            // an error is recorded, which will send a REFUSED_STREAM,
            // since we don't want any of the data frames either.
            tracing::debug!(
                "stream error REQUEST_HEADER_FIELDS_TOO_LARGE -- \
                 recv_headers: frame is over size; stream={:?}",
                stream.id
            );
            return Err(RecvHeaderBlockError::Oversize);
        }

        let stream_id = frame.stream_id();
        let (mut pseudo, fields) = frame.into_parts();

        if self.answer_malformed && counts.peer().is_server() {
            let path = pseudo.path.as_ref().map(|path| path.as_str());
            malformed |= pseudo.protocol.take().is_some()
                | pseudo.status.take().is_some()
                | pseudo.method.is_none()
                | pseudo.scheme.as_ref().map_or(true, |scheme| {
                    scheme.as_str().parse::<http::uri::Scheme>().is_err()
                })
                | path.map_or(true, |path| {
                    path.parse::<http::uri::PathAndQuery>().is_err()
                });
            if malformed {
                pseudo.method.get_or_insert(http::Method::GET);
                pseudo.scheme = Some(crate::hpack::BytesStr::from_static("https"));
                pseudo.path = Some(crate::hpack::BytesStr::from_static("/"));
            }
        }

        if pseudo.protocol.is_some()
            && counts.peer().is_server()
            && !self.is_extended_connect_protocol_enabled
        {
            proto_err!(stream: "cannot use :protocol if extended connect protocol is disabled; stream={:?}", stream.id);
            return Err(Error::library_reset(stream.id, Reason::PROTOCOL_ERROR).into());
        }

        if pseudo.status.is_some() && counts.peer().is_server() {
            proto_err!(stream: "cannot use :status header for requests; stream={:?}", stream.id);
            return Err(Error::library_reset(stream.id, Reason::PROTOCOL_ERROR).into());
        }

        if !pseudo.is_informational() {
            let mut connect = false;
            if self.answer_malformed {
                if let Some(authority) = pseudo.authority.take() {
                    match authority.parse::<http::uri::Authority>() {
                        Ok(_) => pseudo.authority = Some(authority),
                        Err(_) => malformed = true,
                    }
                }
                connect = pseudo.method == Some(http::Method::CONNECT)
                    && pseudo.protocol.is_none()
                    && pseudo.scheme.is_some()
                    && pseudo.path.is_some();
                if connect {
                    pseudo.method = Some(http::Method::GET);
                }
            }
            let mut message = counts
                .peer()
                .convert_poll_message(pseudo, fields, stream_id)?;
            if let peer::PollMessage::Server(request) = &mut message {
                if connect {
                    *request.method_mut() = http::Method::CONNECT;
                }
                if malformed {
                    request.extensions_mut().insert(crate::ext::Malformed);
                }
            }

            // Push the frame onto the stream's recv buffer
            stream
                .pending_recv
                .push_back(&mut self.buffer, Event::Headers(message));
            stream.notify_recv();

            // Only servers can receive a headers frame that initiates the stream.
            // This is verified in `Streams` before calling this function.
            if counts.peer().is_server() {
                // Correctness: never push a stream to `pending_accept` without having the
                // corresponding headers frame pushed to `stream.pending_recv`.
                self.pending_accept.push(stream);
                self.accept_waiting += 1;
                if self.is_accept_behind() {
                    self.due.set_users(true);
                }
            }
        } else {
            // This is an informational response (1xx status code)
            // Convert to response and store it for polling
            let message = counts
                .peer()
                .convert_poll_message(pseudo, fields, stream_id)?;

            tracing::trace!("Received informational response: stream_id={:?}", stream_id);

            // Push the informational response onto the stream's recv buffer
            // with a special event type so it can be polled separately
            stream
                .pending_recv
                .push_back(&mut self.buffer, Event::InformationalHeaders(message));
            stream.notify_recv();
        }

        Ok(())
    }

    /// Called by the server to get the request
    ///
    /// # Panics
    ///
    /// Panics if `stream.pending_recv` has no `Event::Headers` queued.
    ///
    pub fn take_request(&mut self, stream: &mut store::Ptr) -> Request<()> {
        use super::peer::PollMessage::*;

        match stream.pending_recv.pop_front(&mut self.buffer) {
            Some(Event::Headers(Server(request))) => request,
            _ => unreachable!("server stream queue must start with Headers"),
        }
    }

    /// Called by the client to get pushed response
    pub fn poll_pushed(
        &mut self,
        cx: &Context,
        stream: &mut store::Ptr,
    ) -> Poll<Option<Result<(Request<()>, store::Key), proto::Error>>> {
        use super::peer::PollMessage::*;

        let mut ppp = stream.pending_push_promises.take();
        let pushed = ppp.pop(stream.store_mut()).map(|mut pushed| {
            match pushed.pending_recv.pop_front(&mut self.buffer) {
                Some(Event::Headers(Server(headers))) => (headers, pushed.key()),
                // When frames are pushed into the queue, it is verified that
                // the first frame is a HEADERS frame.
                _ => panic!("Headers not set on pushed stream"),
            }
        });
        stream.pending_push_promises = ppp;
        if let Some(p) = pushed {
            Poll::Ready(Some(Ok(p)))
        } else {
            let is_open = stream.state.ensure_recv_open()?;

            if is_open {
                stream.push_task = Some(cx.waker().clone());
                Poll::Pending
            } else {
                Poll::Ready(None)
            }
        }
    }

    /// Called by the client to get the response
    pub fn poll_response(
        &mut self,
        cx: &Context,
        stream: &mut store::Ptr,
    ) -> Poll<Result<Response<()>, proto::Error>> {
        use super::peer::PollMessage::*;

        // Skip over any interim informational headers to find the main response
        loop {
            match stream.pending_recv.pop_front(&mut self.buffer) {
                Some(Event::Headers(Client(response))) => return Poll::Ready(Ok(response)),
                Some(Event::InformationalHeaders(_)) => {
                    tracing::trace!("Skipping informational response in poll_response - should be consumed via poll_informational; stream_id={:?}", stream.id);
                    continue;
                }
                Some(_) => panic!("poll_response called after response returned"),
                None => {
                    if !stream.state.ensure_recv_open()? {
                        proto_err!(stream: "poll_response: stream={:?} is not opened;",  stream.id);
                        return Poll::Ready(Err(Error::library_reset(
                            stream.id,
                            Reason::PROTOCOL_ERROR,
                        )));
                    }

                    stream.recv_task = Some(cx.waker().clone());
                    return Poll::Pending;
                }
            }
        }
    }

    /// Called by the client to get informational responses (1xx status codes)
    pub fn poll_informational(
        &mut self,
        cx: &Context,
        stream: &mut store::Ptr,
    ) -> Poll<Option<Result<Response<()>, proto::Error>>> {
        use super::peer::PollMessage::*;

        // Try to pop the front event and check if it's an informational response
        // If it's not, we put it back
        if let Some(event) = stream.pending_recv.pop_front(&mut self.buffer) {
            match event {
                Event::Headers(Client(response)) => {
                    // Final response
                    stream
                        .pending_recv
                        .push_front(&mut self.buffer, Event::Headers(Client(response)));
                    return Poll::Ready(None);
                }
                Event::InformationalHeaders(Client(response)) => {
                    // Found an informational response, return it
                    return Poll::Ready(Some(Ok(response)));
                }
                other => {
                    // Not an informational response, put it back at the front
                    stream.pending_recv.push_front(&mut self.buffer, other);
                }
            }
        }

        // No informational response available at the front
        if stream.state.ensure_recv_open()? {
            // Request to get notified once more frames arrive
            stream.recv_task = Some(cx.waker().clone());
            Poll::Pending
        } else {
            // No more frames will be received
            Poll::Ready(None)
        }
    }

    /// Transition the stream based on receiving trailers
    pub fn recv_trailers(
        &mut self,
        frame: frame::Headers,
        stream: &mut store::Ptr,
    ) -> Result<(), Error> {
        // Transition the state
        stream.state.recv_close()?;
        stream.settle();

        if stream.ensure_content_length_zero().is_err() {
            proto_err!(stream: "recv_trailers: content-length is not zero; stream={:?};",  stream.id);
            return Err(Error::library_reset(stream.id, Reason::PROTOCOL_ERROR));
        }

        let trailers = frame.into_fields();

        // Push the frame onto the stream's recv buffer
        stream
            .pending_recv
            .push_back(&mut self.buffer, Event::Trailers(trailers));
        stream.notify_recv();

        Ok(())
    }

    /// Releases capacity of the connection
    pub fn release_connection_capacity(&mut self, capacity: WindowSize, task: &mut Option<Waker>) {
        tracing::trace!(
            "release_connection_capacity; size={}, connection in_flight_data={}",
            capacity,
            self.in_flight_data,
        );

        // Decrement in-flight data
        self.in_flight_data -= capacity;

        // Assign capacity to connection
        // TODO: proper error handling
        let _res = self.flow.assign_capacity(capacity);
        debug_assert!(_res.is_ok());
        self.flow.check_due(
            self.window_updates,
            self.in_flight_data,
            self.widened,
            tokio::time::Instant::now,
        );
        self.check_short();

        if self
            .flow
            .unclaimed_capacity(self.window_updates, self.in_flight_data)
            .is_some()
        {
            if let Some(task) = task.take() {
                task.wake();
            }
        }
    }

    /// XRAY PATCH (section 14): while streams owe the connection credit
    /// (they got past the limit, and what they hold since is not read),
    /// see [`FlowControl::check_short`]. With a limit, what the connection
    /// has in flight is what they owe.
    fn check_short(&mut self) {
        if self.account.is_some() && self.in_flight_data > 0 {
            self.flow.check_short(self.window_updates);
        }
    }

    /// The streams that stopped take what is left to them in the connection's
    /// window, less each since it is lowered, and those that read still have
    /// some of it.
    fn owed_to_readers(&self) -> WindowSize {
        if self.lowered_to.is_none() {
            return 0;
        }
        let window = self.flow.available().as_size();
        (LEFT_FOR_READERS.saturating_sub(window)).min(self.in_flight_data)
    }

    pub fn pay_connection(&mut self, task: &mut Option<Waker>) {
        let due = self.fits_budget(self.in_flight_data);
        if self.account.is_some() && due > 0 {
            self.release_connection_capacity(due, task);
        }
        self.wake_to_announce(task);
    }

    fn fits_budget(&self, credit: WindowSize) -> WindowSize {
        let within = self.account.as_ref().filter(|account| !account.is_over());
        let (Some(account), Some(least)) = (within, self.least_window) else {
            return credit;
        };
        let most = account.room().max(least);
        let window = self.flow.available().as_size();
        self.in_flight_data.min(most.saturating_sub(window))
    }

    fn pay_for(&mut self, read: WindowSize, stream: &mut Stream, task: &mut Option<Waker>) {
        let owed = match self.account {
            Some(_) => read.min(self.in_flight_data),
            None => read.min(stream.conn_owed),
        };
        if owed > 0 {
            stream.conn_owed = stream.conn_owed.saturating_sub(owed);
            self.release_connection_capacity(owed, task);
        }
    }

    pub fn may_run_out_of_credit(&self, store: &mut Store) -> bool {
        if !self.account.as_ref().is_some_and(Account::is_over) {
            return false;
        }
        let mut promised = u64::from(self.init_window_sz);
        store.for_each(|stream| promised += u64::from(stream.recv_flow.window_size()));
        promised > u64::from(self.flow.window_size())
    }

    fn count_unread(&mut self) {
        if let Some(account) = &mut self.account {
            account.count_unread(self.unread);
        }
    }

    fn count_standing(&self, stream: &mut Stream) {
        let Some(lowered) = self.lowered_to else {
            return;
        };
        let stands = stream.in_flight_recv_data >= lowered;
        if stands != stream.standing.is_some() {
            let account = self.account.as_ref().filter(|_| stands);
            stream.standing = account.map(Standing::new);
        }
    }

    fn wake_to_announce(&mut self, task: &mut Option<Waker>) {
        if self.note_initial_window() {
            if let Some(task) = task.take() {
                task.wake();
            }
        }
    }

    /// Releases capacity back to the connection & stream
    pub fn release_capacity(
        &mut self,
        capacity: WindowSize,
        stream: &mut store::Ptr,
        task: &mut Option<Waker>,
    ) -> Result<(), UserError> {
        tracing::trace!("release_capacity; size={}", capacity);

        if capacity > stream.in_flight_recv_data {
            return Err(UserError::ReleaseCapacityTooBig);
        }

        // XRAY PATCH (§14): the connection's part for what it did not get
        // on receipt.
        self.pay_for(capacity, stream, task);
        self.unread -= capacity as u64;
        stream.unread_since = self.now_if_past_share();

        // Decrement in-flight data
        stream.in_flight_recv_data -= capacity;
        self.count_standing(stream);

        // Assign capacity to stream
        // TODO: proper error handling
        let capacity = match self.account.as_ref() {
            Some(account) if stream.state.is_recv_streaming() => {
                let held = stream.in_flight_recv_data;
                let start = self.start_window() - stream.short;
                let Stream { loan, taker, .. } = &mut **stream;
                if !self.grows_when_starved() {
                    loan.weigh(start, account, capacity);
                }
                if let Some(taker) = taker.as_mut() {
                    loan.prove(account, start, taker);
                }
                let credit = loan.release(account, capacity, held);
                if let Some(taker) = taker.as_mut().filter(|_| credit > capacity) {
                    taker.grew();
                }
                credit
            }
            _ => self.resize_window(capacity, stream),
        };
        stream.settle();
        let extra = i64::from(capacity).min(-stream.taken_back).max(0);
        stream.taken_back += extra;
        let capacity = capacity - extra as WindowSize;
        let _res = stream.recv_flow.assign_capacity(capacity);
        debug_assert!(_res.is_ok());
        let (in_flight, growth) = (stream.in_flight_recv_data, stream.loan.growth());
        stream.recv_flow.check_due(
            self.window_updates,
            in_flight,
            growth,
            tokio::time::Instant::now,
        );

        // A closed receive half cannot use stream credit. In particular, the
        // application may drain buffered DATA after the driver handled EOF;
        // enqueuing here would orphan a WINDOW_UPDATE after queue cleanup.
        // Connection credit and in-flight accounting above still get restored.
        if stream.state.is_recv_streaming()
            && !self.has_enough(stream)
            && stream
                .recv_flow
                .unclaimed_capacity(self.window_updates, stream.in_flight_recv_data)
                .is_some()
        {
            // Queue the stream for sending the WINDOW_UPDATE frame.
            self.pending_window_updates.push(stream);

            if let Some(task) = task.take() {
                task.wake();
            }
        }
        self.count_unread();
        self.wake_to_announce(task);

        Ok(())
    }

    /// XRAY PATCH (§18): returns the credit to hand back for `released` bytes.
    /// A reader that keeps up borrows as much again from the pool, up to the
    /// maximum window; one that still has more than half its window unread
    /// (a slow or parked reader) hands that much of its growth back instead.
    fn resize_window(&self, released: WindowSize, stream: &mut Stream) -> WindowSize {
        let Some(Growth {
            pool, stream: max, ..
        }) = self.window_growth
        else {
            return released;
        };
        if !stream.state.is_recv_streaming() {
            return released;
        }
        if stream.in_flight_recv_data > (self.init_window_sz + stream.recv_growth) / 2 {
            let back = released.min(stream.recv_growth);
            stream.recv_growth -= back;
            pool.fetch_add(back as usize, Relaxed);
            return released - back;
        }
        let room = max.saturating_sub(self.init_window_sz + stream.recv_growth);
        let want = released.min(room) as usize;
        let got = pool
            .try_update(Relaxed, Relaxed, |free| Some(free - free.min(want)))
            .map_or(0, |free| free.min(want)) as WindowSize;
        stream.recv_growth += got;
        released + got
    }

    pub fn inherit_window(
        &mut self,
        window: WindowSize,
        stream: &mut store::Ptr,
        task: &mut Option<Waker>,
    ) {
        let Some(account) = &self.account else {
            return;
        };
        if !stream.is_recv || !stream.state.is_recv_streaming() {
            return;
        }
        let start = self.full_init_window_sz - stream.short;
        let credit = stream.loan.inherit(account, start, window);
        let _res = stream.recv_flow.assign_capacity(credit);
        debug_assert!(_res.is_ok());
        self.queue_window_update(stream, task);
    }

    fn start_window(&self) -> WindowSize {
        self.full_init_window_sz.saturating_add(self.stream_boost)
    }

    pub fn grow_windows(&mut self, max: WindowSize) {
        if let Some(account) = &mut self.account {
            account.grow_to(max);
        }
        self.count_waits();
    }

    fn count_waits(&self) {
        if let Some(account) = self.account.as_ref().filter(|_| !self.is_browser()) {
            account.count_waits_from(self.start_window());
        }
    }

    fn is_browser(&self) -> bool {
        matches!(
            self.window_updates,
            crate::Refresh::Chrome | crate::Refresh::Firefox
        )
    }

    fn grows_when_starved(&self) -> bool {
        self.is_browser() && self.account.as_ref().is_some_and(|a| a.max() > 0)
    }

    fn grow_if_starved(&mut self, stream: &mut Stream) {
        if !self.grows_when_starved() {
            return;
        }
        let reader_waits = stream.in_flight_recv_data == 0;
        let left = stream.recv_flow.window_size();
        if stream.supply.arrived(left, reader_waits) {
            let start = self.start_window() - stream.short;
            let account = self.account.as_ref().expect("checked above");
            stream.loan.earn_twice(start, account);
        }
        if self.supply.arrived(self.flow.window_size(), reader_waits) {
            self.widen_connection();
        }
    }

    fn full_connection_window(&self) -> WindowSize {
        let available = self.flow.available().as_size();
        available.saturating_add(self.in_flight_data)
    }

    pub fn wider_connection_window(
        &mut self,
        read: WindowSize,
        growth: WindowSize,
    ) -> Option<WindowSize> {
        let max = match (&self.account, self.window_growth) {
            (Some(account), _) => account.connection_max(),
            (None, growth) => growth?.connection,
        };
        let window = self.full_connection_window();
        if window >= max || self.is_browser() {
            return None;
        }
        (growth > 0 || self.pace.keeps_up(read, window)).then_some(max)
    }

    fn widen_connection(&mut self) {
        let max = self.account.as_ref().map_or(0, Account::connection_max);
        let window = self.full_connection_window();
        let start = window - self.widened;
        let wide = max.saturating_add(FlowControl::held_back(self.window_updates, start));
        if window < wide {
            self.widened = wide - start;
            let _res = self.set_target_connection_window(wide, &mut None);
            debug_assert!(_res.is_ok());
        }
    }

    pub fn earned_window(&self, stream: &Stream) -> WindowSize {
        self.full_init_window_sz - stream.short + stream.loan.earned()
    }

    pub fn narrow_window_with_budget(&mut self, least: WindowSize) {
        self.least_window = Some(least);
    }

    pub fn lend_lowered_windows(&mut self) {
        self.lent_past = LENT_PAST;
    }

    fn lent(&self) -> WindowSize {
        match self.is_lowered() {
            true => self.full_init_window_sz.saturating_sub(self.lent_past),
            false => 0,
        }
    }

    pub fn stalled_past(&mut self, unread: WindowSize) {
        self.stalled_past = unread;
        self.due.initial_window.store(true, Relaxed);
    }

    pub fn lower_windows_with_budget(&mut self, to: WindowSize) {
        self.lowered_to = Some(to);
        self.lent_past = to;
        self.due.initial_window.store(true, Relaxed);
    }

    /// XRAY PATCH (section 31): the INITIAL_WINDOW_SIZE to announce: a small one
    /// for new streams while the connection holds more than `stalled_past`
    /// unread, the full one again once it holds less than a quarter of that.
    fn due_initial_window(&self) -> Option<WindowSize> {
        let account = self.account.as_ref()?;
        if self.lowered_to.is_some() {
            let window = match self.is_lowered() {
                true if !account.is_half_spent() => self.full_init_window_sz,
                false if account.is_full_of_many() => self.lowered_window(),
                _ => return None,
            };
            return Some(window).filter(|&window| window != self.init_window_sz);
        }
        if self.stalled_past == 0 {
            return None;
        }
        let lowered = self.is_lowered();
        if !lowered && !self.unread_past_own() && !account.is_over() {
            return None;
        }
        let part = account.part(self.stalled_past);
        let (now, full) = (self.init_window_sz, self.full_init_window_sz);
        let window = match now < full {
            _ if account.is_over() => 0,
            true if self.unread < part / 4 => full,
            false if self.unread > part => self.lowered_window(),
            _ => now,
        };
        (window != now).then_some(window)
    }

    fn unread_past_own(&self) -> bool {
        self.unread > super::budget::OWN.min(self.stalled_past as usize) as u64
    }

    fn note_initial_window(&self) -> bool {
        let due = self.due_initial_window().is_some();
        if due {
            self.due.initial_window.store(true, Relaxed);
        }
        due
    }

    fn now_if_past_share(&self) -> Option<u64> {
        self.account.as_ref()?.now_if_past_share()
    }

    pub fn unread(&self, stream: &Stream) -> Option<Unread> {
        if stream.pending_recv.is_empty() || stream.is_pending_accept {
            return None;
        }
        let held = Some(stream.in_flight_recv_data).filter(|&held| held > 0)?;
        let past_share = self.account.as_ref()?.past_share_since()?;
        let since = stream.unread_since.unwrap_or(past_share);
        Some(Unread { since, held })
    }

    pub fn turn(&self, stream: &Stream, now: u64) -> Option<Turn> {
        let unread = self.unread(stream)?;
        let unread_seconds = self.account.as_ref()?.unread_seconds(stream.taker.as_ref());
        Some(unread.turn(now, unread_seconds))
    }

    pub fn ask_taker(&self, stream: &mut Stream, now: u64) {
        let Some(taker) = &mut stream.taker else {
            return;
        };
        if taker.has_taken() {
            if self.unread(stream).is_some() {
                stream.unread_since = Some(now);
            }
        } else {
            stream.loan.leave_own(stream.in_flight_recv_data);
        }
    }

    fn lowered_window(&self) -> WindowSize {
        let lowered = self.lowered_to.unwrap_or(LOWERED_WINDOW);
        lowered.min(self.full_init_window_sz)
    }

    pub fn take_initial_window(&mut self) -> Option<WindowSize> {
        self.due.initial_window.store(false, Relaxed);
        let window = self.due_initial_window()?;
        self.initial_window_sent();
        Some(window)
    }

    fn initial_window_sent(&mut self) {
        self.unacknowledged = Some(u64::from(self.flow.window_size()) + UNACKNOWLEDGED);
    }

    fn give_back(&self, stream: &mut Stream) -> Result<(), proto::Error> {
        let lent = self.lent();
        let mut credit = std::mem::take(&mut stream.taken_back);
        if let Some(account) = self.account.as_ref().filter(|_| lent > stream.short) {
            stream.short = lent;
            credit -= i64::from(lent);
            if self.lowered_to.is_none() {
                credit += i64::from(stream.loan.earn(account, lent));
            }
        }
        stream.taken_back = credit.min(0);
        (stream.recv_flow)
            .assign_capacity(credit.max(0) as WindowSize)
            .map_err(proto::Error::library_go_away)?;
        stream.recv_flow.check_short(self.window_updates);
        Ok(())
    }

    fn has_enough(&self, stream: &Stream) -> bool {
        stream.in_flight_recv_data as usize > super::budget::OWN
            && self.account.as_ref().is_some_and(Account::is_half_spent)
    }

    fn queue_window_update(&mut self, stream: &mut store::Ptr, task: &mut Option<Waker>) {
        let in_flight = stream.in_flight_recv_data;
        if (stream.recv_flow)
            .unclaimed_capacity(self.window_updates, in_flight)
            .is_some()
        {
            self.pending_window_updates.push(stream);
            if let Some(task) = task.take() {
                task.wake();
            }
        }
    }

    /// Release any unclaimed capacity for a closed stream.
    pub fn release_closed_capacity(&mut self, stream: &mut store::Ptr, task: &mut Option<Waker>) {
        debug_assert_eq!(stream.ref_count, 0);

        if stream.in_flight_recv_data != 0 {
            tracing::trace!(
                "auto-release closed stream ({:?}) capacity: {:?}",
                stream.id,
                stream.in_flight_recv_data,
            );

            let owed = std::mem::take(&mut stream.conn_owed);
            if owed > 0 {
                self.release_connection_capacity(owed, task);
            }
            self.unread -= stream.in_flight_recv_data as u64;
            stream.in_flight_recv_data = 0;
        }

        self.clear_recv_buffer(stream, task);
    }

    /// Set the "target" connection window size.
    ///
    /// By default, all new connections start with 64kb of window size. As
    /// streams used and release capacity, we will send WINDOW_UPDATEs for the
    /// connection to bring it back up to the initial "target".
    ///
    /// Setting a target means that we will try to tell the peer about
    /// WINDOW_UPDATEs so the peer knows it has about `target` window to use
    /// for the whole connection.
    ///
    /// The `task` is an optional parked task for the `Connection` that might
    /// be blocked on needing more window capacity.
    pub fn set_target_connection_window(
        &mut self,
        target: WindowSize,
        task: &mut Option<Waker>,
    ) -> Result<(), Reason> {
        tracing::trace!(
            "set_target_connection_window; target={}; available={}, reserved={}",
            target,
            self.flow.available(),
            self.in_flight_data,
        );

        // The current target connection window is our `available` plus any
        // in-flight data reserved by streams.
        //
        // Update the flow controller with the difference between the new
        // target and the current target.
        let current = self
            .flow
            .available()
            .add(self.in_flight_data)?
            .checked_size();
        if target > current {
            self.flow.assign_capacity(target - current)?;
            self.flow.grant();
        } else {
            self.flow.claim_capacity(current - target)?;
        }

        // If changing the target capacity means we gained a bunch of capacity,
        // enough that we went over the update threshold, then schedule sending
        // a connection WINDOW_UPDATE.
        if self
            .flow
            .unclaimed_capacity(self.window_updates, self.in_flight_data)
            .is_some()
        {
            if let Some(task) = task.take() {
                task.wake();
            }
        }
        Ok(())
    }

    pub(crate) fn apply_local_settings(
        &mut self,
        settings: &frame::Settings,
        store: &mut Store,
    ) -> Result<(), proto::Error> {
        self.unacknowledged = None;
        self.due.initial_window.store(true, Relaxed);
        if let Some(val) = settings.is_extended_connect_protocol_enabled() {
            self.is_extended_connect_protocol_enabled = val;
        }

        if let Some(target) = settings.initial_window_size() {
            let old_sz = self.init_window_sz;
            self.init_window_sz = target;
            let own = [self.full_init_window_sz, self.lowered_window(), 0];
            let lowers = self.stalled_past > 0 || self.lowered_to.is_some();
            let held = lowers && own.contains(&old_sz) && own.contains(&target);
            if !held {
                self.full_init_window_sz = target;
                self.count_waits();
            }

            tracing::trace!("update_initial_window_size; new={}; old={}", target, old_sz,);

            // Per RFC 7540 §6.9.2:
            //
            // In addition to changing the flow-control window for streams that are
            // not yet active, a SETTINGS frame can alter the initial flow-control
            // window size for streams with active flow-control windows (that is,
            // streams in the "open" or "half-closed (remote)" state). When the
            // value of SETTINGS_INITIAL_WINDOW_SIZE changes, a receiver MUST adjust
            // the size of all stream flow-control windows that it maintains by the
            // difference between the new value and the old value.
            //
            // A change to `SETTINGS_INITIAL_WINDOW_SIZE` can cause the available
            // space in a flow-control window to become negative. A sender MUST
            // track the negative flow-control window and MUST NOT send new
            // flow-controlled frames until it receives WINDOW_UPDATE frames that
            // cause the flow-control window to become positive.

            match target.cmp(&old_sz) {
                Ordering::Less => {
                    // We must decrease the (local) window on every open stream.
                    let dec = old_sz - target;
                    tracing::trace!("decrementing all windows; dec={}", dec);

                    store.try_for_each(|mut stream| {
                        stream
                            .recv_flow
                            .dec_recv_window(dec)
                            .map_err(proto::Error::library_go_away)?;
                        if held {
                            stream.taken_back += i64::from(dec);
                        }
                        if held && stream.recv_task.is_some() {
                            self.give_back(&mut stream)?;
                            if let Some(account) = &self.account {
                                stream.loan.ran_dry(account);
                            }
                            self.pending_window_updates.push(&mut stream);
                        }
                        Ok::<_, proto::Error>(())
                    })?;
                }
                Ordering::Greater => {
                    // We must increase the (local) window on every open stream.
                    let inc = target - old_sz;
                    tracing::trace!("incrementing all windows; inc={}", inc);
                    store.try_for_each(|mut stream| {
                        // XXX: Shouldn't the peer have already noticed our
                        // overflow and sent us a GOAWAY?
                        stream
                            .recv_flow
                            .inc_window(inc)
                            .map_err(proto::Error::library_go_away)?;
                        stream
                            .recv_flow
                            .assign_capacity(inc)
                            .map_err(proto::Error::library_go_away)?;
                        if held {
                            stream.taken_back -= i64::from(inc);
                            if target == self.full_init_window_sz {
                                let short = std::mem::take(&mut stream.short);
                                stream.taken_back += i64::from(short);
                                stream.loan.unearn(short);
                            }
                        }
                        Ok::<_, proto::Error>(())
                    })?;
                }
                Ordering::Equal => (),
            }
            let due = self.owed_to_readers();
            if due > 0 {
                self.release_connection_capacity(due, &mut None);
            }
        }

        Ok(())
    }

    pub fn is_end_stream(&self, stream: &store::Ptr) -> bool {
        if !stream.state.is_recv_end_stream() {
            return false;
        }

        stream.pending_recv.is_empty()
    }

    pub fn recv_data(&mut self, frame: frame::Data, stream: &mut store::Ptr) -> Result<(), Error> {
        // could include padding
        let sz = frame.flow_controlled_len();

        // This should have been enforced at the codec::FramedRead layer, so
        // this is just a sanity check.
        assert!(sz <= MAX_WINDOW_SIZE as usize);

        let sz = sz as WindowSize;

        // XRAY PATCH (section 32): what comes behind a stream's end, too.
        let is_ignoring_frame = stream.state.is_closed() || stream.state.is_recv_end_stream();

        if !is_ignoring_frame && !stream.state.is_recv_streaming() {
            // TODO: There are cases where this can be a stream error of
            // STREAM_CLOSED instead...

            // Receiving a DATA frame when not expecting one is a protocol
            // error.
            proto_err!(conn: "unexpected DATA frame; stream={:?}", stream.id);
            return Err(Error::library_go_away(Reason::PROTOCOL_ERROR));
        }

        tracing::trace!(
            "recv_data; size={}; connection={}; stream={}",
            sz,
            self.flow.window_size(),
            stream.recv_flow.window_size()
        );

        if is_ignoring_frame {
            tracing::trace!(
                "recv_data; frame ignored on closed {:?} for some time",
                stream.id,
            );
            return self.ignore_data(sz);
        }

        // Ensure that there is enough capacity on the connection before acting
        // on the stream.
        self.consume_connection_window(sz)?;

        let taken_back = self.full_init_window_sz - self.init_window_sz;
        if !stream.recv_flow.takes(sz, taken_back) {
            // http://httpwg.org/specs/rfc7540.html#WINDOW_UPDATE
            // > A receiver MAY respond with a stream error (Section 5.4.2) or
            // > connection error (Section 5.4.1) of type FLOW_CONTROL_ERROR if
            // > it is unable to accept a frame.
            //
            // So, for violating the **stream** window, we can send either a
            // stream or connection error. We've opted to send a stream
            // error.
            return Err(Error::library_reset(stream.id, Reason::FLOW_CONTROL_ERROR));
        }

        // use payload len, padding doesn't count for content-length
        if stream.dec_content_length(frame.payload().len()).is_err() {
            proto_err!(stream:
                "recv_data: content-length overflow; stream={:?}; len={:?}",
                stream.id,
                frame.payload().len(),
            );
            return Err(Error::library_reset(stream.id, Reason::PROTOCOL_ERROR));
        }

        if frame.is_end_stream() {
            if stream.ensure_content_length_zero().is_err() {
                proto_err!(stream:
                    "recv_data: content-length underflow; stream={:?}; len={:?}",
                    stream.id,
                    frame.payload().len(),
                );
                return Err(Error::library_reset(stream.id, Reason::PROTOCOL_ERROR));
            }

            if stream.state.recv_close().is_err() {
                proto_err!(conn: "recv_data: failed to transition to closed state; stream={:?}", stream.id);
                return Err(Error::library_go_away(Reason::PROTOCOL_ERROR));
            }
        }

        // Received a frame, but no one cared about it. fix issue#648
        if !stream.is_recv {
            tracing::trace!(
                "recv_data; frame ignored on stream release {:?} for some time",
                stream.id,
            );
            self.release_connection_capacity(sz, &mut None);
            return Ok(());
        }

        // Update stream level flow control
        stream
            .recv_flow
            .dec_recv_window(sz)
            .map_err(proto::Error::library_go_away)?;

        self.grow_if_starved(stream);

        if stream.in_flight_recv_data == 0 {
            stream.unread_since = self.now_if_past_share();
        }

        // Track the data as in-flight
        stream.in_flight_recv_data += sz;
        self.count_standing(stream);
        self.unread += sz as u64;
        self.note_initial_window();
        let paid = match &mut self.account {
            Some(account) => {
                stream.loan.arrived(account);
                let held = stream.in_flight_recv_data;
                stream.loan.receive(account, held);
                account.count_unread(self.unread);
                if account.is_half_spent() {
                    account.watch();
                }
                if account.is_refused() {
                    self.owed_to_readers()
                } else {
                    self.fits_budget(sz)
                }
            }
            None if self.connection_window_on_receive => sz,
            None => 0,
        };
        if paid > 0 {
            self.release_connection_capacity(paid, &mut None);
        }
        if self.account.is_none() {
            stream.conn_owed += sz - paid;
        } else if paid < sz {
            self.check_short();
        }
        stream.settle();

        // Auto-release padding overhead (pad_len field + padding bytes),
        // since the user only sees the data payload via `payload()`.
        let padding = (frame.flow_controlled_len() - frame.payload().len()) as WindowSize;
        if padding > 0 {
            tracing::trace!(
                "recv_data; auto-releasing padding of {:?} for {:?}",
                padding,
                stream.id,
            );
            let _res = self.release_capacity(padding, stream, &mut None);
            // cannot fail, we JUST added more in_flight data above.
            debug_assert!(_res.is_ok());
        }

        // An empty DATA frame without END_STREAM has no effect on the HTTP
        // message. Padding has already been accounted for and released above,
        // so there is no event to pass to the user.
        if frame.payload().is_empty() && !frame.is_end_stream() {
            return Ok(());
        }

        let buffer_use = frame.buffer_use();
        let mut payload = frame.into_payload();
        let joined = payload.len() < SMALL_DATA
            && match stream.pending_recv.back_mut(&mut self.buffer) {
                Some(Event::Data(last)) => last.join(&payload),
                _ => false,
            };
        if !joined {
            let copied = match buffer_use {
                BufferUse::Fills => false,
                BufferUse::Shares => {
                    self.account.is_some()
                        && stream.in_flight_recv_data > super::budget::COPIED_PAST
                }
                BufferUse::Wastes => true,
            };
            if copied {
                payload = Bytes::copy_from_slice(&payload);
            }
            let event = Event::Data(DataEvent::Frame(payload));
            stream.pending_recv.push_back(&mut self.buffer, event);
        }
        stream.notify_recv();

        Ok(())
    }

    pub fn ignore_data(&mut self, sz: WindowSize) -> Result<(), Error> {
        // Ensure that there is enough capacity on the connection...
        self.consume_connection_window(sz)?;

        // Since we are ignoring this frame,
        // we aren't returning the frame to the user. That means they
        // have no way to release the capacity back to the connection. So
        // we have to release it automatically.
        //
        // This call doesn't send a WINDOW_UPDATE immediately, just marks
        // the capacity as available to be reclaimed. When the available
        // capacity meets a threshold, a WINDOW_UPDATE is then sent.
        self.release_connection_capacity(sz, &mut None);
        Ok(())
    }

    pub fn consume_connection_window(&mut self, sz: WindowSize) -> Result<(), Error> {
        if self.flow.window_size() < sz {
            tracing::debug!(
                "connection error FLOW_CONTROL_ERROR -- window_size ({:?}) < sz ({:?});",
                self.flow.window_size(),
                sz,
            );
            return Err(Error::library_go_away(Reason::FLOW_CONTROL_ERROR));
        }

        if let Some(left) = &mut self.unacknowledged {
            *left = left.saturating_sub(u64::from(sz));
            if *left == 0 && self.stalled_past > 0 {
                return Err(Error::library_go_away(Reason::SETTINGS_TIMEOUT));
            }
        }

        // Update connection level flow control
        self.flow.send_data(sz).map_err(Error::library_go_away)?;

        // Track the data as in-flight
        self.in_flight_data += sz;
        Ok(())
    }

    pub fn recv_push_promise(
        &mut self,
        frame: frame::PushPromise,
        stream: &mut store::Ptr,
    ) -> Result<(), Error> {
        stream.state.reserve_remote()?;
        if frame.is_over_size() {
            // A frame is over size if the decoded header block was bigger than
            // SETTINGS_MAX_HEADER_LIST_SIZE.
            //
            // > A server that receives a larger header block than it is willing
            // > to handle can send an HTTP 431 (Request Header Fields Too
            // > Large) status code [RFC6585]. A client can discard responses
            // > that it cannot process.
            //
            // So, if peer is a server, we'll send a 431. In either case,
            // an error is recorded, which will send a PROTOCOL_ERROR,
            // since we don't want any of the data frames either.
            tracing::debug!(
                "stream error PROTOCOL_ERROR -- recv_push_promise: \
                 headers frame is over size; promised_id={:?};",
                frame.promised_id(),
            );
            return Err(Error::library_reset(
                frame.promised_id(),
                Reason::PROTOCOL_ERROR,
            ));
        }

        let promised_id = frame.promised_id();
        let (pseudo, fields) = frame.into_parts();
        let req = crate::server::Peer::convert_poll_message(pseudo, fields, promised_id)?;

        if let Err(e) = frame::PushPromise::validate_request(&req) {
            use PushPromiseHeaderError::*;
            match e {
                NotSafeAndCacheable => proto_err!(
                    stream:
                    "recv_push_promise: method {} is not safe and cacheable; promised_id={:?}",
                    req.method(),
                    promised_id,
                ),
                InvalidContentLength(e) => proto_err!(
                    stream:
                    "recv_push_promise; promised request has invalid content-length {:?}; promised_id={:?}",
                    e,
                    promised_id,
                ),
            }
            return Err(Error::library_reset(promised_id, Reason::PROTOCOL_ERROR));
        }

        use super::peer::PollMessage::*;
        stream
            .pending_recv
            .push_back(&mut self.buffer, Event::Headers(Server(req)));
        stream.notify_recv();
        stream.notify_push();
        Ok(())
    }

    /// Ensures that `id` is not in the `Idle` state.
    pub fn ensure_not_idle(&self, id: StreamId) -> Result<(), Reason> {
        if let Ok(next) = self.next_stream_id {
            if id >= next {
                tracing::debug!(
                    "stream ID implicitly closed, PROTOCOL_ERROR; stream={:?}",
                    id
                );
                return Err(Reason::PROTOCOL_ERROR);
            }
        }
        // if next_stream_id is overflowed, that's ok.

        Ok(())
    }

    /// Handle remote sending an explicit RST_STREAM.
    pub fn recv_reset(&mut self, frame: frame::Reset, stream: &mut Stream) {
        // Notify the stream
        stream.state.recv_reset(frame, stream.is_pending_send);
        stream.settle();

        stream.notify_send();
        stream.notify_recv();
        stream.notify_push();
    }

    /// Handle a connection-level error
    pub fn handle_error(&mut self, err: &proto::Error, stream: &mut Stream) {
        // Receive an error
        stream.state.handle_error(err);
        stream.settle();

        // If a receiver is waiting, notify it
        stream.notify_send();
        stream.notify_recv();
        stream.notify_push();
    }

    /// XRAY PATCH (section 26): the connection ended before the request left.
    pub fn refuse(&mut self, stream: &mut Stream) {
        let refused = proto::Error::Reset(stream.id, Reason::REFUSED_STREAM, Initiator::Library);
        self.handle_error(&refused, stream);
    }

    pub fn go_away(&mut self, last_processed_id: StreamId) {
        assert!(self.max_stream_id >= last_processed_id);
        self.max_stream_id = last_processed_id;
    }

    pub fn recv_eof(&mut self, stream: &mut Stream) {
        stream.state.recv_eof();
        stream.settle();
        stream.notify_send();
        stream.notify_recv();
        stream.notify_push();
    }

    pub(super) fn clear_recv_buffer(&mut self, stream: &mut Stream, task: &mut Option<Waker>) {
        let mut to_release: WindowSize = 0;
        while let Some(event) = stream.pending_recv.pop_front(&mut self.buffer) {
            if let Event::Data(data) = &event {
                to_release = to_release
                    .saturating_add(data.len() as WindowSize)
                    .min(stream.in_flight_recv_data);
            }
        }
        // XRAY PATCH (§18): the receiver is gone; later DATA is discarded.
        if let Some(Growth { pool, .. }) = self.window_growth {
            pool.fetch_add(std::mem::take(&mut stream.recv_growth) as usize, Relaxed);
        }
        // Release flow control capacity. Cases:
        // * User read data but hasn't released: buf=0, in_flight>0 -> release 0
        // * User released without reading: buf>0, in_flight=0 -> release 0
        // * Normal drop without reading: buf=in_flight -> full release
        if to_release > 0 {
            stream.in_flight_recv_data -= to_release;
            self.unread -= to_release as u64;
            self.pay_for(to_release, stream, task);
        }
        self.count_standing(stream);
        stream.settle();
        self.count_unread();
        self.wake_to_announce(task);
    }

    /// Get the max ID of streams we can receive.
    ///
    /// This gets lowered if we send a GOAWAY frame.
    pub fn max_stream_id(&self) -> StreamId {
        self.max_stream_id
    }

    pub fn next_stream_id(&self) -> Result<StreamId, Error> {
        if let Ok(id) = self.next_stream_id {
            Ok(id)
        } else {
            Err(Error::library_go_away(Reason::PROTOCOL_ERROR))
        }
    }

    pub fn may_have_created_stream(&self, id: StreamId) -> bool {
        if let Ok(next_id) = self.next_stream_id {
            // Peer::is_local_init should have been called beforehand
            debug_assert_eq!(id.is_server_initiated(), next_id.is_server_initiated(),);
            id < next_id
        } else {
            true
        }
    }

    pub(super) fn maybe_reset_next_stream_id(&mut self, id: StreamId) {
        if let Ok(next_id) = self.next_stream_id {
            // !Peer::is_local_init should have been called beforehand
            debug_assert_eq!(id.is_server_initiated(), next_id.is_server_initiated());
            if id >= next_id {
                self.next_stream_id = id.next_id();
            }
        }
    }

    /// Returns true if the remote peer can reserve a stream with the given ID.
    pub fn ensure_can_reserve(&self) -> Result<(), Error> {
        if !self.is_push_enabled {
            proto_err!(conn: "recv_push_promise: push is disabled");
            return Err(Error::library_go_away(Reason::PROTOCOL_ERROR));
        }

        Ok(())
    }

    /// Add a locally reset stream to queue to be eventually reaped.
    pub fn enqueue_reset_expiration(&mut self, stream: &mut store::Ptr, counts: &mut Counts) {
        if self.is_over || !stream.state.is_local_error() || stream.is_pending_reset_expiration() {
            return;
        }

        if counts.can_inc_num_reset_streams() {
            counts.inc_num_reset_streams();
            tracing::trace!("enqueue_reset_expiration; added {:?}", stream.id);
            self.pending_reset_expired.push(stream);
        } else {
            tracing::trace!(
                "enqueue_reset_expiration; dropped {:?}, over max_concurrent_reset_streams",
                stream.id
            );
        }
    }

    pub fn clear_expired_reset_streams(&mut self, store: &mut Store, counts: &mut Counts) {
        if !self.pending_reset_expired.is_empty() {
            let now = Instant::now();
            let reset_duration = self.reset_duration;
            while let Some(stream) = self.pending_reset_expired.pop_if(store, |stream| {
                let reset_at = stream.reset_at.expect("reset_at must be set if in queue");
                // rust-lang/rust#86470 tracks a bug in the standard library where `Instant`
                // subtraction can panic (because, on some platforms, `Instant` isn't actually
                // monotonic). We use a saturating operation to avoid this panic here.
                now.saturating_duration_since(reset_at) > reset_duration
            }) {
                counts.transition_after(stream, true);
            }
        }
    }

    pub fn clear_queues(
        &mut self,
        clear_pending_accept: bool,
        store: &mut Store,
        counts: &mut Counts,
    ) {
        self.is_over = true;
        self.clear_stream_window_update_queue(store, counts);
        self.clear_all_reset_streams(store, counts);

        if clear_pending_accept {
            self.clear_all_pending_accept(store, counts);
        }
    }

    fn clear_stream_window_update_queue(&mut self, store: &mut Store, counts: &mut Counts) {
        while let Some(stream) = self.pending_window_updates.pop(store) {
            counts.transition(stream, |_, stream| {
                tracing::trace!("clear_stream_window_update_queue; stream={:?}", stream.id);
            })
        }
    }

    /// Called on EOF
    fn clear_all_reset_streams(&mut self, store: &mut Store, counts: &mut Counts) {
        while let Some(stream) = self.pending_reset_expired.pop(store) {
            counts.transition_after(stream, true);
        }
    }

    fn clear_all_pending_accept(&mut self, store: &mut Store, counts: &mut Counts) {
        while let Some(stream) = self.pending_accept.pop(store) {
            counts.transition_after(stream, false);
        }
    }

    pub fn buffer_pending<T, B>(
        &mut self,
        store: &mut Store,
        counts: &mut Counts,
        dst: &mut Codec<T, Prioritized<B>>,
    ) -> io::Result<BufferStatus>
    where
        T: AsyncWrite + Unpin,
        B: Buf,
    {
        // XRAY PATCH (section 23): Firefox writes a stream's credit before
        // the connection's, the two in one flush (`UpdateLocalRwin`).
        if self.window_updates == crate::Refresh::Firefox {
            if self.send_stream_window_updates(store, counts, dst)? == BufferStatus::CodecFull {
                return Ok(BufferStatus::CodecFull);
            }
            return self.send_connection_window_update(dst);
        }

        // Send any pending connection level window updates
        if self.send_connection_window_update(dst)? == BufferStatus::CodecFull {
            return Ok(BufferStatus::CodecFull);
        }

        // Send any pending stream level window updates
        if self.send_stream_window_updates(store, counts, dst)? == BufferStatus::CodecFull {
            return Ok(BufferStatus::CodecFull);
        }

        Ok(BufferStatus::Complete)
    }

    pub fn connection_window_update_sent(&mut self, incr: WindowSize) -> Result<(), Reason> {
        self.flow.inc_window(incr)
    }

    /// Send connection level window update
    fn send_connection_window_update<T, B>(
        &mut self,
        dst: &mut Codec<T, Prioritized<B>>,
    ) -> io::Result<BufferStatus>
    where
        T: AsyncWrite + Unpin,
        B: Buf,
    {
        if let Some(incr) = self
            .flow
            .unclaimed_capacity(self.window_updates, self.in_flight_data)
        {
            let frame = frame::WindowUpdate::new(StreamId::zero(), incr);

            // Ensure the codec has capacity
            if !dst.has_send_capacity() {
                return Ok(BufferStatus::CodecFull);
            }

            // Buffer the WINDOW_UPDATE frame
            dst.buffer(frame.into())
                .expect("invalid WINDOW_UPDATE frame");

            if self.grows_when_starved() {
                self.supply.granted(incr, self.flow.window_size());
            }

            // Update flow control
            self.flow
                .inc_window(incr)
                .expect("unexpected flow control state");
            self.flow
                .credited(self.window_updates, tokio::time::Instant::now);
        }

        Ok(BufferStatus::Complete)
    }

    /// Send stream level window update
    pub fn send_stream_window_updates<T, B>(
        &mut self,
        store: &mut Store,
        counts: &mut Counts,
        dst: &mut Codec<T, Prioritized<B>>,
    ) -> io::Result<BufferStatus>
    where
        T: AsyncWrite + Unpin,
        B: Buf,
    {
        loop {
            // Ensure the codec has capacity
            if !dst.has_send_capacity() {
                return Ok(BufferStatus::CodecFull);
            }

            // Get the next stream
            let stream = match self.pending_window_updates.pop(store) {
                Some(stream) => stream,
                None => return Ok(BufferStatus::Complete),
            };

            counts.transition(stream, |_, stream| {
                tracing::trace!("pending_window_updates -- pop; stream={:?}", stream.id);
                debug_assert!(!stream.is_pending_window_update);

                if !stream.state.is_recv_streaming() {
                    // No need to send window updates on the stream if the stream is
                    // no longer receiving data.
                    //
                    // TODO: is this correct? We could possibly send a window
                    // update on a ReservedRemote stream if we already know
                    // we want to stream the data faster...
                    return;
                }

                // TODO: de-dup
                if let Some(incr) = stream
                    .recv_flow
                    .unclaimed_capacity(self.window_updates, stream.in_flight_recv_data)
                {
                    // Create the WINDOW_UPDATE frame
                    let frame = frame::WindowUpdate::new(stream.id, incr);

                    // Buffer it
                    dst.buffer(frame.into())
                        .expect("invalid WINDOW_UPDATE frame");

                    if self.grows_when_starved() {
                        let left = stream.recv_flow.window_size();
                        stream.supply.granted(incr, left);
                    }

                    // Update flow control
                    stream
                        .recv_flow
                        .inc_window(incr)
                        .expect("unexpected flow control state");
                    stream
                        .recv_flow
                        .credited(self.window_updates, tokio::time::Instant::now);
                }
            })
        }
    }

    pub fn next_incoming(&mut self, store: &mut Store) -> Option<store::Key> {
        let key = self.pending_accept.pop(store)?.key();
        self.accept_waiting -= 1;
        Some(key)
    }

    /// XRAY PATCH (section 33): more streams wait to be accepted than a
    /// connection reads ahead of its user.
    pub fn is_accept_behind(&self) -> bool {
        self.accept_waiting > self.accept_max
    }

    pub fn poll_data(
        &mut self,
        cx: &Context,
        stream: &mut store::Ptr,
        task: &mut Option<Waker>,
    ) -> Poll<Option<Result<DataEvent, proto::Error>>> {
        if stream.taken_back > 0 && stream.state.is_recv_streaming() {
            self.give_back(stream)?;
            self.queue_window_update(stream, task);
        }
        match stream.pending_recv.pop_front(&mut self.buffer) {
            Some(Event::Data(data)) => Poll::Ready(Some(Ok(data))),
            Some(event) => {
                // Frame is trailer
                stream.pending_recv.push_front(&mut self.buffer, event);

                // Notify the recv task. This is done just in case
                // `poll_trailers` was called.
                //
                // It is very likely that `notify_recv` will just be a no-op (as
                // the task will be None), so this isn't really much of a
                // performance concern. It also means we don't have to track
                // state to see if `poll_trailers` was called before `poll_data`
                // returned `None`.
                stream.notify_recv();

                // No more data frames
                Poll::Ready(None)
            }
            None => {
                if let Some(account) = &self.account {
                    stream.loan.ran_dry(account);
                }
                self.schedule_recv(cx, stream)
            }
        }
    }

    pub fn poll_trailers(
        &mut self,
        cx: &Context,
        stream: &mut Stream,
    ) -> Poll<Option<Result<HeaderMap, proto::Error>>> {
        match stream.pending_recv.pop_front(&mut self.buffer) {
            Some(Event::Trailers(trailers)) => Poll::Ready(Some(Ok(trailers))),
            Some(event) => {
                // Frame is not trailers.. not ready to poll trailers yet.
                stream.pending_recv.push_front(&mut self.buffer, event);
                stream.recv_task = Some(cx.waker().clone());
                Poll::Pending
            }
            None => self.schedule_recv(cx, stream),
        }
    }

    fn schedule_recv<T>(
        &mut self,
        cx: &Context,
        stream: &mut Stream,
    ) -> Poll<Option<Result<T, proto::Error>>> {
        if stream.state.ensure_recv_open()? {
            // Request to get notified once more frames arrive
            stream.recv_task = Some(cx.waker().clone());
            Poll::Pending
        } else {
            // No more frames will be received
            Poll::Ready(None)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn clear_recv_buffer_caps_capacity_before_overflow() {
        const FRAME_LEN: usize = 1 << 20;
        const FRAME_COUNT: usize = (u32::MAX as usize / FRAME_LEN) + 1;

        let config = Config {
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
            unread_size: None,
        };
        let mut recv = Recv::new(peer::Dyn::Server, &config);
        let mut store = Store::new();
        let mut stream = store.insert(
            StreamId::from(1),
            Stream::new(StreamId::from(1), 0, DEFAULT_INITIAL_WINDOW_SIZE),
        );
        let data = Bytes::from(vec![0; FRAME_LEN]);

        for _ in 0..FRAME_COUNT {
            stream.pending_recv.push_back(
                &mut recv.buffer,
                Event::Data(DataEvent::Frame(data.clone())),
            );
        }
        stream.in_flight_recv_data = DEFAULT_INITIAL_WINDOW_SIZE;
        stream.conn_owed = DEFAULT_INITIAL_WINDOW_SIZE;
        recv.unread = DEFAULT_INITIAL_WINDOW_SIZE as u64;
        recv.in_flight_data = DEFAULT_INITIAL_WINDOW_SIZE;

        recv.clear_recv_buffer(&mut stream, &mut None);

        assert!(stream.pending_recv.is_empty());
        assert_eq!(stream.in_flight_recv_data, 0);
        assert_eq!(recv.in_flight_data, 0);
        // XRAY PATCH (§14): what the stream held and owed goes back.
        assert_eq!(recv.unread, 0);
        assert_eq!(stream.conn_owed, 0);
        // The synthetic stream is not driven by a connection, so the test
        // must release its store entry before the unstable leak assertion.
        stream.unlink();
        stream.remove();
    }
}

// ===== impl Open =====

impl Open {
    pub fn is_push_promise(&self) -> bool {
        matches!(*self, Self::PushPromise)
    }
}

// ===== impl RecvHeaderBlockError =====

impl From<Error> for RecvHeaderBlockError {
    fn from(err: Error) -> Self {
        RecvHeaderBlockError::State(err)
    }
}
