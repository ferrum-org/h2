use crate::frame::{self, BufferUse, Frame, Kind, Reason};
use crate::frame::{
    DEFAULT_MAX_FRAME_SIZE, DEFAULT_SETTINGS_HEADER_TABLE_SIZE, MAX_MAX_FRAME_SIZE,
};
use crate::proto::Error;

use crate::hpack;

use futures_core::Stream;

use bytes::{Buf, BytesMut};

use std::io;

use std::pin::Pin;
use std::task::{Context, Poll};
use tokio::io::AsyncRead;
use tokio::time::{Duration, Instant, Sleep};
use tokio_util::codec::{Decoder, FramedRead as InnerFramedRead};

// 16 MB "sane default" taken from golang http2
const DEFAULT_SETTINGS_MAX_HEADER_LIST_SIZE: usize = 16 << 20;

const READ_BUFFER: usize = 8 << 10;
const MAX_SMALL_BUFFER: usize = READ_BUFFER + frame::HEADER_LEN;
const MAX_READ_BUFFER: usize = DEFAULT_MAX_FRAME_SIZE as usize + frame::HEADER_LEN;

#[derive(Debug)]
pub struct FramedRead<T> {
    inner: InnerFramedRead<T, Frames>,

    decoder: FrameDecoder,

    // Large DATA enables a bounded pair of read arenas. These remain owned
    // BytesMut tails; retained RecvStream/Bytes slices prohibit reclamation.
    spare_read_buffer: BytesMut,
    bulk_read: bool,
    arena_idle: Option<Pin<Box<Sleep>>>,
    // Bulk DATA since the timer was armed: it re-arms instead of freeing.
    arena_used: bool,
    arena_timeout: Option<Duration>,
    arena_needed: usize,
    oversized_read: bool,

    large_data: Option<usize>,
    buffer_size: usize,
    next_frame_at: usize,

    // The second of two coalesced WINDOW_UPDATE runs, returned next.
    window_update: Option<frame::WindowUpdate>,
}

#[derive(Debug)]
pub struct Frames {
    max_payload: usize,
    frame: Option<usize>,
    arena: bool,
    /// XRAY PATCH (section 25): DATA over [`WHOLE`] comes in pieces.
    pieces: bool,
    /// Left to throw away of an unknown frame over [`WHOLE`].
    unknown: usize,
    rest: Option<([u8; frame::HEADER_LEN], usize)>,
}

const WHOLE: usize = 1 << 20;
const PIECE: usize = 16 << 10;

/// XRAY PATCH (section 25): nginx takes more than 8 MiB of empty ones.
const NGINX_CONTINUATIONS: usize = 1 << 20;

#[derive(Debug)]
struct FrameTooLarge;

impl std::fmt::Display for FrameTooLarge {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("frame size too big")
    }
}

impl std::error::Error for FrameTooLarge {}

impl Default for Frames {
    fn default() -> Self {
        Frames {
            max_payload: DEFAULT_MAX_FRAME_SIZE as usize,
            frame: None,
            arena: false,
            pieces: false,
            unknown: 0,
            rest: None,
        }
    }
}

impl Frames {
    fn make_room(&self, buffer: &mut BytesMut, frame: usize) {
        let missing = frame.saturating_sub(buffer.len());
        if self.arena {
            buffer.reserve(missing);
        } else if buffer.capacity() < frame && !buffer.try_reclaim(missing) {
            let mut own = BytesMut::with_capacity(frame.max(READ_BUFFER));
            own.extend_from_slice(buffer);
            *buffer = own;
        }
    }

    fn next_piece(
        &mut self,
        mut head: [u8; frame::HEADER_LEN],
        left: usize,
        buffer: &mut BytesMut,
    ) -> Option<BytesMut> {
        const END_STREAM: u8 = 0x1;
        let size = left.min(PIECE);
        self.rest = Some((head, left));
        if buffer.len() < size {
            self.make_room(buffer, size);
            return None;
        }
        self.rest = Some((head, left - size)).filter(|(_, left)| *left > 0);
        head[..3].copy_from_slice(&(size as u32).to_be_bytes()[1..]);
        if self.rest.is_some() {
            head[4] &= !END_STREAM;
        }
        let mut piece = BytesMut::with_capacity(frame::HEADER_LEN + size);
        piece.extend_from_slice(&head);
        piece.extend_from_slice(&buffer.split_to(size));
        Some(piece)
    }
}

impl Decoder for Frames {
    type Item = BytesMut;
    type Error = io::Error;

    fn decode(&mut self, buffer: &mut BytesMut) -> io::Result<Option<BytesMut>> {
        const PADDED: u8 = 0x8;
        if self.unknown > 0 {
            let skipped = self.unknown.min(buffer.len());
            buffer.advance(skipped);
            self.unknown -= skipped;
            if self.unknown > 0 {
                self.make_room(buffer, PIECE);
                return Ok(None);
            }
        }
        if let Some((head, left)) = self.rest {
            return Ok(self.next_piece(head, left, buffer));
        }
        let frame = match (self.frame, &buffer[..]) {
            (Some(frame), _) => frame,
            (None, &[a, b, c, ..]) => {
                let payload = u32::from_be_bytes([0, a, b, c]) as usize;
                if payload > self.max_payload {
                    return Err(io::Error::new(io::ErrorKind::InvalidData, FrameTooLarge));
                }
                if self.pieces && payload > WHOLE {
                    let Some(&head) = buffer.first_chunk() else {
                        return Ok(None);
                    };
                    if frame::Head::parse(&head).kind() == Kind::Unknown {
                        self.unknown = frame::HEADER_LEN + payload;
                        return self.decode(buffer);
                    }
                    if head[3] != Kind::Data as u8 || head[4] & PADDED != 0 {
                        return Err(io::Error::new(io::ErrorKind::InvalidData, FrameTooLarge));
                    }
                    buffer.advance(frame::HEADER_LEN);
                    return Ok(self.next_piece(head, payload, buffer));
                }
                let frame = frame::HEADER_LEN + payload;
                self.make_room(buffer, frame);
                self.frame = Some(frame);
                frame
            }
            _ => return Ok(None),
        };
        if buffer.len() < frame {
            return Ok(None);
        }
        self.frame = None;
        if !self.arena && buffer.len() == frame && buffer.capacity() == frame {
            return Ok(Some(std::mem::take(buffer)));
        }
        Ok(Some(buffer.split_to(frame)))
    }
}

#[derive(Debug)]
struct FrameDecoder {
    // hpack decoder state
    hpack: hpack::Decoder,

    max_header_list_size: usize,

    max_continuation_frames: usize,

    partial: Option<Partial>,

    /// XRAY PATCH (section 25): the last stream opened, if frames for a later
    /// one are nothing, as to nginx.
    opened: Option<frame::StreamId>,

    /// XRAY PATCH (section 25): the header block is for a stream opened before.
    repeated: bool,
}

/// Partially loaded headers frame
#[derive(Debug)]
struct Partial {
    /// Empty frame
    frame: Continuable,

    /// Partial header payload
    buf: BytesMut,

    continuation_frames_count: usize,
}

#[derive(Debug)]
enum Continuable {
    Headers(frame::Headers),
    PushPromise(frame::PushPromise),
}

impl<T> FramedRead<T> {
    pub fn new(io: T) -> FramedRead<T>
    where
        T: AsyncRead,
    {
        let inner = InnerFramedRead::new(io, Frames::default());
        let decoder = FrameDecoder::new(inner.decoder().max_payload);
        FramedRead {
            inner,
            decoder,
            spare_read_buffer: BytesMut::new(),
            bulk_read: false,
            arena_idle: None,
            arena_used: false,
            arena_timeout: None,
            arena_needed: 0,
            oversized_read: false,
            large_data: None,
            buffer_size: READ_BUFFER,
            next_frame_at: 0,
            window_update: None,
        }
    }

    /// Adds the WINDOW_UPDATE frames that follow `first` in the read buffer
    /// to it, or to one other stream's update kept for the next call, until
    /// any other frame, a third stream, a zero increment or a sum above the
    /// largest window. The codec has just returned a frame, so the buffer
    /// starts at a frame header. Increments add up, and nothing is sent
    /// between frames of one read, so the peer cannot tell this apart.
    fn coalesce_window_updates(&mut self, first: &mut frame::WindowUpdate) {
        const LEN: usize = frame::HEADER_LEN + 4;
        let buf = self.inner.read_buffer_mut();
        while buf.len() >= LEN && buf[..4] == [0, 0, 4, Kind::WindowUpdate as u8] {
            let Ok(next) = frame::WindowUpdate::load(frame::Head::parse(buf), &buf[9..LEN]) else {
                break;
            };
            if self.decoder.is_idle(next.stream_id()) {
                break;
            }
            let total = if next.stream_id() == first.stream_id() {
                &mut *first
            } else if let Some(other) = &mut self.window_update {
                if next.stream_id() != other.stream_id() {
                    break;
                }
                other
            } else {
                self.window_update = Some(next);
                buf.advance(LEN);
                continue;
            };
            let sum = total.size_increment() + next.size_increment();
            if sum > crate::proto::MAX_WINDOW_SIZE {
                break;
            }
            *total = frame::WindowUpdate::new(total.stream_id(), sum);
            buf.advance(LEN);
        }
    }

    pub(crate) fn set_receive_buffer_idle_timeout(&mut self, timeout: Option<Duration>) {
        self.arena_timeout = timeout;
        self.inner.decoder_mut().arena = timeout.is_some();
    }

    fn prepare_read_buffer(&mut self) {
        let buffer = self.inner.read_buffer_mut();
        if self.arena_timeout.is_some() || !buffer.is_empty() {
            return;
        }
        let (size, enough) = match self.large_data {
            Some(size) => (size, buffer.capacity() >= size),
            None if self.buffer_size > MAX_SMALL_BUFFER => {
                *buffer = BytesMut::new();
                (READ_BUFFER, false)
            }
            None => (READ_BUFFER, buffer.capacity() > 0),
        };
        if !enough && !buffer.try_reclaim(size) {
            *buffer = BytesMut::with_capacity(size);
            self.buffer_size = size;
        }
    }

    fn drop_large_buffer(&mut self) {
        let buffer = self.inner.read_buffer_mut();
        if self.large_data.is_some() && buffer.is_empty() && buffer.capacity() > MAX_SMALL_BUFFER {
            *buffer = BytesMut::new();
        }
    }

    fn buffer_use(&mut self, frame: &BytesMut) -> BufferUse {
        let starts_buffer = frame.as_ptr() as usize != self.next_frame_at;
        if starts_buffer {
            self.buffer_size = frame.len() + self.inner.read_buffer().capacity();
        }
        let size = self.buffer_size;
        if self.arena_timeout.is_some() {
            BufferUse::Shares
        } else if starts_buffer && frame.len() >= size - size / 32 {
            BufferUse::Fills
        } else if size > MAX_SMALL_BUFFER && frame.len() <= MAX_SMALL_BUFFER {
            BufferUse::Wastes
        } else {
            BufferUse::Shares
        }
    }

    fn prepare_read_arena(&mut self) {
        if !self.bulk_read || !self.inner.read_buffer().is_empty() {
            return;
        }
        // Retention follows observed DATA size, never SETTINGS_MAX_FRAME_SIZE
        // (which can reach 16 MiB). The unchanged codec handles larger frames.
        const MAX_CAPACITY: usize = 64 * 1024;
        let needed = self.arena_needed;
        let capacity = (needed * 2).next_power_of_two().min(MAX_CAPACITY);
        let buffer = self.inner.read_buffer_mut();
        if self.oversized_read {
            *buffer = BytesMut::new();
            self.oversized_read = false;
        }
        if buffer.try_reclaim(needed) && buffer.capacity() <= MAX_CAPACITY {
            return;
        }
        if self.spare_read_buffer.try_reclaim(needed) {
            std::mem::swap(buffer, &mut self.spare_read_buffer);
        } else {
            self.spare_read_buffer = std::mem::replace(buffer, BytesMut::with_capacity(capacity));
        }
        if self.spare_read_buffer.capacity() > MAX_CAPACITY {
            self.spare_read_buffer = BytesMut::new();
        }
    }

    fn poll_arena_idle(&mut self, cx: &mut Context<'_>) {
        use std::future::Future;
        let Some(timer) = self.arena_idle.as_mut() else {
            return;
        };
        while timer.as_mut().poll(cx).is_ready() {
            if std::mem::take(&mut self.arena_used) {
                let timeout = self.arena_timeout.unwrap_or_default();
                timer.as_mut().reset(Instant::now() + timeout);
                continue;
            }
            self.arena_idle = None;
            self.bulk_read = false;
            self.spare_read_buffer = BytesMut::new();
            // Incomplete frames must survive an arbitrarily slow peer.
            if self.inner.read_buffer().is_empty() {
                *self.inner.read_buffer_mut() = BytesMut::new();
            }
            return;
        }
    }

    pub fn get_ref(&self) -> &T {
        self.inner.get_ref()
    }

    pub fn get_mut(&mut self) -> &mut T {
        self.inner.get_mut()
    }

    /// Returns the current max frame size setting
    #[inline]
    pub fn max_frame_size(&self) -> usize {
        self.inner.decoder().max_payload
    }

    /// Updates the max frame size setting.
    ///
    /// Must be within 16,384 and 16,777,215.
    #[inline]
    pub fn set_max_frame_size(&mut self, val: usize) {
        assert!(DEFAULT_MAX_FRAME_SIZE as usize <= val && val <= MAX_MAX_FRAME_SIZE as usize);
        self.inner.decoder_mut().max_payload = val;
        // Update max CONTINUATION frames too, since its based on this
        self.decoder.set_max_frame_size(val);
    }

    /// Update the max header list size setting.
    #[inline]
    pub fn set_max_header_list_size(&mut self, val: usize) {
        self.decoder
            .set_max_header_list_size(val, self.max_frame_size());
    }

    /// Update the header table size setting.
    #[inline]
    pub fn set_header_table_size(&mut self, val: usize) {
        self.decoder.set_header_table_size(val);
    }

    /// XRAY PATCH (section 25).
    pub(crate) fn set_nginx(&mut self, nginx: crate::server::Nginx) {
        self.decoder.hpack.nginx = Some(nginx);
        self.decoder.opened = Some(frame::StreamId::ZERO);
        self.inner.decoder_mut().pieces = true;
    }

    pub(crate) fn opened(&self) -> Option<frame::StreamId> {
        self.decoder.opened
    }
}

fn calc_max_continuation_frames(header_max: usize, frame_max: usize) -> usize {
    // At least this many frames needed to use max header list size
    let min_frames_for_list = (header_max / frame_max).max(1);
    // Some padding for imperfectly packed frames
    // 25% without floats
    let padding = min_frames_for_list >> 2;
    min_frames_for_list.saturating_add(padding).max(5)
}

impl FrameDecoder {
    fn new(max_frame_size: usize) -> Self {
        let max_header_list_size = DEFAULT_SETTINGS_MAX_HEADER_LIST_SIZE;
        FrameDecoder {
            hpack: hpack::Decoder::new(DEFAULT_SETTINGS_HEADER_TABLE_SIZE),
            max_header_list_size,
            max_continuation_frames: calc_max_continuation_frames(
                max_header_list_size,
                max_frame_size,
            ),
            partial: None,
            opened: None,
            repeated: false,
        }
    }

    fn set_max_frame_size(&mut self, val: usize) {
        self.max_continuation_frames = calc_max_continuation_frames(self.max_header_list_size, val);
    }

    fn set_max_header_list_size(&mut self, val: usize, max_frame_size: usize) {
        self.max_header_list_size = val;
        // Update max CONTINUATION frames too, since its based on this
        self.max_continuation_frames = calc_max_continuation_frames(val, max_frame_size);
    }

    fn set_header_table_size(&mut self, val: usize) {
        self.hpack.queue_size_update(val);
    }

    fn hpack_reason(&self, error: &frame::Error) -> Reason {
        use hpack::DecoderError::{EmptyName, NeedMore, StringTooLong};
        match error {
            _ if self.hpack.nginx.is_none() || self.repeated => Reason::PROTOCOL_ERROR,
            frame::Error::Hpack(NeedMore(_)) => Reason::FRAME_SIZE_ERROR,
            frame::Error::Hpack(EmptyName) => Reason::PROTOCOL_ERROR,
            frame::Error::Hpack(StringTooLong) => Reason::ENHANCE_YOUR_CALM,
            _ => Reason::COMPRESSION_ERROR,
        }
    }

    fn reason(error: &frame::Error) -> Reason {
        match error {
            frame::Error::BadFrameSize
            | frame::Error::InvalidPayloadLength
            | frame::Error::InvalidPayloadAckSettings => Reason::FRAME_SIZE_ERROR,
            _ => Reason::PROTOCOL_ERROR,
        }
    }

    fn open(&mut self, head: frame::Head) {
        let stream = head.stream_id();
        let opens = head.kind() == Kind::Headers && stream.is_client_initiated();
        if opens && self.is_idle(stream) {
            self.opened = Some(stream);
        }
    }

    fn is_idle(&self, stream: frame::StreamId) -> bool {
        self.opened
            .is_some_and(|opened| stream > opened || stream.is_server_initiated())
    }

    fn decode(&mut self, bytes: BytesMut) -> Result<Option<Frame>, Error> {
        decode_frame(self, bytes)
    }
}

/// XRAY PATCH (section 25): what nginx refuses before it reads the payload.
fn nginx_refusal(head: frame::Head, payload: &[u8]) -> Option<Reason> {
    let size = payload.len();
    let padded = head.flag() & 0x8 != 0;
    let priority = 5 * usize::from(head.flag() & 0x20 != 0);
    let wrong_size = match head.kind() {
        Kind::Data => padded && size == 0,
        Kind::Headers => size <= usize::from(padded) + priority,
        Kind::Priority => size != 5,
        Kind::Ping => size != 8,
        Kind::GoAway => size < 8,
        _ => false,
    };
    if wrong_size {
        return Some(Reason::FRAME_SIZE_ERROR);
    }
    let refused = match head.kind() {
        Kind::Data => padded && usize::from(payload[0]) >= size,
        Kind::Headers => !head.stream_id().is_client_initiated(),
        Kind::PushPromise => true,
        _ => false,
    };
    refused.then(|| Reason::PROTOCOL_ERROR)
}

/// XRAY PATCH (section 25): SETTINGS are an ACK to nginx only when ACK is their
/// one flag, and it knows no ENABLE_CONNECT_PROTOCOL.
fn as_nginx_reads(head: frame::Head, payload: &mut [u8]) -> frame::Head {
    const ACK: u8 = 0x1;
    for setting in payload.chunks_exact_mut(6) {
        if setting[..2] == [0, 8] {
            setting[2..].fill(0);
        }
    }
    let flags = match head.flag() {
        ACK => ACK,
        flags => flags & !ACK,
    };
    frame::Head::new(head.kind(), flags, head.stream_id())
}

/// Decodes a frame.
///
/// This function is intentionally de-generified and outlined because it is very large.
fn decode_frame(decoder: &mut FrameDecoder, mut bytes: BytesMut) -> Result<Option<Frame>, Error> {
    let span = tracing::trace_span!("FramedRead::decode_frame", offset = bytes.len());
    let _e = span.enter();

    tracing::trace!("decoding frame from {}B", bytes.len());

    // Parse the head
    let head = frame::Head::parse(&bytes);

    if decoder.partial.is_some() && head.kind() != Kind::Continuation {
        proto_err!(conn: "expected CONTINUATION, got {:?}", head.kind());
        return Err(Error::library_go_away(Reason::PROTOCOL_ERROR));
    }

    let kind = head.kind();

    if decoder.hpack.nginx.is_some() {
        if let Some(reason) = nginx_refusal(head, &bytes[frame::HEADER_LEN..]) {
            proto_err!(conn: "a frame nginx refuses by its head: {:?}", kind);
            return Err(Error::library_go_away(reason));
        }
        if kind == Kind::Headers {
            decoder.repeated = !decoder.is_idle(head.stream_id());
        }
    }

    if decoder.is_idle(head.stream_id()) {
        match kind {
            Kind::Data => return Ok(None),
            Kind::Reset if bytes.len() == frame::HEADER_LEN + 4 => return Ok(None),
            Kind::WindowUpdate
                if frame::WindowUpdate::load(head, &bytes[frame::HEADER_LEN..]).is_ok() =>
            {
                return Ok(None)
            }
            _ => {}
        }
    }

    tracing::trace!(frame.kind = ?kind);

    macro_rules! header_block {
        ($frame:ident, $head:ident, $bytes:ident) => ({
            // Drop the frame header
            $bytes.advance(frame::HEADER_LEN);

            // Parse the header frame w/o parsing the payload
            let (mut frame, mut payload) = match frame::$frame::load($head, $bytes) {
                Ok(res) => {
                    decoder.open($head);
                    res
                }
                Err(frame::Error::InvalidDependencyId) if decoder.hpack.nginx.is_none() => {
                    proto_err!(stream: "invalid HEADERS dependency ID");
                    // A stream cannot depend on itself. An endpoint MUST
                    // treat this as a stream error (Section 5.4.2) of type
                    // `PROTOCOL_ERROR`.
                    return Err(Error::library_reset($head.stream_id(), Reason::PROTOCOL_ERROR));
                },
                Err(e) => {
                    proto_err!(conn: "failed to load frame; err={:?}", e);
                    return Err(Error::library_go_away(Reason::PROTOCOL_ERROR));
                }
            };

            let is_end_headers = frame.is_end_headers();

            decoder.hpack.unfinished = !is_end_headers;

            // Load the HPACK encoded headers
            match frame.load_hpack(&mut payload, decoder.max_header_list_size, &mut decoder.hpack) {
                Ok(_) => {},
                Err(frame::Error::Hpack(hpack::DecoderError::NeedMore(_))) if !is_end_headers => {},
                Err(frame::Error::MalformedMessage) => {
                    let id = $head.stream_id();
                    proto_err!(stream: "malformed header block; stream={:?}", id);
                    return Err(Error::library_reset(id, Reason::PROTOCOL_ERROR));
                },
                Err(frame::Error::HeaderListWayTooLarge) => {
                    proto_err!(conn: "decoded header list size over abuse limit");
                    return Err(Error::library_go_away_data(
                        Reason::ENHANCE_YOUR_CALM,
                        "header_list_way_too_large",
                    ));
                },
                Err(e) => {
                    proto_err!(conn: "failed HPACK decoding; err={:?}", e);
                    return Err(Error::library_go_away(decoder.hpack_reason(&e)));
                }
            }

            if is_end_headers {
                frame.into()
            } else {
                tracing::trace!("loaded partial header block");
                // Defer returning the frame
                decoder.partial = Some(Partial {
                    frame: Continuable::$frame(frame),
                    buf: payload,
                    continuation_frames_count: 0,
                });

                return Ok(None);
            }
        });
    }

    let frame = match kind {
        Kind::Settings => {
            let head = match decoder.hpack.nginx {
                Some(_) => as_nginx_reads(head, &mut bytes[frame::HEADER_LEN..]),
                None => head,
            };
            let res = frame::Settings::load(head, &bytes[frame::HEADER_LEN..]);

            res.map_err(|e| {
                proto_err!(conn: "failed to load SETTINGS frame; err={:?}", e);
                let window = bytes[frame::HEADER_LEN..]
                    .chunks_exact(6)
                    .any(|setting| setting[..2] == [0, 4] && setting[2] > 0x7f);
                Error::library_go_away(match decoder.hpack.nginx {
                    Some(_) if window => Reason::FLOW_CONTROL_ERROR,
                    _ => FrameDecoder::reason(&e),
                })
            })?
            .into()
        }
        Kind::Ping => {
            let res = frame::Ping::load(head, &bytes[frame::HEADER_LEN..]);

            res.map_err(|e| {
                proto_err!(conn: "failed to load PING frame; err={:?}", e);
                Error::library_go_away(FrameDecoder::reason(&e))
            })?
            .into()
        }
        Kind::WindowUpdate => {
            let res = frame::WindowUpdate::load(head, &bytes[frame::HEADER_LEN..]);

            res.map_err(|e| {
                proto_err!(conn: "failed to load WINDOW_UPDATE frame; err={:?}", e);
                Error::library_go_away(FrameDecoder::reason(&e))
            })?
            .into()
        }
        Kind::Data => {
            bytes.advance(frame::HEADER_LEN);
            let res = frame::Data::load(head, bytes.freeze());

            // TODO: Should this always be connection level? Probably not...
            res.map_err(|e| {
                proto_err!(conn: "failed to load DATA frame; err={:?}", e);
                Error::library_go_away(Reason::PROTOCOL_ERROR)
            })?
            .into()
        }
        Kind::Headers => {
            decoder.hpack.begin_block();
            header_block!(Headers, head, bytes)
        }
        Kind::Reset => {
            let res = frame::Reset::load(head, &bytes[frame::HEADER_LEN..]);
            res.map_err(|e| {
                proto_err!(conn: "failed to load RESET frame; err={:?}", e);
                Error::library_go_away(FrameDecoder::reason(&e))
            })?
            .into()
        }
        Kind::GoAway => {
            let res = frame::GoAway::load(head, &bytes[frame::HEADER_LEN..]);
            let frame = res.map_err(|e| {
                proto_err!(conn: "failed to load GO_AWAY frame; err={:?}", e);
                Error::library_go_away(FrameDecoder::reason(&e))
            })?;
            if decoder.hpack.nginx.is_some() {
                return Ok(None);
            }
            frame.into()
        }
        Kind::PushPromise => header_block!(PushPromise, head, bytes),
        Kind::Priority => {
            if head.stream_id() == 0 {
                // Invalid stream identifier
                proto_err!(conn: "invalid stream ID 0");
                return Err(Error::library_go_away(Reason::PROTOCOL_ERROR));
            }

            match frame::Priority::load(head, &bytes[frame::HEADER_LEN..]) {
                Ok(frame) => frame.into(),
                Err(frame::Error::InvalidDependencyId) if decoder.hpack.nginx.is_none() => {
                    // A stream cannot depend on itself. An endpoint MUST
                    // treat this as a stream error (Section 5.4.2) of type
                    // `PROTOCOL_ERROR`.
                    let id = head.stream_id();
                    proto_err!(stream: "PRIORITY invalid dependency ID; stream={:?}", id);
                    return Err(Error::library_reset(id, Reason::PROTOCOL_ERROR));
                }
                Err(e) => {
                    proto_err!(conn: "failed to load PRIORITY frame; err={:?};", e);
                    return Err(Error::library_go_away(FrameDecoder::reason(&e)));
                }
            }
        }
        Kind::Continuation => {
            let is_end_headers = (head.flag() & 0x4) == 0x4;
            decoder.hpack.unfinished = !is_end_headers;

            let mut partial = match decoder.partial.take() {
                Some(partial) => partial,
                None => {
                    proto_err!(conn: "received unexpected CONTINUATION frame");
                    return Err(Error::library_go_away(Reason::PROTOCOL_ERROR));
                }
            };

            // The stream identifiers must match
            if partial.frame.stream_id() != head.stream_id() {
                proto_err!(conn: "CONTINUATION frame stream ID does not match previous frame stream ID");
                return Err(Error::library_go_away(Reason::PROTOCOL_ERROR));
            }

            // Check for CONTINUATION flood
            if is_end_headers {
                partial.continuation_frames_count = 0;
            } else {
                let cnt = partial.continuation_frames_count + 1;
                let max = match decoder.hpack.nginx {
                    Some(_) => NGINX_CONTINUATIONS,
                    None => decoder.max_continuation_frames,
                };
                if cnt > max {
                    tracing::debug!("too_many_continuations, max = {}", max);
                    return Err(Error::library_go_away_data(
                        Reason::ENHANCE_YOUR_CALM,
                        "too_many_continuations",
                    ));
                } else {
                    partial.continuation_frames_count = cnt;
                }
            }

            // Extend the buf
            if partial.buf.is_empty() {
                partial.buf = bytes.split_off(frame::HEADER_LEN);
            } else {
                if partial.frame.is_over_size() {
                    // If there was left over bytes previously, they may be
                    // needed to continue decoding, even though we will
                    // be ignoring this frame. This is done to keep the HPACK
                    // decoder state up-to-date.
                    //
                    // Still, we need to be careful, because if a malicious
                    // attacker were to try to send a gigantic string, such
                    // that it fits over multiple header blocks, we could
                    // grow memory uncontrollably again, and that'd be a shame.
                    //
                    // Instead, we use a simple heuristic to determine if
                    // we should continue to ignore decoding, or to tell
                    // the attacker to go away.
                    if decoder.hpack.nginx.is_none()
                        && partial.buf.len() + bytes.len() > decoder.max_header_list_size
                    {
                        proto_err!(conn: "CONTINUATION frame header block size over ignorable limit");
                        return Err(Error::library_go_away(Reason::COMPRESSION_ERROR));
                    }
                }
                partial.buf.extend_from_slice(&bytes[frame::HEADER_LEN..]);
            }

            match partial.frame.load_hpack(
                &mut partial.buf,
                decoder.max_header_list_size,
                &mut decoder.hpack,
            ) {
                Ok(_) => {}
                Err(frame::Error::Hpack(hpack::DecoderError::NeedMore(_))) if !is_end_headers => {}
                Err(frame::Error::MalformedMessage) => {
                    let id = head.stream_id();
                    proto_err!(stream: "malformed CONTINUATION frame; stream={:?}", id);
                    return Err(Error::library_reset(id, Reason::PROTOCOL_ERROR));
                }
                Err(frame::Error::HeaderListWayTooLarge) => {
                    proto_err!(conn: "decoded CONTINUATION header list size over abuse limit");
                    return Err(Error::library_go_away_data(
                        Reason::ENHANCE_YOUR_CALM,
                        "header_list_way_too_large",
                    ));
                }
                Err(e) => {
                    proto_err!(conn: "failed HPACK decoding; err={:?}", e);
                    return Err(Error::library_go_away(decoder.hpack_reason(&e)));
                }
            }

            if is_end_headers {
                partial.frame.into()
            } else {
                decoder.partial = Some(partial);
                return Ok(None);
            }
        }
        Kind::Unknown => {
            // Unknown frames are ignored
            return Ok(None);
        }
    };

    Ok(Some(frame))
}

impl<T> Stream for FramedRead<T>
where
    T: AsyncRead + Unpin,
{
    type Item = Result<Frame, Error>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let span = tracing::trace_span!("FramedRead::poll_next");
        let _e = span.enter();
        if let Some(frame) = self.window_update.take() {
            return Poll::Ready(Some(Ok(frame.into())));
        }
        loop {
            tracing::trace!("poll");
            self.prepare_read_arena();
            self.prepare_read_buffer();
            let bytes = match Pin::new(&mut self.inner).poll_next(cx) {
                Poll::Ready(Some(Ok(bytes))) => bytes,
                Poll::Ready(Some(Err(e))) => return Poll::Ready(Some(Err(map_err(e)))),
                Poll::Ready(None) => return Poll::Ready(None),
                Poll::Pending => {
                    self.poll_arena_idle(cx);
                    self.drop_large_buffer();
                    return Poll::Pending;
                }
            };

            let large = bytes[3] == Kind::Data as u8 && bytes.len() > READ_BUFFER;
            self.large_data =
                (large && self.arena_timeout.is_none()).then(|| bytes.len().min(MAX_READ_BUFFER));
            if let Some(timeout) = self.arena_timeout {
                if bytes.len() > 4096 && bytes[3] == Kind::Data as u8 {
                    self.bulk_read = true;
                    self.arena_needed = (bytes.len() + frame::HEADER_LEN)
                        .min(DEFAULT_MAX_FRAME_SIZE as usize + 2 * frame::HEADER_LEN);
                    self.oversized_read |= bytes.len() > 64 * 1024;
                    // A frame only marks the arena; the timer re-arms when
                    // it fires (freed 1-2 timeouts after the last bulk DATA).
                    if self.arena_idle.is_some() {
                        self.arena_used = true;
                    } else {
                        self.arena_used = false;
                        self.arena_idle = Some(Box::pin(tokio::time::sleep(timeout)));
                    }
                }
            }

            let buffer_use = self.buffer_use(&bytes);
            self.next_frame_at = self.inner.read_buffer().as_ptr() as usize;

            tracing::trace!(read.bytes = bytes.len());
            if let Some(mut frame) = self.decoder.decode(bytes)? {
                tracing::debug!(?frame, "received");
                if let Frame::WindowUpdate(mut first) = frame {
                    self.coalesce_window_updates(&mut first);
                    self.next_frame_at = self.inner.read_buffer().as_ptr() as usize;
                    return Poll::Ready(Some(Ok(first.into())));
                }
                if let Frame::Data(data) = &mut frame {
                    data.set_buffer_use(buffer_use);
                }
                return Poll::Ready(Some(Ok(frame)));
            }
        }
    }
}

fn map_err(err: io::Error) -> Error {
    if let io::ErrorKind::InvalidData = err.kind() {
        if let Some(custom) = err.get_ref() {
            if custom.is::<FrameTooLarge>() {
                return Error::library_go_away(Reason::FRAME_SIZE_ERROR);
            }
        }
    }
    err.into()
}

// ===== impl Continuable =====

impl Continuable {
    fn stream_id(&self) -> frame::StreamId {
        match *self {
            Continuable::Headers(ref h) => h.stream_id(),
            Continuable::PushPromise(ref p) => p.stream_id(),
        }
    }

    fn is_over_size(&self) -> bool {
        match *self {
            Continuable::Headers(ref h) => h.is_over_size(),
            Continuable::PushPromise(ref p) => p.is_over_size(),
        }
    }

    fn load_hpack(
        &mut self,
        src: &mut BytesMut,
        max_header_list_size: usize,
        decoder: &mut hpack::Decoder,
    ) -> Result<(), frame::Error> {
        match *self {
            Continuable::Headers(ref mut h) => h.load_hpack(src, max_header_list_size, decoder),
            Continuable::PushPromise(ref mut p) => p.load_hpack(src, max_header_list_size, decoder),
        }
    }
}

impl<T> From<Continuable> for Frame<T> {
    fn from(cont: Continuable) -> Self {
        match cont {
            Continuable::Headers(mut headers) => {
                headers.set_end_headers();
                headers.into()
            }
            Continuable::PushPromise(mut push) => {
                push.set_end_headers();
                push.into()
            }
        }
    }
}

#[cfg(test)]
mod arena_tests {
    use super::*;
    use bytes::Bytes;
    use std::collections::VecDeque;
    use tokio::io::ReadBuf;

    #[derive(Default, Debug)]
    pub(super) struct Input {
        chunks: VecDeque<Bytes>,
        eof: bool,
    }
    impl AsyncRead for Input {
        fn poll_read(
            mut self: Pin<&mut Self>,
            _: &mut Context<'_>,
            out: &mut ReadBuf<'_>,
        ) -> Poll<io::Result<()>> {
            if let Some(front) = self.chunks.front_mut() {
                let count = front.len().min(out.remaining());
                out.put_slice(&front.split_to(count));
                if front.is_empty() {
                    self.chunks.pop_front();
                }
                Poll::Ready(Ok(()))
            } else if self.eof {
                Poll::Ready(Ok(()))
            } else {
                Poll::Pending
            }
        }
    }
    pub(super) fn frame(kind: u8, flags: u8, id: u32, body: &[u8]) -> Bytes {
        let mut out = BytesMut::new();
        out.extend_from_slice(&(body.len() as u32).to_be_bytes()[1..]);
        out.extend_from_slice(&[kind, flags]);
        out.extend_from_slice(&id.to_be_bytes());
        out.extend_from_slice(body);
        out.freeze()
    }
    pub(super) fn reader(input: Bytes) -> FramedRead<Input> {
        let mut reader = FramedRead::new(Input {
            chunks: VecDeque::from([input]),
            eof: false,
        });
        reader.set_receive_buffer_idle_timeout(Some(Duration::from_secs(1)));
        reader.set_max_frame_size(DEFAULT_MAX_FRAME_SIZE as usize);
        reader
    }
    pub(super) async fn next(reader: &mut FramedRead<Input>) -> Result<Frame, Error> {
        std::future::poll_fn(|cx| Pin::new(&mut *reader).poll_next(cx))
            .await
            .unwrap()
    }
    pub(super) async fn pending(reader: &mut FramedRead<Input>) {
        assert!(
            std::future::poll_fn(|cx| Poll::Ready(
                Pin::new(&mut *reader).poll_next(cx).is_pending()
            ))
            .await
        );
    }

    #[test]
    fn default_bulk_decoder_needs_no_tokio_time_driver() {
        tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(async {
                let mut reader = reader(frame(0, 0, 1, &[0x37; 16384]));
                reader.set_receive_buffer_idle_timeout(None);
                assert!(matches!(next(&mut reader).await.unwrap(), Frame::Data(_)));
                pending(&mut reader).await;
                assert!(reader.arena_idle.is_none());
                assert!(!reader.bulk_read);
            });
    }

    #[tokio::test(start_paused = true)]
    async fn larger_negotiated_frames_do_not_expand_the_retained_arena_cache() {
        let mut reader = reader(frame(0, 0, 1, &[0x37; 96 * 1024]));
        reader.set_max_frame_size(128 * 1024);
        let retained = match next(&mut reader).await.unwrap() {
            Frame::Data(data) => data.into_payload(),
            _ => unreachable!(),
        };
        pending(&mut reader).await;
        assert!(reader.inner.read_buffer().capacity() <= 64 * 1024);
        assert!(reader.spare_read_buffer.capacity() <= 64 * 1024);
        tokio::time::advance(Duration::from_millis(1100)).await;
        pending(&mut reader).await;
        assert_eq!(reader.inner.read_buffer().capacity(), 0);
        assert_eq!(reader.spare_read_buffer.capacity(), 0);
        assert_eq!(retained.len(), 96 * 1024);
        assert!(retained.iter().all(|byte| *byte == 0x37));
    }

    #[tokio::test(start_paused = true)]
    async fn retained_padded_data_survives_arena_reuse_idle_release_and_control_frames() {
        let mut wire = BytesMut::new();
        let mut padded = vec![0x37; 16384];
        padded[0] = 2;
        padded[16382..].fill(0);
        wire.extend_from_slice(&frame(0, 8, 1, &padded));
        wire.extend_from_slice(&frame(255, 0, 0, b"unknown"));
        wire.extend_from_slice(&frame(6, 0, 0, &[0; 8]));
        for value in 1..16u8 {
            wire.extend_from_slice(&frame(0, 0, 3, &[value; 16384]));
        }
        let mut reader = reader(wire.freeze());
        let retained = match next(&mut reader).await.unwrap() {
            Frame::Data(data) => data.into_payload(),
            other => panic!("unexpected {other:?}"),
        };
        assert_eq!(retained.len(), 16381);
        assert!(matches!(next(&mut reader).await.unwrap(), Frame::Ping(_)));
        for value in 1..16u8 {
            let data = match next(&mut reader).await.unwrap() {
                Frame::Data(data) => data.into_payload(),
                other => panic!("unexpected {other:?}"),
            };
            assert_eq!(&data[..], &[value; 16384]);
        }
        pending(&mut reader).await;
        assert!(reader.inner.read_buffer().capacity() <= 64 * 1024);
        assert!(reader.spare_read_buffer.capacity() <= 64 * 1024);
        // Used since the timer was armed: kept one more timeout, then freed.
        tokio::time::advance(Duration::from_millis(1100)).await;
        pending(&mut reader).await;
        assert!(reader.arena_idle.is_some());
        tokio::time::advance(Duration::from_millis(1000)).await;
        pending(&mut reader).await;
        assert_eq!(reader.inner.read_buffer().capacity(), 0);
        assert_eq!(reader.spare_read_buffer.capacity(), 0);
        assert!(retained.iter().all(|byte| *byte == 0x37));
    }

    #[tokio::test(start_paused = true)]
    async fn idle_release_preserves_partial_headers_and_unchanged_length_and_eof_errors() {
        let first = frame(0, 0, 1, &[0x37; 16384]);
        let second = frame(0, 1, 1, &[0x42; 16384]);
        let mut wire = BytesMut::from(first.as_ref());
        wire.extend_from_slice(&second[..2]);
        let mut reader = reader(wire.freeze());
        assert!(matches!(next(&mut reader).await.unwrap(), Frame::Data(_)));
        pending(&mut reader).await;
        tokio::time::advance(Duration::from_millis(1100)).await;
        pending(&mut reader).await;
        assert_eq!(&reader.inner.read_buffer()[..], &second[..2]);
        reader.get_mut().chunks.push_back(second.slice(2..));
        let data = match next(&mut reader).await.unwrap() {
            Frame::Data(data) => data,
            _ => unreachable!(),
        };
        assert!(data.is_end_stream());
        assert_eq!(&data.payload()[..], &[0x42; 16384]);
        reader
            .get_mut()
            .chunks
            .push_back(frame(0, 0, 1, &[1; 16385]));
        assert!(matches!(
            next(&mut reader).await,
            Err(Error::GoAway(_, Reason::FRAME_SIZE_ERROR, _))
        ));

        let mut truncated = reader_for_eof();
        assert!(matches!(
            next(&mut truncated).await,
            Err(Error::Io(io::ErrorKind::Other, _)) | Err(Error::Io(io::ErrorKind::InvalidData, _))
        ));
    }
    fn reader_for_eof() -> FramedRead<Input> {
        let mut reader = reader(Bytes::from_static(&[0, 0]));
        reader.get_mut().eof = true;
        reader
    }
}

#[cfg(test)]
mod window_update_tests {
    use super::arena_tests::{frame, next, pending, reader};
    use super::*;

    fn update(id: u32, increment: u32) -> bytes::Bytes {
        frame(Kind::WindowUpdate as u8, 0, id, &increment.to_be_bytes())
    }
    async fn expect(reader: &mut FramedRead<super::arena_tests::Input>, id: u32, increment: u32) {
        match next(reader).await.unwrap() {
            Frame::WindowUpdate(frame) => {
                assert_eq!(u32::from(frame.stream_id()), id);
                assert_eq!(frame.size_increment(), increment);
            }
            other => panic!("unexpected {other:?}"),
        }
    }

    #[tokio::test]
    async fn buffered_window_updates_of_two_streams_coalesce_until_another_frame() {
        let mut wire = BytesMut::new();
        for _ in 0..3 {
            wire.extend_from_slice(&update(1, 4096));
            wire.extend_from_slice(&update(0, 8192));
        }
        // A third stream ends the run; so do a PING and a zero increment.
        wire.extend_from_slice(&update(3, 1));
        wire.extend_from_slice(&update(1, 5));
        wire.extend_from_slice(&frame(Kind::Ping as u8, 0, 0, &[0; 8]));
        wire.extend_from_slice(&update(1, 7));
        wire.extend_from_slice(&update(1, 0));
        let mut reader = reader(wire.freeze());
        expect(&mut reader, 1, 3 * 4096).await;
        expect(&mut reader, 0, 3 * 8192).await;
        expect(&mut reader, 3, 1).await;
        expect(&mut reader, 1, 5).await;
        assert!(matches!(next(&mut reader).await.unwrap(), Frame::Ping(_)));
        expect(&mut reader, 1, 7).await;
        assert!(matches!(
            next(&mut reader).await,
            Err(Error::GoAway(_, Reason::PROTOCOL_ERROR, _))
        ));
    }

    #[tokio::test]
    async fn a_sum_above_the_largest_window_is_not_coalesced() {
        let mut wire = BytesMut::new();
        wire.extend_from_slice(&update(1, 0x7fff_fff0));
        wire.extend_from_slice(&update(1, 0x10));
        wire.extend_from_slice(&update(1, 0x0f));
        let mut reader = reader(wire.freeze());
        expect(&mut reader, 1, 0x7fff_fff0).await;
        expect(&mut reader, 1, 0x1f).await;
        pending(&mut reader).await;
    }

    #[test]
    fn an_unknown_frame_over_a_mebibyte_is_thrown_away_as_it_comes() {
        let size = WHOLE + PIECE + 5;
        let mut frames = Frames {
            max_payload: 1 << 24,
            pieces: true,
            ..Frames::default()
        };
        let head = [&(size as u32).to_be_bytes()[1..], &[99, 1, 0, 0, 0, 3]].concat();
        let ping = frame(6, 0, 0, &[7; 8]);
        let wire = [&head[..], &vec![7; size][..], &ping[..]].concat();
        let mut buffer = BytesMut::new();
        let mut taken = Vec::new();
        for part in wire.chunks(10_000) {
            buffer.extend_from_slice(part);
            taken.extend(frames.decode(&mut buffer).unwrap());
            assert!(buffer.len() < 10_000);
        }
        assert_eq!(taken, [ping]);
    }

    #[tokio::test]
    async fn a_frame_of_a_wrong_length_is_a_frame_size_error() {
        for (kind, flags, stream, len) in [
            (2, 0, 1, 2),
            (3, 0, 1, 2),
            (4, 0, 0, 5),
            (4, 1, 0, 6),
            (6, 0, 0, 3),
            (7, 0, 0, 3),
            (8, 0, 0, 3),
        ] {
            let mut reader = reader(frame(kind, flags, stream, &vec![0; len]));
            let error = next(&mut reader).await.unwrap_err();
            let expected = Error::library_go_away(Reason::FRAME_SIZE_ERROR);
            assert_eq!(format!("{error:?}"), format!("{expected:?}"), "{kind}");
        }
    }

    #[test]
    fn data_over_a_mebibyte_comes_in_pieces() {
        let size = WHOLE + PIECE + 5;
        let mut frames = Frames {
            max_payload: 1 << 24,
            pieces: true,
            ..Frames::default()
        };
        let mut buffer = BytesMut::new();
        let mut taken = Vec::new();
        let head = [&(size as u32).to_be_bytes()[1..], &[0, 1, 0, 0, 0, 3]].concat();
        let wire = [&head[..], &vec![7; size][..], b"next"].concat();
        for part in wire.chunks(10_000) {
            buffer.extend_from_slice(part);
            while buffer.len() > 4 {
                let Some(piece) = frames.decode(&mut buffer).unwrap() else {
                    break;
                };
                taken.push((piece.len() - 9, piece[4], piece[8]));
            }
            assert!(buffer.len() < PIECE + 10_000);
        }
        assert_eq!(taken.pop(), Some((5, 1, 3)));
        assert_eq!(taken.len(), size / PIECE);
        assert!(taken.iter().all(|piece| *piece == (PIECE, 0, 3)));
        assert_eq!(&buffer[..], b"next");

        let mut headers = head;
        headers[3] = 1;
        let mut frames = Frames {
            max_payload: 1 << 24,
            pieces: true,
            ..Frames::default()
        };
        assert!(frames.decode(&mut BytesMut::from(&headers[..])).is_err());
    }
}
