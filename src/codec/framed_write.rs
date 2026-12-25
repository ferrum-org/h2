use crate::codec::UserError;
use crate::codec::UserError::*;
use crate::frame::{self, Frame, FrameSize};
use crate::hpack;

use bytes::{Buf, BufMut, Bytes, BytesMut};
use std::pin::Pin;
use std::task::{Context, Poll};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio_util::io::poll_write_buf;

use std::io::{self, Cursor};

// A macro to get around a method needing to borrow &mut self
macro_rules! limited_write_buf {
    ($self:expr) => {{
        let limit = $self
            .headers_frame
            .min($self.max_frame_size() + frame::HEADER_LEN);
        $self.buf.get_mut().limit(limit)
    }};
}

#[derive(Debug)]
pub struct FramedWrite<T, B> {
    /// Upstream `AsyncWrite`
    inner: T,
    final_flush_done: bool,
    unflushed_data: bool,
    answered: bool,

    encoder: Encoder<B>,
}

#[derive(Debug)]
struct Encoder<B> {
    /// HPACK encoder
    hpack: hpack::Encoder,

    /// Write buffer
    ///
    /// TODO: Should this be a ring buffer?
    buf: Cursor<BytesMut>,

    held: Option<Held>,

    /// Next frame to encode
    next: Option<Next<B>>,

    /// Last data frame
    last_data_frame: Option<frame::Data<B>>,

    /// Max frame size, this is specified by the peer
    max_frame_size: FrameSize,

    headers_frame: usize,

    /// Chain payloads bigger than this.
    chain_threshold: usize,

    /// Min buffer required to attempt to write a frame
    min_buffer_capacity: usize,
}

#[derive(Debug)]
enum Next<B> {
    Data(frame::Data<B>),
}

#[derive(Debug)]
struct Held {
    at: usize,
    payload: Bytes,
}

struct Buffered<'a> {
    buf: &'a mut Cursor<BytesMut>,
    held: &'a mut Option<Held>,
}

impl Buffered<'_> {
    fn ahead(&self) -> usize {
        let start = self.buf.position() as usize;
        match &*self.held {
            Some(held) => held.at - start,
            None => self.buf.remaining(),
        }
    }
}

impl Buf for Buffered<'_> {
    fn remaining(&self) -> usize {
        self.buf.remaining() + self.held.as_ref().map_or(0, |held| held.payload.len())
    }

    fn chunk(&self) -> &[u8] {
        match (self.ahead(), &*self.held) {
            (0, Some(held)) => &held.payload,
            (ahead, _) => &self.buf.chunk()[..ahead],
        }
    }

    fn chunks_vectored<'a>(&'a self, dst: &mut [io::IoSlice<'a>]) -> usize {
        let (before, after) = self.buf.chunk().split_at(self.ahead());
        let held = self.held.as_ref().map_or(&[][..], |held| &held.payload);
        let chunks = [before, held, after].into_iter().filter(|c| !c.is_empty());
        let mut filled = 0;
        for (slot, chunk) in dst.iter_mut().zip(chunks) {
            *slot = io::IoSlice::new(chunk);
            filled += 1;
        }
        filled
    }

    fn advance(&mut self, mut n: usize) {
        let ahead = self.ahead().min(n);
        self.buf.advance(ahead);
        n -= ahead;
        if let Some(held) = self.held.as_mut().filter(|_| n > 0) {
            let taken = held.payload.len().min(n);
            held.payload.advance(taken);
            n -= taken;
            if held.payload.is_empty() {
                *self.held = None;
            }
        }
        self.buf.advance(n);
    }
}

/// Initialize the connection with this amount of write buffer.
///
/// The minimum MAX_FRAME_SIZE is 16kb, so always be able to send a HEADERS
/// frame that big.
const DEFAULT_BUFFER_CAPACITY: usize = 16 * 1_024;

/// Chain payloads bigger than this when vectored I/O is enabled. The remote
/// will never advertise a max frame size less than this (well, the spec says
/// the max frame size can't be less than 16kb, so not even close).
const CHAIN_THRESHOLD: usize = 256;

/// Chain payloads bigger than this when vectored I/O is **not** enabled.
/// A larger value in this scenario will reduce the number of small and
/// fragmented data being sent, and hereby improve the throughput.
const CHAIN_THRESHOLD_WITHOUT_VECTORED_IO: usize = 1024;

/// A full TLS record's plaintext. Until a flush, writes to `T` are whole
/// multiples of it, so TLS under h2 sends full records, not a small one per
/// frame boundary (grpc-go: a 32 KiB `bufio.Writer` under `tls.Conn`).
const RECORD: usize = 16 * 1_024;

const HOLD_THRESHOLD: usize = 1024;

// TODO: Make generic
impl<T, B> FramedWrite<T, B>
where
    T: AsyncWrite + Unpin,
    B: Buf,
{
    pub fn new(inner: T) -> FramedWrite<T, B> {
        let chain_threshold = if inner.is_write_vectored() {
            CHAIN_THRESHOLD
        } else {
            CHAIN_THRESHOLD_WITHOUT_VECTORED_IO
        };
        FramedWrite {
            inner,
            final_flush_done: false,
            unflushed_data: false,
            answered: false,
            encoder: Encoder {
                hpack: hpack::Encoder::default(),
                buf: Cursor::new(BytesMut::with_capacity(DEFAULT_BUFFER_CAPACITY)),
                held: None,
                next: None,
                last_data_frame: None,
                max_frame_size: frame::DEFAULT_MAX_FRAME_SIZE,
                headers_frame: usize::MAX,
                chain_threshold,
                min_buffer_capacity: chain_threshold + frame::HEADER_LEN,
            },
        }
    }

    /// Returns `Ready` when `send` is able to accept a frame
    ///
    /// Calling this function may result in the current contents of the buffer
    /// to be flushed to `T`.
    pub fn poll_ready(&mut self, cx: &mut Context) -> Poll<io::Result<()>> {
        if !self.encoder.has_capacity() {
            ready!(self.write_records(cx))?;
        }
        if !self.encoder.has_capacity() {
            // Try flushing
            ready!(self.flush(cx))?;

            if !self.encoder.has_capacity() {
                return Poll::Pending;
            }
        }

        Poll::Ready(Ok(()))
    }

    /// Puts raw bytes ahead of the buffered frames, so they share a write.
    pub(crate) fn buffer_preface(&mut self, preface: &[u8]) {
        self.encoder.buf.get_mut().put_slice(preface);
    }

    /// Returns whether a frame can be buffered without first flushing the
    /// underlying I/O object.
    pub(crate) fn has_capacity(&self) -> bool {
        self.encoder.has_capacity()
    }

    /// Buffer a frame.
    ///
    /// `poll_ready` must be called first to ensure that a frame may be
    /// accepted.
    pub fn buffer(&mut self, item: Frame<B>) -> Result<(), UserError> {
        self.unflushed_data |= matches!(item, Frame::Data(_));
        self.answered |= matches!(item, Frame::Data(_) | Frame::Headers(_));
        self.encoder.buffer(item)
    }

    /// Once the buffer and the chained DATA payload make two records, writes
    /// their whole records; the payload, or what is left of it, is held
    /// behind the buffer (copied into it behind one held already), where the
    /// next frames top it up. So a write before a flush carries at least two
    /// records: half the syscalls of one per frame.
    fn write_records(&mut self, cx: &mut Context) -> Poll<io::Result<()>> {
        let Encoder {
            buf,
            held,
            next: Some(Next::Data(frame)),
            min_buffer_capacity,
            ..
        } = &mut self.encoder
        else {
            return Poll::Ready(Ok(()));
        };
        let mut buffered = Buffered {
            buf: &mut *buf,
            held: &mut *held,
        };
        while buffered.remaining() + frame.payload().remaining() >= 2 * RECORD {
            let whole = (buffered.remaining() + frame.payload().remaining()) / RECORD * RECORD;
            let mut records = (&mut buffered).chain(frame.payload_mut()).take(whole);
            if ready!(poll_write_buf(Pin::new(&mut self.inner), cx, &mut records))? == 0 {
                return Poll::Ready(Err(io::ErrorKind::WriteZero.into()));
            }
        }
        let start = buf.position() as usize;
        let rest = buf.get_ref().len() - start;
        let bytes = buf.get_mut();
        bytes.copy_within(start.., 0);
        bytes.truncate(rest);
        buf.set_position(0);
        if let Some(held) = held {
            held.at -= start;
        }
        let left = frame.payload().remaining();
        if held.is_none() && left >= HOLD_THRESHOLD && self.inner.is_write_vectored() {
            *held = Some(Held {
                at: rest,
                payload: frame.payload_mut().copy_to_bytes(left),
            });
        } else {
            let bytes = buf.get_mut();
            if rest + left + *min_buffer_capacity > bytes.capacity() {
                bytes.reserve(2 * RECORD + *min_buffer_capacity - rest);
            }
            bytes.put(frame.payload_mut());
        }
        if let Some(Next::Data(frame)) = self.encoder.next.take() {
            self.encoder.last_data_frame = Some(frame);
        }
        Poll::Ready(Ok(()))
    }

    /// Flush buffered data to the wire
    pub fn flush(&mut self, cx: &mut Context) -> Poll<io::Result<()>> {
        let span = tracing::trace_span!("FramedWrite::flush");
        let _e = span.enter();

        while !self.encoder.is_empty() {
            let mut buffered = Buffered {
                buf: &mut self.encoder.buf,
                held: &mut self.encoder.held,
            };
            let n = match self.encoder.next {
                Some(Next::Data(ref mut frame)) => {
                    tracing::trace!(queued_data_frame = true);
                    let mut buf = buffered.chain(frame.payload_mut());
                    ready!(poll_write_buf(Pin::new(&mut self.inner), cx, &mut buf))?
                }
                _ => {
                    tracing::trace!(queued_data_frame = false);
                    ready!(poll_write_buf(Pin::new(&mut self.inner), cx, &mut buffered))?
                }
            };
            if n == 0 {
                // No progress is possible; retrying would busy-loop.
                tracing::trace!("write returned zero, but non-zero bytes remaining");
                return Poll::Ready(Err(io::ErrorKind::WriteZero.into()));
            }
        }
        self.encoder.unset_frame();

        tracing::trace!("flushing buffer");
        // Flush the upstream
        ready!(Pin::new(&mut self.inner).poll_flush(cx))?;
        self.unflushed_data = false;

        Poll::Ready(Ok(()))
    }

    #[cfg(feature = "unstable")]
    pub(crate) fn take_answered(&mut self) -> bool {
        std::mem::take(&mut self.answered)
    }

    pub(crate) fn has_unflushed_data(&self) -> bool {
        self.unflushed_data
    }

    /// Close the codec
    pub fn shutdown(&mut self, cx: &mut Context) -> Poll<io::Result<()>> {
        if !self.final_flush_done {
            ready!(self.flush(cx))?;
            self.final_flush_done = true;
        }
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

impl<B> Encoder<B>
where
    B: Buf,
{
    fn unset_frame(&mut self) {
        // Clear internal buffer
        self.buf.set_position(0);
        self.buf.get_mut().clear();

        // The data frame has been written, so unset it
        if let Some(Next::Data(frame)) = self.next.take() {
            self.last_data_frame = Some(frame);
        }
    }

    /// The whole header block goes in one write, as Chromium's and Go's.
    fn buffer_continuations(&mut self, mut rest: Option<frame::Continuation>) {
        while let Some(frame) = rest {
            let mut buf = limited_write_buf!(self);
            rest = frame.encode(&mut buf);
        }
    }

    fn buffer(&mut self, item: Frame<B>) -> Result<(), UserError> {
        // Ensure that we have enough capacity to accept the write.
        assert!(self.has_capacity());
        let span = tracing::trace_span!("FramedWrite::buffer", frame = ?item);
        let _e = span.enter();

        tracing::debug!(frame = ?item, "send");

        match item {
            Frame::Data(mut v) => {
                // Ensure that the payload is not greater than the max frame.
                let len = v.payload().remaining();

                if len > self.max_frame_size() {
                    return Err(PayloadTooBig);
                }

                if len >= self.chain_threshold {
                    let head = v.head();

                    // Encode the frame head to the buffer
                    head.encode(len, self.buf.get_mut());

                    if self.buf.get_ref().remaining() < self.chain_threshold {
                        let extra_bytes = self.chain_threshold - self.buf.remaining();
                        self.buf.get_mut().put(v.payload_mut().take(extra_bytes));
                    }

                    // Save the data frame
                    self.next = Some(Next::Data(v));
                } else {
                    v.encode_chunk(self.buf.get_mut());

                    // The chunk has been fully encoded, so there is no need to
                    // keep it around
                    assert_eq!(v.payload().remaining(), 0, "chunk not fully encoded");

                    // Save off the last frame...
                    self.last_data_frame = Some(v);
                }
            }
            Frame::Headers(v) => {
                let mut buf = limited_write_buf!(self);
                let rest = v.encode(&mut self.hpack, &mut buf);
                self.buffer_continuations(rest);
            }
            Frame::PushPromise(v) => {
                let mut buf = limited_write_buf!(self);
                let rest = v.encode(&mut self.hpack, &mut buf);
                self.buffer_continuations(rest);
            }
            Frame::Settings(v) => {
                v.encode(self.buf.get_mut());
                tracing::trace!(rem = self.buf.remaining(), "encoded settings");
            }
            Frame::GoAway(v) => {
                v.encode(self.buf.get_mut());
                tracing::trace!(rem = self.buf.remaining(), "encoded go_away");
            }
            Frame::Ping(v) => {
                v.encode(self.buf.get_mut());
                tracing::trace!(rem = self.buf.remaining(), "encoded ping");
            }
            Frame::WindowUpdate(v) => {
                v.encode(self.buf.get_mut());
                tracing::trace!(rem = self.buf.remaining(), "encoded window_update");
            }

            Frame::Priority(_) => {
                /*
                v.encode(self.buf.get_mut());
                tracing::trace!("encoded priority; rem={:?}", self.buf.remaining());
                */
                unimplemented!();
            }
            Frame::Reset(v) => {
                v.encode(self.buf.get_mut());
                tracing::trace!(rem = self.buf.remaining(), "encoded reset");
            }
        }

        Ok(())
    }

    fn has_capacity(&self) -> bool {
        self.next.is_none()
            && (self.buf.get_ref().capacity() - self.buf.get_ref().len()
                >= self.min_buffer_capacity)
    }

    fn is_empty(&self) -> bool {
        match self.next {
            Some(Next::Data(ref frame)) => !frame.payload().has_remaining(),
            _ => !self.buf.has_remaining() && self.held.is_none(),
        }
    }
}

impl<B> Encoder<B> {
    fn max_frame_size(&self) -> usize {
        self.max_frame_size as usize
    }
}

impl<T, B> FramedWrite<T, B> {
    /// Returns the max frame size that can be sent
    pub fn max_frame_size(&self) -> usize {
        self.encoder.max_frame_size()
    }

    pub fn set_headers_frame(&mut self, whole: usize) {
        self.encoder.headers_frame = whole;
    }

    /// Set the peer's max frame size.
    pub fn set_max_frame_size(&mut self, val: usize) {
        assert!(val <= frame::MAX_MAX_FRAME_SIZE as usize);
        self.encoder.max_frame_size = val as FrameSize;
    }

    /// Set the peer's header table size.
    pub fn set_header_table_size(&mut self, val: usize) {
        self.encoder.hpack.update_max_size(val);
    }

    pub(crate) fn as_nginx(&mut self) {
        self.encoder.hpack.as_nginx();
    }

    /// XRAY PATCH: the request pseudo-header order.
    pub fn set_pseudo_header_order(&mut self, order: frame::PseudoHeaderOrder) {
        self.encoder.hpack.pseudo_header_order = order;
    }

    /// Retrieve the last data frame that has been sent
    pub fn take_last_data_frame(&mut self) -> Option<frame::Data<B>> {
        self.encoder.last_data_frame.take()
    }

    pub fn get_mut(&mut self) -> &mut T {
        &mut self.inner
    }
}

impl<T: AsyncRead + Unpin, B> AsyncRead for FramedWrite<T, B> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}

// We never project the Pin to `B`.
impl<T: Unpin, B> Unpin for FramedWrite<T, B> {}

#[cfg(feature = "unstable")]
mod unstable {
    use super::*;

    impl<T, B> FramedWrite<T, B> {
        pub fn get_ref(&self) -> &T {
            &self.inner
        }
    }
}
