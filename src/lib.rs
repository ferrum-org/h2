//! An asynchronous, HTTP/2 server and client implementation.
//!
//! This library implements the [HTTP/2] specification. The implementation is
//! asynchronous, using [futures] as the basis for the API. The implementation
//! is also decoupled from TCP or TLS details. The user must handle ALPN and
//! HTTP/1.1 upgrades themselves.
//!
//! # Getting started
//!
//! Add the following to your `Cargo.toml` file:
//!
//! ```toml
//! [dependencies]
//! h2 = "0.4"
//! ```
//!
//! # Layout
//!
//! The crate is split into [`client`] and [`server`] modules. Types that are
//! common to both clients and servers are located at the root of the crate.
//!
//! See module level documentation for more details on how to use `h2`.
//!
//! # Handshake
//!
//! Both the client and the server require a connection to already be in a state
//! ready to start the HTTP/2 handshake. This library does not provide
//! facilities to do this.
//!
//! There are three ways to reach an appropriate state to start the HTTP/2
//! handshake.
//!
//! * Opening an HTTP/1.1 connection and performing an [upgrade].
//! * Opening a connection with TLS and use ALPN to negotiate the protocol.
//! * Open a connection with prior knowledge, i.e. both the client and the
//!   server assume that the connection is immediately ready to start the
//!   HTTP/2 handshake once opened.
//!
//! Once the connection is ready to start the HTTP/2 handshake, it can be
//! passed to [`server::handshake`] or [`client::handshake`]. At this point, the
//! library will start the handshake process, which consists of:
//!
//! * The client sends the connection preface (a predefined sequence of 24
//!   octets).
//! * Both the client and the server sending a SETTINGS frame.
//!
//! See the [Starting HTTP/2] in the specification for more details.
//!
//! # Flow control
//!
//! [Flow control] is a fundamental feature of HTTP/2. The `h2` library
//! exposes flow control to the user.
//!
//! An HTTP/2 client or server may not send unlimited data to the peer. When a
//! stream is initiated, both the client and the server are provided with an
//! initial window size for that stream.  A window size is the number of bytes
//! the endpoint can send to the peer. At any point in time, the peer may
//! increase this window size by sending a `WINDOW_UPDATE` frame. Once a client
//! or server has sent data filling the window for a stream, no further data may
//! be sent on that stream until the peer increases the window.
//!
//! There is also a **connection level** window governing data sent across all
//! streams.
//!
//! Managing flow control for inbound data is done through [`FlowControl`].
//! Managing flow control for outbound data is done through [`SendStream`]. See
//! the struct level documentation for those two types for more details.
//!
//! [HTTP/2]: https://http2.github.io/
//! [futures]: https://docs.rs/futures/
//! [`client`]: client/index.html
//! [`server`]: server/index.html
//! [Flow control]: http://httpwg.org/specs/rfc7540.html#FlowControl
//! [`FlowControl`]: struct.FlowControl.html
//! [`SendStream`]: struct.SendStream.html
//! [Starting HTTP/2]: http://httpwg.org/specs/rfc7540.html#starting
//! [upgrade]: https://developer.mozilla.org/en-US/docs/Web/HTTP/Protocol_upgrade_mechanism
//! [`server::handshake`]: server/fn.handshake.html
//! [`client::handshake`]: client/fn.handshake.html

#![deny(
    missing_debug_implementations,
    missing_docs,
    clippy::missing_safety_doc,
    clippy::undocumented_unsafe_blocks
)]
#![allow(clippy::type_complexity, clippy::manual_range_contains)]
// uncomment me to run benchmarks
//#![cfg_attr(test, feature(test))]
#![cfg_attr(test, deny(warnings))]

macro_rules! proto_err {
    (conn: $($msg:tt)+) => {
        tracing::debug!("connection error PROTOCOL_ERROR -- {};", format_args!($($msg)+))
    };
    (stream: $($msg:tt)+) => {
        tracing::debug!("stream error PROTOCOL_ERROR -- {};", format_args!($($msg)+))
    };
}

macro_rules! ready {
    ($e:expr) => {
        match $e {
            ::std::task::Poll::Ready(r) => r,
            ::std::task::Poll::Pending => return ::std::task::Poll::Pending,
        }
    };
}

#[cfg_attr(feature = "unstable", allow(missing_docs))]
mod codec;
mod error;
mod hpack;

#[cfg(not(feature = "unstable"))]
mod proto;

#[cfg(feature = "unstable")]
#[allow(missing_docs)]
pub mod proto;

#[cfg(not(feature = "unstable"))]
mod frame;

#[cfg(feature = "unstable")]
#[allow(missing_docs)]
pub mod frame;

pub mod client;
pub mod ext;
pub mod server;
mod share;

#[cfg(test)]
mod growth_tests;

#[cfg(fuzzing)]
#[cfg_attr(feature = "unstable", allow(missing_docs))]
pub mod fuzz_bridge;

pub use crate::error::{Error, Reason};

/// XRAY PATCH: when a receiver hands credit back with a WINDOW_UPDATE.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Refresh {
    /// Upstream: once half of what the window has left is unclaimed.
    Half,
    /// Go's x/net (`inflow.add`): once 4 KiB, or the rest of the window, are.
    Eager,
    /// XRAY PATCH (section 23): Chromium's `IncreaseRecvWindowSize`, as a
    /// read releases credit: once more than half of the full window (its
    /// target) is unclaimed, or 5 s after the last WINDOW_UPDATE.
    Chrome,
    /// XRAY PATCH (section 23): Firefox's `UpdateLocalStreamWindow` and
    /// `UpdateLocalSessionWindow`, as a read releases credit: once 4 MiB
    /// are unclaimed, or the window the peer has left is at most 96 KiB.
    /// Firefox weighs it as DATA comes, counting what its reader took,
    /// the frame that came included when the reader keeps up; here a
    /// read of that frame does, which sends the same credit, and a reader
    /// that stalls gets none for data it has not read (Firefox's
    /// connection credit counts it).
    Firefox,
}

/// XRAY PATCH (section 23): whose rules [`BrowserReceive`] follows.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BrowserCredit {
    /// Chromium's (Chrome, Edge).
    Chrome,
    /// Firefox's.
    Firefox,
}

/// XRAY PATCH (section 18): how far receive windows grow.
#[derive(Clone, Copy, Debug)]
pub struct WindowGrowth {
    /// The most one stream's window grows to.
    pub stream: u32,
    /// The connection's window from the first read on.
    pub connection: u32,
}

/// XRAY PATCH (sections 14, 18): memory for DATA, shared by the connections
/// given it and counted by what their streams hold.
#[derive(Debug)]
pub struct MemoryPool {
    size: usize,
    used: std::sync::atomic::AtomicUsize,
    waiting: std::sync::Mutex<Vec<std::sync::Arc<PoolWaiter>>>,
}

#[derive(Debug, Default)]
pub(crate) struct PoolWaiter {
    waker: atomic_waker::AtomicWaker,
    queued: std::sync::atomic::AtomicBool,
}

impl MemoryPool {
    /// A pool of `size` bytes.
    pub fn new(size: usize) -> std::sync::Arc<Self> {
        std::sync::Arc::new(MemoryPool {
            size,
            used: Default::default(),
            waiting: Default::default(),
        })
    }

    /// The bytes nobody holds.
    pub fn free(&self) -> usize {
        self.size.saturating_sub(self.used.load(SeqCst))
    }

    fn replace(&self, old: u32, new: u32) {
        let change = (new as usize).wrapping_sub(old as usize);
        let before = self.used.fetch_add(change, SeqCst);
        if before < self.size || before.wrapping_add(change) >= self.size {
            return;
        }
        for waiter in std::mem::take(&mut *self.waiting.lock().unwrap()) {
            waiter.queued.store(false, SeqCst);
            waiter.waker.wake();
        }
    }

    fn wait(&self, waiter: &std::sync::Arc<PoolWaiter>, waker: &std::task::Waker) {
        waiter.waker.register(waker);
        if !waiter.queued.swap(true, SeqCst) {
            self.waiting.lock().unwrap().push(waiter.clone());
        }
    }
}

/// XRAY PATCH (section 23): how a client receives as a browser: when it
/// hands credit back, what each new stream's window grows by after its
/// HEADERS and whether SETTINGS says MAX_HEADER_LIST_SIZE.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BrowserReceive {
    /// When credit goes back.
    pub credit: BrowserCredit,
    /// A WINDOW_UPDATE of this much follows each new stream's HEADERS, as
    /// Firefox raises a pulled stream from the window SETTINGS gives every
    /// stream (`AdjustInitialWindow`). 0 for none.
    pub stream_boost: u32,
    /// The MAX_HEADER_LIST_SIZE SETTINGS says (Chrome's), or none
    /// (Firefox's). Only said: the builder's `max_header_list_size` is
    /// what is enforced.
    pub header_list: Option<u32>,
}

std::thread_local! {
    static WINDOW_UPDATES: std::cell::Cell<Refresh> = const { std::cell::Cell::new(Refresh::Half) };
    static BROWSER: std::cell::Cell<Option<BrowserReceive>> = const { std::cell::Cell::new(None) };
    static RECEIVE_POOL: std::cell::RefCell<Option<std::sync::Arc<MemoryPool>>> = const { std::cell::RefCell::new(None) };
    static ANSWER_MALFORMED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// XRAY PATCH (section 24): runs `f` with every `server::Builder` it creates
/// on this thread defaulting to [`server::Builder::answer_malformed`]. For
/// stacks such as hyper that build h2 themselves.
pub fn with_answered_malformed<R>(f: impl FnOnce() -> R) -> R {
    struct Reset(bool);
    impl Drop for Reset {
        fn drop(&mut self) {
            ANSWER_MALFORMED.with(|a| a.set(self.0));
        }
    }
    let _reset = Reset(ANSWER_MALFORMED.with(|a| a.replace(true)));
    f()
}

fn with_window_updates<R>(refresh: Refresh, f: impl FnOnce() -> R) -> R {
    struct Reset(Refresh);
    impl Drop for Reset {
        fn drop(&mut self) {
            WINDOW_UPDATES.with(|w| w.set(self.0));
        }
    }
    let _reset = Reset(WINDOW_UPDATES.with(|w| w.replace(refresh)));
    f()
}

/// XRAY PATCH: runs `f` with every `client::Builder` and `server::Builder`
/// it creates on this thread defaulting to
/// [`server::Builder::eager_window_updates`]. For stacks such as hyper that
/// build h2 themselves and do not expose that option.
pub fn with_eager_window_updates<R>(f: impl FnOnce() -> R) -> R {
    with_window_updates(Refresh::Eager, f)
}

/// XRAY PATCH (section 23): runs `f` with every `client::Builder` it
/// creates on this thread receiving as `browser` does. For stacks such as
/// hyper that build h2 themselves.
pub fn with_browser_receive<R>(browser: BrowserReceive, f: impl FnOnce() -> R) -> R {
    struct Reset(Option<BrowserReceive>);
    impl Drop for Reset {
        fn drop(&mut self) {
            BROWSER.with(|b| b.set(self.0));
        }
    }
    let _reset = Reset(BROWSER.with(|b| b.replace(Some(browser))));
    let refresh = match browser.credit {
        BrowserCredit::Chrome => Refresh::Chrome,
        BrowserCredit::Firefox => Refresh::Firefox,
    };
    with_window_updates(refresh, f)
}

/// XRAY PATCH (section 14): runs `f` with every `client::Builder` it
/// creates on this thread defaulting to [`client::Builder::receive_pool`]
/// `pool`. For stacks such as hyper that build h2 themselves.
pub fn with_receive_pool<R>(pool: &std::sync::Arc<MemoryPool>, f: impl FnOnce() -> R) -> R {
    struct Reset(Option<std::sync::Arc<MemoryPool>>);
    impl Drop for Reset {
        fn drop(&mut self) {
            RECEIVE_POOL.with(|p| p.replace(self.0.take()));
        }
    }
    let _reset = Reset(RECEIVE_POOL.with(|p| p.replace(Some(pool.clone()))));
    f()
}

pub(crate) fn receive_pool_default() -> Option<std::sync::Arc<MemoryPool>> {
    RECEIVE_POOL.with(|p| p.borrow().clone())
}

pub(crate) fn window_updates_default() -> Refresh {
    WINDOW_UPDATES.with(|w| w.get())
}

pub(crate) fn answer_malformed_default() -> bool {
    ANSWER_MALFORMED.with(|a| a.get())
}

pub(crate) fn browser_default() -> Option<BrowserReceive> {
    BROWSER.with(|b| b.get())
}

/// XRAY PATCH: the header block a server writes for the first response on
/// a connection, `:status` then `fields` in their order, its encoder's table
/// at the peer's SETTINGS_HEADER_TABLE_SIZE when the peer set one.
pub fn first_response_block(
    status: http::StatusCode,
    fields: http::HeaderMap,
    peer_table_size: Option<usize>,
) -> bytes::Bytes {
    let mut encoder = hpack::Encoder::default();
    if let Some(size) = peer_table_size {
        encoder.update_max_size(size);
    }
    let pseudo = frame::Pseudo::response(status);
    frame::Headers::new(frame::StreamId::from(1), pseudo, fields)
        .header_block(&mut encoder)
        .freeze()
}
pub use crate::share::{FlowControl, Ping, PingPong, Pong, RecvStream, SendStream, StreamId};

#[cfg(feature = "unstable")]
pub use codec::{Codec, SendError, UserError};

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::Ordering::SeqCst;
use std::task::{Context, Poll};

/// Creates a future from a function that returns `Poll`.
fn poll_fn<T, F: FnMut(&mut Context<'_>) -> T>(f: F) -> PollFn<F> {
    PollFn(f)
}

/// The future created by `poll_fn`.
struct PollFn<F>(F);

impl<F> Unpin for PollFn<F> {}

impl<T, F: FnMut(&mut Context<'_>) -> Poll<T>> Future for PollFn<F> {
    type Output = T;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        (self.0)(cx)
    }
}
