mod connection;
mod error;
mod go_away;
mod peer;
mod ping_pong;
mod settings;
mod streams;

pub(crate) use self::connection::{Config, Connection};
pub use self::error::{Error, Initiator};
pub(crate) use self::peer::{Dyn as DynPeer, Peer};
pub(crate) use self::ping_pong::UserPings;
pub(crate) use self::streams::{DynStreams, OpaqueStreamRef, StreamRef, Streams};
pub(crate) use self::streams::{Open, PollReset, Prioritized};
pub use self::streams::{ReceiveAccount, ReceiveBudget};

use crate::codec::Codec;

use self::go_away::GoAway;
use self::ping_pong::PingPong;
use self::settings::Settings;

use crate::frame::{self, Frame};

use bytes::Buf;

use tokio::io::AsyncWrite;

pub type PingPayload = [u8; 8];

pub type WindowSize = u32;

// Constants
pub const MAX_WINDOW_SIZE: WindowSize = (1 << 31) - 1; // i32::MAX as u32
pub const DEFAULT_REMOTE_RESET_STREAM_MAX: usize = 20;
pub const DEFAULT_LOCAL_RESET_COUNT_MAX: usize = 1024;
/// XRAY PATCH (section 11): a DATA frame shorter than this, about what its
/// place in the receive queue takes, is joined to the unread one before it.
pub const SMALL_DATA: usize = 256;
/// XRAY PATCH (section 11): small DATA frames are joined up to this much.
pub const JOINED_DATA: usize = 16 << 10;
/// XRAY PATCH (section 11): what nginx lets a connection send past eight times
/// its payload, in payload bytes.
pub const USELESS_ALLOWANCE: u64 = 1 << 20;
/// XRAY PATCH (section 32): what a stream opened here counts for, in payload
/// bytes: eight times this holds its answer's headers and trailers, come late.
pub const OPENED_STREAM: u64 = 256;
/// XRAY PATCH (section 33): how many streams the peer reset their users may
/// hold before the connection waits for them, and for how long it does.
pub const HELD_CANCELLED_MAX: usize = 1024;
pub const UNSENT_CLOSED_MAX: usize = 800;
pub const HELD_CANCELLED_WAIT: std::time::Duration = std::time::Duration::from_millis(100);
pub const STOPPED_WAIT: std::time::Duration = std::time::Duration::from_secs(10);
// RFC 9113 suggests allowing at minimum 100 streams, it seems reasonable to
// by default allow a portion of that to be remembered as reset for some time.
pub const DEFAULT_RESET_STREAM_MAX: usize = 50;
// RFC 9113#5.4.2 suggests ~1 RTT. We don't track that closely, but use a
// reasonable guess of the average here.
pub const DEFAULT_RESET_STREAM_SECS: u64 = 1;
pub const DEFAULT_MAX_SEND_BUFFER_SIZE: usize = 1024 * 400;
