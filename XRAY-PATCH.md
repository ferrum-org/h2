# h2 0.4.20 local patch

Upstream: https://github.com/hyperium/h2, crates.io h2 0.4.20, MIT license
retained. Branch `ferrum/h2-0.4.20` starts at upstream commit b0e8908, the
one crates.io h2 0.4.20 was published from. ferrum applies it workspace-wide
through its root `[patch.crates-io]`, so hyper (XHTTP, xdrive), mux h2mux,
the ECH DoH client and gRPC all link it. Diff against upstream:
`git diff b0e8908 -- . ':!XRAY-PATCH.md'`.
Every hunk belongs to one of the sections below.

Rebased onto 0.4.20 on 2026-10-22, retaining all 13 local patch sections
(sections 15 and 16 came later).
The receive arenas and WINDOW_UPDATE coalescing stay on `FramedRead`;
upstream's new `FrameDecoder` owns only frame decoding. The per-stream
small-DATA allowance composes with upstream's dynamically resized automatic
budget and preserves outstanding charges across a window change. Upstream's
protocol validation, shutdown/stream accounting fixes, reduced send-buffer
locking and HPACK Huffman optimizations are retained.

ferrum's CI does not run this crate's tests; run them here with
`cargo test -p h2 --lib --features unstable` (ferrum enables `unstable`).
Each section's regression test in ferrum is in `crates/transport/grpc/tests/h2/vendor_patches.rs`
(sections 1 ping observer, 4, 6, 7, 8, 10, 11, 14, 15; its module doc lists
the rest), `xray_grpc::control` (1, `cancelled_ping_ignores_late_ack_payload`),
`crates/transport/grpc/tests/h2/round2_runtime.rs` (2, 3, 5),
`resource_lifecycle.rs` (3, server GOAWAY), `xray_grpc::owned::tests` (9),
`xray_mux::h2mux::tests` (16), `receive_autotune.rs` (24) and
`xray_xhttp::listener::tests` (25).

## 1. Payload PINGs, cancellation and what gRPC keepalive observes

grpc-go runs keepalive on its connection and enforces its PING policy;
Xray's `control.rs` copies both. Its probes carry their own payloads, so a
lost one can be dropped, and h2 reports what the policy and the keepalive
watch, so nothing parses the byte stream a second time.

- `share.rs`: `Ping` carries a payload; `Ping::with_payload([u8; 8])`;
  `PingPong::send_ping` sends it; `PingPong::cancel_ping` forgets a pending
  probe. `Ping::opaque()` keeps the upstream `USER` payload.
- `proto/ping_pong.rs`: `UserPingsInner` stores the payload behind a mutex
  taken only when a user probe is sent, ACKed or cancelled; the empty-PING
  check on the DATA path stays a single atomic load. An ACK completes a probe
  only if its payload matches, so a late ACK of a cancelled probe is ignored.
  The connection waker is registered before the state check, so a
  cancel/send race cannot lose a wakeup. `PingPong` gets a hand-written
  `Debug` because it now holds the observer closures.
- `share.rs` (`PingPong::last_frame_received`), `proto/ping_pong.rs`
  (`frame_received`, `stamp_received`), `proto/connection.rs`: once the
  `PingPong` is taken, the time the connection last read a frame of any kind
  (grpc-go's `lastRead`: any frame proves liveness). Frames only set a flag;
  the time is taken once per poll of the connection.
- `proto/ping_pong.rs`, `proto/connection.rs`, `server.rs`
  (`set_ping_observer`, `unstable`): calls an observer with the
  protocol-active stream count for each received non-ACK PING, after the
  preceding frames updated stream state, and whether the server sent DATA or
  HEADERS since the previous PING it received
  (`proto/streams/prioritize.rs` `wrote_data_or_headers`, grpc-go's
  `resetPingStrikes`). The listener uses it for grpc-go's `too_many_pings`
  policy (2 h with no streams, 5 min with streams, no strike after DATA or
  HEADERS).
- `client.rs` (`Connection::set_go_away_observer`, `unstable`): calls an
  observer with each GOAWAY's reason and debug data as it arrives; the gRPC
  client doubles its keepalive interval on `ENHANCE_YOUR_CALM`
  `too_many_pings` as grpc-go does, whether or not the close that follows
  shows the GOAWAY.
- `proto/connection.rs`, `proto/settings.rs` (`received_initial`),
  `server.rs` (`Connection::has_received_settings`): the server tells
  whether the client's SETTINGS came, which grpc-go's handshake waits for.
- `server.rs` (`Builder::settings_first`), `proto/connection.rs`: with it a
  first frame other than SETTINGS is a connection error, GOAWAY
  `PROTOCOL_ERROR` (RFC 9113 3.4). The gRPC server sets it. It is off by
  default, as upstream takes any frame first: nginx does too (a PING before
  SETTINGS gets its ack), and XHTTP over plain TLS answers as nginx.
- Tests: xray-grpc `vendor_patches::ping_observer_skips_acks_and_sees_every_batched_ping`,
  `ping_observer_says_whether_data_or_headers_went_out_since_the_last_ping`,
  `a_first_frame_other_than_settings_is_a_protocol_error`,
  `outbound::tests::wire_too_many_pings_adapts_next_transport_before_current_drains`,
  `control::tests` (keepalive on `last_frame_received`).

## 2. Protocol-active stream counts

- `proto/streams/counts.rs`, `proto/streams/streams.rs`,
  `proto/connection.rs`, `client.rs` (`SendRequest::num_protocol_active_streams`;
  `unstable`): open send +
  receive streams from the concurrency counters. Unlike retained stream ids
  or `num_wired_streams`, closed streams held for reset expiry do not count,
  so a dormant client stops keepalive and server PING enforcement uses the
  right interval. Upstream `num_wired_streams` keeps its meaning.

## 3. GOAWAY with debug data

- `proto/connection.rs` (`go_away_from_user_data`), `client.rs` and
  `server.rs` (`abrupt_shutdown_with_debug_data`): an immediate GOAWAY with
  caller debug data. The server sends `ENHANCE_YOUR_CALM`/`too_many_pings`
  (grpc-go clients back off on it); the client sends
  `NO_ERROR`/`client transport shutdown` when keepalive declares the
  connection dead. Callers keep polling the connection and bound that write
  (5 s client, 1 s server). `abrupt_shutdown` is unchanged.

## 4. Separate waker for a pending open

- `proto/streams/stream.rs` (`pending_open_task`, `wait_open`),
  `proto/streams/streams.rs` (`poll_pending_open`): a stream waiting for
  peer admission above `MAX_CONCURRENT_STREAMS` used `send_task`, which the
  same stream's capacity wait also uses, so one of the two wakeups was lost
  when the peer admitted it. `notify_send` wakes both.

## 5. No stream WINDOW_UPDATE for a closed receive half

- `proto/streams/recv.rs` (`release_capacity`): the application may drain
  buffered DATA after the driver saw EOF/reset. Connection credit is still
  restored, but stream credit is queued only while the receive half is
  streaming; otherwise the queued flag outlived queue cleanup and kept a
  closed slab entry alive. Upstream's Store cleanup assertion is unchanged.

## 6. Eager receive credit (XHTTP, x/net's)

- `proto/streams/flow_control.rs` (`unclaimed_capacity`, its `Refresh::Eager`
  since §20),
  `proto/streams/recv.rs`, `proto/streams/mod.rs`, `proto/connection.rs`,
  `proto/streams/counts.rs` (test config), `client.rs`/`server.rs`
  (`Builder::eager_window_updates`), `lib.rs` (`with_eager_window_updates`
  thread-local default for stacks such as hyper that build h2 themselves).
- With it, WINDOW_UPDATE is sent once 4 KiB (x/net's `inflowMinRefresh`) or
  the rest of the window is unclaimed, like Go's x/net `inflow.add`, instead
  of at half the window. Off by default; the XHTTP server and the XHTTP
  client without a browser's receive rules (section 23) turn it on, as the
  x/net server and client they stand in for credit.

## 7. Receive-buffer arenas (`receive_buffer_idle_timeout`)

- `codec/framed_read.rs`, `codec/mod.rs`
  (`set_receive_buffer_idle_timeout`), `client.rs`/`server.rs`
  (`Builder::receive_buffer_idle_timeout`), `Cargo.toml` (tokio `time`).
  Off unless set (needs a Tokio time driver); gRPC sets 1 s on both sides.
- What: after a DATA frame larger than 4 KiB, the codec's read buffer and
  one spare become a bounded pair of arenas, sized from the observed frame
  (2x, power of two, at most 64 KiB, never from a peer's 16 MiB
  `SETTINGS_MAX_FRAME_SIZE`). Each read reuses whichever arena
  `BytesMut::try_reclaim` can recover once the application dropped the
  `Bytes` slices of earlier frames; a larger frame is read by the unchanged
  codec and its buffer dropped afterwards. After the timeout without bulk
  DATA both buffers are freed, unless they hold a partial frame. A bulk
  DATA frame only marks the arenas used; the timer re-arms when it fires
  if they were, so they are freed one to two timeouts after the last bulk
  DATA, and no frame resets a Tokio timer (that reset was 0.8-1.5% of the
  gRPC server's CPU in an upload).
- Why: upstream's `BytesMut` read buffer cannot reuse storage while DATA
  slices handed to the application are alive, so bulk receive allocates a
  fresh buffer per frame, and an idle connection keeps its last buffer
  forever. Measured with `benches/grpc_owned_relay.rs`
  (`XRAY_GRPC_OWNED_IDLE_REPORT=1`, owned relay, allocator counters, one
  client+server connection pair, arena on vs. `None`):

  | | arena on | arena off |
  |---|---:|---:|
  | allocations per 32 KiB echo | 1.3 | 12.0 |
  | allocations per 256 KiB echo | 38-43 | 120 |
  | live heap 1 s after a 32 KiB burst | 103.5 KB | 128.2 KB |
  | live heap right after a 256 KiB burst | 598 KB | 385 KB |
  | process max RSS (whole bench) | 12.2 MiB | 12.7 MiB |

  The trade-off: up to two 64 KiB arenas per connection while bulk DATA
  flows, released 1 s after it stops; fewer allocations and less idle heap.
  Tests: `bulk_data_reuses_the_receive_arenas` (workspace),
  `codec::framed_read::arena_tests` (this crate).

## 8. DATA frames sized to one TLS record

- `proto/streams/prioritize.rs` (`buffer_pending`): outgoing DATA frames
  carry at most 16384 - 9 bytes, whatever the peer's
  `SETTINGS_MAX_FRAME_SIZE`, so a frame and its header fill exactly one
  16 KiB TLS record (unless section 16 turns it off).
- Why: a 16384-byte frame plus its header became a full record and a
  9-byte one, so the peer read and decrypted two records per frame. With
  `xray_grpc`'s two-frame messages this took a Go client's gRPC download
  from 5.5 to 7.8 Gbit/s on one stream (docs/benchmarks.md, 2026-10-09).
  Over plain TCP it costs one extra frame per ~30 MB.

## 9. Writes in whole TLS records

- `codec/framed_write.rs` (`write_records`, called from `poll_ready`): when a
  chained DATA frame blocks the next one and the buffer plus that payload
  make at least two records (2 x 16384 bytes), write their largest multiple
  of 16384 bytes and copy the rest (< 16 KiB) into the write buffer;
  otherwise copy the whole payload into the buffer. Either way the frame
  is done and the next one is accepted, instead of writing everything and
  flushing. The buffer grows once from 16 KiB to 2 x 16384 + 265 bytes on
  a connection that sends bulk DATA. What is buffered goes out with the
  next frames or at the batch's flush. A payload that does not fit (only a
  frame above 16 KiB, which section 8 rules out) takes the old
  write-and-flush path.
- Why: TLS under h2 cuts a record at every write. Section 8 lines up full
  frames; this covers frames that do not line up (a gRPC message whose read
  was not a multiple of 16375 bytes, the gRPC client's 32 KiB writes, 8 KiB
  XHTTP chunks): within one batch every record is full, as with grpc-go's
  32 KiB `bufio.Writer` under `tls.Conn`. And each write before a flush
  carries at least two records, so one `writev` (and one rustls write)
  per two full DATA frames instead of per frame: for a gRPC download through
  ferrum, 63k -> 33k `writev` and 1350 -> 950 M kernel instructions per GB
  (loopback, Go client, 2026-10-09). The cost is one copy of at most every
  other full payload (16 KiB, hot in cache). Test:
  `xray_grpc::owned::tests::messages_that_split_frames_still_go_out_in_full_tls_records`.
- Why §8, §9 and XHTTP's write stage (`xray_xhttp` `Prefixed::staged`)
  stay. These were measured on 2026-10-11 with a Go 022ba0f client and a
  shared host, so do not retry them:
  - The remaining small writes are not a buffering problem.
    - In an unpaced XHTTP download the Go client's 4 MiB stream window is
      full, and it returns credit 8 KiB at a time. A syscall trace shows a
      48-byte read (one record holding a stream and a connection
      WINDOW_UPDATE), then one 8223-byte `writev` (one 8 KiB DATA frame).
    - The Go server does the same: 101k writes per GB, against ferrum's 64k.
    - In a paced download, each 16 KiB arrival gets one flush, as in Go.
    - Coalescing further would mean holding data back.
  - Dropping §8 (frames sized by the peer's limit) was rejected. Go's x/net
    client advertises 16384, because a `MaxReadFrameSize` of 0 is clipped
    to 16384. So a 64 KiB read becomes four 16384-byte frames, which is
    65572 bytes on the wire: four records plus a 36-byte tail record.
    With §8 the same read is exactly 65536. The only gain would be on a
    paced 16 KiB arrival, which loses one 9-byte frame. That arrival is
    two records either way.
  - Deleting the XHTTP stage in favour of §9's 32 KiB writes was rejected.
    When more than 32 KiB queues up, that splits one write into two. Paced
    800 Mbit/s download, interleaved, medians of 4, per GB:
    - packet-up: `writev` 23.8k -> 31.6k, user instructions 1.34 -> 1.47 G,
      kernel instructions 1.40 -> 1.79 G;
    - stream-one: `writev` 34.8k -> 49.0k.
  - The stage now holds two records (it held four) and starts only once
    the stream under it sent all it took (`poll_flush` ready), so frames
    wait in h2's per-stream queues, sent in turn, instead of in a FIFO
    above the socket: the four-record stage, the plain-TLS credit
    rewriter's write and TLS's three-record write kept up to about 200 KB of
    a bulk download ahead of a small stream's frame. A Go client's echo
    beside a download, download half: 131 -> 88 ms at 20 Mbit/s and 80 ms,
    234 -> 144 ms at 10 Mbit/s and 100 ms (2026-12-18, with
    `TCP_NOTSENT_LOWAT` 16 KiB on both); loopback downloads kept their rate
    and CPU within the noise.

## 10. Coalesced WINDOW_UPDATE frames

- `codec/framed_read.rs` (`coalesce_window_updates`): after the codec
  returns a WINDOW_UPDATE, the complete WINDOW_UPDATE frames already in the
  read buffer are added up, per stream, into it and at most one other
  stream's update (returned next). A third stream, any other frame, a zero
  increment (still a PROTOCOL_ERROR through the normal path) or a sum above
  2^31-1 ends the run. Increments add up and nothing is written between
  frames of one read, so the peer cannot tell this from frame-by-frame
  processing.
- Why: Go's x/net client sends a stream and a connection WINDOW_UPDATE for
  every ~8 KiB of response body it reads, about 214k frames per GB of an
  XHTTP h2 download, and each cost a full trip through the connection loop
  (two stream locks, a stream lookup, a `BytesMut` split): about 1000
  instructions. Frames reaching the connection per GB: 175-223k -> 22-45k
  (Go client, loopback). In-memory, 8 buffered update pairs per read:
  2.8k -> 0.8k instructions per pair. Tests:
  `buffered_window_updates_all_count_and_a_zero_one_still_fails` (workspace),
  `codec::framed_read::window_update_tests` (this crate).

## 11. DATA frame budget grows with open streams

- `proto/streams/counts.rs` (`Budget`, `record_data_frame`), `proto/mod.rs`
  (`DATA_FRAME_BUDGET_PER_STREAM`): upstream's budget for buffered small
  (< 256 B) DATA frames is per connection (half the connection window, at
  least 100 frames), and running out sends GOAWAY ENHANCE_YOUR_CALM
  `too_many_data_frames`. Each open stream now adds four frames to it.
- Why: a Go client opening ~100 gRPC streams at once sends a 33- and an
  8-byte message on each, which wait in h2 until the server accepts the
  streams; that tripped the budget and killed every stream on the
  connection (4 of 9 runs of 200 bursting streams). Go has no such limit.
  At most 1024 open streams count (`DATA_FRAME_BUDGET_STREAMS_MAX`), so a
  connection without MAX_CONCURRENT_STREAMS (the gRPC server) cannot grow
  the budget without bound. A flood on few streams is bounded as before. Tests:
  `a_burst_of_small_first_messages_on_new_streams_is_not_a_flood` (workspace),
  `proto::streams::counts::tests::open_streams_may_each_buffer_small_first_messages`
  (this crate). The upstream automatic budget also follows runtime
  connection-window changes. `resizing_auto_budget_preserves_per_stream_allowance_and_charges`
  checks that resizing keeps both our stream allowance and upstream's
  outstanding-charge accounting.

## 12. Request pseudo-header order

- `frame/headers.rs` (`PseudoHeaderOrder`, `Iter`), `hpack/encoder.rs`
  (`pseudo_header_order`), `codec/mod.rs` and `codec/framed_write.rs`
  (`set_pseudo_header_order`), `client.rs`
  (`Builder::pseudo_header_order`, re-export): the connection's HPACK
  encoder writes `:method`, `:scheme`, `:authority` and `:path` in the
  chosen order, `:protocol` after them. Upstream's order was
  `:method :scheme :authority :path`.
- Why: the order is a request fingerprint, and each Go client has its own.
  The default, `GoHttp`, is x/net/http2's and net/http's
  (`httpcommon.EncodeHeaders`: `:authority :method :path :scheme`), which
  XHTTP (through hyper), DoH, ECH DoH, h2mux, the REALITY spider and the
  HTTP outbound copy. gRPC sets `GrpcGo` (grpc-go `createHeaderFields`:
  `:method :scheme :path :authority`) and MASQUE `XrayMasque` (Xray's own
  `transport/internet/masque/http2.go` writer: `:method :authority :scheme
  :path`). Tests: xray-grpc `vendor_patches::pseudo_header_order_follows_the_go_client`
  and `outbound_header_inspection::pseudo_headers_go_out_in_grpc_go_order`.

## 13. A `host` field is sent as `:authority`

- `ext.rs` (`HostAsAuthority`), `proto/streams/streams.rs` (`send_request`):
  on a request with the `HostAsAuthority` extension, the `host` field
  replaces the URI's authority (so `:authority`) and is not sent as a field;
  one that is not a valid authority fails the request.
- Why: Go's http2 Transport writes `req.Host` as `:authority` and never a
  `host` field. hyper passes `host` through, so the Hysteria `proxy`
  masquerade, which sets the client's host as Go's `ReverseProxy` does, sent
  the upstream's authority plus a second host. Opt-in, so raw h2 clients
  (the gRPC server tests) still send `host` fields. Test:
  xray-transport-hysteria `masquerade_https_upstream`.

## 14. Connection credit on receipt (gRPC, XHTTP client)

- `proto/streams/recv.rs` (`recv_data`, `release_capacity`,
  `release_closed_capacity`, `clear_recv_buffer`), `proto/streams/mod.rs`,
  `proto/streams/stream.rs` (`conn_owed`), `proto/streams/flow_control.rs`
  (`check_short`), `proto/connection.rs`,
  `client.rs`/`server.rs` (`Builder::connection_window_on_receive`,
  client `Builder::connection_window_on_receive_up_to`,
  `Builder::receive_gauge`), `lib.rs`
  (`with_connection_window_on_receive_up_to`, `ReceiveGauge`,
  `with_receive_gauge`, for hyper): with it,
  `recv_data` returns the connection part of a DATA frame's credit as soon
  as it is accepted, and releasing (or dropping) the data returns only the
  stream part. Each stream is still bounded by its own window. With a
  limit, a frame gets its connection credit on receipt only while the
  streams hold no more than the limit unread, counting it; past it the
  stream owes the connection that frame's credit (`conn_owed`), paid as its
  data is released, so the connection holds at most the limit plus its
  window unread. While streams owe the connection credit, a browser's
  receive rule (section 23) sends it once more of it is unclaimed than the
  peer has left (`FlowControl::check_short`), as DATA comes and as it is
  read: Chromium's rule waits for half the full window, and what streams
  owe takes from the window the peer gets, so credit short of that rule
  would never go. That holds past the limit and after it too, as streams
  that went free the unread count but not what the others owe.
  A `ReceiveGauge` shows the application what the streams hold unread, so
  a pool can keep new requests off a connection past its limit. Off by default; `xray_grpc` enables it (no limit) on its
  client and server, the XHTTP server with `h2Flow` (no limit, beside
  section 24), the XHTTP client with its connection window as the limit
  (with `h2Flow`, section 24's budget), browser receive rules or not.
- Why: upstream returns connection credit only when the application reads,
  and gRPC's connection window equals its stream window. One tunnel whose
  reader stalls (a frozen Android app, a paused player, a slow upload
  target) held the whole connection window, so every other tunnel on the
  h2 connection stopped until it read again or connIdle closed it
  (audit 12 carriers-1). grpc-go sends connection WINDOW_UPDATEs on receipt
  (`http2_client.go` / `http2_server.go` `handleData`) for the same reason.
  WINDOW_UPDATE frames per GB (256 MiB loopback transfers on one tunnel,
  BDP on, 5 runs each, medians; the BDP ramp makes single runs vary 10x):
  download 676 -> 444 connection updates, upload 1160 -> 1408; about one
  connection update per stream update either way. Tests: xray-grpc
  `vendor_patches::connection_credit_returns_on_receipt_while_the_stream_window_holds`
  and `stalled_tunnel_isolation`.
- Why the limit: the XHTTP client keeps a 16 MiB connection window (Go's is
  1 GiB) to bound what a server can make it buffer, and a browser credits
  the connection as it reads (Chromium; Firefox counts received bytes).
  Four stopped 4 MiB tunnels, three stopped Chrome ones or one stopped
  Firefox one held the whole window and stalled every other tunnel on the
  connection. Unbounded, gRPC's way, the client would buffer every
  stream's window. Tests: xray-grpc
  `vendor_patches::connection_credit_on_receipt_stops_at_the_unread_limit`,
  `flow_control::browser_tests::past_the_limit_credit_goes_once_more_than_the_peer_has_left`,
  xray-xhttp `browser_receive_tests::a_download_goes_on_past_stopped_readers`
  (stopped tunnels that read nothing and ones that read a megabyte each).

## 15. Go's HPACK encoding choices

- `hpack/encoder.rs` (rewritten; `hpack/table.rs` and `Header::value_eq` /
  `skip_value_index` deleted), `hpack/huffman/mod.rs` (`code_length`):
  the encoder makes the choices of Go's `golang.org/x/net/http2/hpack`
  `Encoder`, which every Go peer Xray copies uses (x/net clients and
  servers, grpc-go):
  - a field in a table with its value is indexed (static table first,
    then the newest dynamic entry);
  - otherwise its name comes from the static table, the highest index with
    that name (`:method` 3, `:path` 5, `:scheme` 7, `:status` 14), else
    from the newest dynamic entry; upstream used the lowest static index;
  - every field that fits the table (32 + name + value <= its size) is
    added; upstream skipped `:path`, `content-length`, `cookie` and others
    (nghttp2's list) and fields above 3/4 of the table;
  - a string is Huffman coded only when that is shorter; upstream always
    Huffman-coded;
  - a peer's SETTINGS_HEADER_TABLE_SIZE always queues a size update at the
    next block (capped at 4096, preceded by the smallest size set since,
    if smaller), like `SetMaxDynamicTableSize`; upstream sent one only when
    the capped size changed;
  - sensitive values are never-indexed literals in both.
- Why: the header block bytes are on the wire; every h2 peer ferrum stands
  in for encodes them like this. Before, a CONNECT (h2mux, the HTTP
  outbound), any `:status` other than the seven static ones, every XHTTP
  path and every value whose Huffman code is not shorter differed. MASQUE
  (Xray's `masque/http2.go` writes with x/net's encoder) matches too; the
  REALITY spider browses like Chrome, whose encoder is not Go's
  (docs/deviations.md).
- Tests: xray-grpc `vendor_patches::{client,server}_hpack_matches_go_x_net`
  decode the blocks h2 sends (48 requests at four peer table sizes, 40
  responses) with Go's decoder and compare them byte for byte with what
  Go's encoder writes for the same fields; `hpack::encoder::test` (this
  crate) holds a few Go-derived vectors.

## 16. Peer-sized DATA frames (H2MUX)

- `client.rs`, `server.rs` (`Builder::peer_sized_data_frames`),
  `proto/connection.rs`, `proto/streams/{mod,prioritize}.rs`: a connection
  built with it sizes DATA frames by the peer's `SETTINGS_MAX_FRAME_SIZE`
  alone, as upstream and Go's x/net do, instead of section 8's one TLS
  record. Off by default; `xray_mux`'s H2MUX client and server (and the
  HTTP outbound, through `xray_mux::h2mux::go_client`) turn it on.
- Why: an H2MUX peer is a Go x/net or sing-box server advertising 1 MiB
  frames, or a Go client advertising 16384. Section 8's 16375-byte frames
  cost the peer one frame per 16 KiB: a sing-box server took 8 uploads
  from ferrum at 17.8 Gbit/s and 32 KiB frames at 35.1 (ferrum's client
  14.4 -> 9.8 core-%/Gbit/s); the Go fork server's cost for 64 uploads
  24.6 -> 22.7 (loopback, 2026-10-26). A Go client gets 16384-byte frames,
  as from x/net's server, not 16375.
- Test: `xray_mux::h2mux::tests::data_frames_fill_the_peers_frame_size`.

## 17. A reset-only stream handle (gRPC server)

- `server.rs`: `SendResponse::reset_handle` returns a `ResetHandle` that
  can only `send_reset` the stream (a clone of its stream ref).
- Why: grpc-go writes a response's HEADERS with its first message (or a
  trailers-only response), so the gRPC tunnel keeps the `SendResponse`
  until then, while the listener's `grpc-timeout` deadline must still be
  able to cancel the stream.
- Test: `xray_grpc::stream` server head tests.

## 19. The client preface shares its write with SETTINGS

- `client.rs` (`handshake2`, `PREFACE`; upstream's `bind_connection` is
  gone), `codec/mod.rs` and `codec/framed_write.rs` (`buffer_preface`): the
  24-byte preface goes into the write buffer ahead of the initial SETTINGS
  instead of a `write_all` of its own.
- Why: our TLS stream seals a record per write, so the lone preface left a
  41-byte record (24 + 17) right after the handshake that neither Chrome nor
  Go's x/net send (both write the preface, SETTINGS and WINDOW_UPDATE in one
  flush): a stable marker of an XHTTP/gRPC client. An I/O error now shows on
  the first poll of `Connection`, not in `handshake`.
- Test: `xray_transport::h2::tests::the_preface_shares_its_write_with_settings`.

## 20. A browser's receive credit (REALITY browser mode)

- `lib.rs` (`Refresh`, `with_browser_window_updates`),
  `proto/streams/flow_control.rs` (`unclaimed_capacity(refresh, in_flight)`),
  `proto/streams/recv.rs`, and the config fields of §6, which now carry a
  `Refresh` instead of a bool (`Builder::eager_window_updates` unchanged).
- With it, WINDOW_UPDATE was sent once a share of the full window (what is
  available plus what was received and not yet released) was unclaimed:
  half for Chrome, a third for Firefox, where upstream takes half of what
  the window has left (a reader that lags the connection leaves the
  window nearly used, and then nearly every DATA frame it reads is
  credited). Section 23 replaces the share and its
  `with_browser_window_updates` with each browser's own rules; the
  `Refresh` plumbing stays. Its test is section 23's.

## 21. A response's first header block, as the encoder writes it

- `lib.rs` (`first_response_block`), `frame/headers.rs`
  (`Headers::header_block`): the HPACK block a server writes for the first
  response on a connection, `:status` and the fields in their order, with
  its encoder's table at the size the peer's SETTINGS set, if any.
- Why: XHTTP's mode browser pads its responses' HEADERS to the length of
  the target's with an `Etag`; the length comes from the encoder that
  writes them (without indexing a static name past 15 takes a byte more,
  and a table of 0 adds its size update), not from a formula of its own.
- Test: `xray_xhttp::bursts::tests::the_filler_reaches_the_targets_length_on_the_wire`
  (the block against the server's HEADERS on the wire, at peer tables of
  none, 0 and 65536).

## 22. A server's greeting as nginx's and x/net's

- `server.rs` (`Builder::max_header_list_size_unadvertised`): the codec
  enforces the limit from the handshake on, and the server's SETTINGS
  carries no `SETTINGS_MAX_HEADER_LIST_SIZE`.
- `server.rs` (`handshake2`, `startup_window_update`),
  `proto/connection.rs`, `proto/streams/{streams,recv}.rs`
  (`connection_window_update_sent`): with `initial_connection_window_size`
  the connection's WINDOW_UPDATE goes in the first write, after SETTINGS,
  and the receive window counts it as sent. Upstream sent it on the
  connection's first poll, after the ack of a client SETTINGS already read.
- Why: nginx and x/net write SETTINGS and the connection's WINDOW_UPDATE
  before they read the client's preface; nginx's SETTINGS carries
  MAX_CONCURRENT_STREAMS, INITIAL_WINDOW_SIZE and MAX_FRAME_SIZE alone. The
  XHTTP server over plain TLS answers with nginx's greeting and still bounds
  a request's headers by `maxHeaderBytes`.
- Test: `xray_xhttp::listener::tests::plain_tls_h2_greets_as_nginx`.
## 23. A browser's SETTINGS, stream raise and credit rules (REALITY browser mode)

- `lib.rs` (`BrowserCredit`, `BrowserReceive`, `with_browser_receive`,
  which replaces section 20's `with_browser_window_updates`; `Refresh`'s
  `Target(share)` becomes `Chrome` and `Firefox`),
  `proto/streams/flow_control.rs` (`check_due`, `grant`, `credited`,
  `begin`), `proto/streams/recv.rs`, `proto/streams/stream.rs`,
  `proto/streams/streams.rs` (the raise after HEADERS),
  `proto/streams/send.rs` (`queue_after_headers`), the configs'
  `stream_boost`, `client.rs` (SETTINGS with the browser's
  MAX_HEADER_LIST_SIZE or none, the builder's limit still enforced: a
  peer's larger header list, such as a Go server's long `xPaddingBytes`,
  is read as x/net reads it).
- What the browsers do, from their sources (Chromium 157 `4b3d0dab`,
  `net/spdy/spdy_session.cc` and `spdy_stream.cc`
  `IncreaseRecvWindowSize`; Firefox 160 `2887d9de`,
  `netwerk/protocol/http/Http2Session.cpp` `UpdateLocalStreamWindow`,
  `UpdateLocalSessionWindow`, `UpdateLocalRwin`, `SendHello`, and
  `Http2StreamBase.cpp` `AdjustInitialWindow`):
  - Chromium credits a stream and the connection, each as a read
    releases data, once more than half of its full window is unclaimed,
    or any of it once 5 s passed since its last WINDOW_UPDATE (its
    stream's clock starts when the stream does). No timer sends anything
    to a connection nothing is read from. A stream whose end came gets
    no credit.
  - Firefox credits once 4 MiB are unclaimed or the window the peer has
    left is 96 KiB or less, and writes a stream's WINDOW_UPDATE before the
    connection's, in one flush. Its SETTINGS give every stream its push
    allowance (128 KiB); each stream it opens is raised to its pull
    allowance (12 MiB) by a WINDOW_UPDATE that follows its HEADERS in
    the same write. It sends no MAX_HEADER_LIST_SIZE.
- Here: the rule is weighed as a read releases credit, and credit found
  due stays due until a WINDOW_UPDATE takes it. A target window raised on
  purpose (the connection's at the start) is due under every rule.
  Firefox weighs its rule as DATA comes, counting what its consumer
  took, the frame that came included when the consumer keeps up; a read
  of that frame here sends the same credit. Where its consumer lags,
  Firefox credits each delivery below the emergency threshold, as a read
  here does. Its connection credit counts received bytes, read or not;
  here, for both browsers, received ones while the streams hold no more
  than the connection window unread and read ones past it (section 14),
  so stalled readers hold at most two connection windows.
- Test: `xray_xhttp::client::browser_receive_tests` (each browser's
  SETTINGS, connection window, Firefox's raise right after HEADERS on
  two streams, Chromium's credit past half a window and after 5 s on
  paused time, Firefox's at 4 MiB and below 96 KiB with `h2Params`
  windows, the stream's credit before the connection's) and
  `proto::streams::flow_control::browser_tests` (each threshold at its
  edge, due credit kept until it goes, upstream's and x/net's rules
  unchanged).

## 24. Receive window autotune (gRPC, XHTTP `h2Flow`; replaces section 18)

- `lib.rs` (`ReceiveAutotune`, `GrowthBudget`, `with_receive_autotune` for
  hyper), `client.rs`/`server.rs` (`Builder::receive_autotune`),
  `proto/streams/autotune.rs` (new), `proto/streams/recv.rs`
  (`tune_stream_window`, `grow_connection_window`, the return in
  `clear_recv_buffer`), `proto/streams/stream.rs` (`recv_growth`,
  `recv_shrink`, `recv_model`), `proto/ping_pong.rs` (`send_rtt_probe`,
  the drain probe), `proto/settings.rs` and `proto/connection.rs` (the RTT
  samples), `recv.rs` and `prioritize.rs` (credit and the send cap held
  for the drain probe), `proto/streams/flow_control.rs`
  (`batched_threshold`, `unclaimed_connection`) and `lib.rs`
  (`Refresh::Batched`, the credit cadence).
- What: each stream's receive window starts at the initial window (65,535
  unless SETTINGS say otherwise) and only a WINDOW_UPDATE on that stream
  ever changes it; SETTINGS never change. Per stream, from its first DATA,
  rounds of at least one minimum round trip each measure what the reader
  released (bytes over the round's length; a round that follows one of at
  least two minimum round trips, a gap in which the reader got nothing,
  counts that one's bytes and length too, so what a stall held back and
  then hands over at once is not taken for the path's rate); the window is
  the highest of
  the last six rounds' rates times the minimum round trip, times 4 while
  that rate still rises (by a quarter within three rounds) and 9/8 once it
  has not (1 in the soft spell below), plus the most credit the stream held back by its own refresh
  rule in the last round (so a rule that coalesces credit, upstream's half
  of the window left, does not starve the path), never below 32 KiB (or
  the initial window, if smaller). Growth above the initial window is
  taken from the budget (up to `max_window`); a window above its target is
  brought down by withholding credit the reader releases, which goes back
  to the budget above the initial window and stays the stream's own below
  it, given back as the target rises. A reader that is slow or stops
  never grows (a stopped one ends no round), and a slow one's window falls
  to its rate's, at least 32 KiB, as its fast rounds age out. Closed receive halves
  and dropped readers return the rest, and a dropped connection returns
  what its streams held. The connection window is four times the
  connection's rate (credit as it arrives with section 14) times the
  minimum round trip, only ever raised, up to `max_window` plus the
  budget's size.
- RTT: the least sample, at least 1 ms; it falls with any lower sample and
  rises only by a drain probe. Samples: the ACK of our SETTINGS (timed from
  the handshake's write) and a PING with grpc-go's BDP payload
  (`2 4 16 16 9 14 7 7`), sent at most once a second and only after DATA
  arrived (or, with section 25's cap, went out) since the last probe's ACK,
  so a grpc-go server, whose own DATA resets its strikes, never counts it
  toward `too_many_pings`. Until a sample exists nothing grows.
- Drain probe (BBR's ProbeRTT): once no sample came within an eighth of the
  least for 10 s, a soft spell of 3 s sizes every steady window at gain 1,
  one round trip of its rate, which drains what the 9/8 queued; a sample
  within an eighth of the least in it confirms the least and ends it. If
  none came, the next probe PING holds every WINDOW_UPDATE (and section
  25's sends) until its ACK, then sends a second PING at once and holds
  until that one's ACK. The probe goes only if, since the least was last
  confirmed, a steady window was sized above 32 KiB (or a capped stream
  with a steady credit rate met its cap, section 25; a cap that fell does
  not wait the 13 s): a connection whose
  windows no round trip sized (an idle one, a slow reader's, a 2 Mbit/s
  upload at 80 ms, whose window stays at 32 KiB) has nothing a stale least
  could shrink, and a probe there would only stall it. By the first ACK the peer has sent what it
  was credited, so nothing of this connection's queues ahead of the second,
  whose time replaces the least sample. A path whose round trip rose (a
  route change, a handover) is followed within about 10 s; before, the
  least sample stood, the windows sized for it shrank the rate they were
  measured from round by round, and a download on a 20 ms path that went
  to 100 ms ran at 28 % of the link, the cap's at 41 %. A bulk transfer's
  samples carry the queue its own windows allow, so a minimum that expires
  on a timer instead takes that queue in at every expiry: with 150 s
  buckets a 20 min download at 8 Mbit/s and 200 ms stood behind 900 ms of
  queue, here 81 ms. The probe stalls the connection for about two round
  trips each 13 s of bulk transfer (1024 bytes/ms at 200 ms: 96 % of the
  link).
- Credit cadence (`Refresh::Batched`): a server that would credit as x/net
  does (every 4 KiB read) or at half the window, with autotune, credits a
  stream once 8 KiB or a twelfth of its window (what is unread counted in)
  is read, or the rest of a smaller window, and the connection in the same
  write as any stream credit, alone only once 32 KiB or a twelfth of its
  window is unclaimed. A Go client ACKs every segment that carries no data
  of its own: per 4 KiB a stream and a connection WINDOW_UPDATE, written
  apart, took 106-155 pure ACKs a second of a 2 Mbit/s uplink beside an
  upload; written together, 4. A client keeps its own cadence.
- PING payload and gate: `ReceiveAutotune::rtt_ping_payload` sends another
  payload than grpc-go's, `ReceiveAutotune::rtt_ping_after` sends none
  while its flag is false. XHTTP with `h2Flow` gives each connection a
  random payload (grpc-go's would mark an XHTTP peer as gRPC), and its
  server sends none before a request passed the XHTTP handler's checks, so
  a client that never gets that far (a prober over plain TLS) sees no PING
  from it.
- Budget: `GrowthBudget::new(bytes)`, an `Arc`; one per connection, or one
  clone shared by many connections for a limit across a process (iOS).
  Unread data on a connection stays below (open streams x initial window)
  + budget.
- Why: grpc-go's BDP estimator, which the gRPC transport copied, raises
  every stream's window by SETTINGS INITIAL_WINDOW_SIZE from one connection
  estimate, so stalled streams got up to 16 MiB each and a server held
  streams x 16 MiB for a client with slow targets; its RTT is a smoothed
  PING time that grows with the queue it measures, so windows grew with the
  queue, up to 16 MiB. Section 18 bounded growth by a pool on iOS only, and
  grew any reader that released credit, a slow one too. The rule before
  this one doubled a window whenever a whole window was read within two
  least round trips (Linux DRS, Chromium QUIC), which settles at two to
  four times the path's bandwidth-delay product: a Go client uploading at
  2 Mbit/s and 300 ms kept 1-3 round trips queued in its socket, and an
  echo beside the upload took 980 ms one way instead of the 223 ms of the
  fork's former governor. The window here is BBR's model, from the
  receiving side: the path's delivery rate times its least round trip, with
  BBR's start-up gain (its 2/ln 2 becomes 4: a window raised now carries
  its data a round later) and a steady gain of 9/8, so the sender's queue
  stays within an eighth of a round trip (with BBR's 1.25 an echo beside a
  Go client's 10 Mbit/s upload at 100 ms took 131 ms, the fork's governor
  122, this 120, at the same rate). Held at the initial window, a Go
  client uploading at 1.5 Mbit/s of a 2 Mbit/s uplink at 80 ms, beside a
  download of the same connection, kept its 64 KiB queued in its socket,
  about 300 ms; the download's ACKs, about 730 a second, then overflowed
  the uplink's 100-packet queue behind it, and the client's retransmits
  stalled the uplink for up to 0.6 s at a time. Those stalls handed the
  server about 100 KB at once, which one round took for a rate several
  times the link's, and the window grew to 195 KB until the gap rule.
  With both, an echo beside the transfers took 90-130 ms up instead of
  230 (`h2_slow_client.py` L2 S3, ferrum's PR #185).
- Measured (`autotune_tests`, simulated 64 KiB/ms link, 20 ms RTT, paused
  time, upstream's half-window credit): one download reaches 32 MiB within
  1.25 times its link time, its window under twice the bandwidth-delay
  product at the end and a PING behind it under two round trips; eight
  parallel downloads fill the link; a stalled and a slow reader take
  nothing from the budget; 40 server streams, 4 of which read 4 MiB first,
  hold no more than 40 initial windows plus a 1 MiB budget; a download at
  16 KiB/ms whose round trip goes from 20 to 100 ms carries the link again
  within 15 s; a 20 min download at 1 KiB/ms and 200 ms keeps its queue
  under half a round trip and 90 % of the link.
- Tests: `proto::streams::autotune::tests` (the rules at their edges, a
  window below the initial one down to 32 KiB, a burst after a gap, the
  soft spell and a sample that ends it, a probe only after a steady window
  or a capped stream since the least was confirmed),
  `flow_control::browser_tests::batched_credit_goes_at_8_kib_a_twelfth_or_the_rest_and_the_connection_beside_or_at_32_kib`,
  `autotune_tests` (the above, shared budgets returned on drop, no
  SETTINGS, PING rate, the PING's payload and gate, the round trip step,
  the long download, an eager server's credit of 8 KiB or more with the
  connection's beside it), xray-xhttp
  `listener::tests::an_h2_flow_server_pings_only_after_an_accepted_request`,
  xray-grpc `receive_autotune` (64 stalled tunnels
  on the gRPC server hold at most 64 initial windows and the 16 MiB budget),
  `round2_runtime::default_windows_grow_by_stream_window_updates_never_by_settings`,
  `outbound::tests::spent_shared_growth_never_delays_opens_and_lent_growth_returns`.

## 25. Send cap per stream (XHTTP `h2Flow` behind REALITY)

- `server.rs` (`Builder::send_cap`), `proto/streams/autotune.rs`
  (`SendCap`, its growth budget), `proto/streams/prioritize.rs` (`try_assign_capacity`,
  `pop_frame`, `credited`, `uncap_overdue_streams`, `reclaim_all_capacity`,
  `rtt_probed`),
  `proto/streams/streams.rs` (`recv_window_update`),
  `proto/streams/send.rs` (`apply_remote_settings`),
  `proto/streams/stream.rs` (`send_unacked`, `send_cap`, `send_growth`,
  `send_model`, `send_paid`, `send_limited`, `send_reader`,
  `send_credited`, `send_credit_deadline`), `proto/connection.rs`
  (`poll_credit_deadline`).
- What: a stream's DATA the client has not credited (sent less the stream
  WINDOW_UPDATEs, a signed count: credit past what was sent lets as much
  more go; a SETTINGS_INITIAL_WINDOW_SIZE increase opens the window but is
  no credit) stays within the stream's cap as well
  as the client's window. The cap starts at `floor` and follows section
  24's model on the sending side: rounds of at least a minimum round trip
  (section 24's samples and drain probe; its RTT PING goes out after DATA
  was sent too, so a download-only connection is sampled, and a cap without
  `receive_autotune` sends it with grpc-go's payload) measure the stream's
  own credit, and the cap is
  twice the highest of the last six rounds' rates times the round trip
  (BBR's congestion window gain), never below `floor`. Where the credit
  comes back later than that explains (a client whose WINDOW_UPDATEs
  queue behind its own upload on a slow uplink: 20/2 Mbit/s at 80 ms,
  the credit loop is three round trips), a round the cap held the stream
  back doubles it, while the credit rate still rises (by a quarter since
  the cap last rose, before it has stopped rising for three rounds) and
  the loop is within eight least round trips. The cap falls back to the
  model when the credit rate drops below half of the highest since the cap
  last fell, however the cap rose: a reader that was fast only while a
  socket buffer behind it filled keeps no large cap. A longer round trip
  halves the rate too, so a cap that fell sends the drain probe at once,
  unless a sample near the least comes first or came within a second. A
  stream whose reader stops keeps what it was sent, no more than its cap.
- Who is capped: RFC 9113 (section 5.2.1) lets the receiver choose when to
  credit, and until it does, a reader that credits late looks like one that
  stopped. x/net credits every 4 KiB read; Chromium past half the window,
  nghttp2 at half, upstream h2 and hyper once a third of it is read, .NET
  every eighth of it, which is 512 KiB of a 4 MiB window. So the cap holds
  only a stream whose own credits show a step that fits in it (`Reader`,
  `shows_early`): at most `floor`, at most an eighth of the window the
  stream has left, and within a second of the stream's last credit. Late
  readers credit as little too, but only once their window is almost used up
  (upstream h2, half of what is left), 5 s after the last credit (Chromium,
  whatever was read), once as a stream begins (Chromium's 16 KiB), or by the
  smaller window before a larger SETTINGS_INITIAL_WINDOW_SIZE (hyper's
  adaptive one). Once one stream showed it, the connection's others need one
  credit of at most `floor`.
- Before that a stream may have out half the client's initial window and a
  frame (`floor` where that is more), or `floor` once another stream of the
  connection showed small steps. One that has all of it out and gets no
  credit for two least round trips and 500 ms (`poll_credit_deadline`, one
  timer per connection and at most one deadline per stream) gets the window
  the client opened, and so does one whose client credits more than `floor`
  at once; the connection's later streams then start with it. No reader is held for good, whatever it reads
  before it credits, unless one stream first credits in small steps and then
  stops doing so for `floor` bytes: that is what a stopped reader looks like.
- Growth budget: with `send_cap(floor, Some(growth))` the capped streams of a
  connection have no more than a `floor` each and `growth` together out.
  What a stream has out (sent and not credited, or assigned to be sent) past
  its floor counts, no more and no less (`count_out` wherever that changes),
  until it is credited, the frame with the stream's END_STREAM is written
  (the last fragment of a split DATA, or trailers) or the stream is reset;
  also what it was sent before it was capped, and what uncapped streams have
  out. Nothing is reserved: a stream that is idle or gave its capacity back
  takes nothing. A stream never waits for the budget: its floor is enough to
  be credited. Without `growth` a cap grows as far as its credit rate takes
  it (8 downloads read at 64 KiB/ms and then stopped held 18 MiB; with a
  256 KiB budget 2.25 MiB).
- The limit: a stream that is not capped holds what the client's own windows
  let it. That is a client that credits late, and a stream nobody read a
  byte of.
- Why: x/net gives every stream a 4 MiB window; 128 downloads whose app
  stopped reading held 544 MiB in a stock Go client (iOS Network
  Extensions die at about 50 MB) once the fork's governor, which bounded
  them with a shared budget and guesses at which readers were alive, was
  gone. With a 256 KiB floor the client grew by 92 MiB (the fork's
  governor 85, Go's 47); a download beside a 2 Mbit/s upload kept its
  16.5 Mbit/s of 20 (7.3 without the doubling).
- Tests: `autotune_tests` (stopped and crawling readers hold the floor, a
  capped download grows its cap to fill the link, one whose credit queues
  behind an upload takes 1.25 s for 8 MiB of 0.5 s link time (2.3 s at the
  floor), an autotuned reader that
  withholds credit never stalls, readers that credit after 1 byte to a
  whole window of 1, 4 and 8 MiB never stall, with a budget or without, nor
  do four of one connection that credit after 16 KiB, 512 KiB, half a window
  and a whole one beside four nobody reads, nor upstream h2's own credit
  once its window ran dry, late-crediting downloads share the link whatever
  the budget, a Chromium stream that trickles and then downloads and a
  client raising its initial window as it reads go on, an idle stream takes
  nothing of the budget, readers that never credit hold the window they opened, ones
  that stop after their first credits their floors and the budget, a window
  opened with the request and a larger initial window are no credit, a capped
  download
  carries the link again within 15 s of its round trip going from 20 to
  100 ms, within 5 s with the probe a fallen cap
  sends, a reader that slows down holds its floor, stopped downloads hold their floors and the growth budget, and a
  download that ended or was cancelled gives its growth to the next),
  xray-xhttp
  `listener::tests::an_h2_flow_server_behind_reality_caps_what_stopped_downloads_hold`
  and `a_client_crediting_at_half_its_window_downloads_from_a_capped_server`.

## 26. A PRIORITY block on request HEADERS (Chrome)

- `client.rs` (`Builder::headers_priority(exclusive, dependency, weight)`),
  `codec/mod.rs` and `codec/framed_write.rs` (`set_headers_priority`),
  `hpack/encoder.rs` (`headers_priority`), `frame/headers.rs`
  (`Headers::encode`): with it, every HEADERS frame carrying a request
  (`:method` set; not trailers, not responses) gets the PRIORITY flag and
  the 5-byte stream dependency (RFC 9113 6.2). Off by default. The decoder
  already accepted the flag.
- Why: Chrome 157 still sends `flags 0x25` (END_STREAM | END_HEADERS |
  PRIORITY) with an exclusive dependency on stream 0 and weight 256 on its
  request HEADERS; a client without it does not look like Chrome. Go's
  x/net never sends it.

## Build manifest

`Cargo.toml` adds tokio's `time` feature (section 7) and tokio's `test-util`
to the dev-dependencies (the unit tests' paused clock).

The upstream `clear_recv_buffer_caps_capacity_before_overflow` unit test now
unlinks/removes its synthetic stream after its assertions, so it also passes
with `unstable` (which enables the store's leak assertion). No runtime
cleanup assertion is weakened.
