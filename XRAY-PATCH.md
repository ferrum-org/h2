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
upstream's new `FrameDecoder` owns only frame decoding. Upstream's
protocol validation, shutdown/stream accounting fixes, reduced send-buffer
locking and HPACK Huffman optimizations are retained.

ferrum's CI does not run this crate's tests; run them here with
`cargo test -p h2 --lib --features unstable` (ferrum enables `unstable`).
Upstream's integration tests are run with `cd tests/h2-tests && cargo test
--no-fail-fast`, in a `CARGO_TARGET_DIR` no other h2 checkout shares. 28 of
the 223 expect other bytes than upstream's: 16375-byte DATA frames (section
8), three DATA frames already buffered when a blocked stream is reset
(section 9), and the header blocks of sections 12 and 15.
Each section's regression test in ferrum is in `crates/transport/grpc/tests/h2/vendor_patches.rs`
(sections 1 ping observer, 4, 6, 7, 8, 10, 11, 14, 15; its module doc lists
the rest), `xray_grpc::control` (1, `cancelled_ping_ignores_late_ack_payload`),
`crates/transport/grpc/tests/h2/round2_runtime.rs` (2, 3, 5),
`resource_lifecycle.rs` (3, server GOAWAY), `xray_grpc::owned::tests` (9),
`xray_mux::h2mux::tests` (16) and `stream_window_pool.rs` (18).

## 1. Payload PINGs, cancellation and a PING observer (gRPC keepalive/BDP)

grpc-go runs keepalive and BDP probes on one connection; Xray's `control.rs`
does the same, so it must tell its probes apart and drop a lost one.

- `share.rs`: `Ping` carries a payload; `Ping::with_payload([u8; 8])`;
  `PingPong::send_ping` sends it; `PingPong::cancel_ping` forgets a pending
  probe. `Ping::opaque()` keeps the upstream `USER` payload.
- `proto/ping_pong.rs`: `UserPingsInner` stores the payload behind a mutex
  taken only when a user probe is sent, ACKed or cancelled; the empty-PING
  check on the DATA path stays a single atomic load. An ACK completes a probe
  only if its payload matches, so a late ACK of a cancelled probe is ignored.
  The connection waker is registered before the state check, so a
  cancel/send race cannot lose a wakeup. `PingPong` gets a hand-written
  `Debug` because it now holds the observer closure.
- `proto/ping_pong.rs`, `proto/connection.rs`, `server.rs`
  (`set_ping_observer`, `unstable`): calls an observer for each received
  non-ACK PING, after the preceding frames updated stream state, with the
  protocol-active stream count and whether HEADERS or DATA were sent since
  the last PING. The listener uses it for grpc-go's
  `too_many_pings` policy (2 h with no streams, 5 min with streams).

- `client.rs` (`Connection::received_go_away`): the reason and debug data of
  the GOAWAY the peer sent, readable while the open streams still drain: the
  gRPC client slows its keepalive on `too_many_pings`.
- `proto/connection.rs`: a server's first frame must be SETTINGS, else
  GOAWAY (PROTOCOL_ERROR), as RFC 9113 3.4 asks. Not with `as_nginx`: nginx
  does not insist.

- `codec/framed_read.rs`: a PRIORITY, RST_STREAM, SETTINGS, PING, GOAWAY or
  WINDOW_UPDATE of a wrong length is FRAME_SIZE_ERROR (RFC 9113 6), not
  PROTOCOL_ERROR.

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

## 6. Eager receive credit (XHTTP flow governor)

- `proto/streams/flow_control.rs` (`unclaimed_capacity`, its `Refresh::Eager`
  since §20),
  `proto/streams/recv.rs`, `proto/streams/mod.rs`, `proto/connection.rs`,
  `proto/streams/counts.rs` (test config), `client.rs`/`server.rs`
  (`Builder::eager_window_updates`), `lib.rs` (`with_eager_window_updates`
  thread-local default for stacks such as hyper that build h2 themselves).
- With it, WINDOW_UPDATE is sent once 4 KiB (x/net's `inflowMinRefresh`) or
  the rest of the window is unclaimed, like Go's x/net `inflow.add`, instead
  of at half the window. The XHTTP flow governor shows the peer a smaller
  window and forwards credit as the reader consumes, so half-window batching
  stalls a governed upload. Off by default.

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
  of 16384 bytes and hold the rest (< 16 KiB) as `Bytes` behind the write
  buffer; otherwise hold the whole payload. A payload under 1 KiB, one
  behind another held, and any on a transport without vectored writes is
  copied into the buffer instead, which then grows once from 16 KiB to
  2 x 16384 + 265 bytes. Either way the frame is done and the next one is
  accepted, instead of writing everything and flushing. What is buffered
  goes out with the next frames or at the batch's flush.
- Why: TLS under h2 cuts a record at every write. Section 8 lines up full
  frames; this covers frames that do not line up (a gRPC message whose read
  was not a multiple of 16375 bytes, the gRPC client's 32 KiB writes, 8 KiB
  XHTTP chunks): within one batch every record is full, as with grpc-go's
  32 KiB `bufio.Writer` under `tls.Conn`. And each write before a flush
  carries at least two records, so one `writev` (and one rustls write)
  per two full DATA frames instead of per frame: for a gRPC download through
  ferrum, 63k -> 33k `writev` and 1350 -> 950 M kernel instructions per GB
  (loopback, Go client, 2026-10-09). `Prioritized::copy_to_bytes` hands a
  `Bytes` payload over without a copy. Test:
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

## 10. Coalesced WINDOW_UPDATE frames

- `codec/framed_read.rs` (`coalesce_window_updates`): after the codec
  returns a WINDOW_UPDATE, the complete WINDOW_UPDATE frames already in the
  read buffer are added up, per stream, into it and at most one other
  stream's update (returned next). A third stream, any other frame, a zero
  increment (still a PROTOCOL_ERROR through the normal path) or a sum above
  2^31-1 ends the run. Increments add up and nothing is written between
  frames of one read, so the peer cannot tell this from frame-by-frame
  processing.
  The sum keeps how many frames are in it and the largest of them: section 41
  tells clients apart by the credits they sent, not by what one read added up.
- Why: Go's x/net client sends a stream and a connection WINDOW_UPDATE for
  every ~8 KiB of response body it reads, about 214k frames per GB of an
  XHTTP h2 download, and each cost a full trip through the connection loop
  (two stream locks, a stream lookup, a `BytesMut` split): about 1000
  instructions. Frames reaching the connection per GB: 175-223k -> 22-45k
  (Go client, loopback). In-memory, 8 buffered update pairs per read:
  2.8k -> 0.8k instructions per pair. Tests:
  `buffered_window_updates_all_count_and_a_zero_one_still_fails` (workspace),
  `codec::framed_read::window_update_tests` (this crate).

## 11. Small DATA is joined, not counted

- `proto/streams/recv.rs` (`DataEvent`, `recv_data`), `proto/streams/buffer.rs`
  (`back_mut`), `proto/streams/counts.rs` (`record_data_frame`), `proto/mod.rs`
  (`SMALL_DATA`, `JOINED_DATA`).
- Upstream counts what small (< 256 B) unread DATA frames take beside their
  payload, half the connection window per connection, and ends the connection
  with GOAWAY ENHANCE_YOUR_CALM `too_many_data_frames` past it. That budget,
  its builder method `data_frame_budget` and our four frames per stream are
  gone.
- Why: with a 64 KiB window it is 128 one-byte messages on one stream whose
  reader is late, and every stream of the connection dies. Frames for a
  stream already reset or dropped were charged too and, never queued, never
  given back, so a long-lived connection ran out of it bit by bit.
- A small frame that finds an unread small one, or what small ones were joined
  to, last in its stream's queue is copied into it, up to 16 KiB an event, so
  what a stream holds stays in proportion to its window whatever the frames'
  size: at worst (1-byte and 256-byte frames in turn) two events per 257
  bytes. The reader gets the same bytes in fewer pieces. A frame that finds
  the queue empty, a stream that is read, and the small tail of a bulk write
  are handed on as before, without a copy. An empty last frame behind unread
  data adds nothing to the queue.
- Empty DATA frames without END_STREAM carry nothing and are never queued.
  Upstream allows 100 in a connection's life. Here they are a flood by nginx's
  rule (`ngx_http_v2_read_handler`): their bytes on the wire, header and
  padding, past eight times 1 MiB plus the payload received
  (`record_useless`, which late HEADERS of section 32 go through, too). nginx
  counts all frames so; x/net and grpc-go have no limit on DATA frames, small
  or empty.
- Tests: `small_data_nobody_reads_yet_stops_no_stream`,
  `small_data_for_a_dropped_stream_stops_no_other` (h2-tests),
  `empty_data_frames_are_a_flood_where_nginx_says_so` (this crate),
  `client_decrease_initial_window_size` and `send_headers_recv_data_single_frame`
  (h2-tests) read two small frames as one; upstream's three
  `too_many_*_data_frames_sends_goaway` are gone,
  `a_burst_of_small_first_messages_on_new_streams_is_not_a_flood`,
  `one_byte_frames_nobody_reads_are_bounded`,
  `thousands_of_small_grpc_messages_end_no_neighbour` and `h2_abuse_is_refused`
  (workspace; the fork's branches have no CI of their own).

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
  `proto/streams/stream.rs` (`conn_owed`), `proto/connection.rs`,
  `client.rs` (`Builder::connection_window_on_receive`): with it, or with a
  receive budget that is not full (section 31), `recv_data` returns the connection part of a
  DATA frame's credit as soon as it is accepted, and releasing (or dropping)
  the data returns only the stream part. Each stream is still bounded by its
  own window. Past a full budget what is read, by any stream, pays the
  connection (`Recv::pay_for`), and all is paid once there is room. While credit
  is owed, a browser's receive rule (section 23) sends it once more of it is
  unclaimed than the peer has left (`FlowControl::check_short`): Chromium's rule
  waits for half the full window, and credit short of that would never go.
  Off by default; `xray_grpc` enables it on its client when that has a pool of
  stream windows (section 18).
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
  `vendor_patches::connection_credit_on_receipt_lets_the_other_streams_go_on`
  and `stalled_tunnel_isolation`.
- What bounds it: section 31; unbounded, gRPC's way, a client buffers every
  stream's window. Test:
  `flow_control::browser_tests::past_the_limit_credit_goes_once_more_than_the_peer_has_left`.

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
- A name is looked up by its hash (FNV-1a): the static table has an index of
  slots made at compile time, an entry of the dynamic one keeps its name's
  hash, and the strings are compared only when the hashes match. A field took
  61 name comparisons in the static table and one an entry in the dynamic one.
  The bytes written do not change.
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

## 18. Stream window growth from a shared pool (gRPC client on iOS)

- `client.rs` (`Connection::set_stream_window_growth`),
  `proto/streams/streams.rs` (`set_window_growth`),
  `proto/streams/stream.rs` (`recv_growth`),
  `proto/streams/recv.rs` (`window_growth`, `resize_window` called from
  `release_capacity`, the return in `clear_recv_buffer`).
- What: once set on a connection, a stream's window can grow above the
  initial window only by WINDOW_UPDATE credit taken from a byte pool
  (`&'static AtomicUsize`) shared with other connections, up to
  `max_window`. On each release of n bytes a stream borrows up to n more,
  unless more than half of its window (initial + growth) is still unread
  after the release (a slow or parked reader): then it withholds up to n bytes of its growth from the
  WINDOW_UPDATE and returns them to the pool. Dropping the
  receiver (or the last stream ref) returns the rest. Opening a stream never
  touches the pool. Not set: no change.
- Why: the iOS Network Extension is killed at about 50 MB. With BDP raising
  every stream's window by SETTINGS, parked gRPC readers held up to 18.7 MiB
  of unread DATA. With the pool, unread DATA stays below the initial window
  per stream plus the pool. `xray_grpc` sets it on iOS only, and there
  announces no `INITIAL_WINDOW_SIZE` (docs/deviations.md).
- Tests: xray-grpc `stream_window_pool` (h2 level) and
  `outbound::tests::an_empty_window_pool_never_delays_opens_and_lent_growth_returns`.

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
    left is 96 KiB or less (its windows are 12 MiB; of a smaller one, which it
    never has, a third stands for the 4 MiB, else the peer would run out of
    it every time), and writes a stream's WINDOW_UPDATE before the
    connection's, in one flush. Its SETTINGS give every stream its push
    allowance (128 KiB); each stream it opens is raised to its pull
    allowance (12 MiB) by a WINDOW_UPDATE that follows its HEADERS in
    the same write. It sends no MAX_HEADER_LIST_SIZE.
- Here: the rule is weighed as a read releases credit, and credit found
  due stays due until a WINDOW_UPDATE takes it. The clock is read only under
  Chromium's rule, the one that has a time in it. A target window raised on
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
- Chromium cuts a header block into frames of 16383 bytes with their header
  (quiche's `kSpdyInitialFrameSizeLimit` less one; seen from Chrome 159);
  others fill the peer's frame size. The whole block is one write, so it
  fills TLS records whatever its frames (`client.rs`,
  `codec/framed_write.rs`; test
  `a_long_header_block_goes_in_one_write_in_a_browsers_frames`).
- `client::Connection::poll_sent` drives a connection until its streams' last
  frames are written, for a client about to close it (test
  `sent_waits_for_what_a_closed_stream_left_in_the_queue`).

## 24. Browsers' pseudo-header order, and malformed requests a server answers

- `frame::PseudoHeaderOrder::Firefox` is `:method :path :authority :scheme`
  (captured from Firefox 148, 156 and 162; Chromium's is the MASQUE
  client's order). A `client::Builder` made under `with_browser_receive`
  takes its browser's order.
- `server::Builder::answer_malformed` (`with_answered_malformed` for hyper):
  a request whose `:authority` or `content-length` does not parse reaches
  the server marked `ext::Malformed`, without that authority, and so does a
  CONNECT with `:scheme` and `:path`, where h2 resets the stream. nginx
  answers these with its 400 and 405 pages. Off by default.
- A request under `with_browser_receive` carries the priority its browser
  gives it: Chromium the weight of its `priority` field's urgency (`u=0`
  256, `u=1`, a `fetch()`'s, 220; without the field, as a CONNECT to a proxy,
  147; captured from Chrome 159.0.8154.112), exclusive, on the newest open
  stream of the nearest urgency at or above its own, or 0
  (`Http2PriorityDependencies::OnStreamCreation`); Firefox weight 22 on stream 0.
- Tests: `browser_priority_tests.rs`, `xray-transport-factory`
  `nginx_answers` and `browser_h2`.

## 25. A stranger served as nginx serves it

- `server::Builder::as_nginx(Nginx { max_field, max_headers, max_requests })`,
  off by default, implies `answer_malformed` and keeps nginx's limits: a
  header string longer than `max_field` as sent, or names and values past
  `max_headers`, end the connection (ENHANCE_YOUR_CALM); the last of
  `max_requests` requests comes with GOAWAY; the 130th refused stream ends
  the connection (NO_ERROR). HPACK errors are COMPRESSION_ERROR or, for a cut
  block, FRAME_SIZE_ERROR. No GOAWAY has debug data, and h2's own flood
  counters say NO_ERROR.
- A request with a header nginx answers 400 to (a wrong name or value, an
  unknown, repeated or missing pseudo-header) reaches the server marked
  `ext::Malformed`; connection headers are ordinary ones. No 431. At most
  4096 fields are kept.
- An empty field name ends the connection (PROTOCOL_ERROR). nginx skips the
  fields after a wrong one, but takes a skipped literal name to be the last
  string it decoded: when that was empty (an empty `:method` or `:scheme`
  first in the block, not an empty `:path` last), GOAWAY (PROTOCOL_ERROR)
  follows the 400.
- `answer_malformed` hands over a request whose `content-length` is not 0
  without a body, too.
- Responses use no dynamic table whatever table the peer allows, and the
  literals nginx writes (`hpack/encoder.rs`): with incremental indexing for a
  name of the static table, `:status` always named by index 8, without
  indexing and with the name spelled out for a name of its own and
  `access-control-allow-origin`, `cache-control` and `etag`.
- `codec/framed_read.rs`: a DATA frame over 1 MiB (nginx allows 16 MiB)
  comes as DATA frames of 16 KiB, never held whole. Any other frame of that
  size, padded DATA included, is FRAME_SIZE_ERROR. A header block may come in
  2^20 CONTINUATIONs, then ENHANCE_YOUR_CALM: only empty ones get that far.
  An unknown frame over 1 MiB is thrown away as it comes.
  DATA, RST_STREAM and WINDOW_UPDATE for a stream not opened yet, or one only
  a server may open, are skipped, but an increment of 0 ends the connection on any stream (PROTOCOL_ERROR).
  So do a PUSH_PROMISE and HEADERS on an even stream, whatever their block. A
  broken block on a stream opened before is PROTOCOL_ERROR, too. A PRIORITY or
  PING of a wrong size is FRAME_SIZE_ERROR on any stream.
  A SETTINGS ACK nobody asked for is skipped; one with other flags set, too,
  is SETTINGS like any other. ENABLE_CONNECT_PROTOCOL is an unknown setting. A
  client's GOAWAY is skipped.
  A field of an unfinished header block is not begun with less than 4 bytes
  left of the frame: it waits for the CONTINUATION.
  DATA with more padding than it has bytes ends the connection first, on any
  stream (PROTOCOL_ERROR; without a padding length, FRAME_SIZE_ERROR).
- `Connection::admit(max_streams)` lifts the request limit and sets how many
  streams the peer may open, whatever SETTINGS said.
- nginx answers a request before it looks at the next frame. So nothing is
  read while a request waits for `poll_accept` (`as_nginx` sets
  `max_pending_accept_reset_streams` to 0, section 33), and
  `Connection::poll_write` writes what is ready without reading: a server
  calls it once it has queued a page. Whatever came right behind the request
  (DATA for a stream now closed, a broken frame) used to reset the page, or
  end the connection without it.
- The GOAWAY of a connection error names the last stream the peer opened, the
  one with the broken header block included (`FramedRead::opened`), not the
  last one accepted. A HEADERS frame without a header block is
  FRAME_SIZE_ERROR and opens nothing.
- The GOAWAY behind the 400 to an empty literal name comes as the next frame
  is due, whatever streams are open. It waited for the last of them.
- Tests: `xray-transport-factory` `nginx_answers`.

## 27. A stream reset after its connection is forgotten

- `proto/streams/recv.rs` (`is_over`, `enqueue_reset_expiration`).
- What: once the connection ended (`recv_eof`, a dropped `Connection`
  included), a stream the application resets no longer waits in
  `pending_reset_expired`.
- Why: that end closes every stream with an io error, which counts as a local
  one, so a later `send_reset` put the stream in a queue nothing takes from
  any more. It stayed in the store until the last handle of that connection
  went, and a debug build then panicked in `Drop for Store`. Upstream 0.4.20
  does the same. A server meets it when a connection breaks between a request
  and its answer: `send_response` fails and the handler resets.
- Test: `late_reset_tests`.

## 28. (removed) A Go client's downloads were held to what it reads

- A stream had 256 KiB sent and not credited, and what it grew past that came
  from one pool of the connection. A stopped download kept the pool: beside one
  the next had 256 KiB a round trip, 28 Mbit/s at 100 ms where x/net's 4 MiB
  give 250, and a larger pool only takes more stopped ones to the same.
- The bytes are the client's: a server holds a stream's send buffer whether its
  client was sent 256 KiB or 4 MiB. The window a client gives is what it takes.
- Test: `a_go_clients_download_keeps_its_speed_beside_those_it_stopped_reading`.

## 29. Streams that never left the store

- `proto/streams/send.rs` (`handle_error`), `proto/streams/prioritize.rs`
  (`assign_connection_capacity`), `proto/streams/store.rs` (`Ptr::unlink`,
  `Resolve::holds`). Upstream 0.4.20 has all three; a random walk over both
  sides' calls found them, each a panic in a debug build (`Drop for Counts`,
  `Drop for Store`).
- A stream whose handles went while its last DATA waits for a window has its
  reset scheduled behind that DATA and still counts as active. A RST_STREAM
  of the peer, or the end of the connection, cleared the DATA, and nothing
  sent the reset or counted the stream out any more: a server lost one of its
  `max_concurrent_streams` for good each time, and refused every request once
  they were gone. The reset is now done with where the queue is cleared.
- A closed stream taken from the queue for the connection's window was
  dropped from the queue only, and stayed in the store until the connection
  went. It is released now, unless the caller holds it (its own transition
  does that then).
- A stream whose queued DATA a scheduled reset throws away leaves the store's ids
  there and then. Upstream leaves it closed among them until its RST_STREAM is
  taken; when its connection ended in between, the item above released it
  together with the stream being closed, and the walk over the ids, which
  allows for one, panicked. Upstream has no such panic.
- A forgotten stream whose last handle went later removed whatever its number
  meant by then: the entry made to answer late DATA with STREAM_CLOSED.
- Tests: `late_reset_tests`, `store::tests`.

## 37. A request this side resets gives up its place at once (server)

- `proto/streams/counts.rs` (`transition_after`, `is_unsent_behind`),
  `proto/streams/prioritize.rs` (`forget_reset_by_peer`), `proto/connection.rs`
  (`poll_users`, with the waits of section 33), `proto/streams/stream.rs` (`is_unsent_closed`).
- What: a request whose user let go of it counts against
  `max_concurrent_streams` no more once nothing but its RST_STREAM is left to
  send. Upstream counts it until that frame is written, though past 50 such
  resets a second (`DEFAULT_RESET_STREAM_MAX`) the stream is no longer in the
  store by id: the peer's own RST_STREAM found nothing, freed nothing, and the
  peer's next request was refused. A request reset by `send_reset` keeps its
  place until the frame is written or the peer resets it, as before.
- That count was also what kept unwritten resets few, though never those the
  peer reset itself: they waited in the send queue with nothing to send, and
  a peer that read nothing could leave any number of them there (upstream has
  no limit for them either). Closed requests that wait in that queue are now
  counted apart. At 800 of them (`UNSENT_CLOSED_MAX`) those the peer reset are
  forgotten (`forget_reset_by_peer`). If 800 are still left, all with an
  RST_STREAM to write, the server reads no further until it has written them;
  writing them needs room in the socket and no frame from the peer.
- No connection ends for this. A peer that reads slowly, or whose network is
  gone for some seconds, reaches 800 by cancelling a few hundred requests a
  second. A peer that reads nothing until all it has to say is written is not
  stuck by requests it cancels itself: those are forgotten. It is by 800 that
  the server resets: the server reads on only once the peer reads.
- nginx differs: it queues no RST_STREAM for a stream the client reset and ends
  a connection at 10000 queued control frames.
- One of them takes 528 bytes of the store. With the 128 live streams 800 fit
  in its 1024 places, half a MiB.
- A client's streams, and those a server pushes, count as before.
- Tests: `a_stream_reset_by_both_sides_leaves_room_for_the_next`,
  `requests_a_peer_cancels_while_it_cannot_read_are_forgotten`,
  `resets_that_wait_to_be_written_hold_the_next_request_until_then`
  (`late_reset_tests`).

## 30. A request that never left is refused

- A request waits in its stream's queue while the peer's
  `MAX_CONCURRENT_STREAMS` holds it back or the connection is blocked on a
  write. When the connection ended then, its error was the broken pipe of a
  request the server may have served, so a client could not send it again.
  Now it is `REFUSED_STREAM` (`Stream::is_unsent`, `Recv::refuse`).
- After any GOAWAY such a request is not sent (RFC 9113 section 6.8), also
  below its last stream ID: a graceful GOAWAY names 2^31-1 first, and h2 went
  on opening the streams that waited. It fails with the peer's GOAWAY, as
  the streams above the last ID do.
- A client whose write fails first takes the frames already received
  (`Connection::recv_rest`), then ends with the error. The peer's GOAWAY or
  REFUSED_STREAM among them, or a whole response, was lost before.
- `client::Builder::refuse_over_limit`, off by default: once all that can go
  out has, a request still over the peer's `MAX_CONCURRENT_STREAMS` is refused
  (`Send::pop_over_limit`). A client with a pool sends it on another
  connection; in h2's queue it could wait behind tunnels that never end, or
  that wait for this very request.
- `SendStream::poll_request_sent`: a client whose body cannot be repeated
  begins it once the request left.
- Tests: `xray-transport` `h2::client`.

## 31. Receive windows out of one budget

- `proto/streams/budget.rs` holds the whole rule: `ReceiveBudget` (bytes,
  shared by the connections given it), `Account` (a connection's use of it)
  and `Loan` (a stream's). `recv.rs` calls it where DATA comes
  (`Loan::receive`), where it is read (`release`), where a reader has read all
  there was (`ran_dry`), where a stream goes on for
  another (`inherit`) and, through `Stream::settle`, wherever the receive
  half ends: the last frame, a reset of either side, a lost connection. From
  then on a stream holds what it has unread and no growth.
  `server.rs`/`client.rs`: `Builder::receive_budget`,
  `Connection::grow_receive_windows`; `share.rs`:
  `FlowControl::earned_window`, `inherit_window`. Off by default.
- The initial window is a stream's own and never taken away; what came into it
  and is not read is counted.
- The first 1 MiB of a connection is its own (`OWN`) and not taken from the
  budget: once connections whose readers stopped have spent it, a stream of
  another still grows to 1 MiB. Without it a new tunnel stayed at 64 KiB a
  round trip. Only growth is taken from it: unread bytes come out of the
  shared budget alone, or a thousand stopped connections would hold 1 GiB
  more.
- Growth is taken from the budget before its credit goes out, and only when
  the stream is read: a window read within 1 s doubles, up to the limit given
  to `grow_receive_windows`; past 1 MiB only if the reader waited for the
  network more than a quarter of that time: it had read all there was, and the
  connection had nothing to read either (`NetworkWait`, counted once a stream
  may hold 1 MiB). With half, a reader that sets the pace itself (a site
  slower than the path) stopped at a window short of its pace by up to a
  fifth. Nor is a window made smaller because its reader hardly waits: that is
  how a window wide enough looks, and halved it was short again (200 Mbit/s of
  240 at 200 ms). A reader or a CPU that is behind gains nothing from a larger
  window but a queue: on a fast link four streams of 16 MiB outgrew the CPU
  cache and each byte was read from memory once more (+40% cycles). No round
  trip is measured: seen from here, the time from a WINDOW_UPDATE to its bytes
  is the path's or the queue's, and the least one of a connection held a
  window at 8 MiB on a path of 50 ms and at a fraction of the path once its
  round trip had grown. Growth goes as WINDOW_UPDATEs of that stream,
  so no other stream gets it and no SETTINGS change.
- `with_stream_part`: another part than the quarter below, for a small budget (an
  iOS extension's 16 MiB: a half, else one download gets 4 MiB of window).
- One stream may grow by a quarter of the budget's free bytes, an eighth of the
  budget left out of them. A stream past its part, or whose window took over
  1 s to read, gives growth back: what is read goes to the budget instead of
  the peer, down to the initial window. The clock is read once per 64 KiB read,
  so a reader slower than 64 KiB/s gives back later. A stream that stopped
  being read keeps its growth until it ends.
- A stream that earned more than its part asks for it once per 64 KiB read, not
  with every credit; what it is past its part goes back with every read.
  Test: `a_stream_past_its_part_asks_for_more_once_per_64_kib`.
- A connection's window goes to the limit of `grow_receive_windows` once a
  stream has grown, or once its streams together read as much as the
  connection's window within 1 s (`Pace`). A stream's own growth is not
  enough: streams that share 64 KiB a round trip each read their window in
  as many round trips as there are streams, so 6 downloads at 200 ms, or 16
  at 100 ms, took over 1 s, none grew, and all of them stayed at 2.6 Mbit/s
  together. The clock is read once per window read, and no more once the
  connection is wide.
  Widening at the first read instead needs no `Pace`, but sends a
  WINDOW_UPDATE on every connection: behind REALITY a server then wrote one
  record more to a client it let in, even one that sent 100 bytes.
- A stream is charged its growth or its unread bytes, whichever is more, so the
  credit it was given and the data that came for it are not counted twice.
- A stream whose reader has read all there was is not charged once 1 to 2 s
  have passed without DATA (`ReceiveBudget::fall_silent`), and is charged again
  as DATA comes, whatever is left: at once, or a reader that then stops holds
  what no one counts. A window that shrinks gives its bytes back an eighth of it
  at a time, for the lock all connections share. A window once given cannot be
  taken back,
  and 200 silent tunnels had 188 MiB of 192 charged with nothing held: a new
  one got 5 Mbit/s of 377. Charged for unread bytes alone, streams that echo
  each other were promised more than fits, the connection stopped, and the
  WINDOW_UPDATEs that would have let them go on stayed in the socket.
- So streams that speak again all at once may be sent more than the budget.
  What is really unread is counted apart, by connection, every 64 KiB
  (`Account::count_unread`). While that fills the budget, a connection that
  holds more than 256 KiB gets no credit for DATA on receipt, only for what is
  read, and one with `hold_new_streams_past` announces an INITIAL_WINDOW_SIZE
  of 0. Frames are always read, so PING and SETTINGS are answered at once. What
  was granted before still comes: a client holds at most the budget and a
  connection window for each connection, and a server, whose connection window
  is no bound, the windows its streams had grown to.
- `client::SendRequest::may_run_out_of_credit()`: this connection is one of
  those, and the windows of its streams and of one more are past what is left of
  its own. Once streams nobody reads have spent it, a new one gets no DATA until
  they are read or reset; one on another connection gets it at once.
- What those windows promise past 1 MiB a stream is one more sum of the budget
  (`promised`), a silent stream's included: a stream takes up to a quarter of
  what is left of it (`Loan::most_growth`) and gives it back as its window
  shrinks or it ends. So streams that speak again all at once are sent at most
  the budget and 1 MiB each, over any number of connections. Without it 160
  that had grown and fallen silent held 1666 MiB of a budget of 192; now 381.
  The price: next to 8 such streams a new one is as fast as alone, next to 40
  its window stays near 1 MiB (32 MiB in 4.7 s at 100 ms, 1.3 s alone).
  A connection's window grows to 1 MiB and a quarter of what is left of the sum
  (`Account::connection_max`), but is not added to it: it lets in no more than
  the windows of its streams, which are.
- A stream that holds more than 1 MiB unread gets no WINDOW_UPDATE while half
  the budget is spent (`Recv::has_enough`), and gets it as it is read below
  that. Without it 28 of 100 applications that read 10 KB/s each were reset:
  the budget stayed full, and the relay writes to a socket only once a third
  of its buffer is free, up to a minute apart at that speed.
- Once the budget is full, streams whose reader has taken nothing for 30 to
  31 s (`ReceiveBudget::with_unread_for` sets another time) are reset with CANCEL until it is not, the largest first, whichever
  connection it is on (`ReceiveBudget::cancel_longest_unread`, run by one task
  for as long as the budget is full). The reader gets the error at once, not
  what was left: no body ends early as if whole. None is reset while the budget
  has room. One read at least that often never is, one read less often may be:
  h2 sees the relay take data, not the application. A server's relay writes to
  the socket of a site, whose window may stay at 0 for 90 s though the site
  reads 3 KB/s: at 30 s up to 49 of 1000 such uploads were reset, so a server
  waits 120 s.
- `client::ResponseFuture::set_taker(taken)`: how many bytes the application the
  response is for has taken. The buffer of its socket holds megabytes, so a
  relay may leave the stream of an application that reads 20 KB/s unread for
  over a minute. From half the budget spent on the task asks every such stream
  each 15 s, and each 2 s once it is full, and the time counts from when the answer
  last changed. Asked from half on, not when the budget is full, so what was forgotten
  before goes at once.
- Past a full budget there is no growth but a connection's own part. A stream with a
  taker gets of it only if its application has taken a window's worth since the window
  last grew (`Loan::prove`), then up to 2 MiB of 4 MiB instead of 1. One whose
  application took nothing between two asks leaves the part to the others
  (`Loan::leave_own`): it keeps its window, counted against the budget. Without it the
  first fast download on a connection opened past a full budget kept the whole 1 MiB
  when it paused or stayed open, and all later ones had 64 KiB a round trip: 6 Mbit/s at
  100 ms, 93 to 114 with it. Asking first keeps what nobody reads at 64 KiB each.
  Test: `past_a_full_budget_only_apps_that_read_grow_and_one_that_paused_makes_room`.
- `client::Connection::narrow_window_with_budget(least)`: the connection's window is no
  larger than its share of what is left of the unread budget (the rest over the number
  of connections), `least` at least: credit past that is owed and paid once there is
  room. With the whole rest for each, 210 forgotten downloads over 4 connections held
  984 MiB instead of 602; test: `wide_connections_share_what_is_left_of_the_budget`. The
  window a connection opens with cannot be taken back, so the caller sizes it by
  `ReceiveBudget::open_connections`. So a window as wide as many streams need on a far
  path (128 MiB over h2mux; with 16 MiB 16 downloads got 587 Mbit/s of 933 at 100 ms)
  holds past the budget what one of `least` would. Test:
  `a_wide_connection_narrows_as_what_nobody_reads_fills_the_budget`.
- `ReceiveBudget::with_stream_part(size, most_unread, ..)`: a full budget (`size` unread)
  stops growth and starts the count for what nobody reads, but DATA is still paid for as
  it comes until `most_unread` bytes are unread; past it a connection holding more than
  256 KiB gets credit only for what is read. Between the two the connection's window is
  not narrowed. With the credit refused at `size`, what one connection's stopped streams
  held stopped all its others: 100 forgotten downloads of 4 MiB kept a live one, and a
  tunnel idle until then, for the budget's 120 s. Asking takers which stream starves is no
  way out: one idle for longer than between two asks took nothing, and what the server
  has for it nobody knows. A window given before `most_unread` was reached still comes: at
  most `most_unread` and the connections' windows are held. `with_unread_for` and `new`
  refuse at `size` (servers, small budgets). Test:
  `a_stream_open_or_new_is_answered_past_a_full_budget_until_all_it_may_hold_is_unread`.
- Once `most_unread` (past `size`) is unread, a stream whose taker has taken less than
  1 MiB in all is given up after 30 s, not the budget's own time: nothing else gives the
  others credit. One that took more has been read and only paused: it keeps the
  budget's time. Test:
  `past_all_it_may_hold_a_budget_gives_up_what_was_never_read_after_30_s`.
- When all are read and the budget is full, a new stream waits for what the
  others read: 100 downloads at 50 KB/s, each with 6 MiB granted, kept one for
  34 to 40 s. Credit belongs to the connection, so it cannot be kept for one.
- Connection credit goes back as DATA comes (section 14).
- DATA behind 64 KiB of unread is copied into a buffer of its size unless it
  fills the one it was read into (section 35): any other keeps bytes nobody
  counted, 1 more for each of its own with 57 KB of WINDOW_UPDATEs behind
  8 KiB, 3 to 4 more for small frames. Test: `receive_memory`.
- `server::Connection::hold_new_streams_past(unread)` (off by default) bounds
  a client that opens a stream per piece of an upload nobody reads: each piece
  fits the initial window, so stream windows alone stop nothing, and holding
  back connection credit would stop the other streams too. Once a connection
  holds more than its part unread (a sixteenth of what the budget has free and
  the connection itself uses, 1 MiB to `unread`), SETTINGS lowers
  INITIAL_WINDOW_SIZE to 16 KiB (with 0 the first POST of every other tunnel
  waited a round trip for its window); a stream gets the window it would have had when it
  is read (`taken_back`, given back by `poll_data`), so only streams nobody
  reads are left with the small one. Below a quarter of its part the full value is
  announced again, and a stream that already had its window back gives the
  raise up from what it reads.
- `server::Connection::lend_lowered_windows()` (off by default; h2mux): under a
  lowered window a stream's own part of the full one is 64 KiB
  (`Stream::short`). One that was open gets the rest back when it is read as
  growth, out of the budget (`Loan::earn`); one opened since grows to it. Both
  have the full window again once it is announced. A tunnel's server reads each
  stream at once and until its target stops, so with a full window of 1 MiB
  given back uncounted the lowering held nothing: 1000 such uploads 915 MiB.
  Not for a connection whose credit is held to look like another server's
  (ferrum's `credit_as_target` holds up to half of the full window): 64 KiB
  never gets past it.
- `client::Connection::lower_windows_with_budget(to)` (off by default): once the
  budget is full and more than 8 streams hold `to` or more unread, INITIAL_WINDOW_SIZE is
  `to` until half of the budget is free, for a client
  whose whole memory is a few dozen MiB (an iOS extension: 512 KiB, 96 KiB when full).
  With 512 KiB kept, 48 stopped downloads and 16 uploads held 21 MiB of unread DATA; with
  96 KiB from the start every page over a far path was slower. Six downloads that read
  6 MiB and stopped fill 8 MiB as well, and pages beside them took 1.3 to 2.4 times as long
  for 1 MiB less, so a few lower nothing. Tests:
  `a_few_that_fill_the_budget_lower_no_window_and_more_of_them_do`,
  `many_that_hold_a_lowered_window_lower_it_and_those_that_wait_do_not_count`.
  It is lowered as above, but:
  - nothing is given back at once, neither to a stream that waits nor to one opened
    since: 416 KiB each for five idle ones was all that readers have past the budget,
    and one that stopped after it held it. A stream that runs out of its window grows
    as any other does. Test:
    `streams_that_only_wait_leave_what_readers_have_to_one_that_reads`;
  - a window that is short is credit due at once whatever the browser's rule
    (`give_back`): a stream that had read all it got reads no more, so nothing else
    would ever send it. Test:
    `a_reader_that_waits_goes_on_after_its_window_is_lowered`;
  - `Recv::stream_boost` is not sent (Firefox), and `short` counts it, so the stream has
    it once the window is raised;
  - past `most_unread` the connection still has 256 KiB for those that read, lowered or not
    (`owed_to_readers`): what stopped takes no more than its window and the rest passes.
    Tests: `a_connection_spent_to_the_last_byte_before_the_windows_are_lowered_goes_on`,
    `a_few_large_and_many_small_that_took_a_connection_leave_some_to_a_reader`.
  A connection learns that the budget is full from its next DATA, so a quiet one opens
  its next stream with the full window.
- `ReceiveBudget::with_own_for_all(.., own)`: what connections have past the budget (1 MiB
  each, 4 MiB for streams that are read) is `own` bytes for all of them together, and one
  stream gets half of what is left. What a window
  grows by past that part comes out of `own` even where it only covers DATA the stream
  already holds, and what a stream gives back is shared bytes first: else a rest of `own`
  was lent again with every read, and 48 downloads read for 2 MiB and stopped held 52 MB.
  Test: `a_window_that_grows_over_what_its_stream_holds_is_paid_for_as_any_other`.
  With 4 MiB each, every connection opened past a full
  budget added its own to a memory that has a limit. Test:
  `what_connections_have_past_the_budget_is_one_for_all_of_them`.
- `ReceiveBudget::share_unread(left)`: the memory for unread data is shared with others
  than h2's connections, ferrum's HTTP/3 ones on iOS. `left` is told what h2 holds unread each
  time that is counted, and returns how much it may; `size` stays the most. All that goes by a full
  or half full budget follows: resets, credit, lowered windows. Nothing wakes h2 when the
  others take memory: a budget more than half full looks every 15 s, a full one every 2 s,
  any other at its next DATA. Test:
  `what_others_hold_leaves_less_to_streams_nobody_reads`.
- While the window is lowered, DATA past a stream's window is taken up to what
  was lowered (`FlowControl::takes`): x/net takes a frame out of its window
  before it writes it, and may acknowledge the SETTINGS in between.
  More than that is a stream error, as before; an empty frame takes no window.
- SETTINGS and the credit sent after them come to the peer in that order, so
  one that spent the whole connection window it had when they went out, and
  1 MiB more, without acknowledging them never will: the connection ends with
  SETTINGS_TIMEOUT. Neither nginx nor x/net checks this. No timer.
- Tests: `receive_budget_tests` (a link with a delay, in virtual time).

## 32. Late DATA and HEADERS end no connection

- `proto/streams/streams.rs` (`recv_headers`, `recv_data`, `Actions::reset`),
  `proto/streams/recv.rs` (`recv_data`), `proto/streams/counts.rs`
  (`record_useless`), `frame/headers.rs` (`list_size`).
- DATA for a stream this side has forgotten (over 50 resets in a second, or a
  second after one) is ignored; its connection credit goes back. So are
  HEADERS a client gets for one, a response or trailers: HPACK has decoded
  them by then, so its table stays right. Upstream answered each frame with
  RST_STREAM(STREAM_CLOSED) and counted it as an error of its own, 1024 in a
  connection's life, then GOAWAY `too_many_internal_resets`: applications
  that left before the answer spent them in some 50 000 gRPC tunnels, and
  within a second when small messages were still coming.
- A late HEADERS frame is a useless one in section 11's count, by its fields'
  decoded size (RFC 9113's header list size), which is what it costs. Each
  stream a client opens allows 2 KiB more of them (`OPENED_STREAM`): on a long
  path nearly every tunnel left before its answer gets one, and a connection
  of such tunnels alone carries no payload to weigh them against.
- DATA after END_STREAM on a stream still answered resets that stream
  (STREAM_CLOSED) and is not counted as an error, and on a closed one is
  ignored. Upstream ended the connection (PROTOCOL_ERROR). Go Xray's gRPC
  client sends it when an application leaves in the middle of a write: it
  closes the send side while another goroutine is sending. The stream counts
  against the concurrency limit until its RST_STREAM is written.
- A server still ends the connection on HEADERS for a stream it has forgotten
  (PROTOCOL_ERROR), as nginx does. The count of 1024 stays for what a peer
  does wrong: malformed headers, windows overrun or overflown, content-length
  broken, streams past the limit.
- nginx, x/net and grpc-go end the stream or ignore the frame, too.
- Tests: `late_data_for_forgotten_streams_ends_no_connection`,
  `late_headers_of_forgotten_streams_end_no_connection`,
  `data_after_end_stream_ends_that_stream_alone`,
  `rogue_server_reused_headers`, `skipped_stream_ids_are_implicitly_closed`
  (h2-tests), `late_answers_end_no_connection` and
  `tunnels_that_leave_end_no_neighbour` (workspace).

## 33. A burst of cancelled requests waits, it does not end the connection

- `proto/connection.rs` (`poll_users`), `proto/streams/streams.rs` (`behind`),
  `proto/streams/recv.rs` (`accept_waiting`), `proto/streams/counts.rs`
  (`hold_cancelled`, `forgive_cancelled`).
- A server reads no further while more than `max_pending_accept_reset_streams`
  (20) streams wait for `poll_accept`, and reads on as one is accepted.
  Upstream counted the reset ones among those that wait and ended the
  connection at the 21st (GOAWAY `too_many_resets`).
- Nor while the users of 1024 cancelled streams still hold them
  (`HELD_CANCELLED_MAX`), until one lets go or 100 ms pass
  (`HELD_CANCELLED_WAIT`); then those held count no more. Cancelled are those
  the peer has reset and those reset here for DATA after END_STREAM (section
  32), which cost the peer as little.
- Why: it reads all that has arrived before it accepts, so 21 tunnels opened
  and left within one stall of the server ended all the others. grpc-go and
  x/net serve such a burst.
- The connection asks for either, and for the INITIAL_WINDOW_SIZE of section
  31, before each frame, but takes the streams' lock for it only if `Due`
  says there may be something: it is set under that lock, and cleared by the
  look that finds nothing. A window that falls due while the connection reads
  finds no task to wake, so `poll` looks at `Due` once more before it waits.
  Unread DATA thrown away with its stream counts as read. Tests: `windows_*` in
  `receive_budget_tests`, `late_reset_tests`.
- What a rapid reset holds stays small: a reset stream counts against no
  concurrency limit, and its user lets go only once its task runs. The wait
  ends by itself because a user may rightly hold one for long (a dial, an
  upload to a stalled target) and must not stop the neighbours.
- Only `poll_accept` frees the queue: `poll_closed` alone stays pending behind
  it.
- The client's `max_pending_accept_reset_streams` does nothing, as a client
  accepts no streams; hyper calls it.
- Tests: `cancelled_streams_still_held_make_the_connection_wait` and
  `streams_cancelled_a_few_at_a_time_make_the_connection_wait` (this crate) are
  the only ones that hold `HELD_CANCELLED_MAX`;
  `reset_streams_dont_grow_memory_continuously` (h2-tests),
  `reset_tunnels_end_alone` and `tunnels_that_leave_end_no_neighbour`
  (workspace).

## 34. A full send buffer opens a quarter at a time

- `proto/streams/stream.rs` (`capacity`).
- Upstream gives a stream whatever room its send buffer (400 KiB) has, down to
  a byte. A writer of 32 KiB messages fills it with twelve and a cut one, and
  from then on each cut frees as little as it took: a fast upload over many
  streams went out in DATA frames of 225 bytes, several times the frames and
  the CPU, at a tenth of the speed.
- Room under a quarter of the buffer counts as none. It cannot stall: the
  buffered data is within the stream's window, so it leaves and frees more.
  Room limited by the peer's window is given to the byte, as before.
- Test: `a_full_send_buffer_opens_a_quarter_at_a_time`.

## Build manifest

`Cargo.toml` adds tokio's `time` (section 7) and `sync` (section 36) features,
and tokio's `test-util` to the dev-dependencies (the unit tests' paused clock).

The upstream `clear_recv_buffer_caps_capacity_before_overflow` unit test now
unlinks/removes its synthetic stream after its assertions, so it also passes
with `unstable` (which enables the store's leak assertion). No runtime
cleanup assertion is weakened.

## 35. A large DATA frame is read into a buffer of its size

- `codec/framed_read.rs` (`prepare_read_buffer`): once a DATA frame past
  8 KiB came, an empty read buffer is reserved for one more like it, up to
  16 KiB and a frame head, out of the one before if its frames are gone. One
  larger than an 8 KiB frame goes when nothing is left to read; a smaller one
  stays, or a server took one more for each frame of a Go client's upload.
  A frame that is all of its buffer takes it whole: a cut would allocate
  the count of its owners.
- Why: tokio-util's buffer starts with 8192 bytes and a Go client's DATA frame
  is 8201. Each frame came 9 bytes short, so the codec took a larger buffer
  and moved the whole frame there: one copy of every byte, and the frame
  still had a buffer to itself.
- `Frames` cuts the frames instead of tokio-util's `LengthDelimitedCodec`,
  which reserved a new buffer behind each frame: that buffer's size was then
  taken for a part of the frame's own, so hardly any frame counted as filling
  its buffer and all of them were still copied. `Frames` reserves nothing
  behind a frame, and one the rest of the buffer has no room for starts a
  buffer of its size (8 KiB at least). With an arena the buffer grows as before.
  Test: `a_large_frame_nobody_reads_takes_memory_once`.
- `BufferUse` (`frame::Data`) says what a frame's buffer holds besides it. One
  that starts its buffer and leaves a 32nd of it at most is not copied by
  section 31. One that 8 KiB would do for, cut from a larger buffer, is copied
  always, not only behind 64 KiB of unread: a 1000-byte frame after a 16 KiB one
  held 16 KiB, twice what it did before this section. An arena's frames are
  neither.
  Test: `small_frames_between_large_ones_hold_little_more_than_they_are`.
- After the last large frame an empty read buffer is 8 KiB again. It is never
  left without room: `reserve(1)` on an empty `BytesMut` takes 8 bytes, and
  every frame that ended with its buffer cost one more read.
- Not with an arena, and not for a connection whose last frame was anything
  else: how many WINDOW_UPDATEs one read takes decides how a sender's streams
  share the connection.

## 36. The receive budget for connections that are not HTTP/2's

`proto/streams/budget.rs`: `ReceiveAccount` gives a `quinn` connection the same
`ReceiveBudget` and the same shares as section 31's `Account`: ferrum's HTTP/3
connections and its HTTP/2 ones take from one budget. `ReceiveAccount::room`
waits until bytes it refused can be had: a connection that is out of credit
because of them gets no data, so nothing else would make it ask again. What it
takes for growth is in the sum of promised windows, not in what is unread: 419
MiB of windows without a byte of data made HTTP/2 streams give theirs back and
be reset. `give` does not say which of the two it returns, and takes it from
the unread bytes first, so those are never counted for longer than they are
there.

## 38. A browser's window grows once its server is out of credit

- `Connection::grow_receive_windows` on a client with a browser's credit rule
  (section 23). `proto/streams/supply.rs`, `recv.rs` (`grow_if_starved`,
  `widen_connection`), `flow_control.rs` (`check_due`, `held_back`).
- Why: Chromium credits its 6 MiB window by halves, so one stream has as little
  as 3 MiB on its way: 126 Mbit/s at 200 ms, below x/net's 4 MiB credited every
  4 KiB (167).
- A window doubles, to 16 MiB, when DATA stopped at the last byte an earlier
  WINDOW_UPDATE allowed, the reader had read all of it, and what came next was
  at least an eighth of the time since the stop before. A pause on the way of
  the growth itself does not count. Where the link holds the download DATA goes
  on past that byte, and every WINDOW_UPDATE is the browser's own.
- The connection is judged by the same rule for its own credit, and grows once:
  to 16 MiB and what the rule holds back of it, 23.5 MiB for Chromium.
- Chromium's half is taken of the window it opened with, so a grown stream is
  still credited every 3 MiB and a connection every 7.5 MiB. A WINDOW_UPDATE
  that carries growth is larger by it. SETTINGS and the first WINDOW_UPDATEs do
  not change.
- A browser's window does not shrink for a slow reader, only for a budget spent.
- Other clients grow by the rule of section 31. Waits for the network are
  counted from the start where a stream starts at 1 MiB or more: section 31
  counted them only once a window had grown that far, and one that starts there
  never grew.
- Tests: `a_browsers_credit_is_its_own_where_the_link_holds_the_download`,
  `a_browsers_download_fills_a_long_path_and_a_stopped_one_holds_no_more_for_it`.

## 39. What a stream has not sent yet

- `SendStream::unsent`: the bytes given to `send_data` that no DATA frame has
  taken yet.
- Why: a server that waits for a slow client tells one that still takes the
  answer from one that stopped. It used to cut its writes into frames and count
  their drops: four `send_data` and four counted buffers for each 64 KiB.
- Test: `a_sender_is_told_what_has_not_left_yet`.

## 40. A queued frame is as small as its DATA

- `Frame::Headers` and `Frame::PushPromise` hold their frame in a `Box`
  (`frame/mod.rs`, `frame/headers.rs`).
- Why: a frame was as large as a header block, over 250 bytes, and every DATA
  frame was copied at that size into the send queue, out of it, back into it
  with what the peer's frame size left over, and into the codec. It is 64 bytes
  now. One more allocation per header block.

## 41. A client is sent less of what it leaves unread the more of it there is

- `server::Builder::hold_unread`, `UnreadShare`, `UnreadOwner`,
  `SendStream::unread_counts_for`, `SendResponse::unread_counts_for`.
  `proto/streams/unread.rs`, hooks in `prioritize.rs`. Off by default.
- Why: a window is what a client permits, not what it wants kept (RFC 9113
  5.2.1, 6.9). Go clients keep every byte an app has not read: 4 MiB a stream
  with x/net, 6 MiB with Chromium's windows. A dozen stopped downloads ended a
  client that may have 50 MB (an iOS network extension).
- A stream has unread what its client gave no credit for: the initial window
  less the window that is left. All streams of one client, on all its
  connections once their owner is known, count in one share of `size` bytes. A
  stream is sent DATA while it has less unread than the share has left, as a
  switch divides a shared buffer among its ports: one stream gets its whole
  window, 4 get 4 MiB of 20 each, 16 get 1.2.
- A stream is not held below the step its client returns credit by, as long as
  that step is no more than half the window. The step is not guessed: there are
  two kinds of client, told apart on each connection.
  - One that credits as it reads (x/net, 8 to 16 KiB at a time): shown by 64
    credits to one stream within 20 s, each no more than 192 KiB and less than a
    quarter of the window the stream has left. Its streams are held at 192 KiB
    at least. A clock of 5 s (Chromium) gives no 64 in 20 s, not even at once
    after a lost link, unless that was lost for 5 minutes. A client that credits
    by half of what is left (this crate, hyper) gives small credit only as its
    window empties, which the quarter leaves out.
    Each frame counts, those section 10 added up too: a server short of CPU
    reads many at once, took their sum for one large credit, and sent a Go
    client 2 MiB of every stopped download instead of 192 KiB. One that also
    gave a larger credit is held at that at least.
  - Any other, and any not shown yet: half the window and a 64th, or the largest
    credit the connection has seen. A 64th is for what is on its way when the
    client compares with half.
- A client that changes SETTINGS_INITIAL_WINDOW_SIZE has to show it again.

  | client | stream credit | a stream may have unread at least |
  |---|---|---|
  | x/net (Xray-core to 26.11, sing-box, mihomo) | as read, from 4 KiB | 192 KiB |
  | Xray-core 26.12.22, Chromium | by half its 6 MiB, or after 5 s | 3.1 MiB |
  | grpc-go | as read, by a quarter | half the window it grows to, 8.3 MiB of 16 |
  | h2, hyper | by half of the window left | half the window |
  | nginx (`grpc_pass`) | on arrival, by 1.5 GiB | its window |

- Until a connection's first credit a client is held as one not shown yet, unless
  its initial window is more than half the share: then windows alone hold. nginx
  gives its first credit after three quarters of 2 GiB, which half a window would
  not let it reach.
- A client with a window of up to half the share that credits by more than half of
  it, and has given no credit yet, stands once the share is spent. None is known.
- Known limit: a client that returns credit by 3 MiB cannot be told a stopped
  stream from a read one before that. Those it stopped keep up to a step each, 12
  to 20 fit in 50 MB. Holding them to less stops streams that are read.
- No frame is sent for it: a peer sees DATA come later, nothing else.
- Tests: `unread_tests.rs`.
