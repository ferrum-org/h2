use crate::{client, server, RecvStream, SendCap, SendStream, WindowGrowth};

use bytes::Bytes;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream, ReadHalf, WriteHalf};
use tokio::time::Instant;

const KIB: usize = 1 << 10;
const MIB: usize = 1 << 20;
const SETTLED: Duration = Duration::from_secs(5);

fn one_way(mut from: ReadHalf<DuplexStream>, mut to: WriteHalf<DuplexStream>, delay: Duration) {
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<(Instant, Vec<u8>)>();
    tokio::spawn(async move {
        let mut buf = vec![0; 16 * KIB];
        let mut free_at = Instant::now();
        while let Ok(n @ 1..) = from.read(&mut buf).await {
            free_at = free_at.max(Instant::now()) + Duration::from_micros(n as u64 / 50);
            let _ = tx.send((free_at + delay, buf[..n].to_vec()));
        }
    });
    tokio::spawn(async move {
        while let Some((at, bytes)) = rx.recv().await {
            tokio::time::sleep_until(at).await;
            if to.write_all(&bytes).await.is_err() {
                return;
            }
        }
    });
}

fn link(round_trip: Duration) -> (DuplexStream, DuplexStream) {
    let (client, client_end) = tokio::io::duplex(16 * KIB);
    let (server, server_end) = tokio::io::duplex(16 * KIB);
    let (client_read, client_write) = tokio::io::split(client_end);
    let (server_read, server_write) = tokio::io::split(server_end);
    one_way(client_read, server_write, round_trip / 2);
    one_way(server_read, client_write, round_trip / 2);
    (client, server)
}

async fn send_all(mut send: SendStream<Bytes>, size: usize) {
    send.send_data(Bytes::from(vec![0; size]), true).unwrap();
    let _ = std::future::poll_fn(|cx| send.poll_reset(cx)).await;
}

fn serve(io: DuplexStream, cap: Option<SendCap>, size: usize) {
    tokio::spawn(async move {
        let mut builder = server::Builder::new();
        if let Some(cap) = cap {
            builder.send_cap(cap);
        }
        let mut connection = builder.handshake::<_, Bytes>(io).await.unwrap();
        while let Some(Ok((_, mut respond))) = connection.accept().await {
            let send = respond.send_response(http::Response::new(()), false);
            tokio::spawn(send_all(send.unwrap(), size));
        }
    });
}

async fn connect(
    io: DuplexStream,
    stream: usize,
    connection: usize,
    eager: bool,
) -> client::SendRequest<Bytes> {
    let (sender, connection) = client::Builder::new()
        .initial_window_size(stream as u32)
        .initial_connection_window_size(connection as u32)
        .eager_window_updates(eager)
        .handshake(io)
        .await
        .unwrap();
    tokio::spawn(connection);
    sender
}

async fn xnet_client(io: DuplexStream) -> client::SendRequest<Bytes> {
    connect(io, 4 * MIB, (1 << 30) + 65_535, true).await
}

async fn open(sender: &client::SendRequest<Bytes>) -> RecvStream {
    let mut sender = sender.clone().ready().await.unwrap();
    let request = http::Request::get("http://example.test/").body(()).unwrap();
    let (response, _) = sender.send_request(request, true).unwrap();
    response.await.unwrap().into_body()
}

async fn read(body: &mut RecvStream, size: usize) {
    let mut left = size;
    while left > 0 {
        let next = tokio::time::timeout(Duration::from_secs(20), body.data()).await;
        let chunk = next.expect("DATA stalled").unwrap().unwrap();
        body.flow_control().release_capacity(chunk.len()).unwrap();
        left = left.saturating_sub(chunk.len());
    }
}

async fn unread(bodies: &mut [RecvStream]) -> Vec<usize> {
    tokio::time::sleep(SETTLED).await;
    let used = |body: &mut RecvStream| body.flow_control().used_capacity();
    bodies.iter_mut().map(used).collect()
}

const SHARED: usize = 2 * MIB;
const XNET: SendCap = SendCap::XNet {
    shared: SHARED as u32,
};

#[tokio::test(start_paused = true)]
async fn stopped_downloads_of_a_go_client_hold_256_kib_and_what_fast_ones_grew() {
    let (client, server) = link(Duration::from_millis(50));
    serve(server, Some(XNET), 64 * MIB);
    let sender = xnet_client(client).await;
    let mut unopened = Vec::new();
    for _ in 0..20 {
        unopened.push(open(&sender).await);
    }
    assert!(unread(&mut unopened).await.iter().all(|&n| n == 256 * KIB));

    let mut fast = Vec::new();
    for _ in 0..4 {
        let mut body = open(&sender).await;
        read(&mut body, 16 * MIB).await;
        fast.push(body);
    }
    let held: usize = unread(&mut fast).await.iter().sum();
    assert!(held > 4 * 256 * KIB, "{held}");
    assert!(held <= 4 * 256 * KIB + SHARED, "{held}");

    let mut beside = open(&sender).await;
    read(&mut beside, 16 * MIB).await;
}

#[tokio::test(start_paused = true)]
async fn an_ended_download_gives_its_growth_to_the_next() {
    let (client, server) = link(Duration::from_millis(50));
    serve(server, Some(XNET), 16 * MIB);
    let sender = xnet_client(client).await;
    for _ in 0..3 {
        let start = Instant::now();
        read(&mut open(&sender).await, 16 * MIB).await;
        assert!(start.elapsed() < Duration::from_millis(1100));
    }
}

#[tokio::test(start_paused = true)]
async fn a_slow_reader_never_grows() {
    let (client, server) = link(Duration::from_millis(50));
    serve(server, Some(XNET), 64 * MIB);
    let sender = xnet_client(client).await;
    let mut body = open(&sender).await;
    for _ in 0..100 {
        read(&mut body, 1).await;
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(unread(std::slice::from_mut(&mut body)).await[0] <= 256 * KIB);
}

#[tokio::test(start_paused = true)]
async fn clients_that_credit_late_are_not_capped() {
    for (stream, connection) in [(4, 16), (6, 15), (12, 12), (4, 1024)] {
        let (client, server) = link(Duration::from_millis(50));
        serve(server, Some(XNET), 64 * MIB);
        let sender = connect(client, stream * MIB, connection * MIB, false).await;
        let mut body = open(&sender).await;
        let held = unread(std::slice::from_mut(&mut body)).await[0];
        assert_eq!(held, stream * MIB);
        read(&mut body, 64 * MIB).await;
    }
}

#[tokio::test(start_paused = true)]
async fn a_client_crediting_within_half_its_window_downloads_beside_stopped_ones() {
    for stream in [64 * KIB, 512 * KIB, 4 * MIB, 16 * MIB] {
        let (client, server) = link(Duration::from_millis(50));
        let shared = SHARED as u32;
        serve(server, Some(SendCap::HalfWindow { shared }), 64 * MIB);
        let sender = connect(client, stream, 1 << 30, false).await;
        let mut stopped = Vec::new();
        for _ in 0..4 {
            stopped.push(open(&sender).await);
        }
        let most = stream.min((stream / 2 + 16 * KIB).max(256 * KIB));
        assert!(unread(&mut stopped).await.iter().all(|&n| n == most));
        read(&mut open(&sender).await, 64 * MIB).await;
    }
}

fn pool(bytes: usize) -> &'static AtomicUsize {
    Box::leak(Box::new(AtomicUsize::new(bytes)))
}

async fn growing_client(
    io: DuplexStream,
    pool: &'static AtomicUsize,
) -> client::SendRequest<Bytes> {
    let (sender, mut connection) = client::Builder::new()
        .connection_window_on_receive(true)
        .handshake(io)
        .await
        .unwrap();
    connection.grow_receive_windows(WindowGrowth {
        stream: 4 << 20,
        connection: 16 << 20,
        pool,
    });
    tokio::spawn(connection);
    sender
}

#[tokio::test(start_paused = true)]
async fn only_the_stream_that_is_read_grows_its_receive_window() {
    let (client, server) = link(Duration::from_millis(50));
    serve(server, None, 64 * MIB);
    let sender = growing_client(client, pool(16 * MIB)).await;
    let mut stopped = Vec::new();
    for _ in 0..127 {
        stopped.push(open(&sender).await);
    }
    let start = Instant::now();
    let mut fast = open(&sender).await;
    read(&mut fast, 48 * MIB).await;
    assert!(
        start.elapsed() < Duration::from_secs(2),
        "{:?}",
        start.elapsed()
    );
    assert!(unread(&mut stopped).await.iter().all(|&n| n <= 65_535));
    let held = unread(std::slice::from_mut(&mut fast)).await[0];
    assert!(held <= 4 * MIB, "{held}");
}

#[tokio::test(start_paused = true)]
async fn eight_streams_grow_over_a_long_round_trip() {
    let (client, server) = link(Duration::from_millis(200));
    serve(server, None, 8 * MIB);
    let sender = growing_client(client, pool(16 * MIB)).await;
    let start = Instant::now();
    let mut readers = Vec::new();
    for _ in 0..8 {
        let mut body = open(&sender).await;
        readers.push(tokio::spawn(async move { read(&mut body, 8 * MIB).await }));
    }
    for reader in readers {
        reader.await.unwrap();
    }
    assert!(
        start.elapsed() < Duration::from_secs(6),
        "{:?}",
        start.elapsed()
    );
}

#[tokio::test(start_paused = true)]
async fn a_reader_in_bursts_grows_and_a_steady_slow_one_does_not() {
    for (pause, size, grows) in [(3000, 65_535, true), (400, 1, false)] {
        let (client, server) = link(Duration::from_millis(50));
        serve(server, None, 64 * MIB);
        let sender = growing_client(client, pool(16 * MIB)).await;
        let mut body = open(&sender).await;
        for _ in 0..20 {
            tokio::time::sleep(Duration::from_millis(pause)).await;
            read(&mut body, size).await;
        }
        let held = unread(std::slice::from_mut(&mut body)).await[0];
        assert_eq!(held > 65_535, grows, "{held}");
    }
}

#[tokio::test(start_paused = true)]
async fn connections_share_one_pool_and_streams_give_it_back() {
    let shared = pool(MIB);
    let mut connections = Vec::new();
    for _ in 0..8 {
        let (client, server) = link(Duration::from_millis(50));
        serve(server, None, 64 * MIB);
        let sender = growing_client(client, shared).await;
        let mut body = open(&sender).await;
        read(&mut body, 8 * MIB).await;
        connections.push((sender, body));
    }
    let mut held = 0;
    for (_, body) in &mut connections {
        held += unread(std::slice::from_mut(body)).await[0];
    }
    assert!(held > 8 * 65_535, "{held}");
    assert!(held <= 8 * 65_535 + MIB, "{held}");
    connections.truncate(4);
    for (_, body) in &mut connections {
        read(body, MIB / 2).await;
    }
    drop(connections);
    tokio::time::sleep(SETTLED).await;
    assert_eq!(shared.load(Relaxed), MIB);
}

#[tokio::test(start_paused = true)]
async fn a_reader_that_slows_down_gives_its_growth_back() {
    let shared = pool(16 * MIB);
    let (client, server) = link(Duration::from_millis(50));
    serve(server, None, 64 * MIB);
    let sender = growing_client(client, shared).await;
    let mut body = open(&sender).await;
    read(&mut body, 16 * MIB).await;
    assert!(shared.load(Relaxed) < 14 * MIB);
    for _ in 0..200 {
        tokio::time::sleep(Duration::from_millis(200)).await;
        read(&mut body, 16 * KIB).await;
    }
    assert!(shared.load(Relaxed) > 15 * MIB + 512 * KIB);
}
