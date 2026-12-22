use crate::{client, server, MemoryPool, RecvStream, SendStream, WindowGrowth};

use bytes::Bytes;
use std::sync::Arc;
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

async fn send_all(mut send: SendStream<Bytes>, size: usize, end: bool) {
    send.send_data(Bytes::from(vec![0; size]), end).unwrap();
    let _ = std::future::poll_fn(|cx| send.poll_reset(cx)).await;
}

fn serve(io: DuplexStream, growth: Option<usize>, size: usize) {
    serve_and(io, growth, size, true);
}

fn serve_and(io: DuplexStream, growth: Option<usize>, size: usize, end: bool) {
    tokio::spawn(async move {
        let mut builder = server::Builder::new();
        if let Some(growth) = growth {
            builder.go_send_growth(growth as u32);
        }
        let mut connection = builder.handshake::<_, Bytes>(io).await.unwrap();
        while let Some(Ok((_, mut respond))) = connection.accept().await {
            let send = respond.send_response(http::Response::new(()), false);
            tokio::spawn(send_all(send.unwrap(), size, end));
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

const SHARED: usize = 4 * MIB;

#[tokio::test(start_paused = true)]
async fn stopped_downloads_of_a_go_client_hold_256_kib_and_what_fast_ones_grew() {
    let (client, server) = link(Duration::from_millis(50));
    serve(server, Some(SHARED), 64 * MIB);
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
    serve(server, Some(SHARED), 16 * MIB);
    let sender = xnet_client(client).await;
    for _ in 0..3 {
        let start = Instant::now();
        read(&mut open(&sender).await, 16 * MIB).await;
        assert!(start.elapsed() < Duration::from_millis(1100));
    }
}

#[tokio::test(start_paused = true)]
async fn a_quiet_download_that_was_read_takes_nothing_from_its_neighbour() {
    let (client, server) = link(Duration::from_millis(200));
    serve_and(server, Some(SHARED), 32 * MIB, false);
    let sender = xnet_client(client).await;
    let mut quiet = Vec::new();
    let mut took = Vec::new();
    for _ in 0..4 {
        let start = Instant::now();
        let mut body = open(&sender).await;
        read(&mut body, 32 * MIB).await;
        took.push(start.elapsed());
        quiet.push(body);
        tokio::time::sleep(SETTLED).await;
    }
    assert!(took[3] < took[0] + Duration::from_millis(50), "{took:?}");
}

#[tokio::test(start_paused = true)]
async fn a_second_download_gets_its_share_beside_one_that_took_the_pool() {
    let (client, server) = link(Duration::from_millis(200));
    serve(server, Some(SHARED), 512 * MIB);
    let sender = xnet_client(client).await;
    let mut first = open(&sender).await;
    read(&mut first, 32 * MIB).await;
    let mut second = open(&sender).await;
    let until = Instant::now() + Duration::from_secs(10);
    let count = |mut body: RecvStream| async move {
        let mut got = 0;
        while let Ok(Some(chunk)) = tokio::time::timeout_at(until, body.data()).await {
            let n = chunk.unwrap().len();
            body.flow_control().release_capacity(n).unwrap();
            got += n;
        }
        got
    };
    read(&mut second, 1).await;
    let (first, second) = tokio::join!(tokio::spawn(count(first)), tokio::spawn(count(second)));
    let (first, second) = (first.unwrap(), second.unwrap());
    assert!(second * 2 > first, "{first} {second}");
}

#[tokio::test(start_paused = true)]
async fn a_slow_reader_never_grows() {
    let (client, server) = link(Duration::from_millis(50));
    serve(server, Some(SHARED), 64 * MIB);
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
        serve(server, Some(SHARED), 64 * MIB);
        let sender = connect(client, stream * MIB, connection * MIB, false).await;
        let mut body = open(&sender).await;
        let held = unread(std::slice::from_mut(&mut body)).await[0];
        assert_eq!(held, stream * MIB);
        read(&mut body, 64 * MIB).await;
    }
}

#[tokio::test(start_paused = true)]
async fn a_proxy_that_credits_once_a_quarter_of_its_window_is_left_never_stalls() {
    for (stream, connection) in [(1, 1), (4, 4), (16, 16)] {
        let (client, server) = link(Duration::from_millis(50));
        serve(server, Some(SHARED), 64 * MIB);
        let sender = connect(client, stream * MIB, connection * MIB, true).await;
        let mut body = open(&sender).await;
        let (mut left, mut owed) = (64 * MIB, 0);
        while left > 0 {
            let next = tokio::time::timeout(Duration::from_secs(20), body.data()).await;
            let chunk = next.expect("DATA stalled").unwrap().unwrap();
            left -= chunk.len();
            owed += chunk.len();
            if owed > stream * MIB / 4 * 3 {
                body.flow_control().release_capacity(owed).unwrap();
                owed = 0;
            }
        }
    }
}

fn pool(bytes: usize) -> Arc<MemoryPool> {
    MemoryPool::new(bytes)
}

async fn growing_client(io: DuplexStream, pool: &Arc<MemoryPool>) -> client::SendRequest<Bytes> {
    let (sender, mut connection) = client::Builder::new()
        .receive_pool(pool)
        .handshake(io)
        .await
        .unwrap();
    connection.grow_receive_windows(WindowGrowth {
        stream: 4 << 20,
        connection: 16 << 20,
    });
    tokio::spawn(connection);
    sender
}

#[tokio::test(start_paused = true)]
async fn only_the_stream_that_is_read_grows_its_receive_window() {
    let (client, server) = link(Duration::from_millis(50));
    serve(server, None, 64 * MIB);
    let sender = growing_client(client, &pool(32 * MIB)).await;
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
    let sender = growing_client(client, &pool(32 * MIB)).await;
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
        let sender = growing_client(client, &pool(32 * MIB)).await;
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
async fn quiet_streams_that_were_read_leave_the_pool_whole() {
    let shared = pool(8 * MIB);
    let mut quiet = Vec::new();
    let mut took = Vec::new();
    for _ in 0..12 {
        let (client, server) = link(Duration::from_millis(50));
        serve_and(server, None, 32 * MIB, false);
        let sender = growing_client(client, &shared).await;
        let start = Instant::now();
        let mut body = open(&sender).await;
        read(&mut body, 32 * MIB).await;
        took.push(start.elapsed());
        quiet.push((sender, body));
        assert_eq!(shared.free(), 8 * MIB);
    }
    assert!(took[11] < took[0] + Duration::from_millis(50), "{took:?}");
}

#[tokio::test(start_paused = true)]
async fn a_full_pool_takes_growth_back_from_those_that_read_and_ends_with_its_holder() {
    let shared = pool(5 * MIB);
    let (client, server) = link(Duration::from_millis(50));
    serve(server, None, 64 * MIB);
    let sender = growing_client(client, &shared).await;
    let mut stopped = open(&sender).await;
    read(&mut stopped, 16 * MIB).await;
    let mut other = open(&sender).await;
    read(&mut other, 16 * MIB).await;
    let held = unread(std::slice::from_mut(&mut stopped)).await[0];
    assert!(held > 2 * MIB, "{held}");
    read(&mut other, 32 * MIB).await;
    let held = unread(std::slice::from_mut(&mut other)).await[0];
    assert!((1..=65_535).contains(&held), "{held}");
    drop((stopped, other));
    tokio::time::sleep(SETTLED).await;
    assert_eq!(shared.free(), 5 * MIB);
}

const CONNECTION: usize = 4 * MIB;

async fn pooled_client(io: DuplexStream, pool: &Arc<MemoryPool>) -> client::SendRequest<Bytes> {
    let (sender, connection) = client::Builder::new()
        .initial_window_size(MIB as u32)
        .initial_connection_window_size(CONNECTION as u32)
        .receive_pool(pool)
        .handshake(io)
        .await
        .unwrap();
    tokio::spawn(connection);
    sender
}

fn is_reset(result: Option<Result<Bytes, crate::Error>>) -> bool {
    matches!(result, Some(Err(e)) if e.reason() == Some(crate::Reason::ENHANCE_YOUR_CALM))
}

#[tokio::test(start_paused = true)]
async fn stopped_streams_never_fill_the_pool_nor_stop_a_neighbour() {
    let shared = pool(16 * MIB);
    let mut connections = Vec::new();
    for _ in 0..3 {
        let (client, server) = link(Duration::from_millis(50));
        serve(server, None, 64 * MIB);
        let sender = pooled_client(client, &shared).await;
        let mut stopped = Vec::new();
        for _ in 0..40 {
            stopped.push(open(&sender).await);
        }
        tokio::time::sleep(SETTLED).await;
        assert!(shared.free() > 0);
        read(&mut open(&sender).await, 16 * MIB).await;
        connections.push((sender, stopped));
    }
    let mut alone = Vec::new();
    for (sender, stopped) in &mut connections {
        read(&mut open(sender).await, 16 * MIB).await;
        alone.push(unread(stopped).await.iter().sum::<usize>());
    }
    assert!(alone[0] > 8 * MIB, "{alone:?}");
    assert!(alone.iter().sum::<usize>() < 16 * MIB, "{alone:?}");
    let mut reset = 0;
    for body in &mut connections[0].1 {
        reset += is_reset(body.data().await) as usize;
    }
    assert!((1..40).contains(&reset), "{reset}");
    drop(connections);
    tokio::time::sleep(SETTLED).await;
    assert_eq!(shared.free(), 16 * MIB);
}

#[tokio::test(start_paused = true)]
async fn uploads_one_client_stopped_leave_another_its_growth() {
    let shared = pool(32 * MIB);
    let (client, server) = link(Duration::from_millis(50));
    serve(server, None, 64 * MIB);
    let greedy = growing_client(client, &shared).await;
    let mut stopped = Vec::new();
    for _ in 0..12 {
        let mut body = open(&greedy).await;
        read(&mut body, 16 * MIB).await;
        stopped.push(body);
        tokio::time::sleep(SETTLED).await;
    }
    let held: usize = unread(&mut stopped).await.iter().sum();
    assert!(held > 16 * MIB && held <= 24 * MIB, "{held}");

    let mut took = Vec::new();
    for shared in [shared, pool(32 * MIB)] {
        let (client, server) = link(Duration::from_millis(200));
        serve(server, None, 64 * MIB);
        let other = growing_client(client, &shared).await;
        let start = Instant::now();
        read(&mut open(&other).await, 48 * MIB).await;
        took.push(start.elapsed());
    }
    assert!(took[0] < took[1] + Duration::from_millis(50), "{took:?}");
}

async fn echo(mut body: RecvStream, mut send: SendStream<Bytes>) {
    while let Some(Ok(chunk)) = body.data().await {
        let size = chunk.len();
        send.reserve_capacity(size);
        while send.capacity() < size {
            if !matches!(
                std::future::poll_fn(|cx| send.poll_capacity(cx)).await,
                Some(Ok(_))
            ) {
                return;
            }
        }
        send.send_data(chunk, false).unwrap();
        body.flow_control().release_capacity(size).unwrap();
    }
}

#[tokio::test(start_paused = true)]
async fn echoes_past_their_share_go_on_once_the_client_reads() {
    const TUNNELS: usize = 12;
    let shared = pool(64 * MIB);
    let (client, io) = link(Duration::from_millis(50));
    let given = shared.clone();
    tokio::spawn(async move {
        let mut connection = server::Builder::new()
            .initial_connection_window_size(i32::MAX as u32)
            .receive_pool(&given)
            .handshake::<_, Bytes>(io)
            .await
            .unwrap();
        connection.grow_receive_windows(WindowGrowth {
            stream: 4 << 20,
            connection: i32::MAX as u32,
        });
        while let Some(Ok((request, mut respond))) = connection.accept().await {
            let send = respond.send_response(http::Response::new(()), false);
            tokio::spawn(echo(request.into_body(), send.unwrap()));
        }
    });
    let sender = xnet_client(client).await;
    let mut echoes = tokio::task::JoinSet::new();
    for _ in 0..TUNNELS {
        let mut sender = sender.clone().ready().await.unwrap();
        let request = http::Request::post("http://example.test/").body(());
        let (response, send) = sender.send_request(request.unwrap(), false).unwrap();
        echoes.spawn(async move {
            tokio::spawn(send_all(send, 17 * MIB, false));
            let mut body = response.await.unwrap().into_body();
            read(&mut body, 4 * MIB).await;
            tokio::time::sleep(SETTLED).await;
            read(&mut body, 12 * MIB).await;
        });
    }
    tokio::time::sleep(SETTLED).await;
    assert!(shared.free() < 32 * MIB, "{}", shared.free());
    while let Some(done) = echoes.join_next().await {
        done.unwrap();
    }
}
