use crate::{client, server, RecvStream, SendStream};

use bytes::Bytes;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream, ReadHalf, WriteHalf};
use tokio::sync::watch;
use tokio::time::Instant;

pub(crate) const KIB: usize = 1 << 10;
pub(crate) const MIB: usize = 1 << 20;
pub(crate) const SETTLED: Duration = Duration::from_secs(5);

fn one_way(
    mut from: ReadHalf<DuplexStream>,
    mut to: WriteHalf<DuplexStream>,
    delay: watch::Receiver<Duration>,
) {
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<(Instant, Vec<u8>)>();
    tokio::spawn(async move {
        let mut buf = vec![0; 16 * KIB];
        let mut free_at = Instant::now();
        while let Ok(n @ 1..) = from.read(&mut buf).await {
            free_at = free_at.max(Instant::now()) + Duration::from_micros(n as u64 / 50);
            let _ = tx.send((free_at + *delay.borrow() / 2, buf[..n].to_vec()));
        }
    });
    tokio::spawn(async move {
        while let Some((at, bytes)) = rx.recv().await {
            tokio::time::sleep_until(at).await;
            if to.write_all(&bytes).await.is_err() {
                return;
            }
        }
        let _ = to.shutdown().await;
    });
}

pub(crate) fn link(round_trip: Duration) -> (DuplexStream, DuplexStream) {
    changing_link(watch::channel(round_trip).1)
}

pub(crate) fn changing_link(round_trip: watch::Receiver<Duration>) -> (DuplexStream, DuplexStream) {
    let (client, client_end) = tokio::io::duplex(16 * KIB);
    let (server, server_end) = tokio::io::duplex(16 * KIB);
    let (client_read, client_write) = tokio::io::split(client_end);
    let (server_read, server_write) = tokio::io::split(server_end);
    one_way(client_read, server_write, round_trip.clone());
    one_way(server_read, client_write, round_trip);
    (client, server)
}

pub(crate) async fn send_all(mut send: SendStream<Bytes>, size: usize, end: bool) {
    send.send_data(Bytes::from(vec![0; size]), end).unwrap();
    let _ = std::future::poll_fn(|cx| send.poll_reset(cx)).await;
}

pub(crate) fn serve(io: DuplexStream, growth: Option<usize>, size: usize) {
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

pub(crate) async fn connect(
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

pub(crate) async fn open(sender: &client::SendRequest<Bytes>) -> RecvStream {
    let mut sender = sender.clone().ready().await.unwrap();
    let request = http::Request::get("http://example.test/").body(()).unwrap();
    let (response, _) = sender.send_request(request, true).unwrap();
    response.await.unwrap().into_body()
}

pub(crate) async fn read(body: &mut RecvStream, size: usize) {
    let mut left = size;
    while left > 0 {
        let next = tokio::time::timeout(Duration::from_secs(20), body.data()).await;
        let chunk = next.expect("DATA stalled").unwrap().unwrap();
        body.flow_control().release_capacity(chunk.len()).unwrap();
        left = left.saturating_sub(chunk.len());
    }
}

pub(crate) async fn unread(bodies: &mut [RecvStream]) -> Vec<usize> {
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
