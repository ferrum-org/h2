use crate::{client, server, ReceiveBudget, RecvStream, SendStream};

use bytes::Bytes;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::Arc;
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
    mbit: usize,
) {
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<(Instant, Vec<u8>)>();
    tokio::spawn(async move {
        let mut buf = vec![0; 16 * KIB];
        let mut free_at = Instant::now();
        while let Ok(n @ 1..) = from.read(&mut buf).await {
            free_at = free_at.max(Instant::now()) + Duration::from_nanos((n * 8000 / mbit) as u64);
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

pub(crate) fn slow_link(round_trip: Duration, mbit: usize) -> (DuplexStream, DuplexStream) {
    any_link(watch::channel(round_trip).1, mbit)
}

pub(crate) fn changing_link(round_trip: watch::Receiver<Duration>) -> (DuplexStream, DuplexStream) {
    any_link(round_trip, 400)
}

fn any_link(round_trip: watch::Receiver<Duration>, mbit: usize) -> (DuplexStream, DuplexStream) {
    let (client, client_end) = tokio::io::duplex(16 * KIB);
    let (server, server_end) = tokio::io::duplex(16 * KIB);
    let (client_read, client_write) = tokio::io::split(client_end);
    let (server_read, server_write) = tokio::io::split(server_end);
    one_way(client_read, server_write, round_trip.clone(), mbit);
    one_way(server_read, client_write, round_trip, mbit);
    (client, server)
}

pub(crate) async fn send_all(mut send: SendStream<Bytes>, size: usize, end: bool) {
    send.send_data(Bytes::from(vec![0; size]), end).unwrap();
    let _ = std::future::poll_fn(|cx| send.poll_reset(cx)).await;
}

pub(crate) fn serve(io: DuplexStream, size: usize) {
    tokio::spawn(async move {
        let mut connection = server::handshake(io).await.unwrap();
        while let Some(Ok((_, mut respond))) = connection.accept().await {
            let send = respond.send_response(http::Response::new(()), false);
            tokio::spawn(send_all(send.unwrap(), size, true));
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

#[tokio::test(start_paused = true)]
async fn a_go_clients_download_keeps_its_speed_beside_those_it_stopped_reading() {
    let mut took = Vec::new();
    for stopped in [0, 1, 4, 16] {
        let (client, server) = link(Duration::from_millis(100));
        serve(server, 128 * MIB);
        let sender = xnet_client(client).await;
        let mut unread = Vec::new();
        for _ in 0..stopped {
            let mut body = open(&sender).await;
            read(&mut body, 16 * MIB).await;
            unread.push(body);
        }
        tokio::time::sleep(SETTLED).await;
        let mut body = open(&sender).await;
        let start = Instant::now();
        read(&mut body, 64 * MIB).await;
        took.push(start.elapsed());
    }
    assert!(took.iter().all(|t| *t < took[0] * 11 / 10), "{took:?}");
}

fn serve_in_turns(io: DuplexStream) {
    tokio::spawn(async move {
        let mut connection = server::handshake(io).await.unwrap();
        while let Some(Ok((_, mut respond))) = connection.accept().await {
            let mut send = (respond.send_response(http::Response::new(()), false)).unwrap();
            tokio::spawn(async move {
                loop {
                    send.reserve_capacity(4 * KIB);
                    let Some(Ok(room)) = std::future::poll_fn(|cx| send.poll_capacity(cx)).await
                    else {
                        return;
                    };
                    send.send_data(Bytes::from(vec![0; room]), false).unwrap();
                    tokio::task::yield_now().await;
                }
            });
        }
    });
}

#[tokio::test(start_paused = true)]
async fn downloads_that_share_a_small_connection_window_outgrow_it_on_a_far_path() {
    const PATH: usize = 40_000_000 / 8;
    let mut slow = Vec::new();
    for (round_trip, streams) in [(100, 16), (200, 6), (200, 64)] {
        let (client, server) = slow_link(Duration::from_millis(round_trip), 40);
        serve_in_turns(server);
        let (sender, mut connection) = client::Builder::new()
            .eager_window_updates(true)
            .receive_budget(&ReceiveBudget::new(64 * MIB))
            .handshake(client)
            .await
            .unwrap();
        connection.grow_receive_windows(16 * MIB as u32);
        tokio::spawn(connection);
        let got = Arc::new(AtomicUsize::new(0));
        for _ in 0..streams {
            let (sender, got) = (sender.clone(), got.clone());
            tokio::spawn(async move {
                let mut body = open(&sender).await;
                while let Some(Ok(data)) = body.data().await {
                    got.fetch_add(data.len(), Relaxed);
                    body.flow_control().release_capacity(data.len()).unwrap();
                }
            });
        }
        tokio::time::sleep(SETTLED).await;
        let before = got.load(Relaxed);
        tokio::time::sleep(SETTLED).await;
        let rate = (got.load(Relaxed) - before) / SETTLED.as_secs() as usize;
        if rate < PATH * 3 / 4 {
            slow.push((round_trip, streams, rate));
        }
    }
    assert!(slow.is_empty(), "{slow:?}");
}

#[tokio::test(start_paused = true)]
async fn a_sender_is_told_what_has_not_left_yet() {
    let (client, server) = link(Duration::from_millis(50));
    let (told, mut senders) = tokio::sync::mpsc::unbounded_channel();
    tokio::spawn(async move {
        let mut connection = server::handshake(server).await.unwrap();
        while let Some(Ok((_, mut respond))) = connection.accept().await {
            let send = respond.send_response(http::Response::new(()), false);
            let _ = told.send(send.unwrap());
        }
    });
    let sender = connect(client, 64 * KIB, MIB, false).await;
    let mut body = open(&sender).await;
    let mut send: SendStream<Bytes> = senders.recv().await.unwrap();
    assert_eq!(send.unsent(), 0);
    send.send_data(Bytes::from(vec![0; 100 * KIB]), false)
        .unwrap();
    assert_eq!(send.unsent(), 100 * KIB);
    tokio::time::sleep(SETTLED).await;
    assert_eq!(send.unsent(), 36 * KIB);
    read(&mut body, 100 * KIB).await;
    assert_eq!(send.unsent(), 0);
}
