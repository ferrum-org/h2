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
