use crate::growth_tests::{connect, open, read, unread, KIB, MIB, SETTLED};
use crate::{client, server, RecvStream, SendStream, UnreadOwner, UnreadShare};

use bytes::Bytes;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream, ReadHalf, WriteHalf};
use tokio::sync::{mpsc, Semaphore};
use tokio::time::Instant;

const SHARE: usize = 20 * MIB;
const CHUNK: usize = 64 * KIB;
const FAR: Duration = Duration::from_millis(100);

const MBIT: usize = 300;

fn one_way(mut from: ReadHalf<DuplexStream>, mut to: WriteHalf<DuplexStream>, trip: Duration) {
    let path = MBIT * 125 * trip.as_millis() as usize;
    let room = Arc::new(Semaphore::new(path * 5 / 4 + 128 * KIB));
    let (tx, mut rx) = mpsc::unbounded_channel::<(Instant, Vec<u8>)>();
    let sent = room.clone();
    tokio::spawn(async move {
        let mut buf = vec![0; 16 * KIB];
        let mut free_at = Instant::now();
        while let Ok(n @ 1..) = from.read(&mut buf).await {
            sent.acquire_many(n as u32).await.unwrap().forget();
            free_at = free_at.max(Instant::now()) + Duration::from_nanos((n * 8000 / MBIT) as u64);
            let _ = tx.send((free_at + trip / 2, buf[..n].to_vec()));
        }
    });
    tokio::spawn(async move {
        while let Some((at, bytes)) = rx.recv().await {
            tokio::time::sleep_until(at).await;
            if to.write_all(&bytes).await.is_err() {
                return;
            }
            let room = room.clone();
            tokio::spawn(async move {
                tokio::time::sleep(trip / 2).await;
                room.add_permits(bytes.len());
            });
        }
        let _ = to.shutdown().await;
    });
}

fn link(round_trip: Duration) -> (DuplexStream, DuplexStream) {
    let (client, client_end) = tokio::io::duplex(16 * KIB);
    let (server, server_end) = tokio::io::duplex(16 * KIB);
    let (client_read, client_write) = tokio::io::split(client_end);
    let (server_read, server_write) = tokio::io::split(server_end);
    one_way(client_read, server_write, round_trip);
    one_way(server_read, client_write, round_trip);
    (client, server)
}

fn serve(io: DuplexStream, size: usize, share: Option<Arc<UnreadShare>>) {
    tokio::spawn(async move {
        let mut builder = server::Builder::new();
        builder.max_concurrent_streams(1000);
        let handshake = builder.hold_unread(SHARE).handshake(io);
        let mut connection = handshake.await.unwrap();
        while let Some(Ok((_, mut respond))) = connection.accept().await {
            let mut send = (respond.send_response(http::Response::new(()), false)).unwrap();
            if let Some(share) = &share {
                let owner = UnreadOwner::default();
                owner.set(share.clone()).unwrap();
                send.unread_counts_for(owner);
            }
            tokio::spawn(write(send, size));
        }
    });
}

/// A relay hands on what it has just read, once the last of it is sent.
fn relay(io: DuplexStream, size: usize, share: Arc<UnreadShare>) {
    tokio::spawn(async move {
        let mut builder = server::Builder::new();
        builder.max_concurrent_streams(1000);
        let handshake = builder.hold_unread(SHARE).handshake(io);
        let mut connection = handshake.await.unwrap();
        while let Some(Ok((_, mut respond))) = connection.accept().await {
            let mut send = (respond.send_response(http::Response::new(()), false)).unwrap();
            let owner = UnreadOwner::default();
            owner.set(share.clone()).unwrap();
            send.unread_counts_for(owner);
            tokio::spawn(async move {
                for _ in 0..size / CHUNK {
                    let _ = send.send_data(Bytes::from(vec![0; CHUNK]), false);
                    while send.unsent() > 0 {
                        tokio::time::sleep(Duration::from_micros(200)).await;
                    }
                    tokio::time::sleep(Duration::from_micros(200)).await;
                }
            });
        }
    });
}

async fn write(mut send: SendStream<Bytes>, size: usize) {
    for _ in 0..size / CHUNK {
        send.reserve_capacity(1);
        send.reserve_capacity(0);
        if (send.send_data(Bytes::from(vec![0; CHUNK]), false)).is_err() {
            return;
        }
        while send.unsent() > 0 {
            send.reserve_capacity(1);
            send.reserve_capacity(0);
            tokio::time::sleep(Duration::from_micros(200)).await;
        }
    }
    let _ = send.send_data(Bytes::new(), true);
}

#[derive(Clone, Copy, Debug)]
enum Credit {
    AsRead,
    HalfWindow,
}

async fn a_client(io: DuplexStream, credit: Credit) -> client::SendRequest<Bytes> {
    match credit {
        Credit::AsRead => connect(io, 4 * MIB, (1 << 30) + 65_535, true).await,
        Credit::HalfWindow => connect(io, 6 * MIB, 1 << 30, false).await,
    }
}

async fn read_together(bodies: Vec<RecvStream>, size: usize) -> Vec<RecvStream> {
    let read = bodies.into_iter().map(|mut body| {
        tokio::spawn(async move {
            read(&mut body, size).await;
            body
        })
    });
    let mut bodies = Vec::new();
    for body in read.collect::<Vec<_>>() {
        bodies.push(body.await.unwrap());
    }
    bodies
}

async fn open_all(sender: &client::SendRequest<Bytes>, count: usize) -> Vec<RecvStream> {
    let mut bodies = Vec::new();
    for _ in 0..count {
        bodies.push(open(sender).await);
    }
    bodies
}

#[tokio::test(start_paused = true)]
async fn what_a_go_client_stopped_reading_stays_small() {
    for (connections, streams) in [(1, 12), (1, 32), (1, 64), (3, 21)] {
        let share = UnreadShare::new(SHARE);
        let mut bodies = Vec::new();
        let mut senders = Vec::new();
        for _ in 0..connections {
            let (client, server) = link(FAR);
            serve(server, 64 * MIB, Some(share.clone()));
            let sender = a_client(client, Credit::AsRead).await;
            bodies.extend(open_all(&sender, streams).await);
            senders.push(sender);
        }
        let mut bodies = read_together(bodies, 4 * MIB).await;
        let unread: usize = unread(&mut bodies).await.iter().sum();
        assert!(unread < SHARE, "{connections}x{streams}: {unread}");
        drop(bodies);
        tokio::time::sleep(SETTLED).await;
        assert_eq!(share.held(), 0, "{connections}x{streams} {share:?}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_client_that_reads_much_at_once_still_returns_credit_as_it_reads() {
    let (client, server) = link(FAR);
    serve(server, 256 * MIB, None);
    let sender = a_client(client, Credit::AsRead).await;
    let mut bodies = open_all(&sender, 32).await;
    for turn in 0..20 {
        for body in &mut bodies {
            read(body, 64 * KIB).await;
        }
        tokio::time::sleep(Duration::from_millis(100 * (turn % 3))).await;
    }
    let mut bodies = read_together(bodies, 4 * MIB).await;
    let unread: usize = unread(&mut bodies).await.iter().sum();
    assert!(unread < SHARE, "{unread}");
}

#[tokio::test(start_paused = true)]
async fn a_client_that_waits_for_half_its_window_never_stalls() {
    for (stopped, live) in [(0, 1), (0, 16), (4, 4), (8, 1), (16, 1), (16, 3)] {
        let (client, server) = link(FAR);
        serve(server, 40 * MIB, None);
        let sender = a_client(client, Credit::HalfWindow).await;
        let mut idle = Vec::new();
        for n in 0..stopped {
            let mut body = open(&sender).await;
            read(&mut body, 8 * MIB + n * 250 * KIB).await;
            idle.push(body);
        }
        let bodies = open_all(&sender, live).await;
        read_together(bodies, 40 * MIB).await;
    }
}

#[tokio::test(start_paused = true)]
async fn what_does_not_fit_waits_until_others_are_read() {
    let (client, server) = link(FAR);
    serve(server, 16 * MIB, None);
    let sender = a_client(client, Credit::HalfWindow).await;
    let mut bodies = open_all(&sender, 48).await;
    let unread: usize = unread(&mut bodies).await.iter().sum();
    assert!(unread < 64 * MIB, "{unread}");
    read_together(bodies, 16 * MIB).await;
}

#[tokio::test(start_paused = true)]
async fn downloads_are_as_fast_beside_those_a_client_stopped_reading() {
    let mut slow = Vec::new();
    for credit in [Credit::AsRead, Credit::HalfWindow] {
        for round_trip in [20, 100, 200] {
            let mut took = Vec::new();
            for (is_held, stopped) in [(false, 0), (true, 0), (true, 1), (true, 4), (true, 12)] {
                let (client, server) = link(Duration::from_millis(round_trip));
                match is_held {
                    true => serve(server, 256 * MIB, None),
                    false => crate::growth_tests::serve(server, 256 * MIB),
                }
                let sender = a_client(client, credit).await;
                let bodies = open_all(&sender, stopped).await;
                let _idle = read_together(bodies, 8 * MIB).await;
                let mut body = open(&sender).await;
                let start = Instant::now();
                read(&mut body, 128 * MIB).await;
                took.push(start.elapsed().as_millis());
            }
            took.pop_if(|_| matches!(credit, Credit::HalfWindow));
            if took.iter().any(|t| *t > took[0] * 4 / 3) {
                slow.push((credit, round_trip, took));
            }
        }
    }
    assert!(slow.is_empty(), "{slow:#?}");
}

#[tokio::test(start_paused = true)]
async fn a_client_that_raises_its_window_waits_for_a_larger_step() {
    let (client, server) = link(FAR);
    serve(server, 40 * MIB, None);
    let (sender, mut connection) = client::Builder::new()
        .initial_window_size(64 * KIB as u32)
        .initial_connection_window_size(1 << 30)
        .handshake(client)
        .await
        .unwrap();
    let (raise, raised) = tokio::sync::oneshot::channel();
    tokio::spawn(async move {
        tokio::select! {
            _ = &mut connection => return,
            _ = raised => connection.set_initial_window_size(4 * MIB as u32).unwrap(),
        }
        let _ = connection.await;
    });
    let bodies = read_together(open_all(&sender, 4).await, MIB).await;
    raise.send(()).unwrap();
    read_together(bodies, 30 * MIB).await;
}

#[tokio::test(start_paused = true)]
async fn a_download_goes_on_beside_more_stopped_ones_than_the_share_has_steps_for() {
    for credit in [Credit::AsRead, Credit::HalfWindow] {
        let share = UnreadShare::new(SHARE);
        let (client, server) = link(Duration::from_millis(40));
        serve(server, 200 * MIB, Some(share.clone()));
        let sender = a_client(client, credit).await;
        let mut stopped = Vec::new();
        for _ in 0..32 {
            let body = open_all(&sender, 1).await.remove(0);
            stopped.push(tokio::spawn(read_then_stop(body, 4 * MIB)));
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        let mut live = open_all(&sender, 1).await.remove(0);
        let mut read = 0;
        let started = tokio::time::Instant::now();
        while started.elapsed() < Duration::from_secs(30) {
            let data = tokio::time::timeout(Duration::from_secs(30), live.data());
            let Some(data) = data.await.expect("the live one stalled") else {
                break;
            };
            let data = data.unwrap();
            live.flow_control().release_capacity(data.len()).unwrap();
            read += data.len();
        }
        assert!(share.held() < SHARE * 3 / 2);
        assert!(read > 30 * MIB, "{credit:?}: {read}");
    }
}

async fn read_then_stop(mut body: RecvStream, size: usize) -> RecvStream {
    let mut read = 0;
    while read < size {
        let data = body.data().await.unwrap().unwrap();
        body.flow_control().release_capacity(data.len()).unwrap();
        read += data.len();
    }
    body
}

/// Chromium gives credit for half its window, and every 5 s for what was read.
#[tokio::test(start_paused = true)]
async fn credit_a_client_gives_by_the_clock_is_no_step() {
    goes_on_as(crate::BrowserCredit::Chrome, 6 * MIB, 0).await;
}

#[tokio::test(start_paused = true)]
async fn credit_a_client_gives_on_arrival_leaves_nothing_unread() {
    goes_on_as(crate::BrowserCredit::Firefox, 128 * KIB, 12 * MIB).await;
}

async fn goes_on_as(credit: crate::BrowserCredit, window: usize, boost: usize) {
    let (client, server) = link(Duration::from_millis(40));
    tokio::spawn(async move {
        let mut builder = server::Builder::new();
        builder.hold_unread(SHARE);
        let mut connection = builder.handshake::<_, Bytes>(server).await.unwrap();
        while let Some(Ok((_, mut respond))) = connection.accept().await {
            let mut send = (respond.send_response(http::Response::new(()), false)).unwrap();
            tokio::spawn(async move {
                let start = Instant::now();
                while send.send_data(vec![0; CHUNK].into(), false).is_ok() {
                    let is_slow = start.elapsed() < Duration::from_secs(6);
                    let pause = if is_slow { 140 } else { 70 };
                    tokio::time::sleep(Duration::from_millis(pause)).await;
                }
            });
        }
    });
    let browser = crate::BrowserReceive {
        credit,
        stream_boost: boost as u32,
        header_list: None,
    };
    let mut builder = crate::with_browser_receive(browser, client::Builder::new);
    builder.initial_window_size(window as u32);
    builder.initial_connection_window_size(1 << 30);
    let handshake = builder.handshake::<_, Bytes>(client);
    let (sender, connection) = handshake.await.unwrap();
    tokio::spawn(connection);
    let bodies = open_all(&sender, 4).await;
    let reads = bodies.into_iter().map(|mut body| {
        tokio::spawn(async move {
            let mut longest = Duration::ZERO;
            for _ in 0..32 * MIB / CHUNK {
                let start = Instant::now();
                read(&mut body, CHUNK).await;
                longest = longest.max(start.elapsed());
            }
            longest
        })
    });
    for read in reads.collect::<Vec<_>>() {
        assert!(read.await.unwrap() < Duration::from_millis(500));
    }
}

#[tokio::test(start_paused = true)]
async fn downloads_still_read_go_on_when_others_beside_them_stop() {
    let share = UnreadShare::new(SHARE);
    let (stopped, mut stops) = mpsc::unbounded_channel();
    let mut senders = Vec::new();
    for _ in 0..3 {
        let (client, server) = link(FAR);
        relay(server, 64 * MIB, share.clone());
        let sender = a_client(client, Credit::HalfWindow).await;
        for mut body in open_all(&sender, 11).await {
            let stopped = stopped.clone();
            tokio::spawn(async move {
                let mut left = 4 * MIB;
                while left > 0 {
                    let data = body.data().await.unwrap().unwrap();
                    (body.flow_control().release_capacity(data.len())).unwrap();
                    left = left.saturating_sub(data.len());
                }
                stopped.send(body).unwrap();
            });
        }
        senders.push(sender);
    }
    tokio::time::sleep(Duration::from_secs(20)).await;
    let mut bodies = Vec::new();
    while let Ok(body) = stops.try_recv() {
        bodies.push(body);
    }
    let unread: usize = unread(&mut bodies).await.iter().sum();
    let count = bodies.len();
    let fit = SHARE / (3 * MIB / 2);
    assert!(count > fit, "{count} of 33 were read, {unread} is unread");
}

#[tokio::test(start_paused = true)]
async fn a_client_that_raises_its_window_keeps_no_more_of_what_it_stopped() {
    let (client, server) = link(FAR);
    serve(server, 40 * MIB, None);
    let (sender, mut connection) = client::Builder::new()
        .initial_window_size(MIB as u32)
        .initial_connection_window_size(1 << 30)
        .eager_window_updates(true)
        .handshake(client)
        .await
        .unwrap();
    let (raise, raised) = tokio::sync::oneshot::channel();
    tokio::spawn(async move {
        tokio::select! {
            _ = &mut connection => return,
            _ = raised => connection.set_initial_window_size(4 * MIB as u32).unwrap(),
        }
        let _ = connection.await;
    });
    let mut bodies = read_together(open_all(&sender, 32).await, 2 * MIB).await;
    raise.send(()).unwrap();
    let unread: usize = unread(&mut bodies).await.iter().sum();
    assert!(unread < SHARE, "{unread}");
}
