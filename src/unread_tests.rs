use crate::growth_tests::{open, KIB, MIB, SETTLED};
use crate::{client, server, BrowserCredit, RecvStream, SendStream, UnreadOwner, UnreadShare};

use bytes::Bytes;
use std::ops::Range;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream, ReadHalf, WriteHalf};
use tokio::sync::{mpsc, Semaphore};
use tokio::time::{timeout, Instant};

const SHARE: usize = 20 * MIB;
const LEAST: usize = 192 * KIB;
const CHUNK: usize = 64 * KIB;
const FAR: Duration = Duration::from_millis(100);
const MBIT: usize = 300;
const HALF_SECOND: Duration = Duration::from_millis(500);

fn one_way(
    mut from: ReadHalf<DuplexStream>,
    mut to: WriteHalf<DuplexStream>,
    trip: Duration,
    lost: Range<Instant>,
) {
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
            let at = free_at + trip / 2;
            let at = if lost.contains(&at) { lost.end } else { at };
            let _ = tx.send((at, buf[..n].to_vec()));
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
    let now = Instant::now();
    link_lost(round_trip, now..now)
}

fn link_lost(round_trip: Duration, lost: Range<Instant>) -> (DuplexStream, DuplexStream) {
    let (client, client_end) = tokio::io::duplex(16 * KIB);
    let (server, server_end) = tokio::io::duplex(16 * KIB);
    let (client_read, client_write) = tokio::io::split(client_end);
    let (server_read, server_write) = tokio::io::split(server_end);
    one_way(client_read, server_write, round_trip, lost.clone());
    one_way(server_read, client_write, round_trip, lost);
    (client, server)
}

fn serve(io: DuplexStream, size: usize, share: Option<Arc<UnreadShare>>) {
    serve_slowly(io, (0, Duration::ZERO), size, share);
}

fn serve_slowly(
    io: DuplexStream,
    (mut slow, pause): (usize, Duration),
    size: usize,
    share: Option<Arc<UnreadShare>>,
) {
    tokio::spawn(async move {
        let mut builder = server::Builder::new();
        builder.max_concurrent_streams(1000);
        if share.is_some() {
            builder.hold_unread(SHARE);
        }
        let mut connection = builder.handshake(io).await.unwrap();
        while let Some(Ok((_, mut respond))) = connection.accept().await {
            let mut send = (respond.send_response(http::Response::new(()), false)).unwrap();
            if let Some(share) = &share {
                let owner = UnreadOwner::default();
                owner.set(share.clone()).unwrap();
                send.unread_counts_for(owner);
            }
            let pause = if slow > 0 { pause } else { Duration::ZERO };
            slow = slow.saturating_sub(1);
            tokio::spawn(write(send, size, pause));
        }
    });
}

async fn write(mut send: SendStream<Bytes>, size: usize, pause: Duration) {
    for _ in 0..size / CHUNK {
        if (send.send_data(Bytes::from(vec![0; CHUNK]), false)).is_err() {
            return;
        }
        while send.unsent() > 0 {
            tokio::time::sleep(Duration::from_micros(200)).await;
        }
        tokio::time::sleep(pause).await;
    }
    let _ = send.send_data(Bytes::new(), true);
}

#[derive(Clone, Copy, Debug)]
struct Credit {
    window: usize,
    step: usize,
}

const XNET: Credit = Credit {
    window: 4 * MIB,
    step: 4 * KIB,
};
const CHROMIUM: Credit = Credit {
    window: 6 * MIB,
    step: 3 * MIB - 96 * KIB + 1,
};
const NGINX: Credit = Credit {
    window: (1 << 31) - 1,
    step: 3 << 29,
};

impl Credit {
    async fn connect(self, io: DuplexStream) -> client::SendRequest<Bytes> {
        let (sender, connection) = client::Builder::new()
            .initial_window_size(self.window as u32)
            .initial_connection_window_size((1 << 31) - 1)
            .initial_max_send_streams(1000)
            .eager_window_updates(true)
            .handshake(io)
            .await
            .unwrap();
        tokio::spawn(connection);
        sender
    }

    async fn open(self, sender: &client::SendRequest<Bytes>) -> Download {
        Download {
            body: open(sender).await,
            step: self.step,
            owed: 0,
            took: 0,
        }
    }
}

struct Download {
    body: RecvStream,
    step: usize,
    owed: usize,
    took: usize,
}

impl Download {
    async fn next(&mut self) -> Option<usize> {
        let size = self.body.data().await?.unwrap().len();
        self.took += size;
        self.owed += size;
        if self.owed >= self.step {
            let owed = std::mem::take(&mut self.owed);
            self.body.flow_control().release_capacity(owed).unwrap();
            if self.step < 64 * KIB {
                tokio::task::yield_now().await;
            }
        }
        Some(size)
    }

    async fn read(&mut self, size: usize) {
        let until = self.took + size;
        while self.took < until {
            let next = timeout(Duration::from_secs(20), self.next()).await;
            next.unwrap_or_else(|_| panic!("stands after {} KiB", self.took / KIB))
                .expect("the end");
        }
    }

    async fn left_unread(&mut self) -> usize {
        let took = self.took;
        while let Ok(Some(_)) = timeout(Duration::from_millis(1), self.body.data())
            .await
            .map(|data| data.map(|data| self.took += data.unwrap().len()))
        {}
        self.took - took
    }
}

async fn all(downloads: Vec<Download>, size: impl Fn(usize) -> usize) -> Vec<Download> {
    let mut reads = Vec::new();
    for (n, mut download) in downloads.into_iter().enumerate() {
        let size = size(n);
        reads.push(tokio::spawn(async move {
            download.read(size).await;
            download
        }));
    }
    let mut downloads = Vec::new();
    for read in reads {
        downloads.push(read.await.unwrap());
    }
    downloads
}

async fn open_all(
    credit: Credit,
    sender: &client::SendRequest<Bytes>,
    count: usize,
) -> Vec<Download> {
    let mut downloads = Vec::new();
    for _ in 0..count {
        downloads.push(credit.open(sender).await);
    }
    downloads
}

#[tokio::test(start_paused = true)]
async fn what_a_go_client_stopped_reading_stays_small() {
    for (connections, streams) in [(1, 32), (1, 64), (3, 21)] {
        let share = UnreadShare::new(SHARE);
        let mut downloads = Vec::new();
        let mut senders = Vec::new();
        for _ in 0..connections {
            let (client, server) = link(FAR);
            serve(server, 64 * MIB, Some(share.clone()));
            let sender = XNET.connect(client).await;
            downloads.extend(open_all(XNET, &sender, streams).await);
            senders.push(sender);
        }
        let mut downloads = all(downloads, |n| 3 * MIB + n * 64 * KIB).await;
        tokio::time::sleep(SETTLED).await;
        let mut unread = 0;
        for download in &mut downloads {
            unread += download.left_unread().await;
        }
        let most = SHARE + connections * streams * LEAST;
        assert!(
            unread < most,
            "{connections}x{streams}: {} KiB",
            unread / KIB
        );
    }
}

#[tokio::test(start_paused = true)]
async fn downloads_stopped_beside_a_fast_one_are_sent_no_more_than_a_step() {
    let share = UnreadShare::new(SHARE);
    let (client, server) = link(Duration::from_millis(40));
    serve(server, 8192 * MIB, Some(share.clone()));
    let sender = CHROMIUM.connect(client).await;
    let mut live = CHROMIUM.open(&sender).await;
    let live = tokio::spawn(async move { while live.next().await.is_some() {} });
    let mut idle = Vec::new();
    for _ in 0..16 {
        let mut download = CHROMIUM.open(&sender).await;
        download.read(6 * MIB).await;
        idle.push(download);
        tokio::time::sleep(SETTLED).await;
    }
    live.abort();
    let mut unread = 0;
    for download in &mut idle {
        unread += download.left_unread().await;
    }
    let most = SHARE + 16 * CHROMIUM.step;
    assert!(unread < most, "{} KiB", unread / KIB);
}

#[tokio::test(start_paused = true)]
async fn downloads_left_before_the_first_credit_are_sent_no_more_than_half_a_window() {
    let (client, server) = link(FAR);
    serve(server, 64 * MIB, Some(UnreadShare::new(SHARE)));
    let sender = CHROMIUM.connect(client).await;
    let mut idle = open_all(CHROMIUM, &sender, 32).await;
    tokio::time::sleep(Duration::from_secs(20)).await;
    let mut unread = 0;
    for download in &mut idle {
        unread += download.left_unread().await;
    }
    let most = SHARE + 32 * (CHROMIUM.window / 2 + CHROMIUM.window / 64);
    assert!(unread < most, "{} KiB", unread / KIB);
}

#[tokio::test(start_paused = true)]
async fn a_long_download_through_nginx_never_stands() {
    let (client, server) = link(Duration::from_millis(40));
    serve(server, 2048 * MIB, Some(UnreadShare::new(SHARE)));
    let sender = NGINX.connect(client).await;
    let mut download = NGINX.open(&sender).await;
    download.read(1600 * MIB).await;
}

#[tokio::test(start_paused = true)]
async fn a_download_that_is_read_never_stands() {
    let halves = [512 * KIB, 6 * MIB, 32 * MIB, 64 * MIB].map(|window| Credit {
        window,
        step: window / 2,
    });
    let clients = [XNET, CHROMIUM, NGINX].into_iter().chain(halves);
    for credit in clients {
        for stopped in [0, 8, 32] {
            let share = UnreadShare::new(SHARE);
            let (client, server) = link(Duration::from_millis(40));
            serve(server, 256 * MIB, Some(share.clone()));
            let sender = credit.connect(client).await;
            let early = open_all(credit, &sender, 4).await;
            let idle = open_all(credit, &sender, stopped).await;
            let _idle = all(idle, |n| 3 * MIB + n * 200 * KIB).await;
            all(early, |_| 24 * MIB).await;
            let live = open_all(credit, &sender, 4).await;
            all(live, |_| 24 * MIB).await;
        }
    }
}

#[tokio::test(start_paused = true)]
async fn downloads_are_as_fast_as_without_the_share() {
    let mut slow = Vec::new();
    for credit in [XNET, CHROMIUM] {
        for round_trip in [20, 100, 200] {
            for live in [1, 4, 16] {
                let mut took = Vec::new();
                for is_held in [false, true] {
                    let (client, server) = link(Duration::from_millis(round_trip));
                    serve(server, 256 * MIB, is_held.then(|| UnreadShare::new(SHARE)));
                    let sender = credit.connect(client).await;
                    let start = Instant::now();
                    let mut reads = Vec::new();
                    for _ in 0..live {
                        let sender = sender.clone();
                        reads.push(tokio::spawn(async move {
                            credit.open(&sender).await.read(128 * MIB / live).await;
                        }));
                    }
                    for read in reads {
                        read.await.unwrap();
                    }
                    took.push(start.elapsed().as_millis());
                }
                if took[1] > took[0] * 5 / 4 {
                    slow.push((credit, round_trip, live, took));
                }
            }
        }
    }
    assert!(slow.is_empty(), "{slow:#?}");
}

#[tokio::test(start_paused = true)]
async fn a_client_that_raises_its_window_waits_for_a_larger_step() {
    let (client, server) = link(FAR);
    serve(server, 40 * MIB, Some(UnreadShare::new(SHARE)));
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
    let downloads = open_all(XNET, &sender, 12).await;
    let downloads = all(downloads, |_| MIB).await;
    raise.send(()).unwrap();
    all(downloads, |_| 30 * MIB).await;
}

#[tokio::test(start_paused = true)]
async fn credit_given_before_a_window_was_raised_is_no_proof_after_it() {
    let before = Credit {
        window: 256 * KIB,
        step: 16 * KIB,
    };
    let after = Credit {
        window: 16 * MIB,
        step: 4 * MIB,
    };
    for read in [900 * KIB, 4 * MIB] {
        let (client, server) = link(Duration::from_millis(40));
        serve(server, 64 * MIB, Some(UnreadShare::new(SHARE)));
        let (sender, mut connection) = client::Builder::new()
            .initial_window_size(before.window as u32)
            .initial_connection_window_size(1 << 30)
            .eager_window_updates(true)
            .handshake(client)
            .await
            .unwrap();
        let (raise, raised) = tokio::sync::oneshot::channel();
        tokio::spawn(async move {
            tokio::select! {
                _ = &mut connection => return,
                _ = raised => connection.set_initial_window_size(after.window as u32).unwrap(),
            }
            let _ = connection.await;
        });
        let downloads = open_all(before, &sender, 12).await;
        let mut downloads = all(downloads, |_| read).await;
        raise.send(()).unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;
        for _ in 0..16 {
            for download in &mut downloads {
                let _ = timeout(Duration::ZERO, download.next()).await;
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        for download in &mut downloads {
            download.step = after.step;
        }
        tokio::time::sleep(SETTLED).await;
        let mut live = downloads.split_off(8);
        live.extend(open_all(after, &sender, 4).await);
        all(live, |_| 30 * MIB).await;
    }
}

async fn chrome(client: DuplexStream) -> client::SendRequest<Bytes> {
    let browser = crate::BrowserReceive {
        credit: BrowserCredit::Chrome,
        stream_boost: 0,
        header_list: None,
    };
    let mut builder = crate::with_browser_receive(browser, client::Builder::new);
    builder.initial_window_size(6 * MIB as u32);
    builder.initial_connection_window_size(1 << 30);
    let handshake = builder.handshake::<_, Bytes>(client);
    let (sender, connection) = handshake.await.unwrap();
    tokio::spawn(connection);
    sender
}

async fn go_on_beside_stopped(credit: Credit, sender: &client::SendRequest<Bytes>, size: usize) {
    let _idle = open_all(credit, sender, 8).await;
    tokio::time::sleep(SETTLED).await;
    let live = open_all(credit, sender, 4).await;
    all(live, |_| size).await;
}

#[tokio::test(start_paused = true)]
async fn credit_given_by_the_clock_is_no_proof() {
    let (client, server) = link(Duration::from_millis(40));
    serve_slowly(
        server,
        (4, HALF_SECOND),
        256 * MIB,
        Some(UnreadShare::new(SHARE)),
    );
    let sender = chrome(client).await;
    let quiet = open_all(XNET, &sender, 4).await;
    let _quiet = all(quiet, |_| 2 * MIB).await;
    go_on_beside_stopped(XNET, &sender, 30 * MIB).await;
}

#[tokio::test(start_paused = true)]
async fn credit_a_lost_link_piled_up_is_no_proof() {
    for (from, seconds) in [
        (9900, 5),
        (9900, 6),
        (9900, 10),
        (9900, 15),
        (4000, 5),
        (4000, 15),
    ] {
        let from = Instant::now() + Duration::from_millis(from);
        let lost = from..from + Duration::from_secs(seconds);
        let (client, server) = link_lost(Duration::from_millis(40), lost.clone());
        serve_slowly(
            server,
            (2, HALF_SECOND),
            256 * MIB,
            Some(UnreadShare::new(SHARE)),
        );
        let sender = chrome(client).await;
        let before = XNET.open(&sender).await;
        tokio::time::sleep_until(from + Duration::from_millis(500)).await;
        let during = XNET.open(&sender).await;
        all(vec![before, during], |_| 3 * MIB).await;
        go_on_beside_stopped(XNET, &sender, 24 * MIB).await;
    }
}

#[tokio::test(start_paused = true)]
async fn credit_of_a_go_client_read_all_at_once_is_proof() {
    let now = Instant::now();
    let held = now + FAR..now + FAR * 20;
    let (client, server) = link_lost(FAR, held);
    serve(server, 64 * MIB, Some(UnreadShare::new(SHARE)));
    let sender = XNET.connect(client).await;
    let mut first = XNET.open(&sender).await;
    first.read(2 * MIB).await;
    tokio::time::sleep(SETTLED).await;
    let mut idle = open_all(XNET, &sender, 32).await;
    tokio::time::sleep(SETTLED).await;
    let mut unread = first.left_unread().await;
    for download in &mut idle {
        unread += download.left_unread().await;
    }
    let most = SHARE + 33 * LEAST;
    assert!(unread < most, "{} KiB", unread / KIB);
}

#[tokio::test(start_paused = true)]
async fn credit_given_by_the_clock_for_minutes_is_no_proof() {
    let (client, server) = link(Duration::from_millis(40));
    let pause = Duration::from_secs(4);
    serve_slowly(server, (1, pause), 256 * MIB, Some(UnreadShare::new(SHARE)));
    let sender = chrome(client).await;
    let mut slow = XNET.open(&sender).await;
    slow.read(16 * MIB).await;
    go_on_beside_stopped(XNET, &sender, 24 * MIB).await;
}

#[tokio::test(start_paused = true)]
async fn a_first_credit_smaller_than_the_step_is_no_proof() {
    for window in [MIB, 2 * MIB, 6 * MIB, 16 * MIB, 32 * MIB, (1 << 31) - 1] {
        for first in [1, 4 * KIB] {
            let (client, server) = link(Duration::from_millis(40));
            serve(server, 256 * MIB, Some(UnreadShare::new(SHARE)));
            let step = window / 2;
            let credit = Credit { window, step };
            let sender = credit.connect(client).await;
            let mut probe = Credit {
                step: first,
                ..credit
            }
            .open(&sender)
            .await;
            probe.next().await;
            go_on_beside_stopped(credit, &sender, window.min(16 * MIB) * 3).await;
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_client_that_credits_often_by_much_goes_on() {
    let (client, server) = link(Duration::from_millis(40));
    serve(server, 256 * MIB, Some(UnreadShare::new(SHARE)));
    let credit = Credit {
        window: 16 * MIB,
        step: MIB,
    };
    let sender = credit.connect(client).await;
    let _probe = all(open_all(credit, &sender, 1).await, |_| 100 * MIB).await;
    go_on_beside_stopped(credit, &sender, 24 * MIB).await;
}

#[tokio::test(start_paused = true)]
async fn a_client_that_credits_by_more_than_half_goes_on_after_a_small_credit() {
    let (client, server) = link(Duration::from_millis(40));
    serve(server, 256 * MIB, Some(UnreadShare::new(SHARE)));
    let credit = Credit {
        window: 16 * MIB,
        step: 12 * MIB,
    };
    let sender = credit.connect(client).await;
    let mut probe = credit.open(&sender).await;
    probe.read(12 * MIB).await;
    probe.step = KIB;
    probe.read(MIB).await;
    go_on_beside_stopped(credit, &sender, 40 * MIB).await;
}

#[tokio::test(start_paused = true)]
async fn a_client_that_changes_its_window_goes_on() {
    let paths: [&[usize]; 6] = [
        &[64 * KIB, 4 * MIB],
        &[6 * MIB, MIB],
        &[4 * MIB, 64 * KIB, 4 * MIB],
        &[MIB, 16 * MIB, 2 * MIB, 32 * MIB],
        &[4 * MIB, 0, 4 * MIB],
        &[64 * KIB, 256 * KIB, 512 * KIB, 2 * MIB, 16 * MIB],
    ];
    for is_eager in [false, true] {
        for path in paths {
            let (client, server) = link(Duration::from_millis(40));
            serve(server, 256 * MIB, Some(UnreadShare::new(SHARE)));
            let (sender, mut connection) = client::Builder::new()
                .initial_window_size(path[0] as u32)
                .initial_connection_window_size((1 << 31) - 1)
                .eager_window_updates(is_eager)
                .handshake(client)
                .await
                .unwrap();
            let (change, mut changes) = mpsc::unbounded_channel::<usize>();
            tokio::spawn(async move {
                loop {
                    tokio::select! {
                        _ = &mut connection => return,
                        Some(size) = changes.recv() => {
                            connection.set_initial_window_size(size as u32).unwrap();
                        }
                    }
                }
            });
            let mut live = open_all(XNET, &sender, 4).await;
            live = all(live, |_| 2 * MIB).await;
            let _idle = open_all(XNET, &sender, 8).await;
            for &size in &path[1..] {
                change.send(size).unwrap();
                tokio::time::sleep(FAR).await;
                if size > 0 {
                    live = all(live, |_| 4 * MIB).await;
                }
            }
            all(live, |_| 24 * MIB).await;
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_client_whose_step_shrinks_with_its_window_goes_on() {
    let share = UnreadShare::new(SHARE);
    let (client, server) = link(Duration::from_millis(40));
    serve(server, 256 * MIB, Some(share.clone()));
    let (sender, connection) = client::Builder::new()
        .initial_window_size(4 * MIB as u32)
        .initial_connection_window_size(1 << 30)
        .handshake(client)
        .await
        .unwrap();
    tokio::spawn(connection);
    let mut downloads = open_all(XNET, &sender, 2).await;
    tokio::time::sleep(SETTLED).await;
    for _ in 0..256 {
        for download in &mut downloads {
            download.read(16 * KIB).await;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    go_on_beside_stopped(XNET, &sender, 30 * MIB).await;
}

#[tokio::test(start_paused = true)]
async fn streams_that_ended_leave_nothing_in_the_share() {
    let share = UnreadShare::new(SHARE);
    for credit in [XNET, CHROMIUM] {
        for _ in 0..5 {
            let (client, server) = link(Duration::from_millis(20));
            serve(server, 8 * MIB, Some(share.clone()));
            let sender = credit.connect(client).await;
            let mut kept = Vec::new();
            for n in 0..1000 {
                let mut download = credit.open(&sender).await;
                match n {
                    _ if n % 101 == 0 => download.read(5 * MIB).await,
                    _ if n % 7 == 0 => download.read(200 * KIB).await,
                    _ => (),
                }
                if n % 50 == 0 {
                    kept.push(download);
                }
            }
            assert_ne!(share.held(), 0);
            drop((kept, sender));
            tokio::time::sleep(Duration::from_secs(60)).await;
            assert_eq!(share.held(), 0);
        }
    }
}

#[tokio::test(start_paused = true)]
async fn what_is_read_leaves_the_share_before_more_is_sent() {
    let share = UnreadShare::new(SHARE);
    let (client, server) = link(Duration::from_millis(20));
    serve_slowly(server, (1, HALF_SECOND), MIB, Some(share.clone()));
    let sender = XNET.connect(client).await;
    let mut download = XNET.open(&sender).await;
    download.read(CHUNK).await;
    tokio::time::sleep(FAR).await;
    assert!(share.held() < XNET.step);
}

#[tokio::test(start_paused = true)]
async fn a_stream_that_is_over_leaves_the_share_though_its_handles_are_kept() {
    for is_reset in [false, true] {
        let share = UnreadShare::new(SHARE);
        let (client, server) = link(Duration::from_millis(20));
        let owner = UnreadOwner::default();
        owner.set(share.clone()).unwrap();
        tokio::spawn(async move {
            let mut builder = server::Builder::new();
            let mut connection = (builder.hold_unread(SHARE).handshake(server).await).unwrap();
            let (request, mut respond) = connection.accept().await.unwrap().unwrap();
            let mut send = (respond.send_response(http::Response::new(()), false)).unwrap();
            send.unread_counts_for(owner);
            (send.send_data(Bytes::from(vec![0; MIB]), !is_reset)).unwrap();
            let _ = connection.accept().await;
            drop((request, send));
        });
        let sender = XNET.connect(client).await;
        let mut sender = sender.ready().await.unwrap();
        let (response, mut request) = sender.send_request(http::Request::new(()), false).unwrap();
        let _body = response.await.unwrap();
        if is_reset {
            tokio::time::sleep(FAR).await;
            assert_ne!(share.held(), 0);
            request.send_reset(crate::Reason::CANCEL);
        }
        tokio::time::sleep(SETTLED).await;
        assert_eq!(share.held(), 0, "{is_reset}");
    }
}
