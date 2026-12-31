use crate::growth_tests::{
    changing_link, link, open, read, send_all, serve, slow_link, unread, KIB, MIB, SETTLED,
};
use crate::{
    client, server, with_browser_receive, BrowserCredit, BrowserReceive, ReceiveBudget, RecvStream,
    SendStream,
};

use bytes::Bytes;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream};
use tokio::sync::{mpsc, watch};
use tokio::time::Instant;

const ROUND_TRIP: Duration = Duration::from_millis(50);
const START: usize = 64 * KIB;
const MAX: usize = 16 * MIB;
const OVER: usize = (256 + 64 + 16) * KIB;
const SECOND: Duration = Duration::from_secs(1);

type Sender = client::SendRequest<Bytes>;
type Accepted = (http::Request<RecvStream>, server::SendResponse<Bytes>);

fn listen(io: DuplexStream, budget: &Arc<ReceiveBudget>) -> mpsc::UnboundedReceiver<Accepted> {
    listen_within(io, budget, (1 << 31) - 1)
}

fn listen_within(
    io: DuplexStream,
    budget: &Arc<ReceiveBudget>,
    connection_window: u32,
) -> mpsc::UnboundedReceiver<Accepted> {
    let (accepted, streams) = mpsc::unbounded_channel();
    let budget = budget.clone();
    tokio::spawn(async move {
        let mut connection = server::Builder::new()
            .initial_window_size(START as u32)
            .initial_connection_window_size(connection_window)
            .receive_budget(&budget)
            .handshake::<_, Bytes>(io)
            .await
            .unwrap();
        connection.grow_receive_windows(MAX as u32);
        while let Some(Ok(stream)) = connection.accept().await {
            let _ = accepted.send(stream);
        }
    });
    streams
}

async fn dial(io: DuplexStream, budget: Option<&Arc<ReceiveBudget>>) -> Sender {
    let mut builder = client::Builder::new();
    builder
        .initial_window_size(6 * MIB as u32)
        .initial_connection_window_size(15 * MIB as u32);
    if let Some(budget) = budget {
        builder.receive_budget(budget);
    }
    let (sender, connection) = builder.handshake(io).await.unwrap();
    tokio::spawn(connection);
    sender
}

async fn post(sender: &Sender) -> (client::ResponseFuture, SendStream<Bytes>) {
    let mut sender = sender.clone().ready().await.unwrap();
    let request = http::Request::post("http://example.test/")
        .body(())
        .unwrap();
    sender.send_request(request, false).unwrap()
}

async fn write(send: &mut SendStream<Bytes>, mut data: Bytes) -> bool {
    while !data.is_empty() {
        send.reserve_capacity(data.len());
        let Some(Ok(n)) = std::future::poll_fn(|cx| send.poll_capacity(cx)).await else {
            return false;
        };
        if send.send_data(data.split_to(n), false).is_err() {
            return false;
        }
    }
    true
}

async fn read_at(body: &mut RecvStream, rate: usize, until: Instant) -> usize {
    let mut got = 0;
    while Instant::now() < until {
        let Ok(Some(Ok(data))) = tokio::time::timeout_at(until, body.data()).await else {
            break;
        };
        got += data.len();
        body.flow_control().release_capacity(data.len()).unwrap();
        let took = Duration::from_micros(data.len() as u64 * 1_000_000 / rate as u64);
        tokio::time::sleep(took).await;
    }
    got
}

async fn read_evenly(body: &mut RecvStream, rate: usize, period: Duration) -> usize {
    let (until, mut got) = (Instant::now() + period, 0);
    let mut busy = Instant::now();
    while Instant::now() < until {
        let data = body.data().await.unwrap().unwrap();
        got += data.len();
        body.flow_control().release_capacity(data.len()).unwrap();
        busy = busy.max(Instant::now() - Duration::from_millis(5))
            + Duration::from_nanos(data.len() as u64 * 1_000_000_000 / rate as u64);
        if busy > Instant::now() + Duration::from_millis(2) {
            tokio::time::sleep_until(busy).await;
        }
    }
    got
}

async fn echo((request, mut respond): Accepted) {
    let mut body = request.into_body();
    let response = respond.send_response(http::Response::new(()), false);
    let mut send = response.unwrap();
    while let Some(Ok(data)) = body.data().await {
        let n = data.len();
        if !write(&mut send, data).await {
            return;
        }
        let _ = body.flow_control().release_capacity(n);
    }
}

async fn uploads(sender: &Sender, count: usize, size: usize) -> Vec<client::ResponseFuture> {
    let mut responses = Vec::new();
    for _ in 0..count {
        let (response, send) = post(sender).await;
        tokio::spawn(send_all(send, size, false));
        responses.push(response);
    }
    responses
}

async fn next(streams: &mut mpsc::UnboundedReceiver<Accepted>) -> Accepted {
    streams.recv().await.unwrap()
}

#[tokio::test(start_paused = true)]
async fn echoes_whose_writers_never_wait_all_go_on() {
    for (tunnels, room) in [(8, 256), (12, 256), (24, 256), (64, 256), (64, 8)] {
        let (client, server) = link(ROUND_TRIP);
        let budget = ReceiveBudget::new(room * MIB);
        let mut streams = listen(server, &budget);
        tokio::spawn(async move {
            while let Some(stream) = streams.recv().await {
                tokio::spawn(echo(stream));
            }
        });
        let ours = ReceiveBudget::new(64 * MIB);
        let sender = dial(client, Some(&ours)).await;
        let until = Instant::now() + Duration::from_secs(30);
        let mut readers = Vec::new();
        for _ in 0..tunnels {
            let (response, mut send) = post(&sender).await;
            let writer = tokio::spawn(async move {
                while Instant::now() < until {
                    let chunk = Bytes::from_static(&[0; 32 * KIB]);
                    if !write(&mut send, chunk).await {
                        return;
                    }
                }
            });
            readers.push(tokio::spawn(async move {
                let mut body = response.await.unwrap().into_body();
                let half = until - Duration::from_secs(15);
                read_at(&mut body, 4 * MIB, half).await;
                let late = read_at(&mut body, 4 * MIB, until).await;
                writer.abort();
                late
            }));
        }
        let mut late = Vec::new();
        for reader in readers {
            late.push(reader.await.unwrap());
        }
        let total: usize = late.iter().sum();
        let least = *late.iter().min().unwrap();
        assert!(total > 15 * 16 * MIB, "{tunnels} {room}: {late:?}");
        assert!(least > total / tunnels / 4, "{tunnels} {room}: {late:?}");
        drop(sender);
        tokio::time::sleep(SETTLED).await;
        assert_eq!(budget.free(), room * MIB);
        assert_eq!(ours.free(), 64 * MIB);
    }
}

async fn upload_beside(
    sender: &Sender,
    streams: &mut mpsc::UnboundedReceiver<Accepted>,
) -> Duration {
    let start = Instant::now();
    let _response = uploads(sender, 1, 32 * MIB).await;
    let (request, _respond) = next(streams).await;
    read(&mut request.into_body(), 32 * MIB).await;
    start.elapsed()
}

#[tokio::test(start_paused = true)]
async fn uploads_that_froze_after_a_fast_start_leave_the_rest_their_speed() {
    let (client, server) = link(ROUND_TRIP);
    let budget = ReceiveBudget::new(256 * MIB);
    let mut streams = listen(server, &budget);
    let sender = dial(client, None).await;
    let alone = upload_beside(&sender, &mut streams).await;
    let responses = uploads(&sender, 12, 256 * MIB).await;
    let mut readers = tokio::task::JoinSet::new();
    for _ in 0..12 {
        let (request, respond) = next(&mut streams).await;
        let mut body = request.into_body();
        readers.spawn(async move {
            read(&mut body, 32 * MIB).await;
            (body, respond)
        });
    }
    let frozen = readers.join_all().await;
    tokio::time::sleep(SETTLED).await;
    let beside = upload_beside(&sender, &mut streams).await;
    assert!(beside < alone * 3 / 2, "{alone:?} {beside:?}");
    drop((responses, frozen, sender));
    tokio::time::sleep(SETTLED).await;
    assert_eq!(budget.free(), 256 * MIB);
}

#[tokio::test(start_paused = true)]
async fn a_slow_site_keeps_the_window_it_started_with() {
    let (client, server) = link(ROUND_TRIP);
    let budget = ReceiveBudget::new(256 * MIB);
    let mut streams = listen(server, &budget);
    let sender = dial(client, None).await;
    let _responses = uploads(&sender, 1, 64 * MIB).await;
    let (request, _respond) = next(&mut streams).await;
    let mut slow = request.into_body();
    let until = Instant::now() + Duration::from_secs(20);
    let got = read_at(&mut slow, 40 * KIB, until).await;
    assert!(got > 19 * 40 * KIB, "{got}");
    assert!(budget.free() >= 256 * MIB - START);
    let alone = upload_beside(&sender, &mut streams).await;
    assert!(alone < Duration::from_millis(1500), "{alone:?}");
}

#[tokio::test(start_paused = true)]
async fn a_reader_behind_the_network_gets_no_more_than_1_mib() {
    let (client, server) = link(ROUND_TRIP / 25);
    let budget = ReceiveBudget::new(256 * MIB);
    let mut streams = listen(server, &budget);
    let sender = dial(client, None).await;
    let _responses = uploads(&sender, 1, 256 * MIB).await;
    let (request, _respond) = next(&mut streams).await;
    let mut body = request.into_body();
    let until = Instant::now() + Duration::from_secs(5);
    let got = read_at(&mut body, 16 * MIB, until).await;
    assert!(got > 32 * MIB, "{got}");
    let grown = 256 * MIB - budget.free();
    assert!(grown <= MIB, "{grown}");
}

#[tokio::test(start_paused = true)]
async fn a_reader_that_falls_behind_is_never_short_of_its_own_pace() {
    let (client, server) = link(ROUND_TRIP);
    let mut streams = listen(server, &ReceiveBudget::new(256 * MIB));
    let sender = dial(client, None).await;
    let _responses = uploads(&sender, 1, 1024 * MIB).await;
    let (request, _respond) = next(&mut streams).await;
    let mut body = request.into_body();
    read(&mut body, 128 * MIB).await;
    let start = Instant::now();
    for _ in 0..256 {
        read(&mut body, MIB).await;
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let took = start.elapsed();
    assert!(took < Duration::from_millis(6500), "{took:?}");
}

#[tokio::test(start_paused = true)]
async fn a_reader_slower_than_the_path_gets_all_it_can_read_and_no_wider_a_window() {
    for round_trip in [2 * ROUND_TRIP, 4 * ROUND_TRIP] {
        for pace in [15, 25, 35] {
            let (client, server) = link(round_trip);
            let budget = ReceiveBudget::new(256 * MIB);
            let mut streams = listen(server, &budget);
            let sender = dial(client, None).await;
            let _responses = uploads(&sender, 1, 1024 * MIB).await;
            let (request, _respond) = next(&mut streams).await;
            let mut body = request.into_body();
            let rate = pace * 1_000_000;
            read_evenly(&mut body, rate, SETTLED).await;
            let got = read_evenly(&mut body, rate, SETTLED).await;
            let asked = 5 * rate;
            assert!(got > asked / 100 * 97, "{got} of {asked}, {round_trip:?}");
            let grown = 256 * MIB - budget.free();
            let on_the_way = rate / 1000 * round_trip.as_millis() as usize;
            assert!(grown < 3 * on_the_way, "{grown}, {on_the_way} on the way");
        }
    }
}

#[tokio::test(start_paused = true)]
async fn one_stream_grows_by_a_quarter_of_the_budget() {
    let (client, server) = link(4 * ROUND_TRIP);
    let budget = ReceiveBudget::new(16 * MIB);
    let mut streams = listen(server, &budget);
    let sender = dial(client, None).await;
    let _responses = uploads(&sender, 1, 256 * MIB).await;
    let (request, _respond) = next(&mut streams).await;
    let mut body = request.into_body();
    read(&mut body, 128 * MIB).await;
    let grown = 16 * MIB - budget.free();
    assert!((2 * MIB..=5 * MIB).contains(&grown), "{grown}");
}

#[tokio::test(start_paused = true)]
async fn a_stream_past_its_part_asks_for_more_once_per_64_kib() {
    const READS: usize = 128;
    let budget = ReceiveBudget::new(64 * MIB);
    let mut elsewhere = Vec::new();
    while budget.free() > 0 {
        let account = crate::ReceiveAccount::new(&budget);
        elsewhere.push((account.take_growth(4 * MIB), account));
    }
    let (client, server) = link(ROUND_TRIP);
    let mut streams = listen(server, &budget);
    let sender = dial(client, None).await;
    let _responses = uploads(&sender, 1, 64 * MIB).await;
    let (request, _respond) = next(&mut streams).await;
    let mut body = request.into_body();
    read(&mut body, 16 * MIB).await;
    let window = |body: &mut RecvStream| {
        let flow = body.flow_control();
        flow.available_capacity() + flow.used_capacity() as isize
    };
    for (taken, account) in elsewhere.drain(..4) {
        account.give(taken);
    }
    let (taken, account) = &elsewhere[0];
    let (mut before, mut grew) = (window(&mut body), 0);
    for _ in 0..READS {
        account.give(taken / READS);
        let data = body.data().await.unwrap().unwrap();
        body.flow_control().release_capacity(data.len()).unwrap();
        let now = window(&mut body);
        grew += usize::from(now > before);
        before = now;
    }
    let often = READS * 16 * KIB / (64 * KIB);
    assert!((often / 4..=often).contains(&grew), "grew {grew} times");
}

#[tokio::test(start_paused = true)]
async fn a_reader_that_never_waited_gets_no_more_than_1_mib() {
    let (client, server) = tokio::io::duplex(MIB);
    let budget = ReceiveBudget::new(256 * MIB);
    let mut streams = listen(server, &budget);
    let sender = dial(client, None).await;
    let _responses = uploads(&sender, 1, 128 * MIB).await;
    let (request, _respond) = next(&mut streams).await;
    let mut body = request.into_body();
    read(&mut body, 64 * MIB).await;
    let grown = 256 * MIB - budget.free();
    assert!(grown <= MIB, "{grown}");
}

#[tokio::test(start_paused = true)]
async fn a_reader_that_keeps_up_fills_a_path_that_grew_longer() {
    let (round_trip, changes) = watch::channel(ROUND_TRIP / 5);
    let (client, server) = changing_link(changes);
    let budget = ReceiveBudget::new(64 * MIB);
    let mut streams = listen(server, &budget);
    let sender = dial(client, None).await;
    let _responses = uploads(&sender, 1, 512 * MIB).await;
    let (request, _respond) = next(&mut streams).await;
    let mut body = request.into_body();
    read(&mut body, 64 * MIB).await;
    round_trip.send(4 * ROUND_TRIP).unwrap();
    read(&mut body, 64 * MIB).await;
    let start = Instant::now();
    read(&mut body, 128 * MIB).await;
    let took = start.elapsed();
    assert!(took < Duration::from_secs(3), "{took:?}");
}

fn browser(credit: BrowserCredit, budget: &Arc<ReceiveBudget>) -> client::Builder {
    let (window, connection, stream_boost) = match credit {
        BrowserCredit::Chrome => (6 * MIB, 15 * MIB, 0),
        BrowserCredit::Firefox => (128 * KIB, 12 * MIB, 12 * MIB - 128 * KIB),
    };
    let receive = BrowserReceive {
        credit,
        stream_boost: stream_boost as u32,
        header_list: None,
    };
    let mut builder = with_browser_receive(receive, client::Builder::new);
    builder
        .initial_window_size(window as u32)
        .initial_connection_window_size(connection as u32)
        .receive_budget(budget);
    builder
}

async fn window_updates(
    credit: BrowserCredit,
    (round_trip, mbit): (u64, usize),
    grows: bool,
) -> Vec<(u32, u32)> {
    let (io, server) = slow_link(Duration::from_millis(round_trip), mbit);
    let (near, far) = tokio::io::duplex(16 * KIB);
    let (mut from_server, mut to_server) = tokio::io::split(io);
    let (mut from_client, mut to_client) = tokio::io::split(far);
    tokio::spawn(async move { tokio::io::copy(&mut from_server, &mut to_client).await });
    let sent = tokio::spawn(async move {
        let (mut sent, mut buf) = (Vec::new(), vec![0; 16 * KIB]);
        while let Ok(n @ 1..) = from_client.read(&mut buf).await {
            sent.extend_from_slice(&buf[..n]);
            if to_server.write_all(&buf[..n]).await.is_err() {
                break;
            }
        }
        sent
    });
    serve(server, 64 * MIB);
    let budget = ReceiveBudget::new(64 * MIB);
    let (sender, mut connection) = browser(credit, &budget).handshake(near).await.unwrap();
    if grows {
        connection.grow_receive_windows(MAX as u32);
    }
    let connection = tokio::spawn(connection);
    let mut body = open(&sender).await;
    read(&mut body, 64 * MIB).await;
    connection.abort();
    let sent = sent.await.unwrap();
    let number = |at: usize| u32::from_be_bytes(sent[at..at + 4].try_into().unwrap());
    let (mut at, mut updates) = (24, Vec::new());
    while at + 9 <= sent.len() {
        if sent[at + 3] == 8 {
            updates.push((number(at + 5), number(at + 9)));
        }
        at += 9 + (number(at) >> 8) as usize;
    }
    updates
}

#[tokio::test(start_paused = true)]
async fn a_browsers_credit_is_its_own_where_the_link_holds_the_download() {
    for credit in [BrowserCredit::Chrome, BrowserCredit::Firefox] {
        for link in [
            (10, 60),
            (40, 60),
            (20, 100),
            (20, 130),
            (10, 200),
            (40, 200),
        ] {
            let grown = window_updates(credit, link, true).await;
            let own = window_updates(credit, link, false).await;
            assert!(own.len() > 20, "{credit:?} {link:?}: {own:?}");
            assert_eq!(grown, own, "{credit:?} {link:?}");
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_browsers_download_fills_a_long_path_and_a_stopped_one_holds_no_more_for_it() {
    for credit in [BrowserCredit::Chrome, BrowserCredit::Firefox] {
        let (io, server) = link(4 * ROUND_TRIP);
        serve(server, 1024 * MIB);
        let budget = ReceiveBudget::new(64 * MIB);
        let (sender, mut connection) = browser(credit, &budget).handshake(io).await.unwrap();
        connection.grow_receive_windows(MAX as u32);
        tokio::spawn(connection);
        let mut body = open(&sender).await;
        let mut stopped = open(&sender).await;
        read(&mut body, 64 * MIB).await;
        let start = Instant::now();
        read(&mut body, 128 * MIB).await;
        let took = start.elapsed();
        assert!(took < Duration::from_secs(3), "{credit:?}: {took:?}");
        let held = unread(std::slice::from_mut(&mut stopped)).await[0];
        assert!(held <= 12 * MIB, "{credit:?}: {held}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_reader_that_slowed_down_gives_its_growth_back() {
    let (client, server) = link(ROUND_TRIP);
    let budget = ReceiveBudget::new(256 * MIB);
    let mut streams = listen(server, &budget);
    let sender = dial(client, None).await;
    let _responses = uploads(&sender, 1, 128 * MIB).await;
    let (request, _respond) = next(&mut streams).await;
    let mut body = request.into_body();
    read(&mut body, 32 * MIB).await;
    let grown = 256 * MIB - budget.free();
    assert!(grown > 2 * MIB, "{grown}");
    let until = Instant::now() + Duration::from_secs(60);
    read_at(&mut body, 512 * KIB, until).await;
    let left = 256 * MIB - budget.free();
    assert!(left <= MIB, "{left}");
}

#[tokio::test(start_paused = true)]
async fn a_stream_cut_off_holds_only_what_is_not_read() {
    for cut in ["client reset", "server reset", "lost connection"] {
        let (client, server) = link(4 * ROUND_TRIP);
        let budget = ReceiveBudget::new(256 * MIB);
        let mut streams = listen(server, &budget);
        let (sender, connection) = client::handshake(client).await.unwrap();
        let connection = tokio::spawn(connection);
        let (response, send) = post(&sender).await;
        let upload = tokio::spawn(send_all(send, 40 * MIB, false));
        let (request, mut respond) = next(&mut streams).await;
        let mut body = [request.into_body()];
        read(&mut body[0], 32 * MIB).await;
        let left = unread(&mut body).await[0];
        assert!(left > 4 * MIB);
        assert!(256 * MIB - budget.free() > 8 * MIB, "{cut}");
        match cut {
            "client reset" => {
                upload.abort();
                drop(response);
            }
            "server reset" => respond.send_reset(crate::Reason::CANCEL),
            _ => connection.abort(),
        }
        tokio::time::sleep(SETTLED).await;
        assert_eq!(256 * MIB - budget.free(), left, "{cut}");
        let [mut body] = body;
        let mut rest = 0;
        while let Some(Ok(data)) = body.data().await {
            rest += data.len();
            body.flow_control().release_capacity(data.len()).unwrap();
        }
        assert_eq!(rest, left, "{cut}");
        assert_eq!(budget.free(), 256 * MIB, "{cut}");
    }
}

#[tokio::test(start_paused = true)]
async fn growth_goes_back_when_its_stream_can_use_it_no_more() {
    for cut in [
        "client reset",
        "lost connection",
        "broken connection",
        "dropped body",
    ] {
        let (client, mut near) = tokio::io::duplex(16 * KIB);
        let (mut far, server) = link(4 * ROUND_TRIP);
        let (break_off, broken) = tokio::sync::oneshot::channel::<()>();
        tokio::spawn(async move {
            tokio::select! {
                _ = tokio::io::copy_bidirectional(&mut near, &mut far) => {}
                Ok(()) = broken => far.write_all(&[0xff; 64]).await.unwrap(),
            }
            tokio::time::sleep(2 * SETTLED).await;
        });
        let budget = ReceiveBudget::new(256 * MIB);
        let mut streams = listen(server, &budget);
        let (sender, connection) = client::handshake(client).await.unwrap();
        let connection = tokio::spawn(connection);
        let (response, send) = post(&sender).await;
        let upload = tokio::spawn(send_all(send, 32 * MIB, false));
        let (request, respond) = next(&mut streams).await;
        let mut body = request.into_body();
        read(&mut body, 32 * MIB).await;
        assert!(256 * MIB - budget.free() > 8 * MIB, "{cut}");
        let body = match cut {
            "client reset" => {
                upload.abort();
                drop(response);
                Some(body)
            }
            "lost connection" => {
                connection.abort();
                Some(body)
            }
            "broken connection" => {
                break_off.send(()).unwrap();
                Some(body)
            }
            _ => {
                drop(body);
                None
            }
        };
        tokio::time::sleep(SETTLED).await;
        assert_eq!(budget.free(), 256 * MIB, "{cut}");
        drop((body, respond));
    }
}

#[tokio::test(start_paused = true)]
async fn what_nobody_reads_comes_out_of_the_shared_budget() {
    const UPLOADS: usize = 8;
    let (client, server) = link(ROUND_TRIP);
    let budget = ReceiveBudget::new(256 * MIB);
    let _streams = listen(server, &budget);
    let sender = dial(client, None).await;
    let _responses = uploads(&sender, UPLOADS, START).await;
    tokio::time::sleep(SETTLED).await;
    assert_eq!(256 * MIB - budget.free(), UPLOADS * START);
}

#[tokio::test(start_paused = true)]
async fn greedy_connections_leave_a_stranger_more_than_its_start() {
    let budget = ReceiveBudget::new(256 * MIB);
    let (client, server) = link(ROUND_TRIP);
    let mut theirs = listen(server, &budget);
    let stranger = dial(client, None).await;
    let alone = upload_beside(&stranger, &mut theirs).await;
    let mut held = Vec::new();
    for _ in 0..8 {
        let (client, server) = link(ROUND_TRIP);
        let mut streams = listen(server, &budget);
        let sender = dial(client, None).await;
        let responses = uploads(&sender, 8, 256 * MIB).await;
        let mut bodies = Vec::new();
        for _ in 0..8 {
            let (request, respond) = next(&mut streams).await;
            let mut body = request.into_body();
            read(&mut body, 32 * MIB).await;
            bodies.push((body, respond));
        }
        held.push((sender, responses, bodies, streams));
    }
    tokio::time::sleep(SETTLED).await;
    let beside = upload_beside(&stranger, &mut theirs).await;
    let at_start = ROUND_TRIP * (32 * MIB / START) as u32;
    assert!(beside < at_start / 3, "{alone:?} {beside:?}");
    drop(held);
    tokio::time::sleep(SETTLED).await;
    assert!(budget.free() > 250 * MIB);
}

#[tokio::test(start_paused = true)]
async fn a_budget_the_stopped_took_whole_leaves_a_new_connection_its_own_part() {
    let budget = ReceiveBudget::new(8 * MIB);
    let mut stopped = Vec::new();
    for _ in 0..40 {
        let (client, server) = link(ROUND_TRIP);
        let mut streams = listen(server, &budget);
        let sender = dial(client, None).await;
        let responses = uploads(&sender, 64, 64 * KIB).await;
        tokio::time::sleep(SETTLED).await;
        let mut held = Vec::new();
        while let Ok(stream) = streams.try_recv() {
            held.push(stream);
        }
        stopped.push((sender, responses, held));
    }
    assert!(budget.free() < MIB, "{}", budget.free());
    let (client, server) = link(ROUND_TRIP);
    let mut streams = listen(server, &budget);
    let sender = dial(client, None).await;
    let took = upload_beside(&sender, &mut streams).await;
    assert!(took < Duration::from_secs(4), "{took:?}");
}

#[tokio::test(start_paused = true)]
async fn stopped_downloads_leave_a_browsers_connection_to_the_others() {
    for stopped in [2, 8] {
        let (client, server) = link(ROUND_TRIP);
        serve(server, 64 * MIB);
        let budget = ReceiveBudget::new(64 * MIB);
        let sender = dial(client, Some(&budget)).await;
        let mut bodies = Vec::new();
        for _ in 0..stopped {
            bodies.push(open(&sender).await);
        }
        let held = unread(&mut bodies).await;
        assert!(held.iter().all(|&n| n == 6 * MIB), "{held:?}");
        let start = Instant::now();
        read(&mut open(&sender).await, 32 * MIB).await;
        let took = start.elapsed();
        assert!(took < Duration::from_millis(1500), "{took:?}");
        for body in &mut bodies {
            read(body, 64 * MIB).await;
        }
        drop((bodies, sender));
        tokio::time::sleep(SETTLED).await;
        assert_eq!(budget.free(), 64 * MIB);
    }
}

async fn dial_pinging(io: DuplexStream, budget: &Arc<ReceiveBudget>) -> (Sender, crate::PingPong) {
    let (sender, mut connection) = client::Builder::new()
        .initial_window_size(6 * MIB as u32)
        .initial_connection_window_size(15 * MIB as u32)
        .receive_budget(budget)
        .handshake(io)
        .await
        .unwrap();
    let ping = connection.ping_pong().unwrap();
    tokio::spawn(connection);
    (sender, ping)
}

async fn answered(ping: &mut crate::PingPong) -> Duration {
    let start = Instant::now();
    ping.ping(crate::Ping::opaque()).await.unwrap();
    start.elapsed()
}

#[tokio::test(start_paused = true)]
async fn a_spent_budget_holds_the_credit_until_the_reads_and_answers_pings() {
    let (client, server) = link(ROUND_TRIP);
    serve(server, 64 * MIB);
    let budget = ReceiveBudget::new(8 * MIB);
    let (sender, mut ping) = dial_pinging(client, &budget).await;
    let mut bodies = Vec::new();
    for _ in 0..8 {
        bodies.push(open(&sender).await);
    }
    tokio::time::sleep(2 * SECOND).await;
    let held: usize = unread(&mut bodies).await.iter().sum();
    let most = 8 * MIB + 15 * MIB + OVER;
    assert!((8 * MIB..=most).contains(&held), "{held}");
    assert!(answered(&mut ping).await < SECOND);
    let mut readers = tokio::task::JoinSet::new();
    for mut body in bodies {
        readers.spawn(async move { read(&mut body, 64 * MIB).await });
    }
    readers.join_all().await;
    drop(sender);
    tokio::time::sleep(SETTLED).await;
    assert_eq!(budget.free(), 8 * MIB);
}

async fn fallen_silent(
    sender: &Sender,
    streams: &mut mpsc::UnboundedReceiver<Accepted>,
    count: usize,
) -> Vec<(client::ResponseFuture, SendStream<Bytes>, Accepted)> {
    let mut silent = Vec::new();
    for _ in 0..count {
        let (response, mut send) = post(sender).await;
        let mut accepted = next(streams).await;
        let grow = Bytes::from(vec![0; 32 * MIB]);
        let writer = async {
            assert!(write(&mut send, grow).await);
        };
        tokio::join!(writer, read(accepted.0.body_mut(), 32 * MIB));
        let waits = tokio::time::timeout(Duration::from_millis(1), accepted.0.body_mut().data());
        assert!(waits.await.is_err());
        silent.push((response, send, accepted));
    }
    silent
}

#[tokio::test(start_paused = true)]
async fn uploads_that_fell_silent_take_nothing_from_a_new_one() {
    let at_1_mib = 5 * SECOND;
    for (connections, each, most) in [
        (1, 8, None),
        (1, 40, Some(at_1_mib)),
        (20, 10, Some(at_1_mib)),
    ] {
        let budget = ReceiveBudget::new(192 * MIB);
        let mut held = Vec::new();
        let mut alone = Duration::ZERO;
        for _ in 0..connections {
            let (client, server) = link(2 * ROUND_TRIP);
            let mut streams = listen(server, &budget);
            let sender = dial(client, None).await;
            if held.is_empty() {
                alone = upload_beside(&sender, &mut streams).await;
            }
            let silent = fallen_silent(&sender, &mut streams, each).await;
            held.push((sender, streams, silent));
        }
        tokio::time::sleep(2 * SECOND).await;
        let (client, server) = link(2 * ROUND_TRIP);
        let mut new = listen(server, &budget);
        let newcomer = dial(client, None).await;
        let stranger = upload_beside(&newcomer, &mut new).await;
        let most = most.unwrap_or(alone * 11 / 10);
        assert!(stranger < most, "{alone:?} {stranger:?}");
        let (sender, streams, _) = &mut held[0];
        let beside = upload_beside(sender, streams).await;
        assert!(beside < most, "{alone:?} {beside:?}");
        drop((newcomer, held));
        tokio::time::sleep(SETTLED).await;
        assert_eq!(budget.free(), 192 * MIB);
        let (client, server) = link(2 * ROUND_TRIP);
        let mut after = listen(server, &budget);
        let after = upload_beside(&dial(client, None).await, &mut after).await;
        assert!(after < alone * 11 / 10, "{alone:?} {after:?}");
    }
}

#[tokio::test(start_paused = true)]
async fn whole_responses_nobody_reads_end_with_an_error_and_not_early() {
    let (client, server) = link(ROUND_TRIP);
    tokio::spawn(async move {
        let mut connection = server::handshake(server).await.unwrap();
        while let Some(Ok((_, mut respond))) = connection.accept().await {
            let send = respond.send_response(http::Response::new(()), false);
            tokio::spawn(send_all(send.unwrap(), 4 * MIB, true));
        }
    });
    let budget = ReceiveBudget::new(16 * MIB);
    let sender = dial(client, Some(&budget)).await;
    let mut whole = Vec::new();
    for _ in 0..6 {
        whole.push(open(&sender).await);
        tokio::time::sleep(SECOND).await;
    }
    tokio::time::sleep(40 * SECOND).await;
    read(&mut open(&sender).await, 4 * MIB).await;
    let mut cancelled = 0;
    for body in &mut whole {
        let mut got = 0;
        loop {
            match body.data().await {
                Some(Ok(data)) => {
                    got += data.len();
                    body.flow_control().release_capacity(data.len()).unwrap();
                }
                Some(Err(error)) => {
                    assert_eq!(error.reason(), Some(crate::Reason::CANCEL));
                    cancelled += 1;
                    break;
                }
                None => {
                    assert_eq!(got, 4 * MIB);
                    break;
                }
            }
        }
    }
    assert!((1..6).contains(&cancelled), "{cancelled}");
}

async fn download(sender: &Sender, size: impl std::fmt::Display) -> RecvStream {
    let mut sender = sender.clone().ready().await.unwrap();
    let request = http::Request::builder()
        .uri(format!("https://localhost/{size}"))
        .body(())
        .unwrap();
    let (response, _) = sender.send_request(request, true).unwrap();
    response.await.unwrap().into_body()
}

fn answer_sizes(server: DuplexStream) {
    tokio::spawn(async move {
        let mut connection = server::handshake(server).await.unwrap();
        while let Some(Ok((request, mut respond))) = connection.accept().await {
            let size = request.uri().path()[1..].parse().unwrap();
            let later = request
                .uri()
                .query()
                .map_or(0, |later| later.parse().unwrap());
            let send = respond.send_response(http::Response::new(()), false);
            tokio::spawn(async move {
                tokio::time::sleep(later * SECOND).await;
                send_all(send.unwrap(), size, true).await;
            });
        }
    });
}

async fn answering_sizes(budget: &Arc<ReceiveBudget>) -> Sender {
    let (client, server) = link(ROUND_TRIP);
    answer_sizes(server);
    dial(client, Some(budget)).await
}

async fn is_whole(body: &mut RecvStream, size: usize) -> bool {
    let mut got = 0;
    while let Some(data) = body.data().await {
        match data {
            Ok(data) => {
                got += data.len();
                body.flow_control().release_capacity(data.len()).unwrap();
            }
            Err(error) => {
                assert_eq!(error.reason(), Some(crate::Reason::CANCEL));
                return false;
            }
        }
    }
    assert_eq!(got, size);
    true
}

#[tokio::test(start_paused = true)]
async fn the_largest_unread_for_30_s_is_cancelled_whatever_its_connection_and_no_other() {
    for largest in [0, 1] {
        let budget = ReceiveBudget::new(12 * MIB);
        let ways = [
            answering_sizes(&budget).await,
            answering_sizes(&budget).await,
        ];
        let mut slow = download(&ways[largest], 5 * MIB).await;
        let slowly = tokio::spawn(async move {
            for _ in 0..4 {
                tokio::time::sleep(29 * SECOND).await;
                read(&mut slow, 1).await;
            }
            read(&mut slow, 4 * MIB).await;
        });
        let mut paused = Vec::new();
        for (n, size) in [2 * MIB, 3 * MIB].into_iter().enumerate() {
            paused.push((download(&ways[(largest + n + 1) % 2], size).await, size));
        }
        tokio::time::sleep(25 * SECOND).await;
        for size in [4 * MIB, MIB] {
            paused.push((download(&ways[largest], size).await, size));
        }
        tokio::time::sleep(4 * SECOND).await;
        assert_eq!(cancelled(&mut paused), 0);
        tokio::time::sleep(4 * SECOND).await;
        assert_eq!(cancelled(&mut paused), 1);
        tokio::time::sleep(60 * SECOND).await;
        slowly.await.unwrap();
        let mut whole = Vec::new();
        for (body, size) in &mut paused {
            whole.push(is_whole(body, *size).await);
        }
        assert_eq!(whole, [true, false, true, true], "{largest}");
    }
}

fn cancelled(bodies: &mut [(RecvStream, usize)]) -> usize {
    let held = bodies
        .iter_mut()
        .map(|(body, _)| body.flow_control().used_capacity());
    held.filter(|&held| held == 0).count()
}

#[tokio::test(start_paused = true)]
async fn what_a_connection_held_when_it_went_is_not_held_against_the_others() {
    const LEFT: usize = 16_275;
    let budget = ReceiveBudget::new(2 * MIB);
    for _ in 0..200 {
        let way = answering_sizes(&budget).await;
        let mut body = download(&way, 180_125 + LEFT).await;
        tokio::time::sleep(SECOND).await;
        read(&mut body, 180_125).await;
        assert_eq!(body.flow_control().used_capacity(), LEFT);
    }
    let way = answering_sizes(&budget).await;
    let mut paused = download(&way, MIB).await;
    tokio::time::sleep(100 * SECOND).await;
    assert!(is_whole(&mut paused, MIB).await);
}

#[tokio::test(start_paused = true)]
async fn readers_by_the_drop_are_never_cancelled_and_hold_up_no_ping() {
    const READERS: usize = 12;
    let budget = ReceiveBudget::new(32 * MIB);
    let (client, server) = link(ROUND_TRIP);
    serve(server, 64 * MIB);
    let (sender, mut ping) = dial_pinging(client, &budget).await;
    let mut readers = tokio::task::JoinSet::new();
    for _ in 0..READERS {
        let mut body = open(&sender).await;
        readers.spawn(async move {
            for _ in 0..10 {
                tokio::time::sleep(25 * SECOND).await;
                read(&mut body, 1).await;
            }
        });
    }
    for _ in 0..200 {
        tokio::time::sleep(SECOND).await;
        assert!(budget.free() < MIB, "{}", budget.free());
        assert!(answered(&mut ping).await < SECOND);
    }
    assert_eq!(readers.join_all().await.len(), READERS);
}

#[tokio::test(start_paused = true)]
async fn windows_grow_by_no_more_than_the_budget_past_1_mib_whatever_fell_silent() {
    const SIZE: usize = 32 * MIB;
    const EACH: usize = 6;
    for connections in [2, 8] {
        let budget = ReceiveBudget::new(SIZE);
        let mut held = Vec::new();
        for _ in 0..connections {
            let (client, server) = link(ROUND_TRIP);
            let mut streams = listen(server, &budget);
            let sender = dial(client, None).await;
            let silent = fallen_silent(&sender, &mut streams, EACH).await;
            tokio::time::sleep(2 * SECOND).await;
            held.push((sender, streams, silent));
        }
        let (mut bodies, mut kept) = (Vec::new(), Vec::new());
        for (response, send, (request, respond)) in held.iter_mut().flat_map(|h| h.2.drain(..)) {
            tokio::spawn(send_all(send, 32 * MIB, false));
            bodies.push(request.into_body());
            kept.push((response, respond));
        }
        tokio::time::sleep(2 * SECOND).await;
        let sent: usize = unread(&mut bodies).await.iter().sum();
        let most = SIZE + connections * EACH * (MIB + START);
        assert!((SIZE..=most).contains(&sent), "{sent} of {most}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_connection_grows_past_1_mib_only_while_there_is_growth_to_promise() {
    let mut took = Vec::new();
    for silent in [0, 40] {
        let budget = ReceiveBudget::new(192 * MIB);
        let (client, server) = link(ROUND_TRIP);
        let mut streams = listen(server, &budget);
        let elsewhere = dial(client, None).await;
        let _silent = fallen_silent(&elsewhere, &mut streams, silent).await;
        tokio::time::sleep(2 * SECOND).await;
        let (client, server) = link(ROUND_TRIP);
        let mut streams = listen_within(server, &budget, START as u32);
        let sender = dial(client, None).await;
        let start = Instant::now();
        let _responses = uploads(&sender, 4, 16 * MIB).await;
        let mut readers = tokio::task::JoinSet::new();
        for _ in 0..4 {
            let (request, respond) = next(&mut streams).await;
            readers.spawn(async move {
                read(&mut request.into_body(), 16 * MIB).await;
                respond
            });
        }
        readers.join_all().await;
        took.push(start.elapsed());
    }
    let at_1_mib = 64 * ROUND_TRIP;
    assert!(took[0] < at_1_mib / 2, "{took:?}");
    assert!(
        (at_1_mib * 9 / 10..at_1_mib * 2).contains(&took[1]),
        "{took:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn windows_grown_elsewhere_are_not_taken_for_unread_data() {
    let budget = ReceiveBudget::new(16 * MIB);
    let mut grown = Vec::new();
    while budget.free() > 0 {
        let account = crate::ReceiveAccount::new(&budget);
        grown.push((account.take_growth(4 * MIB), account));
    }
    let way = answering_sizes(&budget).await;
    let mut paused = download(&way, 2 * MIB).await;
    tokio::time::sleep(100 * SECOND).await;
    for (bytes, account) in grown {
        account.give(bytes);
    }
    assert!(is_whole(&mut paused, 2 * MIB).await);
    let mut unread = Vec::new();
    while budget.free() > MIB {
        let account = crate::ReceiveAccount::new(&budget);
        unread.push((account.take_unread(4 * MIB), account));
    }
    let mut paused = download(&way, 2 * MIB).await;
    tokio::time::sleep(100 * SECOND).await;
    assert!(!is_whole(&mut paused, 2 * MIB).await);
    for (bytes, account) in unread {
        account.give(bytes);
    }
    tokio::time::sleep(SETTLED).await;
    assert_eq!(budget.free(), 16 * MIB);
    let all = crate::ReceiveAccount::new(&budget).take_growth(16 * MIB);
    assert_eq!(all, 16 * MIB);
}

#[tokio::test(start_paused = true)]
async fn a_stream_that_holds_over_1_mib_gets_no_more_while_half_the_budget_is_spent() {
    for (budget, held) in [(32, 6), (16, 2)] {
        let budget = ReceiveBudget::new(budget * MIB);
        let (client, server) = link(ROUND_TRIP);
        serve(server, 64 * MIB);
        let (sender, _ping) = dial_pinging(client, &budget).await;
        let mut bodies = vec![open(&sender).await, open(&sender).await];
        tokio::time::sleep(2 * SECOND).await;
        read(&mut bodies[0], 4 * MIB).await;
        tokio::time::sleep(2 * SECOND).await;
        let unread = bodies[0].flow_control().used_capacity();
        assert!(unread.abs_diff(held * MIB) < START, "{unread}");
        read(&mut bodies[0], 3 * MIB / 2).await;
        tokio::time::sleep(2 * SECOND).await;
        let unread = bodies[0].flow_control().used_capacity();
        assert!(unread > 4 * MIB, "{unread}");
    }
}

#[tokio::test(start_paused = true)]
async fn what_is_read_past_a_full_budget_pays_a_browsers_connection_at_once() {
    let budget = ReceiveBudget::new(8 * MIB);
    let (client, server) = link(ROUND_TRIP);
    answer_sizes(server);
    let (sender, connection) = browser(BrowserCredit::Chrome, &budget)
        .handshake::<_, Bytes>(client)
        .await
        .unwrap();
    tokio::spawn(connection);
    let mut bodies = Vec::new();
    for _ in 0..4 {
        bodies.push(download(&sender, 6 * MIB).await);
    }
    tokio::time::sleep(2 * SECOND).await;
    read(&mut bodies[0], 4 * MIB).await;
    let mut new = download(&sender, MIB).await;
    let whole = tokio::time::timeout(SECOND, is_whole(&mut new, MIB)).await;
    assert_eq!(whole, Ok(true));
}

#[tokio::test(start_paused = true)]
async fn a_connection_says_when_what_nobody_reads_stops_its_new_streams() {
    let budget = ReceiveBudget::new(12 * MIB);
    let (stopped, other) = (
        answering_sizes(&budget).await,
        answering_sizes(&budget).await,
    );
    let mut paused = Vec::new();
    for _ in 0..4 {
        assert!(!stopped.may_run_out_of_credit());
        paused.push(download(&stopped, 12 * MIB).await);
        tokio::time::sleep(SECOND).await;
    }
    assert!(stopped.may_run_out_of_credit() && !other.may_run_out_of_credit());
    let mut new = download(&other, MIB).await;
    let whole = tokio::time::timeout(SECOND, is_whole(&mut new, MIB)).await;
    assert_eq!(whole, Ok(true));
    for body in &mut paused {
        assert!(is_whole(body, 12 * MIB).await);
    }
    assert!(!stopped.may_run_out_of_credit());
}

#[tokio::test(start_paused = true)]
async fn a_connection_is_paid_once_what_others_read_makes_room() {
    let budget = ReceiveBudget::new(32 * MIB);
    let (mut ways, mut bodies) = (Vec::new(), Vec::new());
    for count in [2, 2, 5] {
        let (client, server) = link(ROUND_TRIP);
        answer_sizes(server);
        let (sender, _) = dial_pinging(client, &budget).await;
        let mut own = Vec::new();
        for _ in 0..count {
            own.push(download(&sender, 6 * MIB).await);
        }
        tokio::time::sleep(2 * SECOND).await;
        ways.push(sender);
        bodies.push(own);
    }
    for body in bodies[..2].iter_mut().flatten() {
        assert!(is_whole(body, 6 * MIB).await);
    }
    let mut new = download(&ways[2], MIB).await;
    let whole = tokio::time::timeout(SECOND, is_whole(&mut new, MIB)).await;
    assert_eq!(whole, Ok(true));
}

#[tokio::test(start_paused = true)]
async fn a_budget_told_to_wait_120_s_cancels_nothing_sooner() {
    let budget = ReceiveBudget::with_unread_for(4 * MIB, 120 * SECOND);
    let way = answering_sizes(&budget).await;
    for (unread_for, whole) in [(118, true), (123, false)] {
        let mut paused = download(&way, 5 * MIB).await;
        tokio::time::sleep(unread_for * SECOND).await;
        assert_eq!(is_whole(&mut paused, 5 * MIB).await, whole, "{unread_for}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_download_is_forgotten_once_its_taker_takes_nothing() {
    let budget = ReceiveBudget::with_unread_for(4 * MIB, 120 * SECOND);
    let way = answering_sizes(&budget).await;
    let taken = Arc::new(AtomicU64::new(0));
    let mut sender = way.clone().ready().await.unwrap();
    let request = http::Request::get(format!("https://localhost/{}", 5 * MIB));
    let request = request.body(()).unwrap();
    let (mut response, _) = sender.send_request(request, true).unwrap();
    let seen = taken.clone();
    response.set_taker(move || seen.load(Ordering::SeqCst));
    let mut body = response.await.unwrap().into_body();
    for _ in 0..5 {
        tokio::time::sleep(100 * SECOND).await;
        taken.fetch_add(1, Ordering::SeqCst);
    }
    assert!(body.flow_control().used_capacity() > 0);
    tokio::time::sleep(118 * SECOND).await;
    assert!(body.flow_control().used_capacity() > 0);
    tokio::time::sleep(20 * SECOND).await;
    assert!(!is_whole(&mut body, 5 * MIB).await);
}

async fn dial_narrowing(budget: &Arc<ReceiveBudget>, stream: usize, least: usize) -> Sender {
    dial_wide(budget, stream, 32 * MIB, least).await
}

async fn dial_wide(
    budget: &Arc<ReceiveBudget>,
    stream: usize,
    connection_window: usize,
    least: usize,
) -> Sender {
    let (io, server) = link(ROUND_TRIP);
    answer_sizes(server);
    let mut builder = client::Builder::new();
    builder.initial_window_size(stream as u32);
    builder.initial_connection_window_size(connection_window as u32);
    builder.receive_budget(budget);
    let (sender, mut connection) = builder.handshake(io).await.unwrap();
    connection.grow_receive_windows(MAX as u32);
    connection.narrow_window_with_budget(least as u32);
    tokio::spawn(connection);
    sender
}

struct App {
    body: RecvStream,
    taken: Arc<AtomicU64>,
}

impl App {
    async fn download(sender: &Sender, size: usize) -> Self {
        Self::open(sender, size).await
    }

    async fn open(sender: &Sender, path: impl std::fmt::Display) -> Self {
        let mut sender = sender.clone().ready().await.unwrap();
        let request = http::Request::get(format!("https://localhost/{path}"));
        let (mut response, _) = (sender.send_request(request.body(()).unwrap(), true)).unwrap();
        let taken = Arc::new(AtomicU64::new(0));
        let seen = taken.clone();
        response.set_taker(move || seen.load(Ordering::SeqCst));
        let body = response.await.unwrap().into_body();
        App { body, taken }
    }

    async fn relay(&mut self, size: usize, takes: bool) -> Duration {
        let (started, mut got) = (Instant::now(), 0);
        while got < size {
            let data = self.body.data().await.unwrap().unwrap();
            if takes {
                self.taken.fetch_add(data.len() as u64, Ordering::SeqCst);
            }
            (self.body.flow_control().release_capacity(data.len())).unwrap();
            got += data.len();
        }
        started.elapsed()
    }
}

#[tokio::test(start_paused = true)]
async fn a_wide_connection_narrows_as_what_nobody_reads_fills_the_budget() {
    let budget = ReceiveBudget::new(32 * MIB);
    let sender = dial_narrowing(&budget, 2 * MIB, 4 * MIB).await;
    let mut stopped = Vec::new();
    for _ in 0..40 {
        stopped.push(download(&sender, 4 * MIB).await);
    }
    tokio::time::sleep(2 * SECOND).await;
    let unread = |body: &mut RecvStream| body.flow_control().used_capacity();
    let held: usize = stopped.iter_mut().map(unread).sum();
    assert!((32 * MIB..=37 * MIB).contains(&held), "{held}");
}

#[tokio::test(start_paused = true)]
async fn wide_connections_share_what_is_left_of_the_budget() {
    let budget = ReceiveBudget::new(32 * MIB);
    let mut connections = Vec::new();
    for _ in 0..4 {
        connections.push(dial_wide(&budget, 2 * MIB, 8 * MIB, MIB).await);
    }
    assert_eq!(budget.open_connections(), 4);
    let mut stopped = Vec::new();
    for _ in 0..16 {
        for sender in &connections {
            stopped.push(download(sender, 4 * MIB).await);
        }
    }
    tokio::time::sleep(2 * SECOND).await;
    let unread = |body: &mut RecvStream| body.flow_control().used_capacity();
    let held: usize = stopped.iter_mut().map(unread).sum();
    assert!((30 * MIB..=48 * MIB).contains(&held), "{held}");
}

#[tokio::test(start_paused = true)]
async fn past_a_full_budget_only_apps_that_read_grow_and_one_that_paused_makes_room() {
    let budget = ReceiveBudget::with_unread_for(4 * MIB, 120 * SECOND);
    let full = answering_sizes(&budget).await;
    let _stopped = download(&full, 16 * MIB).await;
    tokio::time::sleep(SECOND).await;
    assert_eq!(budget.free(), 0);
    let spare = dial_narrowing(&budget, START, 16 * MIB).await;
    let mut relays = tokio::task::JoinSet::new();
    for _ in 0..8 {
        let mut stopped = App::download(&spare, 16 * MIB).await;
        relays.spawn(async move {
            stopped.relay(2 * MIB, false).await;
            stopped
        });
    }
    let mut kept = relays.join_all().await;
    tokio::time::sleep(SECOND).await;
    let unread = |app: &mut App| app.body.flow_control().used_capacity();
    let held = kept.iter_mut().map(unread).max();
    assert!(held < Some(2 * START), "{held:?}");
    for _ in 0..4 {
        let mut app = App::download(&spare, 64 * MIB).await;
        let took = app.relay(8 * MIB, true).await;
        assert!(took < 2 * SECOND, "{took:?}");
        kept.push(app);
        tokio::time::sleep(5 * SECOND).await;
    }
}

fn past_the_budget() -> Arc<ReceiveBudget> {
    ReceiveBudget::with_stream_part(32 * MIB, 64 * MIB, 120 * SECOND, 4)
}

fn held(bodies: &mut [RecvStream]) -> usize {
    let unread = |body: &mut RecvStream| body.flow_control().used_capacity();
    bodies.iter_mut().map(unread).sum()
}

#[tokio::test(start_paused = true)]
async fn past_all_it_may_hold_a_budget_gives_up_what_was_never_read_after_30_s() {
    let budget = past_the_budget();
    let sender = dial_wide(&budget, 2 * MIB, 128 * MIB, 4 * MIB).await;
    let mut paused = App::download(&sender, 4 * MIB).await;
    paused.relay(3 * MIB / 2, true).await;
    let mut forgotten = Vec::new();
    for _ in 0..64 {
        forgotten.push(App::download(&sender, 4 * MIB).await);
    }
    tokio::time::sleep(100 * SECOND).await;
    let mut resets = 0;
    for mut app in forgotten {
        resets += usize::from(!is_whole(&mut app.body, 4 * MIB).await);
    }
    assert!((1..=40).contains(&resets), "{resets} of 64");
    while let Some(data) = paused.body.data().await {
        let data = data.expect("a paused download");
        (paused.body.flow_control().release_capacity(data.len())).unwrap();
    }
}

#[tokio::test(start_paused = true)]
async fn a_stream_open_or_new_is_answered_past_a_full_budget_until_all_it_may_hold_is_unread() {
    let budget = past_the_budget();
    let sender = dial_narrowing(&budget, 2 * MIB, 4 * MIB).await;
    let mut idle = download(&sender, format!("{MIB}?6")).await;
    let mut stopped = Vec::new();
    for _ in 0..24 {
        stopped.push(download(&sender, 4 * MIB).await);
    }
    tokio::time::sleep(4 * SECOND).await;
    let filled = held(&mut stopped);
    assert!(filled >= 32 * MIB, "{filled}");
    assert!(!sender.may_run_out_of_credit());
    let mut new = download(&sender, MIB).await;
    for body in [&mut new, &mut idle] {
        let answer = tokio::time::timeout(2 * SECOND, is_whole(body, MIB)).await;
        assert_eq!(answer, Ok(true));
    }
    for _ in 0..80 {
        stopped.push(download(&sender, 4 * MIB).await);
    }
    tokio::time::sleep(2 * SECOND).await;
    assert!(sender.may_run_out_of_credit());
    let held = held(&mut stopped);
    assert!((64 * MIB..=(64 + 33) * MIB).contains(&held), "{held}");
}

#[tokio::test(start_paused = true)]
async fn nothing_is_cancelled_while_the_budget_has_room() {
    let budget = ReceiveBudget::new(16 * MIB);
    let way = answering_sizes(&budget).await;
    let mut paused = Vec::new();
    for _ in 0..3 {
        paused.push(download(&way, 4 * MIB).await);
    }
    tokio::time::sleep(600 * SECOND).await;
    for body in &mut paused {
        assert!(is_whole(body, 4 * MIB).await);
    }
}

#[tokio::test(start_paused = true)]
async fn uploads_that_speak_again_all_at_once_leave_the_others_and_the_pings_their_way() {
    const CONNECTIONS: usize = 16;
    const SIZE: usize = 32 * MIB;
    let budget = ReceiveBudget::new(SIZE);
    let mut held = Vec::new();
    for _ in 0..CONNECTIONS {
        let (client, server) = link(ROUND_TRIP);
        let mut streams = listen(server, &budget);
        let (sender, ping) = dial_pinging(client, &ReceiveBudget::new(SIZE)).await;
        let silent = fallen_silent(&sender, &mut streams, 6).await;
        tokio::time::sleep(2 * SECOND).await;
        held.push((sender, ping, streams, silent));
    }
    let (mut bodies, mut kept, mut connections) = (Vec::new(), Vec::new(), Vec::new());
    for (sender, ping, streams, silent) in held {
        for (response, send, (request, respond)) in silent {
            tokio::spawn(send_all(send, 16 * MIB, false));
            bodies.push(request.into_body());
            kept.push((response, respond));
        }
        connections.push((sender, ping, streams));
    }
    tokio::time::sleep(2 * SECOND).await;
    let held: usize = unread(&mut bodies).await.iter().sum();
    assert!(held >= SIZE, "{held}");
    let mut live = tokio::task::JoinSet::new();
    for (sender, mut ping, mut streams) in connections {
        live.spawn(async move {
            let answered = answered(&mut ping).await;
            (answered, upload_beside(&sender, &mut streams).await)
        });
    }
    let took = live.join_all().await;
    let at_start = ROUND_TRIP * (32 * MIB / START) as u32;
    let alive = |&(answered, took): &(Duration, Duration)| answered < SECOND && took < at_start;
    assert!(took.iter().all(alive), "{took:?}");
    tokio::time::sleep(60 * SECOND).await;
    let held: usize = unread(&mut bodies).await.iter().sum();
    assert!(held < SIZE, "{held}");
    drop((bodies, kept));
    tokio::time::sleep(SETTLED).await;
    assert_eq!(budget.free(), SIZE);
}

#[tokio::test(start_paused = true)]
async fn a_download_beside_stopped_ones_keeps_its_speed() {
    let mut alone = Duration::ZERO;
    for stopped in [0, 1, 2, 4, 8, 16] {
        let (client, server) = link(2 * ROUND_TRIP);
        serve(server, 256 * MIB);
        let budget = ReceiveBudget::new(384 * MIB);
        let (sender, mut connection) = client::Builder::new()
            .receive_budget(&budget)
            .handshake::<_, Bytes>(client)
            .await
            .unwrap();
        connection.grow_receive_windows(MAX as u32);
        tokio::spawn(connection);
        let mut bodies = Vec::new();
        for _ in 0..stopped {
            let mut body = open(&sender).await;
            read(&mut body, 24 * MIB).await;
            bodies.push(body);
        }
        tokio::time::sleep(SETTLED).await;
        let start = Instant::now();
        read(&mut open(&sender).await, 128 * MIB).await;
        let took = start.elapsed();
        if stopped == 0 {
            alone = took;
        }
        assert!(took < alone * 11 / 10, "{stopped}: {alone:?} {took:?}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_post_that_goes_on_for_another_gets_the_window_it_earned() {
    let (client, server) = link(Duration::from_millis(200));
    let budget = ReceiveBudget::new(256 * MIB);
    let mut streams = listen(server, &budget);
    let sender = dial(client, None).await;
    let mut earned = 0;
    let mut took = Vec::new();
    for _ in 0..12 {
        let start = Instant::now();
        let _responses = uploads(&sender, 1, MIB).await;
        let (request, _respond) = next(&mut streams).await;
        let mut body = request.into_body();
        body.flow_control().inherit_window(earned);
        read(&mut body, MIB).await;
        earned = body.flow_control().earned_window();
        took.push(start.elapsed());
    }
    assert!(took[11] < Duration::from_millis(350), "{took:?}");
    let _responses = uploads(&sender, 1, MIB).await;
    let (request, _respond) = next(&mut streams).await;
    assert_eq!(
        request.into_body().flow_control().earned_window(),
        START as u32
    );
}

#[tokio::test(start_paused = true)]
async fn uploads_to_a_site_that_paused_go_on_from_where_they_stopped() {
    const POST: usize = MIB;
    for (size, paused_at) in [(8 * MIB, 0), (8 * MIB, 3 * MIB), (256 * MIB, 40 * MIB)] {
        let (client, server) = link(ROUND_TRIP);
        let budget = ReceiveBudget::new(size);
        let mut streams = listen(server, &budget);
        let sender = dial(client, None).await;
        let upload = tokio::spawn({
            let sender = sender.clone();
            async move {
                for _ in 0..64 {
                    let (response, mut send) = post(&sender).await;
                    assert!(write(&mut send, vec![0; POST].into()).await);
                    send.send_data(Bytes::new(), true).unwrap();
                    response.await.unwrap();
                }
            }
        });
        let (mut got, mut earned, mut paused) = (0, 0, false);
        for _ in 0..64 {
            let (request, mut respond) = next(&mut streams).await;
            let mut body = request.into_body();
            body.flow_control().inherit_window(earned);
            while let Some(data) = body.data().await {
                let n = data.unwrap().len();
                got += n;
                if got > paused_at && !paused {
                    paused = true;
                    tokio::time::sleep(Duration::from_secs(600)).await;
                }
                body.flow_control().release_capacity(n).unwrap();
            }
            earned = body.flow_control().earned_window();
            respond
                .send_response(http::Response::new(()), true)
                .unwrap();
        }
        assert_eq!(got, 64 * POST);
        upload.await.unwrap();
        drop(sender);
        tokio::time::sleep(SETTLED).await;
        assert_eq!(budget.free(), size);
    }
}

#[tokio::test(start_paused = true)]
async fn a_stopped_upload_holds_no_more_than_its_connection_allows_whatever_its_posts() {
    const HELD: usize = 16 * MIB;
    for (window, connection) in [(START, (1 << 31) - 1), (MIB, MIB)] {
        for size in [64 * KIB, 100 * KIB, 256 * KIB, 500 * KIB, 1_000_000] {
            let (client, server) = link(ROUND_TRIP);
            let budget = ReceiveBudget::new(256 * MIB);
            let (accepted, mut streams) = mpsc::unbounded_channel::<Accepted>();
            tokio::spawn({
                let budget = budget.clone();
                async move {
                    let mut connection = server::Builder::new()
                        .initial_window_size(window as u32)
                        .initial_connection_window_size(connection as u32)
                        .max_concurrent_streams(1000)
                        .receive_budget(&budget)
                        .handshake::<_, Bytes>(server)
                        .await
                        .unwrap();
                    connection.grow_receive_windows(MAX as u32);
                    connection.hold_new_streams_past(HELD as u32);
                    while let Some(Ok(stream)) = connection.accept().await {
                        let _ = accepted.send(stream);
                    }
                }
            });
            let sender = dial(client, None).await;
            let posts = 48 * MIB / size;
            let stopped = tokio::spawn({
                let sender = sender.clone();
                async move {
                    let mut responses = Vec::new();
                    for _ in 0..posts {
                        let (response, mut send) = post(&sender).await;
                        assert!(write(&mut send, vec![0; size].into()).await);
                        send.send_data(Bytes::new(), true).unwrap();
                        responses.push(response);
                        tokio::time::sleep(Duration::from_millis(3)).await;
                    }
                    for response in responses {
                        response.await.unwrap();
                    }
                }
            });
            let mut bodies = Vec::new();
            while let Ok(Some(stream)) =
                tokio::time::timeout(Duration::from_secs(5), streams.recv()).await
            {
                bodies.push(stream);
            }
            let held = 256 * MIB - budget.free();
            assert!(held <= HELD + 4 * MIB, "{size} at {window}: {held}");

            let began = Instant::now();
            let (_response, mut send) = post(&sender).await;
            send.send_data(vec![0; 10 * KIB].into(), true).unwrap();
            let (request, _respond) = next(&mut streams).await;
            assert_eq!(drain(&mut request.into_body()).await, 10 * KIB);
            assert!(began.elapsed() < ROUND_TRIP, "{size} at {window}");

            let began = Instant::now();
            for _ in 0..8 {
                let (response, mut send) = post(&sender).await;
                let writer = tokio::spawn(async move {
                    assert!(write(&mut send, vec![0; size].into()).await);
                    send.send_data(Bytes::new(), true).unwrap();
                });
                let (request, mut respond) = next(&mut streams).await;
                let mut body = request.into_body();
                assert_eq!(drain(&mut body).await, size);
                respond
                    .send_response(http::Response::new(()), true)
                    .unwrap();
                writer.await.unwrap();
                response.await.unwrap();
            }
            assert!(
                began.elapsed() < Duration::from_secs(8),
                "{size} at {window}"
            );

            let mut got = 0;
            let mut bodies = bodies.into_iter();
            for _ in 0..posts {
                let (request, mut respond) = match bodies.next() {
                    Some(stream) => stream,
                    None => next(&mut streams).await,
                };
                got += drain(&mut request.into_body()).await;
                respond
                    .send_response(http::Response::new(()), true)
                    .unwrap();
            }
            assert_eq!(got, posts * size);
            stopped.await.unwrap();
            drop(sender);
            tokio::time::sleep(SETTLED).await;
            assert_eq!(budget.free(), 256 * MIB);
        }
    }
}

async fn drain(body: &mut RecvStream) -> usize {
    let mut got = 0;
    while let Some(data) = body.data().await {
        let n = data.unwrap().len();
        got += n;
        body.flow_control().release_capacity(n).unwrap();
    }
    got
}

struct Raw {
    io: DuplexStream,
    window: i64,
    lowered: bool,
    initial: i64,
    watched: u32,
    first: i64,
    settings: usize,
    gone: Option<u32>,
    away: Option<u32>,
    over: bool,
}

impl Raw {
    async fn dial(io: DuplexStream) -> Self {
        let mut raw = Raw {
            io,
            window: 65_535,
            lowered: false,
            initial: 0,
            watched: 1,
            first: 0,
            settings: 0,
            gone: None,
            away: None,
            over: false,
        };
        raw.io
            .write_all(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n")
            .await
            .unwrap();
        raw.frame(4, 0, 0, &[]).await;
        raw
    }

    async fn frame(&mut self, kind: u8, flags: u8, stream: u32, payload: &[u8]) {
        let mut head = (payload.len() as u32).to_be_bytes()[1..].to_vec();
        head.extend([kind, flags]);
        head.extend(stream.to_be_bytes());
        head.extend(payload);
        self.over |= self.io.write_all(&head).await.is_err();
    }

    async fn post(&mut self, stream: u32) {
        self.frame(1, 4, stream, &[0x83, 0x84, 0x86, 0x41, 1, b'a'])
            .await;
    }

    async fn data(&mut self, stream: u32, len: usize) {
        self.window -= len as i64;
        self.first -= if stream == self.watched {
            len as i64
        } else {
            0
        };
        self.frame(0, 0, stream, &vec![0; len]).await;
    }

    async fn hear(&mut self, wait: Duration) {
        while let Ok(Ok(head)) = tokio::time::timeout(wait, async {
            let mut head = [0; 9];
            self.io.read_exact(&mut head).await.map(|_| head)
        })
        .await
        {
            let mut payload = vec![0; u32::from_be_bytes([0, head[0], head[1], head[2]]) as usize];
            if self.io.read_exact(&mut payload).await.is_err() {
                break;
            }
            let word = |at: usize| u32::from_be_bytes(payload[at..at + 4].try_into().unwrap());
            match head[3] {
                4 if head[4] == 0 => {
                    self.settings += 1;
                    self.lowered |= payload == [0, 4, 0, 0, 64, 0];
                    for entry in payload.chunks(6).filter(|entry| entry[1] == 4) {
                        self.initial =
                            i64::from(u32::from_be_bytes(entry[2..].try_into().unwrap()));
                    }
                }
                3 => self.gone = Some(word(0)),
                7 => self.away = Some(word(4)),
                8 if head[5..] == [0; 4] => self.window += i64::from(word(0)),
                8 if head[5..] == self.watched.to_be_bytes() => self.first += i64::from(word(0)),
                _ => {}
            }
        }
    }
}

#[tokio::test(start_paused = true)]
async fn posts_to_a_site_that_stopped_send_nothing_once_the_budget_is_spent() {
    const POST: usize = 20 * KIB;
    let budget = ReceiveBudget::new(8 * MIB);
    let mut kept = Vec::new();
    for _ in 0..100 {
        let (client, server) = link(ROUND_TRIP);
        let (accepted, mut streams) = mpsc::unbounded_channel::<Accepted>();
        let shared = budget.clone();
        tokio::spawn(async move {
            let mut connection = server::Builder::new()
                .initial_window_size(START as u32)
                .initial_connection_window_size((1 << 31) - 1)
                .receive_budget(&shared)
                .handshake::<_, Bytes>(server)
                .await
                .unwrap();
            connection.hold_new_streams_past(MAX as u32);
            while let Some(Ok(stream)) = connection.accept().await {
                let _ = accepted.send(stream);
            }
        });
        let sender = dial(client, None).await;
        for _ in 0..100 {
            let (response, send) = post(&sender).await;
            tokio::spawn(send_all(send, POST, true));
            kept.push((response, None));
            tokio::time::sleep(Duration::from_millis(4)).await;
        }
        while let Ok(Some(stream)) = tokio::time::timeout(SECOND / 10, streams.recv()).await {
            kept.last_mut()
                .unwrap()
                .1
                .get_or_insert_with(Vec::new)
                .push(stream);
        }
    }
    let held: usize = (kept.iter_mut())
        .flat_map(|(_, streams)| streams.iter_mut().flatten())
        .map(|(request, _)| request.body_mut().flow_control().used_capacity())
        .sum();
    assert!(held < 100 * MIB, "{held}");
}

fn listen_holding(
    io: impl tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
    held: usize,
    lends: bool,
) -> mpsc::UnboundedReceiver<Accepted> {
    let (accepted, streams) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        let mut connection = server::Builder::new()
            .initial_window_size(MIB as u32)
            .initial_connection_window_size(MIB as u32)
            .max_concurrent_streams(250)
            .receive_budget(&ReceiveBudget::new(1024 * MIB))
            .handshake::<_, Bytes>(io)
            .await
            .unwrap();
        connection.grow_receive_windows(MAX as u32);
        connection.hold_new_streams_past(held as u32);
        if lends {
            connection.lend_lowered_windows();
        }
        while let Some(Ok(stream)) = connection.accept().await {
            let _ = accepted.send(stream);
        }
    });
    streams
}

#[tokio::test(start_paused = true)]
async fn a_frame_taken_from_a_window_before_it_was_lowered_is_let_in_and_no_more() {
    let (client, server) = tokio::io::duplex(4 * MIB);
    let _streams = listen_holding(server, 4 * MIB, false);
    let mut raw = Raw::dial(client).await;
    raw.hear(SETTLED).await;
    raw.frame(4, 1, 0, &[]).await;
    let mut stream = 1;
    while !raw.lowered {
        raw.post(stream).await;
        for _ in 0..32 {
            raw.data(stream, 16 * KIB).await;
        }
        raw.hear(SETTLED).await;
        stream += 2;
    }
    raw.frame(4, 1, 0, &[]).await;
    for _ in 0..32 {
        raw.data(1, 16 * KIB).await;
    }
    raw.hear(SETTLED).await;
    assert_eq!((raw.gone, raw.away), (None, None));
    raw.data(1, 1).await;
    raw.hear(SETTLED).await;
    assert_eq!(raw.gone, Some(3));
}

#[tokio::test(start_paused = true)]
async fn uploads_opened_at_once_get_their_windows_back_out_of_the_budget() {
    const UPLOADS: usize = 200;
    let (client, server) = link(ROUND_TRIP);
    let budget = ReceiveBudget::new(32 * MIB);
    let (accepted, mut streams) = mpsc::unbounded_channel::<Accepted>();
    tokio::spawn(async move {
        let mut connection = server::Builder::new()
            .initial_window_size(MIB as u32)
            .initial_connection_window_size(MIB as u32)
            .receive_budget(&budget)
            .handshake::<_, Bytes>(server)
            .await
            .unwrap();
        connection.grow_receive_windows(MAX as u32);
        connection.hold_new_streams_past(MAX as u32);
        connection.lend_lowered_windows();
        while let Some(Ok(stream)) = connection.accept().await {
            let _ = accepted.send(stream);
        }
    });
    let sender = dial(client, None).await;
    let _responses = uploads(&sender, UPLOADS, 2 * MIB).await;
    let mut stopped = Vec::new();
    for _ in 0..UPLOADS {
        let (request, respond) = next(&mut streams).await;
        let mut body = request.into_body();
        read(&mut body, 32 * KIB).await;
        stopped.push((body, respond));
    }
    tokio::time::sleep(10 * SECOND).await;
    let held: usize = (stopped.iter_mut())
        .map(|(body, _)| body.flow_control().used_capacity())
        .sum();
    assert!(held < 32 * MIB + UPLOADS * 64 * KIB, "{held}");
}

async fn read_what_came(streams: &mut [Accepted]) {
    for (request, _) in streams {
        while let Ok(Some(data)) = tokio::time::timeout(SETTLED, request.body_mut().data()).await {
            let n = data.unwrap().len();
            request
                .body_mut()
                .flow_control()
                .release_capacity(n)
                .unwrap();
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_stream_opened_under_a_lowered_window_starts_small_and_has_all_of_it_later() {
    let (client, server) = tokio::io::duplex(4 * MIB);
    let mut streams = listen_holding(server, 4 * MIB, true);
    let mut raw = Raw::dial(client).await;
    raw.hear(SETTLED).await;
    raw.frame(4, 1, 0, &[]).await;
    let mut stopped = Vec::new();
    while !raw.lowered {
        let stream = 2 * stopped.len() as u32 + 3;
        raw.post(stream).await;
        for _ in 0..32 {
            raw.data(stream, 16 * KIB).await;
        }
        raw.hear(SETTLED).await;
        stopped.push(next(&mut streams).await);
    }
    raw.frame(4, 1, 0, &[]).await;
    raw.watched = 2 * stopped.len() as u32 + 3;
    raw.post(raw.watched).await;
    let (request, _respond) = next(&mut streams).await;
    let _reader = tokio::spawn(async move { drain(&mut request.into_body()).await });
    raw.hear(SETTLED).await;
    assert_eq!(raw.initial + raw.first, 64 * KIB as i64);

    read_what_came(&mut stopped).await;
    raw.hear(SETTLED).await;
    assert_eq!(raw.initial, MIB as i64);
    raw.frame(4, 1, 0, &[]).await;
    for _ in 0..100 {
        raw.data(raw.watched, 16 * KIB).await;
        raw.hear(SETTLED).await;
    }
    let window = raw.initial + raw.first;
    assert!(window >= MIB as i64 / 2, "{window}");
    assert_eq!((raw.gone, raw.away), (None, None));
}

#[tokio::test(start_paused = true)]
async fn an_upload_that_is_read_keeps_its_window_through_a_lowering_and_no_more_after() {
    const FULL: i64 = MIB as i64;
    let (client, server) = tokio::io::duplex(4 * MIB);
    let mut streams = listen_holding(server, 4 * MIB, false);
    let mut raw = Raw::dial(client).await;
    raw.hear(SETTLED).await;
    raw.frame(4, 1, 0, &[]).await;
    raw.post(1).await;
    let (request, _respond) = next(&mut streams).await;
    let reader = tokio::spawn(async move { drain(&mut request.into_body()).await });
    let mut stopped = Vec::new();
    while !raw.lowered {
        let stream = 2 * stopped.len() as u32 + 3;
        raw.post(stream).await;
        for _ in 0..32 {
            raw.data(stream, 16 * KIB).await;
        }
        raw.hear(SETTLED).await;
        stopped.push(next(&mut streams).await);
    }
    raw.frame(4, 1, 0, &[]).await;
    raw.data(1, 16 * KIB).await;
    raw.hear(SETTLED).await;
    assert_eq!(raw.initial, 16 * KIB as i64);
    assert!(raw.initial + raw.first >= FULL / 2, "{}", raw.first);

    read_what_came(&mut stopped).await;
    raw.hear(SETTLED).await;
    assert_eq!(raw.initial, FULL);
    raw.frame(4, 1, 0, &[]).await;
    for _ in 0..100 {
        raw.data(1, 16 * KIB).await;
        raw.hear(SETTLED).await;
    }
    let window = raw.initial + raw.first;
    assert!((FULL / 2..=FULL).contains(&window), "{window}");
    assert_eq!((raw.gone, raw.away), (None, None));
    raw.frame(0, 1, 1, &[]).await;
    assert_eq!(reader.await.unwrap(), 101 * 16 * KIB);
}

#[tokio::test(start_paused = true)]
async fn a_client_that_never_acknowledges_settings_is_sent_away() {
    for acknowledges_the_first in [true, false] {
        let (client, server) = tokio::io::duplex(4 * MIB);
        let _streams = listen_holding(server, 4 * MIB, false);
        let mut raw = Raw::dial(client).await;
        raw.hear(SETTLED).await;
        if acknowledges_the_first {
            raw.frame(4, 1, 0, &[]).await;
        }
        let mut sent = 0;
        'streams: for stream in 0..250 {
            raw.post(2 * stream + 1).await;
            for _ in 0..64 {
                if raw.window < 16 * KIB as i64 {
                    raw.hear(SETTLED).await;
                }
                if raw.away.is_some() {
                    break 'streams;
                }
                raw.data(2 * stream + 1, 16 * KIB).await;
                sent += 16 * KIB;
            }
        }
        assert_eq!(raw.away, Some(4));
        assert_eq!(raw.lowered, acknowledges_the_first);
        assert!(sent <= 7 * MIB, "{sent}");
    }
}

struct Dice(u64);

impl Dice {
    fn roll(&mut self, sides: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 >> 11) as usize % sides
    }
}

#[tokio::test(start_paused = true)]
async fn no_frames_a_client_sends_while_windows_are_lowered_panic() {
    let games = std::env::var("H2_GAMES").map_or(300, |n| n.parse().unwrap());
    let (mut lowered, mut away, mut reset) = (0, 0, 0);
    for game in 1..=games {
        let mut dice = Dice(u64::wrapping_mul(game, 0x9E37_79B9_7F4A_7C15));
        let budget = ReceiveBudget::new([2 * MIB, 32 * MIB][dice.roll(2)]);
        let (client, server) = tokio::io::duplex(64 * MIB);
        let mut reads = Dice(dice.0 ^ 1);
        let window = [START, MIB][dice.roll(2)] as u32;
        let served = tokio::spawn({
            let budget = budget.clone();
            async move {
                let mut connection = server::Builder::new()
                    .initial_window_size(window)
                    .initial_connection_window_size([MIB, 16 * MIB][reads.roll(2)] as u32)
                    .max_concurrent_streams(100)
                    .receive_budget(&budget)
                    .handshake::<_, Bytes>(server)
                    .await?;
                connection.grow_receive_windows(MAX as u32);
                connection.hold_new_streams_past(2 * MIB as u32);
                if game % 2 == 0 {
                    connection.lend_lowered_windows();
                }
                let mut kept = Vec::new();
                while let Some(stream) = connection.accept().await {
                    let (request, respond) = stream?;
                    let mut body = request.into_body();
                    match reads.roll(4) {
                        0 => kept.push((body, respond)),
                        1 => drop(body),
                        how => {
                            let wait = Duration::from_millis(reads.roll(50) as u64);
                            tokio::spawn(async move {
                                let _respond = respond;
                                body.flow_control().inherit_window(MIB as u32);
                                while let Some(Ok(data)) = body.data().await {
                                    if how == 3 {
                                        tokio::time::sleep(wait).await;
                                    }
                                    let _ = body.flow_control().release_capacity(data.len());
                                }
                            });
                        }
                    }
                    if reads.roll(8) == 0 {
                        kept.clear();
                    }
                }
                Ok::<_, crate::Error>(())
            }
        });
        let mut raw = Raw::dial(client).await;
        let (acknowledges, wild) = (dice.roll(4) > 0, dice.roll(4) == 0);
        let (mut last, mut acknowledged) = (0, 0);
        for _ in 0..400 {
            let stream = (2 * dice.roll(last.max(1) + 2 * usize::from(wild)) + 1) as u32;
            match dice.roll(12) {
                _ if last == 0 && !wild => {
                    raw.post(1).await;
                    last = 1;
                }
                0..=2 => {
                    raw.post(2 * last as u32 + 1).await;
                    last += 1;
                }
                3 => raw.frame(3, 0, stream, &8u32.to_be_bytes()).await,
                4 if wild => {
                    raw.frame(0, 1, stream, &vec![0; dice.roll(16 * KIB)]).await;
                }
                5 if wild => {
                    let mut padded = vec![0; 1 + dice.roll(16 * KIB)];
                    padded[0] = dice.roll(256) as u8;
                    raw.frame(0, 8, stream, &padded).await;
                }
                6 if wild && dice.roll(8) == 0 => raw.frame(4, 1, 0, &[]).await,
                6 | 7 => {
                    let credit = (1 + dice.roll(MIB) as u32).to_be_bytes();
                    raw.frame(8, 0, [0, stream][dice.roll(2)], &credit).await;
                }
                _ => {
                    for _ in 0..dice.roll(40) {
                        let len = 1 + dice.roll(16 * KIB);
                        if wild || raw.window >= len as i64 {
                            raw.data(stream, len).await;
                        }
                    }
                }
            }
            if dice.roll(3) == 0 {
                raw.hear(Duration::from_millis(dice.roll(20) as u64)).await;
                while acknowledges && acknowledged < raw.settings {
                    acknowledged += 1;
                    raw.frame(4, 1, 0, &[]).await;
                }
            }
            if raw.over {
                break;
            }
        }
        lowered += usize::from(raw.lowered);
        away += usize::from(raw.away.is_some());
        reset += usize::from(raw.gone.is_some());
        drop(raw);
        if let Err(e) = served.await {
            panic!("game {game}: {e}");
        }
        tokio::time::sleep(Duration::from_secs(60)).await;
        assert_eq!(budget.free() % (2 * MIB), 0, "game {game}");
    }
    assert!(lowered > games as usize / 10, "{lowered} {away} {reset}");
    println!("lowered {lowered}, sent away {away}, reset {reset} of {games}");
}

async fn empty_end(window: u32, budget: bool) -> (Option<u32>, Option<u32>) {
    let (client, io) = tokio::io::duplex(4 * MIB);
    let (accepted, mut streams) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        let mut b = server::Builder::new();
        b.initial_window_size(window)
            .initial_connection_window_size(MIB as u32);
        if budget {
            b.receive_budget(&ReceiveBudget::new(64 * MIB));
        }
        let mut c = b.handshake::<_, Bytes>(io).await.unwrap();
        while let Some(Ok(s)) = c.accept().await {
            let _ = accepted.send(s);
        }
    });
    let mut raw = Raw::dial(client).await;
    raw.post(1).await;
    for _ in 0..3 {
        raw.data(1, 16 * KIB).await;
    }
    raw.data(1, 16 * KIB - 1).await;
    raw.hear(SETTLED).await;
    raw.frame(4, 1, 0, &[]).await;
    raw.frame(0, 1, 1, &[]).await;
    raw.hear(SETTLED).await;
    let _s = streams.recv().await;
    (raw.gone, raw.away)
}

#[tokio::test(start_paused = true)]
async fn an_empty_end_past_a_lowered_window_is_let_in() {
    for (w, b) in [
        (65_536, true),
        (16_384, true),
        (16_384, false),
        (32_768, false),
    ] {
        assert_eq!(
            empty_end(w, b).await,
            (None, None),
            "window {w}, budget {b}"
        );
    }
}

struct Upload {
    id: u32,
    win: i64,
    taken: usize,
    ended: bool,
    dead: bool,
    sent: usize,
}

async fn play(seed: u64, start: u32, max_frame: usize) -> (bool, bool) {
    let mut dice = Dice(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
    let total = [4 * MIB, 32 * MIB, 192 * MIB][dice.roll(3)];
    let may_cancel = total == 4 * MIB;
    let budget = ReceiveBudget::new(total);
    let (client, io) = tokio::io::duplex(256 * MIB);
    let conn_window = [(1u32 << 31) - 1, MIB as u32][dice.roll(2)];
    let (accepted, mut streams) = mpsc::unbounded_channel::<Accepted>();
    let b2 = budget.clone();
    let served = tokio::spawn(async move {
        let mut c = server::Builder::new()
            .initial_window_size(start)
            .initial_connection_window_size(conn_window)
            .max_frame_size(max_frame.max(16_384) as u32)
            .max_concurrent_streams(128)
            .receive_budget(&b2)
            .handshake::<_, Bytes>(io)
            .await
            .unwrap();
        c.grow_receive_windows(MAX as u32);
        c.hold_new_streams_past(16 * MIB as u32);
        while let Some(s) = c.accept().await {
            match s {
                Ok(s) => drop(accepted.send(s)),
                Err(e) => return Err(e),
            }
        }
        Ok(())
    });
    let mut io = client;
    io.write_all(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n\0\0\0\x04\0\0\0\0\0")
        .await
        .unwrap();
    let (mut conn, mut init) = (65_535i64, 65_535i64);
    let mut ss: Vec<Upload> = vec![];
    let mut bodies: Vec<Option<(Accepted, bool)>> = vec![];
    let mut buf: Vec<u8> = vec![];
    let (mut lowered, mut raised) = (false, false);
    let mut got = std::collections::HashMap::<u32, usize>::new();
    let mut next = 1u32;
    let frame = |kind: u8, flags: u8, id: u32, n: usize| {
        let mut f = (n as u32).to_be_bytes()[1..].to_vec();
        f.extend([kind, flags]);
        f.extend(id.to_be_bytes());
        f.resize(9 + n, 0);
        f
    };
    let steps = 1500;
    for step in 0..steps + 400 {
        let finishing = step >= steps;
        while let Ok(s) = streams.try_recv() {
            let stalls = dice.roll(3) > 0;
            bodies.push(Some((s, stalls)));
        }
        if finishing {
            bodies.iter_mut().flatten().for_each(|b| b.1 = false);
        }
        for slot in bodies.iter_mut() {
            let Some((s, stalls)) = slot else { continue };
            if *stalls && dice.roll(200) > 0 {
                continue;
            }
            let id = s.0.body().stream_id().as_u32();
            let mut end = false;
            let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
            for _ in 0..(if finishing { 1 << 20 } else { dice.roll(30) }) {
                match s.0.body_mut().poll_data(&mut cx) {
                    std::task::Poll::Ready(Some(Ok(d))) => {
                        *got.entry(id).or_default() += d.len();
                        s.0.body_mut()
                            .flow_control()
                            .release_capacity(d.len())
                            .unwrap();
                    }
                    std::task::Poll::Ready(Some(Err(e))) => {
                        let cancelled = may_cancel && e.reason() == Some(crate::Reason::CANCEL);
                        assert!(cancelled, "seed {seed}: body {id}: {e}");
                        ss.iter_mut().find(|s| s.id == id).unwrap().dead = true;
                        end = true;
                        break;
                    }
                    std::task::Poll::Ready(None) => {
                        end = true;
                        break;
                    }
                    _ => break,
                }
            }
            if end || (!finishing && dice.roll(3000) == 0) {
                if !end {
                    let i = ss.iter().position(|s| s.id == id).unwrap();
                    ss[i].dead = true;
                } else {
                    let _ = s.1.send_response(http::Response::new(()), true);
                }
                *slot = None;
            } else if !finishing && dice.roll(40) == 0 {
                s.0.body_mut().flow_control().inherit_window(MIB as u32);
            }
        }
        let mut writes: Vec<Vec<u8>> = vec![];
        for s in ss.iter_mut().filter(|s| s.taken > 0) {
            if dice.roll(3) > 0 || finishing {
                writes.push(frame(0, 0, s.id, std::mem::take(&mut s.taken)));
            }
        }
        for i in (1..writes.len()).rev() {
            writes.swap(i, dice.roll(i + 1));
        }
        if !finishing && ss.iter().filter(|s| !s.dead).count() < 100 && dice.roll(4) == 0 {
            ss.push(Upload {
                id: next,
                win: init,
                taken: 0,
                ended: false,
                dead: false,
                sent: 0,
            });
            let mut h = frame(1, 4, next, 6);
            h[9..].copy_from_slice(&[0x83, 0x84, 0x86, 0x41, 1, b'a']);
            writes.push(h);
            next += 2;
        }
        for s in ss.iter_mut().filter(|s| !s.ended && !s.dead) {
            if s.taken == 0 && s.win > 0 && conn > 0 && !finishing && dice.roll(2) == 0 {
                let n = s.win.min(conn).min(max_frame as i64);
                let n = if dice.roll(3) == 0 {
                    1 + dice.roll(n as usize)
                } else {
                    n as usize
                };
                s.win -= n as i64;
                conn -= n as i64;
                s.sent += n;
                s.taken = n;
            } else if s.taken == 0 && (finishing || dice.roll(60) == 0) {
                writes.push(frame(0, 1, s.id, 0));
                s.ended = true;
            }
        }
        for w in writes {
            io.write_all(&w).await.unwrap();
        }
        tokio::time::sleep(Duration::from_millis(1 + dice.roll(20) as u64)).await;
        if dice.roll(3) == 0 || finishing {
            let mut tmp = [0; 65536];
            while let Ok(Ok(n)) =
                tokio::time::timeout(Duration::from_millis(1), io.read(&mut tmp)).await
            {
                assert!(n > 0, "seed {seed}: closed");
                buf.extend(&tmp[..n]);
            }
        }
        while buf.len() >= 9 {
            let n = u32::from_be_bytes([0, buf[0], buf[1], buf[2]]) as usize;
            if buf.len() < 9 + n {
                break;
            }
            let f: Vec<u8> = buf.drain(..9 + n).collect();
            let id = u32::from_be_bytes(f[5..9].try_into().unwrap());
            let word = |at: usize| u32::from_be_bytes(f[at..at + 4].try_into().unwrap());
            match f[3] {
                4 if f[4] == 0 => {
                    for e in f[9..].chunks(6).filter(|e| e[1] == 4) {
                        let v = i64::from(u32::from_be_bytes(e[2..6].try_into().unwrap()));
                        if v == 16_384 && init > v {
                            lowered = true;
                        } else if lowered && v > init {
                            raised = true;
                        }
                        ss.iter_mut().for_each(|s| s.win += v - init);
                        init = v;
                    }
                    io.write_all(&[0, 0, 0, 4, 1, 0, 0, 0, 0]).await.unwrap();
                }
                8 if id == 0 => conn += i64::from(word(9)),
                8 => {
                    let s = ss.iter_mut().find(|s| s.id == id).unwrap();
                    s.win += i64::from(word(9));
                    assert!(s.win <= (1 << 31) - 1);
                }
                3 => {
                    let s = ss.iter_mut().find(|s| s.id == id).unwrap();
                    let cancelled = may_cancel && word(9) == 8;
                    assert!(
                        s.dead || cancelled,
                        "seed {seed}: stream {id} reset {}",
                        word(9)
                    );
                    s.dead = true;
                }
                7 => panic!("seed {seed}: GOAWAY {}", word(13)),
                _ => {}
            }
        }
    }
    assert!(
        bodies.iter().all(Option::is_none),
        "seed {seed}: bodies left"
    );
    for s in ss.iter().filter(|s| !s.dead) {
        assert_eq!(
            got.get(&s.id).copied().unwrap_or(0),
            s.sent,
            "seed {seed} stream {}",
            s.id
        );
    }
    assert_eq!(
        init,
        i64::from(start),
        "seed {seed}: the full window came back"
    );
    assert_eq!(budget.free(), total, "seed {seed}: every byte came back");
    drop(io);
    let _ = served.await;
    assert_eq!(budget.free(), total, "seed {seed}: after close");
    (lowered, raised)
}

#[tokio::test(start_paused = true)]
async fn a_client_that_keeps_to_its_windows_is_never_refused() {
    let games: u64 = std::env::var("H2_GAMES").map_or(40, |n| n.parse().unwrap());
    let (mut lowered, mut raised) = (0, 0);
    for seed in 1..=games {
        let start = [1 << 16, 1 << 20][(seed % 2) as usize];
        let frame = [16_384, 512 * KIB][(seed / 2 % 2) as usize];
        let (l, r) = play(seed, start, frame).await;
        lowered += usize::from(l);
        raised += usize::from(r);
    }
    assert!(raised > games as usize / 10, "{lowered} {raised}");
}

#[tokio::test(start_paused = true)]
async fn a_waiting_reader_gets_its_window_back_when_it_is_lowered() {
    let (client, io) = tokio::io::duplex(4 * MIB);
    tokio::spawn(async move {
        let mut c = server::Builder::new()
            .initial_window_size(START as u32)
            .initial_connection_window_size((1 << 31) - 1)
            .receive_budget(&ReceiveBudget::new(16 * MIB))
            .handshake::<_, Bytes>(io)
            .await
            .unwrap();
        c.grow_receive_windows(MAX as u32);
        c.hold_new_streams_past(MIB as u32);
        let mut first = true;
        let mut kept = vec![];
        while let Some(Ok((request, mut respond))) = c.accept().await {
            if std::mem::take(&mut first) {
                tokio::spawn(async move {
                    drain(&mut request.into_body()).await;
                    respond
                        .send_response(http::Response::new(()), true)
                        .unwrap();
                });
            } else {
                kept.push((request, respond));
            }
        }
    });
    let sender = dial(client, None).await;
    let (response, mut send) = post(&sender).await;
    write(&mut send, Bytes::from(vec![0; 20 * KIB])).await;
    tokio::time::sleep(SETTLED).await;
    let _stalled = uploads(&sender, 30, MIB).await;
    tokio::time::sleep(SETTLED).await;
    let rest = async {
        write(&mut send, Bytes::from(vec![0; 100 * KIB])).await;
        send.send_data(Bytes::new(), true).unwrap();
        response.await.unwrap();
    };
    tokio::time::timeout(Duration::from_secs(600), rest)
        .await
        .expect("the upload went on");
}

type Hook = Arc<std::sync::Mutex<Option<Box<dyn FnOnce() + Send>>>>;

struct Hooked {
    io: DuplexStream,
    hook: Hook,
}

impl tokio::io::AsyncRead for Hooked {
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        let read = std::pin::Pin::new(&mut self.io).poll_read(cx, buf);
        if read.is_pending() {
            if let Some(hook) = self.hook.lock().unwrap().take() {
                hook();
            }
        }
        read
    }
}

impl tokio::io::AsyncWrite for Hooked {
    fn poll_write(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        std::pin::Pin::new(&mut self.io).poll_write(cx, buf)
    }

    fn poll_flush(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.io).poll_flush(cx)
    }

    fn poll_shutdown(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.io).poll_shutdown(cx)
    }
}

async fn lowered(hook: &Hook) -> (Raw, Vec<Accepted>) {
    let (client, io) = tokio::io::duplex(4 * MIB);
    let hook = hook.clone();
    let mut streams = listen_holding(Hooked { io, hook }, 4 * MIB, false);
    let mut raw = Raw::dial(client).await;
    raw.hear(SETTLED).await;
    raw.frame(4, 1, 0, &[]).await;
    let mut stopped = Vec::new();
    while !raw.lowered {
        let stream = 2 * stopped.len() as u32 + 1;
        raw.post(stream).await;
        for _ in 0..32 {
            raw.data(stream, 16 * KIB).await;
        }
        raw.hear(SETTLED).await;
        stopped.push(next(&mut streams).await);
    }
    assert_eq!(raw.initial, 16 * KIB as i64);
    (raw, stopped)
}

fn read_all(bodies: &mut [RecvStream]) {
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    for body in bodies {
        while let std::task::Poll::Ready(Some(data)) = body.poll_data(&mut cx) {
            let n = data.unwrap().len();
            body.flow_control().release_capacity(n).unwrap();
        }
    }
}

fn halves(streams: Vec<Accepted>) -> (Vec<RecvStream>, Vec<server::SendResponse<Bytes>>) {
    let halves = |(request, respond): Accepted| (request.into_body(), respond);
    streams.into_iter().map(halves).unzip()
}

#[tokio::test(start_paused = true)]
async fn windows_read_free_while_the_connection_reads_are_raised_without_another_frame() {
    let hook = Hook::default();
    let (mut raw, stopped) = lowered(&hook).await;
    raw.frame(4, 1, 0, &[]).await;
    raw.hear(SETTLED).await;
    let (mut bodies, mut responses) = halves(stopped);
    let (done, all_read) = tokio::sync::oneshot::channel();
    *hook.lock().unwrap() = Some(Box::new(move || {
        read_all(&mut bodies);
        let _ = done.send(bodies);
    }));
    let _answer = responses[0]
        .send_response(http::Response::new(()), false)
        .unwrap();
    raw.hear(SETTLED).await;
    let _bodies = all_read.await.unwrap();
    assert_eq!(raw.initial, MIB as i64);
}

#[tokio::test(start_paused = true)]
async fn windows_read_free_before_the_lowering_is_acknowledged_are_raised_after_it() {
    let (mut raw, stopped) = lowered(&Hook::default()).await;
    let (mut bodies, _responses) = halves(stopped);
    read_all(&mut bodies);
    raw.hear(SETTLED).await;
    raw.frame(4, 1, 0, &[]).await;
    raw.hear(SETTLED).await;
    assert_eq!(raw.initial, MIB as i64);
}

#[tokio::test(start_paused = true)]
async fn windows_are_raised_once_the_unread_streams_are_let_go_of() {
    for reset in [true, false] {
        let (mut raw, stopped) = lowered(&Hook::default()).await;
        raw.frame(4, 1, 0, &[]).await;
        raw.hear(SETTLED).await;
        let (bodies, responses) = halves(stopped);
        drop(bodies);
        let _kept = (!reset).then_some(responses);
        raw.hear(SETTLED).await;
        assert_eq!(raw.initial, MIB as i64, "reset: {reset}");
    }
}

#[tokio::test(start_paused = true)]
async fn streams_that_froze_after_short_pauses_stay_counted() {
    for count in [12, 40] {
        let (client, server) = link(ROUND_TRIP);
        let budget = ReceiveBudget::new(192 * MIB);
        let mut streams = listen(server, &budget);
        let sender = dial(client, None).await;
        let _responses = uploads(&sender, count, 256 * MIB).await;
        let mut readers = tokio::task::JoinSet::new();
        for _ in 0..count {
            let (request, respond) = next(&mut streams).await;
            let mut body = request.into_body();
            readers.spawn(async move {
                read(&mut body, 32 * MIB).await;
                (body, respond)
            });
        }
        let mut frozen = readers.join_all().await;
        for _ in 0..3 {
            tokio::time::sleep(3 * SECOND).await;
            upload_beside(&sender, &mut streams).await;
            let bodies = frozen.iter_mut();
            let held: usize = bodies
                .map(|(body, _)| body.flow_control().used_capacity())
                .sum();
            let counted = 192 * MIB - budget.free();
            assert!(held > 64 * MIB, "{count}: {held}");
            assert!(counted >= held, "{count}: {counted} of {held}");
        }
    }
}

#[tokio::test(start_paused = true)]
async fn waves_of_uploads_that_freeze_cost_none_of_them_its_stream() {
    let budget = ReceiveBudget::new(192 * MIB);
    let (mut frozen, mut kept) = (Vec::new(), Vec::new());
    for _ in 0..40 {
        let (client, server) = link(ROUND_TRIP);
        let mut streams = listen(server, &budget);
        let sender = dial(client, None).await;
        let responses = uploads(&sender, 8, 256 * MIB).await;
        let mut readers = tokio::task::JoinSet::new();
        for _ in 0..8 {
            let (request, respond) = next(&mut streams).await;
            let mut body = request.into_body();
            readers.spawn(async move {
                let reading = async {
                    while let Some(data) = body.data().await {
                        let len = data.unwrap().len();
                        body.flow_control().release_capacity(len).unwrap();
                    }
                };
                let _ = tokio::time::timeout(2 * SECOND, reading).await;
                (body, respond)
            });
        }
        frozen.extend(readers.join_all().await);
        kept.push((sender, responses, streams));
        tokio::time::sleep(SECOND * 3 / 2).await;
    }
    let bodies = frozen.iter_mut();
    let held: usize = bodies
        .map(|(body, _)| body.flow_control().used_capacity())
        .sum();
    assert!(held < 200 * MIB, "{held}");
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    for response in kept.iter_mut().flat_map(|(_, responses, _)| responses) {
        assert!(std::future::Future::poll(std::pin::Pin::new(response), &mut cx).is_pending());
    }
}

const LOWERED: usize = 96 * KIB;
const FULL: usize = 512 * KIB;

fn small_budget(own: usize) -> Arc<ReceiveBudget> {
    ReceiveBudget::with_own_for_all(8 * MIB, 8 * MIB, 120 * SECOND, 2, Some(own))
}

fn answer_in_two(server: DuplexStream) {
    tokio::spawn(async move {
        let mut connection = server::handshake(server).await.unwrap();
        while let Some(Ok((request, mut respond))) = connection.accept().await {
            let mut sizes = request.uri().path()[1..].split('/');
            let mut next = || sizes.next().unwrap().parse::<usize>().unwrap();
            let (first, pause, rest) = (next(), next() as u32, next());
            let send = respond.send_response(http::Response::new(()), false);
            tokio::spawn(async move {
                let mut send = send.unwrap();
                if first == 0 || write(&mut send, vec![0; first].into()).await {
                    tokio::time::sleep(pause * Duration::from_millis(1)).await;
                    if write(&mut send, vec![0; rest].into()).await {
                        let _ended = send.send_data(Bytes::new(), true);
                    }
                }
            });
        }
    });
}

async fn dial_lowering(credit: BrowserCredit, budget: &Arc<ReceiveBudget>) -> Sender {
    dial_lowering_far(credit, budget, ROUND_TRIP).await
}

async fn dial_lowering_far(
    credit: BrowserCredit,
    budget: &Arc<ReceiveBudget>,
    round_trip: Duration,
) -> Sender {
    let (io, server) = link(round_trip);
    answer_in_two(server);
    lowering(credit, budget, io).await
}

async fn lowering(credit: BrowserCredit, budget: &Arc<ReceiveBudget>, io: DuplexStream) -> Sender {
    let window = match credit {
        BrowserCredit::Chrome => FULL,
        BrowserCredit::Firefox => 128 * KIB,
    };
    let receive = BrowserReceive {
        credit,
        stream_boost: (FULL - window) as u32,
        header_list: None,
    };
    let mut builder = with_browser_receive(receive, client::Builder::new);
    builder
        .initial_window_size(window as u32)
        .initial_connection_window_size(4 * MIB as u32)
        .receive_budget(budget);
    let (sender, mut connection) = builder.handshake(io).await.unwrap();
    connection.grow_receive_windows(6 * MIB as u32);
    connection.lower_windows_with_budget(LOWERED as u32);
    tokio::spawn(connection);
    sender
}

async fn fill(budget: &Arc<ReceiveBudget>) -> Vec<RecvStream> {
    let mut stopped = Vec::new();
    for _ in 0..2 {
        let sender = dial_lowering(BrowserCredit::Chrome, budget).await;
        for _ in 0..12 {
            stopped.push(download(&sender, format!("0/0/{}", 4 * MIB)).await);
        }
    }
    tokio::time::sleep(SECOND).await;
    stopped
}

async fn whole_within(body: &mut RecvStream, size: usize, wait: Duration) -> bool {
    matches!(
        tokio::time::timeout(wait, is_whole(body, size)).await,
        Ok(true)
    )
}

#[tokio::test(start_paused = true)]
async fn a_reader_that_waits_goes_on_after_its_window_is_lowered() {
    for credit in [BrowserCredit::Chrome, BrowserCredit::Firefox] {
        for came in [100 * KIB, 200 * KIB, 250 * KIB] {
            let budget = small_budget(MIB);
            let sender = dial_lowering(credit, &budget).await;
            let mut body = download(&sender, format!("{came}/20000/{}", 2 * MIB)).await;
            let reader = tokio::spawn(async move {
                let whole = whole_within(&mut body, came + 2 * MIB, 60 * SECOND).await;
                whole
            });
            tokio::time::sleep(SECOND).await;
            let mut stopped = Vec::new();
            for _ in 0..12 {
                stopped.push(download(&sender, format!("0/0/{}", 4 * MIB)).await);
            }
            let _others = fill(&budget).await;
            assert!(reader.await.unwrap(), "{came}");
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_new_stream_starts_small_while_the_budget_is_full_and_whole_once_it_is_read() {
    for credit in [BrowserCredit::Chrome, BrowserCredit::Firefox] {
        let budget = small_budget(MIB);
        let sender = dial_lowering(credit, &budget).await;
        let mut first = [download(&sender, format!("0/0/{}", 4 * MIB)).await];
        tokio::time::sleep(SECOND).await;
        assert_eq!(held(&mut first), FULL);
        let stopped = fill(&budget).await;
        let told = download(&sender, format!("0/0/{}", 4 * MIB)).await;
        tokio::time::sleep(SECOND).await;
        let mut late = [download(&sender, format!("0/0/{}", 4 * MIB)).await];
        tokio::time::sleep(SECOND).await;
        assert!(held(&mut late) <= LOWERED, "{}", held(&mut late));
        assert!(whole_within(&mut late[0], 4 * MIB, 60 * SECOND).await);
        drop((first, told, late, stopped));
        tokio::time::sleep(SECOND).await;
        let mut again = [download(&sender, format!("0/0/{}", 4 * MIB)).await];
        tokio::time::sleep(SECOND).await;
        assert_eq!(held(&mut again), FULL);
    }
}

async fn read_and_stopped(sender: &Sender, streams: usize, read: usize) -> Vec<RecvStream> {
    let mut stopped = Vec::new();
    for _ in 0..streams {
        let mut app = App::open(sender, format!("0/0/{}", 64 * MIB)).await;
        stopped.push(tokio::spawn(async move {
            app.relay(read, true).await;
            app.body
        }));
    }
    let mut bodies = Vec::new();
    for app in stopped {
        bodies.push(app.await.unwrap());
    }
    tokio::time::sleep(SECOND).await;
    bodies
}

#[tokio::test(start_paused = true)]
async fn a_few_that_fill_the_budget_lower_no_window_and_more_of_them_do() {
    for credit in [BrowserCredit::Chrome, BrowserCredit::Firefox] {
        for (streams, opens_with) in [(6, FULL), (10, LOWERED)] {
            let budget = small_budget(2 * MIB);
            let sender = dial_lowering(credit, &budget).await;
            let mut stopped = Vec::new();
            let other = dial_lowering(credit, &budget).await;
            for sender in [&other, &sender] {
                stopped.extend(read_and_stopped(sender, streams / 2, 6 * MIB).await);
            }
            assert!(held(&mut stopped) > 7 * MIB, "{}", held(&mut stopped));
            for _ in 0..12 {
                let brief = download(&sender, format!("0/0/{}", 4 * MIB)).await;
                tokio::time::sleep(SECOND).await;
                drop(brief);
                let mut told = download(&sender, format!("0/0/{}", 2 * MIB)).await;
                assert!(whole_within(&mut told, 2 * MIB, 60 * SECOND).await);
            }
            let mut late = [download(&sender, format!("0/0/{}", 4 * MIB)).await];
            tokio::time::sleep(SECOND).await;
            assert_eq!(held(&mut late), opens_with, "{streams}");
        }
    }
}

#[tokio::test(start_paused = true)]
async fn many_that_hold_a_lowered_window_lower_it_and_those_that_wait_do_not_count() {
    let budget = small_budget(2 * MIB);
    let sender = dial_lowering(BrowserCredit::Chrome, &budget).await;
    let mut waiting = Vec::new();
    for _ in 0..12 {
        let mut body = download(&sender, format!("{}/600000/1", 256 * KIB)).await;
        tokio::time::sleep(SECOND).await;
        read(&mut body, 256 * KIB).await;
        waiting.push(body);
    }
    let _large = read_and_stopped(&sender, 6, 6 * MIB).await;
    let mut late = vec![download(&sender, format!("0/0/{}", 4 * MIB)).await];
    tokio::time::sleep(SECOND).await;
    assert_eq!(held(&mut late), FULL);

    let budget = small_budget(2 * MIB);
    let sender = dial_lowering(BrowserCredit::Chrome, &budget).await;
    let mut small = Vec::new();
    for _ in 0..80 {
        small.push(download(&sender, format!("0/0/{}", LOWERED + 32 * KIB)).await);
    }
    tokio::time::sleep(SECOND).await;
    for _ in 0..2 {
        late.push(download(&sender, format!("0/0/{}", 4 * MIB)).await);
        tokio::time::sleep(SECOND).await;
    }
    assert!(held(&mut late[2..]) <= LOWERED);
}

#[tokio::test(start_paused = true)]
async fn a_download_alone_may_take_nearly_all_of_a_small_budget_and_two_do_not() {
    for (streams, least, most) in [(1, 11 * MIB / 2, 6 * MIB), (2, 4 * MIB, 8 * MIB)] {
        let budget = small_budget(2 * MIB);
        let sender = dial_lowering_far(BrowserCredit::Chrome, &budget, 3 * ROUND_TRIP).await;
        let mut stopped = read_and_stopped(&sender, streams, 32 * MIB).await;
        let held = held(&mut stopped);
        assert!((least..=most).contains(&held), "{streams}: {}", held / KIB);
    }
}

#[tokio::test(start_paused = true)]
async fn a_connection_grows_as_wide_as_the_one_download_it_carries() {
    let budget = small_budget(2 * MIB);
    let round_trip = 3 * ROUND_TRIP;
    let sender = dial_lowering_far(BrowserCredit::Chrome, &budget, round_trip).await;
    let mut took = Vec::new();
    for _ in 0..2 {
        let from = tokio::time::Instant::now();
        let mut body = download(&sender, format!("0/0/{}", 60 * MIB)).await;
        assert!(whole_within(&mut body, 60 * MIB, 60 * SECOND).await);
        took.push(from.elapsed().as_millis() / round_trip.as_millis());
    }
    assert!(took.iter().sum::<u128>() <= 40, "{took:?}");
}

#[tokio::test(start_paused = true)]
async fn a_few_large_and_many_small_that_took_a_connection_leave_some_to_a_reader() {
    for credit in [BrowserCredit::Chrome, BrowserCredit::Firefox] {
        let budget = small_budget(2 * MIB);
        let sender = dial_lowering(credit, &budget).await;
        let _large = read_and_stopped(&sender, 6, 6 * MIB).await;
        let mut small = Vec::new();
        for _ in 0..90 {
            small.push(download(&sender, format!("0/0/{}", LOWERED - KIB)).await);
        }
        tokio::time::sleep(SECOND).await;
        for _ in 0..3 {
            let mut page = download(&sender, format!("0/0/{}", 2 * MIB)).await;
            assert!(whole_within(&mut page, 2 * MIB, 10 * SECOND).await);
        }
    }
}

#[tokio::test(start_paused = true)]
async fn who_reads_gets_all_of_it_whatever_the_others_do_to_the_windows() {
    for seed in 0..60 {
        let mut dice = Dice(seed * 7919 + 1);
        let credit = [BrowserCredit::Chrome, BrowserCredit::Firefox][seed as usize % 2];
        let budget = small_budget(MIB << dice.roll(2));
        let senders = [
            dial_lowering(credit, &budget).await,
            dial_lowering(credit, &budget).await,
        ];
        let (mut stopped, mut readers) = (Vec::new(), Vec::new());
        for _ in 0..80 {
            let sender = &senders[dice.roll(2)];
            let (first, pause) = (dice.roll(400) * KIB, dice.roll(4000));
            let size = (1 + dice.roll(3000)) * KIB;
            let mut body = download(sender, format!("{first}/{pause}/{size}")).await;
            match dice.roll(4) {
                0 | 1 => stopped.push(body),
                2 => readers.push(tokio::spawn(async move {
                    whole_within(&mut body, first + size, 300 * SECOND).await
                })),
                _ if !stopped.is_empty() => {
                    let at = dice.roll(stopped.len());
                    drop(stopped.swap_remove(at));
                }
                _ => {}
            }
            tokio::time::sleep(Duration::from_millis(dice.roll(300) as u64)).await;
        }
        for reader in readers {
            assert!(reader.await.unwrap(), "seed {seed}");
        }
    }
}

async fn held_by_those_who_read_and_stopped(own: Option<usize>) -> usize {
    let budget = ReceiveBudget::with_own_for_all(8 * MIB, 8 * MIB, 120 * SECOND, 2, own);
    let _stopped = fill(&budget).await;
    let mut apps = Vec::new();
    for _ in 0..6 {
        let sender = dial_lowering(BrowserCredit::Chrome, &budget).await;
        let mut app = App::open(&sender, format!("0/0/{}", 64 * MIB)).await;
        apps.push(tokio::spawn(async move {
            app.relay(16 * MIB, true).await;
            app.body
        }));
    }
    let mut bodies = Vec::new();
    for app in apps {
        bodies.push(app.await.unwrap());
    }
    tokio::time::sleep(SECOND).await;
    held(&mut bodies)
}

#[tokio::test(start_paused = true)]
async fn what_connections_have_past_the_budget_is_one_for_all_of_them() {
    let each = held_by_those_who_read_and_stopped(None).await;
    let of_all = held_by_those_who_read_and_stopped(Some(MIB)).await;
    assert!(of_all <= 6 * FULL + MIB, "{of_all}");
    assert!(each >= 2 * of_all, "{each} {of_all}");
}

fn answer_without_end(server: DuplexStream) {
    tokio::spawn(async move {
        let mut connection = server::handshake(server).await.unwrap();
        while let Some(Ok((_, mut respond))) = connection.accept().await {
            let send = respond.send_response(http::Response::new(()), false);
            tokio::spawn(async move {
                let mut send = send.unwrap();
                loop {
                    send.reserve_capacity(16 * KIB);
                    let Some(Ok(n)) = std::future::poll_fn(|cx| send.poll_capacity(cx)).await
                    else {
                        return;
                    };
                    if send.send_data(vec![0; n].into(), false).is_err() {
                        return;
                    }
                }
            });
        }
    });
}

#[tokio::test(start_paused = true)]
async fn a_window_that_grows_over_what_its_stream_holds_is_paid_for_as_any_other() {
    for read in [MIB, 2 * MIB, 4 * MIB] {
        let budget = small_budget(2 * MIB);
        let (io, server) = tokio::io::duplex(32 * KIB);
        answer_without_end(server);
        let mut builder = client::Builder::new();
        builder
            .eager_window_updates(true)
            .initial_window_size(FULL as u32)
            .initial_connection_window_size(12 * MIB as u32)
            .receive_budget(&budget);
        let (sender, mut connection) = builder.handshake(io).await.unwrap();
        connection.grow_receive_windows(6 * MIB as u32);
        connection.lower_windows_with_budget(LOWERED as u32);
        tokio::spawn(connection);
        let mut stopped = Vec::new();
        for _ in 0..48 {
            let mut body = download(&sender, 0).await;
            let mut taken = 0;
            while taken < read {
                let data = body.data().await.unwrap().unwrap();
                taken += data.len();
                body.flow_control().release_capacity(data.len()).unwrap();
                tokio::task::yield_now().await;
            }
            stopped.push(body);
        }
        let held = held(&mut stopped);
        assert!(held <= 18 * MIB, "{read}: {held}");
    }
}

#[tokio::test(start_paused = true)]
async fn streams_that_only_wait_leave_what_readers_have_to_one_that_reads() {
    let budget = small_budget(MIB);
    let sender = dial_lowering(BrowserCredit::Chrome, &budget).await;
    let mut calls = Vec::new();
    for _ in 0..12 {
        let mut body = download(&sender, format!("{}/600000/1", KIB)).await;
        calls.push(tokio::spawn(
            async move { is_whole(&mut body, KIB + 1).await },
        ));
    }
    let _stopped = fill(&budget).await;
    let _told = download(&sender, format!("0/0/{}", 4 * MIB)).await;
    tokio::time::sleep(SECOND).await;
    let mut video = download(&sender, format!("0/0/{}", 16 * MIB)).await;
    let started = Instant::now();
    assert!(whole_within(&mut video, 16 * MIB, 60 * SECOND).await);
    let took = started.elapsed();
    assert!(took < 6 * SECOND, "{took:?}");
}

async fn told_the_budget_is_full(
    credit: BrowserCredit,
    budget: &Arc<ReceiveBudget>,
) -> (Sender, Vec<RecvStream>) {
    let sender = dial_lowering(credit, budget).await;
    let mut stopped = fill(budget).await;
    stopped.push(download(&sender, format!("0/0/{}", 4 * MIB)).await);
    tokio::time::sleep(SECOND).await;
    (sender, stopped)
}

#[tokio::test(start_paused = true)]
async fn a_reader_goes_on_beside_streams_that_took_its_whole_connection() {
    for credit in [BrowserCredit::Chrome, BrowserCredit::Firefox] {
        for (rounds, round_trip) in [(1, ROUND_TRIP), (4, ROUND_TRIP), (1, 2 * SECOND)] {
            let budget = small_budget(MIB);
            let sender = dial_lowering_far(credit, &budget, round_trip).await;
            let path = format!("{}/3000/{}", 64 * KIB, 4 * MIB);
            let mut video = download(&sender, path).await;
            let size = 4 * MIB + 64 * KIB;
            let reader = tokio::spawn(async move { is_whole(&mut video, size).await });
            let mut opened = Vec::new();
            for _ in 0..rounds {
                for _ in 0..64 / rounds {
                    let sender = sender.clone();
                    opened.push(tokio::spawn(async move {
                        download(&sender, format!("0/0/{}", 4 * MIB)).await
                    }));
                }
                tokio::time::sleep(SECOND / 5).await;
            }
            let read = tokio::time::timeout(30 * SECOND + 60 * round_trip, reader).await;
            assert!(read.is_ok_and(|whole| whole.unwrap()), "{rounds}");
            assert_eq!(opened.len(), 64);
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_stream_opened_small_has_its_whole_window_for_good_once_there_is_room() {
    for credit in [BrowserCredit::Chrome, BrowserCredit::Firefox] {
        let budget = small_budget(MIB);
        let (sender, stopped) = told_the_budget_is_full(credit, &budget).await;
        let path = format!("{}/5000/{}", 16 * KIB, 4 * MIB);
        let mut late = [download(&sender, path).await];
        read(&mut late[0], 16 * KIB).await;
        drop(stopped);
        let mut again = [download(&sender, "0/0/1").await];
        assert!(is_whole(&mut again[0], 1).await);
        tokio::time::sleep(SECOND).await;
        read(&mut late[0], 16 * KIB).await;
        for size in [0, FULL] {
            read(&mut late[0], size).await;
            tokio::time::sleep(SECOND).await;
            let held = held(&mut late);
            assert!(held > 470 * KIB, "{held} after {size}");
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_small_window_doubles_and_does_not_leap_to_the_whole_one() {
    let budget = small_budget(4 * MIB);
    let (sender, _stopped) = told_the_budget_is_full(BrowserCredit::Chrome, &budget).await;
    let mut late = [download(&sender, format!("0/0/{}", 4 * MIB)).await];
    read(&mut late[0], LOWERED + 32 * KIB).await;
    tokio::time::sleep(SECOND).await;
    let held = held(&mut late);
    assert!((LOWERED..=2 * LOWERED).contains(&held), "{held}");
}

#[tokio::test(start_paused = true)]
async fn a_little_room_does_not_widen_the_windows_again() {
    let budget = small_budget(MIB);
    let (sender, mut stopped) = told_the_budget_is_full(BrowserCredit::Chrome, &budget).await;
    while held(&mut stopped) > 6 * MIB {
        stopped.pop();
    }
    tokio::time::sleep(SECOND).await;
    let mut told = download(&sender, "0/0/1").await;
    assert!(is_whole(&mut told, 1).await);
    tokio::time::sleep(SECOND).await;
    let mut late = [download(&sender, format!("0/0/{}", 4 * MIB)).await];
    tokio::time::sleep(SECOND).await;
    assert!(held(&mut late) <= LOWERED);
}

#[tokio::test(start_paused = true)]
async fn what_a_reader_had_past_the_budget_is_there_for_the_next_one() {
    let budget = small_budget(MIB);
    let (sender, _stopped) = told_the_budget_is_full(BrowserCredit::Chrome, &budget).await;
    let mut took = Vec::new();
    for _ in 0..12 {
        let started = Instant::now();
        let mut body = download(&sender, format!("0/0/{}", 8 * MIB)).await;
        assert!(is_whole(&mut body, 8 * MIB).await);
        took.push(started.elapsed());
    }
    assert!(took[11] < took[0] * 5 / 4, "{took:?}");
}

struct RawServer {
    io: DuplexStream,
    connection: i64,
    initial: i64,
    windows: Vec<i64>,
    unacknowledged: Vec<i64>,
}

impl RawServer {
    async fn accept(io: DuplexStream) -> Self {
        let mut server = RawServer {
            io,
            connection: 65_535,
            initial: 65_535,
            windows: Vec::new(),
            unacknowledged: Vec::new(),
        };
        server.io.read_exact(&mut [0; 24]).await.unwrap();
        server.send(4, 0, 0, &[]).await;
        server
    }

    async fn send(&mut self, kind: u8, flags: u8, stream: usize, payload: &[u8]) {
        let mut frame = (payload.len() as u32).to_be_bytes()[1..].to_vec();
        frame.extend([kind, flags]);
        frame.extend((stream as u32).to_be_bytes());
        frame.extend(payload);
        self.io.write_all(&frame).await.unwrap();
    }

    async fn acknowledge(&mut self) {
        for initial in std::mem::take(&mut self.unacknowledged) {
            for window in &mut self.windows {
                *window += initial - self.initial;
            }
            self.initial = initial;
            self.send(4, 1, 0, &[]).await;
        }
    }

    async fn hear(&mut self) {
        let mut head = [0; 9];
        while tokio::time::timeout(SECOND, self.io.read_exact(&mut head))
            .await
            .is_ok_and(|read| read.is_ok())
        {
            let number = |at: &[u8]| u32::from_be_bytes(at[..4].try_into().unwrap());
            let mut payload = vec![0; (number(&head) >> 8) as usize];
            self.io.read_exact(&mut payload).await.unwrap();
            let stream = number(&head[5..]) as usize;
            match head[3] {
                1 => {
                    self.windows.push(self.initial);
                    self.send(1, 4, stream, &[0x88]).await;
                }
                4 if head[4] == 0 => {
                    let initial = payload.chunks(6).find(|entry| entry[1] == 4);
                    let initial = initial.map_or(self.initial, |at| number(&at[2..]).into());
                    self.unacknowledged.push(initial);
                }
                8 if stream == 0 => self.connection += i64::from(number(&payload)),
                8 => self.windows[stream / 2] += i64::from(number(&payload)),
                _ => {}
            }
        }
    }

    async fn offer(&mut self, stream: usize, size: usize) -> usize {
        let mut sent = 0;
        for _ in 0..40 {
            sent += self.data(stream, size - sent).await;
            self.hear().await;
        }
        sent
    }

    async fn data(&mut self, stream: usize, most: usize) -> usize {
        let mut sent = 0;
        while sent < most {
            let room = self.connection.min(self.windows[stream / 2]).max(0) as usize;
            let len = room.min(16 * KIB).min(most - sent);
            if len == 0 {
                break;
            }
            self.connection -= len as i64;
            self.windows[stream / 2] -= len as i64;
            self.send(0, 0, stream, &vec![0; len]).await;
            sent += len;
        }
        sent
    }
}

#[tokio::test(start_paused = true)]
async fn a_connection_spent_to_the_last_byte_before_the_windows_are_lowered_goes_on() {
    for credit in [BrowserCredit::Chrome, BrowserCredit::Firefox] {
        let (io, server) = link(ROUND_TRIP);
        let server = tokio::spawn(async move {
            let mut server = RawServer::accept(server).await;
            server.hear().await;
            server.acknowledge().await;
            while server.windows.len() < 65 {
                server.hear().await;
            }
            for _ in 0..4 {
                for stream in 1..65 {
                    server.data(2 * stream + 1, 4 * MIB).await;
                }
                server.hear().await;
            }
            for stream in 1..65 {
                server.data(2 * stream + 1, 4 * MIB).await;
            }
            assert_eq!(server.connection, 0);
            server.acknowledge().await;
            let first = server.offer(1, MIB).await;
            while server.windows.len() < 129 {
                server.hear().await;
            }
            for _ in 0..40 {
                for stream in 65..129 {
                    server.data(2 * stream + 1, 4 * MIB).await;
                }
                server.hear().await;
            }
            (first, server.offer(1, MIB).await)
        });
        let budget = small_budget(MIB);
        let sender = lowering(credit, &budget, io).await;
        let mut video = download(&sender, 0).await;
        tokio::spawn(async move { while read_some(&mut video).await {} });
        let mut stopped = Vec::new();
        for wave in [0, 100] {
            tokio::time::sleep(wave * SECOND).await;
            for _ in 0..64 {
                stopped.push(download(&sender, 0).await);
            }
        }
        assert_eq!(server.await.unwrap(), (MIB, MIB));
    }
}

async fn read_some(body: &mut RecvStream) -> bool {
    let Some(Ok(data)) = body.data().await else {
        return false;
    };
    body.flow_control().release_capacity(data.len()).is_ok()
}
