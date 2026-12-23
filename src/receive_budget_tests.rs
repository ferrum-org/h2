use crate::growth_tests::{link, open, read, send_all, serve, unread, KIB, MIB, SETTLED};
use crate::{client, server, ReceiveBudget, RecvStream, SendStream};

use bytes::Bytes;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream};
use tokio::sync::mpsc;
use tokio::time::Instant;

const ROUND_TRIP: Duration = Duration::from_millis(50);
const START: usize = 64 * KIB;
const MAX: usize = 16 * MIB;

type Sender = client::SendRequest<Bytes>;
type Accepted = (http::Request<RecvStream>, server::SendResponse<Bytes>);

fn listen(io: DuplexStream, budget: &Arc<ReceiveBudget>) -> mpsc::UnboundedReceiver<Accepted> {
    let (accepted, streams) = mpsc::unbounded_channel();
    let budget = budget.clone();
    tokio::spawn(async move {
        let mut connection = server::Builder::new()
            .initial_window_size(START as u32)
            .initial_connection_window_size((1 << 31) - 1)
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
async fn stopped_downloads_leave_a_browsers_connection_to_the_others() {
    for stopped in [2, 8] {
        let (client, server) = link(ROUND_TRIP);
        serve(server, None, 64 * MIB);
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

#[tokio::test(start_paused = true)]
async fn a_spent_budget_holds_the_connection_until_the_reads() {
    let (client, server) = link(ROUND_TRIP);
    serve(server, None, 64 * MIB);
    let budget = ReceiveBudget::new(8 * MIB);
    let sender = dial(client, Some(&budget)).await;
    let mut bodies = Vec::new();
    for _ in 0..8 {
        bodies.push(open(&sender).await);
    }
    let held: usize = unread(&mut bodies).await.iter().sum();
    assert!(held <= 8 * MIB + 15 * MIB + 8 * START, "{held}");
    let mut readers = tokio::task::JoinSet::new();
    for mut body in bodies {
        readers.spawn(async move { read(&mut body, 64 * MIB).await });
    }
    readers.join_all().await;
    drop(sender);
    tokio::time::sleep(SETTLED).await;
    assert_eq!(budget.free(), 8 * MIB);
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
                }
                3 => self.gone = Some(word(0)),
                7 => self.away = Some(word(4)),
                8 if head[5..] == [0; 4] => self.window += i64::from(word(0)),
                _ => {}
            }
        }
    }
}

fn listen_holding(io: DuplexStream, held: usize) -> mpsc::UnboundedReceiver<Accepted> {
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
        while let Some(Ok(stream)) = connection.accept().await {
            let _ = accepted.send(stream);
        }
    });
    streams
}

#[tokio::test(start_paused = true)]
async fn a_frame_taken_from_a_window_before_it_was_lowered_is_let_in_and_no_more() {
    let (client, server) = tokio::io::duplex(4 * MIB);
    let _streams = listen_holding(server, 4 * MIB);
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
async fn a_client_that_never_acknowledges_settings_is_sent_away() {
    for acknowledges_the_first in [true, false] {
        let (client, server) = tokio::io::duplex(4 * MIB);
        let _streams = listen_holding(server, 4 * MIB);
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
