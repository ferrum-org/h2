use crate::{client, server, Reason};

use bytes::Bytes;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[derive(Clone, Copy, Debug)]
enum Answer {
    None,
    Open,
    Ended,
}

async fn reset_after_the_connection(answer: Answer, upload_ends: bool) {
    let (near, far) = tokio::io::duplex(1 << 20);
    let client = tokio::spawn(async move {
        let (sender, connection) = client::handshake(near).await.unwrap();
        let connection = tokio::spawn(connection);
        let mut sender = sender.ready().await.unwrap();
        let request = http::Request::post("http://example.test/").body(());
        let (_response, mut body) = sender.send_request(request.unwrap(), false).unwrap();
        body.send_data(Bytes::from(vec![0; 60_000]), upload_ends)
            .unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        connection.abort();
    });
    let mut connection = server::handshake(far).await.unwrap();
    let (request, mut respond) = connection.accept().await.unwrap().unwrap();
    let send = match answer {
        Answer::None => None,
        Answer::Open | Answer::Ended => {
            let ends = matches!(answer, Answer::Ended);
            Some(
                respond
                    .send_response(http::Response::new(()), ends)
                    .unwrap(),
            )
        }
    };
    while matches!(connection.accept().await, Some(Ok(_))) {}
    client.await.unwrap();
    drop(connection);
    match send {
        None => respond.send_reset(Reason::CANCEL),
        Some(mut send) => {
            send.send_data(Bytes::from_static(b"late"), true)
                .unwrap_err();
            send.send_reset(Reason::CANCEL);
        }
    }
    drop((request, respond));
}

#[tokio::test(start_paused = true)]
async fn a_stream_reset_after_its_connection_is_forgotten() {
    for answer in [Answer::None, Answer::Open, Answer::Ended] {
        for upload_ends in [false, true] {
            reset_after_the_connection(answer, upload_ends).await;
        }
    }
}

const SETTLED: Duration = Duration::from_millis(100);

fn post() -> http::Request<()> {
    http::Request::post("http://example.test/")
        .body(())
        .unwrap()
}

#[tokio::test(start_paused = true)]
async fn an_answer_given_up_while_it_waits_for_its_window_frees_its_place() {
    let (near, far) = tokio::io::duplex(1 << 20);
    tokio::spawn(async move {
        let mut builder = server::Builder::new();
        let handshake = builder.max_concurrent_streams(1).handshake(far);
        let mut connection = handshake.await.unwrap();
        while let Some(Ok((_, mut respond))) = connection.accept().await {
            let mut send = respond
                .send_response(http::Response::new(()), false)
                .unwrap();
            send.send_data(Bytes::from(vec![0; 70_000]), true).unwrap();
        }
    });
    let mut builder = client::Builder::new();
    let handshake = builder
        .initial_connection_window_size(1 << 20)
        .handshake::<_, Bytes>(near);
    let (mut sender, connection) = handshake.await.unwrap();
    tokio::spawn(connection);
    for _ in 0..3 {
        sender = sender.ready().await.unwrap();
        let (response, _body) = sender.send_request(post(), false).unwrap();
        let answered = response.await.unwrap();
        tokio::time::sleep(SETTLED).await;
        drop((answered, _body));
        tokio::time::sleep(SETTLED).await;
    }
}

#[tokio::test(start_paused = true)]
async fn a_closed_stream_that_waited_for_the_connections_window_is_forgotten() {
    let (near, far) = tokio::io::duplex(1 << 20);
    let server = tokio::spawn(async move {
        let mut connection = server::handshake(far).await.unwrap();
        let mut streams = Vec::new();
        while let Some(Ok(stream)) = connection.accept().await {
            streams.push(stream);
            if streams.len() == 2 {
                streams[1].1.send_reset(Reason::CANCEL);
                tokio::spawn(async move {
                    let (mut upload, _respond) = streams.remove(0);
                    tokio::time::sleep(SETTLED * 2).await;
                    while let Some(Ok(data)) = upload.body_mut().data().await {
                        let credit = upload.body_mut().flow_control();
                        credit.release_capacity(data.len()).unwrap();
                    }
                });
                streams = Vec::new();
            }
        }
    });
    let (mut sender, connection) = client::handshake(near).await.unwrap();
    let connection = tokio::spawn(connection);
    let mut streams = Vec::new();
    for _ in 0..2 {
        sender = sender.ready().await.unwrap();
        let (response, mut body) = sender.send_request(post(), false).unwrap();
        body.send_data(Bytes::from(vec![0; 70_000]), false).unwrap();
        streams.push((response, body));
    }
    tokio::time::sleep(SETTLED).await;
    drop(streams.pop());
    tokio::time::sleep(SETTLED * 3).await;
    drop(streams);
    tokio::time::sleep(SETTLED).await;
    drop(sender);
    connection.await.unwrap().unwrap();
    server.await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn an_answer_longer_than_the_window_to_an_unread_post_ends_with_its_connection() {
    let (near, far) = tokio::io::duplex(1 << 20);
    let client = tokio::spawn(async move {
        let (sender, connection) = client::handshake(near).await.unwrap();
        let connection = tokio::spawn(connection);
        let mut sender = sender.ready().await.unwrap();
        let (_response, mut body) = sender.send_request(post(), false).unwrap();
        body.send_data(Bytes::from(vec![0; 1000]), false).unwrap();
        tokio::time::sleep(SETTLED).await;
        connection.abort();
    });
    let mut connection = server::handshake(far).await.unwrap();
    let (request, mut respond) = connection.accept().await.unwrap().unwrap();
    let answer = respond.send_response(http::Response::new(()), false);
    let body = Bytes::from(vec![0; 100_000]);
    answer.unwrap().send_data(body, true).unwrap();
    drop((request, respond));
    while matches!(connection.accept().await, Some(Ok(_))) {}
    client.await.unwrap();
}

fn frame(kind: u8, flags: u8, stream: u32, payload: &[u8]) -> Vec<u8> {
    let mut frame = (payload.len() as u32).to_be_bytes()[1..].to_vec();
    frame.extend([kind, flags]);
    frame.extend(stream.to_be_bytes());
    frame.extend(payload);
    frame
}

#[tokio::test(start_paused = true)]
async fn cancelled_streams_still_held_make_the_connection_wait() {
    const STREAMS: usize = 4000;
    let cancels = [("reset", 3, 8u32.to_be_bytes()), ("late DATA", 0, *b"late")];
    for (how, kind, payload) in cancels {
        let (mut near, far) = tokio::io::duplex(1 << 20);
        let mut sent = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n".to_vec();
        sent.extend(frame(4, 0, 0, &[]));
        for stream in (1..).step_by(2).take(STREAMS) {
            sent.extend(frame(1, 5, stream, &[0x83, 0x84, 0x86, 0x41, 1, b'a']));
            sent.extend(frame(kind, 0, stream, &payload));
        }
        near.write_all(&sent).await.unwrap();
        let mut connection = server::handshake(far).await.unwrap();
        let mut held = Vec::new();
        for (wait, expected) in [(50, 1024..1100), (1000, STREAMS..STREAMS + 1)] {
            let accept = async {
                while let Some(stream) = connection.accept().await {
                    held.push(stream.unwrap());
                }
            };
            let _ = tokio::time::timeout(Duration::from_millis(wait), accept).await;
            assert!(expected.contains(&held.len()), "{how}: {}", held.len());
        }
    }
}

fn request(stream: u32) -> Vec<u8> {
    frame(1, 4, stream, &[0x83, 0x84, 0x86, 0x41, 1, b'a'])
}

const PAUSE: Duration = Duration::from_millis(100);

async fn requests_taken(
    reads: usize,
    streams: usize,
    pause: Duration,
    answered: bool,
) -> (usize, bool) {
    let (near, far) = tokio::io::duplex(reads);
    let (_unread, mut near) = tokio::io::split(near);
    let mut connection = server::Builder::new();
    connection.max_concurrent_streams(128);
    tokio::spawn(async move {
        let mut hello = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n".to_vec();
        hello.extend(frame(4, 0, 0, &[]));
        near.write_all(&hello).await.unwrap();
        let ids: Vec<u32> = (1..).step_by(2).take(streams).collect();
        for ids in ids.chunks(127) {
            for id in ids {
                if near.write_all(&request(*id)).await.is_err() {
                    return;
                }
            }
            tokio::time::sleep(pause).await;
            for id in ids.iter().filter(|id| **id != 1) {
                if near
                    .write_all(&frame(3, 0, *id, &8u32.to_be_bytes()))
                    .await
                    .is_err()
                {
                    return;
                }
            }
        }
        std::future::pending::<()>().await;
    });
    let mut connection = connection.handshake::<_, bytes::Bytes>(far).await.unwrap();
    let (_, mut respond) = connection.accept().await.unwrap().unwrap();
    let mut stalled = respond
        .send_response(http::Response::new(()), false)
        .unwrap();
    stalled.send_data(vec![0; 60_000].into(), false).unwrap();
    let mut taken = 1;
    let accept = async {
        while let Some(stream) = connection.accept().await {
            let Ok((_, mut respond)) = stream else {
                return;
            };
            if answered {
                let _ = respond.send_response(http::Response::new(()), true);
            }
            taken += 1;
        }
    };
    let ended = tokio::time::timeout(Duration::from_secs(600), accept)
        .await
        .is_ok();
    (taken, ended)
}

#[tokio::test(start_paused = true)]
async fn a_stream_reset_by_both_sides_leaves_room_for_the_next() {
    for answered in [false, true] {
        let taken = requests_taken(64, 635, PAUSE, answered).await;
        assert_eq!(taken, (635, false), "answered: {answered}");
    }
}

#[tokio::test(start_paused = true)]
async fn closed_streams_no_one_reads_of_end_the_connection() {
    for answered in [false, true] {
        let (taken, ended) = requests_taken(64, 30_000, PAUSE, answered).await;
        assert!(ended, "answered: {answered}, {taken} taken");
        assert!(
            (800..1000).contains(&taken),
            "answered: {answered}, {taken}"
        );
    }
    let (taken, ended) = requests_taken(1 << 20, 30_000, Duration::ZERO, false).await;
    assert_eq!((taken, ended), (30_000, false));
}

#[tokio::test(start_paused = true)]
async fn a_connection_ends_after_a_reset_dropped_the_data_its_stream_had_queued() {
    for read in (10_000..450_000).step_by(20_000) {
        let (mut near, far) = tokio::io::duplex(64);
        let hello = async {
            let mut sent = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n".to_vec();
            sent.extend(frame(4, 0, 0, &[0, 4, 0, 16, 0, 0]));
            sent.extend(frame(8, 0, 0, &400_000u32.to_be_bytes()));
            sent.extend((0..9).flat_map(|at| request(2 * at + 1)));
            near.write_all(&sent).await.unwrap();
        };
        let accept = async {
            let mut builder = server::Builder::new();
            builder.max_concurrent_reset_streams(0);
            let mut connection = builder.handshake::<_, Bytes>(far).await.unwrap();
            let mut answers = Vec::new();
            for _ in 0..9 {
                let (request, mut respond) = connection.accept().await.unwrap().unwrap();
                let body = respond.send_response(http::Response::new(()), false);
                answers.push((request, respond, body.unwrap()));
            }
            (connection, answers)
        };
        let (_, (mut connection, mut answers)) = tokio::join!(hello, accept);
        let mut dropped = answers.remove(1);
        for (_, _, body) in &mut answers {
            body.send_data(vec![0; 60_000].into(), false).unwrap();
        }
        dropped.2.send_data(vec![0; 10].into(), false).unwrap();
        drop(dropped);
        let mut unread = vec![0; read];
        tokio::select! {
            read = near.read_exact(&mut unread) => assert_eq!(read.unwrap(), unread.len()),
            _ = connection.accept() => unreachable!(),
        }
        let _ = tokio::time::timeout(Duration::from_millis(1), connection.accept()).await;
        drop(near);
        drop(connection);
    }
}
