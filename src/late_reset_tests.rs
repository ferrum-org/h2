use crate::{client, server, Reason};

use bytes::Bytes;
use std::time::Duration;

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
