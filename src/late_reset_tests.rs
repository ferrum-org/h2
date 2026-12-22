use crate::{client, server, Reason};

use bytes::Bytes;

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
