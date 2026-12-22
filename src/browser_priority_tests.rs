use crate::{client, frame, Codec};

use bytes::Bytes;
use futures_core::Stream;
use http::Method;
use std::future::poll_fn;
use std::pin::Pin;
use tokio::io::AsyncReadExt;

#[tokio::test]
async fn chrome_places_a_request_by_its_priority_field() {
    let browser = crate::BrowserReceive {
        credit: crate::BrowserCredit::Chrome,
        stream_boost: 0,
        header_list: None,
    };
    let (near, mut far) = tokio::io::duplex(1 << 16);
    let builder = crate::with_browser_receive(browser, client::Builder::new);
    let (mut sender, connection) = builder.handshake::<_, Bytes>(near).await.unwrap();
    tokio::spawn(connection);
    let mut preface = [0; 24];
    far.read_exact(&mut preface).await.unwrap();
    let mut frames = Codec::<_, Bytes>::new(far);
    let table = [
        (Method::GET, Some("u=0, i"), 256, 0),
        (Method::POST, Some("u=1, i"), 220, 1),
        (Method::GET, Some("i, u=2"), 183, 3),
        (Method::CONNECT, None, 147, 5),
        (Method::GET, Some("i"), 147, 7),
        (Method::GET, Some("u=4"), 110, 9),
        (Method::GET, Some("u=5"), 74, 11),
        (Method::GET, Some("u=9"), 147, 9),
        (Method::GET, Some("u=1, i"), 220, 3),
        (Method::GET, Some("u=0, i"), 256, 1),
        (Method::GET, Some("u=1, i"), 220, 19),
        (Method::GET, Some("u=1, i"), 220, 0),
    ];
    let mut open = Vec::new();
    for (at, (method, field, weight, parent)) in table.into_iter().enumerate() {
        match at {
            10 => drop((open.remove(8), open.remove(1))),
            11 => open.clear(),
            _ => {}
        }
        let uri = match method {
            Method::CONNECT => "example.test:443",
            _ => "https://example.test/",
        };
        let mut request = http::Request::builder().method(&method).uri(uri);
        if let Some(field) = field {
            request = request.header("priority", field);
        }
        sender = sender.ready().await.unwrap();
        open.push(
            sender
                .send_request(request.body(()).unwrap(), false)
                .unwrap(),
        );
        let headers = loop {
            let frame = poll_fn(|cx| Pin::new(&mut frames).poll_next(cx)).await;
            if let frame::Frame::Headers(headers) = frame.unwrap().unwrap() {
                break headers;
            }
        };
        let expected = frame::StreamDependency::new(parent.into(), (weight - 1) as u8, true);
        assert_eq!(
            headers.dependency(),
            Some(&expected),
            "{at}: {method} {field:?}"
        );
    }
}
