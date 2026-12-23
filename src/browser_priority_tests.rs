use crate::{client, frame, Codec};

use bytes::Bytes;
use futures_core::Stream;
use http::Method;
use std::future::poll_fn;
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};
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

/// Counts the bytes of each write.
struct Writes(
    tokio::io::DuplexStream,
    std::sync::Arc<std::sync::Mutex<Vec<usize>>>,
);

impl tokio::io::AsyncRead for Writes {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.0).poll_read(cx, buf)
    }
}

impl tokio::io::AsyncWrite for Writes {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        self.1.lock().unwrap().push(buf.len());
        Pin::new(&mut self.0).poll_write(cx, buf)
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.0).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.0).poll_shutdown(cx)
    }
}

/// Chrome 159: frames of 16383 bytes with their header, one after another.
#[tokio::test]
async fn a_long_header_block_goes_in_one_write_in_a_browsers_frames() {
    for (credit, whole) in [
        (crate::BrowserCredit::Chrome, 16383),
        (crate::BrowserCredit::Firefox, 16393),
    ] {
        let browser = crate::BrowserReceive {
            credit,
            stream_boost: 0,
            header_list: None,
        };
        let (near, mut far) = tokio::io::duplex(1 << 18);
        let writes = std::sync::Arc::default();
        let near = Writes(near, std::sync::Arc::clone(&writes));
        let builder = crate::with_browser_receive(browser, client::Builder::new);
        let (sender, mut connection) = builder.handshake::<_, Bytes>(near).await.unwrap();
        let mut sender = sender.ready().await.unwrap();
        poll_fn(|cx| {
            assert!(Pin::new(&mut connection).poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
        let opening: usize = writes.lock().unwrap().drain(..).sum();
        far.read_exact(&mut vec![0; opening]).await.unwrap();
        let request = http::Request::get("https://example.test/").header("x", "X".repeat(40_000));
        let _open = sender
            .send_request(request.body(()).unwrap(), true)
            .unwrap();
        tokio::spawn(connection);
        let mut frames = Vec::new();
        loop {
            let mut head = [0; 9];
            far.read_exact(&mut head).await.unwrap();
            let len = u32::from_be_bytes([0, head[0], head[1], head[2]]) as usize;
            far.read_exact(&mut vec![0; len]).await.unwrap();
            frames.push(9 + len);
            if head[4] & 4 != 0 {
                break;
            }
        }
        assert!(frames.len() > 2, "{credit:?}: {frames:?}");
        let (last, full) = frames.split_last().unwrap();
        assert!(
            full.iter().all(|&len| len == whole),
            "{credit:?}: {frames:?}"
        );
        assert!(*last <= whole);
        let block: usize = frames.iter().sum();
        assert_eq!(*writes.lock().unwrap(), [block], "{credit:?}");
    }
}

#[tokio::test]
async fn sent_waits_for_what_a_closed_stream_left_in_the_queue() {
    let (near, far) = tokio::io::duplex(1 << 10);
    let (sender, mut connection) = client::Builder::new()
        .handshake::<_, Bytes>(near)
        .await
        .unwrap();
    let mut server = crate::server::Builder::new().handshake::<_, Bytes>(far);
    let (mut sender, mut server) = tokio::select! {
        ready = async { (sender.ready().await.unwrap(), (&mut server).await.unwrap()) } => ready,
        _ = &mut connection => unreachable!(),
    };
    let request = http::Request::post("https://example.test/");
    let request = request.body(()).unwrap();
    let (response, mut body) = sender.send_request(request, false).unwrap();
    body.send_data(Bytes::from_static(&[7; 100_000]), true)
        .unwrap();
    let mut read = tokio::spawn(async move {
        let (request, mut respond) = server.accept().await.unwrap().unwrap();
        let answer = http::Response::new(());
        respond.send_response(answer, true).unwrap();
        let mut body = request.into_body();
        let mut got = 0;
        tokio::spawn(async move { while server.accept().await.is_some() {} });
        while let Some(data) = body.data().await {
            let len = data.unwrap().len();
            got += len;
            body.flow_control().release_capacity(len).unwrap();
        }
        got
    });
    tokio::select! {
        answer = response => drop(answer.unwrap()),
        _ = &mut connection => unreachable!(),
    }
    drop(body);
    poll_fn(|cx| connection.poll_sent(cx)).await.unwrap();
    drop(connection);
    assert_eq!((&mut read).await.unwrap(), 100_000);
}
