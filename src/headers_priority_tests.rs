use crate::client;

use bytes::Bytes;
use tokio::io::AsyncReadExt;

const EXCLUSIVE: [u8; 4] = [0x80, 0, 0, 0];
const SIBLING: [u8; 4] = [0; 4];

async fn next_headers(peer: &mut tokio::io::DuplexStream) -> (u8, [u8; 5]) {
    loop {
        let mut head = [0; 9];
        peer.read_exact(&mut head).await.unwrap();
        let mut payload = vec![0; u32::from_be_bytes([0, head[0], head[1], head[2]]) as usize];
        peer.read_exact(&mut payload).await.unwrap();
        if head[3] == 1 {
            return (head[4], payload[..5].try_into().unwrap());
        }
    }
}

#[tokio::test]
async fn requests_carry_chromes_priority() {
    let (near, mut far) = tokio::io::duplex(1 << 20);
    let handshake = client::Builder::new()
        .headers_priority(true, 0, 147)
        .handshake::<_, Bytes>(near);
    let (mut sender, connection) = handshake.await.unwrap();
    tokio::spawn(connection);
    let mut preface = [0; 24];
    far.read_exact(&mut preface).await.unwrap();

    let connect = http::Request::connect("example.test:443").body(()).unwrap();
    let (_response, _tunnel) = sender.send_request(connect, false).unwrap();
    let mut open = Vec::new();
    let mut received = vec![next_headers(&mut far).await];
    for priority in ["u=0, i", "i, u=1", "u=5", "u=7", "u=9", "i"] {
        let request = http::Request::get("https://example.test/").header("priority", priority);
        sender = sender.ready().await.unwrap();
        open.push(
            sender
                .send_request(request.body(()).unwrap(), true)
                .unwrap(),
        );
        received.push(next_headers(&mut far).await);
    }

    let block = |dependency: [u8; 4], weight: u16| {
        let mut block = [0; 5];
        block[..4].copy_from_slice(&dependency);
        block[4] = (weight - 1) as u8;
        block
    };
    let expected = [
        (0x24, block(EXCLUSIVE, 147)),
        (0x25, block(SIBLING, 256)),
        (0x25, block(SIBLING, 220)),
        (0x25, block(SIBLING, 74)),
        (0x25, block(SIBLING, 74)),
        (0x25, block(SIBLING, 147)),
        (0x25, block(SIBLING, 147)),
    ];
    assert_eq!(received, expected);
}
