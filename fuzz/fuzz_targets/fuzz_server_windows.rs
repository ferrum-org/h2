#![no_main]
use std::collections::VecDeque;
use std::future::Future;
use std::pin::pin;
use std::task::{Context, Poll, Waker};

use libfuzzer_sys::arbitrary::{self, Arbitrary};
use libfuzzer_sys::fuzz_target;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[derive(Arbitrary, Debug)]
enum Step {
    Post,
    Data { stream: u8, len: u16, frames: u8 },
    Fill { stream: u8, left: u16 },
    Ended { stream: u8, len: u16 },
    Padded { stream: u8, len: u8, pad: u8 },
    Reset { stream: u8 },
    Credit { stream: u8, size: u32 },
    Acknowledge,
    Settings { id: u8, value: u32 },
    Frame { kind: u8, flags: u8, stream: u8, payload: Vec<u8> },
    Read { stream: u8, frames: u8 },
    Inherit { stream: u8, window: u32 },
    Drop { stream: u8 },
}

#[derive(Arbitrary, Debug)]
struct Game {
    small_budget: bool,
    large_window: bool,
    acknowledges: bool,
    stopped: u8,
    left: u16,
    steps: Vec<Step>,
}

fn frame(out: &mut Vec<u8>, kind: u8, flags: u8, stream: u32, payload: &[u8]) {
    out.extend(&(payload.len() as u32).to_be_bytes()[1..]);
    out.extend([kind, flags]);
    out.extend(stream.to_be_bytes());
    out.extend(payload);
}

async fn play(game: Game) -> Result<(), h2::Error> {
    let budget = h2::ReceiveBudget::new(if game.small_budget { 2 << 20 } else { 64 << 20 });
    let (io, mut client) = tokio::io::duplex(64 << 20);
    let window = if game.large_window { 1 << 20 } else { 1 << 16 };
    let mut out = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n".to_vec();
    frame(&mut out, 4, 0, 0, &[]);
    client.write_all(&out).await.unwrap();
    let mut connection = h2::server::Builder::new()
        .initial_window_size(window)
        .initial_connection_window_size(16 << 20)
        .max_concurrent_streams(100)
        .receive_budget(&budget)
        .handshake::<_, bytes::Bytes>(io)
        .await?;
    connection.grow_receive_windows(16 << 20);
    connection.hold_new_streams_past(1 << 20);
    let mut cx = Context::from_waker(Waker::noop());
    let mut streams = VecDeque::new();
    let mut posts = 0u32;
    let zeros = vec![0; 1 << 14];
    let Game { steps, small_budget, acknowledges, stopped, left, .. } = game;
    let steps = steps.into_iter().take(400);
    let stopped = (0..stopped % 32).flat_map(|stream| {
        let fill = Step::Fill { stream, left };
        [Step::Post, fill]
    });
    let first = acknowledges.then_some(Step::Acknowledge);
    for step in first.into_iter().chain(stopped).chain(steps) {
        let id = |stream: u8| u32::from(stream) * 2 + 1;
        let mut out = Vec::new();
        match step {
            Step::Post => {
                let head = b"\x83\x86\x84\x41\x01a";
                frame(&mut out, 1, 4, posts * 2 + 1, head);
                posts += 1;
            }
            Step::Data { stream, len, frames } => {
                for _ in 0..frames {
                    let len = usize::from(len) % (zeros.len() + 1);
                    frame(&mut out, 0, 0, id(stream), &zeros[..len]);
                }
            }
            Step::Fill { stream, left } => {
                let mut fill = window as usize - usize::from(left);
                while fill > 0 {
                    let len = fill.min(zeros.len());
                    frame(&mut out, 0, 0, id(stream), &zeros[..len]);
                    fill -= len;
                }
            }
            Step::Ended { stream, len } => {
                let len = usize::from(len) % (zeros.len() + 1);
                frame(&mut out, 0, 1, id(stream), &zeros[..len]);
            }
            Step::Padded { stream, len, pad } => {
                let mut payload = vec![0; usize::from(len) + 1];
                payload[0] = pad;
                frame(&mut out, 0, 8, id(stream), &payload);
            }
            Step::Reset { stream } => frame(&mut out, 3, 0, id(stream), &8u32.to_be_bytes()),
            Step::Credit { stream, size } => {
                let stream = if stream == 255 { 0 } else { id(stream) };
                frame(&mut out, 8, 0, stream, &size.to_be_bytes());
            }
            Step::Acknowledge => frame(&mut out, 4, 1, 0, &[]),
            Step::Settings { id, value } => {
                let mut payload = vec![0, id];
                payload.extend(value.to_be_bytes());
                frame(&mut out, 4, 0, 0, &payload);
            }
            Step::Frame { kind, flags, stream, payload } => {
                frame(&mut out, kind, flags, stream.into(), &payload);
            }
            Step::Read { stream, frames } => {
                if let Some(Some((body, _))) = streams.get_mut(usize::from(stream)) {
                    let body: &mut h2::RecvStream = body;
                    for _ in 0..frames {
                        let Poll::Ready(Some(Ok(data))) = body.poll_data(&mut cx) else {
                            break;
                        };
                        let _ = body.flow_control().release_capacity(data.len());
                    }
                }
            }
            Step::Inherit { stream, window } => {
                if let Some(Some((body, _))) = streams.get_mut(usize::from(stream)) {
                    body.flow_control().inherit_window(window % (16 << 20));
                }
            }
            Step::Drop { stream } => {
                if let Some(stream) = streams.get_mut(usize::from(stream)) {
                    *stream = None;
                }
            }
        }
        if !out.is_empty() && client.write_all(&out).await.is_err() {
            break;
        }
        for _ in 0..4 {
            match pin!(connection.accept()).as_mut().poll(&mut cx) {
                Poll::Ready(Some(stream)) => {
                    let (request, respond) = stream?;
                    streams.push_back(Some((request.into_body(), respond)));
                }
                Poll::Ready(None) => return Ok(()),
                Poll::Pending => {}
            }
        }
        let mut sink = [0; 4096];
        while let Poll::Ready(Ok(1..)) = pin!(client.read(&mut sink)).as_mut().poll(&mut cx) {}
    }
    drop((streams, connection));
    assert_eq!(budget.free(), if small_budget { 2 << 20 } else { 64 << 20 });
    Ok(())
}

fuzz_target!(|game: Game| {
    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    let _ = rt.block_on(tokio::task::unconstrained(play(game)));
});
