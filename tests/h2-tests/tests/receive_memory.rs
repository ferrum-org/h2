use h2_support::prelude::*;
use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::task::Poll;
use tokio::io::AsyncWriteExt;

struct Counting;

thread_local! {
    static HELD: Cell<isize> = const { Cell::new(0) };
    static TAKEN: Cell<usize> = const { Cell::new(0) };
    static TIMES: Cell<usize> = const { Cell::new(0) };
}

fn hold(bytes: isize) {
    let _ = HELD.try_with(|held| held.set(held.get() + bytes));
}

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        hold(layout.size() as isize);
        let _ = TAKEN.try_with(|taken| taken.set(taken.get() + layout.size()));
        let _ = TIMES.try_with(|times| times.set(times.get() + 1));
        System.alloc(layout)
    }

    unsafe fn dealloc(&self, at: *mut u8, layout: Layout) {
        hold(-(layout.size() as isize));
        System.dealloc(at, layout)
    }
}

#[global_allocator]
static COUNTING: Counting = Counting;

fn frame(kind: u8, flags: u8, stream: u8, payload: &[u8]) -> Vec<u8> {
    let len = (payload.len() as u32).to_be_bytes();
    let head = [len[1], len[2], len[3], kind, flags, 0, 0, 0, stream];
    [&head[..], payload].concat()
}

type Upload = (
    h2::server::Connection<tokio::io::DuplexStream, Bytes>,
    tokio::io::DuplexStream,
    (Request<h2::RecvStream>, h2::server::SendResponse<Bytes>),
);

async fn upload(budget: &std::sync::Arc<h2::ReceiveBudget>, window: u32) -> Upload {
    let (io, mut peer) = tokio::io::duplex(1 << 20);
    let mut start = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n".to_vec();
    start.extend(frame(4, 0, 0, &[]));
    start.extend(frame(4, 1, 0, &[]));
    start.extend(frame(1, 4, 1, &[0x83, 0x86, 0x84, 0x41, 1, b'a']));
    peer.write_all(&start).await.unwrap();
    let mut connection = h2::server::Builder::new()
        .initial_window_size(window)
        .initial_connection_window_size(window)
        .receive_budget(budget)
        .handshake::<_, Bytes>(io)
        .await
        .unwrap();
    let request = connection.accept().await.unwrap().unwrap();
    (connection, peer, request)
}

#[tokio::test]
async fn unread_data_holds_little_more_than_the_budget_counts() {
    const BUDGET: usize = 64 << 20;
    const UNREAD: usize = 8 << 20;
    const ENTRY: usize = 512;
    let updates = frame(8, 0, 0, &[0, 0, 0, 1]).repeat(57_000 / 13);
    for (size, before, after) in [
        (8_192, false, true),
        (8_192, true, false),
        (16_384, false, true),
        (9_000, true, true),
        (8_192, false, false),
        (16_384, false, false),
        (1_000, false, true),
        (1_000, false, false),
    ] {
        let budget = h2::ReceiveBudget::new(BUDGET);
        let (mut connection, mut peer, _unread) = upload(&budget, 2 * UNREAD as u32).await;

        let mut piece = Vec::new();
        for (present, bytes) in [
            (before, &updates),
            (true, &frame(0, 0, 1, &vec![0; size])),
            (after, &updates),
        ] {
            if present {
                piece.extend_from_slice(bytes);
            }
        }
        let (held, free) = (HELD.with(Cell::get), budget.free());
        for _ in 0..UNREAD / size {
            peer.write_all(&piece).await.unwrap();
            for _ in 0..4 {
                let idle = poll_fn(|cx| Poll::Ready(connection.poll_accept(cx).is_pending()));
                assert!(idle.await);
                tokio::task::yield_now().await;
            }
        }
        let held = (HELD.with(Cell::get) - held) as usize;
        let counted = free - budget.free();
        let what = format!("{} bytes: {} held, {} counted", size, held, counted);
        assert!(counted > UNREAD * 9 / 10, "{}", what);
        let entries = UNREAD / size * ENTRY;
        assert!(held <= counted / 10 * 11 + entries, "{}", what);
    }
}

#[tokio::test]
async fn a_large_frame_nobody_reads_takes_memory_once() {
    const FRAMES: usize = 60;
    for size in [9_000, 16_375, 16_384] {
        let budget = h2::ReceiveBudget::new(64 << 20);
        let (mut connection, mut peer, _unread) = upload(&budget, 2 << 20).await;
        let frames = frame(0, 0, 1, &vec![0; size]).repeat(FRAMES);
        peer.write_all(&frames).await.unwrap();
        let (taken, times) = (TAKEN.with(Cell::get), TIMES.with(Cell::get));
        while budget.free() > (64 << 20) - FRAMES * size {
            let idle = poll_fn(|cx| Poll::Ready(connection.poll_accept(cx).is_pending()));
            assert!(idle.await);
            tokio::task::yield_now().await;
        }
        let taken = TAKEN.with(Cell::get) - taken;
        let times = TIMES.with(Cell::get) - times;
        assert!(taken * 10 <= FRAMES * size * 12, "{} of {}", taken, size);
        assert!(times <= FRAMES + FRAMES / 4, "{} times, {}", times, size);
    }
}

#[tokio::test]
async fn small_frames_between_large_ones_hold_little_more_than_they_are() {
    const STREAMS: u8 = 100;
    const ROUNDS: usize = 20;
    const SMALL: usize = 1_000;
    const ENTRY: usize = 512;
    for large in [9_000, 16_384] {
        let budget = h2::ReceiveBudget::new(64 << 20);
        let (mut connection, mut peer, (read, _response)) = upload(&budget, 16 << 20).await;
        let mut read = read.into_body();
        let mut unread = Vec::new();
        for stream in 1..=STREAMS {
            let head = [0x83, 0x86, 0x84, 0x41, 1, b'a'];
            let open = frame(1, 4, 2 * stream + 1, &head);
            peer.write_all(&open).await.unwrap();
            unread.push(connection.accept().await.unwrap().unwrap());
        }
        let held = HELD.with(Cell::get);
        for _ in 0..ROUNDS {
            for stream in 1..=STREAMS {
                for piece in [
                    frame(0, 0, 1, &vec![0; large]),
                    frame(0, 0, 2 * stream + 1, &[0; SMALL]),
                ] {
                    peer.write_all(&piece).await.unwrap();
                }
                let mut left = large;
                while left > 0 {
                    let data = poll_fn(|cx| {
                        assert!(connection.poll_accept(cx).is_pending());
                        read.poll_data(cx)
                    });
                    let data = data.await.unwrap().unwrap();
                    left -= data.len();
                    read.flow_control().release_capacity(data.len()).unwrap();
                }
            }
        }
        let idle = poll_fn(|cx| Poll::Ready(connection.poll_accept(cx).is_pending()));
        assert!(idle.await);
        let held = (HELD.with(Cell::get) - held) as usize;
        let frames = STREAMS as usize * ROUNDS;
        let most = frames * (SMALL + ENTRY);
        assert!(held <= most, "{} of {} held, {}", held, most, large);
    }
}
