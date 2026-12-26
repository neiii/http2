//! What a server is told of a stream's window when its client's `SETTINGS` reach it by other
//! means (faim-http #1985): it may have less than the stack goes on taking, and it stops at
//! the end of its own.

#![deny(warnings)]

use std::convert::TryFrom;

use futures::future::join;
use futures::StreamExt;
use h2_support::prelude::h2::frame::Frame;
use h2_support::prelude::*;
use tokio::sync::oneshot;

const CONNECTION: u32 = 1 << 24;
const PADDED: u8 = 0x8;

/// A server that keeps to its windows as it was told of them.
struct Server {
    srv: mock::Handle,
    stream: i64,
    /// How much it was granted on the stream by the stack.
    granted: i64,
}

impl Server {
    /// Reads the client's request on stream 1, and answers its head. It acknowledges the
    /// client's `SETTINGS` at once, or leaves that for later.
    async fn answering(mut srv: mock::Handle, window: u32, acknowledges: bool) -> Self {
        srv.send_frame(frames::settings()).await;
        srv.read_preface().await.unwrap();
        loop {
            match srv.next().await.unwrap().unwrap() {
                Frame::Settings(settings) if !settings.is_ack() && acknowledges => {
                    srv.send_frame(frames::settings_ack()).await;
                }
                Frame::Headers(_) => break,
                _ => {}
            }
        }
        srv.send_frame(frames::headers(1).response(200)).await;
        Server {
            srv,
            stream: window.into(),
            granted: 0,
        }
    }

    /// Sends `left` bytes as its window allows, each frame with `padding` bytes more.
    async fn send(&mut self, mut left: usize, padding: u8) {
        let pad = if padding > 0 {
            usize::from(padding) + 1
        } else {
            0
        };
        while left > 0 {
            let room = usize::try_from(self.stream).unwrap_or(0);
            let len = left.min(room.saturating_sub(pad)).min(16_000);
            if len == 0 {
                self.wait_for_window().await;
                continue;
            }
            let on_wire = ((len + pad) as u32).to_be_bytes();
            let flags = if pad > 0 { PADDED } else { 0 };
            let mut frame = vec![on_wire[1], on_wire[2], on_wire[3], 0, flags, 0, 0, 0, 1];
            if pad > 0 {
                frame.push(padding);
            }
            frame.resize(frame.len() + len + usize::from(padding), 0);
            self.srv.send_bytes(&frame).await;
            self.stream -= (len + pad) as i64;
            left -= len;
        }
    }

    async fn wait_for_window(&mut self) {
        let next = tokio::time::timeout(Duration::from_secs(5), self.srv.next());
        let frame = next
            .await
            .unwrap_or_else(|_| panic!("it stops for good with {} left", self.stream));
        if let Frame::WindowUpdate(update) = frame.unwrap().unwrap() {
            if update.stream_id() == 1 {
                self.stream += i64::from(update.size_increment());
                self.granted += i64::from(update.size_increment());
            }
        }
    }

    async fn end(&mut self) {
        self.srv.send_frame(frames::data(1, "").eos()).await;
    }
}

struct Client {
    windows: client::RecvWindows,
    body: RecvStream,
    upload: SendStream<Bytes>,
    _requests: client::SendRequest<Bytes>,
}

impl Client {
    async fn asking(io: mock::Mock, window: u32) -> Self {
        let (requests, conn) = client::Builder::new()
            .initial_window_size(window)
            .initial_connection_window_size(CONNECTION)
            .handshake::<_, Bytes>(io)
            .await
            .unwrap();
        // How it ends says nothing here.
        tokio::spawn(async move {
            let _ = conn.await;
        });
        let mut requests = requests.ready().await.unwrap();
        let request = Request::get("https://example.com/").body(()).unwrap();
        let (response, upload) = requests.send_request(request, true).unwrap();
        Client {
            windows: requests.recv_windows(),
            body: response.await.unwrap().into_body(),
            upload,
            _requests: requests,
        }
    }

    /// Reads `left` bytes, having the server told that it may send as many more.
    async fn read_whole(&mut self, mut left: usize) {
        while left > 0 {
            let len = self.body.data().await.unwrap().unwrap().len();
            self.body.flow_control().release_capacity(len).unwrap();
            left -= len;
        }
    }

    async fn ends(&mut self) {
        while let Some(data) = self.body.data().await {
            assert_eq!(data.unwrap().len(), 0);
        }
    }
}

/// A client's window falls from `from` to `to` once its stack has read and released `before`
/// bytes of a body, and grows by `grant` with a `WINDOW_UPDATE` of its own.
#[derive(Debug, Clone, Copy)]
struct Lowered {
    from: u32,
    to: u32,
    before: usize,
    grant: u32,
}

async fn arrives_whole(lowered: Lowered) {
    const REST: usize = 700_000;
    let Lowered {
        from,
        to,
        before,
        grant,
    } = lowered;
    let (io, srv) = mock::new();
    let (tell, told) = oneshot::channel();
    let server = async move {
        let mut server = Server::answering(srv, from, true).await;
        server.send(before, 0).await;
        told.await.unwrap();
        server.stream += i64::from(to) - i64::from(from) + i64::from(grant);
        server.send(REST, 0).await;
        server.end().await;
        let taken = (before + REST) as i64;
        assert!(server.granted <= taken, "{:?}: {}", lowered, server.granted);
    };
    let client = async move {
        let mut client = Client::asking(io, from).await;
        client.read_whole(before).await;
        let settings = [&[0, 4][..], &to.to_be_bytes()].concat();
        client.windows.told_settings(&settings, &[]).unwrap();
        if grant > 0 {
            client.windows.grow(1, grant).unwrap();
        }
        tell.send(()).unwrap();
        client.read_whole(REST).await;
        client.ends().await;
    };
    join(server, client).await;
}

/// The stack goes on taking the larger window, and once announced nothing until half of what
/// it took for the server's was unclaimed: a server left with under a third had stopped.
#[tokio::test]
async fn a_server_told_of_a_smaller_window_is_told_of_what_was_released_before_it_runs_out() {
    h2_support::trace_init!();
    for (from, to) in [
        (6_291_456, 65_535),
        (1_000_000, 65_535),
        (1_000_000, 333_000),
        (1_000_000, 334_000),
        (1_000_000, 1000),
        (100_000, 100_000),
    ] {
        // Nothing yet, and little enough that it waits to be announced.
        for before in [0, 20_000] {
            arrives_whole(Lowered {
                from,
                to,
                before,
                grant: 0,
            })
            .await;
        }
    }
}

/// The server sends nothing more at all, so nothing more is released either: what was
/// before is all there is to announce, and it is worth it only now.
#[tokio::test]
async fn a_server_whose_window_falls_to_nothing_or_below_is_told_of_what_was_released() {
    h2_support::trace_init!();
    for (to, before, grant) in [
        // To nothing, exactly.
        (100_000, 100_000, 0),
        // And below: 200,000 were sent of a window that is now smaller.
        (65_535, 200_000, 0),
        // With a window of nothing its client grants each stream by hand.
        (0, 0, 30_000),
        (0, 200_000, 30_000),
    ] {
        arrives_whole(Lowered {
            from: 1_000_000,
            to,
            before,
            grant,
        })
        .await;
    }
}

/// The largest window there is (RFC 9113 §6.9.1).
const LARGEST: u32 = 0x7fff_ffff;

/// The stack goes on counting the window its server no longer has, so a grant can take what
/// it counts past the largest there is, and the server's nowhere near.
#[tokio::test]
async fn a_grant_after_a_very_large_window_was_lowered_reaches_the_server() {
    h2_support::trace_init!();
    for (from, to, grant) in [
        (LARGEST, 65_535, 1_000_000),
        (1 << 30, 65_535, 1 << 30),
        // To the largest again, exactly.
        (LARGEST, 65_535, LARGEST - 65_535),
        (LARGEST, 0, 30_000),
    ] {
        for before in [0, 20_000] {
            // What the server sent already leaves as much room.
            arrives_whole(Lowered {
                from,
                to,
                before,
                grant,
            })
            .await;
        }
    }
}

/// How a stack takes what its client tells the server, on a stream whose head came.
async fn told(first: u32) -> (Client, Server) {
    let (io, srv) = mock::new();
    join(
        Client::asking(io, first),
        Server::answering(srv, first, true),
    )
    .await
}

fn initial_window(size: u32) -> Vec<u8> {
    [&[0, 4][..], &size.to_be_bytes()].concat()
}

#[track_caller]
fn assert_refused<T: std::fmt::Debug>(told: Result<T, Error>) {
    let reason = told.unwrap_err().reason();
    assert_eq!(reason, Some(Reason::FLOW_CONTROL_ERROR));
}

/// One that is to be reset is still open here, and its window says nothing any more
/// (faim-http #2108).
#[tokio::test]
async fn a_stream_about_to_be_reset_refuses_no_settings() {
    h2_support::trace_init!();
    let (mut client, _server) = told(65_535).await;
    let windows = &client.windows;
    windows.grow(1, LARGEST - 65_535).unwrap();
    let larger = initial_window(1 << 20);
    assert_refused(windows.told_settings(&larger, &[]));
    assert_refused(windows.told_settings(&larger, &[3]));
    let relies_on = |cancelled: &[u32]| {
        let told = windows.told_settings(&larger, cancelled).unwrap();
        told.relies_on
    };
    assert_eq!(relies_on(&[1, 3]), [1]);
    // Reset here, and the peer still to read it.
    client.upload.send_reset(Reason::CANCEL);
    assert_eq!(relies_on(&[1, 3]), [1]);
    assert_eq!(relies_on(&[]), [0; 0]);
}

/// Its acknowledgment never comes, so the next is of the one after it (faim-http #2108).
#[tokio::test]
async fn a_withdrawn_settings_is_never_acknowledged_nor_counted() {
    h2_support::trace_init!();
    let (client, mut server) = told(65_535).await;
    let windows = &client.windows;
    let tell = |size| {
        let told = windows.told_settings(&initial_window(size), &[]);
        told.unwrap().id
    };
    tell(1000);
    let withdrawn = tell(LARGEST);
    // The peer's is 1000 again.
    windows.withdraw_settings(withdrawn).unwrap();
    windows.withdraw_settings(withdrawn).unwrap();
    windows.grow(1, LARGEST - 1000).unwrap();
    assert_refused(windows.grow(1, 1));

    // One told after it keeps its own.
    let withdrawn = tell(900);
    tell(500);
    windows.withdraw_settings(withdrawn).unwrap();
    windows.grow(1, 500).unwrap();
    assert_refused(windows.grow(1, 1));

    // Of 1000 and of 500, and no other.
    for _ in 0..2 {
        server.srv.send_frame(frames::settings_ack()).await;
    }
    server.srv.ping_pong([1; 8]).await;
    server.srv.send_frame(frames::settings_ack()).await;
    server
        .srv
        .recv_frame(frames::go_away(0).protocol_error())
        .await;
}

/// A client whose own window passes the largest breaks RFC 9113 §6.9.1, whatever the stack
/// counts on top of it.
#[tokio::test]
async fn a_window_that_really_passes_the_largest_is_refused() {
    h2_support::trace_init!();
    let (client, _server) = told(LARGEST).await;
    let windows = &client.windows;
    assert_refused(windows.grow(1, 1));

    windows.told_settings(&initial_window(65_535), &[]).unwrap();
    assert_refused(windows.grow(1, LARGEST - 65_535 + 1));
    windows.grow(1, LARGEST - 65_535 - 10).unwrap();
    // A SETTINGS raises it too (§6.9.2), one still below the window the stack counts.
    assert_refused(windows.told_settings(&initial_window(65_535 + 11), &[]));
    windows
        .told_settings(&initial_window(65_535 + 10), &[])
        .unwrap();
    assert_refused(windows.grow(1, 1));

    // Lowered, it has that much room again.
    windows.told_settings(&initial_window(0), &[]).unwrap();
    windows.grow(1, 65_535 + 10).unwrap();
    assert_refused(windows.grow(1, 1));
}

/// No SETTINGS changes the connection's window, so the stack's is the server's.
#[tokio::test]
async fn the_connections_window_grows_to_the_largest_and_no_further() {
    h2_support::trace_init!();
    let (mut client, mut server) = told(1_000_000).await;
    let windows = client.windows.clone();
    windows.grow(0, LARGEST - CONNECTION).unwrap();
    assert_refused(windows.grow(0, 1));
    windows
        .told_settings(&initial_window(LARGEST), &[])
        .unwrap();
    assert_refused(windows.grow(0, 1));

    // What came of it may be granted again, and not before the client can have it.
    server.send(500_000, 0).await;
    idle_ms(50).await;
    assert_refused(windows.grow(0, 1));
    let mut read = 0;
    while read < 500_000 {
        let len = client.body.data().await.unwrap().unwrap().len();
        let mut flow = client.body.flow_control().clone();
        flow.release_capacity_unannounced(len).unwrap();
        read += len;
    }
    assert_refused(windows.grow(0, 500_001));
    windows.grow(0, 500_000).unwrap();
}

/// A client with a first window of nothing grants each stream by hand, as much as it likes,
/// and may well before the server acknowledges that window: until then the stack counts the
/// 65,535 bytes a stream starts with.
#[tokio::test]
async fn a_grant_of_the_largest_window_before_the_first_is_acknowledged_reaches_the_server() {
    h2_support::trace_init!();
    const BODY: usize = 700_000;
    let (io, srv) = mock::new();
    let (tell, granted) = oneshot::channel();
    let server = async move {
        let mut server = Server::answering(srv, 0, false).await;
        granted.await.unwrap();
        server.stream += i64::from(LARGEST);
        server.srv.send_frame(frames::settings_ack()).await;
        server.send(BODY, 0).await;
        server.end().await;
    };
    let client = async move {
        let mut client = Client::asking(io, 0).await;
        client.windows.grow(1, LARGEST).unwrap();
        assert_refused(client.windows.grow(1, 1));
        tell.send(()).unwrap();
        client.read_whole(BODY).await;
        client.ends().await;
    };
    join(server, client).await;
}

/// A server may acknowledge the client's window only once it has used it up, and until then
/// the stack counts the 65,535 bytes a stream starts with.
#[tokio::test]
async fn a_server_that_acknowledges_a_smaller_window_late_is_told_of_what_was_released() {
    h2_support::trace_init!();
    const WINDOW: usize = 20_000;
    const REST: usize = 100_000;
    let (io, srv) = mock::new();
    let (read, was_read) = oneshot::channel();
    let server = async move {
        let mut server = Server::answering(srv, WINDOW as u32, false).await;
        server.send(WINDOW, 0).await;
        was_read.await.unwrap();
        server.srv.send_frame(frames::settings_ack()).await;
        server.send(REST, 0).await;
        server.end().await;
    };
    let client = async move {
        let mut client = Client::asking(io, WINDOW as u32).await;
        client.read_whole(WINDOW).await;
        read.send(()).unwrap();
        client.read_whole(REST).await;
    };
    join(server, client).await;
}

/// Until the server acknowledges a larger window, the stack takes no more of a stream than the
/// 65,535 bytes it starts with, so it goes on making room as those are read.
#[tokio::test]
async fn a_server_that_acknowledges_a_larger_window_late_is_never_refused_what_it_sends() {
    h2_support::trace_init!();
    const BODY: usize = 400_000;
    let (io, srv) = mock::new();
    let server = async move {
        let mut server = Server::answering(srv, 1_000_000, false).await;
        for _ in 0..BODY / 20_000 {
            server.send(20_000, 0).await;
            // The client reads them.
            idle_ms(2).await;
        }
        server.srv.send_frame(frames::settings_ack()).await;
        server.end().await;
    };
    let client = async move {
        let mut client = Client::asking(io, 1_000_000).await;
        client.read_whole(BODY).await;
        client.ends().await;
    };
    join(server, client).await;
}

/// The stack releases padding by itself, which the client the body goes to never hears of.
/// That client may grant nothing until it has had its whole window, as it counts it.
#[tokio::test]
async fn padding_released_early_is_announced_before_the_server_runs_out() {
    h2_support::trace_init!();
    const WINDOW: usize = 60_000;
    let (io, srv) = mock::new();
    let server = async move {
        let mut server = Server::answering(srv, WINDOW as u32, true).await;
        // 256 bytes with it, too few to announce while so much of the window is left.
        server.send(100, 255).await;
        server.send(WINDOW - 100, 0).await;
        server.end().await;
        assert_eq!(server.granted, 256);
    };
    let client = async move {
        let mut client = Client::asking(io, WINDOW as u32).await;
        let mut left = WINDOW;
        while left > 0 {
            let len = client.body.data().await.unwrap().unwrap().len();
            client
                .body
                .flow_control()
                .release_capacity_unannounced(len)
                .unwrap();
            left -= len;
        }
        client.ends().await;
    };
    join(server, client).await;
}
