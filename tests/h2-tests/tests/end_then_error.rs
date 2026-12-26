//! What a client reads of a response whose stream or connection ended with an error: the
//! whole of one that was accepted to its end first, the error for any other (faim-http
//! #2039).

#![deny(warnings)]

use futures::future::poll_fn;
use h2_support::prelude::*;
use h2_support::util::yield_once;

const DATA: u8 = 0x0;
const HEADERS: u8 = 0x1;
const RST_STREAM: u8 = 0x3;
const END_STREAM: u8 = 0x1;
const END_HEADERS: u8 = 0x4;

/// `:status: 200`.
const OK: &[u8] = &[0x88];
/// `:status: 200` and `content-length: 9`.
const OK_9: &[u8] = &[0x88, 0x0f, 0x0d, 1, b'9'];
/// `x: 1`.
const TRAILER: &[u8] = &[0x00, 1, b'x', 1, b'1'];

/// A frame on stream 1.
fn frame(kind: u8, flags: u8, payload: &[u8]) -> Vec<u8> {
    let len = (payload.len() as u32).to_be_bytes();
    let head = [len[1], len[2], len[3], kind, flags, 0, 0, 0, 1];
    [&head, payload].concat()
}

fn reset(reason: Reason) -> Vec<u8> {
    frame(RST_STREAM, 0, &u32::from(reason).to_be_bytes())
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Then {
    StaysOpen,
    Closes,
}

/// What the client read of a response.
#[derive(Debug)]
struct Read {
    body: Vec<u8>,
    trailers: Option<HeaderMap>,
    error: Option<Error>,
}

impl Read {
    #[track_caller]
    fn whole(self) -> (Vec<u8>, Option<HeaderMap>) {
        assert!(self.error.is_none(), "{:?}", self);
        (self.body, self.trailers)
    }
}

/// Whether a client has finished its request by the time it is answered.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Upload {
    GoesOn,
    Finished,
}

/// Reads the response `answer` is, sent in one write to a request whose `upload` has got as
/// far as it says, once all of it has arrived.
async fn read_after(
    answer: Vec<u8>,
    then: Then,
    client: client::Builder,
    upload: Upload,
) -> (Read, SendStream<Bytes>) {
    h2_support::trace_init!();
    let (io, mut srv) = mock::new();
    tokio::spawn(async move {
        srv.assert_client_handshake().await;
        let head = frames::headers(1).request("POST", "https://example.com/");
        srv.recv_frame(match upload {
            Upload::GoesOn => head,
            Upload::Finished => head.eos(),
        })
        .await;
        srv.send_bytes(&answer).await;
        if then == Then::StaysOpen {
            std::future::pending::<()>().await;
        }
    });
    let (mut send, conn) = client.handshake::<_, Bytes>(io).await.unwrap();
    tokio::spawn(async move { conn.await.ok() });
    let request = Request::post("https://example.com/").body(()).unwrap();
    let finished = upload == Upload::Finished;
    let (response, upload) = send.send_request(request, finished).unwrap();
    let mut body = response.await.expect("the head arrives").into_body();
    for _ in 0..64 {
        yield_once().await;
    }
    let mut read = Read {
        body: Vec::new(),
        trailers: None,
        error: None,
    };
    while let Some(data) = body.data().await {
        match data {
            Ok(data) => read.body.extend_from_slice(&data),
            Err(error) => {
                read.error = Some(error);
                return (read, upload);
            }
        }
    }
    match body.trailers().await {
        Ok(trailers) => read.trailers = trailers,
        Err(error) => read.error = Some(error),
    }
    assert!(read.error.is_some() || body.is_end_stream());
    (read, upload)
}

async fn read(answer: Vec<u8>, then: Then) -> Read {
    let (read, _upload) = read_after(answer, then, client::Builder::new(), Upload::GoesOn).await;
    read
}

#[tokio::test]
async fn a_response_accepted_to_its_end_reads_whole_after_a_reset() {
    for reason in [Reason::NO_ERROR, Reason::CANCEL] {
        let answer = [
            frame(HEADERS, END_HEADERS, OK_9),
            frame(DATA, END_STREAM, b"too large"),
            reset(reason),
        ];
        let read = read(answer.concat(), Then::StaysOpen).await;
        assert_eq!(read.whole(), (b"too large".to_vec(), None));

        let answer = [frame(HEADERS, END_HEADERS | END_STREAM, OK), reset(reason)];
        let read = self::read(answer.concat(), Then::StaysOpen).await;
        assert_eq!(read.whole(), (Vec::new(), None));

        let answer = [
            frame(HEADERS, END_HEADERS, OK),
            frame(DATA, 0, b"too large"),
            frame(HEADERS, END_HEADERS | END_STREAM, TRAILER),
            reset(reason),
        ];
        let read = self::read(answer.concat(), Then::StaysOpen).await;
        let (body, trailers) = read.whole();
        assert_eq!(body, b"too large");
        assert_eq!(trailers.unwrap()["x"], "1");
    }
}

#[tokio::test]
async fn a_response_accepted_to_its_end_reads_whole_after_its_connection_ends() {
    let whole = [
        frame(HEADERS, END_HEADERS, OK),
        frame(DATA, END_STREAM, b"too large"),
    ]
    .concat();
    let read = read(whole.clone(), Then::Closes).await;
    assert_eq!(read.whole(), (b"too large".to_vec(), None), "at its EOF");

    // A frame on stream 0 that only a stream may carry.
    let broken = [&whole[..], &[0; 9]].concat();
    let read = self::read(broken, Then::StaysOpen).await;
    assert_eq!(read.whole(), (b"too large".to_vec(), None), "by an error");
}

/// The error is still the request's: a client that sends on learns why it can't.
#[tokio::test]
async fn the_upload_still_reads_the_reset_after_a_whole_response() {
    let answer = [
        frame(HEADERS, END_HEADERS, OK),
        frame(DATA, END_STREAM, b"too large"),
        reset(Reason::NO_ERROR),
    ];
    let builder = client::Builder::new();
    let (read, mut upload) =
        read_after(answer.concat(), Then::StaysOpen, builder, Upload::GoesOn).await;
    read.whole();
    let reason = poll_fn(|cx| upload.poll_reset(cx)).await.unwrap();
    assert_eq!(reason, Reason::NO_ERROR);
    assert!(upload.send_data("more".into(), true).is_err());
}

#[tokio::test]
async fn a_response_cut_before_its_end_reads_the_error() {
    let part = [frame(HEADERS, END_HEADERS, OK), frame(DATA, 0, b"part")].concat();
    for reason in [Reason::NO_ERROR, Reason::CANCEL] {
        let read = read([part.clone(), reset(reason)].concat(), Then::StaysOpen).await;
        assert_eq!(read.body, b"part");
        assert_eq!(read.error.unwrap().reason(), Some(reason));
    }
    let read = read(part, Then::Closes).await;
    assert!(read.error.is_some(), "{:?}", read);
}

/// A frame's header says how it will end the stream before its payload has come.
#[tokio::test]
async fn an_end_announced_by_a_frame_that_never_came_whole_is_no_end() {
    let mut cut = frame(DATA, END_STREAM, &[b'x'; 5000]);
    cut.truncate(9 + 5);
    let answer = [frame(HEADERS, END_HEADERS, OK), cut].concat();
    let read = read(answer, Then::Closes).await;
    assert!(read.error.is_some(), "{:?}", read);

    // Trailers whose `CONTINUATION` never came.
    let answer = [
        frame(HEADERS, END_HEADERS, OK),
        frame(DATA, 0, b"too large"),
        frame(HEADERS, END_STREAM, TRAILER),
    ];
    let read = self::read(answer.concat(), Then::Closes).await;
    assert_eq!(read.body, b"too large");
    assert!(read.error.is_some(), "{:?}", read);
}

/// The peer's reset takes the place of the client's own, whose error said why.
#[tokio::test]
async fn a_malformed_end_is_no_end_though_the_peer_resets_the_stream_after() {
    let no_error = || reset(Reason::NO_ERROR);
    let head = || frame(HEADERS, END_HEADERS, OK_9);
    for (what, answer, body) in [
        (
            "short of its content-length",
            vec![head(), frame(DATA, END_STREAM, b"part"), no_error()],
            &b""[..],
        ),
        (
            "past its content-length",
            vec![
                head(),
                frame(DATA, 0, b"part"),
                frame(DATA, END_STREAM, b"and much more"),
                no_error(),
            ],
            b"part",
        ),
        (
            "trailers short of its content-length",
            vec![
                head(),
                frame(DATA, 0, b"part"),
                frame(HEADERS, END_HEADERS | END_STREAM, TRAILER),
                no_error(),
            ],
            b"part",
        ),
    ] {
        let read = read(answer.concat(), Then::StaysOpen).await;
        assert_eq!(read.body, body, "{}", what);
        assert!(read.error.is_some(), "{}: {:?}", what, read);
    }
}

/// The fields past the limit are dropped as they are read, and the client must not take
/// those left for all the peer sent (faim-http #2075).
#[tokio::test]
async fn trailers_over_the_header_list_limit_are_no_end() {
    // `x: 1` counts 34 (RFC 9113 §6.5.2).
    for (fields, whole) in [(2, true), (4, false)] {
        for upload in [Upload::GoesOn, Upload::Finished] {
            let answer = [
                frame(HEADERS, END_HEADERS, OK),
                frame(DATA, 0, b"part"),
                frame(HEADERS, END_HEADERS | END_STREAM, &TRAILER.repeat(fields)),
            ];
            let mut builder = client::Builder::new();
            builder.max_header_list_size(100);
            let (read, _upload) =
                read_after(answer.concat(), Then::StaysOpen, builder, upload).await;
            assert_eq!(read.body, b"part");
            assert_eq!(read.error.is_none(), whole, "{:?}: {:?}", upload, read);
        }
    }
}

/// It is none of the response's trailers, and takes nothing back (faim-http #2075).
#[tokio::test]
async fn a_block_over_the_limit_after_the_end_leaves_the_response_whole() {
    let answer = [
        frame(HEADERS, END_HEADERS, OK),
        frame(DATA, END_STREAM, b"too large"),
        frame(HEADERS, END_HEADERS | END_STREAM, &TRAILER.repeat(4)),
    ];
    let mut builder = client::Builder::new();
    builder.max_header_list_size(100);
    let answer = answer.concat();
    let (read, _upload) = read_after(answer, Then::StaysOpen, builder, Upload::GoesOn).await;
    assert_eq!(read.whole(), (b"too large".to_vec(), None));
}

/// Past the limit on its own resets, the client ends the connection in place of the
/// stream, whose request may have ended too: the trailers' `END_STREAM` closes nothing
/// before they are accepted.
#[tokio::test]
async fn trailers_refused_by_ending_the_connection_are_no_end() {
    for upload in [Upload::GoesOn, Upload::Finished] {
        let answer = [
            frame(HEADERS, END_HEADERS, OK_9),
            frame(DATA, 0, b"part"),
            frame(HEADERS, END_HEADERS | END_STREAM, TRAILER),
        ];
        let mut builder = client::Builder::new();
        builder.max_local_error_reset_streams(Some(0));
        let (read, _upload) = read_after(answer.concat(), Then::StaysOpen, builder, upload).await;
        assert_eq!(read.body, b"part", "{:?}", upload);
        assert!(read.error.is_some(), "{:?}: {:?}", upload, read);
    }
}

/// What the peer sends after the client reset the stream is dropped, its end with it.
#[tokio::test]
async fn a_response_the_client_reset_partway_is_not_ended_by_what_comes_after() {
    let answer = [frame(HEADERS, END_HEADERS, OK), frame(DATA, 0, b"part")];
    h2_support::trace_init!();
    let (io, mut srv) = mock::new();
    tokio::spawn(async move {
        srv.assert_client_handshake().await;
        srv.recv_frame(frames::headers(1).request("POST", "https://example.com/"))
            .await;
        srv.send_bytes(&answer.concat()).await;
        srv.recv_frame(frames::reset(1).cancel()).await;
        let rest = [
            frame(DATA, END_STREAM, b" and the rest"),
            reset(Reason::NO_ERROR),
        ];
        srv.send_bytes(&rest.concat()).await;
        std::future::pending::<()>().await;
    });
    let (mut send, conn) = client::handshake(io).await.unwrap();
    tokio::spawn(async move { conn.await.ok() });
    let request = Request::post("https://example.com/").body(()).unwrap();
    let (response, mut upload) = send.send_request(request, false).unwrap();
    let mut body = response.await.unwrap().into_body();
    for _ in 0..64 {
        yield_once().await;
    }
    upload.send_reset(Reason::CANCEL);
    for _ in 0..64 {
        yield_once().await;
    }
    assert_eq!(body.data().await.unwrap().unwrap(), "part");
    assert!(body.data().await.unwrap().is_err());
}
