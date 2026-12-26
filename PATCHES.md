# FAIM's patches to http2

This is FAIM's fork of the `http2` crate (0x676e67/http2, the HTTP/2 stack `wreq` uses).
Branch `faim` is the `v0.5.20` tag, whose `src/` matches the 0.5.20 release on crates.io
(`http2-0.5.20.crate`, sha256
`92d3114be2f413b2e491e686b93a28cda30c355cffc8d091a57f8be4b1342896`), plus the changes
below. faim-http's `[patch.crates-io]` pins a commit of this branch in place of the
release. FAIM's upstream leg runs on it to send a client's own HTTP/2 bytes (ADR-0011).

Each change is its own commit after the tag, so `git log v0.5.20..faim` lists them, and a
change to this branch gets a person's review, as faim-http's REVIEW.md asks of the pin.

## A GOAWAY refuses only the streams above the id it names (#451)

`src/proto/streams/streams.rs`, `src/proto/streams/send.rs`, `src/proto/connection.rs`.

The release treats any `GOAWAY` from the server as a connection error: `recv_go_away`
sets `conn_error`, so every later `send_request` and `poll_ready` fails, and once the
connection is idle it sends a `GOAWAY` of its own and closes. RFC 9113 §6.8 has a server
shut down gracefully by first naming the highest stream id, which refuses no stream,
then a lower one once it has seen what the client had in flight. A client may open
streams between the two, and curl does, so FAIM must be able to send them.

- `recv_go_away` keeps the server's error in `Actions::go_away` rather than
  `conn_error`. `send_request` and `poll_pending_open` refuse, with that error, only a
  stream whose id is above the last id the server's latest `GOAWAY` named
  (`Send::go_away_allows`).
- The connection closes on idle after a `GOAWAY` only when it names an id below the
  highest.

FAIM's test of it is in faim-http's `crates/faim-daemon/tests/integration/emulation.rs`: a stream
opened between a server's two `GOAWAY`s is answered over the same connection. The
release's own test suite isn't part of the published crate, so it doesn't run here.

## A client connection can move its next stream id up before its first stream (#473)

`src/client.rs`, `src/proto/streams/streams.rs`, `src/proto/streams/send.rs`,
`src/codec/error.rs`.

The release fixes a client connection's first stream id at the handshake
(`Builder::initial_stream_id`). FAIM starts the connection once it has read a client's
opening, and a client that sends its first request later, after FAIM's `SETTINGS`, may
open it on a stream other than the one FAIM guessed: Firefox opens on 3. FAIM must send
it on the client's id.

- `SendRequest::set_next_stream_id`, behind the `unstable` feature like
  `Builder::initial_stream_id`, sets the id the next stream takes, under the streams
  lock (`Send::set_next_stream_id`). The streams after it take the ids after it.
- It refuses, with the new `UserError::NextStreamIdNotAllowed` and the numbering left
  as it was, once a stream has taken an id (`Send` records that in `opened_stream`), and
  an id below the next one or of the other peer's parity.

FAIM's tests of it are in `crates/faim-proxy/src/h2_leg.rs` (the setter and each
refusal) and `crates/faim-daemon/tests/integration/emulation/first_stream.rs` (a
client's first request, sent late on stream 3, reaches the server on 3). The release's own
test suite isn't part of the published crate, so it doesn't run here.

## A stream's receive window grows without a WINDOW_UPDATE of its own (#490)

`src/client.rs`, `src/proto/streams/streams.rs`, `src/proto/streams/flow_control.rs`,
`src/proto/streams/mod.rs`, `src/proto/mod.rs`.

curl and Firefox raise each stream's receive window right after its `HEADERS`, with a
`WINDOW_UPDATE` of their own. FAIM sends the server those frames as the client wrote
them, so the stack on FAIM's side has to accept what the server may then send. The
release grows a stream's window only by the `WINDOW_UPDATE`s it writes itself, and only
after the application releases data. curl gives its first stream more than its later
ones (two `+0x9f0001` updates, then two `+0x9f0000` on each stream after), so no one
`initial_window_size` matches every stream.

- `SendRequest::recv_windows` hands out a `RecvWindows`, which holds the connection's
  stream state weakly: unlike a `SendRequest` clone, it doesn't keep the connection open.
  FAIM's frame rewriter below the connection holds one.
- `RecvWindows::grow` grows one stream's receive window, and the capacity the
  connection may announce on it, by an increment, writing no frame
  (`FlowControl::grow_window`). It refuses, changing neither, when the stream or the
  connection is gone or the window would pass 2^31 - 1.

FAIM's tests of it are in `crates/faim-daemon/tests/integration/emulation/stream_windows.rs`:
a body larger than the client's initial window, but within it once the client's update
is counted, arrives whole, where the release would refuse it with `FLOW_CONTROL_ERROR`.

## A stream's handles still release it once its connection has ended (#559)

`src/proto/streams/streams.rs`, `src/proto/streams/recv.rs`.

The release lets a stream's handles queue the stream after its connection has ended, in
queues only a running connection takes streams back out of, so the stream stays in the
store until the store drops. A debug build with the `unstable` feature, which FAIM needs
for `SendRequest::set_next_stream_id`, asserts in `Store`'s `Drop` that no stream is
left, and that assertion aborted FAIM's tests on Linux.

- A reset once the connection has failed (`Actions::conn_error` is set) queues no reset
  expiry. FAIM resets a request's stream when its client's body breaks off, which can
  come after the server hung up.
- Releasing received data queues a stream `WINDOW_UPDATE` only while the stream still
  receives: the connection sends none for any other stream when it pops the queue, so
  nothing changes on the wire. FAIM releases a response's data as it forwards it, and
  data that arrived before the connection ended is still read after it.

FAIM's tests of it are in faim-http's `crates/faim-proxy/tests/http2_fork.rs`: once a
connection has ended at its server's EOF, a stream reset by its handle, and a response
body read and released, leave no stream in the store when their handles drop.

## A response accepted to its end outlasts an error after it (faim-http #2039)

`src/proto/streams/state.rs`, `src/proto/streams/recv.rs`.

The release forgets that a stream's receive half ended once the peer resets the stream or
the connection ends, and reads the error after the last byte. RFC 9113 §8.1 has a server
that needs no more of a request answer it in full, then stop it with `RST_STREAM`, so FAIM
lost the answer to an upload the server refused.

- `State` records in `recv_accepted_end` that the frame carrying `END_STREAM` was accepted
  and queued: `Recv` sets it last, once nothing in the message can be refused.
- A reset by the peer, a connection error or an EOF then closes the stream with
  `Cause::ErrorAfterEndStream`: the receive half reads its end, and the send half the
  error, as before.
- An end that was announced or refused stays an error: a frame cut short, a message that
  doesn't match its `content-length`, or one that arrives after the client reset the
  stream itself.
- `Recv::recv_trailers` checks the `content-length` before it closes the receive half, as
  `recv_data` does. The release closed it first. Past the client's limit on resets of its
  own, trailers that come short end the connection in place of the stream, which passes
  over a stream both halves have closed: a finished request read its short response as
  whole.

h2 0.4.21 has the same `ErrorAfterEndStream`, but takes it from the state alone, which
its trailers, and a head, close before they are checked.

The tests are in `tests/h2-tests/tests/end_then_error.rs`. FAIM's are in faim-http's
`crates/faim-proxy/src/h2_leg.rs` and
`crates/faim-daemon/tests/integration/emulation/body_end.rs`.

## Released data need not be announced, and the connection's window grows too (#1985)

`src/client.rs`, `src/share.rs`, `src/proto/settings.rs`,
`src/proto/streams/flow_control.rs`, `src/proto/streams/recv.rs`,
`src/proto/streams/streams.rs`.

A server that FAIM passes a client's `WINDOW_UPDATE`s to must read no others, or it is
granted the same window twice. The release announces every byte the application releases,
with updates of its own on the stream and the connection.

- `FlowControl::release_capacity_unannounced` releases data without a `WINDOW_UPDATE` for
  it, on the stream or the connection. Both windows stay down until they are grown.
- `RecvWindows::grow` takes stream 0 for the connection's window, as `WINDOW_UPDATE` does.
- `RecvWindows::announce` has the connection announce data released unannounced after all:
  a client that reset its stream never grants window for the data FAIM still held of it.
- `RecvWindows::told_settings` takes a later `SETTINGS` its client sent, which FAIM passes
  on too. The release knows only its own, so it would refuse the server's acknowledgment of
  another as unexpected, and the data a larger initial window lets the server send. No
  window is lowered from then on: the server keeps to what it was told, and a larger one
  here refuses less.

`release_capacity` still announces what it releases, and so does the stack what it releases
by itself: padding, and data on a stream that was reset or whose handles are gone. Those
bytes never reach FAIM's client.

The release announces on a stream once what waits is half of the window it counts, and
looks only as data is released. A server that was told of a smaller window has less than
the stack goes on taking, and stopped at its end with everything still waiting. So:

- What waits is measured against the window the peer was last told of
  (`FlowControl::unclaimed_capacity_beyond`), when a stream is queued and when it is sent.
- It is asked again whenever that window shrinks with nothing released to announce: as a
  later `SETTINGS` lowers it, and as data is released unannounced, which can leave padding
  waiting.

The connection's own window needs neither: no `SETTINGS` changes it, and the connection asks
each time it is polled.

What the stack counts of a stream can pass 2^31 - 1 while the peer's window doesn't: with the
window it had before a smaller one, or with the 65,535 bytes a stream starts with, until the
peer acknowledges a smaller first window. The release refuses a grant there, so the server
never read it. So:

- `Recv` knows the peer's initial window from the first `SETTINGS` on
  (`peers_init_window_sz`), acknowledged or not.
- A grant, or a `SETTINGS` that raises the window, is refused only when the peer's own window
  would pass 2^31 - 1 (`FlowControl::peers_window_fits`), counting what it is still to be
  told of: on a stream still receiving, and on the connection alike.
- Otherwise the stack counts as much as goes, with room left for data not yet released, and
  keeps the rest in mind (`FlowControl::count`), so the peer's window stays known exactly.

The tests of that are in `src/proto/streams/flow_control.rs`, against an exact count over
random schedules, and in `tests/h2-tests/tests/told_windows.rs`. FAIM's are in faim-http:
`crates/faim-proxy/tests/integration/http2_fork.rs` (the four calls) and
`crates/faim-daemon/tests/integration/emulation/client_windows.rs` (the windows of a whole
connection).

## A client resets a stream once (faim-http #2104)

`src/proto/streams/streams.rs`.

The release remembers 50 streams it reset, each for a second. A response that arrives for
one it has forgotten it answers with a second `RST_STREAM`, of `STREAM_CLOSED`, which
FAIM's client never sent.

- A client ignores `HEADERS` and `DATA` on a stream it has forgotten, and still gives the
  connection back the window the `DATA` took. RFC 9113 §5.1 has an endpoint ignore what
  arrives on a stream after it sent `RST_STREAM`.
- It can't tell such a stream from one that ended, or from an id it skipped, so it ignores
  what comes on those as well.
- Nor does it reset one for a frame its reader refused before that, such as a malformed
  header block (`Inner::send_reset`).
- A server still resets one.

The release's tests of it now expect no frame: `rst_stream_expires`, `rst_stream_max` and
`skipped_stream_ids_are_implicitly_closed` in `tests/h2-tests/tests/stream_states.rs`,
`padded_data_on_forgotten_stream_releases_connection_capacity` in `flow_control.rs` and
`rogue_server_reused_headers` in `client_request.rs`. FAIM's is in faim-http's
`crates/faim-daemon/tests/integration/emulation/crossed_resets.rs`.

## Malformed responses don't pass for whole ones (faim-http #2075)

`src/client.rs`, `src/proto/streams/recv.rs`.

- Trailers over `SETTINGS_MAX_HEADER_LIST_SIZE` are refused with a stream error, as a head
  over it is. The release dropped the fields past the limit and handed over the rest as the
  whole, which can lose a gRPC call's status. They are refused before their `END_STREAM`
  closes the stream, as trailers short of the `content-length` are. A block over the limit
  after the response has ended is none of its trailers, and doesn't fail it.
- A response head with no `:status` is refused with a stream error (RFC 9113 §8.3.2). The
  release read it as a 200. h2 0.4.21 has the same check in the same place. The release's
  test `srv_window_update_on_lower_stream_id` answered with such a head, and has a status now.

The tests are `trailers_over_the_header_list_limit_are_no_end` in
`tests/h2-tests/tests/end_then_error.rs` and
`a_response_head_with_no_status_is_a_stream_error` in `client_request.rs`. FAIM's are in
faim-http's `crates/faim-daemon/tests/integration/malformed_ends.rs`.

## A stream about to be reset refuses no SETTINGS (faim-http #2108)

`src/client.rs`, `src/proto/streams/streams.rs`, `src/proto/streams/recv.rs`.

`RecvWindows::told_settings` refuses a `SETTINGS` that takes a stream's window past
2^31 - 1. FAIM reads its client's reset and the `SETTINGS` behind it before the task that
holds the request resets the stream here, so a stream the client had given up, with the
largest window, had its `SETTINGS` refused.

- It takes the streams whose reset is still to be written, passes over them in that check, and
  says which of them it relied on. The server still counts those until it reads their resets,
  so FAIM sends the frame only after them.
- `RecvWindows::withdraw_settings` takes back one that FAIM drops, as those resets didn't come
  in time: the server acknowledges none for it, and its initial window is the one before.

The tests are `a_stream_about_to_be_reset_refuses_no_settings` and
`a_withdrawn_settings_is_never_acknowledged_nor_counted` in
`tests/h2-tests/tests/told_windows.rs`. FAIM's are in faim-http's
`crates/faim-daemon/tests/integration/emulation/client_windows.rs` and
`crates/faim-proxy/src/reframe.rs`.
