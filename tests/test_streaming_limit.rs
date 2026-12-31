//! Responses that wait for an outgoing streamed publish are limited, every case runs with
//! a v3 and a v5 server.

use std::io::{BufReader, Read, Write};
use std::net::TcpStream;
use std::sync::{Arc, Mutex, atomic::AtomicUsize, atomic::Ordering};
use std::{convert::Infallible, thread, time::Duration};

use ntex::channel::condition::Condition;
use ntex::io::IoConfig;
use ntex::service::{cfg::SharedCfg, fn_service};
use ntex::time::{Millis, Seconds, sleep, timeout};
use ntex::{server, util::Bytes};

use ntex_mqtt::{Control, MqttServiceConfig};

/// Write backpressure limit. The responses must be large enough for an eager write, it does not
/// enable write backpressure.
const LIMIT: usize = 16 * 1024;

/// Empty session state.
struct St;

/// Service error of the publish handler.
#[derive(Debug)]
struct TestError;

impl From<Infallible> for TestError {
    fn from(_: Infallible) -> Self {
        TestError
    }
}

impl TryFrom<TestError> for ntex_mqtt::v5::PublishAck {
    type Error = TestError;

    fn try_from(err: TestError) -> Result<Self, Self::Error> {
        Err(err)
    }
}

/// Completes the stalled stream of the server.
#[derive(Clone, Copy, Debug)]
enum End {
    /// Sends the rest of the payload.
    Send,
    /// Drops the incomplete stream.
    Drop,
    /// Closes the connection gracefully.
    Close,
}

/// State shared with the server thread.
#[derive(Clone, Default)]
struct Shared {
    /// Number of handled publishes.
    handled: Arc<AtomicUsize>,
    end: Arc<Mutex<Option<End>>>,
    stopped: Arc<AtomicUsize>,
}

impl Shared {
    /// Waits until the server stops handling publishes, returns their number.
    async fn wait_paused(&self) -> usize {
        let mut last = 0;
        loop {
            sleep(Millis(250)).await;
            let num = self.handled.load(Ordering::Relaxed);
            if num != 0 && num == last {
                return num;
            }
            last = num;
        }
    }
}

/// Reads one packet, returns its type and content.
fn read_packet(io: &mut impl Read) -> std::io::Result<(u8, Vec<u8>)> {
    let mut byte = [0];
    io.read_exact(&mut byte)?;
    let kind = byte[0] >> 4;

    let (mut len, mut shift) = (0, 0);
    loop {
        io.read_exact(&mut byte)?;
        len |= usize::from(byte[0] & 0x7f) << shift;
        shift += 7;
        if byte[0] & 0x80 == 0 {
            break;
        }
    }
    let mut data = vec![0; len];
    io.read_exact(&mut data)?;
    Ok((kind, data))
}

/// Encodes a publish, `props` are the encoded v5 properties.
fn publish(topic: u8, id: Option<u16>, props: &[u8], payload: &[u8]) -> Vec<u8> {
    let mut data = vec![0, 1, topic];
    if let Some(id) = id {
        data.extend(id.to_be_bytes());
    }
    data.extend(props);
    data.extend(payload);

    let mut pkt = vec![if id.is_some() { 0x32 } else { 0x30 }];
    let mut len = data.len();
    while len > 0x7f {
        pkt.push((len & 0x7f) as u8 | 0x80);
        len >>= 7;
    }
    pkt.push(len as u8);
    pkt.extend(data);
    pkt
}

/// Defines the server and the wire format of one protocol version.
macro_rules! version {
    ($ver:ident, ack: $ack:expr, accept: $accept:expr, connect: $connect:expr, props: $props:expr) => {
        mod $ver {
            use super::*;
            use ntex_mqtt::$ver::{Connect, MqttServer, MqttSink, Publish, Session};

            /// Starts the server and connects to it.
            ///
            /// The publish handler depends on the topic:
            /// - `s` streams a publish of 4 bytes, sends 2 bytes and waits for `Shared::end`,
            /// - `e` streams the payload back to the client,
            /// - `w` waits until `e` starts its stream,
            /// - other publishes are counted.
            fn start() -> (server::TestServer, Shared, TcpStream) {
                let shared = Shared::default();
                let shared2 = shared.clone();

                let srv = server::TestServerBuilder::new(async move |_| {
                    let shared = shared2.clone();
                    let stopped = shared2.stopped.clone();

                    MqttServer::new(async move |ses: &Session<St>| {
                        let sink = ses.sink().clone();
                        let shared = shared.clone();
                        let echo = Condition::<()>::new();

                        Ok::<_, Infallible>(fn_service(async move |msg: Publish| {
                            match &*msg.packet().topic.to_string() {
                                "s" => stalled_stream(sink.clone(), shared.end.clone()).await,
                                "w" => {
                                    let _ = echo.wait().await;
                                }
                                "e" => {
                                    let stream = sink
                                        .publish("e")
                                        .stream_at_most_once(msg.payload_size() as u32)
                                        .await
                                        .unwrap();
                                    echo.notify(());
                                    while let Some(chunk) = msg.read().await.unwrap() {
                                        stream.send(chunk).await.unwrap();
                                    }
                                }
                                _ => {
                                    shared.handled.fetch_add(1, Ordering::Relaxed);
                                }
                            }
                            Ok::<_, TestError>($ack(msg))
                        }))
                    })
                    .control(move |msg: Control<TestError>| {
                        if let Control::Stop(_) = msg {
                            stopped.fetch_add(1, Ordering::Relaxed);
                        }
                        async { Ok::<_, TestError>(None) }
                    })
                    .build(async move |msg: Connect| Ok::<_, TestError>($accept(msg)))
                })
                .config(
                    SharedCfg::new("SRV")
                        .add(
                            IoConfig::new()
                                .set_write_backpressure(LIMIT)
                                .set_shutdown_timeout(Seconds(20)),
                        )
                        .add(
                            MqttServiceConfig::new()
                                .set_max_size(4 * 1024 * 1024)
                                .set_min_chunk_size(1024)
                                .set_max_receive(0)
                                .set_max_queue(0),
                        ),
                )
                .start();

                let mut io = TcpStream::connect(srv.addr()).unwrap();
                io.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
                io.write_all(&$connect).unwrap();
                assert_eq!(read_packet(&mut io).unwrap().0, 2);
                (srv, shared, io)
            }

            /// Starts a stream, returns once the first chunk is sent.
            async fn stalled_stream(sink: MqttSink, end: Arc<Mutex<Option<End>>>) {
                let stream = sink.publish("s").stream_at_most_once(4).await.unwrap();
                stream.send(Bytes::from_static(b"ab")).await.unwrap();

                ntex::rt::spawn(async move {
                    loop {
                        sleep(Millis(10)).await;
                        match *end.lock().unwrap() {
                            Some(End::Send) => break,
                            Some(End::Drop) => return,
                            Some(End::Close) => sink.close(),
                            None => (),
                        }
                    }
                    stream.send(Bytes::from_static(b"cd")).await.unwrap();
                });
            }

            /// Sends the publish with topic `first`, `num` publishes with `QoS 1`, and `last`.
            fn send(io: &TcpStream, first: Option<u8>, topic: u8, num: u16, last: Vec<u8>) {
                let mut data = Vec::new();
                if let Some(topic) = first {
                    data.extend(publish(topic, None, &$props, b""));
                }
                for id in 1..=num {
                    data.extend(publish(topic, Some(id), &$props, b""));
                }
                data.extend(last);

                // the server may not read everything
                let mut io = io.try_clone().unwrap();
                thread::spawn(move || io.write_all(&data));
            }

            /// Reads a publish and `num` acks that follow it in order.
            fn check_responses(io: &TcpStream, payload: &[u8], num: u16) {
                let mut io = BufReader::new(io);
                let (kind, data) = read_packet(&mut io).unwrap();
                assert_eq!(kind, 3);
                assert!(data.ends_with(payload));
                for id in 1..=num {
                    let (kind, data) = read_packet(&mut io).unwrap();
                    assert_eq!((kind, &data[..2]), (4, &id.to_be_bytes()[..]));
                }
            }

            pub(super) async fn pause() {
                let (_srv, shared, io) = start();
                send(&io, Some(b's'), b'a', 10_000, Vec::new());

                // an ack is 4 to 6 bytes
                let num = shared.wait_paused().await;
                assert!((LIMIT / 6..=LIMIT / 4 + 1).contains(&num), "{num}");

                *shared.end.lock().unwrap() = Some(End::Send);
                check_responses(&io, b"abcd", 10_000);
                assert_eq!(shared.handled.load(Ordering::Relaxed), 10_000);
            }

            pub(super) async fn partial_packet() {
                let (_srv, _, io) = start();
                let payload: Vec<u8> = (0..2 * 1024 * 1024).map(|i| (i % 251) as u8).collect();
                let echo = publish(b'e', None, &$props, &payload);
                send(&io, None, b'w', 5_000, echo);
                check_responses(&io, &payload, 5_000);
            }

            pub(super) async fn stop(end: End) {
                let (_srv, shared, mut io) = start();
                send(&io, Some(b's'), b'a', 10_000, Vec::new());
                assert!(shared.wait_paused().await < 10_000);

                *shared.end.lock().unwrap() = Some(end);
                let client = thread::spawn(move || {
                    // the connection is closed or reset
                    let _ = io.read_to_end(&mut Vec::new());
                });
                let stopped = timeout(Millis(5000), async {
                    while shared.stopped.load(Ordering::Relaxed) == 0 {
                        sleep(Millis(10)).await;
                    }
                });
                assert!(stopped.await.is_ok(), "{end:?}");
                client.join().unwrap();
            }
        }
    };
}

version!(v3,
    ack: |_: Publish| (),
    accept: |msg: Connect| msg.ack(St, false),
    connect: [0x10, 13, 0, 4, b'M', b'Q', b'T', b'T', 4, 2, 0, 0, 0, 1, b'u'],
    props: []
);

version!(v5,
    ack: |msg: Publish| msg.ack(),
    accept: |msg: Connect| msg.ack(St),
    connect: [0x10, 14, 0, 4, b'M', b'Q', b'T', b'T', 5, 2, 0, 0, 0, 0, 1, b'u'],
    props: [0]
);

/// STATEMENT: Reading pauses while the responses waiting for a streamed publish are at the write
/// backpressure limit, no response is lost.
///
/// HOW:
/// - The server starts a streamed publish and stalls, send more `QoS 1` publishes than fit the
///   limit.
/// - Assert the number of handled publishes matches the limit.
/// - Complete the stream, assert all publishes are handled and the acks arrive in order.
#[ntex::test]
async fn pause_at_limit() {
    v3::pause().await;
    v5::pause().await;
}

/// STATEMENT: The rest of a partially received publish is read at the limit, a handler that
/// streams it back does not wait forever.
///
/// HOW:
/// - Send `QoS 1` publishes, they complete once the last publish is being streamed back. Their
///   acks exceed the limit.
/// - Assert the whole payload is returned, the acks follow it in order.
#[ntex::test]
async fn partial_packet_is_read() {
    v3::partial_packet().await;
    v5::partial_packet().await;
}

/// STATEMENT: Closing the connection at the limit stops the dispatcher at once.
///
/// HOW:
/// - Reach the limit as above, the io shutdown timeout is 20 seconds.
/// - Drop the incomplete stream or close the sink, assert the stop message is delivered within
///   5 seconds.
#[ntex::test]
async fn close_at_limit() {
    for end in [End::Drop, End::Close] {
        v3::stop(end).await;
        v5::stop(end).await;
    }
}
