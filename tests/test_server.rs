//! MQTT v3 client and server integration tests.

use std::convert::Infallible;
use std::net::SocketAddr;
use std::num::{NonZeroU16, NonZeroU32};
use std::sync::{Arc, Mutex, atomic::AtomicBool, atomic::Ordering::Relaxed};
use std::{cell::Cell, cell::RefCell, future::Future, rc::Rc, time::Duration};

use ntex::io::{CloseReason, IoConfig, testing::IoTest};
use ntex::service::{Pipeline, Service, cfg::SharedCfg, fn_service};
use ntex::time::{Millis, Seconds, sleep, timeout};
use ntex::util::{BytePages, ByteString, Bytes, join_all, lazy};
use ntex::{codec::Encoder, server};

use ntex_mqtt::v3::codec::{self, Decoded, Encoded, Packet};
use ntex_mqtt::v3::{
    self, Connect, ConnectAck, MqttServer, ProtocolMessage, Publish, Session, client,
};
use ntex_mqtt::{Control, MqttServiceConfig, QoS, Reason, error::MqttProtocolError};

/// Stateless session data attached to accepted test connections.
struct St;

/// Service error used to exercise test-handler failures and satisfy service error bounds.
#[derive(Debug)]
struct TestError;

impl From<Infallible> for TestError {
    fn from(_: Infallible) -> Self {
        TestError
    }
}

impl From<TestError> for () {
    fn from(_: TestError) {}
}

impl From<()> for TestError {
    fn from(_: ()) -> Self {
        TestError
    }
}

impl From<v3::error::SendPacketError> for TestError {
    fn from(_: v3::error::SendPacketError) -> Self {
        TestError
    }
}

/// Accepts a test session without resuming state and sets a 16-second idle timeout.
async fn connect(msg: Connect) -> Result<ConnectAck<St>, ()> {
    msg.packet();
    msg.io();
    msg.sink();
    Ok(msg.ack(St, false).idle_timeout(Seconds(16)))
}

/// Creates a nonzero packet identifier, panicking if `id` is zero.
fn pid(id: u16) -> NonZeroU16 {
    NonZeroU16::new(id).unwrap()
}

/// Builds an empty QoS 1 publish to `test` with packet identifier one.
fn pkt_publish() -> codec::Publish {
    codec::Publish {
        dup: false,
        retain: false,
        qos: codec::QoS::AtLeastOnce,
        topic: ByteString::from("test"),
        packet_id: Some(pid(1)),
        payload_size: 0,
    }
}

/// Runs the v3 client handshake with default shared configuration and returns connection errors.
async fn try_connect_client(
    connect: client::Connect<SocketAddr>,
) -> Result<client::Client, ntex::error::Error<client::MqttClientError<codec::ConnectAck>>> {
    Pipeline::new(SharedCfg::default(), client::MqttConnector::new())
        .call(connect)
        .await
}

/// Connects a client named `user` to `addr`, panicking if the handshake fails.
async fn connect_client(addr: SocketAddr) -> client::Client {
    try_connect_client(client::Connect::new(addr).client_id("user"))
        .await
        .unwrap()
}

/// Opens a raw v3 connection and sends `CONNECT` without waiting for `CONNACK`.
async fn connect_raw(srv: &server::TestServer) -> (ntex::io::Io, codec::Codec) {
    let io = srv.connect().await.unwrap();
    let codec = codec::Codec::default();
    let pkt = codec::Connect::default().client_id("user");
    io.send(Encoded::Packet(pkt.into()), &codec).await.unwrap();
    (io, codec)
}

/// Sends a raw v3 `CONNECT` and consumes the first server response, expecting it to exist.
async fn handshake(srv: &server::TestServer) -> (ntex::io::Io, codec::Codec) {
    let (io, codec) = connect_raw(srv).await;
    io.recv(&codec).await.unwrap().unwrap();
    (io, codec)
}

/// Polls `f` every ten milliseconds and panics if it does not become true within three seconds.
async fn wait_until(mut f: impl FnMut() -> bool) {
    for _ in 0..300 {
        if f() {
            return;
        }
        sleep(Millis(10)).await;
    }
    panic!("condition is not met in time");
}

/// STATEMENT: QoS 1 publishing succeeds for a valid topic and the client rejects a wildcard topic.
///
/// HOW:
/// - Start a v3 server and client, then publish to `test` and `#`.
/// - Assert the valid publish succeeds and the wildcard publish fails to encode.
/// - Assert the sink is still open and the server handled only the valid publish.
#[ntex::test]
async fn test_simple() -> std::io::Result<()> {
    let topics = Arc::new(Mutex::new(Vec::new()));
    let topics2 = topics.clone();
    let srv = server::test_server(async move |_| {
        let topics = topics2.clone();
        MqttServer::new(async move |p: Publish| {
            topics.lock().unwrap().push(p.publish_topic().to_string());
            Ok::<_, ()>(())
        })
        .build(connect)
    });

    // connect to server
    let client = connect_client(srv.addr()).await;

    let sink = client.sink();

    ntex::rt::spawn(client.start_default());

    let res = sink
        .publish(ByteString::from_static("test"))
        .send_at_least_once(Bytes::new())
        .await;
    assert!(res.is_ok());

    let res = sink
        .publish(ByteString::from_static("#"))
        .send_at_least_once(Bytes::new())
        .await;
    assert_eq!(
        res,
        Err(v3::error::SendPacketError::Encode(
            v3::error::EncodeError::MalformedPacket
        ))
    );
    assert!(sink.is_open());
    assert_eq!(*topics.lock().unwrap(), ["test"]);

    sink.close();
    Ok(())
}

/// STATEMENT: Streamed publishes preserve payload ordering and combine chunks below the configured minimum.
///
/// HOW:
/// - Set the minimum chunk size to four bytes and send three streamed payloads plus one buffered payload.
/// - Assert all valid sends succeed, a wildcard-topic stream fails, and the server receives the expected five chunks.
#[ntex::test]
async fn test_simple_streaming() -> std::io::Result<()> {
    let chunks = Arc::new(Mutex::new(Vec::new()));
    let chunks2 = chunks.clone();

    let srv = server::TestServerBuilder::new(async move |_| {
        let chunks = chunks2.clone();
        MqttServer::new(async move |p: Publish| {
            let chunks = chunks.clone();
            while let Ok(Some(chunk)) = p.read().await {
                chunks.lock().unwrap().push(chunk);
            }
            Ok::<_, ()>(())
        })
        .build(connect)
    })
    .config(SharedCfg::new("MQTT").add(MqttServiceConfig::new().set_min_chunk_size(4)))
    .start();

    // connect to server
    let client = connect_client(srv.addr()).await;

    let sink = client.sink();

    ntex::rt::spawn(client.start_default());

    // pkt 1
    let (fut, payload) = sink
        .publish(ByteString::from_static("test"))
        .stream_at_least_once(10);

    ntex_rt::spawn(async move {
        payload.send(Bytes::from_static(b"1111")).await.unwrap();
        sleep(Millis(50)).await;
        payload.send(Bytes::from_static(b"111111")).await.unwrap();
    });

    let res = fut.await;
    assert!(res.is_ok());

    // pkt 2
    let (fut, payload) = sink
        .publish(ByteString::from_static("test"))
        .stream_at_least_once(5);

    ntex_rt::spawn(async move {
        payload.send(Bytes::from_static(b"22")).await.unwrap();
        sleep(Millis(50)).await;
        payload.send(Bytes::from_static(b"222")).await.unwrap();
    });

    let res = fut.await;
    assert!(res.is_ok());

    // pkt 3
    let (fut, payload) = sink
        .publish(ByteString::from_static("test"))
        .stream_at_least_once(2);
    ntex_rt::spawn(async move {
        payload.send(Bytes::from_static(b"33")).await.unwrap();
    });
    let res = fut.await;
    assert!(res.is_ok());

    // pkt 4
    let res = sink
        .publish(ByteString::from_static("test"))
        .send_at_least_once(Bytes::from_static(b"123"))
        .await;
    assert!(res.is_ok());

    let (fut, payload) = sink
        .publish(ByteString::from_static("#"))
        .stream_at_least_once(12);
    assert_eq!(
        fut.await,
        Err(v3::error::SendPacketError::Encode(
            v3::error::EncodeError::MalformedPacket
        ))
    );
    drop(payload);
    assert!(sink.is_open());

    sink.close();

    assert_eq!(
        &chunks.lock().unwrap()[..],
        vec![
            Bytes::from_static(b"1111"),
            Bytes::from_static(b"111111"),
            Bytes::from_static(b"22222"),
            Bytes::from_static(b"33"),
            Bytes::from_static(b"123"),
        ]
    );
    Ok(())
}

/// STATEMENT: A detached streaming payload retains its publish metadata and can be collected in full.
///
/// HOW:
/// - Take the payload from a QoS 1 `Publish` and verify its flags, topic, identifier, and sizes.
/// - Send ten bytes in two chunks and assert `read_all` collects all ten bytes and the publish succeeds.
#[ntex::test]
async fn test_simple_streaming2() {
    let chunks = Arc::new(Mutex::new(Vec::new()));
    let chunks2 = chunks.clone();

    let srv = server::TestServerBuilder::new(async move |_| {
        let chunks = chunks2.clone();
        MqttServer::new(async move |mut p: Publish| {
            let chunks = chunks.clone();
            let pl = p.take_payload();
            assert!(format!("{:?}", pl).contains("StreamingPayload"));
            assert!(!p.dup());
            assert!(!p.retain());
            assert_eq!(p.id(), Some(pid(1)));
            assert_eq!(p.qos(), QoS::AtLeastOnce);
            assert_eq!(p.topic().path(), "test");
            assert_eq!(p.topic_mut().path(), "test");
            assert_eq!(p.publish_topic(), "test");
            assert_eq!(p.packet_size(), 18);
            assert_eq!(p.payload_size(), 10);
            let chunk = pl.read_all().await.unwrap();
            chunks.lock().unwrap().push(chunk);
            Ok::<_, ()>(())
        })
        .build(connect)
    })
    .config(SharedCfg::new("MQTT").add(MqttServiceConfig::new().set_min_chunk_size(4)))
    .start();

    // connect to server
    let client = connect_client(srv.addr()).await;

    let sink = client.sink();
    ntex::rt::spawn(client.start_default());

    // pkt 1
    let (fut, payload) = sink
        .publish(ByteString::from_static("test"))
        .stream_at_least_once(10);

    ntex_rt::spawn(async move {
        payload.send(Bytes::from_static(b"1111")).await.unwrap();
        sleep(Millis(50)).await;
        payload.send(Bytes::from_static(b"111111")).await.unwrap();
    });

    let res = fut.await;
    assert!(res.is_ok());

    assert_eq!(
        &chunks.lock().unwrap()[..],
        vec![Bytes::from_static(b"1111111111"),]
    );
}

/// STATEMENT: Closing a connection during a streamed publish fails the send after its first chunk.
///
/// HOW:
/// - Send four of ten declared bytes, then close the client sink.
/// - Assert the publish fails and the server has recorded only the first four-byte chunk.
#[ntex::test]
async fn test_disconnect_while_streaming() -> std::io::Result<()> {
    let chunks = Arc::new(Mutex::new(Vec::new()));
    let chunks2 = chunks.clone();

    let srv = server::TestServerBuilder::new(async move |_| {
        let chunks = chunks2.clone();
        MqttServer::new(async move |p: Publish| {
            let chunks = chunks.clone();
            loop {
                let res = p.read().await;
                chunks.lock().unwrap().push(res.clone());
                if res.is_err() {
                    break;
                }
            }
            Ok::<_, ()>(())
        })
        .build(connect)
    })
    .config(SharedCfg::new("MQTT").add(MqttServiceConfig::new().set_min_chunk_size(4)))
    .start();

    // connect to server
    let client = connect_client(srv.addr()).await;

    let sink = client.sink();
    ntex::rt::spawn(client.start_default());

    // pkt 1
    let (fut, payload) = sink
        .publish(ByteString::from_static("test"))
        .stream_at_least_once(10);

    ntex_rt::spawn(async move {
        payload.send(Bytes::from_static(b"1111")).await.unwrap();
        sleep(Millis(50)).await;
        sink.close();
    });
    let res = fut.await;
    assert!(res.is_err());
    sleep(Millis(150)).await;

    assert_eq!(
        &chunks.lock().unwrap()[..],
        vec![Ok(Some(Bytes::from_static(b"1111")))]
    );
    Ok(())
}

/// STATEMENT: A payload sender blocked by write backpressure fails when the peer disconnects.
///
/// HOW:
/// - Trigger a large server stream without reading it and wait until the sent-chunk count stops increasing.
/// - Assert the sender is still pending, drop the peer connection, and verify `SendPacketError::Disconnected`.
#[ntex::test]
async fn test_streaming_waiter_peer_gone() -> std::io::Result<()> {
    let sent = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let result = Arc::new(Mutex::new(None));
    let (sent2, result2) = (sent.clone(), result.clone());
    let srv = server::TestServerBuilder::new(async move |_| {
        let sent = sent2.clone();
        let result = result2.clone();
        MqttServer::new(async move |ses: &Session<St>| {
            let sink = ses.sink().clone();
            let sent = sent.clone();
            let result = result.clone();
            Ok::<_, Infallible>(fn_service(async move |_: Publish| {
                let sink = sink.clone();
                let sent = sent.clone();
                let result = result.clone();
                ntex::rt::spawn(async move {
                    let chunk = Bytes::from(vec![0u8; 65536]);
                    let stream = sink
                        .publish("test")
                        .stream_at_most_once(4000 * 65536)
                        .await
                        .unwrap();
                    let res = loop {
                        if let Err(e) = stream.send(chunk.clone()).await {
                            break e;
                        }
                        sent.fetch_add(1, Relaxed);
                        // let the dispatcher process write backpressure
                        sleep(Millis(1)).await;
                    };
                    *result.lock().unwrap() = Some(res);
                });
                Ok::<_, TestError>(())
            }))
        })
        .build(connect)
    })
    .config(SharedCfg::new("MQTT").add(MqttServiceConfig::new().set_max_size(0)))
    .start();

    let (io, codec) = handshake(&srv).await;

    // trigger server streaming PUBLISH, the payload is not read
    io.send(
        Encoded::Publish(
            codec::Publish {
                qos: codec::QoS::AtMostOnce,
                packet_id: None,
                ..pkt_publish()
            },
            None,
        ),
        &codec,
    )
    .await
    .unwrap();

    // wait for write backpressure
    let mut last = usize::MAX;
    for _ in 0..50 {
        sleep(Millis(200)).await;
        let n = sent.load(Relaxed);
        if n > 0 && n == last {
            break;
        }
        last = n;
    }
    assert_eq!(sent.load(Relaxed), last);
    assert!(result.lock().unwrap().is_none());

    drop(io);
    let mut res = None;
    for _ in 0..50 {
        sleep(Millis(100)).await;
        res = result.lock().unwrap().take();
        if res.is_some() {
            break;
        }
    }
    assert_eq!(res, Some(v3::error::SendPacketError::Disconnected));
    Ok(())
}

/// Connects a client and checks that the server refuses it with `reason` and no session.
async fn assert_refused(srv: &server::TestServer, reason: codec::ConnectAckReason) {
    let err = try_connect_client(client::Connect::new(srv.addr()).client_id("user"))
        .await
        .err()
        .unwrap();
    let client::MqttClientError::Ack(ack) = &*err else {
        panic!("{reason:?}: unexpected error {err:?}");
    };
    assert_eq!(
        *ack,
        codec::ConnectAck {
            session_present: false,
            return_code: reason,
        }
    );
}

/// STATEMENT: Server handshake rejection helpers refuse the client with the matching reason.
///
/// HOW:
/// - Reject separate connections for bad credentials, an invalid identifier, missing authorization, and service unavailability.
/// - Require each connection to fail with a `CONNACK` that has the expected reason code and no session.
#[ntex::test]
async fn test_connect_fail() -> std::io::Result<()> {
    // bad user name or password
    let srv = server::test_server(async |_| {
        MqttServer::new(async |_| Ok::<_, ()>(()))
            .build(async |conn: Connect| Ok::<_, ()>(conn.bad_username_or_pwd::<St>()))
    });
    assert_refused(&srv, codec::ConnectAckReason::BadUserNameOrPassword).await;

    // identifier rejected
    let srv = server::test_server(async |_| {
        MqttServer::new(async |_| Ok::<_, TestError>(()))
            .build(async |conn: Connect| Ok::<_, ()>(conn.identifier_rejected::<St>()))
    });
    assert_refused(&srv, codec::ConnectAckReason::IdentifierRejected).await;

    // not authorized
    let srv = server::test_server(async |_| {
        MqttServer::new(async |_| Ok::<_, ()>(()))
            .build(async |conn: Connect| Ok::<_, ()>(conn.not_authorized::<St>()))
    });
    assert_refused(&srv, codec::ConnectAckReason::NotAuthorized).await;

    // service unavailable
    let srv = server::test_server(async |_| {
        MqttServer::new(async |_| Ok::<_, ()>(()))
            .build(async |conn: Connect| Ok::<_, ()>(conn.service_unavailable::<St>()))
    });
    assert_refused(&srv, codec::ConnectAckReason::ServiceUnavailable).await;

    Ok(())
}

/// STATEMENT: The server completes the incoming QoS 2 acknowledgement exchange through its protocol service.
///
/// HOW:
/// - Enable QoS 2, send a raw `PUBLISH`, and assert the matching `PUBREC`.
/// - Send `PUBREL`, assert the matching `PUBCOMP`, and verify the protocol service observed the release.
#[ntex::test]
async fn test_qos2() -> std::io::Result<()> {
    let release = Arc::new(AtomicBool::new(false));
    let release2 = release.clone();

    let srv = server::TestServerBuilder::new(async move |_| {
        let release = release2.clone();
        MqttServer::new(async |_| Ok::<_, ()>(()))
            .protocol(async move |msg| {
                if let ProtocolMessage::PublishRelease(msg) = msg {
                    release.store(true, Relaxed);
                    Ok::<_, ()>(msg.ack())
                } else {
                    Ok(msg.disconnect())
                }
            })
            .build(connect)
    })
    .config(SharedCfg::new("MQTT").add(MqttServiceConfig::new().set_max_qos(QoS::ExactlyOnce)))
    .start();

    let (io, codec) = handshake(&srv).await;

    let id = pid(1);
    io.send(
        Encoded::Publish(
            codec::Publish {
                qos: codec::QoS::ExactlyOnce,
                packet_id: Some(id),
                ..pkt_publish()
            },
            None,
        ),
        &codec,
    )
    .await
    .unwrap();

    let result = io.recv(&codec).await.unwrap().unwrap();
    assert_eq!(
        result,
        Decoded::Packet(Packet::PublishReceived { packet_id: id }, 2)
    );

    io.send(
        Encoded::Packet(Packet::PublishRelease { packet_id: id }),
        &codec,
    )
    .await
    .unwrap();
    let result = io.recv(&codec).await.unwrap().unwrap();
    assert_eq!(
        result,
        Decoded::Packet(Packet::PublishComplete { packet_id: id }, 2)
    );

    assert!(release.load(Relaxed));
    Ok(())
}

/// STATEMENT: A client QoS 2 publish can be explicitly released through the server protocol service.
///
/// HOW:
/// - Enable QoS 2 and start the client dispatcher.
/// - Send with `send_exactly_once`, await `release`, and assert the server handled `PublishRelease`.
#[ntex::test]
async fn test_qos2_client() -> std::io::Result<()> {
    let release = Arc::new(AtomicBool::new(false));
    let release2 = release.clone();

    let srv = server::TestServerBuilder::new(async move |_| {
        let release = release2.clone();
        MqttServer::new(async |_| Ok::<_, ()>(()))
            .protocol(async move |msg| match msg {
                ProtocolMessage::PublishRelease(msg) => {
                    release.store(true, Relaxed);
                    Ok(msg.ack())
                }
                _ => Ok::<_, ()>(msg.disconnect()),
            })
            .build(connect)
    })
    .config(SharedCfg::new("MQTT").add(MqttServiceConfig::new().set_max_qos(QoS::ExactlyOnce)))
    .start();

    // connect to server
    let client = connect_client(srv.addr()).await;

    let sink = client.sink();
    ntex::rt::spawn(client.start_default());

    let received = sink
        .publish(ByteString::from_static("test"))
        .send_exactly_once(Bytes::new())
        .await
        .unwrap();
    received.release().await.unwrap();
    assert!(release.load(Relaxed));
    Ok(())
}

/// STATEMENT: The default server protocol service acknowledges repeated QoS 2 releases without closing the connection.
///
/// HOW:
/// - Enable QoS 2 and publish and release three messages through the client sink.
/// - Require every operation to succeed and assert the sink remains open.
#[ntex::test]
async fn test_qos2_default_protocol() -> std::io::Result<()> {
    let srv = server::TestServerBuilder::new(async |_| {
        MqttServer::new(async |_| Ok::<_, ()>(())).build(connect)
    })
    .config(SharedCfg::new("MQTT").add(MqttServiceConfig::new().set_max_qos(QoS::ExactlyOnce)))
    .start();

    let client = connect_client(srv.addr()).await;
    let sink = client.sink();
    ntex::rt::spawn(client.start_default());

    // default protocol service acknowledges PUBREL
    for _ in 0..3 {
        let received = sink
            .publish(ByteString::from_static("test"))
            .send_exactly_once(Bytes::new())
            .await
            .unwrap();
        received.release().await.unwrap();
    }
    assert!(sink.is_open());
    Ok(())
}

/// Extracts a control packet from decoded input, returning `None` for publish data.
fn decoded_packet(res: Decoded) -> Option<Packet> {
    if let Decoded::Packet(pkt, _) = res {
        Some(pkt)
    } else {
        None
    }
}

/// STATEMENT: Acknowledging a QoS 1 publish with a QoS 2 acknowledgement is a protocol violation.
///
/// HOW:
/// - Trigger a server QoS 1 publish and reply separately with `PUBREC` and `PUBCOMP`.
/// - Assert the connection closes, the reported violation expects `PUBACK`, and the pending publish fails as disconnected.
#[ntex::test]
async fn test_unexpected_ack_type() -> std::io::Result<()> {
    // QoS 1 PUBLISH acknowledged with PUBREC or PUBCOMP (MQTT 3.1.1, 4.3.2, 4.3.3)
    let id = pid(1);
    for ack in [
        Packet::PublishReceived { packet_id: id },
        Packet::PublishComplete { packet_id: id },
    ] {
        let error = Arc::new(Mutex::new(None));
        let result = Arc::new(Mutex::new(None));
        let (error2, result2) = (error.clone(), result.clone());
        let srv = server::test_server(async move |_| {
            let error = error2.clone();
            let result = result2.clone();
            MqttServer::new(async move |ses: &Session<St>| {
                let sink = ses.sink().clone();
                let result = result.clone();
                Ok::<_, Infallible>(fn_service(async move |_: Publish| {
                    let sink = sink.clone();
                    let result = result.clone();
                    ntex::rt::spawn(async move {
                        let res = sink.publish("test").send_at_least_once(Bytes::new()).await;
                        *result.lock().unwrap() = Some(res);
                    });
                    Ok::<_, TestError>(())
                }))
            })
            .control(async move |msg| {
                if let Control::Stop(Reason::Protocol(err)) = msg
                    && let MqttProtocolError::ProtocolViolation(e) = err.get_ref()
                {
                    *error.lock().unwrap() = Some(e.message());
                }
                Ok::<_, TestError>(None)
            })
            .build(connect)
        });

        let (io, codec) = handshake(&srv).await;

        // trigger server QoS 1 PUBLISH
        io.send(
            Encoded::Publish(
                codec::Publish {
                    qos: codec::QoS::AtMostOnce,
                    packet_id: None,
                    ..pkt_publish()
                },
                None,
            ),
            &codec,
        )
        .await
        .unwrap();
        let pkt = io.recv(&codec).await.unwrap().unwrap();
        assert!(
            matches!(pkt, Decoded::Publish(ref p, ..) if p.qos == codec::QoS::AtLeastOnce),
            "{pkt:?}"
        );

        // connection is closed
        io.send(Encoded::Packet(ack), &codec).await.unwrap();
        let _ = io.send(Encoded::Packet(Packet::PingRequest), &codec).await;
        let pkt = io.recv(&codec).await;
        assert!(matches!(pkt, Ok(None) | Err(_)), "{pkt:?}");
        assert_eq!(error.lock().unwrap().take(), Some("Expected PUBACK packet"));

        // publish fails instead of being acknowledged
        let mut res = None;
        for _ in 0..50 {
            res = result.lock().unwrap().take();
            if res.is_some() {
                break;
            }
            sleep(Millis(10)).await;
        }
        assert_eq!(res, Some(Err(v3::error::SendPacketError::Disconnected)));
    }
    Ok(())
}

/// STATEMENT: Concurrent QoS 2 publishes can both be released after both receipts arrive.
///
/// HOW:
/// - Trigger two server publishes and send both `PUBREC` packets before either release completes.
/// - Assert both matching `PUBREL` packets arrive, send their `PUBCOMP` packets, and verify both releases succeed.
#[ntex::test]
async fn test_qos2_release_multiple() -> std::io::Result<()> {
    let result = Arc::new(Mutex::new(None));
    let result2 = result.clone();
    let srv = server::test_server(async move |_| {
        let result = result2.clone();
        MqttServer::new(async move |ses: &Session<St>| {
            let sink = ses.sink().clone();
            let result = result.clone();
            Ok::<_, Infallible>(fn_service(async move |_: Publish| {
                let sink = sink.clone();
                let result = result.clone();
                ntex::rt::spawn(async move {
                    // both PUBREC packets are received before release
                    let (r1, r2) = ntex::util::join(
                        sink.publish("a").send_exactly_once(Bytes::new()),
                        sink.publish("b").send_exactly_once(Bytes::new()),
                    )
                    .await;
                    let res = ntex::util::join(r1.unwrap().release(), r2.unwrap().release()).await;
                    *result.lock().unwrap() = Some(res);
                });
                Ok::<_, TestError>(())
            }))
        })
        .build(connect)
    });

    let (io, codec) = handshake(&srv).await;

    // trigger server QoS 2 PUBLISH packets
    io.send(
        Encoded::Publish(
            codec::Publish {
                qos: codec::QoS::AtMostOnce,
                packet_id: None,
                ..pkt_publish()
            },
            None,
        ),
        &codec,
    )
    .await
    .unwrap();
    for id in [1, 2] {
        let pkt = io.recv(&codec).await.unwrap().unwrap();
        assert!(
            matches!(pkt, Decoded::Publish(ref p, ..) if p.packet_id == NonZeroU16::new(id)),
            "{pkt:?}"
        );
    }
    for id in [1, 2] {
        let packet_id = pid(id);
        io.send(
            Encoded::Packet(Packet::PublishReceived { packet_id }),
            &codec,
        )
        .await
        .unwrap();
    }

    // PUBREL is sent for each PUBLISH
    for id in [1, 2] {
        let pkt = ntex::time::timeout(Millis(1000), io.recv(&codec)).await;
        assert!(
            matches!(pkt, Ok(Ok(Some(Decoded::Packet(Packet::PublishRelease { packet_id }, _))))
                     if packet_id.get() == id),
            "{pkt:?}"
        );
    }
    for id in [1, 2] {
        let packet_id = pid(id);
        io.send(
            Encoded::Packet(Packet::PublishComplete { packet_id }),
            &codec,
        )
        .await
        .unwrap();
    }

    let mut res = None;
    for _ in 0..50 {
        res = result.lock().unwrap().take();
        if res.is_some() {
            break;
        }
        sleep(Millis(10)).await;
    }
    assert_eq!(res, Some((Ok(()), Ok(()))));
    Ok(())
}

/// Starts a server that publishes QoS 2 data for each incoming publish and shares its eventual release success.
fn qos2_publisher() -> (server::TestServer, Arc<Mutex<Option<bool>>>) {
    let released = Arc::new(Mutex::new(None));
    let released2 = released.clone();

    let srv = server::test_server(async move |_| {
        let released = released2.clone();
        MqttServer::new(async move |con: &Session<St>| {
            let sink = con.sink().clone();
            let released = released.clone();
            Ok::<_, Infallible>(fn_service(async move |_: Publish| {
                let sink = sink.clone();
                let released = released.clone();
                ntex::rt::spawn(async move {
                    let res = match sink
                        .publish(ByteString::from_static("test/qos2"))
                        .send_exactly_once(Bytes::from_static(b"data"))
                        .await
                    {
                        Ok(rec) => rec.release().await.is_ok(),
                        Err(_) => false,
                    };
                    *released.lock().unwrap() = Some(res);
                });
                Ok::<_, TestError>(())
            }))
        })
        .build(connect)
    });
    (srv, released)
}

/// Polls a shared release result up to 200 times at ten-millisecond intervals, returning `None` on timeout.
async fn wait_released(released: &Mutex<Option<bool>>) -> Option<bool> {
    for _ in 0..200 {
        if let Some(res) = *released.lock().unwrap() {
            return Some(res);
        }
        sleep(Millis(10)).await;
    }
    None
}

/// STATEMENT: Both client routing and protocol-message handlers can complete incoming QoS 2 publishes.
///
/// HOW:
/// - Trigger a server QoS 2 publish with a routed client handler, then repeat with a protocol-message handler.
/// - In both cases assert the payload and QoS, successful server release, and an open client sink.
#[ntex::test]
async fn test_qos2_server_to_client() -> std::io::Result<()> {
    // publish is handled by client router
    let (srv, released) = qos2_publisher();
    let client = connect_client(srv.addr()).await;
    let sink = client.sink();
    let received = Rc::new(RefCell::new(Vec::new()));
    let received2 = received.clone();
    ntex::rt::spawn(
        client
            .resource(
                "test/qos2",
                fn_service(move |p: Publish| {
                    let received = received2.clone();
                    async move {
                        let payload = p.read_all().await.unwrap();
                        received.borrow_mut().push((p.qos(), payload));
                        Ok::<_, TestError>(())
                    }
                }),
            )
            .start_default(),
    );

    sink.publish(ByteString::from_static("trigger"))
        .send_at_most_once(Bytes::new())
        .await
        .unwrap();
    assert_eq!(wait_released(&released).await, Some(true));
    assert_eq!(
        *received.borrow(),
        vec![(QoS::ExactlyOnce, Bytes::from_static(b"data"))]
    );
    assert!(sink.is_open());

    // publish is handled by client protocol service
    let (srv, released) = qos2_publisher();
    let client = connect_client(srv.addr()).await;
    let sink = client.sink();
    let received = Rc::new(RefCell::new(Vec::new()));
    let received2 = received.clone();
    ntex::rt::spawn(
        client.start(fn_service(move |msg: client::ProtocolMessage| {
            let received = received2.clone();
            async move {
                Ok::<_, TestError>(match msg {
                    client::ProtocolMessage::Publish(p) => {
                        let payload = p.read_all().await.unwrap();
                        received.borrow_mut().push((p.packet().qos, payload));
                        p.ack()
                    }
                    client::ProtocolMessage::PublishRelease(msg) => msg.ack(),
                    client::ProtocolMessage::Ping(msg) => msg.ack(),
                })
            }
        })),
    );

    sink.publish(ByteString::from_static("trigger"))
        .send_at_most_once(Bytes::new())
        .await
        .unwrap();
    assert_eq!(wait_released(&released).await, Some(true));
    assert_eq!(
        *received.borrow(),
        vec![(QoS::ExactlyOnce, Bytes::from_static(b"data"))]
    );
    assert!(sink.is_open());

    Ok(())
}

/// STATEMENT: QoS 2 redelivery is acknowledged repeatedly but delivered to the client resource only once.
///
/// HOW:
/// - Have a raw server send one publish followed by two duplicates with the same identifier, then `PUBREL`.
/// - Assert three `PUBREC` replies and one `PUBCOMP`, a single resource invocation, and an open sink.
#[ntex::test]
async fn test_qos2_redelivery_to_client() -> std::io::Result<()> {
    // raw server re-sends QoS 2 PUBLISH with DUP flag before PUBREL
    let completed = Arc::new(Mutex::new(None));
    let completed2 = completed.clone();
    let srv = server::test_server(async move |_| {
        let completed = completed2.clone();
        fn_service(async move |io: ntex::io::Io| {
            let codec = codec::Codec::default();
            let _ = io.recv(&codec).await;
            let ack = codec::ConnectAck {
                session_present: false,
                return_code: codec::ConnectAckReason::ConnectionAccepted,
            };
            io.send(Encoded::Packet(Packet::ConnectAck(ack)), &codec)
                .await
                .unwrap();

            let packet_id = pid(1);
            let mut responses = Vec::new();
            for dup in [false, true, true] {
                let pkt = codec::Publish {
                    dup,
                    qos: QoS::ExactlyOnce,
                    topic: ByteString::from_static("test/qos2"),
                    packet_id: Some(packet_id),
                    payload_size: 4,
                    ..pkt_publish()
                };
                io.send(
                    Encoded::Publish(pkt, Some(Bytes::from_static(b"data"))),
                    &codec,
                )
                .await
                .unwrap();
                responses.push(
                    io.recv(&codec)
                        .await
                        .ok()
                        .flatten()
                        .and_then(decoded_packet),
                );
            }
            io.send(
                Encoded::Packet(Packet::PublishRelease { packet_id }),
                &codec,
            )
            .await
            .unwrap();
            responses.push(
                io.recv(&codec)
                    .await
                    .ok()
                    .flatten()
                    .and_then(decoded_packet),
            );
            *completed.lock().unwrap() = Some(responses);
            let _ = io.recv(&codec).await;
            Ok::<_, ()>(())
        })
    });

    let client = connect_client(srv.addr()).await;
    let sink = client.sink();
    let received = Rc::new(RefCell::new(0));
    let received2 = received.clone();
    ntex::rt::spawn(
        client
            .resource(
                "test/qos2",
                fn_service(move |_: Publish| {
                    *received2.borrow_mut() += 1;
                    async { Ok::<_, TestError>(()) }
                }),
            )
            .start_default(),
    );

    let mut responses = None;
    for _ in 0..200 {
        responses = completed.lock().unwrap().take();
        if responses.is_some() {
            break;
        }
        sleep(Millis(10)).await;
    }
    let packet_id = pid(1);
    let pubrec = Some(Packet::PublishReceived { packet_id });
    assert_eq!(
        responses.unwrap(),
        vec![
            pubrec.clone(),
            pubrec.clone(),
            pubrec,
            Some(Packet::PublishComplete { packet_id })
        ]
    );
    assert_eq!(*received.borrow(), 1);
    assert!(sink.is_open());
    Ok(())
}

/// STATEMENT: The server protocol service acknowledges a ping request with a ping response.
///
/// HOW:
/// - Complete a raw handshake and send `PINGREQ`.
/// - Assert `PINGRESP` is received and the custom ping handler ran.
#[ntex::test]
async fn test_ping() -> std::io::Result<()> {
    let ping = Arc::new(AtomicBool::new(false));
    let ping2 = ping.clone();

    let srv = server::test_server(async move |_| {
        let ping = ping2.clone();
        MqttServer::new(async |_| Ok::<_, TestError>(()))
            .protocol(async move |msg| {
                if let ProtocolMessage::Ping(msg) = msg {
                    ping.store(true, Relaxed);
                    Ok::<_, TestError>(msg.ack())
                } else {
                    Ok(msg.disconnect())
                }
            })
            .build(connect)
    });

    let (io, codec) = handshake(&srv).await;

    io.send(Encoded::Packet(codec::Packet::PingRequest), &codec)
        .await
        .unwrap();
    let pkt = io.recv(&codec).await.unwrap().unwrap();
    assert_eq!(pkt, Decoded::Packet(Packet::PingResponse, 0));
    assert!(ping.load(Relaxed));

    Ok(())
}

/// STATEMENT: A client keeps sending keep-alive pings while the server acknowledges them.
///
/// HOW:
/// - Connect with a one-second keep-alive interval and count server ping-handler calls.
/// - After 3.5 seconds, assert at least three pings and an open client sink.
#[ntex::test]
async fn test_client_keepalive() -> std::io::Result<()> {
    let pings = Arc::new(Mutex::new(0));
    let pings2 = pings.clone();

    let srv = server::test_server(async move |_| {
        let pings = pings2.clone();
        MqttServer::new(async |_| Ok::<_, TestError>(()))
            .protocol(async move |msg| {
                if let ProtocolMessage::Ping(msg) = msg {
                    *pings.lock().unwrap() += 1;
                    Ok::<_, TestError>(msg.ack())
                } else {
                    Ok(msg.disconnect())
                }
            })
            .build(connect)
    });

    let client = try_connect_client(
        client::Connect::new(srv.addr())
            .client_id("user")
            .keep_alive(Seconds(1)),
    )
    .await
    .unwrap();
    let sink = client.sink();
    ntex::rt::spawn(client.start_default());

    // PINGRESP is received, the client keeps pinging
    sleep(Duration::from_millis(3500)).await;
    assert!(sink.is_open());
    assert!(*pings.lock().unwrap() >= 3);

    Ok(())
}

/// STATEMENT: A ping response does not wait for a running subscribe handler, subscriptions
/// are still handled one at a time.
///
/// HOW:
/// - Send two subscriptions and a ping, the subscribe handler waits until the ping is handled.
/// - Assert the ping response arrives before both acknowledgments, and the second
///   subscription starts after the first one is done.
#[ntex::test]
async fn test_ping_during_subscribe() {
    let log = Arc::new(Mutex::new(Vec::new()));
    let log2 = log.clone();

    let srv = server::test_server(async move |_| {
        let log = log2.clone();
        MqttServer::new(async |_| Ok::<_, TestError>(()))
            .protocol(async move |msg| match msg {
                ProtocolMessage::Ping(msg) => {
                    log.lock().unwrap().push("ping");
                    Ok(msg.ack())
                }
                ProtocolMessage::Subscribe(msg) => {
                    log.lock().unwrap().push("subscribe");
                    while !log.lock().unwrap().contains(&"ping") {
                        sleep(Millis(10)).await;
                    }
                    log.lock().unwrap().push("done");
                    Ok::<_, TestError>(msg.ack())
                }
                _ => Ok(msg.disconnect()),
            })
            .build(connect)
    });

    let (io, codec) = handshake(&srv).await;
    for id in [1, 2] {
        io.encode(
            Encoded::Packet(Packet::Subscribe {
                packet_id: pid(id),
                topic_filters: vec![(ByteString::from_static("a"), QoS::AtLeastOnce)],
            }),
            &codec,
        )
        .unwrap();
    }
    io.encode(Encoded::Packet(Packet::PingRequest), &codec)
        .unwrap();

    assert_eq!(
        recv_pkt(&io, &codec).await,
        Decoded::Packet(Packet::PingResponse, 0)
    );
    for id in [1, 2] {
        assert!(matches!(
            recv_pkt(&io, &codec).await,
            Decoded::Packet(Packet::SubscribeAck { packet_id, .. }, _) if packet_id == pid(id)
        ));
    }
    assert_eq!(
        *log.lock().unwrap(),
        ["subscribe", "ping", "done", "subscribe", "done"]
    );
}

/// Builds an empty QoS 1 publish for `topic` with the supplied packet identifier.
fn qos1_publish(topic: &'static str, id: u16) -> Encoded {
    Encoded::Publish(
        codec::Publish {
            topic: ByteString::from_static(topic),
            packet_id: NonZeroU16::new(id),
            ..pkt_publish()
        },
        None,
    )
}

/// Receives one decoded item within two seconds, panicking on timeout, closure, or a receive error.
async fn recv_pkt(io: &ntex::io::Io, codec: &codec::Codec) -> Decoded {
    ntex::time::timeout(Millis(2000), io.recv(codec))
        .await
        .expect("packet is not received")
        .unwrap()
        .unwrap()
}

/// STATEMENT: The server receive limit delays publishes without blocking acknowledgements or pings.
///
/// HOW:
/// - Set `max_receive` to one and send two publishes whose handlers await acknowledgement of server echo publishes.
/// - Assert a ping is answered while the first handler waits, then acknowledge each echo and verify both original publish acknowledgements.
#[ntex::test]
async fn test_max_receive_publish_only() -> std::io::Result<()> {
    // publish handler waits for the ack of its own publish, the limit
    // of in-flight publishes must not block acks and pings
    let srv = server::TestServerBuilder::new(async |_| {
        MqttServer::new(async |ses: &Session<St>| {
            let sink = ses.sink().clone();
            Ok::<_, Infallible>(fn_service(async move |_: Publish| {
                sink.publish("echo")
                    .send_at_least_once(Bytes::new())
                    .await
                    .unwrap();
                Ok::<_, TestError>(())
            }))
        })
        .build(connect)
    })
    .config(SharedCfg::new("MQTT").add(MqttServiceConfig::new().set_max_receive(1)))
    .start();

    let (io, codec) = connect_raw(&srv).await;
    recv_pkt(&io, &codec).await;

    io.send(qos1_publish("test", 1), &codec).await.unwrap();
    io.send(qos1_publish("test", 2), &codec).await.unwrap();
    let Decoded::Publish(pkt, ..) = recv_pkt(&io, &codec).await else {
        panic!()
    };
    let echo1 = pkt.packet_id.unwrap();

    // ping is processed while the limit is reached, the second publish waits
    io.send(Encoded::Packet(Packet::PingRequest), &codec)
        .await
        .unwrap();
    assert_eq!(
        recv_pkt(&io, &codec).await,
        Decoded::Packet(Packet::PingResponse, 0)
    );

    io.send(
        Encoded::Packet(Packet::PublishAck { packet_id: echo1 }),
        &codec,
    )
    .await
    .unwrap();
    let id = pid(1);
    assert_eq!(
        recv_pkt(&io, &codec).await,
        Decoded::Packet(Packet::PublishAck { packet_id: id }, 2)
    );
    let Decoded::Publish(pkt, ..) = recv_pkt(&io, &codec).await else {
        panic!()
    };
    let echo2 = pkt.packet_id.unwrap();

    io.send(
        Encoded::Packet(Packet::PublishAck { packet_id: echo2 }),
        &codec,
    )
    .await
    .unwrap();
    let id = pid(2);
    assert_eq!(
        recv_pkt(&io, &codec).await,
        Decoded::Packet(Packet::PublishAck { packet_id: id }, 2)
    );

    Ok(())
}

/// STATEMENT: Publishes queued by the receive limit reach the handler before a following disconnect.
///
/// HOW:
/// - Set `max_receive` to one, delay each publish handler, and send two publishes followed by `DISCONNECT`.
/// - Record the publish identifiers and the disconnect, and assert they are handled in arrival order.
#[ntex::test]
async fn test_max_receive_disconnect_order() -> std::io::Result<()> {
    // publishes that wait for a slot are passed to the handler before
    // DISCONNECT is processed, as without the limit
    let handled = Arc::new(Mutex::new(Vec::new()));
    let handled2 = handled.clone();
    let srv = server::TestServerBuilder::new(async move |_| {
        let handled = handled2.clone();
        let handled3 = handled2.clone();
        MqttServer::new(async move |_: &Session<St>| {
            let handled = handled.clone();
            Ok::<_, Infallible>(fn_service(async move |p: Publish| {
                handled.lock().unwrap().push(p.id().unwrap().get());
                sleep(Millis(50)).await;
                Ok::<_, TestError>(())
            }))
        })
        .protocol(async move |msg: ProtocolMessage| {
            if let ProtocolMessage::Disconnect(_) = msg {
                handled3.lock().unwrap().push(0);
            }
            Ok::<_, TestError>(msg.ack())
        })
        .build(connect)
    })
    .config(SharedCfg::new("MQTT").add(MqttServiceConfig::new().set_max_receive(1)))
    .start();

    let (io, codec) = connect_raw(&srv).await;
    recv_pkt(&io, &codec).await;

    io.send(qos1_publish("test", 1), &codec).await.unwrap();
    io.send(qos1_publish("test", 2), &codec).await.unwrap();
    io.send(Encoded::Packet(Packet::Disconnect), &codec)
        .await
        .unwrap();
    for _ in 0..50 {
        if handled.lock().unwrap().len() == 3 {
            break;
        }
        sleep(Millis(10)).await;
    }
    assert_eq!(*handled.lock().unwrap(), [1, 2, 0]);

    Ok(())
}

/// STATEMENT: The client receive limit counts publishes only, a handler can await the acknowledgement of its own publish.
///
/// HOW:
/// - Test `max_receive` values one and zero.
/// - Trigger a server publish, verify its full payload in the client handler, and publish an echo from that handler.
/// - Assert the server publish completes successfully in both configurations.
#[ntex::test]
async fn test_client_max_receive_publish_only() -> std::io::Result<()> {
    // client publish handler waits for the ack of its own publish
    for max_receive in [1, 0] {
        let result = Arc::new(Mutex::new(None));
        let result2 = result.clone();
        let srv = server::test_server(async move |_| {
            let result = result2.clone();
            MqttServer::new(async move |ses: &Session<St>| {
                let sink = ses.sink().clone();
                let result = result.clone();
                Ok::<_, Infallible>(fn_service(async move |p: Publish| {
                    if p.topic().path() == "trigger" {
                        let sink = sink.clone();
                        let result = result.clone();
                        ntex::rt::spawn(async move {
                            let res = sink
                                .publish("test")
                                .send_at_least_once(Bytes::from_static(b"0123456789abcdef"))
                                .await;
                            *result.lock().unwrap() = Some(res.is_ok());
                        });
                    }
                    Ok::<_, TestError>(())
                }))
            })
            .build(connect)
        });

        let client = Pipeline::new(
            SharedCfg::new("MQTT")
                .add(MqttServiceConfig::new().set_max_receive(max_receive))
                .build(),
            client::MqttConnector::new(),
        )
        .call(client::Connect::new(srv.addr()).client_id("user"))
        .await
        .unwrap();
        let sink = client.sink();
        let sink2 = sink.clone();
        ntex::rt::spawn(
            client
                .resource(
                    "test",
                    fn_service(move |p: Publish| {
                        let sink = sink2.clone();
                        async move {
                            assert_eq!(&p.read_all().await.unwrap()[..], b"0123456789abcdef");
                            sink.publish("echo")
                                .send_at_least_once(Bytes::new())
                                .await
                                .unwrap();
                            Ok::<_, TestError>(())
                        }
                    }),
                )
                .start_default(),
        );

        sink.publish("trigger")
            .send_at_most_once(Bytes::new())
            .await
            .unwrap();
        for _ in 0..100 {
            if result.lock().unwrap().is_some() {
                break;
            }
            sleep(Millis(10)).await;
        }
        assert_eq!(
            result.lock().unwrap().take(),
            Some(true),
            "max_receive {max_receive}"
        );
        sink.close();
    }

    Ok(())
}

/// STATEMENT: A second connect packet or a client ping response closes the server connection with a protocol violation.
///
/// HOW:
/// - After a valid raw handshake, send either another `CONNECT` or `PINGRESP`.
/// - Assert the connection closes and the control service records the expected violation message for each packet.
#[ntex::test]
async fn test_unexpected_packet() -> std::io::Result<()> {
    let connect_pkt = || {
        Encoded::Packet(Packet::Connect(
            codec::Connect::default().client_id("user").into(),
        ))
    };
    for (pkt, message) in [
        // a second CONNECT is a protocol violation [MQTT-3.1.0-2]
        (
            connect_pkt(),
            "[MQTT-3.1.0-2] Second CONNECT packet is received",
        ),
        (
            Encoded::Packet(Packet::PingResponse),
            "Packet of the type is not expected from client",
        ),
    ] {
        let error = Arc::new(Mutex::new(None));
        let error2 = error.clone();
        let srv = server::test_server(async move |_| {
            let error = error2.clone();
            MqttServer::new(async |_| Ok::<_, TestError>(()))
                .control(async move |msg| {
                    if let Control::Stop(Reason::Protocol(err)) = msg
                        && let MqttProtocolError::ProtocolViolation(e) = err.get_ref()
                    {
                        *error.lock().unwrap() = Some(e.message());
                    }
                    Ok::<_, TestError>(None)
                })
                .build(connect)
        });

        let io = srv.connect().await.unwrap();
        let codec = codec::Codec::default();
        io.send(connect_pkt(), &codec).await.unwrap();
        io.recv(&codec).await.unwrap().unwrap();

        // control service is called with the protocol error, connection is closed
        io.send(pkt, &codec).await.unwrap();
        let _ = io.send(Encoded::Packet(Packet::PingRequest), &codec).await;
        let result = io.recv(&codec).await;
        assert!(matches!(result, Ok(None) | Err(_)), "{result:?}");

        let err = error.lock().unwrap().take();
        assert!(err == Some(message), "{err:?}");
    }
    Ok(())
}

/// STATEMENT: Publish acknowledgements preserve arrival order without delaying subscription and ping responses.
///
/// HOW:
/// - Send two publishes around a subscription and ping, with the first publish handler completing last.
/// - Assert `SUBACK` and `PINGRESP` arrive first, followed by the two `PUBACK` packets in publish order.
#[ntex::test]
async fn test_ack_order() -> std::io::Result<()> {
    let srv = server::test_server(async move |_| {
        MqttServer::new(async |p: Publish| {
            // the first publish completes last
            let delay = if p.id() == NonZeroU16::new(1) { 200 } else { 50 };
            sleep(Duration::from_millis(delay)).await;
            Ok::<_, ()>(())
        })
        .protocol(async move |msg| {
            if let ProtocolMessage::Ping(msg) = msg {
                Ok(msg.ack())
            } else if let ProtocolMessage::Subscribe(mut msg) = msg {
                for mut sub in &mut msg {
                    assert_eq!(sub.qos(), codec::QoS::AtLeastOnce);
                    sub.topic();
                    sub.subscribe(codec::QoS::AtLeastOnce);
                }
                Ok::<_, ()>(msg.ack())
            } else {
                Ok(msg.disconnect())
            }
        })
        .build(connect)
    });

    let (io, codec) = handshake(&srv).await;

    io.send(Encoded::Publish(pkt_publish(), None), &codec)
        .await
        .unwrap();
    io.send(
        Encoded::Packet(Packet::Subscribe {
            packet_id: pid(2),
            topic_filters: vec![(ByteString::from("topic1"), codec::QoS::AtLeastOnce)],
        }),
        &codec,
    )
    .await
    .unwrap();
    io.send(Encoded::Packet(Packet::PingRequest), &codec)
        .await
        .unwrap();
    io.send(
        Encoded::Publish(
            codec::Publish {
                packet_id: Some(pid(3)),
                ..pkt_publish()
            },
            None,
        ),
        &codec,
    )
    .await
    .unwrap();

    // subscribe and ping responses do not wait for publish acks
    let pkt = io.recv(&codec).await.unwrap().unwrap();
    assert_eq!(
        pkt,
        Decoded::Packet(
            Packet::SubscribeAck {
                packet_id: pid(2),
                status: vec![codec::SubscribeReturnCode::Success(codec::QoS::AtLeastOnce)],
            },
            3
        )
    );

    let pkt = io.recv(&codec).await.unwrap().unwrap();
    assert_eq!(pkt, Decoded::Packet(Packet::PingResponse, 0));

    // publish acks keep the order of publish packets
    let pkt = io.recv(&codec).await.unwrap().unwrap();
    assert_eq!(
        pkt,
        Decoded::Packet(Packet::PublishAck { packet_id: pid(1) }, 2)
    );

    let pkt = io.recv(&codec).await.unwrap().unwrap();
    assert_eq!(
        pkt,
        Decoded::Packet(Packet::PublishAck { packet_id: pid(3) }, 2)
    );

    Ok(())
}

/// STATEMENT: Concurrent client QoS 1 sends all complete through the acknowledgement queue.
///
/// HOW:
/// - Start a server whose publish handler waits briefly and submit three client sends together with `join_all`.
/// - Assert all three send results are successful.
#[ntex::test]
async fn test_ack_order_sink() -> std::io::Result<()> {
    let srv = server::test_server(async move |_| {
        MqttServer::new(async |_| {
            sleep(Duration::from_millis(100)).await;
            Ok::<_, ()>(())
        })
        .build(connect)
    });

    // connect to server
    let client = connect_client(srv.addr()).await;
    let sink = client.sink();

    ntex::rt::spawn(client.start_default());

    let topic = ByteString::from_static("test");
    let fut1 = sink
        .publish(topic.clone())
        .send_at_least_once(Bytes::from_static(b"pkt1"));
    let fut2 = sink
        .publish(topic.clone())
        .send_at_least_once(Bytes::from_static(b"pkt2"));
    let fut3 = sink
        .publish(topic.clone())
        .send_at_least_once(Bytes::from_static(b"pkt3"));

    let res = join_all(vec![fut1, fut2, fut3]).await;
    assert!(res[0].is_ok());
    assert!(res[1].is_ok());
    assert!(res[2].is_ok());

    Ok(())
}

/// STATEMENT: `force_close()` in a publish handler closes the connection without acknowledging the publish.
///
/// HOW:
/// - Close the server sink in the publish handler, which returns successfully 100 ms later.
/// - Send a QoS 1 publish and assert the handler ran, the send fails with `Disconnected`, and the client sink is closed.
#[ntex::test]
async fn test_disconnect() -> std::io::Result<()> {
    let handled = Arc::new(AtomicBool::new(false));
    let handled2 = handled.clone();
    let srv = server::test_server(async move |_| {
        let handled = handled2.clone();
        MqttServer::new(async move |con: &Session<St>| {
            let sink = con.sink().clone();
            let handled = handled.clone();
            Ok::<_, Infallible>(fn_service(async move |_: Publish| {
                handled.store(true, Relaxed);
                sink.force_close();
                sleep(Duration::from_millis(100)).await;
                Ok::<_, TestError>(())
            }))
        })
        .build(connect)
    });

    // connect to server
    let client = connect_client(srv.addr()).await;

    let sink = client.sink();

    ntex::rt::spawn(client.start_default());

    let res = sink
        .publish(ByteString::from_static("test"))
        .send_at_least_once(Bytes::new())
        .await;
    assert_eq!(res, Err(v3::error::SendPacketError::Disconnected));
    assert!(handled.load(Relaxed));
    assert!(!sink.is_open());

    Ok(())
}

/// STATEMENT: Closing the client sink delivers a disconnect message to the server protocol service.
///
/// HOW:
/// - Complete a client QoS 1 publish, then call `close` on its sink.
/// - Wait briefly and assert the server disconnect handler was invoked.
#[ntex::test]
async fn test_client_disconnect() -> std::io::Result<()> {
    let disconnect = Arc::new(AtomicBool::new(false));
    let disconnect2 = disconnect.clone();

    let srv = server::test_server(async move |_| {
        let disconnect = disconnect2.clone();

        MqttServer::new(async |_: &Session<St>| {
            Ok::<_, Infallible>(fn_service(async move |_: Publish| Ok::<_, ()>(())))
        })
        .protocol(async move |msg| {
            if let ProtocolMessage::Disconnect(msg) = msg {
                disconnect.store(true, Relaxed);
                Ok::<_, ()>(msg.ack())
            } else {
                Ok(msg.disconnect())
            }
        })
        .build(connect)
    });

    // connect to server
    let client = connect_client(srv.addr()).await;

    let sink = client.sink();

    ntex::rt::spawn(client.start_default());

    let res = sink
        .publish(ByteString::from_static("test"))
        .send_at_least_once(Bytes::new())
        .await;
    assert!(res.is_ok());
    sink.close();
    sleep(Millis(50)).await;
    assert!(disconnect.load(Relaxed));

    Ok(())
}

/// STATEMENT: Buffered publish and disconnect packets both reach their server handlers.
///
/// HOW:
/// - Send a publish and `DISCONNECT` in one flush while the publish handler remains pending.
/// - Drop the connection after a short delay and assert both handlers were invoked.
#[ntex::test]
async fn test_handle_incoming() -> std::io::Result<()> {
    let publish = Arc::new(AtomicBool::new(false));
    let publish2 = publish.clone();
    let disconnect = Arc::new(AtomicBool::new(false));
    let disconnect2 = disconnect.clone();

    let srv = server::test_server(async move |_| {
        let publish = publish2.clone();
        let disconnect = disconnect2.clone();
        MqttServer::new(async move |_| {
            publish.store(true, Relaxed);
            sleep(Duration::from_millis(100)).await;
            Ok::<_, TestError>(())
        })
        .protocol(async move |msg| {
            if let ProtocolMessage::Disconnect(msg) = msg {
                disconnect.store(true, Relaxed);
                Ok::<_, TestError>(msg.ack())
            } else {
                Ok(msg.disconnect())
            }
        })
        .build(connect)
    });

    let (io, codec) = connect_raw(&srv).await;
    io.encode(
        Encoded::Publish(
            codec::Publish {
                packet_id: Some(pid(3)),
                ..pkt_publish()
            },
            None,
        ),
        &codec,
    )
    .unwrap();
    io.encode(Encoded::Packet(Packet::Disconnect), &codec)
        .unwrap();
    io.flush(true).await.unwrap();
    sleep(Millis(50)).await;
    drop(io);
    sleep(Millis(50)).await;

    assert!(publish.load(Relaxed));
    assert!(disconnect.load(Relaxed));

    Ok(())
}

/// Closes a connection while a publish waits for a free slot and reports whether the publish was
/// handled after that.
async fn publish_handled_after_close(
    publish_qos: QoS,
    handle_qos_after_disconnect: Option<QoS>,
) -> bool {
    let log = Arc::new(Mutex::new(Vec::new()));
    let log2 = log.clone();

    let srv = server::TestServerBuilder::new(async move |_| {
        let (log, log2) = (log2.clone(), log2.clone());
        MqttServer::new(async move |con: &Session<St>| {
            let (sink, log) = (con.sink().clone(), log.clone());
            Ok::<_, Infallible>(fn_service(async move |p: Publish| {
                // the first publish takes the only slot until the connection is closed,
                // packets sent to the closed peer reset the connection
                if p.publish_topic() == "first" {
                    while sink
                        .publish("test")
                        .send_at_most_once(Bytes::new())
                        .await
                        .is_ok()
                    {
                        sleep(Millis(10)).await;
                    }
                }
                log.lock().unwrap().push(p.publish_topic().to_string());
                Ok::<_, TestError>(())
            }))
        })
        .protocol(async move |msg| {
            if let ProtocolMessage::Disconnect(msg) = msg {
                log2.lock().unwrap().push("disconnect".to_string());
                Ok::<_, TestError>(msg.ack())
            } else {
                Ok(msg.disconnect())
            }
        })
        .build(connect)
    })
    .config(
        SharedCfg::new("MQTT").add(
            MqttServiceConfig::new()
                .set_max_qos(QoS::ExactlyOnce)
                .set_max_receive(1)
                .set_handle_qos_after_disconnect(handle_qos_after_disconnect),
        ),
    )
    .start();

    let (io, codec) = handshake(&srv).await;
    for (topic, qos) in [("first", QoS::AtMostOnce), ("second", publish_qos)] {
        io.encode(
            Encoded::Publish(
                codec::Publish {
                    qos,
                    topic: ByteString::from_static(topic),
                    packet_id: (qos != QoS::AtMostOnce).then(|| pid(1)),
                    ..pkt_publish()
                },
                None,
            ),
            &codec,
        )
        .unwrap();
    }
    io.encode(Encoded::Packet(Packet::Disconnect), &codec)
        .unwrap();
    io.flush(true).await.unwrap();
    io.close();
    drop(io);

    // DISCONNECT is handled after both publishes
    wait_until(|| log.lock().unwrap().iter().any(|p| p == "disconnect")).await;
    let log = log.lock().unwrap();
    match log.iter().map(String::as_str).collect::<Vec<_>>()[..] {
        ["first", "second", "disconnect"] => true,
        ["first", "disconnect"] => false,
        _ => panic!("unexpected order {log:?}"),
    }
}

/// STATEMENT: A publish received before the connection closes is handled after that only if its QoS
/// does not exceed the configured threshold, and is dropped by default.
///
/// HOW:
/// - Let the first publish take the only slot until the connection is closed, so the second one is dispatched after that.
/// - Combine every publish QoS with every threshold, including none, and check whether the second publish is handled.
/// - In all cases the helper requires the first publish and `DISCONNECT` to be handled, in the order they were sent.
#[ntex::test]
async fn test_handle_incoming_after_disconnect() {
    let all = [QoS::AtMostOnce, QoS::AtLeastOnce, QoS::ExactlyOnce];
    for max_qos in [None, Some(all[0]), Some(all[1]), Some(all[2])] {
        for qos in all {
            assert_eq!(
                publish_handled_after_close(qos, max_qos).await,
                max_qos.is_some_and(|max_qos| qos <= max_qos),
                "publish {qos:?}, threshold {max_qos:?}"
            );
        }
    }
}

/// STATEMENT: An error from the control service while reporting a protocol-service error closes the connection.
///
/// HOW:
/// - Make the protocol service fail on `PINGREQ` and the control service fail on the resulting error notification.
/// - Send `PINGREQ` after a raw handshake, assert the connection reaches end of stream without a reply, and check
///   that both services were called once.
#[ntex::test]
async fn test_nested_errors() -> std::io::Result<()> {
    let log = Arc::new(Mutex::new(Vec::new()));
    let log2 = log.clone();
    let srv = server::test_server(async move |_| {
        let (log, log2) = (log2.clone(), log2.clone());
        MqttServer::new(async |_| Ok::<_, TestError>(()))
            .control(async move |msg| {
                if let Control::Stop(Reason::Error(_)) = msg {
                    log.lock().unwrap().push("control");
                    Err(())
                } else {
                    Ok(None)
                }
            })
            .protocol(async move |msg| {
                if let ProtocolMessage::Ping(_) = msg {
                    log2.lock().unwrap().push("protocol");
                    Err(())
                } else {
                    Ok(msg.disconnect())
                }
            })
            .build(connect)
    });

    let (io, codec) = handshake(&srv).await;

    io.send(Encoded::Packet(Packet::PingRequest), &codec)
        .await
        .unwrap();
    let res = timeout(Millis(2000), io.recv(&codec)).await.unwrap();
    assert!(res.unwrap().is_none());
    assert_eq!(*log.lock().unwrap(), ["protocol", "control"]);

    Ok(())
}

/// STATEMENT: A raised packet-size limit permits a large streamed payload to be consumed and acknowledged.
///
/// HOW:
/// - Configure a 512 KiB limit and make the publish handler accept only a fully read 270 KiB payload.
/// - Send that payload and assert the send succeeds and a publish acknowledgement arrives.
#[ntex::test]
async fn test_large_publish() -> std::io::Result<()> {
    let srv = server::TestServerBuilder::new(async move |_| {
        MqttServer::new(async |p: Publish| match p.read_all().await {
            Ok(pl) if pl.len() == 270 * 1024 => Ok(()),
            _ => Err(TestError),
        })
        .build(connect)
    })
    .config(SharedCfg::new("MQTT").add(MqttServiceConfig::new().set_max_size(512 * 1024)))
    .start();

    let (io, codec) = handshake(&srv).await;

    let p = Encoded::Publish(
        codec::Publish {
            packet_id: Some(pid(3)),
            payload_size: 270 * 1024,
            ..pkt_publish()
        },
        Some(Bytes::from(vec![b'*'; 270 * 1024])),
    );
    let res = io.send(p, &codec).await;
    assert!(res.is_ok());
    let result = io.recv(&codec).await;
    assert!(
        matches!(
            result,
            Ok(Some(Decoded::Packet(Packet::PublishAck { .. }, _)))
        ),
        "{result:?}"
    );

    Ok(())
}

/// STATEMENT: The default packet-size limit accepts a remaining length of exactly 256 KiB and
/// rejects one byte more.
///
/// HOW:
/// - Send a publish whose topic, identifier, and payload total 256 KiB and assert an acknowledgement.
/// - Send only the header of a publish that is one byte larger.
/// - Assert the connection closes, `MaxSizeExceeded` is the stop reason, and only the first publish was handled.
#[ntex::test]
async fn test_default_max_size() -> std::io::Result<()> {
    const LIMIT: u32 = 256 * 1024;

    let sizes = Arc::new(Mutex::new(Vec::new()));
    let sizes2 = sizes.clone();
    let errors = Arc::new(Mutex::new(Vec::new()));
    let errors2 = errors.clone();
    let srv = server::test_server(async move |_| {
        let (sizes, errors) = (sizes2.clone(), errors2.clone());
        MqttServer::new(async move |p: Publish| {
            let payload = p.read_all().await.unwrap();
            sizes.lock().unwrap().push(payload.len());
            Ok::<_, TestError>(())
        })
        .control(async move |msg| {
            if let Control::Stop(Reason::Protocol(err)) = msg {
                errors.lock().unwrap().push(format!("{:?}", err.get_ref()));
            }
            Ok::<_, TestError>(None)
        })
        .build(connect)
    });

    let (io, codec) = handshake(&srv).await;

    // 8 bytes of topic and packet id
    let publish = |payload_size| codec::Publish {
        payload_size,
        ..pkt_publish()
    };
    let payload = Bytes::from(vec![b'*'; LIMIT as usize - 8]);
    io.send(Encoded::Publish(publish(LIMIT - 8), Some(payload)), &codec)
        .await
        .unwrap();
    assert_eq!(
        recv_pkt(&io, &codec).await,
        Decoded::Packet(Packet::PublishAck { packet_id: pid(1) }, 2)
    );

    // the declared size is rejected before the payload is read
    io.send(Encoded::Publish(publish(LIMIT - 7), None), &codec)
        .await
        .unwrap();
    let result = timeout(Millis(2000), io.recv(&codec)).await.unwrap();
    assert!(matches!(result, Ok(None) | Err(_)), "{result:?}");
    assert_eq!(
        *errors.lock().unwrap(),
        [format!(
            "{:?}",
            MqttProtocolError::Decode(v3::error::DecodeError::MaxSizeExceeded {
                size: LIMIT + 1,
                max_size: LIMIT,
            })
        )]
    );
    assert_eq!(*sizes.lock().unwrap(), [LIMIT as usize - 8]);

    Ok(())
}

/// STATEMENT: The inbound size limit of a client does not limit the packets it sends.
///
/// HOW:
/// - Start a server with a 512 KiB limit that accepts only a fully read 300 KiB payload.
/// - Send that payload from a client with the default 256 KiB limit and assert it is acknowledged.
#[ntex::test]
async fn test_client_publish_over_inbound_limit() -> std::io::Result<()> {
    let srv = server::TestServerBuilder::new(async move |_| {
        MqttServer::new(async |p: Publish| match p.read_all().await {
            Ok(pl) if pl.len() == 300 * 1024 => Ok(()),
            _ => Err(TestError),
        })
        .build(connect)
    })
    .config(SharedCfg::new("MQTT").add(MqttServiceConfig::new().set_max_size(512 * 1024)))
    .start();

    let client = connect_client(srv.addr()).await;
    let sink = client.sink();
    ntex::rt::spawn(client.start_default());

    let res = sink
        .publish("test")
        .send_at_least_once(Bytes::from(vec![b'*'; 300 * 1024]))
        .await;
    assert_eq!(res, Ok(()));

    Ok(())
}

/// STATEMENT: `ConnectAck::max_packet_size` does not limit the packets sent by the server.
///
/// HOW:
/// - Accept the connection with a 64-byte limit and answer a small publish with a 128-byte payload.
/// - Assert the client receives the 128-byte publish.
#[ntex::test]
async fn test_server_publish_over_inbound_limit() -> std::io::Result<()> {
    let srv = server::test_server(async |_| {
        MqttServer::new(async |ses: &Session<St>| {
            let sink = ses.sink().clone();
            Ok::<_, Infallible>(fn_service(async move |_: Publish| {
                sink.publish("large")
                    .send_at_most_once(Bytes::from(vec![b'*'; 128]))
                    .await
                    .map_err(TestError::from)
            }))
        })
        .build(async |msg: Connect| {
            Ok::<_, ()>(
                msg.ack(St, false)
                    .max_packet_size(NonZeroU32::new(64).unwrap()),
            )
        })
    });

    let (io, codec) = handshake(&srv).await;
    io.send(Encoded::Publish(pkt_publish(), None), &codec)
        .await
        .unwrap();

    let result = io.recv(&codec).await;
    assert!(
        matches!(&result, Ok(Some(Decoded::Publish(pkt, ..))) if pkt.payload_size == 128),
        "{result:?}"
    );

    Ok(())
}

/// Builds a TLS acceptor from the test key and certificate, panicking if either cannot be loaded.
fn ssl_acceptor() -> openssl::ssl::SslAcceptor {
    use openssl::ssl::{SslAcceptor, SslFiletype, SslMethod};

    // load ssl keys
    let mut builder = SslAcceptor::mozilla_intermediate(SslMethod::tls()).unwrap();
    builder
        .set_private_key_file("./tests/key.pem", SslFiletype::PEM)
        .unwrap();
    builder
        .set_certificate_chain_file("./tests/cert.pem")
        .unwrap();
    builder.build()
}

/// STATEMENT: Dropping an incomplete large streaming payload closes the connection.
///
/// HOW:
/// - Configure a 512 KiB limit but use a publish handler that does not read its payload.
/// - Send a 270 KiB payload and assert the next receive observes closure or an I/O error.
#[ntex::test]
async fn test_large_publish_payload_dropped() -> std::io::Result<()> {
    let srv = server::TestServerBuilder::new(async move |_| {
        MqttServer::new(async |_| Ok::<_, TestError>(())).build(connect)
    })
    .config(SharedCfg::new("MQTT").add(MqttServiceConfig::new().set_max_size(512 * 1024)))
    .start();

    let (io, codec) = handshake(&srv).await;

    // the handler drops the streamed payload before it is received,
    // the connection is closed
    let p = Encoded::Publish(
        codec::Publish {
            packet_id: Some(pid(3)),
            payload_size: 270 * 1024,
            ..pkt_publish()
        },
        Some(Bytes::from(vec![b'*'; 270 * 1024])),
    );
    let _ = io.send(p, &codec).await;
    let result = io.recv(&codec).await;
    assert!(matches!(result, Ok(None) | Err(_)), "{result:?}");

    Ok(())
}

/// STATEMENT: A large payload can be streamed and acknowledged over an OpenSSL TLS connection.
///
/// HOW:
/// - Start a TLS server with a 512 KiB packet limit and a handler that requires a fully read 270 KiB payload.
/// - Connect with certificate verification disabled, perform the MQTT handshake, and send the payload.
/// - Assert the send succeeds and a publish acknowledgement is received.
#[ntex::test]
async fn test_large_publish_openssl() -> std::io::Result<()> {
    use openssl::ssl::{SslConnector, SslMethod, SslVerifyMode};

    let srv = server::TestServerBuilder::new(async move |_| {
        server::openssl::SslAcceptor::new(ssl_acceptor())
            .map_err(|_| ())
            .and_then(
                MqttServer::new(async |p: Publish| match p.read_all().await {
                    Ok(pl) if pl.len() == 270 * 1024 => Ok(()),
                    _ => Err(TestError),
                })
                .build(connect)
                .map_err(|_| ()),
            )
    })
    .config(SharedCfg::new("MQTT").add(MqttServiceConfig::new().set_max_size(512 * 1024)))
    .start();

    let mut builder = SslConnector::builder(SslMethod::tls()).unwrap();
    builder.set_verify(SslVerifyMode::NONE);
    let con = Pipeline::new(
        SharedCfg::default(),
        ntex::connect::openssl::SslConnector::new(builder.build()),
    );
    let addr = format!("127.0.0.1:{}", srv.addr().port());
    let io = con.call(addr.into()).await.unwrap();

    let codec = codec::Codec::default();
    io.encode(
        Encoded::Packet(codec::Connect::default().client_id("user").into()),
        &codec,
    )
    .unwrap();
    let _ = io.recv(&codec).await;

    let p = Encoded::Publish(
        codec::Publish {
            packet_id: Some(pid(3)),
            payload_size: 270 * 1024,
            ..pkt_publish()
        },
        Some(Bytes::from(vec![b'*'; 270 * 1024])),
    );
    let res = io.send(p, &codec).await;
    assert!(res.is_ok());
    let result = io.recv(&codec).await;
    assert!(
        matches!(
            result,
            Ok(Some(Decoded::Packet(Packet::PublishAck { .. }, _)))
        ),
        "{result:?}"
    );

    Ok(())
}

/// STATEMENT: A publish above the configured maximum QoS closes the connection with a protocol violation.
///
/// HOW:
/// - Configure the server for QoS 0 and send a raw QoS 1 publish after handshake.
/// - Assert end of stream and a protocol-violation notification in the control service.
#[ntex::test]
async fn test_max_qos() -> std::io::Result<()> {
    let violated = Arc::new(AtomicBool::new(false));
    let violated2 = violated.clone();

    let srv = server::TestServerBuilder::new(async move |_| {
        let violated = violated2.clone();
        MqttServer::new(async |_| Ok::<_, TestError>(()))
            .control(async move |msg| {
                if let Control::Stop(Reason::Protocol(err)) = msg
                    && let MqttProtocolError::ProtocolViolation(_) = err.get_ref()
                {
                    violated.store(true, Relaxed);
                }
                Ok::<_, ()>(None)
            })
            .build(connect)
    })
    .config(SharedCfg::new("MQTT").add(MqttServiceConfig::new().set_max_qos(QoS::AtMostOnce)))
    .start();

    let (io, codec) = handshake(&srv).await;

    let p = Encoded::Publish(
        codec::Publish {
            packet_id: Some(pid(3)),
            ..pkt_publish()
        },
        None,
    );

    io.send(p, &codec).await.unwrap();
    assert!(io.recv(&codec).await.unwrap().is_none());
    assert!(violated.load(Relaxed));

    Ok(())
}

/// STATEMENT: A server sink becomes ready only after the handshake acknowledgement is applied.
///
/// HOW:
/// - Spawn a waiter that polls `ready` during the connect handler, assert that it is pending and
///   `is_ready` is false before the handler returns.
/// - The waiter publishes once `ready` completes, with the readiness state as the payload.
/// - Assert the peer receives `CONNACK` and then that publish.
#[ntex::test]
async fn test_sink_ready() -> std::io::Result<()> {
    let srv = server::test_server(async |_| {
        MqttServer::new(async |_| Ok::<_, TestError>(())).build(async move |packet: Connect| {
            let sink = packet.sink().clone();
            let (tx, rx) = oneshot::channel();
            ntex::rt::spawn(async move {
                let mut ready = Box::pin(sink.ready());
                let pending = lazy(|cx| ready.as_mut().poll(cx)).await.is_pending();
                tx.send(pending && !sink.is_ready()).unwrap();

                let ready = ready.await && sink.is_ready();
                sink.publish("/test")
                    .send_at_most_once(Bytes::from(format!("ready: {ready}")))
                    .await
                    .unwrap();
            });
            assert!(rx.await.unwrap());

            Ok::<_, ()>(packet.ack(St, false).idle_timeout(Seconds(16)))
        })
    });

    // connect to server
    let (io, codec) = connect_raw(&srv).await;
    assert!(matches!(
        recv_pkt(&io, &codec).await,
        Decoded::Packet(Packet::ConnectAck(_), _)
    ));

    let Decoded::Publish(pkt, payload, _, _) = recv_pkt(&io, &codec).await else {
        panic!("publish is not received");
    };
    assert_eq!(pkt.topic, "/test");
    assert_eq!(payload, Bytes::from_static(b"ready: true"));

    Ok(())
}

/// STATEMENT: Nonblocking QoS 1 sends report acknowledgements through the registered callback.
///
/// HOW:
/// - Register `publish_ack_cb`, enqueue two nonblocking sends, and await a third ordinary send.
/// - Assert all sends succeed and the callback records the first two packet identifiers without disconnection.
#[ntex::test]
async fn test_sink_publish_noblock() -> std::io::Result<()> {
    let srv = server::test_server(async move |_| {
        MqttServer::new(async |_| Ok::<_, TestError>(())).build(connect)
    });

    // connect to server
    let client = connect_client(srv.addr()).await;

    let sink = client.sink();

    ntex::rt::spawn(client.start_default());

    let results = Rc::new(RefCell::new(Vec::new()));
    let results2 = results.clone();

    sink.publish_ack_cb(move |idx, disconnected| {
        assert!(!disconnected);
        results2.borrow_mut().push(idx);
    });

    let res = sink
        .publish(ByteString::from_static("test1"))
        .send_at_least_once_no_block(Bytes::new());
    assert!(res.is_ok());

    let res = sink
        .publish(ByteString::from_static("test2"))
        .send_at_least_once_no_block(Bytes::new());
    assert!(res.is_ok());

    let res = sink
        .publish(ByteString::from_static("test3"))
        .send_at_least_once(Bytes::new())
        .await;
    assert!(res.is_ok());

    assert_eq!(*results.borrow(), &[pid(1), pid(2)]);

    sink.close();
    Ok(())
}

/// STATEMENT: The maximum frame-read duration still expires when incremental payload reads satisfy the minimum rate.
///
/// HOW:
/// - Configure a one-second rate interval, a two-second maximum duration, and a ten-byte rate requirement.
/// - Send a large publish header and payload fragments, asserting no timeout after the first interval.
/// - Send another sufficient fragment and assert the control service reports `ReadTimeout` after the maximum duration.
#[ntex::test]
async fn test_frame_read_rate() -> std::io::Result<()> {
    let check = Arc::new(AtomicBool::new(false));
    let check2 = check.clone();

    let srv = server::TestServerBuilder::new(async move |_| {
        let check = check2.clone();

        MqttServer::new(async move |p: v3::Publish| {
            let _ = p.read_all().await;
            Ok::<_, TestError>(())
        })
        .control(async move |msg| {
            if let Control::Stop(Reason::Protocol(msg)) = msg
                && msg.get_ref() == &MqttProtocolError::ReadTimeout
            {
                check.store(true, Relaxed);
            }
            Ok::<_, TestError>(None)
        })
        .build(connect)
    })
    .config(
        SharedCfg::new("MQTT")
            .add(IoConfig::new().set_frame_read_rate(Seconds(1), Seconds(2), 10))
            .add(
                MqttServiceConfig::new()
                    .set_min_chunk_size(32 * 1024)
                    .set_max_size(0),
            ),
    )
    .start();

    let (io, codec) = handshake(&srv).await;

    let p = Encoded::Publish(
        codec::Publish {
            packet_id: Some(pid(3)),
            payload_size: 270 * 1024,
            ..pkt_publish()
        },
        Some(Bytes::from(vec![b'*'; 270 * 1024])),
    );

    let mut buf = BytePages::default();
    codec.encode(p, &mut buf).unwrap();
    let mut buf = buf.freeze();

    io.encode_slice(&buf[..5]).unwrap();
    buf.advance_to(5);
    sleep(Millis(100)).await;
    // completes the publish header and sends enough payload for the first period
    io.encode_slice(&buf[..30]).unwrap();
    buf.advance_to(30);
    sleep(Millis(1500)).await;
    assert!(!check.load(Relaxed));

    // the read rate is satisfied, but the max timeout is reached
    io.encode_slice(&buf[..12]).unwrap();
    buf.advance_to(12);
    sleep(Millis(1000)).await;
    assert!(check.load(Relaxed));

    Ok(())
}

/// STATEMENT: Decoder-level connect rejections send a negative acknowledgement before closing the connection.
///
/// HOW:
/// - Send raw connects with an unsupported protocol level and an empty identifier without a clean session.
/// - Assert the corresponding `CONNACK` reason with no session present, then end of stream for each case.
#[ntex::test]
async fn test_handshake_rejected_by_decoder() -> std::io::Result<()> {
    let srv = server::test_server(async |_| {
        MqttServer::new(fn_service(async |_| Ok::<_, TestError>(()))).build(connect)
    });

    let cases: [(&[u8], _); 2] = [
        // unsupported protocol level
        (
            b"\x10\x0c\x00\x04MQTT\x05\x02\x00\x3C\x00\x00",
            codec::ConnectAckReason::UnacceptableProtocolVersion,
        ),
        // empty client id without clean session
        (
            b"\x10\x0c\x00\x04MQTT\x04\x00\x00\x3C\x00\x00",
            codec::ConnectAckReason::IdentifierRejected,
        ),
    ];
    for (connect, return_code) in cases {
        let io = srv.connect().await.unwrap();
        let codec = codec::Codec::default();
        io.encode_slice(connect).unwrap();

        let ack = io.recv(&codec).await.unwrap().unwrap();
        assert_eq!(
            ack,
            codec::Decoded::Packet(
                codec::Packet::ConnectAck(codec::ConnectAck {
                    return_code,
                    session_present: false
                }),
                2
            )
        );
        assert!(io.recv(&codec).await.unwrap().is_none());
    }

    Ok(())
}

/// STATEMENT: A failed handshake acknowledgement carries the application-selected reason.
///
/// HOW:
/// - Make the connect handler return `Connect::failed` with `UnacceptableProtocolVersion`.
/// - Send a raw connect and assert the received `CONNACK` has that reason and no session present.
#[ntex::test]
async fn test_handshake_fail() -> std::io::Result<()> {
    let srv = server::test_server(async |_| {
        MqttServer::new(fn_service(async |_| Ok::<_, TestError>(()))).build(
            async move |packet: Connect| {
                Ok::<_, ()>(
                    packet.failed::<St>(codec::ConnectAckReason::UnacceptableProtocolVersion),
                )
            },
        )
    });

    // connect to server
    let (io, codec) = connect_raw(&srv).await;
    let ack = io.recv(&codec).await.unwrap().unwrap();

    assert_eq!(
        ack,
        codec::Decoded::Packet(
            codec::Packet::ConnectAck(codec::ConnectAck {
                return_code: codec::ConnectAckReason::UnacceptableProtocolVersion,
                session_present: false
            }),
            2
        )
    );

    Ok(())
}

/// STATEMENT: QoS 0 publishes started by the connect handler are written after `CONNACK`
/// [MQTT-3.2.0-1].
///
/// HOW:
/// - Start a complete and a streamed QoS 0 publish from the connect handler and delay its acknowledgement.
/// - Assert that a raw client receives `CONNACK` first, then both publishes.
#[ntex::test]
async fn test_handshake_publish_order() {
    let srv = server::test_server(async |_| {
        MqttServer::new(async |_: Publish| Ok::<_, TestError>(())).build(async |msg: Connect| {
            let sink = msg.sink();
            ntex::rt::spawn(async move { sink.publish("a").send_at_most_once("1".into()).await });
            let sink = msg.sink();
            ntex::rt::spawn(async move {
                let stream = sink.publish("b").stream_at_most_once(1).await.unwrap();
                stream.send("2".into()).await.unwrap();
            });
            sleep(Millis(50)).await;
            Ok::<_, TestError>(msg.ack(St, false))
        })
    });

    let (io, codec) = connect_raw(&srv).await;
    assert!(matches!(
        io.recv(&codec).await.unwrap().unwrap(),
        Decoded::Packet(Packet::ConnectAck(_), _)
    ));
    let mut topics = Vec::new();
    while topics.len() < 2 {
        let pkt = timeout(Millis(1000), io.recv(&codec)).await.unwrap();
        if let Decoded::Publish(pkt, ..) = pkt.unwrap().unwrap() {
            topics.push(pkt.topic);
        }
    }
    topics.sort();
    assert_eq!(topics, ["a", "b"]);
}

/// STATEMENT: Invalid last-will topics are rejected before the connect handler runs.
///
/// HOW:
/// - Send connects with an empty will topic or wildcard-containing topics and assert closure without an acknowledgement.
/// - Assert the connect handler was not called, then send a valid will topic and verify an accepted `CONNACK` and handler invocation.
#[ntex::test]
async fn test_handshake_invalid_will_topic() -> std::io::Result<()> {
    let called = Arc::new(AtomicBool::new(false));
    let called2 = called.clone();
    let srv = server::test_server(async move |_| {
        let called = called2.clone();
        MqttServer::new(async |_: Publish| Ok::<_, ()>(())).build(async move |msg: Connect| {
            called.store(true, Relaxed);
            Ok::<_, ()>(msg.ack(St, false))
        })
    });
    let connect_pkt = |topic: &str| {
        let mut body = vec![
            0x00, 0x04, b'M', b'Q', b'T', b'T', 0x04, 0x06, 0x00, 0x3c, 0x00, 0x02, b'i', b'd',
        ];
        body.extend_from_slice(&(topic.len() as u16).to_be_bytes());
        body.extend_from_slice(topic.as_bytes());
        body.extend_from_slice(&[0x00, 0x00]);
        let mut pkt = vec![0x10, body.len() as u8];
        pkt.extend(body);
        pkt
    };

    // the connection is closed without CONNACK, [MQTT-3.1.4-1]
    for topic in ["", "a/#", "+", "a/+/b"] {
        let io = srv.connect().await.unwrap();
        let codec = codec::Codec::default();
        io.encode_slice(&connect_pkt(topic)).unwrap();
        assert!(io.recv(&codec).await.unwrap().is_none());
    }
    assert!(!called.load(Relaxed));

    let io = srv.connect().await.unwrap();
    let codec = codec::Codec::default();
    io.encode_slice(&connect_pkt("a/b")).unwrap();
    assert_eq!(
        io.recv(&codec).await.unwrap().unwrap(),
        Decoded::Packet(
            Packet::ConnectAck(codec::ConnectAck {
                session_present: false,
                return_code: codec::ConnectAckReason::ConnectionAccepted,
            }),
            2
        )
    );
    assert!(called.load(Relaxed));

    Ok(())
}

/// STATEMENT: A streamed payload continues to be read when its publish fills the response queue.
///
/// HOW:
/// - Set `max_queue` to one and send a 64 KiB publish in parts, followed by a small publish.
/// - Have the handler consume the full large payload and assert both publish acknowledgements arrive in order within the timeout.
#[ntex::test]
async fn test_streaming_publish_full_queue() {
    /// Payload size in bytes used to fill the single-slot response queue.
    const SIZE: usize = 64 * 1024;

    let srv = server::TestServerBuilder::new(async move |_| {
        MqttServer::new(async |p: Publish| {
            if p.packet().payload_size == 1 {
                return Ok(());
            }
            match p.read_all().await {
                Ok(pl) if pl.len() == SIZE => Ok(()),
                _ => Err(TestError),
            }
        })
        .build(connect)
    })
    .config(
        SharedCfg::new("MQTT").add(
            MqttServiceConfig::new()
                .set_max_queue(1)
                .set_min_chunk_size(0),
        ),
    )
    .start();

    let (io, codec) = handshake(&srv).await;

    let publish = |id, payload_size| codec::Publish {
        packet_id: NonZeroU16::new(id),
        payload_size,
        ..pkt_publish()
    };
    // the publish fills the queue, the rest of its payload arrives after
    // the publish is dispatched
    let mut buf = BytePages::default();
    let p = Encoded::Publish(publish(1, SIZE as u32), Some(Bytes::from(vec![b'*'; SIZE])));
    codec.encode(p, &mut buf).unwrap();
    let mut buf = buf.freeze();
    io.encode_slice(&buf[..1024]).unwrap();
    buf.advance_to(1024);
    io.flush(true).await.unwrap();
    sleep(Millis(100)).await;
    io.encode_slice(&buf).unwrap();
    io.encode(
        Encoded::Publish(publish(2, 1), Some(Bytes::from_static(b"1"))),
        &codec,
    )
    .unwrap();

    for id in [1, 2] {
        let res = ntex::time::timeout(Seconds(5), io.recv(&codec)).await;
        let packet_id = pid(id);
        assert!(
            matches!(
                res,
                Ok(Ok(Some(Decoded::Packet(Packet::PublishAck { packet_id: pid }, _))))
                    if pid == packet_id
            ),
            "{res:?}"
        );
    }
}

/// STATEMENT: Payload chunks do not retain queue slots while their publish handler remains pending.
///
/// HOW:
/// - Set `max_queue` to two, stream a 16 KiB publish, and block its handler after reading the payload.
/// - Send a small QoS 0 publish and assert its handler runs before the first handler is released.
/// - Release the first handler and assert its publish acknowledgement arrives.
#[ntex::test]
async fn test_streaming_publish_chunk_slots() {
    // below the receive size limit, reading continues after the payload
    /// Payload size in bytes, kept below the receive-size limit to allow reading subsequent packets.
    const SIZE: usize = 16 * 1024;

    let gate = Arc::new(AtomicBool::new(false));
    let received = Arc::new(AtomicBool::new(false));
    let (gate2, received2) = (gate.clone(), received.clone());
    let srv = server::TestServerBuilder::new(async move |_| {
        let (gate, received) = (gate2.clone(), received2.clone());
        MqttServer::new(async move |p: Publish| {
            if p.packet().payload_size == 1 {
                received.store(true, Relaxed);
                return Ok(());
            }
            if p.read_all().await.map_err(|_| TestError)?.len() != SIZE {
                return Err(TestError);
            }
            while !gate.load(Relaxed) {
                sleep(Millis(10)).await;
            }
            Ok(())
        })
        .build(connect)
    })
    .config(
        SharedCfg::new("MQTT").add(
            MqttServiceConfig::new()
                .set_max_queue(2)
                .set_min_chunk_size(0),
        ),
    )
    .start();

    let (io, codec) = handshake(&srv).await;

    let publish = |qos, id, payload_size| codec::Publish {
        qos,
        packet_id: NonZeroU16::new(id),
        payload_size,
        ..pkt_publish()
    };

    // the payload arrives in chunks after the publish is dispatched
    let mut buf = BytePages::default();
    let p = Encoded::Publish(
        publish(codec::QoS::AtLeastOnce, 1, SIZE as u32),
        Some(Bytes::from(vec![b'*'; SIZE])),
    );
    codec.encode(p, &mut buf).unwrap();
    let mut buf = buf.freeze();
    io.encode_slice(&buf[..1024]).unwrap();
    buf.advance_to(1024);
    io.flush(true).await.unwrap();
    sleep(Millis(100)).await;
    io.encode_slice(&buf).unwrap();
    io.encode(
        Encoded::Publish(
            publish(codec::QoS::AtMostOnce, 0, 1),
            Some(Bytes::from_static(b"1")),
        ),
        &codec,
    )
    .unwrap();
    io.flush(true).await.unwrap();

    for _ in 0..100 {
        if received.load(Relaxed) {
            break;
        }
        sleep(Millis(20)).await;
    }
    assert!(received.load(Relaxed));

    gate.store(true, Relaxed);
    let res = ntex::time::timeout(Seconds(5), io.recv(&codec)).await;
    assert!(
        matches!(
            res,
            Ok(Ok(Some(Decoded::Packet(Packet::PublishAck { packet_id }, _))))
                if packet_id.get() == 1
        ),
        "{res:?}"
    );
}

/// Starts a raw MQTT server that consumes the first packet before handing the connection and codec to `f`.
fn raw_server<F, Fut>(f: F) -> server::TestServer
where
    F: Fn(ntex::io::Io, codec::Codec) -> Fut + Send + Clone + 'static,
    Fut: Future<Output = ()> + 'static,
{
    server::test_server(async move |_| {
        let f = f.clone();
        fn_service(move |io: ntex::io::Io| {
            let f = f.clone();
            async move {
                let codec = codec::Codec::default();
                let _ = io.recv(&codec).await;
                f(io, codec).await;
                Ok::<_, ()>(())
            }
        })
    })
}

/// STATEMENT: The server router uses matching resources or its default service and closes on resource failure.
///
/// HOW:
/// - Publish to a matching parameterized route and two unmatched topics, checking each acknowledgement and the routing log.
/// - Publish to a failing resource and assert the connection closes or reports an I/O error.
#[ntex::test]
async fn test_server_router() -> std::io::Result<()> {
    let log = Arc::new(Mutex::new(Vec::new()));
    let log2 = log.clone();

    let srv = server::test_server(async move |_| {
        let (def, res) = (log2.clone(), log2.clone());
        let router = v3::Router::new(fn_service(move |p: Publish| {
            let log = def.clone();
            async move {
                log.lock()
                    .unwrap()
                    .push(format!("default:{}", p.publish_topic()));
                Ok::<_, TestError>(())
            }
        }))
        .resource(
            "topic/{id}",
            fn_service(move |p: Publish| {
                let log = res.clone();
                async move {
                    log.lock()
                        .unwrap()
                        .push(format!("topic:{}", p.topic().get("id").unwrap()));
                    Ok::<_, TestError>(())
                }
            }),
        )
        .resource(
            "other",
            fn_service(move |_: Publish| async move { Err::<(), _>(TestError) }),
        );
        assert!(format!("{router:?}").contains("v3::Router"));
        MqttServer::new(router).build(connect)
    });

    let (io, codec) = handshake(&srv).await;

    // a matching resource handles the publish, the rest goes to the default service
    for (id, topic) in [(1, "topic/one"), (2, "topic/a/b"), (3, "unknown")] {
        io.send(qos1_publish(topic, id), &codec).await.unwrap();
        assert_eq!(
            recv_pkt(&io, &codec).await,
            Decoded::Packet(Packet::PublishAck { packet_id: pid(id) }, 2)
        );
    }
    assert_eq!(
        *log.lock().unwrap(),
        ["topic:one", "default:topic/a/b", "default:unknown"]
    );

    // a failing resource closes the connection
    io.send(qos1_publish("other", 4), &codec).await.unwrap();
    let res = io.recv(&codec).await;
    assert!(matches!(res, Ok(None) | Err(_)), "{res:?}");

    Ok(())
}

/// STATEMENT: `set_max_send(0)` disables the limit of outgoing publishes for the server and the client.
///
/// HOW:
/// - Connect a client to a server, both with a zero send limit.
/// - Assert credit of `65535` for both sinks, and that a QoS 1 publish of each side is acknowledged.
#[ntex::test]
async fn test_max_send_zero() {
    let result = Arc::new(Mutex::new(None));
    let result2 = result.clone();
    let cfg = || SharedCfg::new("MQTT").add(MqttServiceConfig::new().set_max_send(0));

    let srv = server::TestServerBuilder::new(async move |_| {
        let result = result2.clone();
        MqttServer::new(async move |con: &Session<St>| {
            let sink = con.sink().clone();
            let result = result.clone();
            ntex::rt::spawn(async move {
                let credit = sink.credit();
                let res = sink.publish("a").send_at_least_once(Bytes::new()).await;
                *result.lock().unwrap() = Some((credit, res));
            });
            Ok::<_, Infallible>(fn_service(async |_: Publish| Ok::<_, TestError>(())))
        })
        .build(connect)
    })
    .config(cfg())
    .start();

    let client = Pipeline::new(cfg().build(), client::MqttConnector::new())
        .call(client::Connect::new(srv.addr()).client_id("user"))
        .await
        .unwrap();
    let sink = client.sink();
    let router = client.resource("a", async |_: Publish| Ok::<_, TestError>(()));
    ntex::rt::spawn(router.start_default());

    assert_eq!(sink.credit(), 65535);
    sink.publish("b")
        .send_at_least_once(Bytes::new())
        .await
        .unwrap();

    for _ in 0..200 {
        if result.lock().unwrap().is_some() {
            break;
        }
        sleep(Millis(10)).await;
    }
    assert_eq!(result.lock().unwrap().take(), Some((65535, Ok(()))));
}

/// STATEMENT: Connect builder values reach the server, the packet size limit of the acknowledgement is applied and its session flag is reported to the client.
///
/// HOW:
/// - Set client credentials, keep-alive, clean session, will, and packet overrides; mutate the username in the server connect handler.
/// - Assert the received packet fields and debug metadata.
/// - Report an existing session only without a clean session, and assert the client flag with and without one.
/// - Apply a 64-byte packet limit and verify a small publish succeeds while a larger one fails as disconnected.
#[ntex::test]
async fn test_connect_builder_and_ack() -> std::io::Result<()> {
    let received = Arc::new(Mutex::new(None));
    let received2 = received.clone();

    let srv = server::test_server(async move |_| {
        let received = received2.clone();
        MqttServer::new(async |_: Publish| Ok::<_, TestError>(())).build(
            async move |mut msg: Connect| {
                assert_eq!(msg.st(), &());
                assert!(msg.packet_size() > 0);
                assert!(format!("{msg:?}").contains("packet-id"));
                // the packet can be modified in place
                msg.packet_mut().username = Some(ByteString::from_static("checked"));
                *received.lock().unwrap() = Some(msg.packet().clone());

                let session_present = !msg.packet().clean_session;
                let ack = msg
                    .ack(St, session_present)
                    .max_send(Some(0))
                    .max_send(Some(8))
                    .max_packet_size(NonZeroU32::new(64).unwrap())
                    .idle_timeout(Seconds(16));
                assert!(format!("{ack:?}").contains("max_packet_size: Some(64)"));
                Ok::<_, ()>(ack)
            },
        )
    });

    let will = codec::LastWill {
        qos: codec::QoS::AtLeastOnce,
        retain: true,
        topic: ByteString::from_static("will/topic"),
        message: Bytes::from_static(b"bye"),
    };
    let client = try_connect_client(
        client::Connect::with(srv.addr(), codec::Connect::default())
            .client_id("replaced")
            .clean_session()
            .keep_alive(Seconds(30))
            .last_will(will.clone())
            .username("user-name")
            .password(Bytes::from_static(b"secret"))
            .packet(|pkt| pkt.client_id = ByteString::from_static("packet-id")),
    )
    .await
    .unwrap();

    assert!(!client.session_present());
    assert!(format!("{client:?}").contains("v3::Client"));

    assert_eq!(
        received.lock().unwrap().take().unwrap(),
        codec::Connect {
            clean_session: true,
            keep_alive: 30,
            last_will: Some(will),
            client_id: ByteString::from_static("packet-id"),
            username: Some(ByteString::from_static("checked")),
            password: Some(Bytes::from_static(b"secret")),
        }
    );

    // `max_packet_size` is applied to the connection
    let sink = client.sink();
    ntex::rt::spawn(client.start_default());
    sink.publish("t")
        .send_at_least_once(Bytes::from_static(b"small"))
        .await
        .unwrap();
    let res = sink
        .publish("t")
        .send_at_least_once(Bytes::from(vec![b'*'; 128]))
        .await;
    assert_eq!(res, Err(v3::error::SendPacketError::Disconnected));

    // existing session is reported to the client
    let client = try_connect_client(client::Connect::new(srv.addr()).client_id("packet-id"))
        .await
        .unwrap();
    assert!(client.session_present());

    Ok(())
}

/// STATEMENT: The client protocol service receives unrouted publishes at each QoS and their QoS 2 release.
///
/// HOW:
/// - Trigger four server publishes and read their payloads through chunked, collected, and `into_inner` acknowledgement paths.
/// - Check mutable packet metadata, then assert the ordered topics, QoS values, payloads, and release notification.
/// - Assert the client sink remains open after acknowledging the messages.
#[ntex::test]
async fn test_client_publish_message() -> std::io::Result<()> {
    let srv = server::test_server(async |_| {
        MqttServer::new(async |ses: &Session<St>| {
            let sink = ses.sink().clone();
            Ok::<_, Infallible>(fn_service(async move |_: Publish| {
                sink.publish("c/0a")
                    .send_at_most_once(Bytes::from_static(b"zero-a"))
                    .await
                    .unwrap();
                sink.publish("c/0b")
                    .send_at_most_once(Bytes::from_static(b"zero-b"))
                    .await
                    .unwrap();
                sink.publish("c/1")
                    .send_at_least_once(Bytes::from_static(b"one"))
                    .await
                    .unwrap();
                sink.publish("c/2")
                    .send_exactly_once(Bytes::from_static(b"two"))
                    .await
                    .unwrap()
                    .release()
                    .await
                    .unwrap();
                Ok::<_, TestError>(())
            }))
        })
        .build(connect)
    });

    let client = connect_client(srv.addr()).await;
    let sink = client.sink();
    let log = Rc::new(RefCell::new(Vec::new()));
    let log2 = log.clone();
    ntex::rt::spawn(
        client.start(fn_service(move |msg: client::ProtocolMessage| {
            let log = log2.clone();
            async move {
                match msg {
                    client::ProtocolMessage::Publish(mut p) => {
                        assert!(p.packet_size() > p.payload_size() as u32);
                        // the packet can be modified in place
                        p.packet_mut().retain = true;
                        let topic = p.packet().topic.clone();
                        let qos = p.packet().qos;
                        let size = p.payload_size();
                        Ok::<_, TestError>(match topic.as_ref() {
                            "c/0a" => {
                                // payload is read chunk by chunk
                                let mut payload = Vec::new();
                                while let Some(chunk) = p.read().await.unwrap() {
                                    payload.extend_from_slice(&chunk);
                                }
                                assert_eq!(payload.len(), size);
                                log.borrow_mut().push((topic, qos, Bytes::from(payload)));
                                client::ProtocolMessage::Publish(p).ack()
                            }
                            "c/1" => {
                                let payload = p.read_all().await.unwrap();
                                log.borrow_mut().push((topic, qos, payload));
                                p.ack()
                            }
                            _ => {
                                let payload = p.read_all().await.unwrap();
                                let (ack, pkt) = p.into_inner();
                                assert!(pkt.retain);
                                log.borrow_mut().push((topic, qos, payload));
                                ack
                            }
                        })
                    }
                    msg => {
                        log.borrow_mut().push((
                            ByteString::from_static("pubrel"),
                            QoS::AtMostOnce,
                            Bytes::new(),
                        ));
                        Ok(msg.ack())
                    }
                }
            }
        })),
    );

    sink.publish("trigger")
        .send_at_most_once(Bytes::new())
        .await
        .unwrap();

    for _ in 0..100 {
        if log.borrow().len() == 5 {
            break;
        }
        sleep(Millis(10)).await;
    }
    assert_eq!(
        *log.borrow(),
        vec![
            (
                ByteString::from_static("c/0a"),
                QoS::AtMostOnce,
                Bytes::from_static(b"zero-a")
            ),
            (
                ByteString::from_static("c/0b"),
                QoS::AtMostOnce,
                Bytes::from_static(b"zero-b")
            ),
            (
                ByteString::from_static("c/1"),
                QoS::AtLeastOnce,
                Bytes::from_static(b"one")
            ),
            (
                ByteString::from_static("c/2"),
                QoS::ExactlyOnce,
                Bytes::from_static(b"two")
            ),
            (
                ByteString::from_static("pubrel"),
                QoS::AtMostOnce,
                Bytes::new()
            ),
        ]
    );
    assert!(sink.is_open());
    Ok(())
}

/// STATEMENT: Replacing default middleware removes the configured in-flight publish limit.
///
/// HOW:
/// - Replace middleware with `Identity`, append another `Identity`, and configure `max_receive` to one.
/// - Send two publishes whose handlers overlap and assert both acknowledgements and a peak concurrency of two.
#[ntex::test]
async fn test_server_middleware() -> std::io::Result<()> {
    // in-flight limiting is removed, both publishes are handled concurrently
    let max = Arc::new(Mutex::new((0usize, 0usize)));
    let max2 = max.clone();

    let srv = server::TestServerBuilder::new(async move |_| {
        let max = max2.clone();
        let srv = MqttServer::new(fn_service(move |_: Publish| {
            let max = max.clone();
            async move {
                {
                    let mut g = max.lock().unwrap();
                    g.0 += 1;
                    g.1 = g.1.max(g.0);
                }
                sleep(Millis(50)).await;
                max.lock().unwrap().0 -= 1;
                Ok::<_, TestError>(())
            }
        }))
        .replace_middlewares(ntex::service::Identity)
        .middleware(ntex::service::Identity);
        assert_eq!(format!("{srv:?}"), "v3::MqttServer");
        srv.build(connect)
    })
    .config(SharedCfg::new("MQTT").add(MqttServiceConfig::new().set_max_receive(1)))
    .start();

    let (io, codec) = handshake(&srv).await;
    io.send(qos1_publish("t", 1), &codec).await.unwrap();
    io.send(qos1_publish("t", 2), &codec).await.unwrap();
    for id in 1..=2 {
        assert_eq!(
            recv_pkt(&io, &codec).await,
            Decoded::Packet(Packet::PublishAck { packet_id: pid(id) }, 2)
        );
    }
    assert_eq!(max.lock().unwrap().1, 2);
    Ok(())
}

/// STATEMENT: Non-connect first packets and malformed handshakes close only the offending server connection.
///
/// HOW:
/// - Send a ping, disconnect, publish, and invalid bytes as the first packet on separate connections and assert end of stream.
/// - Drop a connection during handshake, then complete a fresh handshake and verify a ping response.
#[ntex::test]
async fn test_first_packet_is_not_connect() -> std::io::Result<()> {
    let srv = server::test_server(async |_| {
        MqttServer::new(async |_: Publish| Ok::<_, TestError>(())).build(connect)
    });

    for first in [
        Encoded::Packet(Packet::PingRequest),
        Encoded::Packet(Packet::Disconnect),
        Encoded::Publish(
            codec::Publish {
                payload_size: 1,
                ..pkt_publish()
            },
            Some(Bytes::from_static(b"\x00")),
        ),
    ] {
        let io = srv.connect().await.unwrap();
        let codec = codec::Codec::default();
        io.send(first, &codec).await.unwrap();
        assert_eq!(io.recv(&codec).await.unwrap(), None);
    }

    // CONNECT rejected by the decoder, no CONNACK is sent for a generic decode error
    let io = srv.connect().await.unwrap();
    let codec = codec::Codec::default();
    io.encode_slice(b"\x00\x00").unwrap();
    assert_eq!(io.recv(&codec).await.unwrap(), None);

    // peer disconnects during handshake, the server keeps accepting connections
    drop(srv.connect().await.unwrap());
    let (io, codec) = handshake(&srv).await;
    io.send(Encoded::Packet(Packet::PingRequest), &codec)
        .await
        .unwrap();
    assert_eq!(
        recv_pkt(&io, &codec).await,
        Decoded::Packet(Packet::PingResponse, 0)
    );
    Ok(())
}

/// STATEMENT: The client connector distinguishes handshake closure and unexpected packets and supports a custom transport connector.
///
/// HOW:
/// - Use raw servers that close before `CONNACK` or send a ping response or publish instead, checking disconnection and protocol errors.
/// - Connect through a custom connector, check debug output and the absent session flag, then use `into_inner` to exchange a raw ping.
#[ntex::test]
async fn test_connector_errors() -> std::io::Result<()> {
    // peer closes the connection without CONNACK
    let srv = raw_server(async |io: ntex::io::Io, _| {
        let _ = io.shutdown().await;
    });
    let err = try_connect_client(client::Connect::new(srv.addr()).client_id("user"))
        .await
        .err()
        .unwrap();
    assert!(
        matches!(&*err, client::MqttClientError::Disconnected(None)),
        "{err:?}"
    );

    // server sends a packet other than CONNACK
    for first in [
        Encoded::Packet(Packet::PingResponse),
        Encoded::Publish(
            codec::Publish {
                payload_size: 1,
                ..pkt_publish()
            },
            Some(Bytes::from_static(b"\x00")),
        ),
    ] {
        let srv = raw_server(move |io: ntex::io::Io, codec: codec::Codec| {
            let first = first.clone();
            async move {
                io.send(first, &codec).await.unwrap();
                sleep(Millis(300)).await;
            }
        });
        let err = try_connect_client(client::Connect::new(srv.addr()).client_id("user"))
            .await
            .err()
            .unwrap();
        assert!(
            matches!(&*err, client::MqttClientError::Protocol(_)),
            "{err:?}"
        );
    }

    // custom connector
    let srv = server::test_server(async |_| {
        MqttServer::new(async |_: Publish| Ok::<_, TestError>(())).build(connect)
    });
    let calls = Rc::new(Cell::new(0));
    let calls2 = calls.clone();
    let connector = client::MqttConnector::new().connector(fn_service(
        async move |msg: ntex::connect::Connect<SocketAddr>| {
            calls2.set(calls2.get() + 1);
            Pipeline::new(SharedCfg::default(), ntex::connect::Connector::default())
                .call(msg)
                .await
        },
    ));
    assert!(format!("{connector:?}").contains("v3::MqttConnector"));
    let client = Pipeline::new(SharedCfg::default(), connector)
        .call(client::Connect::new(srv.addr()).client_id("user"))
        .await
        .unwrap();
    assert_eq!(calls.get(), 1);
    assert!(!client.session_present());

    // negotiated io can be used directly
    let (io, codec) = client.into_inner();
    io.send(Encoded::Packet(Packet::PingRequest), &codec)
        .await
        .unwrap();
    assert_eq!(
        io.recv(&codec).await.unwrap(),
        Some(Decoded::Packet(Packet::PingResponse, 0))
    );
    Ok(())
}

/// Starts a server that sends each configured topic and QoS sequentially for every incoming publish.
fn publisher_server(topics: &'static [(&'static str, QoS)]) -> server::TestServer {
    server::test_server(async move |_| {
        MqttServer::new(async move |ses: &Session<St>| {
            let sink = ses.sink().clone();
            Ok::<_, Infallible>(fn_service(async move |_: Publish| {
                for (topic, qos) in topics {
                    let pub_ = sink.publish(*topic);
                    let payload = Bytes::from_static(b"data");
                    match qos {
                        QoS::AtMostOnce => pub_.send_at_most_once(payload).await?,
                        QoS::AtLeastOnce => pub_.send_at_least_once(payload).await?,
                        QoS::ExactlyOnce => {
                            pub_.send_exactly_once(payload).await?.release().await?
                        }
                    }
                }
                Ok::<_, TestError>(())
            }))
        })
        .build(connect)
    })
}

/// STATEMENT: The client router dispatches matching resources, falls back to the protocol service, and closes on resource failure.
///
/// HOW:
/// - Trigger publishes for two resources, an unmatched topic, and a failing resource.
/// - Assert the first three topics produce the expected ordered routing log and the final failure closes the sink.
#[ntex::test]
async fn test_client_router() -> std::io::Result<()> {
    let srv = publisher_server(&[
        ("topic/one", QoS::AtLeastOnce),
        ("other", QoS::AtMostOnce),
        ("unrouted", QoS::AtLeastOnce),
        ("fail", QoS::AtMostOnce),
    ]);

    let client = connect_client(srv.addr()).await;
    let sink = client.sink();
    let log = Rc::new(RefCell::new(Vec::new()));
    let (l1, l2, l3) = (log.clone(), log.clone(), log.clone());

    let router = client
        .resource(
            "topic/{id}",
            fn_service(move |p: Publish| {
                let log = l1.clone();
                async move {
                    log.borrow_mut()
                        .push(format!("res:{}", p.topic().get("id").unwrap()));
                    Ok::<_, TestError>(())
                }
            }),
        )
        .resource(
            "other",
            fn_service(move |p: Publish| {
                let log = l2.clone();
                async move {
                    log.borrow_mut().push(format!("res:{}", p.publish_topic()));
                    Ok::<_, TestError>(())
                }
            }),
        )
        .resource(
            "fail",
            fn_service(async |_: Publish| Err::<(), _>(TestError)),
        );
    assert!(format!("{router:?}").contains("v3::ClientRouter"));

    ntex::rt::spawn(async move {
        let _ = router
            .start(fn_service(move |msg: client::ProtocolMessage| {
                let log = l3.clone();
                async move {
                    if let client::ProtocolMessage::Publish(p) = &msg {
                        log.borrow_mut().push(format!("proto:{}", p.packet().topic));
                    }
                    Ok::<_, TestError>(msg.ack())
                }
            }))
            .await;
    });

    sink.publish("trigger")
        .send_at_most_once(Bytes::new())
        .await
        .unwrap();
    for _ in 0..100 {
        if log.borrow().len() == 3 {
            break;
        }
        sleep(Millis(10)).await;
    }
    assert_eq!(*log.borrow(), ["res:one", "res:other", "proto:unrouted"]);

    // a failing resource closes the connection
    for _ in 0..100 {
        if !sink.is_open() {
            break;
        }
        sleep(Millis(10)).await;
    }
    assert!(!sink.is_open());
    Ok(())
}

/// STATEMENT: The default client router handles a routed QoS 2 publish but closes on an unrouted publish.
///
/// HOW:
/// - Trigger a QoS 2 publish to a parameterized resource followed by an unmatched QoS 0 publish.
/// - Assert only the matched topic is recorded and the client sink closes.
#[ntex::test]
async fn test_client_router_default() -> std::io::Result<()> {
    let srv = publisher_server(&[("topic/x", QoS::ExactlyOnce), ("unrouted", QoS::AtMostOnce)]);

    let client = connect_client(srv.addr()).await;
    let sink = client.sink();
    let log = Rc::new(RefCell::new(Vec::new()));
    let log2 = log.clone();
    ntex::rt::spawn(
        client
            .resource(
                "topic/{id}",
                fn_service(move |p: Publish| {
                    let log = log2.clone();
                    async move {
                        log.borrow_mut().push(p.publish_topic().to_owned());
                        Ok::<_, TestError>(())
                    }
                }),
            )
            .start_default(),
    );

    sink.publish("trigger")
        .send_at_most_once(Bytes::new())
        .await
        .unwrap();

    // the unrouted publish closes the connection
    for _ in 0..100 {
        if !sink.is_open() {
            break;
        }
        sleep(Millis(10)).await;
    }
    assert!(!sink.is_open());
    assert_eq!(*log.borrow(), ["topic/x"]);
    Ok(())
}

/// STATEMENT: The client control service receives a peer-gone stop notification when the server closes.
///
/// HOW:
/// - Have the server force-close its sink shortly after accepting the connection.
/// - Run `start_with_control` and assert it returns successfully while recording a `PeerGone` stop reason.
#[ntex::test]
async fn test_client_start_with_control() -> std::io::Result<()> {
    let srv = server::test_server(async |_| {
        MqttServer::new(async |_: Publish| Ok::<_, TestError>(())).build(async |msg: Connect| {
            let sink = msg.sink();
            ntex::rt::spawn(async move {
                sleep(Millis(100)).await;
                sink.force_close();
            });
            Ok::<_, ()>(msg.ack(St, false))
        })
    });

    let client = connect_client(srv.addr()).await;
    let stopped = Rc::new(RefCell::new(None));
    let stopped2 = stopped.clone();

    let res = client
        .start_with_control(
            fn_service(async |msg: client::ProtocolMessage| Ok::<_, TestError>(msg.ack())),
            fn_service(move |msg: Control<TestError>| {
                let stopped = stopped2.clone();
                async move {
                    if let Control::Stop(reason) = &msg {
                        *stopped.borrow_mut() = Some(format!("{reason:?}"));
                    }
                    Ok::<_, TestError>(None)
                }
            }),
        )
        .await;
    assert!(res.is_ok(), "{res:?}");
    assert!(
        stopped.borrow().as_deref().unwrap().starts_with("PeerGone"),
        "{:?}",
        stopped.borrow()
    );
    Ok(())
}

/// STATEMENT: A control service of a client router gets the reason the connection stopped, and
/// its error is returned to the caller.
///
/// HOW:
/// - Use a raw server that sends a routed and an unrouted publish, then a `PINGREQ`, which a
///   server must not send.
/// - Run the router with `start_with_control` and a control service that fails on `Stop`.
/// - Assert the services called, the `UnexpectedPacket` reason, and the returned service error.
#[ntex::test]
async fn test_client_router_start_with_control() {
    let srv = raw_server(async |io: ntex::io::Io, codec: codec::Codec| {
        io.send(connect_ack(), &codec).await.unwrap();
        for topic in ["routed", "other"] {
            let pkt = codec::Publish {
                qos: QoS::AtMostOnce,
                topic: ByteString::from_static(topic),
                packet_id: None,
                ..pkt_publish()
            };
            io.send(Encoded::Publish(pkt, Some(Bytes::new())), &codec)
                .await
                .unwrap();
        }
        io.send(Encoded::Packet(Packet::PingRequest), &codec)
            .await
            .unwrap();
        let _ = io.recv(&codec).await;
    });

    let client = connect_client(srv.addr()).await;
    let log = Rc::new(RefCell::new(Vec::new()));
    let (log2, log3, log4) = (log.clone(), log.clone(), log.clone());
    let run = client
        .resource("routed", async move |p: Publish| {
            log2.borrow_mut()
                .push(format!("route {}", p.publish_topic()));
            Ok::<_, TestError>(())
        })
        .start_with_control(
            fn_service(async move |msg: client::ProtocolMessage| match msg {
                client::ProtocolMessage::Publish(p) => {
                    let topic = p.packet().topic.clone();
                    log3.borrow_mut().push(format!("protocol {topic}"));
                    Ok::<_, TestError>(p.ack())
                }
                msg => panic!("{msg:?}"),
            }),
            fn_service(async move |msg: Control<TestError>| {
                assert!(
                    matches!(&msg, Control::Stop(Reason::Protocol(err))
                        if format!("{err:?}").contains("UnexpectedPacket")),
                    "{msg:?}"
                );
                log4.borrow_mut().push("stop".to_owned());
                Err::<Option<Encoded>, _>("stopped")
            }),
        );
    let res = ntex::time::timeout(Millis(5000), run).await.unwrap();
    assert!(
        matches!(res, Err(ntex_mqtt::error::MqttError::Service("stopped"))),
        "{res:?}"
    );
    assert_eq!(*log.borrow(), ["route routed", "protocol other", "stop"]);
}

/// STATEMENT: The server protocol service can explicitly acknowledge subscriptions, unsubscriptions, and QoS 2 releases.
///
/// HOW:
/// - Reject one subscription filter and confirm another at QoS 2, then assert the returned status codes.
/// - Unsubscribe both filters and complete a QoS 2 publish and release.
/// - Assert the logged subscription and unsubscription sizes, filter count, and release identifier.
#[ntex::test]
async fn test_proto_subscribe_unsubscribe() -> std::io::Result<()> {
    let log = Arc::new(Mutex::new(Vec::new()));
    let log2 = log.clone();

    let srv = server::TestServerBuilder::new(async move |_| {
        let log = log2.clone();
        MqttServer::new(async |_: Publish| Ok::<_, TestError>(()))
            .protocol(fn_service(move |msg: ProtocolMessage| {
                let log = log.clone();
                async move {
                    Ok::<_, TestError>(match msg {
                        ProtocolMessage::Subscribe(mut msg) => {
                            log.lock()
                                .unwrap()
                                .push(format!("sub:{}", msg.packet_size()));
                            let iter = msg.iter_mut();
                            assert!(format!("{iter:?}").contains("SubscribeIter"));
                            for mut sub in iter {
                                if sub.topic().as_ref() == "bad" {
                                    sub.fail();
                                } else {
                                    sub.confirm(sub.qos());
                                }
                            }
                            msg.ack()
                        }
                        ProtocolMessage::Unsubscribe(msg) => {
                            log.lock().unwrap().push(format!(
                                "unsub:{}:{}",
                                msg.packet_size(),
                                msg.iter().count()
                            ));
                            msg.ack()
                        }
                        ProtocolMessage::PublishRelease(msg) => {
                            log.lock().unwrap().push(format!("pubrel:{}", msg.id()));
                            msg.ack()
                        }
                        msg => {
                            log.lock().unwrap().push(format!("{msg:?}"));
                            msg.ack()
                        }
                    })
                }
            }))
            .build(connect)
    })
    .config(SharedCfg::new("MQTT").add(MqttServiceConfig::new().set_max_qos(QoS::ExactlyOnce)))
    .start();

    let client = connect_client(srv.addr()).await;
    let sink = client.sink();
    ntex::rt::spawn(client.start_default());

    let codes = sink
        .subscribe()
        .topic_filter(ByteString::from_static("bad"), QoS::AtLeastOnce)
        .topic_filter(ByteString::from_static("good"), QoS::ExactlyOnce)
        .send()
        .await
        .unwrap();
    assert_eq!(
        codes,
        vec![
            codec::SubscribeReturnCode::Failure,
            codec::SubscribeReturnCode::Success(QoS::ExactlyOnce)
        ]
    );

    sink.unsubscribe()
        .topic_filter(ByteString::from_static("bad"))
        .topic_filter(ByteString::from_static("good"))
        .send()
        .await
        .unwrap();

    sink.publish("t")
        .send_exactly_once(Bytes::from_static(b"d"))
        .await
        .unwrap()
        .release()
        .await
        .unwrap();

    assert_eq!(*log.lock().unwrap(), ["sub:15", "unsub:13:2", "pubrel:3"]);
    sink.close();
    Ok(())
}

/// STATEMENT: Generic protocol acknowledgement does not support subscribe or unsubscribe messages.
///
/// HOW:
/// - Use a server protocol service that always calls `ProtocolMessage::ack`.
/// - Send subscribe and unsubscribe requests on separate client connections and assert each fails as disconnected with a closed sink.
#[ntex::test]
async fn test_proto_ack_not_supported() -> std::io::Result<()> {
    let srv = server::test_server(async |_| {
        MqttServer::new(async |_: Publish| Ok::<_, TestError>(()))
            .protocol(async |msg: ProtocolMessage| Ok::<_, TestError>(msg.ack()))
            .build(connect)
    });

    for subscribe in [true, false] {
        let client = connect_client(srv.addr()).await;
        let sink = client.sink();
        ntex::rt::spawn(client.start_default());

        let res = if subscribe {
            sink.subscribe()
                .topic_filter(ByteString::from_static("t"), QoS::AtMostOnce)
                .send()
                .await
                .map(|_| ())
        } else {
            sink.unsubscribe()
                .topic_filter(ByteString::from_static("t"))
                .send()
                .await
        };
        assert_eq!(res, Err(v3::error::SendPacketError::Disconnected));
        assert!(!sink.is_open());
    }
    Ok(())
}

/// STATEMENT: Client and router run variants support keep-alive pings and sink closure.
///
/// HOW:
/// - Start four clients with one-second keep-alive intervals using direct and routed run methods, including custom control.
/// - Wait until the server receives a ping from each of them and assert all sinks remain open.
/// - Close all sinks and assert every run method returns.
#[ntex::test]
async fn test_client_keepalive_variants() -> std::io::Result<()> {
    let pings = Arc::new(Mutex::new([0; 4]));
    let pings2 = pings.clone();

    let srv = server::test_server(async move |_| {
        let pings = pings2.clone();
        MqttServer::new(async |_: Publish| Ok::<_, TestError>(()))
            .protocol(async move |con: &Session<usize>| {
                let (idx, pings) = (**con, pings.clone());
                Ok::<_, Infallible>(fn_service(async move |msg: ProtocolMessage| {
                    if let ProtocolMessage::Ping(msg) = msg {
                        pings.lock().unwrap()[idx] += 1;
                        Ok::<_, TestError>(msg.ack())
                    } else {
                        Ok(msg.disconnect())
                    }
                }))
            })
            .build(async |con: Connect| {
                let idx = con.packet().client_id.parse::<usize>().unwrap();
                Ok::<_, ()>(con.ack(idx, false))
            })
    });

    let proto = || fn_service(async |msg: client::ProtocolMessage| Ok::<_, TestError>(msg.ack()));
    let publish = || fn_service(async |_: Publish| Ok::<_, TestError>(()));
    let stopped = Rc::new(RefCell::new(Vec::new()));
    let mut sinks = Vec::new();
    for idx in 0..4 {
        let client = try_connect_client(
            client::Connect::new(srv.addr())
                .client_id(ByteString::from(idx.to_string()))
                .keep_alive(Seconds(1)),
        )
        .await
        .unwrap();
        sinks.push(client.sink());

        let stopped = stopped.clone();
        ntex::rt::spawn(async move {
            match idx {
                0 => client.start(proto()).await.unwrap(),
                1 => client
                    .start_with_control(proto(), fn_service(async |_| Ok::<_, TestError>(None)))
                    .await
                    .unwrap(),
                2 => client.resource("t", publish()).start_default().await,
                _ => client
                    .resource("t", publish())
                    .start(proto())
                    .await
                    .unwrap(),
            }
            stopped.borrow_mut().push(idx);
        });
    }

    wait_until(|| pings.lock().unwrap().iter().all(|cnt| *cnt > 0)).await;
    assert!(sinks.iter().all(|s| s.is_open()));
    assert!(stopped.borrow().is_empty());

    sinks.iter().for_each(|s| s.close());
    wait_until(|| stopped.borrow().len() == 4).await;
    assert!(sinks.iter().all(|s| !s.is_open()));
    Ok(())
}

/// STATEMENT: A client closes when its keep-alive ping is not acknowledged in time.
///
/// HOW:
/// - Use a raw server that accepts the handshake, never answers, and keeps the connection open until the client closes it.
/// - Start a client with a one-second keep-alive interval and wait until the server sees the connection closed.
/// - Assert the client sink is closed and exactly one ping was sent before `DISCONNECT`.
#[ntex::test]
async fn test_client_keepalive_no_pingresp() -> std::io::Result<()> {
    let log = Arc::new(Mutex::new(Vec::new()));
    let log2 = log.clone();
    let closed = Arc::new(AtomicBool::new(false));
    let closed2 = closed.clone();
    let srv = raw_server(move |io: ntex::io::Io, codec: codec::Codec| {
        let (log, closed) = (log2.clone(), closed2.clone());
        async move {
            io.send(connect_ack(), &codec).await.unwrap();
            while let Ok(Some(Decoded::Packet(pkt, _))) = io.recv(&codec).await {
                log.lock().unwrap().push(pkt);
            }
            closed.store(true, Relaxed);
        }
    });

    let client = try_connect_client(
        client::Connect::new(srv.addr())
            .client_id("user")
            .keep_alive(Seconds(1)),
    )
    .await
    .unwrap();
    let sink = client.sink();
    ntex::rt::spawn(client.start_default());

    wait_until(|| closed.load(Relaxed)).await;
    assert!(!sink.is_open());
    assert_eq!(
        *log.lock().unwrap(),
        [Packet::PingRequest, Packet::Disconnect]
    );
    Ok(())
}

/// Builds an accepted `CONNACK` with no existing session.
fn connect_ack() -> Encoded {
    Encoded::Packet(Packet::ConnectAck(codec::ConnectAck {
        session_present: false,
        return_code: codec::ConnectAckReason::ConnectionAccepted,
    }))
}

/// Encodes packets into one byte buffer, panicking if any packet cannot be encoded.
fn encode_pkts(pkts: Vec<Encoded>) -> Bytes {
    let codec = codec::Codec::default();
    let mut buf = BytePages::default();
    for pkt in pkts {
        codec.encode(pkt, &mut buf).unwrap();
    }
    buf.freeze()
}

/// Runs a client against a raw server sending `data` after `CONNACK` and returns the formatted stop reason.
/// The protocol service waits for `delay` on each message so later packets may be dispatched concurrently.
async fn client_stop_reason(data: Bytes, delay: Millis) -> String {
    let srv = raw_server(move |io: ntex::io::Io, codec: codec::Codec| {
        let data = data.clone();
        async move {
            io.send(connect_ack(), &codec).await.unwrap();
            let _ = io.encode_slice(&data);
            sleep(Millis(300)).await;
        }
    });

    let client = connect_client(srv.addr()).await;
    let reason = Rc::new(RefCell::new(String::new()));
    let reason2 = reason.clone();
    let _ = client
        .start_with_control(
            fn_service(async move |msg: client::ProtocolMessage| {
                sleep(delay).await;
                Ok::<_, TestError>(msg.ack())
            }),
            fn_service(move |msg: Control<TestError>| {
                let reason = reason2.clone();
                async move {
                    if let Control::Stop(r) = &msg {
                        *reason.borrow_mut() = format!("{r:?}");
                    }
                    Ok::<_, TestError>(None)
                }
            }),
        )
        .await;
    reason.take()
}

/// STATEMENT: The client reports invalid incoming packets while accepting permitted redelivery and unknown releases.
///
/// HOW:
/// - Send invalid publish topics, server-forbidden packets, unmatched acknowledgements, an early release, and a reused packet identifier.
/// - Assert each dispatcher stop reason contains the expected protocol error.
/// - Send a duplicate QoS 1 publish and an unknown `PUBREL`, then assert the client stops only when the peer is gone.
#[ntex::test]
async fn test_client_protocol_errors() -> std::io::Result<()> {
    let publish = |topic, id, dup, qos| {
        Encoded::Publish(
            codec::Publish {
                dup,
                qos,
                topic: ByteString::from_static(topic),
                packet_id: NonZeroU16::new(id),
                ..pkt_publish()
            },
            None,
        )
    };

    let cases: Vec<(Bytes, Millis, &str)> = vec![
        // wildcards are not allowed in a publish topic
        (
            Bytes::from_static(b"\x30\x05\x00\x03a/#"),
            Millis::ZERO,
            "Pub_3_3_2_2",
        ),
        // packets of these types are never sent by a server
        (
            encode_pkts(vec![Encoded::Packet(Packet::PingRequest)]),
            Millis::ZERO,
            "UnexpectedPacket { packet_type: 192",
        ),
        (
            encode_pkts(vec![Encoded::Packet(Packet::Unsubscribe {
                packet_id: pid(1),
                topic_filters: vec![ByteString::from_static("t")],
            })]),
            Millis::ZERO,
            "UnexpectedPacket { packet_type: 162",
        ),
        // acks for packets that were never sent
        (
            encode_pkts(vec![Encoded::Packet(Packet::PublishAck {
                packet_id: pid(5),
            })]),
            Millis::ZERO,
            "ack with a packet id that is not in flight",
        ),
        (
            encode_pkts(vec![Encoded::Packet(Packet::PublishComplete {
                packet_id: pid(5),
            })]),
            Millis::ZERO,
            "ack with a packet id that is not in flight",
        ),
        (
            encode_pkts(vec![Encoded::Packet(Packet::PublishReceived {
                packet_id: pid(5),
            })]),
            Millis::ZERO,
            "ack with a packet id that is not in flight",
        ),
        (
            encode_pkts(vec![Encoded::Packet(Packet::SubscribeAck {
                packet_id: pid(5),
                status: vec![codec::SubscribeReturnCode::Success(QoS::AtMostOnce)],
            })]),
            Millis::ZERO,
            "ack with a packet id that is not in flight",
        ),
        (
            encode_pkts(vec![Encoded::Packet(Packet::UnsubscribeAck {
                packet_id: pid(5),
            })]),
            Millis::ZERO,
            "ack with a packet id that is not in flight",
        ),
        // PUBREL before PUBREC
        (
            encode_pkts(vec![
                publish("a", 1, false, QoS::AtLeastOnce),
                Encoded::Packet(Packet::PublishRelease { packet_id: pid(1) }),
            ]),
            Millis(50),
            "PublishRelease packet before PublishReceived",
        ),
        // duplicated packet id
        (
            encode_pkts(vec![
                publish("a", 1, false, QoS::ExactlyOnce),
                publish("a", 1, false, QoS::AtLeastOnce),
            ]),
            Millis::ZERO,
            "PacketId_2_2_1_3_Pub",
        ),
    ];

    for (data, delay, expect) in cases {
        let reason = client_stop_reason(data, delay).await;
        assert!(
            reason.contains(expect),
            "{reason:?} does not match {expect}"
        );
    }

    // re-delivered publishes and an unknown PUBREL are not errors,
    // the client stops when the server is gone
    let reason = client_stop_reason(
        encode_pkts(vec![
            publish("a", 1, false, QoS::AtLeastOnce),
            publish("a", 1, true, QoS::AtLeastOnce),
            Encoded::Packet(Packet::PublishRelease { packet_id: pid(9) }),
        ]),
        Millis(50),
    )
    .await;
    assert!(reason.starts_with("PeerGone"), "{reason:?}");
    Ok(())
}

/// STATEMENT: A server connection closed by a client's `DISCONNECT` has the `CloseReason::PeerGone` reason.
///
/// HOW:
/// - Run the server over an in-memory transport and send `CONNECT` followed by `DISCONNECT`.
/// - Verify the server completes and compare the close reason.
#[ntex::test]
async fn test_disconnect_close_reason() {
    let (client, server) = IoTest::create();
    client.remote_buffer_cap(1024);
    let io = ntex::io::Io::new(server, SharedCfg::new("MQTT"));
    let io_ref = io.get_ref();
    let srv = Pipeline::new(
        (),
        MqttServer::new(async |_: Publish| Ok::<_, TestError>(())).build(connect),
    );
    client.write(encode_pkts(vec![
        Encoded::Packet(codec::Connect::default().client_id("user").into()),
        Encoded::Packet(Packet::Disconnect),
    ]));
    ntex::time::timeout(Millis(5000), srv.call(io.boxed()))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(io_ref.close_reason(), Some(CloseReason::PeerGone));
}

/// STATEMENT: Generic server protocol acknowledgements answer pings and releases, while disconnect responses close the connection.
///
/// HOW:
/// - Use `ProtocolMessage::ack` to verify `PINGRESP`, the QoS 2 acknowledgement exchange, and closure on `DISCONNECT`.
/// - Use `ProtocolMessage::disconnect` on a second connection and assert a ping closes it without a response.
#[ntex::test]
async fn test_proto_generic_ack_disconnect() -> std::io::Result<()> {
    let proto_server = |ack: bool| {
        server::TestServerBuilder::new(async move |_| {
            MqttServer::new(async |_: Publish| Ok::<_, TestError>(()))
                .protocol(move |msg: ProtocolMessage| async move {
                    Ok::<_, TestError>(if ack { msg.ack() } else { msg.disconnect() })
                })
                .build(connect)
        })
        .config(SharedCfg::new("MQTT").add(MqttServiceConfig::new().set_max_qos(QoS::ExactlyOnce)))
        .start()
    };

    // generic ack: PINGREQ -> PINGRESP, PUBREL -> PUBCOMP, DISCONNECT -> close
    let srv = proto_server(true);
    let (io, codec) = handshake(&srv).await;

    io.send(Encoded::Packet(Packet::PingRequest), &codec)
        .await
        .unwrap();
    assert_eq!(
        recv_pkt(&io, &codec).await,
        Decoded::Packet(Packet::PingResponse, 0)
    );

    io.send(
        Encoded::Publish(
            codec::Publish {
                qos: QoS::ExactlyOnce,
                ..pkt_publish()
            },
            None,
        ),
        &codec,
    )
    .await
    .unwrap();
    assert_eq!(
        recv_pkt(&io, &codec).await,
        Decoded::Packet(Packet::PublishReceived { packet_id: pid(1) }, 2)
    );
    io.send(
        Encoded::Packet(Packet::PublishRelease { packet_id: pid(1) }),
        &codec,
    )
    .await
    .unwrap();
    assert_eq!(
        recv_pkt(&io, &codec).await,
        Decoded::Packet(Packet::PublishComplete { packet_id: pid(1) }, 2)
    );

    io.send(Encoded::Packet(Packet::Disconnect), &codec)
        .await
        .unwrap();
    assert!(
        ntex::time::timeout(Millis(1000), io.recv(&codec))
            .await
            .unwrap()
            .unwrap()
            .is_none()
    );

    // generic disconnect: the connection is closed without a response
    let srv = proto_server(false);
    let (io, codec) = handshake(&srv).await;
    io.send(Encoded::Packet(Packet::PingRequest), &codec)
        .await
        .unwrap();
    assert!(
        ntex::time::timeout(Millis(1000), io.recv(&codec))
            .await
            .unwrap()
            .unwrap()
            .is_none()
    );
    Ok(())
}

/// Builds raw `PUBLISH` bytes for test topics and remaining lengths below 128 bytes.
fn publish_bytes(topic: &str, id: u16, dup: bool, qos: QoS, payload: &[u8]) -> Bytes {
    let mut pkt = vec![0x30 | ((qos as u8) << 1) | ((dup as u8) << 3)];
    let mut rest = vec![0u8, topic.len() as u8];
    rest.extend_from_slice(topic.as_bytes());
    if qos != QoS::AtMostOnce {
        rest.extend_from_slice(&id.to_be_bytes());
    }
    rest.extend_from_slice(payload);
    pkt.push(rest.len() as u8);
    pkt.extend_from_slice(&rest);
    Bytes::from(pkt)
}

/// STATEMENT: Client payload handling determines whether a streamed publish is acknowledged, closed, or disconnected.
///
/// HOW:
/// - Send a ten-byte QoS 1 payload from a raw server in three parts.
/// - Run client handlers that read the payload, skip it, or fail before consuming it.
/// - Assert the respective `PUBACK`, connection closure, or `DISCONNECT`, successful dispatcher completion, and the collected bytes in the read case.
#[ntex::test]
async fn test_client_payload_stream() -> std::io::Result<()> {
    // "read": payload is consumed and acked, "skip": payload is dropped,
    // "err": protocol service fails while the payload is still incomplete
    for (mode, expect) in [("read", "ack"), ("skip", "closed"), ("err", "disconnect")] {
        let log = Arc::new(Mutex::new(String::new()));
        let log2 = log.clone();
        let srv = raw_server(move |io: ntex::io::Io, codec: codec::Codec| {
            let log = log2.clone();
            async move {
                io.send(connect_ack(), &codec).await.unwrap();
                // the payload is delivered in three parts
                let data = publish_bytes("t", 1, false, QoS::AtLeastOnce, b"0123456789");
                for part in [
                    &data[..data.len() - 6],
                    &data[data.len() - 6..data.len() - 3],
                    &data[data.len() - 3..],
                ] {
                    let _ = io.encode_slice(part);
                    sleep(Millis(30)).await;
                }

                let res = match ntex::time::timeout(Millis(1000), io.recv(&codec)).await {
                    Ok(Ok(Some(Decoded::Packet(Packet::PublishAck { .. }, _)))) => "ack",
                    Ok(Ok(Some(Decoded::Packet(Packet::Disconnect, _)))) => "disconnect",
                    // the client closes the connection, possibly with a reset
                    Ok(Ok(None)) | Ok(Err(_)) => "closed",
                    res => Box::leak(format!("{res:?}").into_boxed_str()),
                };
                *log.lock().unwrap() = res.to_string();
            }
        });

        let payload = Rc::new(RefCell::new(Bytes::new()));
        let payload2 = payload.clone();
        let client = connect_client(srv.addr()).await;
        let res = client
            .start(fn_service(move |msg: client::ProtocolMessage| {
                let payload = payload2.clone();
                async move {
                    let client::ProtocolMessage::Publish(p) = msg else {
                        return Ok(msg.ack());
                    };
                    match mode {
                        "read" => {
                            *payload.borrow_mut() = p.read_all().await.unwrap();
                            Ok(p.ack())
                        }
                        "skip" => Ok(p.ack()),
                        _ => Err(TestError),
                    }
                }
            }))
            .await;

        assert!(res.is_ok(), "{mode}: {res:?}");
        for _ in 0..100 {
            if !log.lock().unwrap().is_empty() {
                break;
            }
            sleep(Millis(10)).await;
        }
        assert_eq!(*log.lock().unwrap(), expect, "{mode}");
        if mode == "read" {
            assert_eq!(payload.borrow().as_ref(), b"0123456789");
        }
    }
    Ok(())
}

/// STATEMENT: The default server protocol service answers pings but closes on unsupported subscriptions.
///
/// HOW:
/// - Send a ping and assert its response, then publish and verify its acknowledgement and mutable retain flag.
/// - Send a subscription and assert the connection closes within the timeout.
#[ntex::test]
async fn test_default_proto_service() -> std::io::Result<()> {
    let retained = Arc::new(Mutex::new(false));
    let retained2 = retained.clone();
    let srv = server::test_server(async move |_| {
        let retained = retained2.clone();
        MqttServer::new(move |mut p: Publish| {
            let retained = retained.clone();
            async move {
                // the packet can be modified in place
                p.packet_mut().retain = true;
                *retained.lock().unwrap() = p.packet().retain;
                Ok::<_, TestError>(())
            }
        })
        .build(connect)
    });

    let (io, codec) = handshake(&srv).await;
    io.send(Encoded::Packet(Packet::PingRequest), &codec)
        .await
        .unwrap();
    assert_eq!(
        recv_pkt(&io, &codec).await,
        Decoded::Packet(Packet::PingResponse, 0)
    );

    io.send(qos1_publish("t", 1), &codec).await.unwrap();
    assert_eq!(
        recv_pkt(&io, &codec).await,
        Decoded::Packet(Packet::PublishAck { packet_id: pid(1) }, 2)
    );
    assert!(*retained.lock().unwrap());

    // subscribe is not supported by the default service
    io.send(
        Encoded::Packet(Packet::Subscribe {
            packet_id: pid(2),
            topic_filters: vec![(ByteString::from_static("t"), QoS::AtMostOnce)],
        }),
        &codec,
    )
    .await
    .unwrap();
    assert!(
        ntex::time::timeout(Millis(1000), io.recv(&codec))
            .await
            .unwrap()
            .unwrap()
            .is_none()
    );
    Ok(())
}

/// STATEMENT: The client discards duplicate streamed payloads while preserving QoS-specific acknowledgement behavior.
///
/// HOW:
/// - Send a publish and then a duplicate with a payload split across writes.
/// - Delay QoS 1 handling to overlap the duplicate, and test QoS 2 after its first receipt.
/// - Assert the handler receives only the first publish and the dispatcher completes successfully.
/// - Assert one `PUBACK` for QoS 1, and two `PUBREC` replies for QoS 2.
#[ntex::test]
async fn test_client_redelivered_payload() -> std::io::Result<()> {
    // `QoS 1` is re-delivered while the first delivery is still handled,
    // `QoS 2` is re-delivered after it has been acked with PUBREC
    for (qos, delay, expect) in [
        (QoS::AtLeastOnce, Millis(300), vec!["PublishAck"]),
        (
            QoS::ExactlyOnce,
            Millis::ZERO,
            vec!["PublishReceived", "PublishReceived"],
        ),
    ] {
        let log = Arc::new(Mutex::new(Vec::new()));
        let log2 = log.clone();
        let srv = raw_server(move |io: ntex::io::Io, codec: codec::Codec| {
            let log = log2.clone();
            async move {
                io.send(connect_ack(), &codec).await.unwrap();
                let _ = io.encode_slice(&publish_bytes("t", 1, false, qos, b"0123456789"));
                sleep(Millis(100)).await;

                // re-delivery of the same packet id, the payload is incomplete
                let data = publish_bytes("t", 1, true, qos, b"0123456789");
                let _ = io.encode_slice(&data[..data.len() - 6]);
                sleep(Millis(50)).await;
                let _ = io.encode_slice(&data[data.len() - 6..]);

                while let Ok(Ok(Some(Decoded::Packet(pkt, _)))) =
                    ntex::time::timeout(Millis(500), io.recv(&codec)).await
                {
                    log.lock()
                        .unwrap()
                        .push(format!("{pkt:?}").split(' ').next().unwrap().to_string());
                }
            }
        });

        let handled = Rc::new(RefCell::new(Vec::new()));
        let handled2 = handled.clone();
        let client = connect_client(srv.addr()).await;
        let res = client
            .start(fn_service(move |msg: client::ProtocolMessage| {
                let handled = handled2.clone();
                async move {
                    if let client::ProtocolMessage::Publish(ref msg) = msg {
                        handled.borrow_mut().push(msg.packet().dup);
                    }
                    sleep(delay).await;
                    Ok::<_, TestError>(msg.ack())
                }
            }))
            .await;
        assert!(res.is_ok(), "{qos:?}: {res:?}");
        assert_eq!(*log.lock().unwrap(), expect, "{qos:?}");
        assert_eq!(*handled.borrow(), [false], "{qos:?}");
    }
    Ok(())
}
