//! Handlers of a connection that ends, every case runs with v3 and v5.

use std::io::{Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::{convert::Infallible, time::Duration, time::Instant};

use ntex::service::{Ctx, Pipeline, Service, cfg::SharedCfg, factory, fn_service};
use ntex::time::{Millis, sleep, timeout};
use ntex::{server, util::Bytes};

use ntex_mqtt::{Control, MqttServiceConfig, QoS, Reason};

/// Never completes within a test.
const HANGS: Millis = Millis(60_000);

/// Size of a message that does not fit into the socket buffers. Windows can accept one write of
/// any size, but no more output after that.
const LARGE: u32 = 16 * 1024 * 1024;

/// Empty session state.
struct St;

/// Service error of a failed publish handler.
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

/// Started, completed, and cancelled handlers in order.
#[derive(Clone, Default)]
struct Log(Arc<Mutex<Vec<String>>>);

impl Log {
    fn add(&self, msg: impl Into<String>) {
        self.0.lock().unwrap().push(msg.into());
    }

    fn get(&self) -> Vec<String> {
        self.0.lock().unwrap().clone()
    }

    /// Waits until the joined messages contain the text.
    async fn wait(&self, text: &str) {
        let res = timeout(Millis(10_000), async {
            while !self.get().join(", ").contains(text) {
                sleep(Millis(10)).await;
            }
        });
        assert!(res.await.is_ok(), "no {text:?} in {:?}", self.get());
    }

    /// Runs a handler for `delay`, records its cancellation.
    async fn run(&self, name: &str, delay: Millis) {
        struct Guard<'a>(&'a Log, String);

        impl Drop for Guard<'_> {
            fn drop(&mut self) {
                self.0.add(std::mem::take(&mut self.1));
            }
        }

        self.add(name);
        let mut guard = Guard(self, format!("{name} cancelled"));
        sleep(delay).await;
        guard.1 = format!("{name} done");
    }
}

/// Handler delays and client packets of a test case.
#[derive(Clone, Copy)]
struct Case {
    /// Packets sent at once after the connection is accepted.
    packets: &'static [Pkt],
    /// What the client does after the packets are sent.
    end: End,
    /// Value of `set_handle_qos_after_disconnect()`.
    handle_qos: Option<QoS>,
    /// The log is complete 100 ms after these messages.
    last: &'static str,
    /// Publish handler waits for the client after the `publish` time.
    waits: Option<Wait>,
    /// Time the handlers take.
    publish: Millis,
    subscribe: Millis,
    disconnect: Millis,
    /// Publish handler fails once it completes.
    publish_err: bool,
    /// Time until the protocol service is ready.
    not_ready: Millis,
    /// The server sends large messages until one enables write backpressure, the client does not
    /// read them. Time the backpressure handler takes.
    backpressure: Option<Millis>,
}

/// End of the client connection.
#[derive(Clone, Copy, Debug)]
enum End {
    Open,
    Close,
    HalfClose,
}

/// Packet from the client a publish handler waits for.
#[derive(Clone, Copy, Debug)]
enum Wait {
    Payload,
    Ack,
}

/// Packet sent by the client.
#[derive(Clone, Copy)]
enum Pkt {
    /// `QoS 0` publish.
    Publish,
    /// `QoS 1` publish.
    Publish1,
    /// `QoS 0` publish with the first 100 bytes of its payload.
    Partial,
    /// Rest of this payload, sent 100 ms after the packets before it.
    Rest,
    Subscribe,
    Disconnect,
}

impl Default for Case {
    fn default() -> Self {
        Case {
            packets: &[Pkt::Disconnect],
            end: End::Close,
            handle_qos: Some(QoS::ExactlyOnce),
            last: "stop",
            waits: None,
            publish: Millis::ZERO,
            subscribe: Millis::ZERO,
            disconnect: Millis(50),
            publish_err: false,
            not_ready: Millis::ZERO,
            backpressure: None,
        }
    }
}

/// Defines the server and the wire format of one protocol version.
macro_rules! version {
    ($ver:ident, ack: $ack:expr, accept: $accept:expr, connect: $connect:expr, connack: $connack:expr,
     publish: $publish:expr, publish1: $publish1:expr, partial: $partial:expr,
     subscribe: $subscribe:expr) => {
        mod $ver {
            use super::*;
            use ntex_mqtt::$ver::{
                Connect, MqttServer, ProtocolMessage, ProtocolMessageAck, Publish, Session, client,
            };

            /// Protocol service that is not ready for some time.
            struct Protocol {
                case: Case,
                log: Log,
                created: Instant,
            }

            impl<S: 'static> Service<S, ProtocolMessage> for Protocol {
                type Res = ProtocolMessageAck;
                type Error = TestError;

                async fn ready(&self, _: Ctx<'_, Self, S>) -> Result<(), TestError> {
                    while self.created.elapsed() < Duration::from(self.case.not_ready) {
                        sleep(Millis(10)).await;
                    }
                    Ok(())
                }

                async fn call(
                    &self,
                    msg: ProtocolMessage,
                    _: Ctx<'_, Self, S>,
                ) -> Result<ProtocolMessageAck, TestError> {
                    match msg {
                        ProtocolMessage::Subscribe(mut msg) => {
                            self.log.run("subscribe", self.case.subscribe).await;
                            for mut sub in &mut msg {
                                let _ = sub.confirm(QoS::AtMostOnce);
                            }
                            Ok(msg.ack())
                        }
                        ProtocolMessage::Disconnect(msg) => {
                            self.log.run("disconnect", self.case.disconnect).await;
                            Ok(msg.ack())
                        }
                        msg => Ok(msg.ack()),
                    }
                }
            }

            /// Runs the case until its last messages, returns the log.
            pub(super) async fn run(case: Case) -> String {
                let log = Log::default();
                let log2 = log.clone();

                let srv = server::TestServerBuilder::new(async move |_| {
                    let log = log2.clone();
                    let (log_pub, log_ctl) = (log.clone(), log.clone());

                    MqttServer::new(async move |con: &Session<St>| {
                        let (log, sink) = (log_pub.clone(), con.sink().clone());
                        Ok::<_, Infallible>(fn_service(async move |msg: Publish| {
                            log.run("publish", case.publish).await;
                            match case.waits {
                                None => (),
                                Some(Wait::Payload) => {
                                    log.add(format!(
                                        "{} bytes",
                                        msg.read_all().await.unwrap().len()
                                    ));
                                }
                                Some(Wait::Ack) => {
                                    let fut = sink.publish("t").send_at_least_once(Bytes::new());
                                    log.add(format!("{:?}", fut.await.unwrap_err()));
                                }
                            }
                            if case.publish_err {
                                Err(TestError)
                            } else {
                                Ok($ack(msg))
                            }
                        }))
                    })
                    .protocol(factory(async move |_: &_| {
                        Ok::<_, Infallible>(Protocol {
                            case,
                            log: log.clone(),
                            created: Instant::now(),
                        })
                    }))
                    .control(move |msg: Control<TestError>| {
                        let log = log_ctl.clone();
                        async move {
                            match msg {
                                Control::WrBackpressure(msg) => {
                                    let name = format!("backpressure {}", msg.enabled());
                                    log.run(&name, case.backpressure.unwrap_or_default()).await;
                                }
                                Control::Stop(Reason::PeerGone(_)) => log.add("stop"),
                                Control::Stop(Reason::Error(_)) => log.add("stop error"),
                                Control::Stop(Reason::Protocol(_)) => log.add("stop protocol"),
                            }
                            Ok::<_, TestError>(None)
                        }
                    })
                    .build(async move |msg: Connect| {
                        if case.backpressure.is_some() {
                            let sink = msg.sink();
                            ntex::rt::spawn(async move {
                                let data = Bytes::from(vec![0; LARGE as usize]);
                                while sink
                                    .publish("t")
                                    .send_at_most_once(data.clone())
                                    .await
                                    .is_ok()
                                {}
                            });
                        }
                        Ok::<_, TestError>($accept(msg))
                    })
                })
                .config(
                    SharedCfg::new("SRV").add(
                        MqttServiceConfig::new()
                            .set_max_size(LARGE + 1024)
                            .set_max_receive(1)
                            .set_min_chunk_size(8)
                            .set_handle_qos_after_disconnect(case.handle_qos),
                    ),
                )
                .start();

                // reads only the response to the connect packet
                let mut io = TcpStream::connect(srv.addr()).unwrap();
                io.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
                io.write_all(&$connect).unwrap();
                assert_ne!(io.read(&mut [0; 64]).unwrap(), 0);
                if case.backpressure.is_some() {
                    log.wait("backpressure true").await;
                    log.0.lock().unwrap().clear();
                }

                let partial = $partial;
                let mut data = Vec::new();
                for pkt in case.packets {
                    if matches!(pkt, Pkt::Rest) {
                        io.write_all(&std::mem::take(&mut data)).unwrap();
                        sleep(Millis(100)).await;
                    }
                    data.extend_from_slice(match pkt {
                        Pkt::Publish => &$publish,
                        Pkt::Publish1 => &$publish1,
                        Pkt::Partial => &partial,
                        Pkt::Rest => &[0; 900],
                        Pkt::Subscribe => &$subscribe,
                        Pkt::Disconnect => &[0xe0, 0],
                    });
                }
                io.write_all(&data).unwrap();

                // the server receives the packets before the connection is closed
                let io = match case.end {
                    End::Open => Some(io),
                    End::Close => {
                        sleep(Millis(100)).await;
                        drop(io);
                        None
                    }
                    End::HalfClose => {
                        sleep(Millis(100)).await;
                        io.shutdown(Shutdown::Write).unwrap();
                        Some(io)
                    }
                };

                log.wait(case.last).await;
                // nothing is started after the last messages
                sleep(Millis(100)).await;
                if let Some(mut io) = io
                    && case.backpressure.is_none()
                {
                    // PUBACK is the first response in cases that expect it
                    let mut data = Vec::new();
                    let _ = io.read_to_end(&mut data);
                    if data.first() == Some(&0x40) {
                        log.add("acked");
                    }
                }
                log.get().join(", ")
            }

            /// Runs a client until the server closes the connection, 100 ms after it sent a
            /// `QoS 0` publish. Returns the log.
            pub(super) async fn run_client(handle_qos: Option<QoS>, publish: Millis) -> String {
                let srv = TcpListener::bind("127.0.0.1:0").unwrap();
                let addr = srv.local_addr().unwrap();
                let server = std::thread::spawn(move || {
                    let (mut io, _) = srv.accept().unwrap();
                    assert_ne!(io.read(&mut [0; 64]).unwrap(), 0);
                    io.write_all(&$connack).unwrap();
                    io.write_all(&$publish).unwrap();
                    std::thread::sleep(Duration::from_millis(100));
                });

                let cfg = SharedCfg::new("CLIENT")
                    .add(MqttServiceConfig::new().set_handle_qos_after_disconnect(handle_qos))
                    .build();
                let client = Pipeline::new(cfg, client::MqttConnector::new())
                    .call(client::Connect::new(addr).client_id("user"))
                    .await
                    .unwrap();

                let log = Log::default();
                let log2 = log.clone();
                client
                    .resource(
                        "t",
                        fn_service(async move |msg: Publish| {
                            log2.run("publish", publish).await;
                            Ok::<_, TestError>($ack(msg))
                        }),
                    )
                    .start_default()
                    .await;
                server.join().unwrap();
                log.get().join(", ")
            }
        }
    };
}

version!(v3,
    ack: |_: Publish| (),
    accept: |msg: Connect| msg.ack(St, false),
    connect: [0x10, 13, 0, 4, b'M', b'Q', b'T', b'T', 4, 2, 0, 0, 0, 1, b'u'],
    connack: [0x20, 2, 0, 0],
    publish: [0x30, 3, 0, 1, b't'],
    publish1: [0x32, 5, 0, 1, b't', 0, 1],
    partial: [&[0x30, 0xeb, 7, 0, 1, b't'][..], &[0; 100]].concat(),
    subscribe: [0x82, 6, 0, 2, 0, 1, b't', 0]
);

version!(v5,
    ack: |msg: Publish| msg.ack(),
    accept: |msg: Connect| msg.ack(St),
    connect: [0x10, 14, 0, 4, b'M', b'Q', b'T', b'T', 5, 2, 0, 0, 0, 0, 1, b'u'],
    connack: [0x20, 3, 0, 0, 0],
    publish: [0x30, 4, 0, 1, b't', 0],
    publish1: [0x32, 6, 0, 1, b't', 0, 1, 0],
    partial: [&[0x30, 0xec, 7, 0, 1, b't', 0][..], &[0; 100]].concat(),
    subscribe: [0x82, 7, 0, 2, 0, 0, 1, b't', 0]
);

/// Runs the case with both versions, with an open and a closed client connection.
async fn check(case: Case, expected: &str) {
    check_ends(&[End::Open, End::Close], case, expected).await;
}

/// Runs the case with both versions and each end of the client connection.
async fn check_ends(ends: &[End], case: Case, expected: &str) {
    for &end in ends {
        let case = Case { end, ..case };
        assert_eq!(v3::run(case).await, expected, "v3, {end:?}");
        assert_eq!(v5::run(case).await, expected, "v5, {end:?}");
    }
}

/// STATEMENT: The disconnect handler is not cancelled and completes before the stop message.
///
/// HOW:
/// - Use a handler slower than two io shutdown timeouts of one second, a message that is not
///   handled yet is dropped after that.
/// - Send `DISCONNECT`, keep the connection open or close it.
/// - Assert the stop message follows the completed handler.
#[ntex::test]
async fn slow_handler() {
    let case = Case {
        disconnect: Millis(2500),
        ..Case::default()
    };
    check(case, "disconnect, disconnect done, stop").await;
}

/// STATEMENT: A disconnect waits for a running protocol message and is handled before the stop
/// message.
///
/// HOW:
/// - Send `SUBSCRIBE` and `DISCONNECT` at once, the subscribe handler takes 300 ms.
/// - Assert both handlers complete one after the other, then the stop message is delivered.
#[ntex::test]
async fn after_subscribe() {
    let case = Case {
        packets: &[Pkt::Subscribe, Pkt::Disconnect],
        subscribe: Millis(300),
        ..Case::default()
    };
    let expected = "subscribe, subscribe done, disconnect, disconnect done, stop";
    check(case, expected).await;
}

/// STATEMENT: A protocol handler that does not complete is cancelled to handle the disconnect.
///
/// HOW:
/// - Send `SUBSCRIBE` and `DISCONNECT` at once, the subscribe handler never completes.
/// - Assert it is cancelled, then the disconnect is handled before the stop message.
#[ntex::test]
async fn after_hanging_subscribe() {
    let case = Case {
        packets: &[Pkt::Subscribe, Pkt::Disconnect],
        subscribe: HANGS,
        ..Case::default()
    };
    let expected = "subscribe, subscribe cancelled, disconnect, disconnect done, stop";
    check(case, expected).await;
}

/// STATEMENT: A disconnect queued behind publishes at the in-flight limit is handled before the
/// stop message, running publish handlers do not delay it otherwise. They are cancelled by default.
///
/// HOW:
/// - Send two `PUBLISH` and a `DISCONNECT` at once, the publish handler never completes. The v3
///   server is limited to one publish at a time, the disconnect waits behind the second one.
/// - Assert the publish handler is cancelled before the disconnect is handled in v3, and after
///   the stop message in v5.
#[ntex::test]
async fn after_hanging_publish() {
    let case = Case {
        packets: &[Pkt::Publish, Pkt::Publish, Pkt::Disconnect],
        handle_qos: None,
        publish: HANGS,
        ..Case::default()
    };
    let log = v3::run(case).await;
    assert!(log.starts_with("publish, publish cancelled, "), "{log}");
    assert!(
        log.ends_with("publish cancelled, disconnect, disconnect done, stop"),
        "{log}"
    );
    assert_eq!(
        v5::run(case).await,
        "publish, publish, disconnect, disconnect done, stop, publish cancelled, publish cancelled"
    );
}

/// STATEMENT: A disconnect received during write backpressure is handled if the connection is
/// closed, the backpressure handler keeps running meanwhile.
///
/// HOW:
/// - The server sends large messages, the client does not read them. Wait until the backpressure
///   handler is started, it takes 500 ms.
/// - Send `DISCONNECT` and close the connection, the disconnect handler takes one second.
/// - Assert the backpressure handler completes first, and the stop message is the last one.
#[ntex::test]
async fn write_backpressure() {
    let case = Case {
        backpressure: Some(Millis(500)),
        disconnect: Millis(1000),
        ..Case::default()
    };
    let expected = "disconnect, backpressure true done, disconnect done, stop";
    assert_eq!(v3::run(case).await, expected);
    assert_eq!(v5::run(case).await, expected);
}

/// STATEMENT: A disconnect waits up to two io shutdown timeouts, 2 seconds here, for a protocol
/// service that is not ready.
///
/// HOW:
/// - Send `DISCONNECT` to a service that becomes ready after 1.5 seconds, or never.
/// - Assert the disconnect is handled in the first case, and only the stop message is delivered
///   in the second one.
#[ntex::test]
async fn service_is_not_ready() {
    for (not_ready, expected) in [
        (Millis(1500), "disconnect, disconnect done, stop"),
        (HANGS, "stop"),
    ] {
        let case = Case {
            not_ready,
            ..Case::default()
        };
        assert_eq!(v3::run(case).await, expected);
        assert_eq!(v5::run(case).await, expected);
    }
}

/// STATEMENT: An error of another handler is reported after the disconnect is handled.
///
/// HOW:
/// - Send `SUBSCRIBE`, `PUBLISH`, and `DISCONNECT` at once, the publish handler fails while the
///   disconnect is waiting for the subscribe handler.
/// - Assert the disconnect handler completes, then the stop message reports the error.
#[ntex::test]
async fn publish_error() {
    let case = Case {
        packets: &[Pkt::Subscribe, Pkt::Publish, Pkt::Disconnect],
        subscribe: Millis(300),
        publish: Millis(100),
        publish_err: true,
        ..Case::default()
    };
    let expected = "subscribe, publish, publish done, subscribe done, \
         disconnect, disconnect done, stop error";
    check(case, expected).await;
}

/// STATEMENT: Packets received after a disconnect are not handled.
///
/// HOW:
/// - Enable handling of publishes after a disconnect, send `DISCONNECT`, `PUBLISH`, and
///   `SUBSCRIBE` at once.
/// - Assert only the disconnect is handled.
#[ntex::test]
async fn packets_after_disconnect() {
    let case = Case {
        packets: &[Pkt::Disconnect, Pkt::Publish, Pkt::Subscribe],
        ..Case::default()
    };
    check(case, "disconnect, disconnect done, stop").await;
}

/// STATEMENT: Publish handlers whose `QoS` is allowed by `set_handle_qos_after_disconnect()` can
/// run longer than the io shutdown timeout after the stop message.
///
/// HOW:
/// - Send `PUBLISH`, close or half-close the connection, the handler takes 1300 ms, the timeout is
///   one second.
/// - Send `PUBLISH` and `DISCONNECT` at once, with an open and a closed connection.
/// - Assert the handler completes after the stop message in all cases.
#[ntex::test]
async fn allowed_publish_completes_after_stop() {
    let case = Case {
        packets: &[Pkt::Publish],
        publish: Millis(1300),
        last: "publish done",
        ..Case::default()
    };
    let expected = "publish, stop, publish done";
    check_ends(&[End::Close, End::HalfClose], case, expected).await;

    let case = Case {
        packets: &[Pkt::Publish, Pkt::Disconnect],
        ..case
    };
    let expected = "publish, disconnect, disconnect done, stop, publish done";
    check(case, expected).await;
}

/// STATEMENT: A running publish handler is cancelled after the stop message if its `QoS` is not
/// allowed by `set_handle_qos_after_disconnect()`.
///
/// HOW:
/// - Send a `QoS 0` publish with the default setting, and a `QoS 1` publish with `QoS 0` allowed,
///   then close the connection. The handler takes 500 ms.
/// - Assert it is cancelled within 100 ms after the stop message.
#[ntex::test]
async fn other_publish_is_cancelled_after_stop() {
    for (packets, handle_qos) in [
        (&[Pkt::Publish], None),
        (&[Pkt::Publish1], Some(QoS::AtMostOnce)),
    ] {
        let case = Case {
            packets,
            handle_qos,
            publish: Millis(500),
            ..Case::default()
        };
        check_ends(&[End::Close], case, "publish, stop, publish cancelled").await;
    }
}

/// STATEMENT: A publish that waits for a free slot is handled after the stop message if its `QoS`
/// is allowed by `set_handle_qos_after_disconnect()`.
///
/// HOW:
/// - Send two `PUBLISH` at once and close the connection, each handler takes 300 ms. The v3 server
///   is limited to one publish at a time, v5 does not limit `QoS 0`.
/// - Assert the second handler starts after the stop message in v3, and both complete.
#[ntex::test]
async fn queued_publish_completes_after_stop() {
    let case = Case {
        packets: &[Pkt::Publish, Pkt::Publish],
        publish: Millis(300),
        last: "publish done, publish done",
        ..Case::default()
    };
    let log = v5::run(case).await;
    assert_eq!(log, "publish, publish, stop, publish done, publish done");

    let case = Case {
        last: "publish done, publish, publish done",
        ..case
    };
    let log = v3::run(case).await;
    assert_eq!(log, "publish, stop, publish done, publish, publish done");
}

/// STATEMENT: A disconnect waits for allowed publishes in front of it without a time limit.
///
/// HOW:
/// - Send two `PUBLISH` and a `DISCONNECT` at once. Each publish handler takes 2300 ms, more than
///   two io shutdown timeouts, a disconnect that waits for other calls is dropped after that.
/// - The v3 server is limited to one publish at a time. Assert the disconnect is handled once the
///   second publish is started, and in v5 at once.
/// - Replace the first publish by one that is not allowed. Assert the v3 server cancels it, and the
///   disconnect still waits for the other one.
#[ntex::test]
async fn disconnect_waits_for_allowed_publish() {
    let case = Case {
        packets: &[Pkt::Publish, Pkt::Publish, Pkt::Disconnect],
        publish: Millis(2300),
        last: "stop, publish done",
        ..Case::default()
    };
    assert_eq!(
        v3::run(case).await,
        "publish, publish done, publish, disconnect, disconnect done, stop, publish done"
    );
    assert_eq!(
        v5::run(case).await,
        "publish, publish, disconnect, disconnect done, stop, publish done, publish done"
    );

    let case = Case {
        packets: &[Pkt::Publish1, Pkt::Publish, Pkt::Publish, Pkt::Disconnect],
        handle_qos: Some(QoS::AtMostOnce),
        ..case
    };
    assert_eq!(
        v3::run(case).await,
        "publish, publish cancelled, publish, publish done, publish, disconnect, \
         disconnect done, stop, publish done"
    );
}

/// STATEMENT: `set_handle_qos_after_disconnect()` does not apply to clients.
///
/// HOW:
/// - Allow all publishes in the client, the server sends one and closes the connection 100 ms later.
/// - The handler of the client takes 500 ms, assert it is cancelled.
#[ntex::test]
async fn client_publish_is_cancelled() {
    let qos = Some(QoS::ExactlyOnce);
    let expected = "publish, publish cancelled";
    assert_eq!(v3::run_client(qos, Millis(500)).await, expected);
    assert_eq!(v5::run_client(qos, Millis(500)).await, expected);
}

/// STATEMENT: An allowed publish is cancelled after the stop message if its payload is incomplete.
///
/// HOW:
/// - Send the first part of a publish, close or half-close the connection. Assert the handler is
///   cancelled.
/// - Send a complete publish before it, its handler takes 500 ms. Assert only this one completes.
///   The incomplete publish waits for a free slot in v3, assert its handler is not started.
#[ntex::test]
async fn incomplete_publish_is_cancelled_after_stop() {
    let case = Case {
        packets: &[Pkt::Partial],
        publish: Millis(500),
        ..Case::default()
    };
    let expected = "publish, stop, publish cancelled";
    check_ends(&[End::Close, End::HalfClose], case, expected).await;

    let case = Case {
        packets: &[Pkt::Publish, Pkt::Partial],
        last: "publish done",
        ..case
    };
    assert_eq!(v3::run(case).await, "publish, stop, publish done");
    assert_eq!(
        v5::run(case).await,
        "publish, publish, stop, publish cancelled, publish done"
    );
}

/// STATEMENT: The handler of an allowed publish can read its payload after the stop message if all
/// chunks are received.
///
/// HOW:
/// - Send a payload of 1000 bytes in two parts and close the connection, the handler reads it after
///   500 ms.
/// - Repeat with a publish before it. It holds the only slot of the v3 server, the handler starts
///   after the stop message and the chunks are waiting for it.
/// - Assert the handlers read all bytes.
#[ntex::test]
async fn streamed_publish_completes_after_stop() {
    let case = Case {
        packets: &[Pkt::Partial, Pkt::Rest],
        publish: Millis(500),
        waits: Some(Wait::Payload),
        last: "1000 bytes",
        ..Case::default()
    };
    let expected = "publish, stop, publish done, 1000 bytes";
    check_ends(&[End::Close, End::HalfClose], case, expected).await;

    let case = Case {
        packets: &[Pkt::Publish, Pkt::Partial, Pkt::Rest],
        ..case
    };
    assert_eq!(
        v3::run(case).await,
        "publish, stop, publish done, 0 bytes, publish, publish done, 1000 bytes"
    );
}

/// STATEMENT: A client that closed its sending side receives the ack of a publish that completes
/// after the stop message, a client that sent `DISCONNECT` does not [MQTT-3.14.4-1].
///
/// HOW:
/// - Send a `QoS 1` publish, then half-close the connection or send `DISCONNECT`. The handler takes
///   1300 ms.
/// - Read until the server closes the connection, assert `PUBACK` is received in the first case
///   only.
#[ntex::test]
async fn ack_after_stop() {
    let case = Case {
        packets: &[Pkt::Publish1],
        publish: Millis(1300),
        last: "publish done",
        ..Case::default()
    };
    let expected = "publish, stop, publish done, acked";
    check_ends(&[End::HalfClose], case, expected).await;

    let case = Case {
        packets: &[Pkt::Publish1, Pkt::Disconnect],
        ..case
    };
    let expected = "publish, disconnect, disconnect done, stop, publish done";
    check_ends(&[End::Open], case, expected).await;
}

/// STATEMENT: A publish handler that waits for an ack fails once the connection ends, it does not
/// wait forever.
///
/// HOW:
/// - Let the handler send a `QoS 1` message before or after the stop message, the client does not
///   acknowledge it.
/// - Close or half-close the connection, assert the send fails with `Disconnected`.
#[ntex::test]
async fn ack_wait_fails_after_stop() {
    for (publish, expected) in [
        (Millis::ZERO, "publish, publish done, stop, Disconnected"),
        (Millis(500), "publish, stop, publish done, Disconnected"),
    ] {
        let case = Case {
            packets: &[Pkt::Publish],
            publish,
            waits: Some(Wait::Ack),
            last: "Disconnected",
            ..Case::default()
        };
        check_ends(&[End::Close, End::HalfClose], case, expected).await;
    }
}
