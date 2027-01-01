//! Delivery of a received `DISCONNECT`, every case runs with a v3 and a v5 server.

use std::io::{Read, Write};
use std::net::TcpStream;
use std::sync::{Arc, Mutex};
use std::{convert::Infallible, time::Duration, time::Instant};

use ntex::service::{Ctx, Service, cfg::SharedCfg, factory};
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

    /// Waits for a message with the prefix.
    async fn wait(&self, prefix: &str) {
        let res = timeout(Millis(5000), async {
            while !self.get().iter().any(|m| m.starts_with(prefix)) {
                sleep(Millis(10)).await;
            }
        });
        assert!(res.await.is_ok(), "no {prefix:?} in {:?}", self.get());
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
    /// The client closes the connection after the packets are sent.
    close: bool,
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

/// Packet sent by the client.
#[derive(Clone, Copy)]
enum Pkt {
    Publish,
    Subscribe,
    Disconnect,
}

impl Default for Case {
    fn default() -> Self {
        Case {
            packets: &[Pkt::Disconnect],
            close: true,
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
    ($ver:ident, ack: $ack:expr, accept: $accept:expr, connect: $connect:expr,
     publish: $publish:expr, subscribe: $subscribe:expr) => {
        mod $ver {
            use super::*;
            use ntex_mqtt::$ver::{
                Connect, MqttServer, ProtocolMessage, ProtocolMessageAck, Publish,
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

            /// Runs the case until the stop message, returns the log.
            pub(super) async fn run(case: Case) -> String {
                let log = Log::default();
                let log2 = log.clone();

                let srv = server::TestServerBuilder::new(async move |_| {
                    let log = log2.clone();
                    let (log_pub, log_ctl) = (log.clone(), log.clone());

                    MqttServer::new(move |msg: Publish| {
                        let log = log_pub.clone();
                        async move {
                            log.run("publish", case.publish).await;
                            if case.publish_err {
                                Err(TestError)
                            } else {
                                Ok($ack(msg))
                            }
                        }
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
                            .set_handle_qos_after_disconnect(Some(QoS::ExactlyOnce)),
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

                let mut data = Vec::new();
                for pkt in case.packets {
                    data.extend_from_slice(match pkt {
                        Pkt::Publish => &$publish,
                        Pkt::Subscribe => &$subscribe,
                        Pkt::Disconnect => &[0xe0, 0],
                    });
                }
                io.write_all(&data).unwrap();

                let io = if case.close {
                    // the server receives the packets before the connection is closed
                    sleep(Millis(100)).await;
                    drop(io);
                    None
                } else {
                    Some(io)
                };

                log.wait("stop").await;
                // nothing is started after the stop message
                sleep(Millis(100)).await;
                drop(io);
                log.get().join(", ")
            }
        }
    };
}

version!(v3,
    ack: |_: Publish| (),
    accept: |msg: Connect| msg.ack(St, false),
    connect: [0x10, 13, 0, 4, b'M', b'Q', b'T', b'T', 4, 2, 0, 0, 0, 1, b'u'],
    publish: [0x30, 3, 0, 1, b't'],
    subscribe: [0x82, 6, 0, 2, 0, 1, b't', 0]
);

version!(v5,
    ack: |msg: Publish| msg.ack(),
    accept: |msg: Connect| msg.ack(St),
    connect: [0x10, 14, 0, 4, b'M', b'Q', b'T', b'T', 5, 2, 0, 0, 0, 0, 1, b'u'],
    publish: [0x30, 4, 0, 1, b't', 0],
    subscribe: [0x82, 7, 0, 2, 0, 0, 1, b't', 0]
);

/// Runs the case with both versions, with an open and a closed client connection.
async fn check(case: Case, expected: &str) {
    for close in [false, true] {
        let case = Case { close, ..case };
        assert_eq!(v3::run(case).await, expected, "v3, close: {close}");
        assert_eq!(v5::run(case).await, expected, "v5, close: {close}");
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
/// stop message, running publish handlers do not delay it otherwise.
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
