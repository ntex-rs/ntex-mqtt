use std::{fmt, marker::PhantomData, rc::Rc};

use ntex_io::{CloseReason, IoBoxed};
use ntex_router::{IntoPattern, Router, RouterBuilder};
use ntex_rt::JoinHandle;
use ntex_service::pipeline::{Pipeline, PipelineState};
use ntex_service::{BindCtx, Ctx, IntoService, Service, fn_service};
use ntex_util::future::Either;
use ntex_util::time::{Millis, Seconds, sleep};

use crate::v3::default::ControlService;
use crate::v3::{ProtocolMessageAck, Publish, Session, codec, shared::MqttShared, sink::MqttSink};
use crate::{control, error::MqttError, io::Dispatcher, service::SinkGuard};

use super::{control::ProtocolMessage, dispatcher::create_dispatcher};

/// Established MQTT 3.1.1 connection awaiting a client dispatch loop.
///
/// Obtain a sink before starting the client; acknowledgements and inbound packets
/// are processed only while a `start` method is being polled.
pub struct Client {
    /// Negotiated transport, moved into the dispatch loop when started.
    io: IoBoxed,
    /// Connection state shared with sink handles and the packet dispatcher.
    shared: Rc<MqttShared>,
    /// Ping interval in seconds; zero disables the keep-alive task.
    keepalive: Seconds,
    /// Whether the broker reported a resumed session in `CONNACK`.
    session_present: bool,
    /// Maximum concurrent incoming publish calls; zero removes the limit.
    max_receive: u16,
    /// Streamed payload buffer high watermark in bytes.
    max_buffer_size: usize,
    /// Fails waiting sends when the client stops, dropped after `io`.
    guard: SinkGuard<Rc<MqttShared>>,
}

impl fmt::Debug for Client {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("v3::Client")
            .field("keepalive", &self.keepalive)
            .field("session_present", &self.session_present)
            .field("max_receive", &self.max_receive)
            .finish()
    }
}

impl Client {
    /// Retain the completed handshake, transport, and limits until the client is started.
    pub(super) fn new(
        io: IoBoxed,
        shared: Rc<MqttShared>,
        session_present: bool,
        keepalive: Seconds,
        max_receive: u16,
        max_buffer_size: usize,
    ) -> Self {
        Client {
            io,
            keepalive,
            session_present,
            max_receive,
            max_buffer_size,
            guard: SinkGuard::new(shared.clone()),
            shared,
        }
    }
}

impl Client {
    #[inline]
    /// Clone a sending handle sharing this connection and its flow-control state.
    ///
    /// The client dispatch loop must run to process acknowledgements and release
    /// outbound `QoS` credit.
    pub fn sink(&self) -> MqttSink {
        MqttSink::new(self.shared.clone())
    }

    #[inline]
    /// Return whether the broker reported an existing session in `CONNACK`.
    pub fn session_present(&self) -> bool {
        self.session_present
    }

    /// Register a publish handler for a topic path pattern.
    ///
    /// Patterns use `ntex_router` syntax, not MQTT subscription-filter syntax.
    /// A leading `/` is ignored, `a` and `/a` are the same resource.
    /// This does not send a subscription to the broker.
    ///
    /// # Panics
    ///
    /// Panics if a supplied pattern is invalid for `ntex_router` or repeats a
    /// parameter name.
    pub fn resource<T, F, U>(self, address: T, service: F) -> ClientRouter<U::Error, U::Error>
    where
        T: IntoPattern,
        F: IntoService<U, Session<()>, Publish>,
        U: Service<Session<()>, Publish, Res = ()> + 'static,
    {
        let mut builder = Router::builder();
        builder.path(address, 0);
        let handlers = vec![PipelineState::new(service.into_service())];

        ClientRouter {
            builder,
            handlers,
            io: self.io,
            shared: self.shared,
            keepalive: self.keepalive,
            max_receive: self.max_receive,
            max_buffer_size: self.max_buffer_size,
            _guard: self.guard,
            _t: PhantomData,
        }
    }

    /// Run the connection until it closes, rejecting incoming publications.
    ///
    /// Default handlers close the connection on any incoming publication or
    /// protocol message delivered to them. Dispatcher errors are discarded.
    pub async fn start_default(self) {
        let sink = MqttSink::new(self.shared.clone());

        let _keepalive = start_keepalive(&sink, self.keepalive);

        let dispatcher = Pipeline::new(
            Session::new((), sink.clone(), self.io.shared()),
            create_dispatcher(
                self.shared.clone(),
                self.max_receive,
                self.max_buffer_size,
                fn_service(async |pkt| Ok(Either::Right(pkt))),
                fn_service(async |_: ProtocolMessage| Ok::<_, ()>(ProtocolMessage::disconnect())),
            ),
        );
        let control = Pipeline::new(
            Session::new((), sink, self.io.shared()),
            ControlService::new(
                control::DefaultControlService::<(), codec::Encoded>::default(),
                self.shared.clone(),
            ),
        );

        let _ = Dispatcher::new(self.io, self.shared, dispatcher, control).await;
    }

    /// Run the connection with a service for unrouted publications and protocol messages.
    ///
    /// Returned acknowledgements are applied by the dispatcher. The default control
    /// service handles connection events and errors; the future completes when
    /// the connection closes.
    ///
    /// Returns `Ok(())` after a protocol or service error too, use
    /// [`start_with_control`](Self::start_with_control) to receive them.
    pub async fn start<F, S, E>(self, service: F) -> Result<(), MqttError<E>>
    where
        E: fmt::Debug + 'static,
        F: IntoService<S, Session<()>, ProtocolMessage> + 'static,
        S: Service<Session<()>, ProtocolMessage, Res = ProtocolMessageAck, Error = E> + 'static,
    {
        let sink = MqttSink::new(self.shared.clone());

        let _keepalive = start_keepalive(&sink, self.keepalive);

        let dispatcher = Pipeline::new(
            Session::new((), sink.clone(), self.io.shared()),
            create_dispatcher(
                self.shared.clone(),
                self.max_receive,
                self.max_buffer_size,
                fn_service(async |pkt| Ok(Either::Right(pkt))),
                service.into_service(),
            ),
        );
        let control = Pipeline::new(
            Session::new((), sink, self.io.shared()),
            ControlService::new(
                control::DefaultControlService::<E, codec::Encoded>::default(),
                self.shared.clone(),
            )
            .map_err(MqttError::Service),
        );

        Dispatcher::new(self.io, self.shared, dispatcher, control).await
    }

    /// Run the connection with custom protocol-message and connection-control services.
    ///
    /// Publications are delivered to the protocol-message service. The control
    /// service handles connection events and errors, including the reason the
    /// connection stopped. An error is returned only if the control service fails.
    pub async fn start_with_control<F, S, E, C>(
        self,
        service: F,
        control: C,
    ) -> Result<(), MqttError<C::Error>>
    where
        E: fmt::Debug + 'static,
        F: IntoService<S, Session<()>, ProtocolMessage> + 'static,
        S: Service<Session<()>, ProtocolMessage, Res = ProtocolMessageAck, Error = E> + 'static,
        C: Service<Session<()>, control::Control<E>, Res = Option<codec::Encoded>> + 'static,
    {
        let sink = MqttSink::new(self.shared.clone());

        let _keepalive = start_keepalive(&sink, self.keepalive);

        let dispatcher = Pipeline::new(
            Session::new((), sink.clone(), self.io.shared()),
            create_dispatcher(
                self.shared.clone(),
                self.max_receive,
                self.max_buffer_size,
                fn_service(async |pkt| Ok(Either::Right(pkt))),
                service.into_service(),
            ),
        );
        let control = Pipeline::new(
            Session::new((), sink, self.io.shared()),
            ControlService::new(control, self.shared.clone()).map_err(MqttError::Service),
        );

        Dispatcher::new(self.io, self.shared, dispatcher, control).await
    }

    /// Consume the client and return its negotiated transport and a codec clone.
    ///
    /// No client dispatch loop or keep-alive task is started. Sends waiting on the client's
    /// sinks fail. Do not start new `QoS` 1 and `QoS` 2 sends on these sinks, nothing handles
    /// their acknowledgements.
    pub fn into_inner(self) -> (IoBoxed, codec::Codec) {
        (self.io, self.shared.codec.clone())
    }
}

/// Established client connection with topic-pattern handlers for incoming publications.
pub struct ClientRouter<Err, PErr> {
    /// Topic patterns mapped to indices in `handlers`.
    builder: RouterBuilder<usize>,
    /// Owned publish services, indexed by the topic router.
    handlers: Vec<PipelineState<Session<()>, Publish, (), PErr>>,
    /// Negotiated transport, moved into the dispatch loop when started.
    io: IoBoxed,
    /// Connection state shared with sink handles and the packet dispatcher.
    shared: Rc<MqttShared>,
    /// Ping interval in seconds; zero disables the keep-alive task.
    keepalive: Seconds,
    /// Maximum concurrent incoming publish calls; zero removes the limit.
    max_receive: u16,
    /// Streamed payload buffer high watermark in bytes.
    max_buffer_size: usize,
    /// Fails waiting sends when the client stops, dropped after `io`.
    _guard: SinkGuard<Rc<MqttShared>>,
    /// Error type produced by routed and protocol-message processing.
    _t: PhantomData<Err>,
}

impl<Err, PErr> fmt::Debug for ClientRouter<Err, PErr> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("v3::ClientRouter")
            .field("keepalive", &self.keepalive)
            .field("max_receive", &self.max_receive)
            .finish()
    }
}

impl<Err, PErr> ClientRouter<Err, PErr>
where
    Err: From<PErr> + fmt::Debug + 'static,
    PErr: 'static,
{
    #[must_use]
    /// Register a publish handler for a topic path pattern.
    ///
    /// Patterns use `ntex_router` syntax, not MQTT subscription-filter syntax.
    /// A leading `/` is ignored, `a` and `/a` are the same resource.
    /// This does not send a subscription to the broker.
    ///
    /// # Panics
    ///
    /// Panics if a supplied pattern is invalid for `ntex_router` or repeats a
    /// parameter name.
    pub fn resource<T, F, S>(mut self, address: T, service: F) -> Self
    where
        T: IntoPattern,
        F: IntoService<S, Session<()>, Publish>,
        S: Service<Session<()>, Publish, Res = (), Error = PErr> + 'static,
    {
        self.builder.path(address, self.handlers.len());
        self.handlers
            .push(PipelineState::new(service.into_service()));
        self
    }

    /// Run the routed connection until it closes, discarding dispatcher errors.
    ///
    /// Default handlers acknowledge `PublishRelease` for routed `QoS` 2 publications
    /// and close the connection on any unrouted publication or other protocol
    /// message delivered to them.
    pub async fn start_default(self) {
        let sink = MqttSink::new(self.shared.clone());
        let _keepalive = start_keepalive(&sink, self.keepalive);

        let dispatcher = Pipeline::new(
            Session::new((), sink.clone(), self.io.shared()),
            create_dispatcher(
                self.shared.clone(),
                self.max_receive,
                self.max_buffer_size,
                dispatch(self.builder.build(), self.handlers),
                fn_service(async |msg: ProtocolMessage| {
                    Ok::<_, Err>(match msg {
                        ProtocolMessage::PublishRelease(msg) => msg.ack(),
                        _ => ProtocolMessage::disconnect(),
                    })
                }),
            ),
        );
        let control = Pipeline::new(
            Session::new((), sink, self.io.shared()),
            ControlService::new(
                control::DefaultControlService::<Err, codec::Encoded>::default(),
                self.shared.clone(),
            ),
        );

        let _ = Dispatcher::new(self.io, self.shared, dispatcher, control).await;
    }

    /// Run the connection with a service for unrouted publications and protocol messages.
    ///
    /// Returned acknowledgements are applied by the dispatcher. The default control
    /// service handles connection events and errors; the future completes when
    /// the connection closes.
    ///
    /// Returns `Ok(())` after a protocol or service error too, use
    /// [`start_with_control`](Self::start_with_control) to receive them.
    pub async fn start<F, S>(self, service: F) -> Result<(), MqttError<Err>>
    where
        F: IntoService<S, Session<()>, ProtocolMessage>,
        S: Service<Session<()>, ProtocolMessage, Res = ProtocolMessageAck, Error = Err> + 'static,
    {
        self.start_with_control(
            service,
            control::DefaultControlService::<Err, codec::Encoded>::default(),
        )
        .await
    }

    /// Run the routed connection with custom protocol-message and connection-control services.
    ///
    /// Unrouted publications and protocol messages are delivered to the protocol-message
    /// service. The control service handles connection events and errors, including the
    /// reason the connection stopped. An error is returned only if the control service
    /// fails.
    pub async fn start_with_control<F, S, C>(
        self,
        service: F,
        control: C,
    ) -> Result<(), MqttError<C::Error>>
    where
        F: IntoService<S, Session<()>, ProtocolMessage>,
        S: Service<Session<()>, ProtocolMessage, Res = ProtocolMessageAck, Error = Err> + 'static,
        C: Service<Session<()>, control::Control<Err>, Res = Option<codec::Encoded>> + 'static,
    {
        let sink = MqttSink::new(self.shared.clone());

        let _keepalive = start_keepalive(&sink, self.keepalive);

        let dispatcher = Pipeline::new(
            Session::new((), sink.clone(), self.io.shared()),
            create_dispatcher(
                self.shared.clone(),
                self.max_receive,
                self.max_buffer_size,
                dispatch(self.builder.build(), self.handlers),
                service.into_service(),
            ),
        );
        let control = Pipeline::new(
            Session::new((), sink, self.io.shared()),
            ControlService::new(control, self.shared.clone()).map_err(MqttError::Service),
        );

        Dispatcher::new(self.io, self.shared, dispatcher, control).await
    }
}

/// Build a publish-routing service with the required error conversion.
fn dispatch<Err, PErr>(
    router: Router<usize>,
    handlers: Vec<PipelineState<Session<()>, Publish, (), PErr>>,
) -> impl Service<Session<()>, Publish, Res = Either<(), Publish>, Error = Err>
where
    PErr: 'static,
    Err: From<PErr>,
{
    RouteDispatch { router, handlers }.map_err(Err::from)
}

/// Route incoming publications and propagate handler readiness and shutdown.
struct RouteDispatch<E> {
    /// Compiled topic patterns whose values index `handlers`.
    router: Router<usize>,
    /// Publish services whose readiness and shutdown follow this dispatcher.
    handlers: Vec<PipelineState<Session<()>, Publish, (), E>>,
}

impl<E: 'static> Service<Session<()>, Publish> for RouteDispatch<E> {
    type Res = Either<(), Publish>;
    type Error = E;

    fn bind(&self, ctx: BindCtx<'_>) {
        for handler in &self.handlers {
            handler.bind_to(&ctx);
        }
    }

    async fn ready(&self, ctx: Ctx<'_, Self, Session<()>>) -> Result<(), E> {
        for handler in &self.handlers {
            handler.ready(ctx.st()).await?;
        }
        Ok(())
    }

    async fn shutdown(&self, ctx: Ctx<'_, Self, Session<()>>) {
        for handler in &self.handlers {
            handler.shutdown(ctx.st()).await;
        }
    }

    async fn call(
        &self,
        mut req: Publish,
        ctx: Ctx<'_, Self, Session<()>>,
    ) -> Result<Self::Res, E> {
        if let Some((idx, _info)) = self.router.recognize(req.topic_mut()) {
            // exec handler
            let idx = *idx;
            match self.handlers[idx].call(req, ctx.st()).await {
                Ok(()) => Ok(Either::Left(())),
                Err(err) => Err(err),
            }
        } else {
            Ok(Either::Right(req))
        }
    }
}

/// Start periodic pings, unless keep-alive is disabled.
///
/// The task holds the connection state while it sleeps, dropping the handle cancels it.
#[must_use]
fn start_keepalive(sink: &MqttSink, timeout: Seconds) -> Option<JoinHandle<()>> {
    timeout.non_zero().then(|| {
        ntex_util::spawn(keepalive_interval(sink.clone(), Millis::from(timeout))).cancel_on_drop()
    })
}

/// Ping periodically and close on a missing response, timing only after writes unblock.
async fn keepalive_interval(sink: MqttSink, interval: Millis) {
    log::debug!("start mqtt client keep-alive task");

    loop {
        sleep(interval).await;

        if !sink.is_open() {
            // connection is closed
            log::debug!("mqtt client connection is closed, stopping keep-alive task");
            break;
        }

        if sink.is_ping_pending() {
            // PINGRESP is not received within the keep-alive interval,
            // the client closes the connection (MQTT 3.1.1, 3.1.2.10)
            log::debug!("PINGRESP is not received within {interval:?}, closing connection");
            sink.set_close_reason(CloseReason::KeepAlive);
            sink.close();
            break;
        }

        if !sink.ping() {
            // connection is closed
            log::debug!("mqtt client connection is closed, stopping keep-alive task");
            break;
        }

        // PINGREQ may wait behind a streaming payload or a full write buffer,
        // the timeout starts once it can be written
        if !sink.wait_write_unblocked().await {
            log::debug!("mqtt client connection is closed, stopping keep-alive task");
            break;
        }
    }
}

/// Unit tests for routing lifecycle, keep-alive timing, and sink backpressure.
#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use ntex_bytes::Bytes;
    use ntex_io::{Io, IoConfig, testing::IoTest};
    use ntex_service::cfg::SharedCfg;

    use crate::error::{MqttProtocolError, PayloadError};

    use super::*;

    /// Fixed-header byte identifying an MQTT ping request.
    const PINGREQ: u8 = 0b1100_0000;
    /// Shortened keep-alive interval used by timing tests.
    const INTERVAL: Millis = Millis(200);
    /// `PUBLISH` to the topic `t` with the first 2 bytes of a 10-byte payload.
    const PARTIAL_PUBLISH: &[u8] = b"\x30\x0d\x00\x01tab";

    /// Create a paired test transport, shared client state, and a sending handle.
    fn setup() -> (IoTest, Io, Rc<MqttShared>, MqttSink) {
        setup_with(IoConfig::new().set_write_backpressure(64 * 1024))
    }

    /// Same as `setup()` with a custom I/O configuration.
    fn setup_with(cfg: IoConfig) -> (IoTest, Io, Rc<MqttShared>, MqttSink) {
        let (client, server) = IoTest::create();
        client.remote_buffer_cap(1024);
        let io = Io::new(server, SharedCfg::new("test").add(cfg));
        let shared = Rc::new(MqttShared::new(
            io.get_ref(),
            codec::Codec::default(),
            true,
            Rc::default(),
        ));
        shared.set_cap(16);
        let sink = MqttSink::new(shared.clone());
        (client, io, shared, sink)
    }

    /// Wait until a ping is encoded, failing if the bounded retry budget expires.
    async fn wait_ping_pending(sink: &MqttSink) {
        let mut n = 0;
        while !sink.is_ping_pending() {
            n += 1;
            assert!(n < 1000, "PINGREQ is not encoded");
            sleep(Millis(5)).await;
        }
    }

    /// Reject readiness and count shutdown calls through shared state.
    struct Handler(Rc<std::cell::Cell<usize>>);

    impl Service<Session<()>, Publish> for Handler {
        type Res = ();
        type Error = ();

        async fn ready(&self, _: Ctx<'_, Self, Session<()>>) -> Result<(), ()> {
            Err(())
        }

        async fn call(&self, _: Publish, _: Ctx<'_, Self, Session<()>>) -> Result<(), ()> {
            Ok(())
        }

        async fn shutdown(&self, _: Ctx<'_, Self, Session<()>>) {
            self.0.set(self.0.get() + 1);
        }
    }

    /// STATEMENT: Topic routing propagates handler readiness failures and shuts handlers down.
    ///
    /// HOW:
    /// - Build an empty router with a handler that rejects readiness and counts shutdowns.
    /// - Assert readiness fails, then shut down the routing service and observe one shutdown call.
    #[ntex::test]
    async fn test_route_dispatch_ready_shutdown() {
        let (_client, io, _shared, sink) = setup();
        let count = Rc::new(std::cell::Cell::new(0));
        let svc = Pipeline::new(
            Session::new((), sink, io.shared()),
            dispatch::<(), ()>(
                Router::<usize>::builder().build(),
                vec![PipelineState::new(Handler(count.clone()))],
            ),
        );

        assert_eq!(svc.ready().await, Err(()));
        svc.shutdown().await;
        assert_eq!(count.get(), 1);
    }

    /// STATEMENT: A ping response deadline starts only after the ping can follow a streamed payload.
    ///
    /// HOW:
    /// - Observe an initial `PINGREQ` and clear its pending flag to simulate a response.
    /// - Hold a streaming publication open across the next ping and verify the sink stays open.
    /// - Finish the stream, withhold `PINGRESP`, and check the elapsed interval and disconnect packet.
    #[ntex::test]
    async fn test_pingresp_timeout() {
        let (client, _io, shared, sink) = setup();
        ntex_util::spawn(keepalive_interval(sink.clone(), INTERVAL));

        // PINGRESP clears pending ping
        assert_eq!(client.read().await.unwrap()[0], PINGREQ);
        assert!(sink.is_ping_pending());
        shared.set_ping_pending(false);

        // PINGREQ waits behind a streaming payload, the timeout does not start
        let stream = sink.publish("a").stream_at_most_once(2).await.unwrap();
        stream.send(Bytes::from_static(b"a")).await.unwrap();
        let _ = client.read().await.unwrap();
        wait_ping_pending(&sink).await;

        // the payload completes within the interval after PINGREQ is encoded
        sleep(Millis(INTERVAL.0 / 2)).await;
        assert!(sink.is_open());

        // the timeout starts once PINGREQ can be written
        let start = Instant::now();
        stream.send(Bytes::from_static(b"b")).await.unwrap();
        let res = client.read().await.unwrap();
        assert_eq!(res[res.len() - 2], PINGREQ);

        // PINGRESP is not received, DISCONNECT is sent and the connection is closed
        let res = client.read().await.unwrap();
        assert!(start.elapsed() >= Duration::from(INTERVAL));
        assert!(!sink.is_open());
        assert_eq!(&res[..], &[0b1110_0000, 0][..]);
    }

    /// STATEMENT: Write backpressure postpones the ping response deadline until writes unblock.
    ///
    /// HOW:
    /// - Fill a blocked test transport and wait for a pending ping.
    /// - Wait two keep-alive intervals and verify the ping remains pending without closing the sink.
    /// - Drain the transport, withhold `PINGRESP`, and check the interval before the disconnect.
    #[ntex::test]
    async fn test_pingresp_timeout_write_backpressure() {
        use ntex_util::future::lazy;

        let (client, io, shared, sink) = setup();
        ntex_util::spawn(keepalive_interval(sink.clone(), INTERVAL));

        assert_eq!(client.read().await.unwrap()[0], PINGREQ);
        shared.set_ping_pending(false);

        // PINGREQ waits behind a full write buffer, the timeout does not start
        client.remote_buffer_cap(0);
        sink.publish("a")
            .send_at_most_once(Bytes::from(vec![0u8; 128 * 1024]))
            .await
            .unwrap();
        assert!(lazy(|cx| io.poll_flush(cx, false).is_pending()).await);
        assert!(io.is_write_backpressure());
        wait_ping_pending(&sink).await;
        sleep(Millis(INTERVAL.0 * 2)).await;
        assert!(sink.is_ping_pending());
        assert!(sink.is_open());

        // the timeout starts once PINGREQ can be written
        let start = Instant::now();
        client.remote_buffer_cap(1024 * 1024);
        let mut buf = Vec::new();
        while !buf.ends_with(&[PINGREQ, 0]) {
            buf.extend_from_slice(&client.read().await.unwrap());
        }

        // PINGRESP is not received, DISCONNECT is sent and the connection is closed
        let res = client.read().await.unwrap();
        assert!(start.elapsed() >= Duration::from(INTERVAL));
        assert!(!sink.is_open());
        assert_eq!(&res[..], &[0b1110_0000, 0][..]);
    }

    /// STATEMENT: Sink write readiness recovers even while a backpressure control call is blocked.
    ///
    /// HOW:
    /// - Block transport writes and gate the control service after its enabled-backpressure event.
    /// - Assert the sink is not ready, then drain the transport while keeping the control call blocked.
    /// - Send another publication and observe its encoded bytes before releasing the control gate.
    #[ntex::test]
    async fn test_sink_wr_backpressure_slow_control() {
        use std::cell::Cell;

        use ntex_util::{channel::condition::Condition, time::timeout};

        let (client, io, shared, sink) = setup();
        shared.set_cap(16);
        let conn = Client::new(io.into(), shared, false, Seconds::ZERO, 16, 0);

        let gate = Condition::new();
        let wr = Rc::new(Cell::new(None));
        let (gate2, wr2) = (gate.clone(), wr.clone());
        ntex_util::spawn(conn.start_with_control(
            fn_service(async |_: ProtocolMessage| Ok::<_, ()>(ProtocolMessage::disconnect())),
            fn_service(move |msg: control::Control<()>| {
                let (gate, wr) = (gate2.clone(), wr2.clone());
                async move {
                    if let control::Control::WrBackpressure(st) = msg {
                        wr.set(Some(st.enabled()));
                        // control service is busy until the gate is open
                        if st.enabled() {
                            gate.wait().await;
                        }
                    }
                    Ok::<_, ()>(None)
                }
            }),
        ));

        // fill the write buffer
        client.remote_buffer_cap(0);
        sink.publish("a")
            .send_at_most_once(Bytes::from(vec![0u8; 128 * 1024]))
            .await
            .unwrap();
        let mut n = 0;
        while wr.get() != Some(true) {
            n += 1;
            assert!(n < 1000, "write backpressure is not enabled");
            sleep(Millis(5)).await;
        }
        assert!(!sink.is_ready());

        // backpressure is released, wr(false) waits for the control service
        client.remote_buffer_cap(1024 * 1024);
        let mut len = 0;
        while len < 128 * 1024 {
            len += client.read().await.unwrap().len();
        }
        let sink2 = sink.clone();
        ntex_util::spawn(async move {
            let _ = sink2.publish("b").send_at_least_once(Bytes::new()).await;
        });
        let mut buf = Vec::new();
        while !buf.ends_with(b"\x32\x05\x00\x01b\x00\x01") {
            buf.extend_from_slice(&timeout(Millis(1000), client.read()).await.unwrap().unwrap());
        }
        assert_eq!(wr.get(), Some(true));
        gate.notify(());
    }

    /// STATEMENT: The keep-alive task terminates on an already closed connection or closure behind a streaming payload.
    ///
    /// HOW:
    /// - Close a sink before starting keep-alive and require task completion within a generous timeout.
    /// - Start keep-alive behind an unfinished stream, wait until its ping is pending, then force-close and await completion.
    #[ntex::test]
    async fn test_keepalive_stops_on_close() {
        use ntex_util::{future::join, time::timeout};

        let (_client, _io, _shared, sink) = setup();
        sink.force_close();
        timeout(Millis(2000), keepalive_interval(sink, Millis::ZERO))
            .await
            .unwrap();

        let (_client, _io, _shared, sink) = setup();
        let _stream = sink.publish("a").stream_at_most_once(1).await.unwrap();
        timeout(
            Millis(5000),
            join(keepalive_interval(sink.clone(), Millis::ZERO), async {
                wait_ping_pending(&sink).await;
                sink.force_close();
            }),
        )
        .await
        .unwrap();
        assert!(!sink.is_open());
    }

    /// STATEMENT: The keep-alive task runs as long as the client and does not hold the connection state after it.
    ///
    /// HOW:
    /// - Start the client in every supported way with a 2 second keep-alive and wait for `PINGREQ`.
    ///   `start` of the router covers its `start_with_control`.
    /// - Close the peer, or drop the running client.
    /// - Assert the connection state is released well before the next ping is due.
    #[ntex::test]
    async fn test_keepalive_task_ends_with_client() {
        use ntex_util::{future::join_all, time::timeout};
        use std::pin::Pin;

        fn route(conn: Client) -> ClientRouter<(), ()> {
            conn.resource("t", async |_: Publish| Ok::<_, ()>(()))
        }

        type Start = fn(Client) -> Pin<Box<dyn Future<Output = ()>>>;

        let starts: [(&str, Start); 5] = [
            ("start_default", |conn| Box::pin(conn.start_default())),
            ("start", |conn| {
                Box::pin(async {
                    let _ = conn
                        .start(fn_service(async |_: ProtocolMessage| {
                            Err::<ProtocolMessageAck, _>(())
                        }))
                        .await;
                })
            }),
            ("start_with_control", |conn| {
                Box::pin(async {
                    let control = control::DefaultControlService::<(), codec::Encoded>::default();
                    let _ = conn
                        .start_with_control(
                            fn_service(async |_: ProtocolMessage| Err::<ProtocolMessageAck, _>(())),
                            control,
                        )
                        .await;
                })
            }),
            ("router start_default", |conn| {
                Box::pin(route(conn).start_default())
            }),
            ("router start", |conn| {
                Box::pin(async {
                    let _ = route(conn)
                        .start(fn_service(async |_: ProtocolMessage| {
                            Err::<ProtocolMessageAck, _>(())
                        }))
                        .await;
                })
            }),
        ];

        let mut tests = Vec::new();
        for (name, start) in starts {
            for drop_client in [false, true] {
                tests.push(async move {
                    let (client, io, shared, sink) = setup();
                    drop(sink);
                    let state = Rc::downgrade(&shared);
                    let conn = Client::new(io.into(), shared, false, Seconds(2), 16, 32 * 1024);
                    let task = ntex_util::spawn(start(conn));

                    let ping = timeout(Millis(10_000), client.read()).await;
                    assert_eq!(&ping.expect(name).unwrap()[..], [PINGREQ, 0], "{name}");

                    if drop_client {
                        task.cancel();
                    } else {
                        client.close().await;
                    }
                    let released = timeout(Millis(1000), async {
                        while state.strong_count() != 0 {
                            sleep(Millis(5)).await;
                        }
                    })
                    .await;
                    assert!(released.is_ok(), "{name}, drop client: {drop_client}");
                });
            }
        }
        join_all(tests).await;
    }

    /// STATEMENT: A `Stop` handler can wait for a publish handler that reads a streamed payload.
    ///
    /// HOW:
    /// - Start the client with a `Stop` handler that waits for the publish handler's `read_all()` result.
    /// - Send a partial publish, then close the peer or let the frame-read timeout expire.
    /// - Assert the client stops within a timeout and the reader got the error of the stop reason.
    #[ntex::test]
    async fn test_stop_handler_waits_for_payload_reader() {
        use ntex_util::{channel::mpsc, future::join, time::timeout};

        for (close, expected) in [
            (true, PayloadError::Disconnected),
            (
                false,
                PayloadError::Protocol(MqttProtocolError::ReadTimeout),
            ),
        ] {
            let mut cfg = IoConfig::new();
            if !close {
                cfg = cfg.set_frame_read_rate(Seconds(1), Seconds(1), 1000);
            }
            let (client, io, shared, _sink) = setup_with(cfg);
            let conn = Client::new(io.into(), shared, false, Seconds::ZERO, 16, 32 * 1024);

            let (started_tx, started_rx) = mpsc::channel();
            let (read_tx, read_rx) = mpsc::channel();
            let (stop_tx, stop_rx) = mpsc::channel();
            let read_rx = Rc::new(read_rx);
            let fut = conn.start_with_control(
                fn_service(move |msg: ProtocolMessage| {
                    let (started, read) = (started_tx.clone(), read_tx.clone());
                    async move {
                        let ProtocolMessage::Publish(msg) = msg else {
                            panic!("unexpected message: {msg:?}");
                        };
                        let _ = started.send(());
                        let _ = read.send(msg.read_all().await);
                        Ok::<_, ()>(msg.ack())
                    }
                }),
                fn_service(move |msg: control::Control<()>| {
                    let (read, stop) = (read_rx.clone(), stop_tx.clone());
                    async move {
                        if let control::Control::Stop(_) = msg {
                            let _ = stop.send(read.recv().await);
                        }
                        Ok::<_, ()>(None)
                    }
                }),
            );

            client.write(PARTIAL_PUBLISH);
            let res = timeout(
                Millis(5000),
                join(fut, async {
                    started_rx.recv().await.unwrap();
                    if close {
                        client.close().await;
                    }
                }),
            )
            .await;
            assert!(res.is_ok(), "client is not stopped, expected {expected:?}");
            assert_eq!(stop_rx.recv().await, Some(Some(Err(expected))));
        }
    }

    /// STATEMENT: A payload reader that outlives its publish handler gets the error that stopped the client.
    ///
    /// HOW:
    /// - Route a publish to `e`, whose handler waits, then a partial publish to `t`, whose payload is read in a spawned task.
    /// - Let the frame-read timeout expire, or make the `e` handler fail.
    /// - Assert the reader gets `ReadTimeout` or `Service` rather than `Disconnected`.
    #[ntex::test]
    async fn test_payload_reader_gets_stop_error() {
        use ntex_util::{channel::mpsc, future::join, time::timeout};

        for (fail, expected) in [
            (
                false,
                PayloadError::Protocol(MqttProtocolError::ReadTimeout),
            ),
            (true, PayloadError::Service),
        ] {
            let mut cfg = IoConfig::new();
            if !fail {
                cfg = cfg.set_frame_read_rate(Seconds(1), Seconds(1), 1000);
            }
            let (client, io, shared, _sink) = setup_with(cfg);
            let conn = Client::new(io.into(), shared, false, Seconds::ZERO, 16, 32 * 1024);

            let (fail_tx, fail_rx) = mpsc::channel::<()>();
            let (started_tx, started_rx) = mpsc::channel();
            let (read_tx, read_rx) = mpsc::channel();
            let fail_rx = Rc::new(fail_rx);
            let fut = conn
                .resource("e", move |_: Publish| {
                    let fail = fail_rx.clone();
                    async move {
                        fail.recv().await;
                        Err::<(), ()>(())
                    }
                })
                .resource("t", move |mut msg: Publish| {
                    let read = read_tx.clone();
                    let _ = started_tx.send(());
                    async move {
                        let payload = msg.take_payload();
                        ntex_util::spawn(async move {
                            let _ = read.send(payload.read_all().await);
                        });
                        Ok(())
                    }
                })
                .start_default();

            client.write(b"\x30\x03\x00\x01e");
            client.write(PARTIAL_PUBLISH);
            let res = timeout(
                Millis(5000),
                join(fut, async {
                    started_rx.recv().await.unwrap();
                    if fail {
                        fail_tx.send(()).unwrap();
                    }
                }),
            )
            .await;
            assert!(res.is_ok(), "client is not stopped, expected {expected:?}");
            assert_eq!(read_rx.recv().await, Some(Err(expected)));
        }
    }

    /// STATEMENT: Waiting sends fail if the client stops without shutting down its dispatcher.
    ///
    /// HOW:
    /// - Start a non-blocking and an awaited `QoS 1` publish that use all send credit, and a
    ///   readiness wait.
    /// - Drop the client or its router before it is started or while it runs, or call `into_inner()`.
    /// - Assert that the publish callback gets the disconnect and that both waits fail.
    #[ntex::test]
    async fn test_stopped_client_fails_sends() {
        use ntex_util::time::timeout;
        use std::cell::Cell;

        let route = |conn: Client| -> ClientRouter<(), ()> {
            conn.resource("t", async |_: Publish| Ok::<_, ()>(()))
        };
        for stage in [
            "dropped",
            "running",
            "router dropped",
            "router running",
            "into_inner",
        ] {
            let (_client, io, shared, sink) = setup();
            shared.set_cap(2);
            let conn = Client::new(io.into(), shared, false, Seconds::ZERO, 16, 32 * 1024);

            let failed = Rc::new(Cell::new(0));
            let count = failed.clone();
            sink.publish_ack_cb(move |_, disconnected| {
                count.set(count.get() + usize::from(disconnected));
            });
            sink.publish("t")
                .send_at_least_once_no_block(Bytes::new())
                .unwrap();
            let (sender, count) = (sink.clone(), failed.clone());
            ntex_util::spawn(async move {
                let res = sender.publish("t").send_at_least_once(Bytes::new()).await;
                count.set(count.get() + usize::from(res.is_err()));
            });
            let count = failed.clone();
            ntex_util::spawn(async move {
                let ready = sink.ready().await;
                count.set(count.get() + usize::from(!ready));
            });
            sleep(Millis(25)).await;
            assert_eq!(failed.get(), 0);

            // the io stays open after `into_inner()`
            let mut inner = None;
            match stage {
                "dropped" => drop(conn),
                "running" => assert!(timeout(Millis(25), conn.start_default()).await.is_err()),
                "router dropped" => drop(route(conn)),
                "router running" => {
                    assert!(
                        timeout(Millis(25), route(conn).start_default())
                            .await
                            .is_err()
                    );
                }
                "into_inner" => inner = Some(conn.into_inner()),
                _ => unreachable!(),
            }

            let res = timeout(Millis(1000), async {
                while failed.get() != 3 {
                    sleep(Millis(5)).await;
                }
            })
            .await;
            assert!(res.is_ok(), "{stage}: {} of 3 sends failed", failed.get());
            assert!(inner.is_none_or(|(io, _)| io.is_active()));
        }
    }
}
