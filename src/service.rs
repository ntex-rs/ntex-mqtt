use std::{fmt, marker::PhantomData};

use ntex_codec::{Decoder, Encoder};
use ntex_error::Failure;
use ntex_io::IoBoxed;
use ntex_service::pipeline::{Pipeline, PipelineFactory};
use ntex_service::{BindCtx, Ctx, Middleware, RequestState, Service, ServiceFactory};

use crate::error::{DecodeError, DispatcherError, EncodeError, MqttError};
use crate::{ConnectPipeline, Session, control::Control, io::Dispatcher, io::FrameState};

/// Decoded packet or payload chunk delivered to the protocol handler.
type Request<U> = <U as Decoder>::Item;
/// Optional dispatcher response associated with a decoded frame.
type Response<U> = Option<<U as FrameState>::Response>;
/// Optional wire packet returned by the connection-control service.
type ControlResponse<U> = Option<<U as Encoder>::Item>;

/// Factory for a per-session connection-control pipeline.
type ControlPipeline<AppSt, Codec, Cfg, Err, E> = PipelineFactory<
    Session<Cfg, AppSt>,
    Control<E>,
    ControlResponse<Codec>,
    MqttError<Err>,
    Failure,
>;

/// Connection state shared with the application's sinks.
pub trait SinkState {
    /// Fails sends that wait for credit or for an acknowledgment.
    fn fail_sends(&self);
}

/// Fails waiting sends when the connection ends.
///
/// The application can use the sink before the handshake completes, or before a client is
/// started. Nothing else wakes these sends if the handshake fails, or the client or the
/// connection future is dropped.
pub(crate) struct SinkGuard<T: SinkState>(Option<T>);

impl<T: SinkState> SinkGuard<T> {
    /// Guards the sends of a connection.
    pub(crate) fn new(state: T) -> Self {
        SinkGuard(Some(state))
    }

    /// Leaves waiting sends to the next owner of the connection.
    pub(crate) fn disarm(mut self) {
        self.0 = None;
    }
}

impl<T: SinkState> Drop for SinkGuard<T> {
    fn drop(&mut self) {
        if let Some(state) = &self.0 {
            state.fail_sends();
        }
    }
}

/// Protocol-specific service that handshakes a connection and runs its dispatcher.
pub struct MqttServer<St, Im, AppSt, Codec: Encoder, Cfg, Err, E, T, M> {
    /// Handshake pipeline producing the negotiated codec and session.
    connect: ConnectPipeline<St, Im, AppSt, Codec, Cfg, MqttError<Err>>,
    /// Factory for the per-connection protocol packet handler.
    handler: T,
    /// Middleware applied to each newly created packet handler.
    middleware: M,
    /// Factory for lifecycle and transport-error handling after the handshake.
    control: ControlPipeline<AppSt, Codec, Cfg, Err, E>,
    /// Retains the application error and configuration type parameters.
    _t: PhantomData<(E, Cfg)>,
}

impl<St, Im, AppSt, Codec, Cfg, Err, E, T, M> fmt::Debug
    for MqttServer<St, Im, AppSt, Codec, Cfg, Err, E, T, M>
where
    Codec: Encoder,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MqttServer").finish()
    }
}

impl<St, Im, AppSt, Codec, Cfg, Err, E, T, M> MqttServer<St, Im, AppSt, Codec, Cfg, Err, E, T, M>
where
    St: 'static,
    Im: 'static,
    AppSt: 'static,
    Cfg: 'static,
    Err: 'static,
    E: 'static,
    Codec: Encoder,
{
    /// Combine the handshake, handler factory, middleware, and connection-control factory.
    pub(crate) fn new(
        connect: ConnectPipeline<St, Im, AppSt, Codec, Cfg, MqttError<Err>>,
        handler: T,
        middleware: M,
        control: ControlPipeline<AppSt, Codec, Cfg, Err, E>,
    ) -> Self {
        MqttServer {
            connect,
            handler,
            middleware,
            control,
            _t: PhantomData,
        }
    }
}

impl<St, Im, AppSt, Codec, Cfg, Err, E, T, M, Req> Service<St, Req>
    for MqttServer<St, Im, AppSt, Codec, Cfg, Err, E, T, M>
where
    St: 'static,
    Im: 'static,
    AppSt: 'static,
    Cfg: 'static,
    Err: 'static,
    E: 'static,
    T: ServiceFactory<
            Session<Cfg, AppSt>,
            Request<Codec>,
            Res = Response<Codec>,
            Error = DispatcherError<E>,
            InitError = Failure,
        > + 'static,
    M: Middleware<T::Service, Session<Cfg, AppSt>>,
    M::Service: Service<
            Session<Cfg, AppSt>,
            Request<Codec>,
            Res = Response<Codec>,
            Error = DispatcherError<E>,
        > + 'static,
    Codec: Decoder<Error = DecodeError>
        + Encoder<Error = EncodeError>
        + FrameState
        + SinkState
        + Clone
        + 'static,
    Req: RequestState<IoBoxed, State = Im>,
{
    type Res = ();
    type Error = MqttError<Err>;

    fn bind(&self, ctx: BindCtx<'_>) {
        self.connect.bind_to(&ctx);
    }

    async fn call(&self, req: Req, ctx: Ctx<'_, Self, St>) -> Result<(), Self::Error> {
        let (st, io) = req.unpack();
        let tag = io.tag();

        let io_ref = io.get_ref();
        let (io, codec, session, keepalive) = self
            .connect
            .call((io, st), ctx.st())
            .await
            .inspect_err(|err| io_ref.set_close_reason(err.close_reason()))?;
        let _guard = SinkGuard::new(codec.clone());
        log::trace!("{tag}: Connection handshake succeeded");

        let control = self
            .control
            .create(session.clone())
            .await
            .map_err(MqttError::HandlerInit)?;
        let handler = self
            .handler
            .create(&session)
            .await
            .map_err(MqttError::HandlerInit)?;
        let hnd = self.middleware.create(&session, handler);
        log::trace!("{tag}: Connection handler is created, starting dispatcher");

        Dispatcher::new(io, codec, Pipeline::new(session, hnd), control)
            .keepalive_timeout(keepalive)
            .await
    }

    async fn ready(&self, ctx: Ctx<'_, Self, St>) -> Result<(), Self::Error> {
        self.connect.ready(ctx.st()).await
    }

    async fn shutdown(&self, ctx: Ctx<'_, Self, St>) {
        self.connect.shutdown(ctx.st()).await;
    }
}

#[cfg(test)]
mod tests {
    use std::{cell::Cell, rc::Rc};

    use ntex_bytes::Bytes;
    use ntex_io::{Io, testing::IoTest};
    use ntex_service::{Pipeline, cfg::SharedCfg, fn_factory, fn_service};
    use ntex_util::time::{Millis, sleep, timeout};

    use super::*;

    /// STATEMENT: A handshake-service failure is returned without constructing per-session handlers.
    ///
    /// HOW:
    /// - Build a server with a counted publish factory and a handshake handler that rejects CONNECT.
    /// - Verify debug formatting works with closure services, send CONNECT, and assert the original service error.
    /// - Assert the publish factory was never initialized.
    #[ntex::test]
    async fn handshake_failure_skips_handler_initialization() {
        let initialized = Rc::new(Cell::new(0));
        let count = initialized.clone();
        let publish = fn_factory(async move |_: &crate::v3::Session<()>| {
            count.set(count.get() + 1);
            Ok::<_, std::io::Error>(fn_service(async |_: crate::v3::Publish| Ok::<_, ()>(())))
        });
        let server = crate::v3::MqttServer::new(publish).build(async |_: crate::v3::Connect| {
            Err::<crate::v3::ConnectAck<()>, _>("handshake rejected")
        });
        assert_eq!(format!("{server:?}"), "MqttServer");
        let pipeline = Pipeline::new((), server);
        let (client, peer) = IoTest::create();
        let io = IoBoxed::from(Io::new(peer, SharedCfg::new("test")));
        client.write(b"\x10\x0c\x00\x04MQTT\x04\x02\x00\x3c\x00\x00");
        assert!(matches!(
            pipeline.call(((), io)).await,
            Err(MqttError::Service("handshake rejected"))
        ));
        assert_eq!(initialized.get(), 0);
    }

    /// STATEMENT: Session factories initialize in order, and failures retain their handler-initialization context.
    ///
    /// HOW:
    /// - Accept a CONNECT with session state `42` and exercise successful, control-failing, and publish-failing factories.
    /// - Verify a control failure skips the publish factory and each initialization error retains its diagnostic.
    /// - On success, verify the wire CONNACK, close the peer, and assert clean dispatcher completion and one initialization each.
    #[ntex::test]
    async fn session_factory_initialization_and_failures() {
        use ntex_util::future::join;

        for failure in [None, Some("control"), Some("publish")] {
            let publish_count = Rc::new(Cell::new(0));
            let control_count = Rc::new(Cell::new(0));
            let count = publish_count.clone();
            let publish = fn_factory(async move |session: &crate::v3::Session<u8>| {
                assert_eq!(**session, 42);
                count.set(count.get() + 1);
                if failure == Some("publish") {
                    Err(std::io::Error::other("publish initialization failed"))
                } else {
                    Ok(fn_service(async |_: crate::v3::Publish| Ok::<_, ()>(())))
                }
            });
            let count = control_count.clone();
            let control = fn_factory(async move |session: &crate::v3::Session<u8>| {
                assert_eq!(**session, 42);
                count.set(count.get() + 1);
                if failure == Some("control") {
                    Err(std::io::Error::other("control initialization failed"))
                } else {
                    Ok(fn_service(async |_: Control<()>| {
                        Ok::<_, ()>(None::<crate::v3::codec::Encoded>)
                    }))
                }
            });
            let server = crate::v3::MqttServer::new(publish)
                .control(control)
                .build(async |connect: crate::v3::Connect| Ok::<_, ()>(connect.ack(42, false)));
            let pipeline = Pipeline::new((), server);
            let (client, peer) = IoTest::create();
            client.remote_buffer_cap(1024);
            let io = IoBoxed::from(Io::new(peer, SharedCfg::new("test")));
            client.write(b"\x10\x0c\x00\x04MQTT\x04\x02\x00\x3c\x00\x00");
            let call = pipeline.call(((), io));
            if let Some(stage) = failure {
                let Err(MqttError::HandlerInit(error)) = call.await else {
                    panic!("expected a handler initialization error");
                };
                assert!(
                    error
                        .to_string()
                        .contains(&format!("{stage} initialization failed"))
                );
            } else {
                let (result, ()) = join(call, async {
                    assert_eq!(client.read().await.unwrap(), b"\x20\x02\x00\x00".as_slice());
                    client.close().await;
                })
                .await;
                assert!(result.is_ok());
            }
            assert_eq!(control_count.get(), 1);
            assert_eq!(publish_count.get(), usize::from(failure != Some("control")));
        }
    }

    /// Starts a `QoS 1` publish and a readiness wait, and counts the ones that fail.
    fn wait_on_sink(sink: &crate::v3::MqttSink, failed: &Rc<Cell<usize>>) {
        let (sender, count) = (sink.clone(), failed.clone());
        ntex::rt::spawn(async move {
            let res = sender
                .publish("test")
                .send_at_least_once(Bytes::new())
                .await;
            count.set(count.get() + usize::from(res.is_err()));
        });
        let (sender, count) = (sink.clone(), failed.clone());
        ntex::rt::spawn(async move {
            let ready = sender.ready().await;
            count.set(count.get() + usize::from(!ready));
        });
    }

    /// Waits for `count` operations to fail.
    async fn wait_failed(stage: &str, failed: &Cell<usize>, count: usize) {
        let res = timeout(Millis(1000), async {
            while failed.get() != count {
                sleep(Millis(5)).await;
            }
        })
        .await;
        assert!(
            res.is_ok(),
            "{stage}: {} of {count} sends failed",
            failed.get()
        );
    }

    /// STATEMENT: Sends started by the handshake service fail if the handshake does not complete.
    ///
    /// HOW:
    /// - Start a `QoS 0` and a `QoS 1` publish and a readiness wait from the handshake service, all
    ///   of them wait for the handshake.
    /// - Refuse the connection, return a service error, or drop the connection future.
    /// - Assert that all operations fail.
    #[ntex::test]
    async fn failed_handshake_releases_sink() {
        for stage in ["refused", "error", "dropped"] {
            let failed = Rc::new(Cell::new(0));
            let failed2 = failed.clone();
            let server = crate::v3::MqttServer::new(async |_: crate::v3::Publish| Ok::<_, ()>(()))
                .build(async move |msg: crate::v3::Connect| {
                    wait_on_sink(&msg.sink(), &failed2);
                    let (sink, count) = (msg.sink(), failed2.clone());
                    ntex::rt::spawn(async move {
                        let res = sink.publish("test").send_at_most_once(Bytes::new()).await;
                        count.set(count.get() + usize::from(res.is_err()));
                    });
                    sleep(Millis(25)).await;
                    assert_eq!(failed2.get(), 0);
                    match stage {
                        "refused" => Ok(msg.not_authorized::<()>()),
                        "error" => Err("handshake error"),
                        _ => std::future::pending().await,
                    }
                });
            let (client, peer) = IoTest::create();
            client.remote_buffer_cap(1024);
            let io = IoBoxed::from(Io::new(peer, SharedCfg::new("test")));
            client.write(b"\x10\x0c\x00\x04MQTT\x04\x02\x00\x3c\x00\x00");

            let pipeline = Pipeline::new((), server);
            let res = timeout(Millis(250), pipeline.call(((), io))).await;
            assert_eq!(res.is_err(), stage == "dropped");
            assert!(!matches!(res, Ok(Ok(()))));
            wait_failed(stage, &failed, 3).await;
        }
    }

    /// STATEMENT: Sends started after the handshake fail if the connection future ends early.
    ///
    /// HOW:
    /// - Accept a connection that can send one `QoS 1` publish at a time. Start a publish that waits
    ///   for its acknowledgment and a readiness wait from the control factory.
    /// - Fail the control or the publish factory, or drop the future of a running connection.
    /// - Assert that both operations fail.
    #[ntex::test]
    async fn dropped_connection_releases_sink() {
        for stage in ["control", "publish", "running"] {
            let failed = Rc::new(Cell::new(0));
            let failed2 = failed.clone();
            let publish = fn_factory(async move |_: &crate::v3::Session<()>| {
                if stage == "publish" {
                    Err(std::io::Error::other("publish"))
                } else {
                    Ok(fn_service(async |_: crate::v3::Publish| Ok::<_, ()>(())))
                }
            });
            let control = fn_factory(async move |session: &crate::v3::Session<()>| {
                wait_on_sink(session.sink(), &failed2);
                sleep(Millis(25)).await;
                assert_eq!(failed2.get(), 0);
                if stage == "control" {
                    Err(std::io::Error::other("control"))
                } else {
                    Ok(fn_service(async |_: Control<()>| {
                        Ok::<_, ()>(None::<crate::v3::codec::Encoded>)
                    }))
                }
            });
            let server = crate::v3::MqttServer::new(publish).control(control).build(
                async |msg: crate::v3::Connect| Ok::<_, ()>(msg.ack((), false).max_send(Some(1))),
            );
            let (client, peer) = IoTest::create();
            client.remote_buffer_cap(1024);
            let io = IoBoxed::from(Io::new(peer, SharedCfg::new("test")));
            client.write(b"\x10\x0c\x00\x04MQTT\x04\x02\x00\x3c\x00\x00");

            let pipeline = Pipeline::new((), server);
            let res = timeout(Millis(250), pipeline.call(((), io))).await;
            assert_eq!(res.is_err(), stage == "running");
            assert!(!matches!(res, Ok(Ok(()))));
            wait_failed(stage, &failed, 2).await;
        }
    }
}
