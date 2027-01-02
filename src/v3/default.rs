use std::{marker::PhantomData, rc::Rc};

use ntex_error::Failure;
use ntex_service::{BindCtx, Ctx, Middleware, Service, ServiceFactory, cfg::Cfg};

use crate::error::PayloadError;
use crate::{Control, MqttServiceConfig, Reason, inflight::InFlightServiceImpl};

use super::control::{ProtocolMessage, ProtocolMessageAck};
use super::{Session, codec::Encoded, shared::MqttShared};

/// Default protocol-message service
///
/// Responds to `Ping`, `Disconnect` and `PublishRelease` messages, `Subscribe` and
/// `Unsubscribe` messages close the connection.
#[derive(Debug)]
pub struct DefaultProtoSrv<E>(PhantomData<E>);

impl<E> Default for DefaultProtoSrv<E> {
    fn default() -> Self {
        DefaultProtoSrv(PhantomData)
    }
}

impl<St, Err> ServiceFactory<St, ProtocolMessage> for DefaultProtoSrv<Err> {
    type Res = ProtocolMessageAck;
    type Error = Err;

    type Service = DefaultProtoSrv<Err>;
    type InitError = Failure;

    async fn create(&self, _: &St) -> Result<Self::Service, Self::InitError> {
        Ok(DefaultProtoSrv(PhantomData))
    }
}

impl<St, E> Service<St, ProtocolMessage> for DefaultProtoSrv<E> {
    type Res = ProtocolMessageAck;
    type Error = E;

    async fn call(
        &self,
        pkt: ProtocolMessage,
        _: Ctx<'_, Self, St>,
    ) -> Result<Self::Res, Self::Error> {
        Ok(match pkt {
            ProtocolMessage::Ping(ping) => ping.ack(),
            ProtocolMessage::Disconnect(disc) => disc.ack(),
            // `QoS 2` publish is already handled by publish service [MQTT-4.3.3-2]
            ProtocolMessage::PublishRelease(rel) => rel.ack(),
            pkt => {
                log::warn!("MQTT3 Protocol service is not configured, pkt: {pkt:?}");
                pkt.disconnect()
            }
        })
    }
}

#[derive(Copy, Clone, Debug)]
/// Service that limits in-flight incoming packets.
///
/// Limits in-flight publications (`max_receive`, default 16) and pauses reads when
/// all in-flight packet bodies exceed `max_receive_size` bytes (default 65,535).
/// Acknowledgments and pings bypass the publish-count limit. Byte limiting is
/// temporarily bypassed while receiving a streamed payload so it can finish.
pub struct InFlightService;

impl<S, AppSt> Middleware<S, Session<AppSt>> for InFlightService {
    type Service = InFlightServiceImpl<S>;

    #[inline]
    fn create(&self, st: &Session<AppSt>, service: S) -> Self::Service {
        let cfg: Cfg<MqttServiceConfig> = st.cfg();
        InFlightServiceImpl::new(cfg.max_receive, cfg.max_receive_size, service)
    }
}

/// Connection-control adapter that aborts pending payloads on stop notifications.
#[derive(Clone, Debug)]
pub struct ControlService<S, E> {
    /// Application control service receiving stop and backpressure notifications.
    svc: S,
    /// Connection state whose active payload is failed before forwarding stop messages.
    shared: Rc<MqttShared>,
    /// Tracks the application error type without storing a value.
    _t: PhantomData<E>,
}

/// Factory binding a connection-control adapter to each session’s shared sink state.
#[derive(Clone, Debug)]
pub struct ControlFactory<AppSt, S, E> {
    /// Factory for the application connection-control service.
    svc: S,
    /// Tracks session-state and application-error types.
    _t: PhantomData<(AppSt, E)>,
}

impl<S, E> ControlService<S, E> {
    /// Wrap a control service with the connection state used to abort streamed payloads.
    pub(super) fn new(svc: S, shared: Rc<MqttShared>) -> Self {
        Self {
            svc,
            shared,
            _t: PhantomData,
        }
    }
}

impl<AppSt, S, E> ControlFactory<AppSt, S, E> {
    /// Wrap a control-service factory for per-session payload cleanup.
    pub(super) fn new(svc: S) -> Self {
        Self {
            svc,
            _t: PhantomData,
        }
    }
}

impl<AppSt, Sf, E> ServiceFactory<Session<AppSt>, Control<E>> for ControlFactory<AppSt, Sf, E>
where
    Sf: ServiceFactory<Session<AppSt>, Control<E>, Res = Option<Encoded>>,
{
    type Res = Option<Encoded>;
    type Error = Sf::Error;

    type Service = ControlService<Sf::Service, E>;
    type InitError = Sf::InitError;

    async fn create(&self, cfg: &Session<AppSt>) -> Result<Self::Service, Self::InitError> {
        Ok(ControlService {
            shared: cfg.sink().shared(),
            svc: self.svc.create(cfg).await?,
            _t: PhantomData,
        })
    }
}

impl<AppSt, S, E> Service<Session<AppSt>, Control<E>> for ControlService<S, E>
where
    S: Service<Session<AppSt>, Control<E>>,
{
    type Res = Option<Encoded>;
    type Error = S::Error;

    async fn call(
        &self,
        req: Control<E>,
        ctx: Ctx<'_, Self, Session<AppSt>>,
    ) -> Result<Self::Res, Self::Error> {
        match &req {
            Control::Stop(Reason::Error(_)) => {
                self.shared.drop_payload(&PayloadError::Service);
            }
            Control::Stop(Reason::Protocol(err)) => {
                self.shared.drop_payload(err.get_ref());
            }
            Control::Stop(Reason::PeerGone(_)) => {
                self.shared.drop_payload(&PayloadError::Disconnected);
            }
            Control::WrBackpressure(_) => {}
        }

        ctx.call(&self.svc, req).await.map(|_| None)
    }

    fn bind(&self, ctx: BindCtx<'_>) {
        ctx.bind(&self.svc);
    }

    async fn ready(&self, ctx: Ctx<'_, Self, Session<AppSt>>) -> Result<(), Self::Error> {
        ctx.ready(&self.svc).await
    }

    async fn shutdown(&self, ctx: Ctx<'_, Self, Session<AppSt>>) {
        ctx.shutdown(&self.svc).await;
    }
}

/// Unit tests for write-backpressure propagation.
#[cfg(test)]
mod tests {
    use ntex_bytes::Bytes;
    use ntex_io::{Io, IoConfig, testing::IoTest};
    use ntex_service::{Pipeline, cfg::SharedCfg};
    use ntex_util::future::lazy;
    use std::{future::Future, pin::pin, task::Poll};

    use super::*;
    use crate::{control, v3::MqttSink, v3::codec};

    /// STATEMENT: Sink readiness follows transport write backpressure rather than control notifications.
    ///
    /// HOW:
    /// - Fill a blocked peer buffer and poll two pending sink-readiness futures.
    /// - Send control notifications without releasing readiness, drain the transport, and verify both waiters and sink readiness recover.
    #[ntex::test]
    async fn test_wr_backpressure() {
        let (client, server) = IoTest::create();
        let io = Io::new(
            server,
            SharedCfg::new("DBG").add(IoConfig::new().set_write_backpressure(64 * 1024)),
        );
        let codec = codec::Codec::default();
        let shared = Rc::new(MqttShared::new(io.get_ref(), codec, false, Rc::default()));
        let sink = MqttSink::new(shared.clone());
        let ses = Session::new((), sink.clone(), SharedCfg::new("DBG").build());

        let disp =
            ControlFactory::new(control::DefaultControlService::<(), codec::Encoded>::default())
                .create(&ses)
                .await
                .unwrap();

        let svc = Pipeline::new(ses, disp);

        assert!(!sink.is_ready());
        shared.set_cap(1);
        assert!(sink.is_ready());
        assert!(sink.ready().await);

        client.remote_buffer_cap(0);
        sink.publish("a")
            .send_at_most_once(Bytes::from(vec![0u8; 128 * 1024]))
            .await
            .unwrap();
        assert!(io.is_write_backpressure());
        assert!(!sink.is_ready());
        let mut rx = pin!(sink.ready());
        let mut rx2 = pin!(sink.ready());
        assert!(lazy(|cx| rx.as_mut().poll(cx).is_pending()).await);
        assert!(lazy(|cx| rx2.as_mut().poll(cx).is_pending()).await);

        // a control message does not release waiters
        svc.call(Control::<bool>::wr(false)).await.unwrap();
        assert!(!sink.is_ready());
        assert!(lazy(|cx| rx.as_mut().poll(cx).is_pending()).await);

        // the write buffer drains
        client.remote_buffer_cap(1024 * 1024);
        io.write_ready().await.unwrap();
        assert_eq!(lazy(|cx| rx.as_mut().poll(cx)).await, Poll::Ready(true));
        assert_eq!(lazy(|cx| rx2.as_mut().poll(cx)).await, Poll::Ready(true));

        // the dispatcher clears the flag
        assert!(lazy(|cx| io.poll_flush(cx, false).is_ready()).await);
        assert!(!io.is_write_backpressure());
        assert!(sink.is_ready());
        svc.call(Control::<bool>::wr(true)).await.unwrap();
        assert!(sink.is_ready());
    }

    /// STATEMENT: The connection-control wrapper delegates shutdown to its application service exactly once.
    ///
    /// HOW:
    /// - Wrap a control service with a shared shutdown counter and execute a backpressure notification.
    /// - Shut down the pipeline and assert one application shutdown call.
    #[ntex::test]
    async fn test_control_shutdown_delegates() {
        struct Tracked(Rc<std::cell::Cell<usize>>);
        impl Service<Session<()>, Control<()>> for Tracked {
            type Res = ();
            type Error = ();
            async fn call(&self, _: Control<()>, _: Ctx<'_, Self, Session<()>>) -> Result<(), ()> {
                Ok(())
            }
            async fn shutdown(&self, _: Ctx<'_, Self, Session<()>>) {
                self.0.set(self.0.get() + 1);
            }
        }
        let (_peer, server) = IoTest::create();
        let io = Io::new(server, SharedCfg::new("test"));
        let shared = Rc::new(MqttShared::new(
            io.get_ref(),
            codec::Codec::default(),
            false,
            Rc::default(),
        ));
        let session = Session::new((), MqttSink::new(shared.clone()), io.shared());
        let count = Rc::new(std::cell::Cell::new(0));
        let svc = Pipeline::new(session, ControlService::new(Tracked(count.clone()), shared));
        assert!(svc.call(Control::<()>::wr(false)).await.unwrap().is_none());
        svc.shutdown().await;
        assert_eq!(count.get(), 1);
    }
}
