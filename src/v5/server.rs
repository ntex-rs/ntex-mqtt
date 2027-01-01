#![allow(clippy::type_complexity)]
use std::{cell::Cell, cmp, fmt, marker::PhantomData, num::NonZero, rc::Rc};

use ntex_bytes::{ByteString, BytesMut};
use ntex_codec::Decoder;
use ntex_error::{Failure, IntoFailure};
use ntex_io::IoBoxed;
use ntex_service::cfg::Configuration;
use ntex_service::pipeline::PipelineFactory;
use ntex_service::{
    BindCtx, Ctx, Identity, IntoService, IntoServiceFactory, Service, ServiceFactory, Stack,
};
use ntex_util::{future::Either, time::Seconds, time::timeout_checked};

use crate::error::{
    DecodeError, DispatcherError, MqttConnectError, MqttError, MqttProtocolError, SpecViolation,
};
use crate::{ConnectPipeline, MqttServiceConfig, control, control::Control, service};
use crate::{types::MQTT_LEVEL_3, version::peek_connect_level};

use super::codec::{self as mqtt, Decoded, Encoded, Packet};
use super::connect::{Connect, ConnectAck};
use super::control::{ProtocolMessage, ProtocolMessageAck};
use super::default::{ControlFactory, DefaultProtoSrv, InFlightService};
use super::publish::{Publish, PublishAck};
use super::shared::{MqttShared, MqttSinkPool};
use super::{MqttSink, QoS, Session, ToPublishAck, dispatcher::factory};

/// Type-erased session control factory with MQTT errors and normalized initialization failures.
type ControlPipeline<AppSt, E, Err> =
    PipelineFactory<Session<AppSt>, Control<E>, Option<Encoded>, MqttError<Err>, Failure>;

/// Builder for an MQTT 5 server with separate handshake, publish, and protocol services.
pub struct MqttServer<Im, AppSt, Err, E, Pub, P, M = Identity> {
    /// Factory for application services handling inbound publishes.
    publish: Pub,
    /// Factory for services handling serialized protocol messages.
    protocol: P,
    /// Middleware stack applied to the decoded-packet dispatcher.
    middleware: M,
    /// Factory for connection stop and write-backpressure handling.
    control: ControlPipeline<AppSt, E, Err>,
    /// Reusable acknowledgement and readiness channels shared across connections.
    pool: Rc<MqttSinkPool>,
    /// Carries the intermediate handshake state type without storing a value.
    st: PhantomData<Im>,
}

impl<Im, AppSt, Err, E, Pub, P, M> fmt::Debug for MqttServer<Im, AppSt, Err, E, Pub, P, M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("v5::MqttServer").finish()
    }
}

impl<AppSt, Err, E, Pub> MqttServer<(), AppSt, Err, E, Pub, DefaultProtoSrv<E>, InFlightService>
where
    AppSt: 'static,
    Err: 'static,
    E: 'static,
    Pub: ServiceFactory<Session<AppSt>, Publish, Res = PublishAck> + 'static,
    Pub::Error: ToPublishAck<Error = E>,
    Pub::InitError: IntoFailure,
{
    /// Creates an MQTT 5 server with the supplied inbound publish service.
    ///
    /// Uses unit intermediate handshake state and the default protocol handler.
    pub fn new<I>(publish: I) -> Self
    where
        I: IntoServiceFactory<Pub, Session<AppSt>, Publish>,
    {
        Self::with(publish)
    }
}

impl<Im, AppSt, Err, E, Pub> MqttServer<Im, AppSt, Err, E, Pub, DefaultProtoSrv<E>, InFlightService>
where
    Im: 'static,
    AppSt: 'static,
    Err: 'static,
    E: 'static,
    Pub: ServiceFactory<Session<AppSt>, Publish, Res = PublishAck> + 'static,
    Pub::Error: ToPublishAck<Error = E>,
    Pub::InitError: IntoFailure,
{
    /// Creates an MQTT 5 server parameterized by intermediate handshake state `Im`.
    ///
    /// Application session state is supplied later by the connect service. The
    /// default protocol service handles pings, disconnects, and `QoS 2` releases,
    /// and disconnects on other protocol messages.
    pub fn with<I>(publish: I) -> Self
    where
        I: IntoServiceFactory<Pub, Session<AppSt>, Publish>,
    {
        MqttServer {
            publish: publish.into_factory(),
            protocol: DefaultProtoSrv::default(),
            middleware: InFlightService,
            pool: Rc::new(MqttSinkPool::default()),
            control: ControlPipeline::new(ControlFactory::new(control::DefaultControlService::<
                Err,
                _,
            >::default())),
            st: PhantomData,
        }
    }
}

impl<Im, AppSt, Err, E, Pub, P, M> MqttServer<Im, AppSt, Err, E, Pub, P, M>
where
    Im: 'static,
    AppSt: 'static,
    Err: 'static,
    E: From<P::Error> + 'static,
    Pub: ServiceFactory<Session<AppSt>, Publish, Res = PublishAck> + 'static,
    Pub::Error: ToPublishAck<Error = E>,
    Pub::InitError: IntoFailure,
    P: ServiceFactory<Session<AppSt>, ProtocolMessage, Res = ProtocolMessageAck> + 'static,
    P::InitError: IntoFailure,
{
    #[must_use]
    /// Adds middleware around the decoded-packet dispatcher.
    ///
    /// It wraps publish and protocol packet processing, not the connect service
    /// or the separate connection-control service. Existing middleware is retained.
    pub fn middleware<U>(self, mw: U) -> MqttServer<Im, AppSt, Err, E, Pub, P, Stack<M, U>> {
        MqttServer {
            middleware: Stack::new(self.middleware, mw),
            publish: self.publish,
            protocol: self.protocol,
            control: self.control,
            pool: self.pool,
            st: self.st,
        }
    }

    #[must_use]
    /// Replaces the dispatcher middleware stack.
    ///
    /// This also removes the default in-flight packet-size limiter.
    pub fn replace_middlewares<U>(self, mw: U) -> MqttServer<Im, AppSt, Err, E, Pub, P, U> {
        MqttServer {
            middleware: mw,
            publish: self.publish,
            protocol: self.protocol,
            control: self.control,
            pool: self.pool,
            st: self.st,
        }
    }

    #[must_use]
    /// Replaces the service factory handling inbound protocol messages.
    ///
    /// Protocol messages are processed one at a time with up to 16 buffered
    /// requests, except for pings, which do not wait for a running message.
    /// Publishes are handled separately and can run concurrently.
    pub fn protocol<F, Srv>(self, service: F) -> MqttServer<Im, AppSt, Err, E, Pub, Srv, M>
    where
        F: IntoServiceFactory<Srv, Session<AppSt>, ProtocolMessage>,
        E: From<Srv::Error> + 'static,
        Srv: ServiceFactory<Session<AppSt>, ProtocolMessage, Res = ProtocolMessageAck> + 'static,
        Srv::InitError: IntoFailure,
    {
        MqttServer {
            publish: self.publish,
            protocol: service.into_factory(),
            middleware: self.middleware,
            control: self.control,
            pool: self.pool,
            st: self.st,
        }
    }

    #[must_use]
    /// Replaces the service factory handling connection stop and write-backpressure events.
    ///
    /// The service may return an encoded response. The adapter supplies a default
    /// disconnect for service or protocol errors if the service returns `None`,
    /// and suppresses responses when a disconnect has already been sent. No disconnect
    /// is sent if the service itself fails.
    pub fn control<Srv>(
        self,
        f: impl IntoServiceFactory<Srv, Session<AppSt>, Control<E>>,
    ) -> MqttServer<Im, AppSt, Err, E, Pub, P, M>
    where
        Srv: ServiceFactory<Session<AppSt>, Control<E>, Res = Option<Encoded>> + 'static,
        Srv::Error: Into<Err>,
        Srv::InitError: IntoFailure,
    {
        MqttServer {
            publish: self.publish,
            protocol: self.protocol,
            middleware: self.middleware,
            control: ControlPipeline::new(ControlFactory::new(
                f.into_factory()
                    .map_err(Into::into)
                    .map_init_err(IntoFailure::fail),
            )),
            pool: self.pool,
            st: self.st,
        }
    }

    /// Builds the transport server with a service handling incoming `CONNECT` packets.
    ///
    /// The connect service accepts by returning an acknowledgement containing a
    /// session, or rejects by returning one without a session. Accepted `CONNACK`
    /// properties configure the codec, inbound limits, and keep-alive; outgoing
    /// credits are capped by the client's Receive Maximum.
    pub fn build<S, St>(
        self,
        connect: impl IntoService<S, St, Connect<Im>>,
    ) -> service::MqttServer<
        St,
        Im,
        AppSt,
        Rc<MqttShared>,
        MqttSink,
        Err,
        E,
        impl ServiceFactory<
            Session<AppSt>,
            Decoded,
            Res = Option<Packet>,
            Error = DispatcherError<E>,
            InitError = Failure,
        >,
        M,
    >
    where
        S: Service<St, Connect<Im>, Res = ConnectAck<AppSt>, Error = Err> + 'static,
        St: 'static,
    {
        let connect = ConnectPipeline::new(ConnectService::<Im, AppSt, _> {
            svc: connect.into_service().map_err(Into::into),
            pool: self.pool.clone(),
            _t: PhantomData,
        });

        service::MqttServer::new(
            connect,
            factory(self.publish, self.protocol),
            self.middleware,
            self.control,
        )
    }
}

/// Transport handshake adapter validating `CONNECT` and applying the application response.
struct ConnectService<ImSt, AppSt, S> {
    /// Application connect service producing accepted or rejected acknowledgements.
    svc: S,
    /// Shared pool used when allocating each connection's sink state.
    pool: Rc<MqttSinkPool>,
    /// Carries intermediate handshake and accepted application state types.
    _t: PhantomData<(ImSt, AppSt)>,
}

impl<Hst, ImSt, AppSt, S> Service<Hst, (IoBoxed, ImSt)> for ConnectService<ImSt, AppSt, S>
where
    Hst: 'static,
    S: Service<Hst, Connect<ImSt>, Res = ConnectAck<AppSt>> + 'static,
{
    type Res = (IoBoxed, Rc<MqttShared>, Session<AppSt>, Seconds);
    type Error = MqttError<S::Error>;

    fn bind(&self, ctx: BindCtx<'_>) {
        ctx.bind(&self.svc);
    }

    async fn ready(&self, ctx: Ctx<'_, Self, Hst>) -> Result<(), Self::Error> {
        ctx.ready(&self.svc).await.map_err(MqttError::Service)
    }

    async fn shutdown(&self, ctx: Ctx<'_, Self, Hst>) {
        ctx.shutdown(&self.svc).await;
    }

    #[allow(clippy::too_many_lines)]
    async fn call(
        &self,
        (io, st): (IoBoxed, ImSt),
        ctx: Ctx<'_, Self, Hst>,
    ) -> Result<Self::Res, Self::Error> {
        log::trace!("Starting mqtt v5 Connect");

        let cfg = io.cfg().ctx().get::<MqttServiceConfig>();

        let codec = mqtt::Codec::from_config(&cfg);

        let shared = Rc::new(MqttShared::new(io.get_ref(), codec, self.pool.clone()));
        let guard = service::SinkGuard::new(shared.clone());
        shared.set_max_qos(cfg.max_qos);
        shared.set_receive_max(cfg.max_receive);
        shared.set_topic_alias_max(cfg.max_topic_alias);

        // read first packet
        let connect_codec = ConnectCodec {
            codec: &shared.codec,
            level: Cell::new(None),
        };
        let packet = match timeout_checked(cfg.connect_timeout, io.recv(&connect_codec))
            .await
            .map_err(|()| MqttError::Connect(MqttConnectError::Timeout))?
        {
            Ok(Some(packet)) => packet,
            Ok(None) => {
                log::trace!("{}: Server mqtt is disconnected during Connect", io.tag());
                return Err(MqttError::Connect(MqttConnectError::Disconnected(None)));
            }
            Err(err) => {
                log::trace!(
                    "{}: Error is received during mqtt Connect: {err:?}",
                    io.tag()
                );
                if let Either::Left(ref err) = err {
                    reject_connect(&io, &shared.codec, err, connect_codec.level.get()).await;
                }
                return Err(MqttError::Connect(MqttConnectError::from(err)));
            }
        };

        match packet {
            Decoded::Packet(Packet::Connect(connect), size) => {
                // set max outbound (encoder) packet size
                if let Some(size) = connect.max_packet_size {
                    shared.codec.set_max_outbound_size(size.get());
                }
                shared.set_peer_topic_alias_max(connect.topic_alias_max);
                if let Err(err) = check_will(&connect) {
                    let ack = mqtt::ConnectAck {
                        reason_code: mqtt::ConnectAckReason::ProtocolError,
                        ..Default::default()
                    };
                    return Err(reject_will(&io, &shared.codec, err, ack).await);
                }
                // the application can change the packet
                let will = connect.last_will.as_ref().map(|w| (w.qos, w.retain));
                let keep_alive = connect.keep_alive;
                let request_response_info = connect.request_response_info;
                let has_auth_method = connect.auth_method.is_some();
                let peer_receive_max = connect.receive_max.map(NonZero::get);
                if connect.session_expiry_interval_secs == 0 {
                    shared.set_zero_session_expiry();
                }

                // authenticate mqtt connection
                let mut ack = ctx
                    .call(&self.svc, Connect::new(connect, size, io, st, shared))
                    .await
                    .map_err(|e| MqttError::Connect(MqttConnectError::Service(e)))?;

                // [MQTT-3.1.2-28]
                if !request_response_info {
                    ack.packet.response_info = None;
                }
                // [MQTT-4.12.0-6]
                if !has_auth_method {
                    ack.packet.auth_method = None;
                    ack.packet.auth_data = None;
                }

                if let Some(session) = ack.session {
                    let shared = ack.shared;

                    if let Some((qos, retain)) = will
                        && let Err((err, reason_code)) = check_will_limits(qos, retain, &ack.packet)
                    {
                        let pkt = mqtt::ConnectAck {
                            reason_code,
                            max_qos: ack.packet.max_qos,
                            retain_available: ack.packet.retain_available,
                            ..Default::default()
                        };
                        return Err(reject_will(&ack.io, &shared.codec, err, pkt).await);
                    }
                    log::trace!("Sending: {:#?}", ack.packet);

                    shared.set_max_qos(ack.packet.max_qos);
                    shared.set_receive_max(ack.packet.receive_max.get());
                    shared.set_topic_alias_max(ack.packet.topic_alias_max);
                    shared
                        .codec
                        .set_max_inbound_size(ack.packet.max_packet_size.unwrap_or(0));
                    shared
                        .codec
                        .set_retain_available(ack.packet.retain_available);
                    shared
                        .codec
                        .set_sub_ids_available(ack.packet.subscription_identifiers_available);
                    shared
                        .codec
                        .set_shared_subs_available(ack.packet.shared_subscription_available);
                    shared
                        .codec
                        .set_wildcard_subs_available(ack.packet.wildcard_subscription_available);
                    let keep_alive = super::connect::server_keep_alive(
                        keep_alive,
                        ack.keepalive,
                        &mut ack.packet.server_keepalive_sec,
                    );

                    // outbound receive max
                    let max_send_cfg = ack.max_send.unwrap_or_else(|| cfg.max_send());
                    let max_send =
                        peer_receive_max.map_or(max_send_cfg, |val| cmp::min(max_send_cfg, val));
                    shared.set_cap(max_send as usize);

                    ack.io.encode(
                        Encoded::Packet(Packet::ConnectAck(Box::new(ack.packet))),
                        &shared.codec,
                    )?;

                    guard.disarm();
                    Ok((ack.io, shared.clone(), session, Seconds(keep_alive)))
                } else {
                    log::trace!("Failed to complete Connect: {:#?}", ack.packet);

                    ack.io.encode(
                        Encoded::Packet(Packet::ConnectAck(Box::new(ack.packet))),
                        &ack.shared.codec,
                    )?;
                    let _ = ack.io.shutdown().await;
                    Err(MqttError::Connect(MqttConnectError::Disconnected(None)))
                }
            }
            Decoded::Packet(packet, _) => {
                log::info!(
                    "MQTT-3.1.0-1: Expected CONNECT packet, received {}",
                    packet.packet_type()
                );
                Err(MqttError::Connect(MqttConnectError::Protocol(
                    MqttProtocolError::unexpected_packet(
                        packet.packet_type(),
                        "Expected CONNECT packet [MQTT-3.1.0-1]",
                    ),
                )))
            }
            Decoded::Publish(..) => {
                log::info!("MQTT-3.1.0-1: Expected CONNECT packet, received PUBLISH");
                Err(MqttError::Connect(MqttConnectError::Protocol(
                    MqttProtocolError::unexpected_packet(
                        crate::types::packet_type::PUBLISH_START,
                        "Expected CONNECT packet [MQTT-3.1.0-1]",
                    ),
                )))
            }
            Decoded::PayloadChunk(..) => unreachable!(),
        }
    }
}

/// Validates the will topic name and rejects wildcards in its response topic.
///
/// Enforces MQTT 5.0 section 3.1.3.3 and [MQTT-3.3.2-14] in section 3.1.3.2.6.
fn check_will(connect: &mqtt::Connect) -> Result<(), SpecViolation> {
    let Some(will) = &connect.last_will else {
        return Ok(());
    };
    crate::topic::check_will_topic(&will.topic)?;
    if will
        .response_topic
        .as_ref()
        .is_some_and(|t| t.contains(['+', '#']))
    {
        return Err(SpecViolation::Will_3_3_2_14);
    }
    Ok(())
}

/// Checks the will against the limits of the accepted `CONNACK`.
///
/// Enforces [MQTT-3.2.2-12] and [MQTT-3.2.2-13] (MQTT 5.0, 3.2.2.3.4 and 3.2.2.3.5).
fn check_will_limits(
    qos: QoS,
    retain: bool,
    ack: &mqtt::ConnectAck,
) -> Result<(), (SpecViolation, mqtt::ConnectAckReason)> {
    if qos > ack.max_qos {
        Err((
            SpecViolation::Will_3_2_2_12,
            mqtt::ConnectAckReason::QosNotSupported,
        ))
    } else if retain && !ack.retain_available {
        Err((
            SpecViolation::Will_3_2_2_13,
            mqtt::ConnectAckReason::RetainNotSupported,
        ))
    } else {
        Ok(())
    }
}

/// Sends the failed `CONNACK` for an invalid will and closes the connection.
async fn reject_will<E>(
    io: &IoBoxed,
    codec: &mqtt::Codec,
    err: SpecViolation,
    mut ack: mqtt::ConnectAck,
) -> MqttError<E> {
    log::info!("{}: {err}", io.tag());
    ack.reason_string = Some(ByteString::from_static(err.as_str()));
    let pkt = Packet::ConnectAck(Box::new(ack));
    log::trace!("Sending failed handshake ack: {pkt:#?}");
    if io.encode(Encoded::Packet(pkt), codec).is_ok() {
        let _ = io.shutdown().await;
    }
    MqttError::Connect(MqttConnectError::Protocol(MqttProtocolError::spec(err)))
}

/// Decodes the first packet while retaining the `CONNECT` protocol level.
struct ConnectCodec<'a> {
    /// Connection codec used to decode the first packet.
    codec: &'a mqtt::Codec,
    /// Protocol level cached once enough `CONNECT` bytes arrive, for rejection format selection.
    level: Cell<Option<u8>>,
}

impl Decoder for ConnectCodec<'_> {
    type Item = Decoded;
    type Error = DecodeError;

    fn decode(&self, src: &mut BytesMut) -> Result<Option<Decoded>, DecodeError> {
        if self.level.get().is_none() {
            self.level.set(peek_connect_level(src).ok().flatten());
        }
        self.codec.decode(src)
    }
}

/// Sends a version-appropriate rejection for an unsupported protocol level.
///
/// Other decode errors are left to the caller; successful encoding is followed
/// by transport shutdown.
///
/// Server MAY send CONNACK 0x84 if the Protocol Version is not 5,
/// [MQTT-3.1.2-2] (MQTT 5.0, 3.1.2.2). MQTT 3.1 and 3.1.1 clients cannot
/// decode v5 CONNACK, they get v3 CONNACK 0x01, [MQTT-3.1.2-2] (MQTT 3.1.1, 3.1.2.2)
async fn reject_connect(io: &IoBoxed, codec: &mqtt::Codec, err: &DecodeError, level: Option<u8>) {
    if *err != DecodeError::UnsupportedProtocolLevel {
        return;
    }
    if matches!(level, Some(3 | MQTT_LEVEL_3)) {
        crate::v3::reject_connect(io, &crate::v3::codec::Codec::default(), err).await;
    } else {
        let pkt = Packet::ConnectAck(Box::new(mqtt::ConnectAck {
            reason_code: mqtt::ConnectAckReason::UnsupportedProtocolVersion,
            ..Default::default()
        }));
        log::trace!("Sending failed handshake ack: {pkt:#?}");
        if io.encode(Encoded::Packet(pkt), codec).is_ok() {
            let _ = io.shutdown().await;
        }
    }
}

/// Unit tests for server builder formatting.
#[cfg(test)]
mod tests {
    use std::{convert::Infallible, io};

    use super::*;

    /// Unconvertible publish error used to instantiate the server builder.
    #[derive(Debug)]
    struct TestError;

    impl From<Infallible> for TestError {
        fn from(_: Infallible) -> Self {
            TestError
        }
    }

    impl TryFrom<TestError> for PublishAck {
        type Error = TestError;

        fn try_from(err: TestError) -> Result<Self, Self::Error> {
            Err(err)
        }
    }

    /// STATEMENT: Server builder debug output identifies the MQTT 5 server type.
    ///
    /// HOW:
    /// - Construct a server with a publish handler that returns a successful acknowledgement.
    /// - Format the builder and check that the output contains `v5::MqttServer`.
    #[test]
    fn test_debug() {
        let server = MqttServer::<(), (), io::Error, _, _, _, _>::new(ntex_service::fn_service(
            async |p: Publish| Ok::<_, TestError>(p.ack()),
        ));
        assert!(format!("{server:?}").contains("v5::MqttServer"));
    }
}
