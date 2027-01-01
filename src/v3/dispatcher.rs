use std::{cell::Cell, cell::RefCell, marker::PhantomData, num::NonZeroU16, rc::Rc};

use ntex_error::{Failure, IntoFailure};
use ntex_io::CloseReason;
use ntex_service::{BindCtx, Ctx, Service, ServiceFactory, cfg::Cfg};
use ntex_util::services::buffer::BufferServiceError;
use ntex_util::{HashMap, future::join, hash_map};

use crate::error::{DecodeError, DispatcherError, MqttProtocolError, PayloadError, SpecViolation};
use crate::payload::{Payload, PayloadStatus};
use crate::protocol::ProtocolService;
use crate::{MqttServiceConfig, types::QoS, types::packet_type};

use super::codec::{Decoded, Packet};
use super::control::{
    ProtocolMessage, ProtocolMessageAck, ProtocolMessageKind, Subscribe, Unsubscribe,
};
use super::{Session, publish::Publish, shared::Ack, shared::MqttShared};

/// Build per-session dispatchers with bounded protocol-message handling, sequential
/// except for pings.
pub(super) fn factory<AppSt, Sf, Ctl>(
    publish: Sf,
    control: Ctl,
) -> impl ServiceFactory<
    Session<AppSt>,
    Decoded,
    Res = Option<Packet>,
    Error = DispatcherError<Sf::Error>,
    InitError = Failure,
>
where
    AppSt: 'static,
    Sf: ServiceFactory<Session<AppSt>, Publish, Res = ()> + 'static,
    Sf::InitError: IntoFailure,
    Ctl: ServiceFactory<Session<AppSt>, ProtocolMessage, Res = ProtocolMessageAck> + 'static,
    Ctl::Error: Into<Sf::Error>,
    Ctl::InitError: IntoFailure,
{
    ntex_service::factory(async move |st: &Session<AppSt>| {
        // create services
        let sink = st.sink().shared();
        let fut = join(publish.create(st), control.create(st));
        let (publish, control) = fut.await;

        let publish = publish.map_err(IntoFailure::fail)?;
        let control = control.map_err(IntoFailure::fail)?;

        let on_call = {
            let sink = sink.clone();
            move |msg: &ProtocolMessage| {
                if matches!(msg, ProtocolMessage::Disconnect(_)) {
                    sink.set_disconnect_taken();
                }
            }
        };
        let is_ping = |msg: &ProtocolMessage| matches!(msg, ProtocolMessage::Ping(_));
        let control = ProtocolService::new(control, is_ping, on_call).map_err(|err| match err {
            BufferServiceError::Service(e) => DispatcherError::Service(e.into()),
            BufferServiceError::RequestCanceled => {
                DispatcherError::Protocol(MqttProtocolError::ReadTimeout)
            }
        });

        let cfg: Cfg<MqttServiceConfig> = st.cfg();
        Ok(Dispatcher::new(sink, publish, control, cfg))
    })
}

impl crate::inflight::SizedRequest for Decoded {
    fn size(&self) -> u32 {
        if let Decoded::Packet(_, size) | Decoded::Publish(_, _, size, _) = self {
            *size
        } else {
            0
        }
    }

    fn has_more_chunks(&self) -> bool {
        match self {
            Decoded::Publish(publish, payload, ..) => publish.payload_size != payload.len() as u32,
            Decoded::PayloadChunk(_, eof) => !eof,
            Decoded::Packet(..) => false,
        }
    }

    fn is_last_chunk(&self) -> bool {
        matches!(self, Decoded::PayloadChunk(_, true))
    }

    /// `max_receive` limits incoming publish packets only, acks and pings
    /// are processed while publish handlers wait for them
    fn is_limited(&self) -> bool {
        matches!(self, Decoded::Publish(..))
    }

    /// Payload chunks follow their publish, publishes received before
    /// DISCONNECT are processed before it
    fn is_ordered(&self) -> bool {
        matches!(
            self,
            Decoded::PayloadChunk(..) | Decoded::Packet(Packet::Disconnect, _)
        )
    }
}

/// Dispatch incoming packets while tracking identifiers and streamed payload ownership.
pub(crate) struct Dispatcher<St, T, C, E> {
    /// Session-specific application service handling incoming publish messages.
    publish: T,
    /// Protocol service, shared sink, and incoming packet-identifier ownership.
    inner: Inner<C>,
    /// Per-connection protocol limits and payload-buffer configuration.
    cfg: Cfg<MqttServiceConfig>,
    /// Payload chunks of an ignored PUBLISH are dropped
    discard_payload: Cell<bool>,
    /// Tracks session-state and application-error types.
    st: PhantomData<(St, E)>,
}

/// Connection protocol state shared by concurrent publish and control calls.
struct Inner<C> {
    /// Protocol-message service, serialized except for pings, with bounded buffering.
    control: C,
    /// Shared outgoing acknowledgment tracking, transport, and active payload state.
    sink: Rc<MqttShared>,
    /// Incoming packet identifiers reserved until their acknowledgment exchange completes.
    inflight: RefCell<HashMap<NonZeroU16, InFlight>>,
}

/// State of a packet id used by the client
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum InFlight {
    /// PUBLISH is processed by the publish service
    Publish(QoS),
    /// PUBREC is sent, PUBREL is expected
    Received,
    /// SUBSCRIBE or UNSUBSCRIBE is processed by the control service
    Subscribe,
}

impl<St, T, C, E> Dispatcher<St, T, C, E>
where
    T: Service<St, Publish, Res = (), Error = E>,
    C: Service<St, ProtocolMessage, Res = ProtocolMessageAck, Error = DispatcherError<E>> + 'static,
{
    /// Create a dispatcher with empty incoming identifier tracking and no discarded payload.
    pub(crate) fn new(
        sink: Rc<MqttShared>,
        publish: T,
        control: C,
        cfg: Cfg<MqttServiceConfig>,
    ) -> Self {
        Self {
            cfg,
            publish,
            discard_payload: Cell::new(false),
            inner: Inner {
                sink,
                control,
                inflight: RefCell::new(HashMap::default()),
            },
            st: PhantomData,
        }
    }

    /// Return the connection log tag from its shared transport state.
    fn tag(&self) -> &'static str {
        self.inner.sink.tag()
    }
}

impl<St, T, C, E> Service<St, Decoded> for Dispatcher<St, T, C, E>
where
    E: 'static,
    T: Service<St, Publish, Res = (), Error = E> + 'static,
    C: Service<St, ProtocolMessage, Res = ProtocolMessageAck, Error = DispatcherError<E>> + 'static,
{
    type Res = Option<Packet>;
    type Error = DispatcherError<E>;

    fn bind(&self, ctx: BindCtx<'_>) {
        self.inner.sink.payload.bind(&ctx);
        ctx.bind(&self.publish);
        ctx.bind(&self.inner.control);
    }

    #[inline]
    async fn ready(&self, ctx: Ctx<'_, Self, St>) -> Result<(), Self::Error> {
        let (res1, res2) = join(ctx.ready(&self.publish), ctx.ready(&self.inner.control)).await;
        // payload backpressure, reading pauses while the streamed payload buffer
        // is above its high watermark, the connection is closed if the payload
        // receiver is dropped before the stream ends
        if res1.is_ok()
            && res2.is_ok()
            && self.inner.sink.payload.ready().await != PayloadStatus::Ready
        {
            self.inner.sink.force_close();
        }

        res1.map_err(DispatcherError::Service)?;
        res2?;
        Ok(())
    }

    async fn shutdown(&self, ctx: Ctx<'_, Self, St>) {
        self.inner.sink.drop_payload(&PayloadError::Disconnected);
        self.inner.sink.close();

        ctx.shutdown(&self.inner.control).await;
        ctx.shutdown(&self.publish).await;
    }

    #[allow(clippy::too_many_lines)]
    async fn call(&self, req: Decoded, ctx: Ctx<'_, Self, St>) -> Result<Self::Res, Self::Error> {
        log::trace!("{}; Dispatch v3 packet: {:#?}", self.tag(), req);

        match req {
            Decoded::Publish(publish, payload, size, ticket) => {
                if publish.topic.contains(['#', '+']) {
                    return Err(SpecViolation::Pub_3_3_2_2.into());
                }

                let inner = &self.inner;
                let packet_id = publish.packet_id;

                // check for duplicated packet id
                if let Some(pid) = packet_id {
                    let state = inner.inflight.borrow().get(&pid).copied();
                    match state {
                        None => {
                            inner
                                .inflight
                                .borrow_mut()
                                .insert(pid, InFlight::Publish(publish.qos));
                        }
                        // a re-delivery keeps the packet id [MQTT-2.3.1-3], [MQTT-3.3.1-1]
                        // and is not a new publication until the ack is sent [MQTT-4.3.2-2],
                        // for QoS 2 irrespective of DUP [MQTT-4.3.3-2],
                        // the ack of the first delivery acks both
                        Some(InFlight::Publish(qos))
                            if qos == publish.qos && (publish.dup || qos == QoS::ExactlyOnce) =>
                        {
                            log::trace!(
                                "{}: Re-delivered publish packet is ignored: {:?}",
                                self.tag(),
                                pid
                            );
                            if publish.payload_size != payload.len() as u32 {
                                self.discard_payload.set(true);
                            }
                            return Ok(None);
                        }
                        // until PUBREL, any subsequent PUBLISH with the same packet id is
                        // acked by PUBREC and is not delivered, irrespective of DUP [MQTT-4.3.3-2]
                        Some(InFlight::Received) if publish.qos == QoS::ExactlyOnce => {
                            log::trace!(
                                "{}: Re-delivered publish packet is received: {:?}",
                                self.tag(),
                                pid
                            );
                            if publish.payload_size != payload.len() as u32 {
                                self.discard_payload.set(true);
                            }
                            return Ok(Some(Packet::PublishReceived { packet_id: pid }));
                        }
                        Some(_) => {
                            log::trace!(
                                "{}: Duplicated packet id for publish packet: {:?}",
                                self.tag(),
                                pid
                            );
                            return Err(SpecViolation::PacketId_2_2_1_3_Pub.into());
                        }
                    }
                }

                // check max allowed qos
                if publish.qos > self.cfg.max_qos {
                    log::trace!(
                        "{}: Max allowed QoS is violated, max {:?} provided {:?}",
                        self.tag(),
                        self.cfg.max_qos,
                        publish.qos
                    );
                    return Err(SpecViolation::Connack_3_2_2_11.into());
                }

                if !inner.sink.is_active()
                    && self
                        .cfg
                        .handle_qos_after_disconnect
                        .is_none_or(|max_qos| publish.qos > max_qos)
                {
                    // payload chunks of the dropped publish are dropped as well
                    if publish.payload_size != payload.len() as u32 {
                        self.discard_payload.set(true);
                    }
                    return Ok(None);
                }

                let payload = if publish.payload_size == payload.len() as u32 {
                    Payload::from_bytes(payload)
                } else {
                    self.inner
                        .sink
                        .payload
                        .start(payload, self.cfg.max_payload_buffer_size)
                };

                publish_fn(
                    &self.publish,
                    Publish::new(publish, payload, size).with_ticket(ticket),
                    packet_id,
                    inner,
                    ctx,
                )
                .await
            }
            Decoded::PayloadChunk(buf, eof) => {
                if self.discard_payload.get() {
                    if eof {
                        self.discard_payload.set(false);
                    }
                    Ok(None)
                } else if self.inner.sink.payload.feed(buf, eof) {
                    Ok(None)
                } else {
                    Err(MqttProtocolError::Decode(DecodeError::UnexpectedPayload).into())
                }
            }
            Decoded::Packet(Packet::PublishAck { packet_id }, _) => {
                if let Err(e) = self.inner.sink.pkt_ack(Ack::Publish(packet_id)) {
                    Err(e.into())
                } else {
                    Ok(None)
                }
            }
            Decoded::Packet(Packet::PublishReceived { packet_id }, _) => {
                if let Err(e) = self.inner.sink.pkt_ack(Ack::Receive(packet_id)) {
                    Err(e.into())
                } else {
                    Ok(None)
                }
            }
            Decoded::Packet(Packet::PublishRelease { packet_id }, _) => {
                let state = self.inner.inflight.borrow().get(&packet_id).copied();
                if state == Some(InFlight::Received) {
                    self.inner
                        .control(ProtocolMessage::pubrel(packet_id), ctx)
                        .await
                } else if state.is_some() {
                    // PUBREL is sent in response to PUBREC [MQTT-4.3.3-1]
                    Err(MqttProtocolError::unexpected_packet(
                        packet_type::PUBREL,
                        "PublishRelease packet before PublishReceived",
                    )
                    .into())
                } else {
                    // PUBREL is re-sent after a session resumes [MQTT-4.4.0-1], the
                    // release could be already completed, PUBCOMP is required [MQTT-4.3.3-2]
                    log::trace!(
                        "{}: Unknown packet-id in PublishRelease packet: {:?}",
                        self.tag(),
                        packet_id
                    );
                    Ok(Some(Packet::PublishComplete { packet_id }))
                }
            }
            Decoded::Packet(Packet::PublishComplete { packet_id }, _) => {
                if let Err(e) = self.inner.sink.pkt_ack(Ack::Complete(packet_id)) {
                    Err(e.into())
                } else {
                    Ok(None)
                }
            }
            Decoded::Packet(Packet::PingRequest, _) => {
                self.inner.control(ProtocolMessage::ping(), ctx).await
            }
            Decoded::Packet(
                Packet::Subscribe {
                    packet_id,
                    topic_filters,
                },
                size,
            ) => {
                if !self.inner.sink.is_active() {
                    Ok(None)
                } else if topic_filters
                    .iter()
                    .any(|(tf, _)| !crate::topic::is_valid(tf))
                {
                    Err(SpecViolation::Subs_4_7_1.into())
                } else if !self.inner.insert_inflight(packet_id, InFlight::Subscribe) {
                    log::trace!(
                        "{}: Duplicated packet id for subscribe packet: {:?}",
                        self.tag(),
                        packet_id
                    );
                    Err(SpecViolation::PacketId_2_2_1_3_Sub.into())
                } else {
                    self.inner
                        .control(
                            ProtocolMessage::subscribe(Subscribe::new(
                                packet_id,
                                size,
                                topic_filters,
                            )),
                            ctx,
                        )
                        .await
                }
            }
            Decoded::Packet(
                Packet::Unsubscribe {
                    packet_id,
                    topic_filters,
                },
                size,
            ) => {
                if !self.inner.sink.is_active() {
                    Ok(None)
                } else if topic_filters.iter().any(|tf| !crate::topic::is_valid(tf)) {
                    Err(SpecViolation::Subs_4_7_1.into())
                } else if !self.inner.insert_inflight(packet_id, InFlight::Subscribe) {
                    log::trace!(
                        "{}: Duplicated packet id for unsubscribe packet: {:?}",
                        self.tag(),
                        packet_id
                    );
                    Err(SpecViolation::PacketId_2_2_1_3_Unsub.into())
                } else {
                    self.inner
                        .control(
                            ProtocolMessage::unsubscribe(Unsubscribe::new(
                                packet_id,
                                size,
                                topic_filters,
                            )),
                            ctx,
                        )
                        .await
                }
            }
            Decoded::Packet(Packet::Disconnect, _) => {
                self.inner.sink.set_close_reason(CloseReason::PeerGone);
                self.inner
                    .control(ProtocolMessage::remote_disconnect(), ctx)
                    .await
            }
            // a second CONNECT is a protocol violation [MQTT-3.1.0-2], the connection is
            // closed on a protocol violation [MQTT-4.8.0-1]
            Decoded::Packet(Packet::Connect(_), _) => Err(MqttProtocolError::unexpected_packet(
                packet_type::CONNECT,
                "[MQTT-3.1.0-2] Second CONNECT packet is received",
            )
            .into()),
            Decoded::Packet(
                pkt @ (Packet::ConnectAck(_)
                | Packet::SubscribeAck { .. }
                | Packet::UnsubscribeAck { .. }
                | Packet::PingResponse),
                _,
            ) => Err(MqttProtocolError::unexpected_packet(
                pkt.packet_type(),
                "Packet of the type is not expected from client",
            )
            .into()),
        }
    }
}

/// Await application handling and update identifier ownership before selecting the publish acknowledgment.
async fn publish_fn<'f, St, T, C, E>(
    svc: &'f T,
    pkt: Publish,
    packet_id: Option<NonZeroU16>,
    inner: &'f Inner<C>,
    ctx: Ctx<'f, Dispatcher<St, T, C, E>, St>,
) -> Result<Option<Packet>, DispatcherError<E>>
where
    T: Service<St, Publish, Res = (), Error = E>,
    C: Service<St, ProtocolMessage, Res = ProtocolMessageAck, Error = DispatcherError<E>>,
{
    let qos2 = pkt.qos() == QoS::ExactlyOnce;
    match ctx.call(svc, pkt).await {
        Ok(()) => {
            log::trace!(
                "{}: Publish result for packet {:?} is ready",
                inner.sink.tag(),
                packet_id
            );

            if let Some(packet_id) = packet_id {
                if qos2 {
                    inner
                        .inflight
                        .borrow_mut()
                        .insert(packet_id, InFlight::Received);
                    Ok(Some(Packet::PublishReceived { packet_id }))
                } else {
                    inner.inflight.borrow_mut().remove(&packet_id);
                    Ok(Some(Packet::PublishAck { packet_id }))
                }
            } else {
                Ok(None)
            }
        }
        Err(e) => Err(DispatcherError::Service(e)),
    }
}

impl<C> Inner<C> {
    /// Marks the packet id as used, returns `false` if it is already in use
    fn insert_inflight(&self, packet_id: NonZeroU16, state: InFlight) -> bool {
        match self.inflight.borrow_mut().entry(packet_id) {
            hash_map::Entry::Occupied(_) => false,
            hash_map::Entry::Vacant(entry) => {
                entry.insert(state);
                true
            }
        }
    }

    /// Handle a protocol message, release completed identifiers, and produce the reply packet.
    async fn control<St, T, E>(
        &self,
        pkt: ProtocolMessage,
        ctx: Ctx<'_, Dispatcher<St, T, C, E>, St>,
    ) -> Result<Option<Packet>, DispatcherError<E>>
    where
        C: Service<St, ProtocolMessage, Res = ProtocolMessageAck, Error = DispatcherError<E>>,
    {
        match ctx.call(&self.control, pkt).await {
            Ok(item) => {
                let packet = match item.result {
                    ProtocolMessageKind::Ping => Some(Packet::PingResponse),
                    ProtocolMessageKind::Subscribe(res) => {
                        self.inflight.borrow_mut().remove(&res.packet_id);
                        Some(Packet::SubscribeAck {
                            status: res.codes,
                            packet_id: res.packet_id,
                        })
                    }
                    ProtocolMessageKind::Unsubscribe(res) => {
                        self.inflight.borrow_mut().remove(&res.packet_id);
                        Some(Packet::UnsubscribeAck {
                            packet_id: res.packet_id,
                        })
                    }
                    ProtocolMessageKind::Disconnect => {
                        self.sink.drop_payload(&PayloadError::Service);
                        self.sink.close();
                        None
                    }
                    ProtocolMessageKind::Nothing => None,
                    ProtocolMessageKind::PublishRelease(packet_id) => {
                        self.inflight.borrow_mut().remove(&packet_id);
                        Some(Packet::PublishComplete { packet_id })
                    }
                    ProtocolMessageKind::PublishAck(_) => unreachable!(),
                };
                Ok(packet)
            }
            Err(err) => {
                self.sink.drop_payload(&PayloadError::Service);
                self.sink.close();
                Err(err)
            }
        }
    }
}

/// Unit tests for packet dispatch, redelivery, and payload flow control.
#[cfg(test)]
mod tests {
    use std::{future::Future, pin::Pin};

    use ntex_bytes::{ByteString, Bytes};
    use ntex_io::{Io, testing::IoTest};
    use ntex_service::{Pipeline, cfg::SharedCfg, fn_service};
    use ntex_util::{future::lazy, time::Millis, time::Seconds, time::sleep};

    use super::*;
    use crate::{error, v3::MqttSink, v3::codec};

    /// Test dispatcher pipeline accepting decoded packets and returning optional acknowledgments.
    type Disp<E> = Pipeline<Decoded, Option<Packet>, DispatcherError<E>>;

    /// Create a test packet identifier.
    ///
    /// # Panics
    ///
    /// Panics if `id` is zero.
    fn pid(id: u16) -> NonZeroU16 {
        NonZeroU16::new(id).unwrap()
    }

    /// Acknowledge supported protocol messages with an infallible test service.
    async fn ack(msg: ProtocolMessage) -> Result<ProtocolMessageAck, DispatcherError<()>> {
        Ok(msg.ack())
    }

    /// Create a test connection and dispatcher with the supplied services and configuration.
    fn dispatcher<T, C, E>(
        cfg: MqttServiceConfig,
        publish: T,
        control: C,
    ) -> (Io, Rc<MqttShared>, Disp<E>)
    where
        E: 'static,
        T: Service<Session<()>, Publish, Res = (), Error = E> + 'static,
        C: Service<
                Session<()>,
                ProtocolMessage,
                Res = ProtocolMessageAck,
                Error = DispatcherError<E>,
            > + 'static,
    {
        let cfg: SharedCfg = SharedCfg::new("DBG").add(cfg).into();
        let io = Io::new(IoTest::create().0, cfg.clone());
        let shared = Rc::new(MqttShared::new(
            io.get_ref(),
            codec::Codec::default(),
            false,
            Rc::default(),
        ));
        let disp = Pipeline::new(
            Session::new((), MqttSink::new(shared.clone()), SharedCfg::default()),
            Dispatcher::new(shared.clone(), publish, control, cfg.get()),
        );
        (io, shared, disp)
    }

    /// STATEMENT: Response-queue slots store packets more compactly than full encoder items.
    ///
    /// HOW:
    /// - Compare the sizes of a shared-state queue slot, `Packet`, and `codec::Encoded`.
    /// - Assert the slot is no larger than a packet and smaller than an encoder item.
    #[test]
    fn test_queue_slot_size() {
        use std::mem::size_of;

        /// Response-queue entry whose size is compared with packet and encoder item sizes.
        type Slot = crate::io::QueueSlot<MqttShared>;
        assert!(size_of::<Slot>() <= size_of::<Packet>());
        assert!(size_of::<Slot>() < size_of::<codec::Encoded>());
    }

    /// STATEMENT: A new `QoS 1` publication cannot reuse a packet identifier while its first delivery is pending.
    ///
    /// HOW:
    /// - Poll a slow `QoS 1` publication once, then submit another non-duplicate publication with the same identifier.
    /// - Assert dispatch returns the publish identifier-in-use specification violation.
    #[ntex::test]
    async fn test_dup_packet_id() {
        let (_io, _, disp) = dispatcher(
            MqttServiceConfig::new().set_max_qos(QoS::AtLeastOnce),
            fn_service(async |_| {
                sleep(Seconds(10)).await;
                Ok(())
            }),
            fn_service(ack),
        );

        let mut f = Box::pin(disp.call(publish(1, QoS::AtLeastOnce, false, "")));
        let _ = lazy(|cx| Pin::new(&mut f).poll(cx)).await;

        let res = disp.call(publish(1, QoS::AtLeastOnce, false, "")).await;
        assert_violation(
            &res,
            &error::ViolationInner::Spec(error::SpecViolation::PacketId_2_2_1_3_Pub),
        );
    }

    /// STATEMENT: Unknown acknowledgments and invalid subscription filters are rejected, but unknown PUBREL is completed.
    ///
    /// HOW:
    /// - Dispatch unknown delivery acknowledgment identifiers and assert protocol errors, while unknown PUBREL yields PUBCOMP and leaves the sink active.
    /// - Dispatch SUBSCRIBE and UNSUBSCRIBE with empty filters and compare their specification violations.
    #[ntex::test]
    async fn test_spec_violations() {
        let cfg = || MqttServiceConfig::new().set_max_qos(QoS::AtLeastOnce);
        let (_io, shared, disp) = dispatcher(
            cfg(),
            fn_service(async |_: Publish| Ok::<_, ()>(())),
            fn_service(ack),
        );

        // unknown PublishRelease, [MQTT-4.4.0-1]
        let pkt = disp
            .call(Decoded::Packet(
                Packet::PublishRelease {
                    packet_id: pid(100),
                },
                999,
            ))
            .await
            .ok()
            .unwrap();
        assert_eq!(
            pkt,
            Some(Packet::PublishComplete {
                packet_id: pid(100)
            })
        );
        assert!(shared.is_active());

        // unknown PublishAck, PublishReceived, PublishComplete
        for pkt in [
            Packet::PublishAck {
                packet_id: pid(100),
            },
            Packet::PublishReceived {
                packet_id: pid(100),
            },
            Packet::PublishComplete {
                packet_id: pid(100),
            },
        ] {
            let err = disp.call(Decoded::Packet(pkt, 999)).await.err().unwrap();
            let DispatcherError::Protocol(MqttProtocolError::ProtocolViolation(err)) = err else {
                panic!()
            };
            let error::ViolationInner::Common { reason, .. } = err.inner else {
                panic!()
            };
            assert_eq!(
                reason,
                crate::v5::codec::DisconnectReasonCode::ProtocolError
            );
        }

        // protocol violations close the connection, subscriptions are
        // ignored on a closed connection
        let (_io, _, disp) = dispatcher(
            cfg(),
            fn_service(async |_: Publish| Ok::<_, ()>(())),
            fn_service(ack),
        );
        let invalid = error::ViolationInner::Spec(error::SpecViolation::Subs_4_7_1);

        // subscribe invalid topic
        let res = disp
            .call(Decoded::Packet(
                Packet::Subscribe {
                    packet_id: pid(1),
                    topic_filters: vec![(ByteString::new(), QoS::AtLeastOnce)],
                },
                999,
            ))
            .await;
        assert_violation(&res, &invalid);

        // unsubscribe invalid topic
        let res = disp
            .call(Decoded::Packet(
                Packet::Unsubscribe {
                    packet_id: pid(1),
                    topic_filters: vec![ByteString::new()],
                },
                999,
            ))
            .await;
        assert_violation(&res, &invalid);
    }

    /// Dispatcher with a publish service that counts calls and sleeps for
    /// `publish/slow` topic, the control service sleeps for SUBSCRIBE
    fn redelivery_dispatcher(counter: &Rc<Cell<usize>>) -> (Io, Rc<MqttShared>, Disp<()>) {
        let counter = counter.clone();
        dispatcher(
            MqttServiceConfig::new().set_max_qos(QoS::ExactlyOnce),
            fn_service(move |pkt: Publish| {
                let counter = counter.clone();
                async move {
                    counter.set(counter.get() + 1);
                    if pkt.topic().path() == "publish/slow" {
                        sleep(Millis(100)).await;
                    }
                    Ok::<_, ()>(())
                }
            }),
            fn_service(async |msg: ProtocolMessage| {
                if matches!(msg, ProtocolMessage::Subscribe(_)) {
                    sleep(Millis(100)).await;
                }
                Ok::<_, DispatcherError<()>>(msg.ack())
            }),
        )
    }
    /// Create a test publication with no payload bytes.
    fn publish(id: u16, qos: QoS, dup: bool, topic: &'static str) -> Decoded {
        publish_chunk(id, qos, dup, topic, 0, b"")
    }

    /// Create a test publication announcing `payload_size` bytes and carrying its first chunk.
    fn publish_chunk(
        id: u16,
        qos: QoS,
        dup: bool,
        topic: &'static str,
        payload_size: u32,
        payload: &'static [u8],
    ) -> Decoded {
        Decoded::Publish(
            Box::new(codec::Publish {
                dup,
                retain: false,
                qos,
                topic: ByteString::from_static(topic),
                packet_id: NonZeroU16::new(id),
                payload_size,
            }),
            Bytes::from_static(payload),
            999,
            None,
        )
    }

    /// Assert that dispatch failed with the expected protocol-violation details.
    fn assert_violation<T: std::fmt::Debug>(
        res: &Result<T, DispatcherError<()>>,
        expected: &error::ViolationInner,
    ) {
        let Err(DispatcherError::Protocol(MqttProtocolError::ProtocolViolation(err))) = res else {
            panic!("expected protocol violation, got {res:?}")
        };
        assert_eq!(&err.inner, expected);
    }

    /// STATEMENT: A duplicate `QoS 1` delivery is suppressed until PUBACK releases its identifier.
    ///
    /// HOW:
    /// - Start a slow publication, resend it with the duplicate flag, and check the handler ran only once.
    /// - Await the original PUBACK, resend again, and verify a second delivery, PUBACK, and active connection.
    #[ntex::test]
    async fn test_redelivered_publish_qos1() {
        let counter = Rc::new(Cell::new(0));
        let (_io, shared, disp) = redelivery_dispatcher(&counter);

        let mut f = Box::pin(disp.call(publish(1, QoS::AtLeastOnce, false, "publish/slow")));
        let _ = lazy(|cx| Pin::new(&mut f).poll(cx)).await;
        assert_eq!(counter.get(), 1);

        // re-delivery before PUBACK is not delivered again [MQTT-4.3.2-2]
        let res = disp
            .call(publish(1, QoS::AtLeastOnce, true, "publish/slow"))
            .await;
        assert_eq!(res.unwrap(), None);
        assert_eq!(counter.get(), 1);

        // the first delivery acks both
        assert_eq!(
            f.await.unwrap(),
            Some(Packet::PublishAck { packet_id: pid(1) })
        );

        // after PUBACK the packet id is a new publication, irrespective of DUP
        let res = disp
            .call(publish(1, QoS::AtLeastOnce, true, "publish"))
            .await;
        assert_eq!(res.unwrap(), Some(Packet::PublishAck { packet_id: pid(1) }));
        assert_eq!(counter.get(), 2);
        assert!(shared.is_active());
    }

    /// STATEMENT: Publications carry arrival tickets, and an ignored duplicate does not stall later turns.
    ///
    /// HOW:
    /// - Issue tickets for a slow `QoS 1` publication, its duplicate, and a second publication.
    /// - The handler waits for its ticket turn; check the duplicate is ignored and the second
    ///   publication runs after the first completes, skipping the dropped duplicate ticket.
    #[ntex::test]
    async fn test_publish_ticket() {
        let tickets = crate::ticket::Tickets::default();
        let ticketed = |d: Decoded| {
            let Decoded::Publish(pkt, payload, size, _) = d else {
                unreachable!()
            };
            let ticket = tickets.issue(pkt.qos);
            Decoded::Publish(pkt, payload, size, ticket)
        };
        let seqs = Rc::new(RefCell::new(Vec::new()));
        let seqs2 = seqs.clone();
        let (_io, _, disp) = dispatcher(
            MqttServiceConfig::new(),
            fn_service(move |pkt: Publish| {
                let seqs = seqs2.clone();
                async move {
                    let ticket = pkt.ticket().unwrap();
                    ticket.turn().await.unwrap();
                    seqs.borrow_mut().push(ticket.seq());
                    if pkt.topic().path() == "publish/slow" {
                        sleep(Millis(50)).await;
                    }
                    Ok::<_, ()>(())
                }
            }),
            fn_service(ack),
        );

        let pkt = ticketed(publish(1, QoS::AtLeastOnce, false, "publish/slow"));
        let mut f1 = Box::pin(disp.call(pkt));
        let _ = lazy(|cx| Pin::new(&mut f1).poll(cx)).await;

        let pkt = ticketed(publish(1, QoS::AtLeastOnce, true, "publish/slow"));
        assert_eq!(disp.call(pkt).await.unwrap(), None);

        let mut f2 = Box::pin(disp.call(ticketed(publish(2, QoS::AtLeastOnce, false, "publish"))));
        assert!(lazy(|cx| Pin::new(&mut f2).poll(cx)).await.is_pending());
        assert_eq!(*seqs.borrow(), [0]);

        assert_eq!(
            f1.await.unwrap(),
            Some(Packet::PublishAck { packet_id: pid(1) })
        );
        assert_eq!(
            f2.await.unwrap(),
            Some(Packet::PublishAck { packet_id: pid(2) })
        );
        assert_eq!(*seqs.borrow(), [0, 2]);
    }

    /// STATEMENT: A `QoS 2` publication is delivered once until PUBREL completes its exchange.
    ///
    /// HOW:
    /// - Resend a publication with and without the duplicate flag while its handler runs; verify one handler call and PUBREC.
    /// - Resend it again after PUBREC; verify repeated PUBREC without another handler call.
    /// - Send PUBREL for PUBCOMP, reuse the identifier, and verify a second delivery with the connection active.
    #[ntex::test]
    async fn test_redelivered_publish_qos2() {
        let counter = Rc::new(Cell::new(0));
        let (_io, shared, disp) = redelivery_dispatcher(&counter);
        let pubrec = Some(Packet::PublishReceived { packet_id: pid(2) });

        // until PUBREC, re-delivery is not delivered, irrespective of DUP
        let mut f = Box::pin(disp.call(publish(2, QoS::ExactlyOnce, false, "publish/slow")));
        let _ = lazy(|cx| Pin::new(&mut f).poll(cx)).await;
        for dup in [true, false] {
            let res = disp
                .call(publish_chunk(
                    2,
                    QoS::ExactlyOnce,
                    dup,
                    "publish",
                    6,
                    b"abc",
                ))
                .await;
            assert_eq!(res.unwrap(), None);
            let chunk = Decoded::PayloadChunk(Bytes::from_static(b"def"), true);
            assert_eq!(disp.call(chunk).await.unwrap(), None);
        }
        assert_eq!(f.await.unwrap(), pubrec);
        assert_eq!(counter.get(), 1);

        // until PUBREL, re-delivery is acked by PUBREC and is not delivered [MQTT-4.3.3-2]
        let res = disp
            .call(publish(2, QoS::ExactlyOnce, true, "publish"))
            .await;
        assert_eq!(res.unwrap(), pubrec);
        assert_eq!(counter.get(), 1);

        // a subsequent PUBLISH without DUP as well
        let res = disp
            .call(publish(2, QoS::ExactlyOnce, false, "publish"))
            .await;
        assert_eq!(res.unwrap(), pubrec);
        assert_eq!(counter.get(), 1);
        assert!(shared.is_active());

        let res = disp
            .call(Decoded::Packet(
                Packet::PublishRelease { packet_id: pid(2) },
                999,
            ))
            .await;
        assert_eq!(
            res.unwrap(),
            Some(Packet::PublishComplete { packet_id: pid(2) })
        );

        // after PUBCOMP the packet id is a new publication
        let res = disp
            .call(publish(2, QoS::ExactlyOnce, true, "publish"))
            .await;
        assert_eq!(res.unwrap(), pubrec);
        assert_eq!(counter.get(), 2);
        assert!(shared.is_active());
    }

    /// STATEMENT: Incoming identifier ownership rejects incompatible redelivery and premature release packets.
    ///
    /// HOW:
    /// - Reuse pending publish or subscription identifiers across qualities and packet kinds and compare identifier-in-use errors.
    /// - Verify rejected subscriptions preserve publish state and PUBREL before PUBREC produces an unexpected-packet error.
    #[ntex::test]
    async fn test_redelivered_publish_violations() {
        let in_use = error::ViolationInner::Spec(error::SpecViolation::PacketId_2_2_1_3_Pub);
        let counter = Rc::new(Cell::new(0));

        // re-delivery with a different QoS, QoS 1 is pending
        let (_io, _, disp) = redelivery_dispatcher(&counter);
        let mut f = Box::pin(disp.call(publish(1, QoS::AtLeastOnce, false, "publish/slow")));
        let _ = lazy(|cx| Pin::new(&mut f).poll(cx)).await;
        let res = disp
            .call(publish(1, QoS::ExactlyOnce, true, "publish"))
            .await;
        assert_violation(&res, &in_use);

        // re-delivery with a different QoS, PUBREL is expected
        let (_io, _, disp) = redelivery_dispatcher(&counter);
        assert!(
            disp.call(publish(2, QoS::ExactlyOnce, false, "publish"))
                .await
                .is_ok()
        );
        let res = disp
            .call(publish(2, QoS::AtLeastOnce, true, "publish"))
            .await;
        assert_violation(&res, &in_use);

        // re-delivery with the packet id of a pending SUBSCRIBE
        let (_io, _, disp) = redelivery_dispatcher(&counter);
        let mut f = Box::pin(disp.call(Decoded::Packet(
            Packet::Subscribe {
                packet_id: pid(3),
                topic_filters: vec![(ByteString::from_static("topic"), QoS::AtLeastOnce)],
            },
            999,
        )));
        let _ = lazy(|cx| Pin::new(&mut f).poll(cx)).await;
        let res = disp
            .call(publish(3, QoS::AtLeastOnce, true, "publish"))
            .await;
        assert_violation(&res, &in_use);
        // PUBREL with the packet id of a pending SUBSCRIBE
        let res = disp
            .call(Decoded::Packet(
                Packet::PublishRelease { packet_id: pid(3) },
                999,
            ))
            .await;
        assert!(matches!(
            res,
            Err(DispatcherError::Protocol(MqttProtocolError::ProtocolViolation(ref err)))
                if matches!(err.inner, error::ViolationInner::UnexpectedPacket { .. })
        ));

        // SUBSCRIBE and UNSUBSCRIBE with the packet id of a pending PUBLISH
        for (pkt, err) in [
            (
                Packet::Subscribe {
                    packet_id: pid(5),
                    topic_filters: vec![(ByteString::from_static("topic"), QoS::AtLeastOnce)],
                },
                error::SpecViolation::PacketId_2_2_1_3_Sub,
            ),
            (
                Packet::Unsubscribe {
                    packet_id: pid(5),
                    topic_filters: vec![ByteString::from_static("topic")],
                },
                error::SpecViolation::PacketId_2_2_1_3_Unsub,
            ),
        ] {
            let (_io, _, disp) = redelivery_dispatcher(&counter);
            let mut f = Box::pin(disp.call(publish(5, QoS::AtLeastOnce, false, "publish/slow")));
            let _ = lazy(|cx| Pin::new(&mut f).poll(cx)).await;
            let res = disp.call(Decoded::Packet(pkt, 999)).await;
            assert_violation(&res, &error::ViolationInner::Spec(err));
            // the PUBLISH state is kept
            let res = disp
                .call(publish(5, QoS::AtLeastOnce, true, "publish"))
                .await;
            assert_eq!(res.unwrap(), None);
        }

        // PUBREL before PUBREC [MQTT-4.3.3-1]
        let (_io, _, disp) = redelivery_dispatcher(&counter);
        let mut f = Box::pin(disp.call(publish(4, QoS::ExactlyOnce, false, "publish/slow")));
        let _ = lazy(|cx| Pin::new(&mut f).poll(cx)).await;
        let res = disp
            .call(Decoded::Packet(
                Packet::PublishRelease { packet_id: pid(4) },
                999,
            ))
            .await;
        assert!(matches!(
            res,
            Err(DispatcherError::Protocol(MqttProtocolError::ProtocolViolation(ref err)))
                if matches!(err.inner, error::ViolationInner::UnexpectedPacket { .. })
        ));
    }

    /// STATEMENT: Ignored duplicate publications discard all their streamed chunks without redelivery.
    ///
    /// HOW:
    /// - Resend pending `QoS 1` and received `QoS 2` publications with partial payloads and feed their remaining chunks.
    /// - Check response packets, two total handler calls, an active connection, and rejection of an extra chunk after the final discarded chunk.
    #[ntex::test]
    async fn test_redelivered_publish_payload() {
        let counter = Rc::new(Cell::new(0));
        let (_io, shared, disp) = redelivery_dispatcher(&counter);
        let chunk = |data: &'static [u8], eof| {
            disp.call(Decoded::PayloadChunk(Bytes::from_static(data), eof))
        };

        // payload of an ignored re-delivery is dropped
        let mut f = Box::pin(disp.call(publish(1, QoS::AtLeastOnce, false, "publish/slow")));
        let _ = lazy(|cx| Pin::new(&mut f).poll(cx)).await;
        let res = disp
            .call(publish_chunk(
                1,
                QoS::AtLeastOnce,
                true,
                "publish/slow",
                4,
                b"ab",
            ))
            .await;
        assert_eq!(res.unwrap(), None);
        assert_eq!(chunk(b"c", false).await.unwrap(), None);
        assert_eq!(chunk(b"d", true).await.unwrap(), None);
        assert!(f.await.is_ok());

        // payload of a re-delivery acked by PUBREC is dropped
        assert!(
            disp.call(publish(2, QoS::ExactlyOnce, false, "publish"))
                .await
                .is_ok()
        );
        let res = disp
            .call(publish_chunk(2, QoS::ExactlyOnce, true, "publish", 3, b"a"))
            .await;
        assert_eq!(
            res.unwrap(),
            Some(Packet::PublishReceived { packet_id: pid(2) })
        );
        assert_eq!(chunk(b"bc", true).await.unwrap(), None);
        assert_eq!(counter.get(), 2);
        assert!(shared.is_active());

        // the last chunk ends the dropped payload
        assert!(matches!(
            chunk(b"d", true).await,
            Err(DispatcherError::Protocol(MqttProtocolError::Decode(
                DecodeError::UnexpectedPayload
            )))
        ));
    }

    /// STATEMENT: Publications ignored after disconnect discard their payload stream without calling the handler.
    ///
    /// HOW:
    /// - Close the connection, dispatch a partial publication, and feed its remaining chunks.
    /// - Assert no response or handler calls, then verify an extra post-final chunk is unexpected.
    #[ntex::test]
    async fn test_inactive_publish_payload() {
        let counter = Rc::new(Cell::new(0));
        let (io, shared, disp) = redelivery_dispatcher(&counter);
        let chunk = |data: &'static [u8], eof| {
            disp.call(Decoded::PayloadChunk(Bytes::from_static(data), eof))
        };
        io.close();
        assert!(!shared.is_active());

        // payload of a publish dropped after disconnect is dropped
        let res = disp
            .call(publish_chunk(
                1,
                QoS::AtLeastOnce,
                false,
                "publish",
                4,
                b"a",
            ))
            .await;
        assert_eq!(res.unwrap(), None);
        assert_eq!(chunk(b"b", false).await.unwrap(), None);
        assert_eq!(chunk(b"cd", true).await.unwrap(), None);
        assert_eq!(counter.get(), 0);

        // the last chunk ends the dropped payload
        assert!(matches!(
            chunk(b"e", true).await,
            Err(DispatcherError::Protocol(MqttProtocolError::Decode(
                DecodeError::UnexpectedPayload
            )))
        ));
    }

    /// STATEMENT: Stream scheduling flags distinguish incomplete publications, continuation chunks, and final chunks.
    ///
    /// HOW:
    /// - Construct complete and partial publications, intermediate and final payload chunks, and a ping packet.
    /// - Assert `has_more_chunks` and `is_last_chunk` match each item’s payload position.
    #[test]
    fn test_has_more_chunks() {
        use crate::inflight::SizedRequest;

        let publish = |size| publish_chunk(0, QoS::AtLeastOnce, false, "", size, b"ab");
        assert!(!publish(2).has_more_chunks());
        assert!(publish(5).has_more_chunks());
        assert!(Decoded::PayloadChunk(Bytes::from_static(b"c"), false).has_more_chunks());
        assert!(!Decoded::PayloadChunk(Bytes::from_static(b"de"), true).has_more_chunks());
        assert!(Decoded::PayloadChunk(Bytes::from_static(b"de"), true).is_last_chunk());
        assert!(!Decoded::PayloadChunk(Bytes::from_static(b"c"), false).is_last_chunk());
        assert!(!publish(5).is_last_chunk());
        assert!(!Decoded::Packet(codec::Packet::PingRequest, 2).has_more_chunks());
    }

    /// STATEMENT: Only publications consume receive slots, while chunks and DISCONNECT retain ordering.
    ///
    /// HOW:
    /// - Inspect scheduling flags for a publication, payload chunk, disconnect, ping, and delivery acknowledgments.
    /// - Assert publications are limited, chunks/disconnect are ordered, and pings/acknowledgments are neither.
    #[test]
    fn test_inflight_kind() {
        use crate::inflight::SizedRequest;

        let id = pid(1);
        let publish = publish(0, QoS::AtMostOnce, false, "");
        assert!(publish.is_limited() && !publish.is_ordered());

        let chunk = Decoded::PayloadChunk(Bytes::from_static(b"c"), false);
        assert!(!chunk.is_limited() && chunk.is_ordered());
        let disconnect = Decoded::Packet(Packet::Disconnect, 2);
        assert!(!disconnect.is_limited() && disconnect.is_ordered());

        for pkt in [
            Packet::PingRequest,
            Packet::PublishAck { packet_id: id },
            Packet::PublishReceived { packet_id: id },
            Packet::PublishRelease { packet_id: id },
            Packet::PublishComplete { packet_id: id },
        ] {
            let pkt = Decoded::Packet(pkt, 2);
            assert!(!pkt.is_limited() && !pkt.is_ordered(), "{pkt:?}");
        }
    }

    /// Assert that dispatch rejected the expected unexpected packet type.
    fn assert_unexpected<E: std::fmt::Debug>(
        res: &Result<Option<Packet>, DispatcherError<E>>,
        expected: u8,
    ) {
        assert!(
            matches!(
                res,
                Err(DispatcherError::Protocol(MqttProtocolError::ProtocolViolation(err)))
                    if matches!(
                        err.inner,
                        crate::error::ViolationInner::UnexpectedPacket { packet_type, .. }
                            if packet_type == expected
                    )
            ),
            "{res:?}"
        );
    }

    /// STATEMENT: A connected server rejects a second CONNECT and server-only packet types.
    ///
    /// HOW:
    /// - Dispatch CONNECT, CONNACK, SUBACK, UNSUBACK, and PINGRESP to the server dispatcher.
    /// - Check each unexpected packet type in the error and verify the publish handler is never called.
    #[ntex::test]
    async fn test_unexpected_packets() {
        let pid = pid(1);
        let counter = Rc::new(Cell::new(0));
        let (_io, _, disp) = redelivery_dispatcher(&counter);

        // a second CONNECT is a protocol violation [MQTT-3.1.0-2], packets sent
        // by the server only are not expected from client [MQTT-4.8.0-1]
        for (pkt, tp) in [
            (Packet::Connect(Box::default()), packet_type::CONNECT),
            (
                Packet::ConnectAck(codec::ConnectAck {
                    return_code: codec::ConnectAckReason::ConnectionAccepted,
                    session_present: false,
                }),
                packet_type::CONNACK,
            ),
            (
                Packet::SubscribeAck {
                    packet_id: pid,
                    status: vec![],
                },
                packet_type::SUBACK,
            ),
            (
                Packet::UnsubscribeAck { packet_id: pid },
                packet_type::UNSUBACK,
            ),
            (Packet::PingResponse, packet_type::PINGRESP),
        ] {
            assert_unexpected(&disp.call(Decoded::Packet(pkt, 999)).await, tp);
        }
        assert_eq!(counter.get(), 0);
    }

    /// STATEMENT: Payload watermarks pause reads without hiding service readiness failures or an abandoned receiver.
    ///
    /// HOW:
    /// - Retain a streamed payload, fill its buffer to the high watermark, and drain to the low watermark to restore readiness.
    /// - Inject protocol and publish readiness errors while paused, then drop the receiver and verify the connection closes.
    #[ntex::test]
    async fn test_payload_backpressure() {
        use std::{cell::RefCell, task::Poll};

        /// Test protocol service whose readiness fails when its shared flag is set.
        struct FailReady<E>(Rc<Cell<bool>>, fn() -> E, ntex_service::ReadyNotifier);

        impl<St, E> Service<St, ProtocolMessage> for FailReady<E> {
            type Res = ProtocolMessageAck;
            type Error = E;

            fn bind(&self, ctx: BindCtx<'_>) {
                ctx.subscribe(&self.2);
            }

            async fn ready(&self, _: Ctx<'_, Self, St>) -> Result<(), E> {
                if self.0.get() { Err((self.1)()) } else { Ok(()) }
            }

            async fn call(
                &self,
                msg: ProtocolMessage,
                _: Ctx<'_, Self, St>,
            ) -> Result<Self::Res, E> {
                Ok(msg.ack())
            }
        }

        /// Test publish service retaining the payload receiver and exposing switchable readiness errors.
        struct Hold<R, E>(
            Rc<RefCell<Option<Publish>>>,
            Rc<Cell<bool>>,
            fn() -> E,
            fn() -> R,
            ntex_service::ReadyNotifier,
        );

        impl<St, R, E> Service<St, Publish> for Hold<R, E> {
            type Res = R;
            type Error = E;

            fn bind(&self, ctx: BindCtx<'_>) {
                ctx.subscribe(&self.4);
            }

            async fn ready(&self, _: Ctx<'_, Self, St>) -> Result<(), E> {
                if self.1.get() { Err((self.2)()) } else { Ok(()) }
            }

            async fn call(&self, pkt: Publish, _: Ctx<'_, Self, St>) -> Result<R, E> {
                *self.0.borrow_mut() = Some(pkt);
                Ok((self.3)())
            }
        }

        let fail = Rc::new(Cell::new(false));
        let pfail = Rc::new(Cell::new(false));
        let held = Rc::new(RefCell::new(None));
        let changed = ntex_service::ReadyNotifier::new();
        let (io, _, disp) = dispatcher(
            MqttServiceConfig::new().set_max_payload_buffer_size(4),
            Hold(held.clone(), pfail.clone(), || (), || (), changed.clone()),
            FailReady(
                fail.clone(),
                || DispatcherError::Protocol(MqttProtocolError::ReadTimeout),
                changed.clone(),
            ),
        );
        let chunk = |data: &'static [u8]| {
            disp.call_static(Decoded::PayloadChunk(Bytes::from_static(data), false))
        };

        // streamed payload below the high watermark
        let res = disp
            .call(publish_chunk(0, QoS::AtMostOnce, false, "t", 16, b"ab"))
            .await;
        assert_eq!(res.unwrap(), None);
        assert!(matches!(
            lazy(|cx| disp.poll_ready(cx)).await,
            Poll::Ready(Ok(()))
        ));

        // the payload buffer reached the high watermark, reading pauses
        assert_eq!(chunk(b"cd").await.unwrap(), None);
        assert!(lazy(|cx| disp.poll_ready(cx)).await.is_pending());

        // the payload buffer is drained to the low watermark
        let pkt = held.borrow_mut().take().unwrap();
        assert_eq!(pkt.read().await.unwrap(), Some(Bytes::from_static(b"ab")));
        assert!(matches!(
            lazy(|cx| disp.poll_ready(cx)).await,
            Poll::Ready(Ok(()))
        ));
        assert!(io.is_active());

        // a readiness error is not delayed by the paused payload
        assert_eq!(chunk(b"efgh").await.unwrap(), None);
        fail.set(true);
        changed.notify();
        assert!(matches!(
            lazy(|cx| disp.poll_ready(cx)).await,
            Poll::Ready(Err(_))
        ));
        fail.set(false);
        pfail.set(true);
        changed.notify();
        assert!(matches!(
            lazy(|cx| disp.poll_ready(cx)).await,
            Poll::Ready(Err(_))
        ));
        pfail.set(false);
        changed.notify();

        // the payload receiver is dropped before the stream ends
        assert!(lazy(|cx| disp.poll_ready(cx)).await.is_pending());
        drop(pkt);
        assert!(disp.ready().await.is_ok());
        assert!(!io.is_active());
    }

    /// STATEMENT: Publish topic wildcards are rejected before reaching the application handler.
    ///
    /// HOW:
    /// - Dispatch topic names containing `+` and `#` in several positions and compare `Pub_3_3_2_2` violations.
    /// - Verify the handler remains uncalled for invalid topics and receives a subsequent valid publication.
    #[ntex::test]
    async fn test_publish_topic_wildcards() {
        let calls = Rc::new(Cell::new(0));
        let calls2 = calls.clone();
        let (_io, _shared, disp) = dispatcher(
            MqttServiceConfig::new(),
            fn_service(move |_: Publish| {
                calls2.set(calls2.get() + 1);
                std::future::ready(Ok::<_, ()>(()))
            }),
            fn_service(ack),
        );
        for topic in ["a/+", "a/#", "+", "a+b"] {
            let result = disp.call(publish(0, QoS::AtMostOnce, false, topic)).await;
            assert_violation(
                &result,
                &error::ViolationInner::Spec(SpecViolation::Pub_3_3_2_2),
            );
        }
        assert_eq!(calls.get(), 0);
        assert_eq!(
            disp.call(publish(0, QoS::AtMostOnce, false, "a/b"))
                .await
                .unwrap(),
            None
        );
        assert_eq!(calls.get(), 1);
    }

    /// STATEMENT: Subscriptions received after closure do not reach the protocol handler.
    ///
    /// HOW:
    /// - Close a dispatcher connection and deliver valid `SUBSCRIBE` and `UNSUBSCRIBE` packets.
    /// - Assert both produce no response and the protocol-handler counter remains zero.
    #[ntex::test]
    async fn test_closed_connection_ignores_subscriptions() {
        let calls = Rc::new(Cell::new(0));
        let calls2 = calls.clone();
        let (_io, shared, disp) = dispatcher(
            MqttServiceConfig::new(),
            fn_service(async |_: Publish| Ok::<_, ()>(())),
            fn_service(move |msg: ProtocolMessage| {
                calls2.set(calls2.get() + 1);
                std::future::ready(Ok::<_, DispatcherError<()>>(msg.ack()))
            }),
        );
        shared.close();
        for packet in [
            Packet::Subscribe {
                packet_id: pid(1),
                topic_filters: vec![("a".into(), QoS::AtMostOnce)],
            },
            Packet::Unsubscribe {
                packet_id: pid(2),
                topic_filters: vec!["a".into()],
            },
        ] {
            assert_eq!(disp.call(Decoded::Packet(packet, 6)).await.unwrap(), None);
        }
        assert_eq!(calls.get(), 0);
    }

    /// STATEMENT: A protocol handler can deliberately suppress a ping response without closing the connection.
    ///
    /// HOW:
    /// - Return `ProtocolMessageKind::Nothing` when the dispatcher forwards a ping request.
    /// - Assert no response is produced and shared connection state stays active.
    #[ntex::test]
    async fn test_protocol_handler_suppresses_response() {
        let (_io, shared, disp) = dispatcher(
            MqttServiceConfig::new(),
            fn_service(async |_: Publish| Ok::<_, ()>(())),
            fn_service(async |msg: ProtocolMessage| {
                assert!(matches!(msg, ProtocolMessage::Ping(_)));
                Ok::<_, DispatcherError<()>>(ProtocolMessageAck {
                    result: ProtocolMessageKind::Nothing,
                })
            }),
        );
        assert_eq!(
            disp.call(Decoded::Packet(Packet::PingRequest, 0))
                .await
                .unwrap(),
            None
        );
        assert!(shared.is_active());
    }
}
