use std::{cell::Cell, fmt, marker::PhantomData, num::NonZero, rc::Rc};

use ntex_error::Error;
use ntex_io::{IoBoxed, IoRef};
use ntex_net::connect::{self, Address, Connector};
use ntex_service::cfg::{Cfg, SharedCfg};
use ntex_service::{BindCtx, Ctx, IntoService, Service};
use ntex_util::time::{Seconds, timeout_checked};

use super::codec::{self, Decoded, Encoded, Packet};
use super::{Connect, connection::Client, error::MqttClientError, error::MqttProtocolError};
use crate::MqttServiceConfig;
use crate::error::SpecViolation;
use crate::v5::shared::{MqttShared, MqttSinkPool};

/// Service that opens a transport and performs an MQTT 5 client handshake.
pub struct MqttConnector<A, T> {
    /// Underlying transport connector, also used for readiness and shutdown.
    connector: T,
    /// Reusable acknowledgement channels shared by connections from this service.
    pool: Rc<MqttSinkPool>,
    /// Address type accepted by this connector.
    _t: PhantomData<A>,
}

impl<A, T> fmt::Debug for MqttConnector<A, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("v5::MqttConnector").finish()
    }
}

impl<A> MqttConnector<A, ()>
where
    A: Address,
{
    #[allow(clippy::new_ret_no_self)]
    /// Create a client connector using the default network transport connector.
    pub fn new() -> MqttConnector<A, Connector<A>> {
        MqttConnector {
            connector: Connector::default(),
            pool: Rc::new(MqttSinkPool::default()),
            _t: PhantomData,
        }
    }
}

impl<A, T> MqttConnector<A, T>
where
    A: Address,
{
    /// Replace the transport connector while retaining the shared sink pool.
    pub fn connector<U, F>(self, connector: F) -> MqttConnector<A, U>
    where
        F: IntoService<U, SharedCfg, connect::Connect<A>>,
        U: Service<SharedCfg, connect::Connect<A>, Error = Error<connect::ConnectError>>,
        IoBoxed: From<U::Res>,
    {
        MqttConnector {
            connector: connector.into_service(),
            pool: self.pool,
            _t: PhantomData,
        }
    }
}

impl<A, S> Service<SharedCfg, Connect<A>> for MqttConnector<A, S>
where
    A: Address,
    S: Service<SharedCfg, connect::Connect<A>, Error = Error<connect::ConnectError>>,
    IoBoxed: From<S::Res>,
{
    type Res = Client;
    type Error = Error<MqttClientError<Box<codec::ConnectAck>>>;

    fn bind(&self, ctx: BindCtx<'_>) {
        ctx.bind(&self.connector);
    }

    async fn ready(&self, ctx: Ctx<'_, Self, SharedCfg>) -> Result<(), Self::Error> {
        ctx.ready(&self.connector).await.map_err(Error::map_err)
    }

    async fn shutdown(&self, ctx: Ctx<'_, Self, SharedCfg>) {
        ctx.shutdown(&self.connector).await;
    }

    /// Open the transport and await `CONNACK`, the configured handshake timeout covers both.
    async fn call(
        &self,
        req: Connect<A>,
        ctx: Ctx<'_, Self, SharedCfg>,
    ) -> Result<Client, Self::Error> {
        let (addr, pkt) = req.into_parts();
        let cfg = ctx.st().get::<MqttServiceConfig>();

        let io = Cell::new(None);
        timeout_checked(
            cfg.handshake_timeout,
            self.connect_inner(addr, pkt, ctx, cfg, &io),
        )
        .await
        .map_err(|()| Error::from(MqttClientError::ConnectTimeout))
        .and_then(|res| res)
        .inspect_err(|err| {
            if let (Some(io), Some(reason)) = (io.take(), err.close_reason()) {
                io.set_close_reason(reason);
            }
        })
    }
}

impl<A, S> MqttConnector<A, S>
where
    A: Address,
    S: Service<SharedCfg, connect::Connect<A>, Error = Error<connect::ConnectError>>,
    IoBoxed: From<S::Res>,
{
    /// Send `CONNECT`, validate `CONNACK`, and retain negotiated limits for the client.
    async fn connect_inner(
        &self,
        addr: A,
        pkt: codec::Connect,
        ctx: Ctx<'_, Self, SharedCfg>,
        cfg: Cfg<MqttServiceConfig>,
        io_ref: &Cell<Option<IoRef>>,
    ) -> Result<Client, Error<MqttClientError<Box<codec::ConnectAck>>>> {
        let io: IoBoxed = ctx
            .call(&self.connector, connect::Connect::new(addr))
            .await
            .map_err(Error::map_err)?
            .into();
        io_ref.set(Some(io.get_ref()));
        let keep_alive = pkt.keep_alive;
        let clean_start = pkt.clean_start;
        let has_client_id = !pkt.client_id.is_empty();
        let max_packet_size = pkt.max_packet_size.map_or(0, NonZero::get);
        let max_receive = pkt.receive_max.map_or(65535, NonZero::get);
        let topic_alias_max = pkt.topic_alias_max;
        let pool = self.pool.clone();

        // the client advertises its own inbound limit in CONNECT
        let codec = codec::Codec::from_config(&cfg);
        codec.set_max_inbound_size(max_packet_size);

        io.encode(Encoded::Packet(Packet::Connect(Box::new(pkt))), &codec)
            .map_err(Error::from_err)?;

        let packet = io
            .recv(&codec)
            .await
            .map_err(MqttClientError::from)?
            .ok_or_else(|| {
                log::trace!("Mqtt server is disconnected during handshake");
                MqttClientError::Disconnected(None)
            })?;

        let shared = Rc::new(MqttShared::new(io.get_ref(), codec, pool));
        shared.set_client();
        shared.set_topic_alias_max(topic_alias_max);
        match packet {
            Decoded::Packet(Packet::ConnectAck(pkt), ..) => {
                log::trace!("Connect ack response from server: {pkt:#?}");
                if pkt.reason_code == codec::ConnectAckReason::Success {
                    check_connack(&pkt, clean_start, has_client_id)
                        .map_err(|e| MqttClientError::from(MqttProtocolError::spec(e)))?;

                    // set max outbound (encoder) packet size
                    if let Some(size) = pkt.max_packet_size {
                        shared.codec.set_max_outbound_size(size);
                    }
                    shared.set_peer_topic_alias_max(pkt.topic_alias_max);
                    shared.set_max_qos(pkt.max_qos);
                    shared.codec.set_retain_available(pkt.retain_available);
                    // server keep-alive
                    let keep_alive = pkt.server_keepalive_sec.unwrap_or(keep_alive);

                    // outbound receive max
                    let receive_max = pkt.receive_max.get();
                    let max_send = cfg.max_send.map_or(receive_max, |val| val.min(receive_max));
                    shared.set_cap(max_send as usize);

                    Ok(Client::new(
                        io,
                        shared,
                        pkt,
                        max_receive,
                        Seconds(keep_alive),
                        cfg,
                    ))
                } else {
                    Err(MqttClientError::Ack(pkt).into())
                }
            }
            Decoded::Packet(Packet::Auth(_), ..) => {
                Err(MqttClientError::from(MqttProtocolError::unexpected_packet(
                    crate::types::packet_type::AUTH,
                    "AUTH exchange before CONNACK is not supported",
                ))
                .into())
            }
            Decoded::Packet(packet, ..) => {
                Err(MqttClientError::from(MqttProtocolError::unexpected_packet(
                    packet.packet_type(),
                    "CONNACK packet expected from server first [MQTT-3.2.0-1]",
                ))
                .into())
            }
            Decoded::Publish(..) => {
                Err(MqttClientError::from(MqttProtocolError::unexpected_packet(
                    crate::types::packet_type::PUBLISH_START,
                    "CONNACK packet expected from server first [MQTT-3.2.0-1]",
                ))
                .into())
            }
            Decoded::PayloadChunk(..) => unreachable!(),
        }
    }
}

/// Check that `CONNACK` of an accepted connection is a valid response to `CONNECT`.
fn check_connack(
    ack: &codec::ConnectAck,
    clean_start: bool,
    has_client_id: bool,
) -> Result<(), SpecViolation> {
    // no session can exist for a client id that the server assigns [MQTT-3.2.2-16]
    if ack.session_present && (clean_start || !has_client_id) {
        Err(SpecViolation::Connack_3_2_2_4)
    } else if !has_client_id && ack.assigned_client_id.is_none() {
        Err(SpecViolation::Connack_3_2_2_16)
    } else {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::pin::pin;

    use ntex_io::{CloseReason, Io, testing::IoTest};
    use ntex_service::{Pipeline, fn_service};
    use ntex_util::time::{Millis, timeout};
    use ntex_util::{channel::condition::Condition, future::lazy};

    use super::*;

    /// STATEMENT: MQTT connector shutdown awaits completion of the underlying transport connector's shutdown.
    ///
    /// HOW:
    /// - Wrap a transport connector whose shutdown waits for a notification before setting a completion flag.
    /// - Poll MQTT connector shutdown and assert it is pending with the flag unset.
    /// - Notify the transport connector, await completion, and verify the flag is set.
    #[ntex::test]
    async fn test_shutdown_waits_for_connector() {
        struct Transport {
            gate: Condition,
            stopped: Rc<Cell<bool>>,
        }

        impl Service<SharedCfg, connect::Connect<&'static str>> for Transport {
            type Res = Io;
            type Error = Error<connect::ConnectError>;

            async fn call(
                &self,
                _: connect::Connect<&'static str>,
                ctx: Ctx<'_, Self, SharedCfg>,
            ) -> Result<Io, Self::Error> {
                Ok(Io::new(IoTest::create().0, ctx.st().clone()))
            }

            async fn shutdown(&self, _: Ctx<'_, Self, SharedCfg>) {
                self.gate.wait().await;
                self.stopped.set(true);
            }
        }

        let gate = Condition::new();
        let stopped = Rc::new(Cell::new(false));
        let connector = MqttConnector::new().connector(Transport {
            gate: gate.clone(),
            stopped: stopped.clone(),
        });
        let svc = Pipeline::new(SharedCfg::default(), connector);
        let mut shutdown = pin!(svc.shutdown());
        assert!(lazy(|cx| shutdown.as_mut().poll(cx).is_pending()).await);
        assert!(!stopped.get());
        gate.notify(());
        shutdown.await;
        assert!(stopped.get());
    }

    /// STATEMENT: A client connection closed because of an error has the matching close reason.
    ///
    /// HOW:
    /// - Use preloaded peer input, a one-second handshake timeout, and a one-second keep-alive interval.
    /// - Verify the reason of a handshake with an unexpected packet and of one without a response.
    /// - Run connected clients and verify the reason after a missing `PINGRESP`
    ///   and after a received `DISCONNECT`.
    #[ntex::test]
    async fn test_close_reasons() {
        for (input, reason) in [
            (b"\xd0\x00".as_slice(), CloseReason::Decoder),
            (b"", CloseReason::ReadTimeout),
            (b"\x20\x03\x00\x00\x00", CloseReason::KeepAlive),
            // CONNACK and DISCONNECT
            (b"\x20\x03\x00\x00\x00\xe0\x00", CloseReason::PeerGone),
        ] {
            let (peer, transport) = IoTest::create();
            peer.remote_buffer_cap(1024);
            peer.write(input);
            let cfg = SharedCfg::new("test")
                .add(MqttServiceConfig::new().set_handshake_timeout(Seconds(1)))
                .build();
            let io = Io::new(transport, cfg.clone());
            let io_ref = io.get_ref();
            let io = Cell::new(Some(io));
            let connector = Pipeline::new(
                cfg,
                MqttConnector::new().connector(fn_service(
                    async move |_: connect::Connect<&'static str>| {
                        Ok::<_, Error<connect::ConnectError>>(io.take().unwrap())
                    },
                )),
            );

            let req = Connect::new("broker")
                .client_id("unit")
                .keep_alive(Seconds(1));
            if let Ok(client) = connector.call(req).await {
                timeout(Millis(5000), client.start_default()).await.unwrap();
            }
            assert_eq!(io_ref.close_reason(), Some(reason), "{input:?}");
        }
    }

    /// STATEMENT: The client rejects an accepted connection if `CONNACK` contradicts its `CONNECT`.
    ///
    /// HOW:
    /// - Connect with and without clean start and a client identifier, using preloaded acknowledgments.
    /// - Compare the violation of a session reported to a client without session state, and of a missing
    ///   assigned client identifier, and verify the connection is closed.
    /// - Verify valid acknowledgments connect and a refused connection still reports its reason code.
    #[ntex::test]
    async fn test_invalid_connack() {
        const ACCEPTED: &[u8] = b"\x20\x03\x00\x00\x00";
        const SESSION: &[u8] = b"\x20\x03\x01\x00\x00";
        const ASSIGNED: &[u8] = b"\x20\x07\x00\x00\x04\x12\x00\x01a";
        const SESSION_ASSIGNED: &[u8] = b"\x20\x07\x01\x00\x04\x12\x00\x01a";
        const REFUSED: &[u8] = b"\x20\x03\x00\x85\x00";

        let no_session = Some(SpecViolation::Connack_3_2_2_4);
        let no_client_id = Some(SpecViolation::Connack_3_2_2_16);

        for (clean_start, client_id, input, expected) in [
            (true, "unit", ACCEPTED, None),
            (true, "unit", SESSION, no_session),
            (false, "unit", SESSION, None),
            (false, "", ACCEPTED, no_client_id),
            (true, "", ACCEPTED, no_client_id),
            (false, "", ASSIGNED, None),
            (false, "", SESSION_ASSIGNED, no_session),
        ] {
            let (io_ref, res) = connect_with_ack(clean_start, client_id, input).await;
            let case = format!("{clean_start} {client_id:?} {input:?}");
            if let Some(expected) = expected {
                let err = res.map(|_| ()).unwrap_err();
                assert!(
                    matches!(&*err, MqttClientError::Protocol(e) if *e == MqttProtocolError::spec(expected)),
                    "{case}: {err:?}"
                );
                assert!(!io_ref.is_active(), "{case}");
            } else {
                assert!(res.unwrap().sink().is_open(), "{case}");
            }
        }

        let (_, res) = connect_with_ack(false, "", REFUSED).await;
        let err = res.map(|_| ()).unwrap_err();
        assert!(matches!(
            &*err,
            MqttClientError::Ack(ack) if ack.reason_code == codec::ConnectAckReason::ClientIdentifierNotValid
        ));
    }

    /// Runs the client handshake against a transport that already contains the server response.
    async fn connect_with_ack(
        clean_start: bool,
        client_id: &'static str,
        ack: &[u8],
    ) -> (
        IoRef,
        Result<Client, Error<MqttClientError<Box<codec::ConnectAck>>>>,
    ) {
        let (peer, transport) = IoTest::create();
        peer.remote_buffer_cap(1024);
        peer.write(ack);
        let io = Io::new(transport, SharedCfg::new("test"));
        let io_ref = io.get_ref();
        let io = Cell::new(Some(io));
        let connector = Pipeline::new(
            SharedCfg::default(),
            MqttConnector::new().connector(fn_service(
                async move |_: connect::Connect<&'static str>| {
                    Ok::<_, Error<connect::ConnectError>>(io.take().unwrap())
                },
            )),
        );
        let res = connector
            .call(
                Connect::new("broker")
                    .client_id(client_id)
                    .packet(|pkt| pkt.clean_start = clean_start),
            )
            .await;
        (io_ref, res)
    }
}
