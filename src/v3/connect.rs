use std::{fmt, num::NonZeroU32, rc::Rc};

use ntex_io::IoBoxed;
use ntex_util::time::Seconds;

use super::{Session, codec as mqtt, shared::MqttShared, sink::MqttSink};

/// Keep-alive timeout for a keep-alive interval, 1.5 times of it rounded up
///
/// Rounding down would close the connection before one and a half times
/// the keep-alive interval for odd values (MQTT 3.1.1, 3.1.2.10).
fn keep_alive_timeout(keep_alive: u16) -> Seconds {
    Seconds(keep_alive.saturating_add(keep_alive.div_ceil(2)))
}

/// Incoming CONNECT handshake owning the transport and pre-handshake state.
pub struct Connect<St = ()> {
    /// Connection transport, transferred to the handshake acknowledgment.
    io: IoBoxed,
    /// Pre-handshake state supplied by the enclosing service.
    st: St,
    /// Owned client CONNECT packet used for authentication and timeout defaults.
    pkt: Box<mqtt::Connect>,
    /// CONNECT remaining length in bytes, excluding its fixed header.
    pkt_size: u32,
    /// Connection state shared with sink handles created during the handshake.
    shared: Rc<MqttShared>,
}

impl<St> Connect<St> {
    /// Wrap a decoded CONNECT packet and take ownership of its transport and initial state.
    pub(crate) fn new(
        pkt: Box<mqtt::Connect>,
        pkt_size: u32,
        io: IoBoxed,
        st: St,
        shared: Rc<MqttShared>,
    ) -> Self {
        Self {
            io,
            st,
            pkt,
            pkt_size,
            shared,
        }
    }

    #[inline]
    /// Returns reference to the CONNECT packet
    pub fn packet(&self) -> &mqtt::Connect {
        &self.pkt
    }

    #[inline]
    /// Returns mutable reference to the CONNECT packet
    pub fn packet_mut(&mut self) -> &mut mqtt::Connect {
        &mut self.pkt
    }

    #[inline]
    /// Return the CONNECT remaining length in bytes, excluding the fixed header.
    pub fn packet_size(&self) -> u32 {
        self.pkt_size
    }

    #[inline]
    /// Return the transport owned by this handshake.
    pub fn io(&self) -> &IoBoxed {
        &self.io
    }

    #[inline]
    /// Returns reference to the connection state
    pub fn st(&self) -> &St {
        &self.st
    }

    /// Create a sink handle sharing this connection’s transport and acknowledgment state.
    ///
    /// Outgoing acknowledgment capacity is configured when the handshake is accepted.
    /// Publishes wait until then, they fail if the handshake does not complete. Do not await
    /// them in the handshake service, it would never finish.
    pub fn sink(&self) -> MqttSink {
        MqttSink::new(self.shared.clone())
    }

    /// Accept the handshake and create a session containing `st`.
    ///
    /// `session_present` reports whether an existing session is being resumed; the
    /// application is responsible for maintaining that session state. It must be `false`
    /// if the client requested a clean session [MQTT-3.2.2-1]. The server sends
    /// CONNACK after the handshake service returns the acknowledgment.
    pub fn ack<AppSt>(self, st: AppSt, session_present: bool) -> ConnectAck<AppSt> {
        self.ack_and_session(st, session_present).0
    }

    /// Accept the handshake and return both its acknowledgment and a handle to the new session.
    ///
    /// The returned session shares `st` and the connection sink with the acknowledgment.
    /// As with `ack`, the application supplies the session-resumption flag; this does
    /// not restore subscriptions or stored messages automatically.
    pub fn ack_and_session<AppSt>(
        self,
        st: AppSt,
        session_present: bool,
    ) -> (ConnectAck<AppSt>, Session<AppSt>) {
        let Connect {
            io, shared, pkt, ..
        } = self;
        // [MQTT-3.1.2-24].
        let keepalive = if pkt.keep_alive != 0 {
            keep_alive_timeout(pkt.keep_alive)
        } else {
            io.cfg().keepalive_timeout()
        };
        let session = Session::new(st, MqttSink::new(shared.clone()), io.shared());

        (
            ConnectAck {
                io,
                shared,
                keepalive,
                session_present,
                session: Some(session.clone()),
                max_send: None,
                max_packet_size: None,
                return_code: mqtt::ConnectAckReason::ConnectionAccepted,
            },
            session,
        )
    }

    /// Create connect ack object with `identifier rejected` return code
    pub fn identifier_rejected<AppSt>(self) -> ConnectAck<AppSt> {
        self.failed(mqtt::ConnectAckReason::IdentifierRejected)
    }

    /// Create connect ack object with `bad user name or password` return code
    pub fn bad_username_or_pwd<AppSt>(self) -> ConnectAck<AppSt> {
        self.failed(mqtt::ConnectAckReason::BadUserNameOrPassword)
    }

    /// Create connect ack object with `not authorized` return code
    pub fn not_authorized<AppSt>(self) -> ConnectAck<AppSt> {
        self.failed(mqtt::ConnectAckReason::NotAuthorized)
    }

    /// Create connect ack object with `service unavailable` return code
    pub fn service_unavailable<AppSt>(self) -> ConnectAck<AppSt> {
        self.failed(mqtt::ConnectAckReason::ServiceUnavailable)
    }

    #[inline]
    /// Reject the handshake with the supplied CONNACK return code.
    ///
    /// No session is created; the server sends the return code and closes the transport.
    /// Use a refusal code rather than `ConnectAckReason::ConnectionAccepted`.
    pub fn failed<AppSt>(self, return_code: mqtt::ConnectAckReason) -> ConnectAck<AppSt> {
        ConnectAck {
            return_code,
            io: self.io,
            shared: self.shared,
            session: None,
            session_present: false,
            max_send: None,
            max_packet_size: None,
            keepalive: Seconds::ZERO,
        }
    }
}

impl<St> fmt::Debug for Connect<St> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.pkt.fmt(f)
    }
}

/// Handshake result carrying the transport, optional session, and per-connection limits.
pub struct ConnectAck<St> {
    /// Transport returned by the handshake service.
    pub(crate) io: IoBoxed,
    /// Accepted session; `None` causes the server to send a refusal and close.
    pub(crate) session: Option<Session<St>>,
    /// Whether the accepted connection resumes an existing session.
    pub(crate) session_present: bool,
    /// CONNACK refusal code used when `session` is absent.
    pub(crate) return_code: mqtt::ConnectAckReason,
    /// Shared codec and sink state retained across the handshake.
    pub(crate) shared: Rc<MqttShared>,
    /// Idle timeout in seconds, passed to the connection dispatcher.
    pub(crate) keepalive: Seconds,
    /// Optional per-connection limit for outgoing messages awaiting acknowledgment.
    pub(crate) max_send: Option<u16>,
    /// Optional per-connection remaining-length limit in bytes for the codec.
    pub(crate) max_packet_size: Option<NonZeroU32>,
}

impl<St> fmt::Debug for ConnectAck<St> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ConnectAck")
            .field("session_present", &self.session_present)
            .field("return_code", &self.return_code)
            .field("keepalive", &self.keepalive)
            .field("max_send", &self.max_send)
            .field("max_packet_size", &self.max_packet_size)
            .finish()
    }
}

impl<St> ConnectAck<St> {
    #[must_use]
    /// Set idle time-out for the connection in seconds.
    ///
    /// By default the timeout is 1.5 times the client's keep-alive, rounded up and
    /// saturated at `u16::MAX` seconds. If the client disables keep-alive (zero),
    /// `IoConfig::set_keepalive_timeout()` is used, which is disabled by default.
    ///
    /// Zero disables the timeout. A client that disappears without closing the
    /// connection is then noticed only when a write to it fails.
    ///
    /// See [`MqttServiceConfig`](crate::MqttServiceConfig#read-timeouts) for how
    /// keep-alive interacts with the frame read rate.
    pub fn idle_timeout(mut self, timeout: Seconds) -> Self {
        self.keepalive = timeout;
        self
    }

    #[must_use]
    /// Set the limit on outgoing packets awaiting acknowledgment.
    ///
    /// If value is `None` or `Some(0)`, the `MqttServiceConfig` value is used
    /// (16 messages by default).
    pub fn max_send(mut self, val: Option<u16>) -> Self {
        if val == Some(0) {
            self.max_send = None;
        } else {
            self.max_send = val;
        }
        self
    }

    #[must_use]
    /// Override the remaining-length limit in bytes for inbound packets after CONNECT is accepted.
    ///
    /// The fixed header is excluded. The limit does not apply to outgoing packets.
    pub fn max_packet_size(mut self, val: NonZeroU32) -> Self {
        self.max_packet_size = Some(val);
        self
    }
}

/// Unit tests for handshake state and keep-alive timeouts.
#[cfg(test)]
mod tests {
    use std::rc::Rc;

    use ntex_io::{Io, IoBoxed, IoConfig, testing::IoTest};
    use ntex_service::cfg::SharedCfg;

    use super::*;
    use crate::v3::shared::MqttShared;

    /// STATEMENT: Keep-alive grace periods round up and saturate at the supported seconds limit.
    ///
    /// HOW:
    /// - Calculate timeouts for odd and even intervals and `u16::MAX`.
    /// - Compare the results with rounded-up 1.5-times intervals and the saturated maximum.
    #[test]
    fn test_keep_alive_timeout() {
        assert_eq!(keep_alive_timeout(1), Seconds(2));
        assert_eq!(keep_alive_timeout(2), Seconds(3));
        assert_eq!(keep_alive_timeout(3), Seconds(5));
        assert_eq!(keep_alive_timeout(10), Seconds(15));
        assert_eq!(keep_alive_timeout(u16::MAX), Seconds(u16::MAX));
    }

    /// STATEMENT: The idle timeout follows the client's keep-alive, or the io configuration if
    /// the client disables it.
    ///
    /// HOW:
    /// - Acknowledge clients with zero and three seconds of keep-alive, with the default io
    ///   configuration and with a seven seconds keep-alive timeout.
    /// - Assert that zero uses the configured timeout, none by default, and three seconds
    ///   always result in five.
    #[ntex::test]
    async fn test_ack_keep_alive() {
        let configured = IoConfig::new().set_keepalive_timeout(Seconds(7));
        let default = SharedCfg::from(SharedCfg::new("test"));
        let configured = SharedCfg::from(SharedCfg::new("test").add(configured));

        for (cfg, keep_alive, timeout) in [
            (&default, 0, Seconds::ZERO),
            (&default, 3, Seconds(5)),
            (&configured, 0, Seconds(7)),
            (&configured, 3, Seconds(5)),
        ] {
            let io = Io::new(IoTest::create().0, cfg.clone());
            let shared = Rc::new(MqttShared::new(
                io.get_ref(),
                mqtt::Codec::default(),
                false,
                Rc::default(),
            ));
            let connect = Box::new(mqtt::Connect {
                keep_alive,
                ..Default::default()
            });
            let ack = Connect::new(connect, 0, IoBoxed::from(io), (), shared).ack((), false);
            assert_eq!(ack.keepalive, timeout);
        }
    }

    /// STATEMENT: Handshake debug formatting exposes packet and acknowledgment metadata.
    ///
    /// HOW:
    /// - Format a `Connect` and verify the output contains the client id of the packet.
    /// - Acknowledge it with a session and a send limit and verify both values in the output.
    #[ntex::test]
    async fn test_debug() {
        let io = Io::new(IoTest::create().0, SharedCfg::new("test"));
        let codec = mqtt::Codec::default();
        let shared = Rc::new(MqttShared::new(io.get_ref(), codec, false, Rc::default()));
        let connect = Box::new(mqtt::Connect {
            client_id: "debug-client".into(),
            ..Default::default()
        });
        let h = Connect::new(connect, 0, IoBoxed::from(io), (), shared);

        // Handshake delegates to the Connect packet
        let dbg = format!("{h:?}");
        assert!(dbg.contains("debug-client"), "{dbg}");

        // HandshakeAck
        let ack = h.ack(42u32, true).max_send(Some(7));
        let dbg = format!("{ack:?}");
        assert!(dbg.contains("ConnectAck"), "{dbg}");
        assert!(dbg.contains("session_present: true"), "{dbg}");
        assert!(dbg.contains("max_send: Some(7)"), "{dbg}");
    }
}
