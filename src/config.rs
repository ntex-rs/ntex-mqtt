use ntex_service::cfg::{CfgContext, Configuration};
use ntex_util::time::{Millis, Seconds};

use crate::types::QoS;

/// Shared MQTT server and client connection configuration.
///
/// # Read timeouts
///
/// The dispatcher uses one read-side timer, selected by the read state:
///
/// * Between packets the keep-alive timeout applies. It is restarted after
///   every received packet, a streamed publish is one packet and its payload
///   chunks do not restart it. The server sets keep-alive during the handshake,
///   see [`v3::ConnectAck::idle_timeout()`] and
///   [`v5::ConnectAck::keep_alive()`]. A v3 client that disables keep-alive is
///   limited only by `IoConfig::set_keepalive_timeout()`, if it is set.
/// * While a packet is partially received and a frame read rate is configured
///   with `IoConfig::set_frame_read_rate(timeout, max_timeout, rate)`, the
///   frame read rate replaces keep-alive. The peer must send more than `rate`
///   bytes every `timeout` period, and the whole packet must be received within
///   `max_timeout`. If `max_timeout` is zero, a packet is not limited in time
///   as long as the peer keeps the rate.
/// * Without a frame read rate, keep-alive also bounds a partially received
///   packet.
///
/// No read timer runs while reading is paused, because the service is not
/// ready, or too many responses are pending (see [read pause](#read-pause)). The
/// frame read budget restarts when reading resumes. During write backpressure
/// only the write timeout (`IoConfig::set_write_timeout()`) applies.
/// Read and write timeouts are suspended while the io filter chain is paused
/// (`IoRef::is_filter_paused()`), since that pause is not caused by the peer.
///
/// # Read pause
///
/// The dispatcher stops reading new packets while:
///
/// * the response queue is full, see [`set_max_queue`],
/// * the total size of in-flight packets is above [`set_max_receive_size`], servers only,
/// * the unread part of a streamed payload reaches [`set_max_payload_buffer_size`],
/// * the responses waiting for an outgoing streamed publish to complete reach
///   `IoConfig::set_write_backpressure()`,
/// * the publish or connection-control service is not ready,
/// * the protocol service is not ready. A server first buffers up to 16 messages for it.
///
/// Successful service readiness is cached across packets and calls. Custom
/// publish, protocol-message, connection-control, and handshake services whose
/// readiness changes must subscribe to a [`ntex_service::ReadyNotifier`] in
/// [`ntex_service::Service::bind`] and notify synchronously whenever the gate
/// changes, before waking waiters. Middleware and other composite services must
/// bind every child service or pipeline, including call-only children; forwarding
/// `ready()` alone does not forward notifications.
///
/// Built-in in-flight limits and payload streams notify automatically, including
/// cancellation, payload-buffer watermarks, and a dropped payload receiver.
/// The in-flight count limit does not pause reading: v3 publishes above it wait
/// in `call()` while acks and pings are processed, v5 closes the connection.
/// A streaming publish bypasses the size limit until its last payload chunk is
/// received or its handler completes, so its payload can reach that handler.
///
/// Acks of outgoing publishes and the peer's PINGREQ are packets on the same
/// connection, they are not read while reading is paused. A handler that awaits
/// an ack from the same peer, for example a publish handler that awaits
/// `send_at_least_once()` to the client it serves, can hold the pause forever:
/// the ack cannot be read until the handler completes. No read timer runs
/// during the pause, the connection stays open as long as the handler runs and
/// the peer does not close it. Do not await acks from the same peer in handlers
/// that can be paused, spawn the send or use `send_at_least_once_no_block()`
/// instead.
///
/// The same applies to an outgoing streamed publish. Other packets cannot be
/// written until its payload is complete, reading pauses if too many responses
/// wait for that. Do not wait for packets from the same peer to produce the
/// payload, and limit the time it takes.
///
/// If the peer closes its sending side during the pause, it can still wait for
/// responses. The service has [`set_read_closed_timeout`] (15 seconds by default)
/// to become ready, the time restarts with every pause. After that the connection
/// stops and packets that are not read yet are dropped, except for `DISCONNECT`.
/// The close is not noticed if the runtime cannot detect it during a pause, or if
/// the peer sent more than the socket buffer takes. The connection then stays open
/// until the service is ready.
///
/// If the connection itself closes during the pause, for example after a reset,
/// the service has the io shutdown timeout (`IoConfig::set_shutdown_timeout()`)
/// to become ready for each packet received before that. Publishes are handled
/// according to [`set_handle_qos_after_disconnect`]. The remaining packets are
/// dropped after the timeout, except for `DISCONNECT`.
///
/// [`set_max_queue`]: MqttServiceConfig::set_max_queue
/// [`set_max_receive_size`]: MqttServiceConfig::set_max_receive_size
/// [`set_max_payload_buffer_size`]: MqttServiceConfig::set_max_payload_buffer_size
/// [`set_read_closed_timeout`]: ntex_io::IoConfig::set_read_closed_timeout
/// [`set_handle_qos_after_disconnect`]: MqttServiceConfig::set_handle_qos_after_disconnect
/// [`v3::ConnectAck::idle_timeout()`]: crate::v3::ConnectAck::idle_timeout
/// [`v5::ConnectAck::keep_alive()`]: crate::v5::ConnectAck::keep_alive
#[derive(Debug)]
pub struct MqttServiceConfig {
    /// Highest publish quality of service a server accepts.
    pub(crate) max_qos: QoS,
    /// Maximum inbound packet size in bytes; zero removes the configured limit.
    pub(crate) max_size: u32,
    /// Maximum incoming in-flight publish count, with protocol-specific zero semantics.
    pub(crate) max_receive: u16,
    /// Incoming in-flight byte budget of a server; exceeding it pauses new packet reads.
    pub(crate) max_receive_size: usize,
    /// Maximum outstanding dispatcher responses; zero disables this limit.
    pub(crate) max_queue: usize,
    /// Maximum incoming topic alias advertised by a v5 server.
    pub(crate) max_topic_alias: u16,
    /// Outgoing in-flight publish count before handshake overrides, `None` if not configured.
    pub(crate) max_send: Option<u16>,
    /// Minimum bytes accumulated before emitting an incoming payload chunk.
    pub(crate) min_chunk_size: u32,
    /// Unread streaming-payload byte threshold that pauses connection reads.
    pub(crate) max_payload_buffer_size: usize,
    /// Highest publish quality of service still dispatched after disconnection, if configured.
    pub(crate) handle_qos_after_disconnect: Option<QoS>,
    /// Whether v5 subscription requests must respect advertised capabilities.
    pub(crate) check_subs_availability: bool,
    /// Server timeout in seconds for receiving the complete CONNECT packet.
    pub(crate) connect_timeout: Seconds,
    /// Client timeout in seconds for opening the transport and the CONNECT/CONNACK
    /// exchange; zero disables it.
    pub(crate) handshake_timeout: Seconds,
    /// Combined-server timeout in milliseconds for detecting the CONNECT protocol level;
    /// zero disables it.
    pub(crate) protocol_version_timeout: Millis,
    /// Shared configuration context attached by the configuration registry.
    config: CfgContext,
}

impl Default for MqttServiceConfig {
    fn default() -> Self {
        Self::new()
    }
}

impl Configuration for MqttServiceConfig {
    const NAME: &str = "MQTT Service configuration";

    fn ctx(&self) -> &CfgContext {
        &self.config
    }

    fn set_ctx(&mut self, ctx: CfgContext) {
        self.config = ctx;
    }
}

impl MqttServiceConfig {
    /// Create the default packet limits, streaming thresholds, and timeouts.
    pub fn new() -> Self {
        Self {
            max_qos: QoS::AtLeastOnce,
            max_size: 256 * 1024,
            max_send: None,
            max_receive: 16,
            max_receive_size: 65535,
            max_queue: 64,
            max_topic_alias: 32,
            min_chunk_size: 32 * 1024,
            max_payload_buffer_size: 32 * 1024,
            handle_qos_after_disconnect: None,
            check_subs_availability: true,
            connect_timeout: Seconds(5),
            handshake_timeout: Seconds::ZERO,
            protocol_version_timeout: Millis(5_000),
            config: CfgContext::default(),
        }
    }

    #[must_use]
    /// Set the combined server timeout for detecting the incoming protocol version.
    ///
    /// Applies when using `MqttServer` to select between v3.1.1 and v5. If a client
    /// does not transmit the protocol level in time, the connection is terminated with
    /// `MqttError::Connect(MqttConnectError::Timeout)` error.
    ///
    /// Use `Seconds::ZERO` to disable the timeout. By default, timeout is 5 seconds.
    pub fn protocol_version_timeout(mut self, timeout: Seconds) -> Self {
        self.protocol_version_timeout = timeout.into();
        self
    }

    #[must_use]
    /// Set the server timeout for receiving the first CONNECT packet.
    ///
    /// Defines a timeout for reading `Connect` frame. If a client does not transmit
    /// the entire frame within this time, the connection is terminated with
    /// `MqttError::Connect(MqttConnectError::Timeout)` error.
    ///
    /// Use `Seconds::ZERO` to disable the timeout. Frame read rate
    /// (`IoConfig::set_frame_read_rate`) does not apply to the `Connect` frame.
    ///
    /// By default, connect timeout is set to 5 seconds.
    pub fn set_connect_timeout(mut self, timeout: Seconds) -> Self {
        self.connect_timeout = timeout;
        self
    }

    #[must_use]
    /// Set the client timeout for establishing a connection.
    ///
    /// Used by the client connectors only. It covers opening the transport, the `Connect`
    /// packet and the `ConnectAck` response. If they do not complete in time, connect fails
    /// with `MqttClientError::ConnectTimeout`. Server side uses
    /// [`set_connect_timeout`](Self::set_connect_timeout) instead.
    ///
    /// By default handshake timeout is disabled.
    pub fn set_handshake_timeout(mut self, timeout: Seconds) -> Self {
        self.handshake_timeout = timeout;
        self
    }

    #[must_use]
    /// Set the highest publish `QoS` a server accepts.
    ///
    /// If a client sends publish with higher qos, the connection is terminated with
    /// `MqttProtocolError::ProtocolViolation` error (`SpecViolation::Connack_3_2_2_11`).
    /// The v5 server also rejects connections with a higher will qos
    /// (`SpecViolation::Will_3_2_2_12`), its handshake service can change the limit
    /// of a connection with [`ConnectAck::with()`](crate::v5::ConnectAck::with).
    ///
    /// Clients do not use this limit.
    ///
    /// By default max qos is set to `AtLeastOnce`.
    pub fn set_max_qos(mut self, qos: QoS) -> Self {
        self.max_qos = qos;
        self
    }

    #[must_use]
    /// Set the maximum inbound packet size in bytes.
    ///
    /// Larger packets close the connection with a `MaxSizeExceeded` decode error,
    /// the limit does not apply to outgoing packets.
    /// Applies to MQTT v3 servers and clients and MQTT v5 servers, a v5 server advertises
    /// it as Maximum Packet Size in CONNACK. A v5 client uses the Maximum Packet Size of
    /// its CONNECT. MQTT v3 compares the remaining length, without the fixed header, MQTT v5
    /// compares the whole packet. Non-PUBLISH packets are buffered whole, and
    /// decoding expands them in memory (up to ~10x for SUBSCRIBE topic filters or user
    /// properties), keep the limit bounded for untrusted peers.
    ///
    /// If max size is set to `0`, size is unlimited (up to 256 MB, the protocol maximum).
    /// By default max size is set to 256 KB.
    pub fn set_max_size(mut self, size: u32) -> Self {
        self.max_size = size;
        self
    }

    #[must_use]
    /// Set the incoming in-flight publish count limit.
    ///
    /// Number of in-flight incoming publish packets. By default receive max is set
    /// to 16 packets.
    ///
    /// For MQTT v3, publish packets over the limit wait for a slot in the order
    /// of arrival, other packets such as acks and pings are still processed.
    /// `0` disables the limit.
    ///
    /// A v5 server advertises the limit as Receive Maximum in CONNACK, it counts
    /// `QoS 1` and `QoS 2` packets only. A client that exceeds it is disconnected
    /// (`SpecViolation::Pub_3_3_4_7`). `0` means the protocol default of 65535 packets.
    /// A v5 client ignores this value and uses the Receive Maximum of its CONNECT,
    /// see [`Connect::max_receive()`](crate::v5::client::Connect::max_receive).
    pub fn set_max_receive(mut self, val: u16) -> Self {
        self.max_receive = val;
        self
    }

    #[must_use]
    /// Set the total size limit in bytes of incoming packets in flight.
    ///
    /// Counts all packets a server is handling, not only publishes. The payload chunks
    /// of a streamed publish are not counted separately, its full size is. Clients
    /// do not use this limit.
    ///
    /// The dispatcher stops reading new packets while the total is above the limit,
    /// handlers that await acks from the same peer can stall the connection,
    /// see [read pause](MqttServiceConfig#read-pause).
    ///
    /// `0` disables the limit. By default the limit is set to 65535 bytes.
    pub fn set_max_receive_size(mut self, val: usize) -> Self {
        self.max_receive_size = val;
        self
    }

    #[must_use]
    /// Set the maximum number of outstanding dispatcher responses.
    ///
    /// Publish acks are sent in the order of incoming packets. An ack that is
    /// ready waits in the queue until all earlier acks are sent. Responses to
    /// other packets, such as pings and subscriptions, are sent once ready and
    /// at most once publishes have no response, these are not queued but
    /// pending ones count towards the limit.
    ///
    /// When the queue reaches this limit, the dispatcher stops reading new
    /// packets until queued responses are sent, only the rest of a partially
    /// read packet, such as the payload of a streaming publish, is read.
    /// `0` disables the limit.
    ///
    /// Acks of outgoing packets are not read while reading is paused. If the
    /// pending calls await these acks, the queue never gets room and the
    /// connection stalls, no read timer runs while reading is paused. Set the
    /// limit above the number of handlers that can await acks at the same time,
    /// see [read pause](MqttServiceConfig#read-pause).
    ///
    /// By default the limit is set to 64 responses.
    pub fn set_max_queue(mut self, val: usize) -> Self {
        self.max_queue = val;
        self
    }

    #[must_use]
    /// Set the maximum incoming topic alias advertised by a v5 server.
    ///
    /// Zero disables incoming aliases. The default maximum is 32.
    pub fn set_max_topic_alias(mut self, val: u16) -> Self {
        self.max_topic_alias = val;
        self
    }

    #[must_use]
    /// Set the maximum number of in-flight outgoing acknowledged publishes.
    ///
    /// For MQTT v5, this is an upper bound for in-flight outgoing messages, the
    /// effective value is the minimum of this value (or `ConnectAck::max_send()`)
    /// and the peer's receive maximum.
    ///
    /// `0` disables the limit. For MQTT v5, the peer's receive maximum still applies.
    ///
    /// By default outgoing is set to 16 messages. A v5 client uses the server's
    /// receive maximum instead.
    pub fn set_max_send(mut self, val: u16) -> Self {
        // packet identifiers allow at most `u16::MAX` in-flight publishes
        self.max_send = Some(if val == 0 { u16::MAX } else { val });
        self
    }

    /// Returns the outgoing in-flight publish count, or the default of 16.
    pub(crate) fn max_send(&self) -> u16 {
        self.max_send.unwrap_or(16)
    }

    #[must_use]
    /// Has no effect, use `IoConfig::set_write_backpressure()` to limit buffered output.
    #[deprecated(
        since = "10.1.0",
        note = "has no effect, use `IoConfig::set_write_backpressure()` to limit buffered output"
    )]
    pub fn set_max_send_size(self, _: u32) -> Self {
        self
    }

    #[must_use]
    /// Set the minimum incoming payload chunk size in bytes.
    ///
    /// If the minimum size is set to `0`, incoming payload chunks
    /// will be processed immediately. Otherwise, the codec will
    /// accumulate chunks until the total size reaches the specified minimum.
    /// The default minimum is 32 KiB; the final chunk can be smaller.
    ///
    /// Payload chunks are read as one publish packet, keep-alive and
    /// frame read rate timeouts apply to the whole publish, not to each chunk.
    pub fn set_min_chunk_size(mut self, size: u32) -> Self {
        self.min_chunk_size = size;
        self
    }

    #[must_use]
    /// Set the unread streaming-payload buffer threshold in bytes.
    ///
    /// Reading from the connection pauses while the unread part of a streamed
    /// payload is at or above this size, and resumes once the publish handler
    /// reads it down to half of the size. Acks and pings are not read while
    /// reading is paused, a handler that awaits the ack of its own publish before
    /// it reads the payload deadlocks the connection. The connection is closed
    /// if the handler drops the payload before the stream ends.
    ///
    /// The default buffer threshold is 32 KiB.
    pub fn set_max_payload_buffer_size(mut self, val: usize) -> Self {
        self.max_payload_buffer_size = val;
        self
    }

    #[must_use]
    /// Set the highest received publish `QoS` still handled after disconnection.
    ///
    /// By default, messages received before dispatched to the publish service will be dropped
    /// once the connection is closing, either the client disconnected or the server
    /// started closing the connection.
    ///
    /// If this option is set to `Some(QoS::AtMostOnce)`, only the received `QoS 0` messages will
    /// always be handled by the server's publish service no matter if the client is disconnected
    /// or not.
    ///
    /// If this option is set to `Some(QoS::AtLeastOnce)`, the received `QoS 0` and `QoS 1` messages
    /// will always be handled by the server's publish service no matter if the client
    /// is disconnected or not. The `QoS 2` messages will be dropped if the client disconnecting is
    /// detected before the server dispatches them to the publish service.
    ///
    /// If this option is set to `Some(QoS::ExactlyOnce)`, all the messages received will always
    /// be handled by the server's publish service no matter if the client is disconnected or not.
    ///
    /// The received messages which `QoS` larger than the `max_handle_qos` will not be guaranteed to
    /// be handled or not after the client disconnect. It depends on the network condition.
    ///
    /// By default handle-qos-after-disconnect is set to `None`
    pub fn set_handle_qos_after_disconnect(mut self, max_handle_qos: Option<QoS>) -> Self {
        self.handle_qos_after_disconnect = max_handle_qos;
        self
    }

    #[must_use]
    /// Enable v5 validation of advertised shared and wildcard subscription support.
    ///
    /// If enabled, `Subscribe` packet with a shared or wildcard topic filter closes
    /// the connection with a protocol error when the `ConnectAck` reported such
    /// subscriptions as not available (MQTT 5.0, 3.2.2.3.11 and 3.2.2.3.13).
    /// If disabled, the packet is passed to the protocol service, which can reject
    /// individual topic filters with `SubscribeAck` reason codes.
    ///
    /// By default the check is enabled.
    pub fn set_check_subs_availability(mut self, val: bool) -> Self {
        self.check_subs_availability = val;
        self
    }
}

/// Unit tests for configuration builder values and timeout conversions.
#[cfg(test)]
mod tests {
    use super::*;

    /// STATEMENT: Configuration builders retain supplied limits and convert timeout units correctly.
    ///
    /// HOW:
    /// - Build a configuration with nondefault values for every setter.
    /// - Assert all stored limits, timeout values, and configuration name.
    /// - Disable the outgoing publish limit with `0` and assert the maximum number of packet ids.
    #[test]
    fn setters() {
        let cfg = MqttServiceConfig::default()
            .set_max_qos(QoS::ExactlyOnce)
            .set_max_size(1)
            .set_max_receive(2)
            .set_max_receive_size(3)
            .set_max_queue(4)
            .set_max_topic_alias(5)
            .set_max_send(6)
            .set_min_chunk_size(8)
            .set_max_payload_buffer_size(9)
            .set_handle_qos_after_disconnect(Some(QoS::AtMostOnce))
            .set_check_subs_availability(false)
            .set_connect_timeout(Seconds(10))
            .set_handshake_timeout(Seconds(11))
            .protocol_version_timeout(Seconds(12));

        assert_eq!(cfg.max_qos, QoS::ExactlyOnce);
        assert_eq!(cfg.max_size, 1);
        assert_eq!(cfg.max_receive, 2);
        assert_eq!(cfg.max_receive_size, 3);
        assert_eq!(cfg.max_queue, 4);
        assert_eq!(cfg.max_topic_alias, 5);
        assert_eq!(cfg.max_send, Some(6));
        assert_eq!(cfg.min_chunk_size, 8);
        assert_eq!(cfg.max_payload_buffer_size, 9);
        assert_eq!(cfg.handle_qos_after_disconnect, Some(QoS::AtMostOnce));
        assert!(!cfg.check_subs_availability);
        assert_eq!(cfg.connect_timeout, Seconds(10));
        assert_eq!(cfg.handshake_timeout, Seconds(11));
        assert_eq!(cfg.protocol_version_timeout, Millis(12_000));
        assert_eq!(MqttServiceConfig::NAME, "MQTT Service configuration");

        let cfg = cfg.set_max_send(0);
        assert_eq!(cfg.max_send, Some(u16::MAX));
        assert_eq!(cfg.max_send(), u16::MAX);
    }
}
