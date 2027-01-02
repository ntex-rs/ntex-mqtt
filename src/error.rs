use std::{fmt, io, num::NonZeroU16};

use ntex_error::Failure;
use ntex_io::CloseReason;
use ntex_util::future::Either;

use crate::v5::codec::DisconnectReasonCode;

/// Diagnostic for an unhandled publish delivered as a control message.
pub(crate) const ERR_PUB_NOT_SUP: &str = "Publish control message is not supported";
/// Diagnostic for an authentication message without an authentication handler.
pub(crate) const ERR_AUTH_NOT_SUP: &str = "Auth control message is not supported";

/// Errors from MQTT connection setup and application services.
#[derive(Debug, thiserror::Error)]
pub enum MqttError<E> {
    /// Control service error, or handshake service error of a v3 server.
    ///
    /// Errors of the v5 handshake service are reported as [`MqttConnectError::Service`],
    /// errors of publish and protocol services are passed to the control service.
    #[error("Service error")]
    Service(E),
    /// Connect error
    #[error("Mqtt connect error: {}", _0)]
    Connect(
        #[from]
        #[source]
        MqttConnectError<E>,
    ),
    /// Handler initialization error
    #[error("Mqtt handler initialization error: {}", _0)]
    HandlerInit(
        #[from]
        #[source]
        Failure,
    ),
}

/// Errors from MQTT connection handshakes.
#[derive(Debug, thiserror::Error)]
pub enum MqttConnectError<E> {
    /// Handshake service error of a v5 server, v3 reports [`MqttError::Service`]
    #[error("Connect service error")]
    Service(E),
    /// Protocol error
    #[error("Mqtt protocol error: {}", _0)]
    Protocol(#[from] MqttProtocolError),
    /// Connect timeout
    #[error("Connect timeout")]
    Timeout,
    /// Peer disconnect, a connection rejected by the handshake service, or no
    /// server configured for the protocol version of the client
    #[error("Peer is disconnected, error: {:?}", _0)]
    Disconnected(Option<io::Error>),
}

/// Errors related to protocol dispatcher
#[derive(Debug, thiserror::Error)]
pub enum DispatcherError<E> {
    /// Application service error (publish or protocol service)
    #[error("Service error")]
    Service(E),
    /// Protocol violations error
    #[error("Protocol violations error: {}", _0)]
    Protocol(#[from] MqttProtocolError),
}

impl<E> From<SpecViolation> for DispatcherError<E> {
    fn from(spec: SpecViolation) -> Self {
        DispatcherError::Protocol(MqttProtocolError::spec(spec))
    }
}

/// Errors reported while consuming a streamed publish payload.
#[derive(Copy, Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum PayloadError {
    /// Protocol error
    #[error("{0}")]
    Protocol(#[from] MqttProtocolError),
    /// Service error
    #[error("Service error")]
    Service,
    /// No unread payload chunk remains for collection.
    #[error("Payload is consumed")]
    Consumed,
    /// Peer is disconnected
    #[error("Peer is disconnected")]
    Disconnected,
}

/// Protocol codec errors, specification violations, and connection timeouts.
#[derive(Debug, Copy, Clone, PartialEq, Eq, thiserror::Error)]
pub enum MqttProtocolError {
    /// MQTT decoding error
    #[error("Decoding error: {0:?}")]
    Decode(#[from] DecodeError),
    /// MQTT encoding error
    #[error("Encoding error: {0:?}")]
    Encode(#[from] EncodeError),
    /// Peer violated MQTT protocol specification
    #[error("Protocol violation: {0}")]
    ProtocolViolation(#[from] ProtocolViolationError),
    /// Keep alive timeout
    #[error("Keep Alive timeout")]
    KeepAliveTimeout,
    /// Read frame timeout
    #[error("Read frame timeout")]
    ReadTimeout,
    /// Write backpressure timeout
    #[error("Write timeout")]
    WriteTimeout,
}

impl MqttProtocolError {
    /// Returns the io close reason, violations are errors in the received data.
    pub(crate) fn close_reason(&self) -> CloseReason {
        match self {
            MqttProtocolError::Decode(_) | MqttProtocolError::ProtocolViolation(_) => {
                CloseReason::Decoder
            }
            MqttProtocolError::Encode(_) => CloseReason::Encoder,
            MqttProtocolError::KeepAliveTimeout => CloseReason::KeepAlive,
            MqttProtocolError::ReadTimeout => CloseReason::ReadTimeout,
            MqttProtocolError::WriteTimeout => CloseReason::WriteTimeout,
        }
    }
}

impl<E> MqttError<E> {
    /// Returns the io close reason of a failed handshake.
    pub(crate) fn close_reason(&self) -> CloseReason {
        match self {
            MqttError::Connect(MqttConnectError::Protocol(err)) => err.close_reason(),
            MqttError::Connect(MqttConnectError::Timeout) => CloseReason::ReadTimeout,
            MqttError::Connect(MqttConnectError::Disconnected(None)) => CloseReason::PeerGone,
            MqttError::Connect(MqttConnectError::Disconnected(Some(_))) => CloseReason::Io,
            MqttError::Connect(MqttConnectError::Service(_))
            | MqttError::Service(_)
            | MqttError::HandlerInit(_) => CloseReason::Service,
        }
    }
}

/// Protocol violation error
#[derive(Debug, Copy, Clone, PartialEq, Eq, thiserror::Error)]
#[error(transparent)]
pub struct ProtocolViolationError {
    /// Structured violation details used for reason codes and diagnostic formatting.
    pub(crate) inner: ViolationInner,
}

/// Internal representation of specification, generic, and unexpected-packet violations.
#[derive(Debug, Copy, Clone, PartialEq, Eq, thiserror::Error)]
pub(crate) enum ViolationInner {
    /// A violation with a known MQTT specification clause.
    #[error("{0}")]
    Spec(SpecViolation),
    /// A caller-supplied disconnect reason and static diagnostic.
    #[error("{message}")]
    Common {
        /// MQTT v5 reason code sent when disconnecting for this violation.
        reason: DisconnectReasonCode,
        /// Static diagnostic describing the violation.
        message: &'static str,
    },
    /// A packet received in a protocol state where it is not allowed.
    #[error("{message}; received packet with type `{packet_type:08b}`")]
    UnexpectedPacket {
        /// Received fixed-header byte, included in the formatted error.
        packet_type: u8,
        /// Static diagnostic describing why this packet was unexpected.
        message: &'static str,
    },
}

/// Mqtt specification violations
#[allow(non_camel_case_types)]
#[derive(Debug, Copy, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SpecViolation {
    /// PUBLISH is received with a packet id that is already in use
    #[error("[MQTT-2.2.1-3] PUBLISH received with packet id that is already in use")]
    PacketId_2_2_1_3_Pub,
    /// SUBSCRIBE is received with a packet id that is already in use
    #[error("[MQTT-2.2.1-3] SUBSCRIBE received with packet id that is already in use")]
    PacketId_2_2_1_3_Sub,
    /// UNSUBSCRIBE is received with a packet id that is already in use
    #[error("[MQTT-2.2.1-3] UNSUBSCRIBE received with packet id that is already in use")]
    PacketId_2_2_1_3_Unsub,
    /// CONNACK reports an existing session, but the client does not have session state
    #[error("[MQTT-3.2.2-4] CONNACK with Session Present, client does not have a session")]
    Connack_3_2_2_4,
    /// CONNACK does not assign a client id, but the client id in CONNECT is empty
    #[error("[MQTT-3.2.2-16] CONNACK without Assigned Client Identifier for an empty client id")]
    Connack_3_2_2_16,
    /// Topic alias is greater than the Topic Alias Maximum sent in CONNECT
    #[error("[MQTT-3.1.2-26] Topic alias is greater than max allowed")]
    Connect_3_1_2_26,
    /// PUBLISH is received with a `QoS` greater than the Maximum `QoS` sent in CONNACK
    #[error(
        "[MQTT-3.2.2-11] PUBLISH packet at a QoS level exceeding the Maximum QoS level specified in CONNACK"
    )]
    Connack_3_2_2_11,
    /// PUBLISH is received with the RETAIN flag set while retain is not supported
    #[error("[MQTT-3.2.2-14] RETAIN is not supported")]
    Connack_3_2_2_14,
    /// Topic alias is greater than the Topic Alias Maximum sent in CONNACK
    #[error("[MQTT-3.2.2-17] Topic alias is greater than max allowed")]
    Connack_3_2_2_17,
    /// Subscription Identifier is used while it is not supported
    #[error("[MQTT-3.2.2-3.12] Subscription Identifiers are not supported")]
    Connack_3_2_2_3_12,
    /// PUBLISH topic name contains a wildcard character
    #[error("[MQTT-3.3.2-2] PUBLISH packet's topic name contains wildcard character")]
    Pub_3_3_2_2,
    /// PUBLISH Response Topic contains a wildcard character
    #[error("[MQTT-3.3.2-14] PUBLISH packet's Response Topic contains wildcard character")]
    Pub_3_3_2_14,
    /// PUBLISH sent by a client contains a Subscription Identifier
    #[error("[MQTT-3.3.4-6] PUBLISH packet sent by Client contains a Subscription Identifier")]
    Pub_3_3_4_6,
    /// Number of in-flight messages received exceeds the Receive Maximum sent by the server
    #[error("[MQTT-3.3.4-7] Number of in-flight messages exceeds set maximum")]
    Pub_3_3_4_7,
    /// Number of in-flight messages received exceeds the Receive Maximum sent by the client
    #[error("[MQTT-3.3.4-9] Number of in-flight messages exceeds set maximum")]
    Pub_3_3_4_9,
    /// Subscription topic filter is malformed
    #[error("[MQTT-4.7.1-*] Topic filter is malformed")]
    Subs_4_7_1,
    /// Shared subscription topic filter is malformed
    #[error("[MQTT-4.8.2-*] Shared Subscription Topic Filter is malformed")]
    Subs_4_8_2,
    /// No Local option is set on a shared subscription
    #[error("[MQTT-3.8.3-4] No Local is set on a Shared Subscription")]
    Subs_3_8_3_4,
    /// Number of reason codes in SUBACK differs from the number of topic filters in SUBSCRIBE
    ///
    /// The number is from MQTT 5.0, it is [MQTT-3.8.4-5] in MQTT 3.1.1.
    #[error("[MQTT-3.8.4-6] SUBACK does not contain a reason code for each topic filter")]
    Suback_3_8_4_6,
    /// Number of reason codes in UNSUBACK differs from the number of topic filters in UNSUBSCRIBE
    #[error("[MQTT-3.11.3-2] UNSUBACK does not contain a reason code for each topic filter")]
    Unsuback_3_11_3_2,
    /// CONNECT Will Topic is empty
    #[error("[MQTT-4.7.3-1] CONNECT packet's Will Topic is empty")]
    Will_4_7_3_1,
    /// CONNECT Will Topic contains a wildcard character
    #[error("[MQTT-4.7.0-1] CONNECT packet's Will Topic contains wildcard character")]
    Will_4_7_0_1,
    /// CONNECT Will Response Topic contains a wildcard character
    #[error("[MQTT-3.3.2-14] CONNECT packet's Will Response Topic contains wildcard character")]
    Will_3_3_2_14,
    /// CONNECT Will `QoS` is greater than the Maximum `QoS` supported by the server
    #[error("[MQTT-3.2.2-12] CONNECT packet's Will QoS exceeds the Maximum QoS of the server")]
    Will_3_2_2_12,
    /// CONNECT Will Retain is set while the server does not support retained messages
    #[error("[MQTT-3.2.2-13] CONNECT packet's Will Retain is set, RETAIN is not supported")]
    Will_3_2_2_13,
    /// DISCONNECT sent by the server contains a Session Expiry Interval
    #[error("[MQTT-3.14.2-*] The Session Expiry Interval must not be set on DISCONNECT by Server")]
    Disconnect_3_14_2_21,
    /// DISCONNECT contains a non-zero Session Expiry Interval while the session expiry
    /// interval of the CONNECT packet was zero
    #[error("[MQTT-3.14.2-*] Non-Zero Session Expiry Interval is set on DISCONNECT")]
    Disconnect_3_14_2_22,
}

impl SpecViolation {
    /// Map a specification clause to the corresponding v5 disconnect reason.
    const fn reason(self) -> DisconnectReasonCode {
        match self {
            SpecViolation::Pub_3_3_4_7 | SpecViolation::Pub_3_3_4_9 => {
                DisconnectReasonCode::ReceiveMaximumExceeded
            }
            SpecViolation::Connack_3_2_2_11 | SpecViolation::Will_3_2_2_12 => {
                DisconnectReasonCode::QosNotSupported
            }
            SpecViolation::Connack_3_2_2_14 | SpecViolation::Will_3_2_2_13 => {
                DisconnectReasonCode::RetainNotSupported
            }
            SpecViolation::Connack_3_2_2_3_12 => {
                DisconnectReasonCode::SubscriptionIdentifiersNotSupported
            }
            // Topic Alias greater than the Topic Alias Maximum is a Protocol Error, the receiver
            // uses DISCONNECT with Reason Code 0x94 (MQTT 5.0, 3.3.2.3.4)
            SpecViolation::Connect_3_1_2_26 | SpecViolation::Connack_3_2_2_17 => {
                DisconnectReasonCode::TopicAliasInvalid
            }
            SpecViolation::PacketId_2_2_1_3_Pub
            | SpecViolation::PacketId_2_2_1_3_Sub
            | SpecViolation::PacketId_2_2_1_3_Unsub
            | SpecViolation::Connack_3_2_2_4
            | SpecViolation::Connack_3_2_2_16
            | SpecViolation::Pub_3_3_2_2
            | SpecViolation::Pub_3_3_2_14
            | SpecViolation::Pub_3_3_4_6
            | SpecViolation::Subs_4_7_1
            | SpecViolation::Subs_4_8_2
            | SpecViolation::Subs_3_8_3_4
            | SpecViolation::Suback_3_8_4_6
            | SpecViolation::Unsuback_3_11_3_2
            | SpecViolation::Will_4_7_3_1
            | SpecViolation::Will_4_7_0_1
            | SpecViolation::Will_3_3_2_14
            | SpecViolation::Disconnect_3_14_2_21
            | SpecViolation::Disconnect_3_14_2_22 => DisconnectReasonCode::ProtocolError,
        }
    }

    /// Return the specification reference and static violation description.
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            SpecViolation::PacketId_2_2_1_3_Pub => {
                "[MQTT-2.2.1-3] PUBLISH received with packet id that is already in use"
            }
            SpecViolation::PacketId_2_2_1_3_Sub => {
                "[MQTT-2.2.1-3] SUBSCRIBE received with packet id that is already in use"
            }
            SpecViolation::PacketId_2_2_1_3_Unsub => {
                "[MQTT-2.2.1-3] UNSUBSCRIBE received with packet id that is already in use"
            }
            SpecViolation::Connack_3_2_2_4 => {
                "[MQTT-3.2.2-4] CONNACK with Session Present, client does not have a session"
            }
            SpecViolation::Connack_3_2_2_16 => {
                "[MQTT-3.2.2-16] CONNACK without Assigned Client Identifier for an empty client id"
            }
            SpecViolation::Connect_3_1_2_26 => {
                "[MQTT-3.1.2-26] Topic alias is greater than max allowed"
            }
            SpecViolation::Connack_3_2_2_11 => {
                "[MQTT-3.2.2-11] PUBLISH packet at a QoS level exceeding the Maximum QoS level specified in CONNACK"
            }
            SpecViolation::Connack_3_2_2_14 => "[MQTT-3.2.2-14] RETAIN is not supported",
            SpecViolation::Connack_3_2_2_17 => {
                "[MQTT-3.2.2-17] Topic alias is greater than max allowed"
            }
            SpecViolation::Connack_3_2_2_3_12 => {
                "[MQTT-3.2.2-3.12] Subscription Identifiers are not supported"
            }
            SpecViolation::Pub_3_3_2_2 => {
                "[MQTT-3.3.2-2] PUBLISH packet's topic name contains wildcard character"
            }
            SpecViolation::Pub_3_3_2_14 => {
                "[MQTT-3.3.2-14] PUBLISH packet's Response Topic contains wildcard character"
            }
            SpecViolation::Pub_3_3_4_6 => {
                "[MQTT-3.3.4-6] PUBLISH packet sent by Client contains a Subscription Identifier"
            }
            SpecViolation::Pub_3_3_4_7 => {
                "[MQTT-3.3.4-7] Number of in-flight messages exceeds set maximum"
            }
            SpecViolation::Pub_3_3_4_9 => {
                "[MQTT-3.3.4-9] Number of in-flight messages exceeds set maximum"
            }
            SpecViolation::Subs_4_7_1 => "[MQTT-4.7.1-*] Topic filter is malformed",
            SpecViolation::Subs_4_8_2 => {
                "[MQTT-4.8.2-*] Shared Subscription Topic Filter is malformed"
            }
            SpecViolation::Subs_3_8_3_4 => {
                "[MQTT-3.8.3-4] No Local is set on a Shared Subscription"
            }
            SpecViolation::Suback_3_8_4_6 => {
                "[MQTT-3.8.4-6] SUBACK does not contain a reason code for each topic filter"
            }
            SpecViolation::Unsuback_3_11_3_2 => {
                "[MQTT-3.11.3-2] UNSUBACK does not contain a reason code for each topic filter"
            }
            SpecViolation::Will_4_7_3_1 => "[MQTT-4.7.3-1] CONNECT packet's Will Topic is empty",
            SpecViolation::Will_4_7_0_1 => {
                "[MQTT-4.7.0-1] CONNECT packet's Will Topic contains wildcard character"
            }
            SpecViolation::Will_3_3_2_14 => {
                "[MQTT-3.3.2-14] CONNECT packet's Will Response Topic contains wildcard character"
            }
            SpecViolation::Will_3_2_2_12 => {
                "[MQTT-3.2.2-12] CONNECT packet's Will QoS exceeds the Maximum QoS of the server"
            }
            SpecViolation::Will_3_2_2_13 => {
                "[MQTT-3.2.2-13] CONNECT packet's Will Retain is set, RETAIN is not supported"
            }
            SpecViolation::Disconnect_3_14_2_21 => {
                "[MQTT-3.14.2-*] The Session Expiry Interval must not be set on DISCONNECT by Server"
            }
            SpecViolation::Disconnect_3_14_2_22 => {
                "[MQTT-3.14.2-*] Non-Zero Session Expiry Interval is set on DISCONNECT"
            }
        }
    }
}

impl ProtocolViolationError {
    /// Return the MQTT v5 disconnect reason code for this violation.
    pub const fn reason(&self) -> DisconnectReasonCode {
        match self.inner {
            ViolationInner::Spec(err) => err.reason(),
            ViolationInner::Common { reason, .. } => reason,
            ViolationInner::UnexpectedPacket { .. } => DisconnectReasonCode::ProtocolError,
        }
    }

    /// Return the static diagnostic message, without unexpected-packet type details.
    pub const fn message(&self) -> &'static str {
        match self.inner {
            ViolationInner::Common { message, .. }
            | ViolationInner::UnexpectedPacket { message, .. } => message,
            ViolationInner::Spec(err) => err.as_str(),
        }
    }
}

impl MqttProtocolError {
    /// Construct a protocol violation with an explicit disconnect reason and message.
    pub(crate) fn violation(reason: DisconnectReasonCode, message: &'static str) -> Self {
        Self::ProtocolViolation(ProtocolViolationError {
            inner: ViolationInner::Common { reason, message },
        })
    }

    /// Create protocol violation error from a specification violation
    pub fn spec(err: SpecViolation) -> Self {
        Self::ProtocolViolation(ProtocolViolationError {
            inner: ViolationInner::Spec(err),
        })
    }

    /// Create generic protocol violation error with the `ProtocolError` reason code
    pub fn generic_violation(message: &'static str) -> Self {
        Self::violation(DisconnectReasonCode::ProtocolError, message)
    }

    /// Construct an unexpected-packet violation retaining its fixed-header byte.
    pub(crate) fn unexpected_packet(packet_type: u8, message: &'static str) -> MqttProtocolError {
        Self::ProtocolViolation(ProtocolViolationError {
            inner: ViolationInner::UnexpectedPacket {
                packet_type,
                message,
            },
        })
    }
    /// Report an acknowledgement whose packet identifier has no in-flight exchange.
    pub(crate) fn unknown_packet_id() -> Self {
        Self::generic_violation("Received ack with a packet id that is not in flight")
    }
}

impl<E> From<io::Error> for MqttError<E> {
    fn from(err: io::Error) -> Self {
        MqttError::Connect(MqttConnectError::Disconnected(Some(err)))
    }
}

impl<E> From<Either<io::Error, io::Error>> for MqttError<E> {
    fn from(err: Either<io::Error, io::Error>) -> Self {
        MqttError::Connect(MqttConnectError::Disconnected(Some(err.into_inner())))
    }
}

impl<E> From<EncodeError> for MqttError<E> {
    fn from(err: EncodeError) -> Self {
        MqttError::Connect(MqttConnectError::Protocol(MqttProtocolError::Encode(err)))
    }
}

impl<E> From<Either<DecodeError, io::Error>> for MqttConnectError<E> {
    fn from(err: Either<DecodeError, io::Error>) -> Self {
        match err {
            Either::Left(err) => MqttConnectError::Protocol(MqttProtocolError::Decode(err)),
            Either::Right(err) => MqttConnectError::Disconnected(Some(err)),
        }
    }
}

/// Errors which can occur during packet decoding
#[derive(Debug, Copy, Clone, PartialEq, Eq, Hash, thiserror::Error)]
pub enum DecodeError {
    /// CONNECT packet's protocol name is not `MQTT`
    #[error("Invalid protocol")]
    InvalidProtocol,
    /// Packet's length does not match its content
    #[error("Invalid length")]
    InvalidLength,
    /// Packet cannot be parsed according to the protocol specification
    #[error("Malformed packet")]
    MalformedPacket,
    /// Packet is parsed, but contains data that is not allowed by the MQTT 5.0 specification
    #[error("Protocol error")]
    ProtocolError,
    /// Topic alias is 0
    #[error("Invalid topic alias")]
    InvalidTopicAlias,
    /// CONNECT packet's protocol level is not supported
    #[error("Unsupported protocol level")]
    UnsupportedProtocolLevel,
    /// CONNECT packet's reserved flag is set
    #[error("Connect frame's reserved flag is set")]
    ConnectReservedFlagSet,
    /// CONNACK packet's reserved flags are set
    #[error("ConnectAck frame's reserved flag is set")]
    ConnAckReservedFlagSet,
    /// CONNECT packet's client id is not valid
    #[error("Invalid client id")]
    InvalidClientId,
    /// Packet type is not known or not supported
    #[error("Unsupported packet type")]
    UnsupportedPacketType,
    // MQTT v3 only
    /// Packet id is missing for a packet that requires it
    #[error("Packet id is required")]
    PacketIdRequired,
    /// Packet is bigger than the configured maximum packet size
    #[error("Max size exceeded size:{size} max-size:{max_size}")]
    MaxSizeExceeded {
        /// Size of the received packet
        size: u32,
        /// Configured maximum packet size
        max_size: u32,
    },
    /// String field does not contain valid UTF-8 data.
    #[error("utf8 error")]
    Utf8Error,
    /// Payload chunk without a publish packet that it belongs to
    #[error("Unexpected payload")]
    UnexpectedPayload,
}

/// Errors which can occur during packet encoding
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash, thiserror::Error)]
pub enum EncodeError {
    /// Packet is bigger than the Maximum Packet Size advertised by a v5 peer,
    /// or than the protocol maximum
    #[error("Packet is bigger than peer's Maximum Packet Size")]
    OverMaxPacketSize,
    /// Topic is empty and its alias is bigger than the Topic Alias Maximum advertised by the peer
    #[error("Topic alias is bigger than peer's Topic Alias Maximum")]
    OverMaxTopicAlias,
    /// Topic is empty and its alias was not set by an earlier publish on this connection
    #[error("Topic alias is not set on this connection")]
    UnknownTopicAlias,
    /// Publish `QoS` is higher than the Maximum `QoS` advertised by the server
    #[error("QoS is higher than server's Maximum QoS")]
    QosNotSupported,
    /// Retained publish is sent, but the server does not support retained messages
    #[error("Retained messages are not supported by the server")]
    RetainNotSupported,
    /// More payload chunks are sent than declared by the publish packet
    #[error("Streaming payload is bigger than Publish packet definition")]
    OverPublishSize,
    /// Streaming publish is completed before all declared payload is sent
    #[error("Streaming payload is incomplete")]
    PublishIncomplete,
    /// Packet's length does not match its content
    #[error("Invalid length")]
    InvalidLength,
    /// Packet cannot be encoded according to the protocol specification
    #[error("Malformed packet")]
    MalformedPacket,
    /// Packet id is missing for a packet that requires it
    #[error("Packet id is required")]
    PacketIdRequired,
    /// Payload chunk without a streamed publish that waits for it
    #[error("Unexpected payload")]
    UnexpectedPayload,
    /// Another packet is sent while a streaming publish expects payload chunks
    #[error("Publish packet is not completed, expect payload")]
    ExpectPayload,
    /// Packet cannot be encoded for the negotiated protocol version
    #[error("Unsupported version")]
    UnsupportedVersion,
}

/// Errors which can occur when sending a packet
#[derive(Debug, PartialEq, Eq, Copy, Clone, thiserror::Error)]
pub enum SendPacketError {
    /// Encoder error
    #[error("Encoding error {:?}", _0)]
    Encode(#[from] EncodeError),
    /// Provided packet id is in use
    #[error("Provided packet id is in use")]
    PacketIdInUse(NonZeroU16),
    /// A quality-of-service 2 publish was rejected or is no longer registered for release.
    #[error("Unexpected publish release")]
    UnexpectedRelease,
    /// Streaming has been cancelled
    #[error("Streaming has been cancelled")]
    StreamingCancelled,
    /// Peer disconnected
    #[error("Peer is disconnected")]
    Disconnected,
    /// The packet cannot be sent by this side of the connection, a server
    /// does not send SUBSCRIBE and UNSUBSCRIBE packets
    #[error("Packet is not allowed to be sent by the server")]
    NotAllowed,
}

/// Errors from establishing an MQTT client connection.
///
/// `Ack` carries the rejected CONNACK value. Cloning a disconnection error
/// preserves its variant but drops the underlying non-cloneable I/O error.
#[derive(Debug, thiserror::Error)]
pub enum MqttClientError<T: fmt::Debug> {
    /// Connect negotiation failed
    #[error("Connect ack failed: {:?}", _0)]
    Ack(T),
    /// Protocol error
    #[error("Protocol error: {:?}", _0)]
    Protocol(#[from] MqttProtocolError),
    /// Connect timeout
    #[error("Connect timeout")]
    ConnectTimeout,
    /// Peer disconnected
    #[error("Peer disconnected")]
    Disconnected(Option<std::io::Error>),
    /// Connect error
    #[error("Connect error: {}", _0)]
    Connect(#[from] ntex_net::connect::ConnectError),
}

impl<T: fmt::Debug> MqttClientError<T> {
    /// Returns the io close reason of a failed handshake, `None` if the server
    /// refused the connection.
    pub(crate) fn close_reason(&self) -> Option<CloseReason> {
        match self {
            MqttClientError::Ack(_) => None,
            MqttClientError::Protocol(err) => Some(err.close_reason()),
            MqttClientError::ConnectTimeout => Some(CloseReason::ReadTimeout),
            MqttClientError::Disconnected(None) => Some(CloseReason::PeerGone),
            MqttClientError::Disconnected(Some(_)) | MqttClientError::Connect(_) => {
                Some(CloseReason::Io)
            }
        }
    }
}

impl<T: Clone + fmt::Debug> Clone for MqttClientError<T> {
    fn clone(&self) -> Self {
        match self {
            MqttClientError::Ack(e) => MqttClientError::Ack(e.clone()),
            MqttClientError::Protocol(e) => MqttClientError::Protocol(*e),
            MqttClientError::ConnectTimeout => MqttClientError::ConnectTimeout,
            MqttClientError::Disconnected(_) => MqttClientError::Disconnected(None),
            MqttClientError::Connect(e) => MqttClientError::Connect(e.clone()),
        }
    }
}

impl<T: fmt::Debug> From<EncodeError> for MqttClientError<T> {
    fn from(err: EncodeError) -> Self {
        MqttClientError::Protocol(MqttProtocolError::Encode(err))
    }
}

impl<T: fmt::Debug> From<Either<DecodeError, std::io::Error>> for MqttClientError<T> {
    fn from(err: Either<DecodeError, std::io::Error>) -> Self {
        match err {
            Either::Left(err) => MqttClientError::Protocol(MqttProtocolError::Decode(err)),
            Either::Right(err) => MqttClientError::Disconnected(Some(err)),
        }
    }
}

/// Unit tests for error conversion, violation reason codes, and diagnostic messages.
#[cfg(test)]
mod tests {
    use std::io;

    use super::*;

    /// STATEMENT: A maximum-quality-of-service violation exposes its MQTT reason and diagnostic.
    ///
    /// HOW:
    /// - Construct `SpecViolation::Connack_3_2_2_11` as a protocol error.
    /// - Assert `QosNotSupported` and the complete specification diagnostic.
    #[test]
    fn test_spec_violation_reason_and_message() {
        let err = MqttProtocolError::spec(SpecViolation::Connack_3_2_2_11);
        let MqttProtocolError::ProtocolViolation(violation) = err else {
            panic!("expected protocol violation");
        };

        assert_eq!(violation.reason(), DisconnectReasonCode::QosNotSupported);
        assert_eq!(
            violation.message(),
            "[MQTT-3.2.2-11] PUBLISH packet at a QoS level exceeding the Maximum QoS level specified in CONNACK"
        );
    }

    /// STATEMENT: Topic aliases above either advertised maximum use the topic-alias-invalid reason.
    ///
    /// HOW:
    /// - Wrap both CONNECT and CONNACK topic-alias violations.
    /// - Assert that each reports `DisconnectReasonCode::TopicAliasInvalid`.
    #[test]
    fn test_topic_alias_violation_reason() {
        // Topic Alias greater than the maximum uses 0x94 (MQTT 5.0, 3.3.2.3.4)
        for spec in [
            SpecViolation::Connect_3_1_2_26,
            SpecViolation::Connack_3_2_2_17,
        ] {
            let MqttProtocolError::ProtocolViolation(violation) = MqttProtocolError::spec(spec)
            else {
                panic!("expected protocol violation");
            };
            assert_eq!(violation.reason(), DisconnectReasonCode::TopicAliasInvalid);
        }
    }

    /// STATEMENT: Generic protocol violations retain their diagnostic and use the protocol-error reason.
    ///
    /// HOW:
    /// - Create a generic violation with `"broken"` and inspect its reason and message.
    #[test]
    fn test_generic_violation_reason_and_message() {
        let err = MqttProtocolError::generic_violation("broken");
        let MqttProtocolError::ProtocolViolation(violation) = err else {
            panic!("expected protocol violation");
        };

        assert_eq!(violation.reason(), DisconnectReasonCode::ProtocolError);
        assert_eq!(violation.message(), "broken");
    }

    /// STATEMENT: Unexpected-packet errors retain packet details in display output but not in the message accessor.
    ///
    /// HOW:
    /// - Construct an unexpected PUBLISH violation and check its reason and message.
    /// - Assert that display output additionally includes the binary fixed-header byte.
    #[test]
    fn test_unexpected_packet_reason_and_message() {
        let err = MqttProtocolError::unexpected_packet(0b0011_0000, "unexpected");
        let MqttProtocolError::ProtocolViolation(violation) = err else {
            panic!("expected protocol violation");
        };

        assert_eq!(violation.reason(), DisconnectReasonCode::ProtocolError);
        assert_eq!(violation.message(), "unexpected");
        assert_eq!(
            err.to_string(),
            "Protocol violation: unexpected; received packet with type `00110000`"
        );
    }

    /// STATEMENT: Transport and encoding errors convert into the corresponding connection-error variants.
    ///
    /// HOW:
    /// - Convert an I/O error and verify the disconnected variant preserves its error kind.
    /// - Convert `EncodeError::MalformedPacket` and verify the nested protocol error.
    #[test]
    fn test_mqtt_error_from_io_and_encode() {
        let io_err = io::Error::other("io");
        let err: MqttError<()> = io_err.into();
        match err {
            MqttError::Connect(MqttConnectError::Disconnected(Some(err))) => {
                assert_eq!(err.kind(), io::ErrorKind::Other);
            }
            _ => panic!("expected disconnected handshake error"),
        }

        let err: MqttError<()> = EncodeError::MalformedPacket.into();
        assert!(matches!(
            err,
            MqttError::Connect(MqttConnectError::Protocol(MqttProtocolError::Encode(
                EncodeError::MalformedPacket
            )))
        ));
    }

    /// STATEMENT: Handshake conversion distinguishes decoder failures from peer transport errors.
    ///
    /// HOW:
    /// - Convert the decode and I/O branches of `Either`.
    /// - Check the nested decode error and the preserved transport error kind.
    #[test]
    fn test_connect_error_from_decode_or_io() {
        let err: MqttConnectError<()> = Either::Left(DecodeError::MalformedPacket).into();
        assert!(matches!(
            err,
            MqttConnectError::Protocol(MqttProtocolError::Decode(DecodeError::MalformedPacket))
        ));

        let err: MqttConnectError<()> = Either::Right(io::Error::other("peer")).into();
        match err {
            MqttConnectError::Disconnected(Some(err)) => {
                assert_eq!(err.kind(), io::ErrorKind::Other);
            }
            _ => panic!("expected disconnected handshake error"),
        }
    }

    /// STATEMENT: Client error conversions preserve decoder, transport, and encoder failure categories.
    ///
    /// HOW:
    /// - Convert both branches of a decode-or-I/O result and an encoding error.
    /// - Assert the nested protocol variants and preserved transport error kind.
    #[test]
    fn test_client_error_from_decode_or_io_and_encode() {
        let err: MqttClientError<()> = Either::Left(DecodeError::InvalidLength).into();
        assert!(matches!(
            err,
            MqttClientError::Protocol(MqttProtocolError::Decode(DecodeError::InvalidLength))
        ));

        let err: MqttClientError<()> = Either::Right(io::Error::other("peer")).into();
        match err {
            MqttClientError::Disconnected(Some(err)) => {
                assert_eq!(err.kind(), io::ErrorKind::Other);
            }
            _ => panic!("expected disconnected client error"),
        }

        let err: MqttClientError<()> = EncodeError::UnexpectedPayload.into();
        assert!(matches!(
            err,
            MqttClientError::Protocol(MqttProtocolError::Encode(EncodeError::UnexpectedPayload))
        ));
    }

    /// STATEMENT: Every specification violation has the expected disconnect reason and a consistent diagnostic.
    ///
    /// HOW:
    /// - Iterate over every `SpecViolation` and its expected v5 reason code.
    /// - Assert the reason, the MQTT specification prefix, and equality of display and message text.
    #[test]
    fn test_all_spec_violations() {
        use DisconnectReasonCode as R;
        use SpecViolation as S;

        /// Lists violations and their reasons, does not compile if one is missing
        macro_rules! violations {
            ($($name:ident => $reason:ident,)+) => {{
                let _ = |spec: S| match spec {
                    $(S::$name)|+ => (),
                };
                [$((S::$name, R::$reason)),+]
            }};
        }

        for (spec, reason) in violations![
            PacketId_2_2_1_3_Pub => ProtocolError,
            PacketId_2_2_1_3_Sub => ProtocolError,
            PacketId_2_2_1_3_Unsub => ProtocolError,
            Connack_3_2_2_4 => ProtocolError,
            Connack_3_2_2_16 => ProtocolError,
            Connect_3_1_2_26 => TopicAliasInvalid,
            Connack_3_2_2_11 => QosNotSupported,
            Connack_3_2_2_14 => RetainNotSupported,
            Connack_3_2_2_17 => TopicAliasInvalid,
            Connack_3_2_2_3_12 => SubscriptionIdentifiersNotSupported,
            Pub_3_3_2_2 => ProtocolError,
            Pub_3_3_2_14 => ProtocolError,
            Pub_3_3_4_6 => ProtocolError,
            Pub_3_3_4_7 => ReceiveMaximumExceeded,
            Pub_3_3_4_9 => ReceiveMaximumExceeded,
            Subs_4_7_1 => ProtocolError,
            Subs_4_8_2 => ProtocolError,
            Subs_3_8_3_4 => ProtocolError,
            Suback_3_8_4_6 => ProtocolError,
            Unsuback_3_11_3_2 => ProtocolError,
            Will_4_7_3_1 => ProtocolError,
            Will_4_7_0_1 => ProtocolError,
            Will_3_3_2_14 => ProtocolError,
            Will_3_2_2_12 => QosNotSupported,
            Will_3_2_2_13 => RetainNotSupported,
            Disconnect_3_14_2_21 => ProtocolError,
            Disconnect_3_14_2_22 => ProtocolError,
        ] {
            let MqttProtocolError::ProtocolViolation(err) = MqttProtocolError::spec(spec) else {
                unreachable!()
            };
            assert_eq!(err.reason(), reason, "{spec:?}");
            assert!(err.message().starts_with("[MQTT-"), "{spec:?}");
            assert_eq!(err.to_string(), err.message(), "{spec:?}");
        }
    }

    /// STATEMENT: An I/O error in the right branch converts to a disconnected handshake error.
    ///
    /// HOW:
    /// - Convert `Either::Right` containing an I/O error and check the nested disconnection variant.
    #[test]
    fn test_mqtt_error_from_either_io() {
        let err: MqttError<()> =
            Either::<io::Error, io::Error>::Right(io::Error::other("io")).into();
        assert!(matches!(
            err,
            MqttError::Connect(MqttConnectError::Disconnected(Some(_)))
        ));
    }

    /// STATEMENT: Cloning client errors preserves variants and acknowledgement data but discards transport error details.
    ///
    /// HOW:
    /// - Clone one value of every `MqttClientError` variant and compare discriminants.
    /// - Check the acknowledgement payload survives and the cloned disconnection contains no I/O error.
    #[test]
    fn test_client_error_clone() {
        let errs: [MqttClientError<u8>; 5] = [
            MqttClientError::Ack(1),
            MqttClientError::Protocol(MqttProtocolError::KeepAliveTimeout),
            MqttClientError::ConnectTimeout,
            MqttClientError::Disconnected(Some(io::Error::other("io"))),
            MqttClientError::Connect(ntex_net::connect::ConnectError::Unresolved),
        ];
        for err in &errs {
            let cloned = err.clone();
            assert_eq!(std::mem::discriminant(err), std::mem::discriminant(&cloned));
        }
        assert!(matches!(errs[0].clone(), MqttClientError::Ack(1)));
        assert!(matches!(
            errs[3].clone(),
            MqttClientError::Disconnected(None)
        ));
    }

    /// STATEMENT: Both transport-error branches preserve their underlying diagnostics through handshake conversion.
    ///
    /// HOW:
    /// - Convert left and right `Either` branches with distinct I/O kinds and messages.
    /// - Check the outer error source, nested disconnection kind, and original diagnostic text.
    #[test]
    fn test_transport_error_branches_preserve_context() {
        use std::error::Error;

        for (left, kind, message) in [
            (
                true,
                io::ErrorKind::ConnectionReset,
                "reset during handshake",
            ),
            (false, io::ErrorKind::BrokenPipe, "write during handshake"),
        ] {
            let io_error = io::Error::new(kind, message);
            let either = if left {
                Either::Left(io_error)
            } else {
                Either::Right(io_error)
            };
            let error: MqttError<()> = either.into();
            assert!(error.to_string().contains(message));
            assert!(error.source().unwrap().to_string().contains(message));
            let MqttError::Connect(MqttConnectError::Disconnected(Some(inner))) = error else {
                panic!("expected a transport handshake error");
            };
            assert_eq!(inner.kind(), kind);
            assert_eq!(inner.to_string(), message);
        }
    }
}
