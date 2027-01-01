use std::num::NonZeroU16;

use ntex_bytes::{Buf, BufMut, BytePages, ByteString, Bytes};

use super::ack_props;
use crate::error::{DecodeError, EncodeError};
use crate::utils::{Decode, Encode};
use crate::v5::codec::{UserProperties, encode};

/// Byte count of the packet identifier and explicit reason code before acknowledgment properties.
const HEADER_LEN: u32 = 2 + 1; // packet id + reason code

/// Byte count of a successful acknowledgment without properties, only the packet identifier is sent.
const SHORT_LEN: u32 = 2;

/// PUBACK/PUBREC message content
#[derive(Debug, PartialEq, Eq, Clone)]
pub struct PublishAck {
    /// Packet Identifier
    pub packet_id: NonZeroU16,
    /// PUBACK/PUBREC Reason Code.
    pub reason_code: PublishAckReason,
    /// User Property pairs, additional diagnostic or other information.
    pub properties: UserProperties,
    /// Reason String property, a human readable string designed for diagnostics.
    pub reason_string: Option<ByteString>,
}

/// PUBREL/PUBCOMP message content
#[derive(Debug, PartialEq, Eq, Clone)]
pub struct PublishAck2 {
    /// Packet Identifier
    pub packet_id: NonZeroU16,
    /// PUBREL/PUBCOMP Reason Code.
    pub reason_code: PublishAck2Reason,
    /// User Property pairs, additional diagnostic or other information.
    pub properties: UserProperties,
    /// Reason String property, a human readable string designed for diagnostics.
    pub reason_string: Option<ByteString>,
}

prim_enum! {
    /// PUBACK / PUBREC reason codes
    pub enum PublishAckReason {
        /// The message is accepted.
        Success = 0,
        /// The message is accepted but there are no subscribers, sent only by the Server.
        NoMatchingSubscribers = 16,
        /// The receiver does not accept the publish but does not want to reveal the reason,
        /// or none of the other reason codes apply.
        UnspecifiedError = 128,
        /// The PUBLISH is valid but the receiver is not willing to accept it.
        ImplementationSpecificError = 131,
        /// The PUBLISH is not authorized.
        NotAuthorized = 135,
        /// The Topic Name is not malformed, but is not accepted by this Client or Server.
        TopicNameInvalid = 144,
        /// The Packet Identifier is already in use.
        PacketIdentifierInUse = 145,
        /// An implementation or administrative imposed limit has been exceeded.
        QuotaExceeded = 151,
        /// The payload format does not match the specified Payload Format Indicator.
        PayloadFormatInvalid = 153
    }
}

prim_enum! {
    /// PUBREL / PUBCOMP reason codes
    pub enum PublishAck2Reason {
        /// Message released (PUBREL) or Packet Identifier released (PUBCOMP).
        Success = 0,
        /// The Packet Identifier is not known.
        PacketIdNotFound = 146
    }
}

impl PublishAck {
    /// Decodes a `PUBACK` or `PUBREC` body, defaulting omitted reason and properties.
    pub(crate) fn decode(src: &mut Bytes) -> Result<Self, DecodeError> {
        let packet_id = NonZeroU16::decode(src)?;

        let ack = if src.has_remaining() {
            let reason_code = src.get_u8().try_into()?;
            if src.has_remaining() {
                let (properties, reason_string) = ack_props::decode(src)?;
                ensure!(!src.has_remaining(), DecodeError::InvalidLength); // no data should be left in src
                Self {
                    packet_id,
                    reason_code,
                    properties,
                    reason_string,
                }
            } else {
                Self {
                    packet_id,
                    reason_code,
                    ..Default::default()
                }
            }
        } else {
            Self {
                packet_id,
                ..Default::default()
            }
        };

        Ok(ack)
    }

    /// Success without properties is encoded as the packet identifier only,
    /// (MQTT 5.0, 3.4.2.1, 3.5.2.1)
    fn is_short_form(&self) -> bool {
        self.reason_code == PublishAckReason::Success
            && self.properties.is_empty()
            && self.reason_string.is_none()
    }
}

impl Default for PublishAck {
    fn default() -> Self {
        Self {
            packet_id: NonZeroU16::new(1).unwrap(),
            reason_code: PublishAckReason::Success,
            properties: UserProperties::default(),
            reason_string: None,
        }
    }
}

impl PublishAck2 {
    /// Decodes a `PUBREL` or `PUBCOMP` body, defaulting omitted reason and properties.
    pub(crate) fn decode(src: &mut Bytes) -> Result<Self, DecodeError> {
        let packet_id = NonZeroU16::decode(src)?;
        let ack = if src.has_remaining() {
            let reason_code = src.get_u8().try_into()?;
            if src.has_remaining() {
                let (properties, reason_string) = ack_props::decode(src)?;
                ensure!(!src.has_remaining(), DecodeError::InvalidLength); // no data should be left in src
                Self {
                    packet_id,
                    reason_code,
                    properties,
                    reason_string,
                }
            } else {
                Self {
                    packet_id,
                    reason_code,
                    ..Default::default()
                }
            }
        } else {
            Self {
                packet_id,
                ..Default::default()
            }
        };

        Ok(ack)
    }

    /// Success without properties is encoded as the packet identifier only,
    /// (MQTT 5.0, 3.6.2.1, 3.7.2.1)
    fn is_short_form(&self) -> bool {
        self.reason_code == PublishAck2Reason::Success
            && self.properties.is_empty()
            && self.reason_string.is_none()
    }
}

impl Default for PublishAck2 {
    fn default() -> Self {
        Self {
            packet_id: NonZeroU16::new(1).unwrap(),
            reason_code: PublishAck2Reason::Success,
            properties: UserProperties::default(),
            reason_string: None,
        }
    }
}

impl encode::EncodeLtd for PublishAck {
    fn encoded_size(&self, limit: u32) -> usize {
        if self.is_short_form() {
            return SHORT_LEN as usize;
        }

        let prop_len = ack_props::encoded_size(
            &self.properties,
            &self.reason_string,
            encode::reduce_limit(limit, HEADER_LEN as usize),
        );
        HEADER_LEN as usize + prop_len
    }

    fn encode(&self, buf: &mut BytePages, size: u32) -> Result<(), EncodeError> {
        self.packet_id.get().encode(buf)?;
        if size == SHORT_LEN {
            return Ok(());
        }
        buf.put_u8(self.reason_code.into());
        ack_props::encode(
            &self.properties,
            &self.reason_string,
            buf,
            size - HEADER_LEN,
        )?;
        Ok(())
    }
}

impl encode::EncodeLtd for PublishAck2 {
    fn encoded_size(&self, limit: u32) -> usize {
        const HEADER_LEN: u32 = 2 + 1; // fixed header + packet id + reason code

        if self.is_short_form() {
            return SHORT_LEN as usize;
        }

        let prop_len = ack_props::encoded_size(
            &self.properties,
            &self.reason_string,
            encode::reduce_limit(limit, HEADER_LEN as usize),
        );
        HEADER_LEN as usize + prop_len
    }

    fn encode(&self, buf: &mut BytePages, size: u32) -> Result<(), EncodeError> {
        self.packet_id.get().encode(buf)?;
        if size == SHORT_LEN {
            return Ok(());
        }
        buf.put_u8(self.reason_code.into());
        ack_props::encode(&self.properties, &self.reason_string, buf, size - 3)?;
        Ok(())
    }
}

/// Unit tests for publish acknowledgment bodies.
#[cfg(test)]
mod tests {
    use super::*;
    use crate::v5::codec::encode::EncodeLtd;
    use test_case::test_case;

    /// STATEMENT: Publish acknowledgment decoding supports omitted defaults and populated diagnostic properties.
    ///
    /// HOW:
    /// - Decode parameterized bodies covering explicit or omitted success reasons, failure reasons, and diagnostics.
    /// - Compare every decoded field with its case expectation and check all input bytes were consumed.
    #[test_case(b"\xFF\xFF\x00\x00", 65535, PublishAckReason::Success, vec![], None; "success_empty")]
    #[test_case(b"\x00\x01", 1, PublishAckReason::Success, vec![], None; "success_no_reason")]
    #[test_case(b"\x01\x01\x00", 257, PublishAckReason::Success, vec![], None; "success_no_prop_len")]
    #[test_case(b"\x00\x01\x87", 1, PublishAckReason::NotAuthorized, vec![], None; "no_success_no_prop_len")]
    #[test_case(b"\x00\x01\x83\x00", 1, PublishAckReason::ImplementationSpecificError, vec![], None; "no_success_min")]
    #[test_case(b"\x00\xFF\x80\x0D\x26\x00\x01a\x00\x01b\x1F\x00\x03123", 255, PublishAckReason::UnspecifiedError, vec![("a", "b")], Some("123"); "all_out")]
    fn puback_decode_success(
        input: &'static [u8],
        packet_id: u16,
        reason_code: PublishAckReason,
        properties: Vec<(&'static str, &'static str)>,
        reason_string: Option<&'static str>,
    ) {
        let mut input = input.into();
        let result = PublishAck::decode(&mut input);
        assert_eq!(
            result,
            Ok(PublishAck {
                packet_id: packet_id.try_into().unwrap(),
                reason_code,
                properties: properties
                    .into_iter()
                    .map(|(k, v)| (k.into(), v.into()))
                    .collect(),
                reason_string: reason_string.map(Into::into)
            })
        );
        assert_eq!(input.len(), 0);
    }

    /// STATEMENT: Only a successful acknowledgment without properties omits its reason code and property length.
    ///
    /// HOW:
    /// - Encode both acknowledgment formats with and without an error reason, a reason string and a user property.
    /// - Compare the selected size and exact body bytes, then decode them back to the original value.
    #[test_case(true, None, vec![], b"\x00\x07", b"\x00\x07"; "success")]
    #[test_case(false, None, vec![], b"\x00\x07\x87\x00", b"\x00\x07\x92\x00"; "error")]
    #[test_case(true, Some("r"), vec![], b"\x00\x07\x00\x04\x1f\x00\x01r", b"\x00\x07\x00\x04\x1f\x00\x01r"; "reason_string")]
    #[test_case(true, None, vec![("k", "v")], b"\x00\x07\x00\x07\x26\x00\x01k\x00\x01v", b"\x00\x07\x00\x07\x26\x00\x01k\x00\x01v"; "user_property")]
    fn publish_ack_short_form(
        success: bool,
        reason_string: Option<&'static str>,
        properties: Vec<(&'static str, &'static str)>,
        receipt_body: &[u8],
        release_body: &[u8],
    ) {
        fn encode(ack: &impl EncodeLtd) -> Bytes {
            let size = ack.encoded_size(u32::MAX);
            let mut buf = BytePages::default();
            ack.encode(&mut buf, u32::try_from(size).unwrap()).unwrap();
            assert_eq!(buf.len(), size);
            buf.freeze()
        }

        let packet_id = NonZeroU16::new(7).unwrap();
        let properties: UserProperties = properties
            .into_iter()
            .map(|(k, v)| (k.into(), v.into()))
            .collect();
        let reason_string = reason_string.map(ByteString::from);

        let ack = PublishAck {
            packet_id,
            reason_code: if success {
                PublishAckReason::Success
            } else {
                PublishAckReason::NotAuthorized
            },
            properties: properties.clone(),
            reason_string: reason_string.clone(),
        };
        let mut body = encode(&ack);
        assert_eq!(&body[..], receipt_body);
        assert_eq!(PublishAck::decode(&mut body), Ok(ack));

        let ack = PublishAck2 {
            packet_id,
            reason_code: if success {
                PublishAck2Reason::Success
            } else {
                PublishAck2Reason::PacketIdNotFound
            },
            properties,
            reason_string,
        };
        let mut body = encode(&ack);
        assert_eq!(&body[..], release_body);
        assert_eq!(PublishAck2::decode(&mut body), Ok(ack));
    }

    /// STATEMENT: Publish acknowledgments reject a zero identifier and a truncated property block.
    ///
    /// HOW:
    /// - Decode parameterized bodies with a zero packet identifier or an unfulfilled property length.
    /// - Compare each result with the expected malformed-packet or invalid-length error.
    #[test_case(b"\x00\x00", DecodeError::MalformedPacket; "packet_id_zero")]
    #[test_case(b"\x00\x01\x00\x01", DecodeError::InvalidLength; "properties_promised")]
    fn puback_decode_must_fail(input: &'static [u8], error: DecodeError) {
        let mut input = input.into();
        let result = PublishAck::decode(&mut input);
        assert_eq!(result, Err(error));
    }

    /// STATEMENT: Reason-only `PUBREL` and `PUBCOMP` bodies default omitted diagnostic properties.
    ///
    /// HOW:
    /// - Decode success and packet-not-found reasons without a property-length byte.
    /// - Compare the identifier, reason, and empty diagnostics and require complete consumption.
    #[test_case(b"\x00\x07\x00", PublishAck2Reason::Success; "success")]
    #[test_case(b"\x00\x07\x92", PublishAck2Reason::PacketIdNotFound; "not_found")]
    fn puback2_decode_reason_only(input: &'static [u8], reason_code: PublishAck2Reason) {
        let mut input = Bytes::from_static(input);
        assert_eq!(
            PublishAck2::decode(&mut input),
            Ok(PublishAck2 {
                packet_id: NonZeroU16::new(7).unwrap(),
                reason_code,
                ..Default::default()
            })
        );
        assert!(input.is_empty());
    }

    /// STATEMENT: Both publish acknowledgment formats reject invalid or duplicate diagnostics and trailing data.
    ///
    /// HOW:
    /// - Decode zero identifiers, duplicate reason strings, disallowed properties, and extra bytes.
    /// - Compare both decoders' errors with the expected malformed-packet, protocol, or length error.
    #[test_case(b"\x00\x00", DecodeError::MalformedPacket; "zero_id")]
    #[test_case(b"\x00\x01\x00\x01\x7f", DecodeError::MalformedPacket; "unknown_property")]
    #[test_case(b"\x00\x01\x00\x06\x1f\x00\x00\x1f\x00\x00", DecodeError::ProtocolError; "duplicate_reason")]
    #[test_case(b"\x00\x01\x00\x00\x01", DecodeError::InvalidLength; "trailing_data")]
    fn publish_ack_diagnostics_rejected(input: &'static [u8], error: DecodeError) {
        assert_eq!(
            PublishAck::decode(&mut Bytes::from_static(input)),
            Err(error)
        );
        assert_eq!(
            PublishAck2::decode(&mut Bytes::from_static(input)),
            Err(error)
        );
    }
}
