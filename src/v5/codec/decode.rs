use ntex_bytes::{Buf, ByteString, Bytes};

use super::{UserProperty, packet, packet::Packet};
use crate::{error::DecodeError, types::packet_type, utils::Decode};

/// Decodes a complete non-publish body selected by the fixed-header byte.
pub(super) fn decode_packet(mut src: Bytes, first_byte: u8) -> Result<Packet, DecodeError> {
    match first_byte {
        packet_type::PUBACK => Ok(Packet::PublishAck(packet::PublishAck::decode(&mut src)?)),
        // PINGREQ and PINGRESP have no variable header and no payload
        // (MQTT 5.0, 3.12.2 - 3.13.3)
        packet_type::PINGREQ | packet_type::PINGRESP if src.has_remaining() => {
            Err(DecodeError::InvalidLength)
        }
        packet_type::PINGREQ => Ok(Packet::PingRequest),
        packet_type::PINGRESP => Ok(Packet::PingResponse),
        packet_type::SUBSCRIBE => Ok(Packet::Subscribe(packet::Subscribe::decode(&mut src)?)),
        packet_type::SUBACK => Ok(Packet::SubscribeAck(packet::SubscribeAck::decode(
            &mut src,
        )?)),
        packet_type::UNSUBSCRIBE => Ok(Packet::Unsubscribe(packet::Unsubscribe::decode(&mut src)?)),
        packet_type::UNSUBACK => Ok(Packet::UnsubscribeAck(packet::UnsubscribeAck::decode(
            &mut src,
        )?)),
        packet_type::CONNECT => Ok(Packet::Connect(Box::new(packet::Connect::decode(
            &mut src,
        )?))),
        packet_type::CONNACK => Ok(Packet::ConnectAck(Box::new(packet::ConnectAck::decode(
            &mut src,
        )?))),
        packet_type::DISCONNECT => Ok(Packet::from(packet::Disconnect::decode(&mut src)?)),
        packet_type::AUTH => Ok(Packet::from(packet::Auth::decode(&mut src)?)),
        packet_type::PUBREC => Ok(Packet::PublishReceived(packet::PublishAck::decode(
            &mut src,
        )?)),
        packet_type::PUBREL => Ok(Packet::PublishRelease(packet::PublishAck2::decode(
            &mut src,
        )?)),
        packet_type::PUBCOMP => Ok(Packet::PublishComplete(packet::PublishAck2::decode(
            &mut src,
        )?)),
        _ => Err(DecodeError::UnsupportedPacketType),
    }
}

impl Decode for UserProperty {
    fn decode(src: &mut Bytes) -> Result<Self, DecodeError> {
        let key = ByteString::decode(src)?;
        let val = ByteString::decode(src)?;
        Ok((key, val))
    }
}

/// Unit tests for wire decoding and malformed input.
#[cfg(test)]
mod tests {
    use ntex_bytes::{BytePages, BytesMut};
    use std::num::{NonZeroU16, NonZeroU32};

    use super::*;
    use crate::utils::decode_variable_length_v5;
    use crate::v5::codec::*;

    /// Builds a nonzero packet identifier for fixed valid test fixtures.
    fn packet_id(v: u16) -> NonZeroU16 {
        NonZeroU16::new(v).unwrap()
    }

    /// Compares a complete wire packet with expected contents, encoding the expectation for failure diagnostics.
    fn assert_decode_packet<B: AsRef<[u8]>>(bytes: B, res: &Packet) {
        let bytes = bytes.as_ref();
        let fixed = bytes[0];
        let (len, consumed) = decode_variable_length_v5(&bytes[1..]).unwrap().unwrap();
        let cur = Bytes::copy_from_slice(&bytes[consumed + 1..]);
        assert_eq!(cur.len(), len as usize, "invalid length in {bytes:X?}");
        let mut tmp = BytePages::default();
        ntex_codec::Encoder::encode(
            &crate::v5::codec::Codec::new(),
            Encoded::Packet(res.clone()),
            &mut tmp,
        )
        .unwrap();
        let decoded = decode_packet(cur, fixed);
        let res = Ok(res);
        assert!(
            decoded.as_ref() == res,
            "decoded packet does not match expectations.\nexpected: {res:?}\nactual: {decoded:?}\nencoding output for expected: {:X?}",
            tmp.freeze().as_ref()
        );
    }

    /// Compares decoded publish metadata with expectations, encoding the supplied payload for diagnostics.
    fn assert_decode_publish<B: AsRef<[u8]>>(bytes: B, res: &Publish, pl: &Bytes) {
        let mut tmp = BytePages::default();
        ntex_codec::Encoder::encode(
            &crate::v5::codec::Codec::new(),
            Encoded::Publish(res.clone(), Some(pl.clone())),
            &mut tmp,
        )
        .unwrap();

        let mut bytes = BytesMut::copy_from_slice(bytes.as_ref());
        let codec = crate::v5::codec::Codec::new();
        let decoded = ntex_codec::Decoder::decode(&codec, &mut bytes)
            .unwrap()
            .unwrap();
        let (pkt, _) = match decoded {
            Decoded::Publish(ref pkt, ref body, _, _) => (pkt.clone(), body.clone()),
            _ => panic!(),
        };

        assert!(
            *pkt == *res,
            "decoded packet does not match expectations.\nexpected: {res:?}\nactual: {decoded:?}\nencoding output for expected: {:X?}",
            tmp.freeze().as_ref()
        );
    }

    /// STATEMENT: Connection flags reject inconsistent Will settings while allowing password-only credentials.
    ///
    /// HOW:
    /// - Decode missing-Will flag combinations and reserved Will quality-of-service bits, expecting malformed packets.
    /// - Decode a password-only connection and check the username is absent and password present.
    #[test]
    fn test_decode_connect_flags() {
        // will qos/retain without will flag
        for flags in *b"\x08\x10\x18\x20" {
            let mut buf = b"\x00\x04MQTT\x05\x00\x00\x3C\x00\x00\x0512345".to_vec();
            buf[7] = flags;
            assert_eq!(
                Connect::decode(&mut Bytes::from(buf)),
                Err(DecodeError::MalformedPacket),
                "flags: {flags:#x}"
            );
        }
        // will qos 3
        assert_eq!(
            Connect::decode(&mut Bytes::from_static(
                b"\x00\x04MQTT\x05\x1C\x00\x3C\x00\x00\x0512345\x00\x00\x05topic\x00\x07message"
            )),
            Err(DecodeError::MalformedPacket),
        );
        // password without user name is allowed, MQTT 5.0, 3.1.2.9
        assert!(matches!(
            Connect::decode(&mut Bytes::from_static(
                b"\x00\x04MQTT\x05\x40\x00\x3C\x00\x00\x0512345\x00\x04pass"
            )),
            Ok(Connect {
                username: None,
                password: Some(_),
                ..
            })
        ));
    }

    /// STATEMENT: Connection decoding recovers credentials and Will metadata and rejects invalid protocol headers.
    ///
    /// HOW:
    /// - Compare decoded connections with expected fields, including a quality-of-service-two Will.
    /// - Check invalid protocol names, levels, and reserved flags, then decode a refusal acknowledgment and short disconnect.
    #[test]
    fn test_decode_connect_packets() {
        assert_eq!(
            Connect::decode(&mut Bytes::from_static(
                b"\x00\x04MQTT\x05\xC0\x00\x3C\x00\x00\x0512345\x00\x04user\x00\x04pass"
            )),
            Ok(Connect {
                clean_start: false,
                keep_alive: 60,
                client_id: ByteString::from_static("12345"),
                last_will: None,
                username: Some(ByteString::from_static("user")),
                password: Some(Bytes::from_static(&b"pass"[..])),
                session_expiry_interval_secs: 0,
                auth_method: None,
                auth_data: None,
                request_problem_info: true,
                request_response_info: false,
                receive_max: None,
                topic_alias_max: 0,
                user_properties: Vec::new(),
                max_packet_size: None,
            })
        );

        assert_eq!(
            Connect::decode(&mut Bytes::from_static(
                b"\x00\x04MQTT\x05\x14\x00\x3C\x00\x00\x0512345\x00\x00\x05topic\x00\x07message"
            )),
            Ok(Connect {
                clean_start: false,
                keep_alive: 60,
                client_id: ByteString::from_static("12345"),
                last_will: Some(LastWill {
                    qos: QoS::ExactlyOnce,
                    retain: false,
                    topic: ByteString::from_static("topic"),
                    message: Bytes::from_static(&b"message"[..]),
                    will_delay_interval_sec: None,
                    correlation_data: None,
                    message_expiry_interval: None,
                    content_type: None,
                    user_properties: Vec::new(),
                    is_utf8_payload: None,
                    response_topic: None,
                }),
                username: None,
                password: None,
                session_expiry_interval_secs: 0,
                auth_method: None,
                auth_data: None,
                request_problem_info: true,
                request_response_info: false,
                receive_max: None,
                topic_alias_max: 0,
                user_properties: Vec::new(),
                max_packet_size: None,
            })
        );

        assert_eq!(
            Connect::decode(&mut Bytes::from_static(b"\x00\x02MQ00000000000000000000")),
            Err(DecodeError::InvalidProtocol),
        );
        assert_eq!(
            Connect::decode(&mut Bytes::from_static(b"\x00\x04MQAA00000000000000000000")),
            Err(DecodeError::InvalidProtocol),
        );
        assert_eq!(
            Connect::decode(&mut Bytes::from_static(
                b"\x00\x04MQTT\x0300000000000000000000"
            )),
            Err(DecodeError::UnsupportedProtocolLevel),
        );
        assert_eq!(
            Connect::decode(&mut Bytes::from_static(
                b"\x00\x04MQTT\x05\xff00000000000000000000"
            )),
            Err(DecodeError::ConnectReservedFlagSet)
        );

        assert_eq!(
            ConnectAck::decode(&mut Bytes::from_static(b"\x00\x86\x00")),
            Ok(ConnectAck {
                session_present: false,
                reason_code: ConnectAckReason::BadUserNameOrPassword,
                ..ConnectAck::default()
            })
        );

        assert_eq!(
            ConnectAck::decode(&mut Bytes::from_static(b"\x03\x86\x00")),
            Err(DecodeError::ConnAckReservedFlagSet)
        );

        assert_decode_packet(
            b"\x20\x03\x00\x86\x00",
            &Packet::ConnectAck(Box::new(ConnectAck {
                session_present: false,
                reason_code: ConnectAckReason::BadUserNameOrPassword,
                ..ConnectAck::default()
            })),
        );

        assert_decode_packet([0b1110_0000, 0], &Packet::Disconnect(Box::default()));
    }

    /// STATEMENT: Only successful connection acknowledgments may carry the session-present flag.
    ///
    /// HOW:
    /// - Decode a successful acknowledgment with the flag and compare its fields.
    /// - Decode several failure reason codes with the same flag and expect malformed-packet errors.
    #[test]
    fn test_decode_connect_ack_session_present() {
        assert_eq!(
            ConnectAck::decode(&mut Bytes::from_static(b"\x01\x00\x00")),
            Ok(ConnectAck {
                session_present: true,
                reason_code: ConnectAckReason::Success,
                ..ConnectAck::default()
            })
        );
        // Session Present must be 0 with a non-zero Reason Code, [MQTT-3.2.2-6]
        for code in [0x80u8, 0x86, 0x9F] {
            assert_eq!(
                ConnectAck::decode(&mut Bytes::from(vec![1, code, 0])),
                Err(DecodeError::MalformedPacket)
            );
        }
    }

    /// Builds baseline publish metadata for fixtures that override the relevant fields.
    fn default_test_publish() -> Publish {
        Publish {
            dup: false,
            retain: false,
            qos: QoS::AtMostOnce,
            topic: ByteString::default(),
            packet_id: Some(packet_id(1)),
            payload_size: 0,
            properties: PublishProperties::default(),
        }
    }

    /// STATEMENT: MQTT string decoding rejects null characters in topics and user-property keys.
    ///
    /// HOW:
    /// - Decode publishes containing a null in the topic or property key and expect malformed packets.
    /// - Check that a non-null key with an empty property value is accepted.
    #[test]
    fn test_decode_null_char() {
        // topic
        assert_eq!(
            Publish::decode(&mut Bytes::from_static(b"\x00\x03a\x00b\x00data"), 0x30, 4),
            Err(DecodeError::MalformedPacket)
        );
        // user property
        assert_eq!(
            Publish::decode(
                &mut Bytes::from_static(b"\x00\x03a/b\x06\x26\x00\x01\x00\x00\x00data"),
                0x30,
                4
            ),
            Err(DecodeError::MalformedPacket)
        );
        assert!(
            Publish::decode(
                &mut Bytes::from_static(b"\x00\x03a/b\x06\x26\x00\x01k\x00\x00data"),
                0x30,
                4
            )
            .is_ok()
        );
    }

    /// STATEMENT: An empty publish topic is accepted only when a topic alias is present.
    ///
    /// HOW:
    /// - Decode empty-topic publishes without an alias at two quality-of-service levels and expect `ProtocolError`.
    /// - Decode an aliased example and compare the full publish metadata with the expected alias and payload size.
    #[test]
    fn test_decode_publish_empty_topic() {
        // no topic alias
        assert_eq!(
            Publish::decode(&mut Bytes::from_static(b"\x00\x00\x00data"), 0x30, 4),
            Err(DecodeError::ProtocolError)
        );
        assert_eq!(
            Publish::decode(
                &mut Bytes::from_static(b"\x00\x00\x00\x01\x00data"),
                0x32,
                4
            ),
            Err(DecodeError::ProtocolError)
        );
        // topic alias
        assert_eq!(
            Publish::decode(
                &mut Bytes::from_static(b"\x00\x00\x03\x23\x00\x01data"),
                0x30,
                4
            ),
            Ok(Publish {
                topic: ByteString::new(),
                packet_id: None,
                payload_size: 4,
                properties: PublishProperties {
                    topic_alias: NonZeroU16::new(1),
                    ..PublishProperties::default()
                },
                ..default_test_publish()
            })
        );
    }

    /// STATEMENT: The duplicate-delivery flag is invalid at quality-of-service zero.
    ///
    /// HOW:
    /// - Decode the invalid header directly and through `Codec`, expecting malformed-packet errors.
    /// - Decode an identified quality-of-service-one publish and check its duplicate-delivery flag is retained.
    #[test]
    fn test_decode_publish_dup_qos0() {
        // DUP flag must be 0 for QoS 0 messages, [MQTT-3.3.1-2]
        assert_eq!(
            Publish::decode(&mut Bytes::from_static(b"\x00\x01t\x00data"), 0x38, 4),
            Err(DecodeError::MalformedPacket)
        );
        let codec = crate::v5::codec::Codec::new();
        let mut buf = BytesMut::from(&b"\x38\x08\x00\x01t\x00data"[..]);
        assert!(matches!(
            ntex_codec::Decoder::decode(&codec, &mut buf),
            Err(DecodeError::MalformedPacket)
        ));
        assert!(
            Publish::decode(
                &mut Bytes::from_static(b"\x00\x01t\x00\x01\x00data"),
                0x3a,
                4
            )
            .is_ok_and(|p| p.dup)
        );
    }

    /// STATEMENT: Publish decoding recovers header flags and identifiers across publish handshake packets.
    ///
    /// HOW:
    /// - Decode quality-of-service-zero and quality-of-service-two examples and compare publish metadata.
    /// - Decode short success forms of all four publish acknowledgment packet types and compare their identifiers and defaults.
    #[test]
    fn test_decode_publish_packets() {
        //assert_eq!(
        //    decode_publish_packet(b"\x00\x05topic\x12\x34"),
        //    Done(&b""[..], ("topic".to_owned(), 0x1234))
        //);

        assert_decode_publish(
            b"\x3d\x0E\x00\x05topic\x43\x21\x00data",
            &Publish {
                dup: true,
                retain: true,
                qos: QoS::ExactlyOnce,
                topic: ByteString::from_static("topic"),
                packet_id: Some(packet_id(0x4321)),
                payload_size: 4,
                ..default_test_publish()
            },
            &Bytes::from_static(b"data"),
        );
        assert_decode_publish(
            b"\x30\x0C\x00\x05topic\x00data",
            &Publish {
                dup: false,
                retain: false,
                qos: QoS::AtMostOnce,
                topic: ByteString::from_static("topic"),
                packet_id: None,
                payload_size: 4,
                ..default_test_publish()
            },
            &Bytes::from_static(b"data"),
        );

        assert_decode_packet(
            b"\x40\x02\x43\x21",
            &Packet::PublishAck(PublishAck {
                packet_id: packet_id(0x4321),
                reason_code: PublishAckReason::Success,
                properties: UserProperties::default(),
                reason_string: None,
            }),
        );
        assert_decode_packet(
            b"\x50\x02\x43\x21",
            &Packet::PublishReceived(PublishAck {
                packet_id: packet_id(0x4321),
                reason_code: PublishAckReason::Success,
                properties: UserProperties::default(),
                reason_string: None,
            }),
        );
        assert_decode_packet(
            b"\x62\x02\x43\x21",
            &Packet::PublishRelease(PublishAck2 {
                packet_id: packet_id(0x4321),
                reason_code: PublishAck2Reason::Success,
                properties: UserProperties::default(),
                reason_string: None,
            }),
        );
        assert_decode_packet(
            b"\x70\x02\x43\x21",
            &Packet::PublishComplete(PublishAck2 {
                packet_id: packet_id(0x4321),
                reason_code: PublishAck2Reason::Success,
                properties: UserProperties::default(),
                reason_string: None,
            }),
        );
    }

    /// STATEMENT: Subscribe and unsubscribe packets require at least one topic filter.
    ///
    /// HOW:
    /// - Decode bodies containing only a packet identifier and an empty property block.
    /// - Check both packet types return `ProtocolError`.
    #[test]
    fn test_decode_empty_subscribe_packets() {
        assert_eq!(
            decode_packet(Bytes::from_static(b"\x12\x34\x00"), packet_type::SUBSCRIBE),
            Err(DecodeError::ProtocolError)
        );
        assert_eq!(
            decode_packet(
                Bytes::from_static(b"\x12\x34\x00"),
                packet_type::UNSUBSCRIBE
            ),
            Err(DecodeError::ProtocolError)
        );
    }

    /// STATEMENT: Subscription options preserve permitted bits and reject reserved bits and values.
    ///
    /// HOW:
    /// - Decode a filter with all supported option fields and compare the resulting `SubscriptionOptions`.
    /// - Set each reserved high bit in turn and check malformed-packet errors.
    /// - Set the quality of service and retain handling to three and check protocol errors.
    #[test]
    fn test_decode_subscribe_options() {
        // all non-reserved subscription options bits
        let Packet::Subscribe(sub) =
            decode_packet(Bytes::from_static(b"\x12\x34\x00\x00\x04test\x2e"), 0x82).unwrap()
        else {
            panic!()
        };
        assert_eq!(
            sub.topic_filters[0].1,
            SubscriptionOptions {
                qos: QoS::ExactlyOnce,
                no_local: true,
                retain_as_published: true,
                retain_handling: RetainHandling::NoAtSubscribe,
            }
        );

        // reserved bits of subscription options are set
        for opts in [0b0100_0001, 0b1000_0001] {
            let mut src = BytesMut::from(&b"\x12\x34\x00\x00\x04test"[..]);
            src.extend_from_slice(&[opts]);
            assert_eq!(
                decode_packet(src.freeze(), 0x82),
                Err(DecodeError::MalformedPacket)
            );
        }

        // QoS 3 and Retain Handling 3 are not allowed
        for opts in [0b0000_0011, 0b0011_0000] {
            let mut src = BytesMut::from(&b"\x12\x34\x00\x00\x04test"[..]);
            src.extend_from_slice(&[opts]);
            assert_eq!(
                decode_packet(src.freeze(), 0x82),
                Err(DecodeError::ProtocolError)
            );
        }
    }

    /// STATEMENT: Subscription packet decoding preserves filters, identifiers, and acknowledgment statuses.
    ///
    /// HOW:
    /// - Decode subscribe examples with and without a subscription identifier and compare complete packets.
    /// - Decode subscription acknowledgments and unsubscribe packets, including an empty unsubscribe status list.
    #[test]
    fn test_decode_subscribe_packets() {
        let p = Packet::Subscribe(Subscribe {
            packet_id: packet_id(0x1234),
            topic_filters: vec![
                (
                    ByteString::from_static("test"),
                    SubscriptionOptions {
                        qos: QoS::AtLeastOnce,
                        no_local: false,
                        retain_as_published: false,
                        retain_handling: RetainHandling::AtSubscribe,
                    },
                ),
                (
                    ByteString::from_static("filter"),
                    SubscriptionOptions {
                        qos: QoS::ExactlyOnce,
                        no_local: false,
                        retain_as_published: false,
                        retain_handling: RetainHandling::AtSubscribe,
                    },
                ),
            ],
            id: None,
            user_properties: Vec::new(),
        });

        assert_decode_packet(
            b"\x82\x13\x12\x34\x00\x00\x04test\x01\x00\x06filter\x02",
            &p,
        );

        let p = Packet::Subscribe(Subscribe {
            packet_id: packet_id(0x1234),
            topic_filters: vec![
                (
                    ByteString::from_static("test"),
                    SubscriptionOptions {
                        qos: QoS::AtLeastOnce,
                        no_local: false,
                        retain_as_published: false,
                        retain_handling: RetainHandling::AtSubscribe,
                    },
                ),
                (
                    ByteString::from_static("filter"),
                    SubscriptionOptions {
                        qos: QoS::ExactlyOnce,
                        no_local: false,
                        retain_as_published: false,
                        retain_handling: RetainHandling::AtSubscribe,
                    },
                ),
            ],
            id: Some(NonZeroU32::new(1).unwrap()),
            user_properties: Vec::new(),
        });

        assert_decode_packet(
            b"\x82\x15\x12\x34\x02\x0b\x01\x00\x04test\x01\x00\x06filter\x02",
            &p,
        );

        let p = Packet::SubscribeAck(SubscribeAck {
            packet_id: packet_id(0x1234),
            status: vec![
                SubscribeAckReason::GrantedQos1,
                SubscribeAckReason::UnspecifiedError,
                SubscribeAckReason::GrantedQos2,
            ],
            properties: UserProperties::default(),
            reason_string: None,
        });

        assert_decode_packet(b"\x90\x06\x12\x34\x00\x01\x80\x02", &p);

        let p = Packet::Unsubscribe(Unsubscribe {
            packet_id: packet_id(0x1234),
            topic_filters: vec![
                ByteString::from_static("test"),
                ByteString::from_static("filter"),
            ],
            user_properties: UserProperties::default(),
        });

        assert_eq!(
            Packet::Unsubscribe(
                Unsubscribe::decode(&mut Bytes::from_static(
                    b"\x12\x34\x00\x00\x04test\x00\x06filter"
                ))
                .unwrap()
            ),
            p.clone()
        );
        assert_decode_packet(b"\xa2\x11\x12\x34\x00\x00\x04test\x00\x06filter", &p);

        assert_decode_packet(
            b"\xb0\x03\x43\x21\x00",
            &Packet::UnsubscribeAck(UnsubscribeAck {
                packet_id: packet_id(0x4321),
                properties: UserProperties::default(),
                reason_string: None,
                status: vec![],
            }),
        );
    }

    /// STATEMENT: Connection requests and ping packets reject bytes beyond their permitted bodies.
    ///
    /// HOW:
    /// - Decode a connection with an extra payload byte and pings with nonempty bodies.
    /// - Check each returns `InvalidLength`.
    #[test]
    fn test_decode_trailing_bytes() {
        let cases: [(u8, &[u8]); 3] = [
            (
                packet_type::CONNECT,
                b"\x00\x04MQTT\x05\x02\x00\x3C\x00\x00\x0512345\x00",
            ),
            (packet_type::PINGREQ, b"\x00"),
            (packet_type::PINGRESP, b"\x00"),
        ];
        for (first_byte, src) in cases {
            assert_eq!(
                decode_packet(Bytes::copy_from_slice(src), first_byte),
                Err(DecodeError::InvalidLength),
                "packet type: {first_byte:#x}"
            );
        }
    }

    /// STATEMENT: Zero-length ping packets decode to their request and response variants.
    ///
    /// HOW:
    /// - Decode the two fixed-header wire forms.
    /// - Compare each result with `Packet::PingRequest` or `Packet::PingResponse`.
    #[test]
    fn test_decode_ping_packets() {
        assert_decode_packet(b"\xc0\x00", &Packet::PingRequest);
        assert_decode_packet(b"\xd0\x00", &Packet::PingResponse);
    }

    /// STATEMENT: All tested variable-byte integer positions reject non-minimal encodings.
    ///
    /// HOW:
    /// - Pair minimal and padded encodings of remaining length, property lengths, and subscription identifiers.
    /// - Check minimal packets decode and padded packets return `InvalidLength`, including publish-header size probing.
    #[test]
    fn test_decode_non_minimal_varint() {
        // variable byte integers must use the minimum number of bytes [MQTT-1.5.5-1]
        let decode = |b: &'static [u8]| {
            let codec = crate::v5::codec::Codec::new();
            ntex_codec::Decoder::decode(&codec, &mut BytesMut::from(b))
        };
        let cases: [(&[u8], &[u8]); 5] = [
            // remaining length
            (b"\xc0\x00", b"\xc0\x80\x00"),
            // properties length
            (b"\xe0\x02\x00\x00", b"\xe0\x03\x00\x80\x00"),
            // publish properties length
            (b"\x30\x04\x00\x01a\x00", b"\x30\x05\x00\x01a\x80\x00"),
            // publish subscription identifier
            (
                b"\x30\x06\x00\x01a\x02\x0b\x01",
                b"\x30\x07\x00\x01a\x03\x0b\x81\x00",
            ),
            // subscribe subscription identifier
            (
                b"\x82\x09\x00\x01\x02\x0b\x01\x00\x01a\x00",
                b"\x82\x0a\x00\x01\x03\x0b\x81\x00\x00\x01a\x00",
            ),
        ];
        for (minimal, non_minimal) in cases {
            assert!(
                matches!(decode(minimal), Ok(Some(_))),
                "{minimal:?}: {:?}",
                decode(minimal)
            );
            assert!(
                matches!(decode(non_minimal), Err(DecodeError::InvalidLength)),
                "{non_minimal:?}: {:?}",
                decode(non_minimal)
            );
        }
        // publish properties length while the payload is incomplete
        assert_eq!(
            Publish::packet_header_size(&BytesMut::from(&b"\x00\x01a\x80\x00"[..]), 0),
            Err(DecodeError::InvalidLength)
        );
    }

    /// STATEMENT: Control-packet dispatch propagates invalid acknowledgment reason codes.
    ///
    /// HOW:
    /// - Decode each publish and subscription acknowledgment with an undefined reason byte.
    /// - Check every dispatch path returns `MalformedPacket` rather than a packet.
    #[test]
    fn test_invalid_ack_reason_codes() {
        for (first, body) in [
            (packet_type::PUBACK, &b"\x00\x01\xff"[..]),
            (packet_type::PUBREC, &b"\x00\x01\xff"[..]),
            (packet_type::PUBREL, &b"\x00\x01\xff"[..]),
            (packet_type::PUBCOMP, &b"\x00\x01\xff"[..]),
            (packet_type::SUBACK, &b"\x00\x01\x00\xff"[..]),
            (packet_type::UNSUBACK, &b"\x00\x01\x00\xff"[..]),
        ] {
            assert_eq!(
                decode_packet(Bytes::from_static(body), first),
                Err(DecodeError::MalformedPacket),
                "header: {first:#x}"
            );
        }
    }

    /// STATEMENT: Unsupported control types and incorrect reserved header flags are rejected.
    ///
    /// HOW:
    /// - Decode the reserved packet type and headers with invalid low bits for each control type.
    /// - Require `UnsupportedPacketType` even when the remaining length is zero.
    #[test]
    fn test_invalid_control_headers() {
        use ntex_codec::Decoder;

        for first in [
            0x00, 0x11, 0x21, 0x41, 0x51, 0x60, 0x71, 0x80, 0x91, 0xa0, 0xb1, 0xc1, 0xd1, 0xe1,
            0xf1,
        ] {
            let mut input = BytesMut::from(&[first, 0][..]);
            assert_eq!(
                Codec::new().decode(&mut input),
                Err(DecodeError::UnsupportedPacketType),
                "header: {first:#x}"
            );
        }
    }
}
