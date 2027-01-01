use std::num::{NonZeroU16, NonZeroU32};

use ntex_bytes::{Buf, BufMut, BytePages, ByteString, Bytes};

use crate::error::{DecodeError, EncodeError};
use crate::types::{ConnectFlags, MQTT, MQTT_LEVEL_5, QoS, WILL_QOS_SHIFT};
use crate::utils::{self, Decode, Encode, Property};
use crate::v5::codec::{UserProperties, UserProperty, encode, property_type as pt};

#[derive(Debug, PartialEq, Eq, Clone)]
/// Connect packet content
pub struct Connect {
    /// Discards an existing session before starting this connection when `true`.
    pub clean_start: bool,
    /// Maximum interval between outgoing control packets, in seconds; zero disables keep-alive.
    pub keep_alive: u16,

    /// Session Expiry Interval property, in seconds.
    ///
    /// Zero means the session ends when the network connection is closed, `u32::MAX`
    /// means it does not expire.
    pub session_expiry_interval_secs: u32,
    /// Authentication Method property, the name of the authentication method in use.
    pub auth_method: Option<ByteString>,
    /// Authentication Data property, its content is defined by the authentication method.
    ///
    /// It requires `auth_method`.
    pub auth_data: Option<Bytes>,
    /// Whether optional diagnostic properties are requested, including on successful acknowledgments.
    ///
    /// When `false`, the server codec strips reason strings and user properties from
    /// applicable outgoing packets; connection acknowledgments and disconnects are exempt.
    pub request_problem_info: bool,
    /// Request Response Information property, whether the Server should return
    /// Response Information in the CONNACK.
    pub request_response_info: bool,
    /// Receive Maximum property, the number of `QoS` 1 and `QoS` 2 publications the Client
    /// is willing to process concurrently.
    ///
    /// `None` means the default of 65535.
    pub receive_max: Option<NonZeroU16>,
    /// Topic Alias Maximum property, the highest value the Client accepts as a Topic Alias.
    ///
    /// Zero means the Client does not accept any Topic Alias.
    pub topic_alias_max: u16,
    /// User Property pairs, additional diagnostic or other information.
    pub user_properties: UserProperties,
    /// Maximum Packet Size property, in bytes.
    ///
    /// `None` means no limit beyond the one imposed by the protocol.
    pub max_packet_size: Option<NonZeroU32>,

    /// Optional Will message registered with the server for this network connection.
    pub last_will: Option<LastWill>,
    /// Client identifier used by the server to associate this connection with its session.
    pub client_id: ByteString,
    /// Optional username for server authentication and authorization.
    pub username: Option<ByteString>,
    /// Optional binary password; MQTT v5 permits it without a username.
    pub password: Option<Bytes>,
}

#[derive(Debug, PartialEq, Eq, Clone)]
/// Will message registered by a connection request.
pub struct LastWill {
    /// the `QoS` level to be used when publishing the `Will Message`.
    pub qos: QoS,
    /// the Will Message is to be Retained when it is published.
    pub retain: bool,
    /// the Will Topic
    pub topic: ByteString,
    /// defines the Application Message that is to be published to the `Will Topic`
    pub message: Bytes,

    /// Will Delay Interval property, in seconds.
    ///
    /// `None` means the Will Message is published without delay.
    pub will_delay_interval_sec: Option<u32>,
    /// Correlation Data property, used by the sender of the request to identify the response.
    pub correlation_data: Option<Bytes>,
    /// Message Expiry Interval in seconds, 0 is a valid value (MQTT 5.0, 3.1.3.2.4)
    pub message_expiry_interval: Option<u32>,
    /// Content Type property, describes the content of the Will Message.
    pub content_type: Option<ByteString>,
    /// User Property pairs sent with the Will Message.
    pub user_properties: UserProperties,
    /// Payload Format Indicator property, `Some(true)` if the Will Message is UTF-8
    /// encoded character data.
    pub is_utf8_payload: Option<bool>,
    /// Response Topic property, the topic name for a response message.
    pub response_topic: Option<ByteString>,
}

impl LastWill {
    /// Counts Will property bytes, excluding the variable-length property-length prefix.
    fn properties_len(&self) -> usize {
        encode::encoded_property_size(&self.will_delay_interval_sec)
            + encode::encoded_property_size(&self.correlation_data)
            + encode::encoded_property_size(&self.message_expiry_interval)
            + encode::encoded_property_size(&self.content_type)
            + encode::encoded_property_size(&self.is_utf8_payload)
            + encode::encoded_property_size(&self.response_topic)
            + self.user_properties.encoded_size()
    }
}

impl Connect {
    #[must_use]
    /// Sets the client identifier, consuming and returning this request.
    pub fn client_id<T>(mut self, client_id: T) -> Self
    where
        ByteString: From<T>,
    {
        self.client_id = client_id.into();
        self
    }

    #[must_use]
    /// Sets the receive maximum, treating `0` as absence and the protocol default of 65,535.
    pub fn receive_max(mut self, max: u16) -> Self {
        if let Some(num) = NonZeroU16::new(max) {
            self.receive_max = Some(num);
        } else {
            self.receive_max = None;
        }
        self
    }

    /// Counts connection property bytes, omitting properties equal to their protocol defaults.
    fn properties_len(&self) -> usize {
        encode::encoded_property_size(&self.auth_method)
            + encode::encoded_property_size(&self.auth_data)
            + encode::encoded_property_size_default(&self.session_expiry_interval_secs, 0)
            + encode::encoded_property_size_default(&self.request_problem_info, true) // 3.1.2.11.7 Request Problem Information
            + encode::encoded_property_size_default(&self.request_response_info, false) // 3.1.2.11.6 Request Response Information
            + encode::encoded_property_size(&self.receive_max)
            + encode::encoded_property_size(&self.max_packet_size)
            + encode::encoded_property_size_default(&self.topic_alias_max, 0)
            + self.user_properties.encoded_size()
    }

    /// Decodes a complete `CONNECT` body, checking flags, properties, and optional payload fields.
    pub(crate) fn decode(src: &mut Bytes) -> Result<Self, DecodeError> {
        ensure!(src.remaining() >= 10, DecodeError::InvalidLength);
        let len = src.get_u16();

        ensure!(
            len == 4 && &src.as_ref()[0..4] == MQTT,
            DecodeError::InvalidProtocol
        );
        src.advance(4);

        let level = src.get_u8();
        ensure!(level == MQTT_LEVEL_5, DecodeError::UnsupportedProtocolLevel);

        let flags =
            ConnectFlags::from_bits(src.get_u8()).ok_or(DecodeError::ConnectReservedFlagSet)?;
        // Will QoS and Will Retain must be 0 if Will Flag is 0,
        // [MQTT-3.1.2-11], [MQTT-3.1.2-13] (MQTT 5.0, 3.1.2.6, 3.1.2.7)
        ensure!(
            flags.contains(ConnectFlags::WILL)
                || !flags.intersects(ConnectFlags::WILL_QOS | ConnectFlags::WILL_RETAIN),
            DecodeError::MalformedPacket
        );
        let keep_alive = src.get_u16();

        // reading properties
        let mut session_expiry_interval_secs = None;
        let mut auth_method = None;
        let mut auth_data = None;
        let mut request_problem_info = None;
        let mut request_response_info = None;
        let mut receive_max = None;
        let mut topic_alias_max = None;
        let mut user_properties = Vec::new();
        let mut max_packet_size = None;
        let prop_src = &mut utils::take_properties(src)?;
        while prop_src.has_remaining() {
            match prop_src.get_u8() {
                pt::SESS_EXPIRY_INT => session_expiry_interval_secs.read_value(prop_src)?,
                pt::AUTH_METHOD => auth_method.read_value(prop_src)?,
                pt::AUTH_DATA => auth_data.read_value(prop_src)?,
                pt::REQ_PROB_INFO => request_problem_info.read_value(prop_src)?,
                pt::REQ_RESP_INFO => request_response_info.read_value(prop_src)?,
                pt::RECEIVE_MAX => receive_max.read_value(prop_src)?,
                pt::TOPIC_ALIAS_MAX => topic_alias_max.read_value(prop_src)?,
                pt::USER => user_properties.push(UserProperty::decode(prop_src)?),
                pt::MAX_PACKET_SIZE => max_packet_size.read_value(prop_src)?,
                _ => return Err(DecodeError::MalformedPacket),
            }
        }
        // Authentication Data without Authentication Method is a Protocol Error
        // (MQTT 5.0, 3.1.2.11.10)
        ensure!(
            auth_data.is_none() || auth_method.is_some(),
            DecodeError::ProtocolError
        );
        let receive_max = utils::non_zero(receive_max, DecodeError::ProtocolError)?;

        let client_id = ByteString::decode(src)?;

        let last_will = if flags.contains(ConnectFlags::WILL) {
            Some(decode_last_will(src, flags)?)
        } else {
            None
        };

        let username = if flags.contains(ConnectFlags::USERNAME) {
            Some(ByteString::decode(src)?)
        } else {
            None
        };
        let password = if flags.contains(ConnectFlags::PASSWORD) {
            Some(Bytes::decode(src)?)
        } else {
            None
        };
        // payload contains only the fields selected by the flags, [MQTT-3.1.3-1] (MQTT 5.0, 3.1.3)
        ensure!(!src.has_remaining(), DecodeError::InvalidLength);

        Ok(Connect {
            clean_start: flags.contains(ConnectFlags::CLEAN_START),
            keep_alive,
            session_expiry_interval_secs: session_expiry_interval_secs.unwrap_or(0),
            auth_method,
            auth_data,
            receive_max,
            topic_alias_max: topic_alias_max.unwrap_or(0u16),
            request_problem_info: request_problem_info.unwrap_or(true),
            request_response_info: request_response_info.unwrap_or(false),
            user_properties,
            max_packet_size,

            client_id,
            last_will,
            username,
            password,
        })
    }
}

impl Default for Connect {
    fn default() -> Connect {
        Connect {
            clean_start: false,
            keep_alive: 0,
            session_expiry_interval_secs: 0,
            auth_method: None,
            auth_data: None,
            request_problem_info: true,
            request_response_info: false,
            receive_max: None,
            topic_alias_max: 0,
            user_properties: Vec::new(),
            max_packet_size: None,
            last_will: None,
            client_id: ByteString::default(),
            username: None,
            password: None,
        }
    }
}

/// Reads Will properties, topic, and payload using the `CONNECT` Will flags.
fn decode_last_will(src: &mut Bytes, flags: ConnectFlags) -> Result<LastWill, DecodeError> {
    let mut will_delay_interval_sec = None;
    let mut correlation_data = None;
    let mut message_expiry_interval = None;
    let mut content_type = None;
    let mut user_properties = Vec::new();
    let mut is_utf8_payload = None;
    let mut response_topic = None;
    let prop_src = &mut utils::take_properties(src)?;
    while prop_src.has_remaining() {
        match prop_src.get_u8() {
            pt::WILL_DELAY_INT => will_delay_interval_sec.read_value(prop_src)?,
            pt::CORR_DATA => correlation_data.read_value(prop_src)?,
            pt::MSG_EXPIRY_INT => message_expiry_interval.read_value(prop_src)?,
            pt::CONTENT_TYPE => content_type.read_value(prop_src)?,
            pt::UTF8_PAYLOAD => is_utf8_payload.read_value(prop_src)?,
            pt::RESP_TOPIC => response_topic.read_value(prop_src)?,
            pt::USER => user_properties.push(UserProperty::decode(prop_src)?),
            _ => return Err(DecodeError::MalformedPacket),
        }
    }

    let topic = ByteString::decode(src)?;
    let message = Bytes::decode(src)?;
    Ok(LastWill {
        // Will QoS 3 is a Malformed Packet, [MQTT-3.1.2-12] (MQTT 5.0, 3.1.2.6)
        qos: QoS::try_from((flags & ConnectFlags::WILL_QOS).bits() >> WILL_QOS_SHIFT)?,
        retain: flags.contains(ConnectFlags::WILL_RETAIN),
        topic,
        message,
        will_delay_interval_sec,
        correlation_data,
        message_expiry_interval,
        content_type,
        user_properties,
        is_utf8_payload,
        response_topic,
    })
}

impl encode::EncodeLtd for Connect {
    fn encoded_size(&self, _limit: u32) -> usize {
        let prop_len = self.properties_len();
        6 // protocol name
            + 1 // protocol level
            + 1 // connect flags
            + 2 // keep alive
            + encode::var_int_len(prop_len) as usize // properties len
            + prop_len // properties
            + self.client_id.encoded_size()
            + self.last_will.as_ref().map_or(0, |will| { // will message content
                let prop_len = will.properties_len();
                encode::var_int_len(prop_len) as usize + prop_len + will.topic.encoded_size() + will.message.encoded_size()
            })
            + self.username.as_ref().map_or(0, Encode::encoded_size)
            + self.password.as_ref().map_or(0, Encode::encoded_size)
    }

    fn encode(&self, buf: &mut BytePages, _size: u32) -> Result<(), EncodeError> {
        b"MQTT".as_ref().encode(buf)?;

        let mut flags = ConnectFlags::empty();

        if self.username.is_some() {
            flags |= ConnectFlags::USERNAME;
        }
        if self.password.is_some() {
            flags |= ConnectFlags::PASSWORD;
        }

        if let Some(will) = self.last_will.as_ref() {
            flags |= ConnectFlags::WILL;

            if will.retain {
                flags |= ConnectFlags::WILL_RETAIN;
            }

            flags |= ConnectFlags::from_bits_truncate(u8::from(will.qos) << WILL_QOS_SHIFT);
        }

        if self.clean_start {
            flags |= ConnectFlags::CLEAN_START;
        }

        buf.put_slice(&[MQTT_LEVEL_5, flags.bits()]);

        self.keep_alive.encode(buf)?;

        let prop_len = self.properties_len();
        utils::write_variable_length(prop_len as u32, buf); // safe: whole message size is vetted via max size check in codec

        encode::encode_property_default(
            &self.session_expiry_interval_secs,
            0,
            pt::SESS_EXPIRY_INT,
            buf,
        )?;
        encode::encode_property(&self.auth_method, pt::AUTH_METHOD, buf)?;
        encode::encode_property(&self.auth_data, pt::AUTH_DATA, buf)?;
        encode::encode_property_default(&self.request_problem_info, true, pt::REQ_PROB_INFO, buf)?; // 3.1.2.11.7 Request Problem Information
        encode::encode_property_default(
            &self.request_response_info,
            false,
            pt::REQ_RESP_INFO,
            buf,
        )?; // 3.1.2.11.6 Request Response Information
        encode::encode_property(&self.receive_max, pt::RECEIVE_MAX, buf)?;
        encode::encode_property(&self.max_packet_size, pt::MAX_PACKET_SIZE, buf)?;
        encode::encode_property_default(&self.topic_alias_max, 0, pt::TOPIC_ALIAS_MAX, buf)?;
        self.user_properties.encode(buf)?;

        self.client_id.encode(buf)?;

        if let Some(will) = self.last_will.as_ref() {
            let prop_len = will.properties_len();
            utils::write_variable_length(prop_len as u32, buf); // safe: whole message size is checked for max already

            encode::encode_property(&will.will_delay_interval_sec, pt::WILL_DELAY_INT, buf)?;
            encode::encode_property(&will.is_utf8_payload, pt::UTF8_PAYLOAD, buf)?;
            encode::encode_property(&will.message_expiry_interval, pt::MSG_EXPIRY_INT, buf)?;
            encode::encode_property(&will.content_type, pt::CONTENT_TYPE, buf)?;
            encode::encode_property(&will.response_topic, pt::RESP_TOPIC, buf)?;
            encode::encode_property(&will.correlation_data, pt::CORR_DATA, buf)?;
            will.user_properties.encode(buf)?;
            will.topic.encode(buf)?;
            will.message.encode(buf)?;
        }
        if let Some(s) = self.username.as_ref() {
            s.encode(buf)?;
        }
        if let Some(pwd) = self.password.as_ref() {
            pwd.encode(buf)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use test_case::test_case;

    /// STATEMENT: Connection and Will properties reject identifiers belonging to other packet types and duplicate singleton fields.
    ///
    /// HOW:
    /// - Insert each disallowed, duplicate, or invalid-valued property block into a `CONNECT` or its Will.
    /// - Append otherwise valid client and Will fields and compare the decoding error.
    #[test_case(false, b"\x03\x00\x00", DecodeError::MalformedPacket; "connect_content_type")]
    #[test_case(false, b"\x11\x00\x00\x00\x01\x11\x00\x00\x00\x02", DecodeError::ProtocolError; "duplicate_expiry")]
    #[test_case(false, b"\x17\x01\x17\x00", DecodeError::ProtocolError; "duplicate_problem_info")]
    #[test_case(false, b"\x17\x02", DecodeError::ProtocolError; "invalid_problem_info")]
    #[test_case(false, b"\x19\x02", DecodeError::ProtocolError; "invalid_response_info")]
    #[test_case(false, b"\x21\x00\x00", DecodeError::ProtocolError; "zero_receive_max")]
    #[test_case(true, b"\x21\x00\x01", DecodeError::MalformedPacket; "will_receive_max")]
    #[test_case(true, b"\x18\x00\x00\x00\x01\x18\x00\x00\x00\x02", DecodeError::ProtocolError; "duplicate_will_delay")]
    #[test_case(true, b"\x01\x02", DecodeError::ProtocolError; "invalid_will_format")]
    fn test_malformed_connection_properties(
        will: bool,
        properties: &'static [u8],
        error: DecodeError,
    ) {
        let mut input = Vec::from(&b"\x00\x04MQTT\x05"[..]);
        input.extend_from_slice(&[if will { 0x04 } else { 0x00 }, 0, 0]);
        if will {
            input.extend_from_slice(b"\x00\x00\x01c");
        }
        input.push(properties.len() as u8);
        input.extend_from_slice(properties);
        if will {
            input.extend_from_slice(b"\x00\x01t\x00\x01p");
        } else {
            input.extend_from_slice(b"\x00\x01c");
        }
        assert_eq!(Connect::decode(&mut Bytes::from(input)), Err(error));
    }
}
