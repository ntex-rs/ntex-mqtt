use std::{io::Cursor, num::NonZeroU16, num::NonZeroU32};

use ntex_bytes::{Buf, BufMut, BytePages, ByteString, Bytes};

use crate::error::{DecodeError, EncodeError};

/// Return the supplied error when a codec validation condition fails.
macro_rules! ensure {
    ($cond:expr, $e:expr) => {
        if !($cond) {
            return Err($e);
        }
    };
    ($cond:expr, $fmt:expr, $($arg:tt)+) => {
        if !($cond) {
            return Err($fmt, $($arg)+);
        }
    };
}

/// Define a byte-valued protocol enum with checked decoding and byte conversion.
macro_rules! prim_enum {
    (
        $( #[$enum_attr:meta] )*
        pub enum $name:ident {
            $(
                $( #[$enum_item_attr:meta] )*
                $var:ident=$val:expr
            ),+
        }) => {
        $( #[$enum_attr] )*
        #[repr(u8)]
        #[derive(Debug, Eq, PartialEq, Copy, Clone)]
        pub enum $name {
            $(
                $( #[$enum_item_attr] )*
                $var = $val
            ),+
        }
        impl std::convert::TryFrom<u8> for $name {
            type Error = $crate::error::DecodeError;
            fn try_from(v: u8) -> Result<Self, Self::Error> {
                match v {
                    $($val => Ok($name::$var)),+
                    ,_ => Err($crate::error::DecodeError::MalformedPacket)
                }
            }
        }
        impl From<$name> for u8 {
            fn from(v: $name) -> Self {
                unsafe { ::std::mem::transmute(v) }
            }
        }
    };
}

/// Decode a wire-format field while advancing the input buffer.
pub(crate) trait Decode: Sized {
    /// Consume one field, rejecting missing bytes or invalid values.
    fn decode(src: &mut Bytes) -> Result<Self, DecodeError>;
}

/// Decode a property value into its destination field.
pub(super) trait Property {
    /// Consume the property value, rejecting invalid or forbidden duplicate values.
    fn read_value(&mut self, src: &mut Bytes) -> Result<(), DecodeError>;
}

impl<T: Decode> Property for Option<T> {
    fn read_value(&mut self, src: &mut Bytes) -> Result<(), DecodeError> {
        ensure!(self.is_none(), DecodeError::ProtocolError); // property is set twice while not allowed
        *self = Some(T::decode(src)?);
        Ok(())
    }
}

impl Decode for bool {
    fn decode(src: &mut Bytes) -> Result<Self, DecodeError> {
        ensure!(src.has_remaining(), DecodeError::InvalidLength); // expected more data within the field
        let v = src.get_u8();
        ensure!(v <= 0x1, DecodeError::ProtocolError); // value is invalid
        Ok(v == 0x1)
    }
}

impl Decode for u16 {
    fn decode(src: &mut Bytes) -> Result<Self, DecodeError> {
        ensure!(src.remaining() >= 2, DecodeError::InvalidLength);
        Ok(src.get_u16())
    }
}

impl Decode for u32 {
    fn decode(src: &mut Bytes) -> Result<Self, DecodeError> {
        ensure!(src.remaining() >= 4, DecodeError::InvalidLength); // expected more data within the field
        let val = src.get_u32();
        Ok(val)
    }
}

impl Decode for NonZeroU32 {
    fn decode(src: &mut Bytes) -> Result<Self, DecodeError> {
        let val = NonZeroU32::new(u32::decode(src)?).ok_or(DecodeError::ProtocolError)?;
        Ok(val)
    }
}

impl Decode for NonZeroU16 {
    fn decode(src: &mut Bytes) -> Result<Self, DecodeError> {
        NonZeroU16::new(u16::decode(src)?).ok_or(DecodeError::MalformedPacket)
    }
}

impl Decode for Bytes {
    fn decode(src: &mut Bytes) -> Result<Self, DecodeError> {
        let len = u16::decode(src)? as usize;
        ensure!(src.remaining() >= len, DecodeError::InvalidLength);
        Ok(src.split_to(len))
    }
}

impl Decode for ByteString {
    fn decode(src: &mut Bytes) -> Result<Self, DecodeError> {
        let bytes = Bytes::decode(src)?;
        // strings must not include U+0000, [MQTT-1.5.3-2] (MQTT 3.1.1, 1.5.3),
        // [MQTT-1.5.4-2] (MQTT 5.0, 1.5.4). 0x00 never occurs inside other
        // utf-8 sequences, so checking raw bytes is enough
        ensure!(!bytes.contains(&0), DecodeError::MalformedPacket);
        ByteString::try_from(bytes).map_err(|()| DecodeError::Utf8Error)
    }
}

/// Reject zero as the value of an optional property.
pub(crate) fn non_zero(
    val: Option<u16>,
    err: DecodeError,
) -> Result<Option<NonZeroU16>, DecodeError> {
    val.map(|val| NonZeroU16::new(val).ok_or(err)).transpose()
}

/// Consume a v5 property-length prefix and split off exactly that many property bytes.
pub(crate) fn take_properties(src: &mut Bytes) -> Result<Bytes, DecodeError> {
    let prop_len = decode_variable_length_cursor_v5(src)?;
    ensure!(
        src.remaining() >= prop_len as usize,
        DecodeError::InvalidLength
    );

    Ok(src.split_to(prop_len as usize))
}

/// Decodes a Remaining Length (MQTT 3.1.1, 2.2.3)
///
/// Returns `Ok(None)` if `src` is incomplete. Non-minimal encodings are accepted,
/// MQTT 3.1.1 does not forbid them.
pub(crate) fn decode_variable_length(src: &[u8]) -> Result<Option<(u32, usize)>, DecodeError> {
    decode_variable_length_slice(src, false)
}

/// Decodes a Variable Byte Integer (MQTT 5.0, 1.5.5)
///
/// Returns `Ok(None)` if `src` is incomplete. Non-minimal encodings
/// are rejected with `InvalidLength` [MQTT-1.5.5-1].
pub(crate) fn decode_variable_length_v5(src: &[u8]) -> Result<Option<(u32, usize)>, DecodeError> {
    decode_variable_length_slice(src, true)
}

/// Decodes a Variable Byte Integer (MQTT 5.0, 1.5.5)
///
/// Non-minimal encodings are rejected with `InvalidLength` [MQTT-1.5.5-1].
/// Incomplete input fails with `MalformedPacket`.
pub(crate) fn decode_variable_length_cursor_v5<B: Buf>(src: &mut B) -> Result<u32, DecodeError> {
    decode_variable_length_cursor(src, true)
}

/// Return a variable integer and consumed byte count, or `None` for incomplete input.
fn decode_variable_length_slice(
    src: &[u8],
    minimal: bool,
) -> Result<Option<(u32, usize)>, DecodeError> {
    let mut cur = Cursor::new(src);
    match decode_variable_length_cursor(&mut cur, minimal) {
        Ok(len) => Ok(Some((len, cur.position() as usize))),
        Err(DecodeError::MalformedPacket) => Ok(None),
        Err(e) => Err(e),
    }
}

/// Consume up to four variable-integer bytes, optionally enforcing minimal encoding.
#[allow(clippy::cast_lossless)] // safe: allow cast through `as` because it is type-safe
fn decode_variable_length_cursor<B: Buf>(src: &mut B, minimal: bool) -> Result<u32, DecodeError> {
    let mut shift: u32 = 0;
    let mut len: u32 = 0;
    loop {
        ensure!(src.has_remaining(), DecodeError::MalformedPacket);
        let val = src.get_u8();
        len += ((val & 0b0111_1111u8) as u32) << shift;
        if val & 0b1000_0000 == 0 {
            // a zero final byte of a multi-byte encoding adds nothing to the value,
            // so a shorter encoding exists [MQTT-1.5.5-1]
            ensure!(
                !(minimal && val == 0 && shift > 0),
                DecodeError::InvalidLength
            );
            return Ok(len);
        }
        ensure!(shift < 21, DecodeError::InvalidLength);
        shift += 7;
    }
}

/// Encode a wire-format field and calculate its encoded byte length.
pub(crate) trait Encode {
    /// Return the field length in bytes, including any length prefix.
    fn encoded_size(&self) -> usize;

    /// Append the field to the output, rejecting lengths that cannot be represented.
    fn encode(&self, buf: &mut BytePages) -> Result<(), EncodeError>;
}

impl<T: Encode> Encode for Option<T> {
    fn encoded_size(&self) -> usize {
        if let Some(v) = self { v.encoded_size() } else { 0 }
    }

    fn encode(&self, buf: &mut BytePages) -> Result<(), EncodeError> {
        if let Some(v) = self { v.encode(buf) } else { Ok(()) }
    }
}

impl Encode for bool {
    fn encoded_size(&self) -> usize {
        1
    }

    fn encode(&self, buf: &mut BytePages) -> Result<(), EncodeError> {
        if *self {
            buf.put_u8(0x1);
        } else {
            buf.put_u8(0x0);
        }
        Ok(())
    }
}

impl Encode for u16 {
    fn encoded_size(&self) -> usize {
        2
    }

    fn encode(&self, buf: &mut BytePages) -> Result<(), EncodeError> {
        buf.put_u16(*self);
        Ok(())
    }
}

impl Encode for NonZeroU16 {
    fn encoded_size(&self) -> usize {
        2
    }

    fn encode(&self, buf: &mut BytePages) -> Result<(), EncodeError> {
        self.get().encode(buf)
    }
}

impl Encode for u32 {
    fn encoded_size(&self) -> usize {
        4
    }

    fn encode(&self, buf: &mut BytePages) -> Result<(), EncodeError> {
        buf.put_u32(*self);
        Ok(())
    }
}

impl Encode for NonZeroU32 {
    fn encoded_size(&self) -> usize {
        4
    }

    fn encode(&self, buf: &mut BytePages) -> Result<(), EncodeError> {
        self.get().encode(buf)
    }
}

impl Encode for Bytes {
    fn encoded_size(&self) -> usize {
        2 + self.len()
    }

    fn encode(&self, buf: &mut BytePages) -> Result<(), EncodeError> {
        let len = u16::try_from(self.len()).map_err(|_| EncodeError::InvalidLength)?;
        buf.put_u16(len);
        buf.append(self.clone());
        Ok(())
    }
}

impl Encode for ByteString {
    fn encoded_size(&self) -> usize {
        self.as_bytes().encoded_size()
    }

    fn encode(&self, buf: &mut BytePages) -> Result<(), EncodeError> {
        self.as_bytes().encode(buf)
    }
}

impl Encode for (ByteString, ByteString) {
    fn encoded_size(&self) -> usize {
        self.0.encoded_size() + self.1.encoded_size()
    }

    fn encode(&self, buf: &mut BytePages) -> Result<(), EncodeError> {
        self.0.encode(buf)?;
        self.1.encode(buf)
    }
}

impl Encode for &[u8] {
    fn encoded_size(&self) -> usize {
        2 + self.len()
    }

    fn encode(&self, buf: &mut BytePages) -> Result<(), EncodeError> {
        let len = u16::try_from(self.len()).map_err(|_| EncodeError::InvalidLength)?;
        buf.put_u16(len);
        buf.extend_from_slice(self);
        Ok(())
    }
}

/// Check the MQTT string byte limit and reject embedded null characters.
///
/// Strings have a two-byte length prefix, so they are limited to 65,535 bytes,
/// (MQTT 3.1.1, 1.5.3), (MQTT 5.0, 1.5.4), and must not include the null character
/// U+0000, [MQTT-1.5.3-2] (MQTT 3.1.1, 1.5.3), [MQTT-1.5.4-2] (MQTT 5.0, 1.5.4)
pub(crate) fn is_valid_str(s: &str) -> bool {
    is_valid_bin(s.as_bytes()) && !s.as_bytes().contains(&0)
}

/// Check whether binary data fits the two-byte length prefix.
///
/// Binary data is limited to 65,535 bytes,
/// (MQTT 3.1.1, 3.1.3.3, 3.1.3.5), (MQTT 5.0, 1.5.6)
pub(crate) fn is_valid_bin(b: &[u8]) -> bool {
    u16::try_from(b.len()).is_ok()
}

/// Validate the length and forbidden characters of an MQTT topic name.
///
/// Topic names must be at least one character long and must not contain
/// wildcard characters, [MQTT-4.7.3-1], [MQTT-4.7.1-1] (MQTT 3.1.1, 4.7),
/// [MQTT-4.7.3-1], [MQTT-4.7.0-1] (MQTT 5.0, 4.7), or the null character,
/// and they are strings limited to 65,535 bytes (MQTT 3.1.1, 1.5.3), (MQTT 5.0, 1.5.4)
pub(crate) fn is_valid_topic_name(topic: &str) -> bool {
    !topic.is_empty()
        && is_valid_bin(topic.as_bytes())
        && !topic.bytes().any(|b| matches!(b, b'+' | b'#' | 0))
}

/// Validate MQTT topic-filter wildcard syntax and string constraints.
///
/// Topic filters must be at least one character long, [MQTT-4.7.3-1], the multi-level
/// wildcard must be the last character and the wildcards must occupy entire levels,
/// [MQTT-4.7.1-2], [MQTT-4.7.1-3] (MQTT 3.1.1, 4.7.1), [MQTT-4.7.1-1], [MQTT-4.7.1-2]
/// (MQTT 5.0, 4.7.1), and they are strings (MQTT 3.1.1, 1.5.3), (MQTT 5.0, 1.5.4)
pub(crate) fn is_valid_topic_filter(filter: &str) -> bool {
    crate::topic::is_valid(filter) && is_valid_str(filter)
}

/// Append a minimally encoded MQTT variable byte integer.
///
/// # Panics
///
/// Panics if `len` exceeds 268,435,455, the largest four-byte MQTT integer.
pub(crate) fn write_variable_length(len: u32, dst: &mut BytePages) {
    match len {
        0..=127 => dst.put_u8(len as u8),
        128..=16_383 => {
            dst.put_slice(&[((len & 0b0111_1111) | 0b1000_0000) as u8, (len >> 7) as u8]);
        }
        16_384..=2_097_151 => {
            dst.put_slice(&[
                ((len & 0b0111_1111) | 0b1000_0000) as u8,
                (((len >> 7) & 0b0111_1111) | 0b1000_0000) as u8,
                (len >> 14) as u8,
            ]);
        }
        2_097_152..=268_435_455 => {
            dst.put_slice(&[
                ((len & 0b0111_1111) | 0b1000_0000) as u8,
                (((len >> 7) & 0b0111_1111) | 0b1000_0000) as u8,
                (((len >> 14) & 0b0111_1111) | 0b1000_0000) as u8,
                (len >> 21) as u8,
            ]);
        }
        _ => panic!("length is too big"), // todo: verify at higher level
    }
}

/// Unit tests for string validation and MQTT variable byte integer codecs.
#[cfg(test)]
mod tests {
    use super::*;

    /// STATEMENT: MQTT string decoding accepts valid text but rejects embedded nulls and invalid UTF-8.
    ///
    /// HOW:
    /// - Decode length-prefixed ordinary text, embedded or isolated null bytes, and an overlong null encoding.
    /// - Check decoded text and the expected malformed-packet or UTF-8 errors.
    #[test]
    fn test_decode_string_null_char() {
        let decode = |b: &'static [u8]| ByteString::decode(&mut Bytes::from_static(b));
        assert_eq!(decode(b"\x00\x03a/b").unwrap(), "a/b");
        assert_eq!(decode(b"\x00\x03a\x00b"), Err(DecodeError::MalformedPacket));
        assert_eq!(decode(b"\x00\x01\x00"), Err(DecodeError::MalformedPacket));
        assert_eq!(decode(b"\x00\x02\xc0\x80"), Err(DecodeError::Utf8Error));
    }

    /// STATEMENT: Remaining Length decoding respects byte boundaries and rejects overlong encodings.
    ///
    /// HOW:
    /// - Decode boundary values for one through four bytes and check consumed byte counts.
    /// - Check incomplete input returns `None` and a continuation beyond four bytes returns `InvalidLength`.
    #[test]
    fn test_decode_variable_length() {
        /// Assert the decoded integer and number of bytes consumed from the supplied input.
        fn assert_variable_length<B: AsRef<[u8]> + 'static>(bytes: B, res: (u32, usize)) {
            assert_eq!(decode_variable_length(bytes.as_ref()), Ok(Some(res)));
        }

        assert_variable_length(b"\x7f\x7f", (127, 1));

        assert_eq!(decode_variable_length(b"\xff\xff\xff"), Ok(None));

        assert_eq!(
            decode_variable_length(b"\xff\xff\xff\xff\xff\xff"),
            Err(DecodeError::InvalidLength)
        );

        assert_variable_length(b"\x00", (0, 1));
        assert_variable_length(b"\x7f", (127, 1));
        assert_variable_length(b"\x80\x01", (128, 2));
        assert_variable_length(b"\xff\x7f", (16383, 2));
        assert_variable_length(b"\x80\x80\x01", (16384, 3));
        assert_variable_length(b"\xff\xff\x7f", (2_097_151, 3));
        assert_variable_length(b"\x80\x80\x80\x01", (2_097_152, 4));
        assert_variable_length(b"\xff\xff\xff\x7f", (268_435_455, 4));
    }

    /// STATEMENT: MQTT v3 accepts non-minimal variable integers while v5 rejects them.
    ///
    /// HOW:
    /// - Decode non-minimal encodings with v3 and both v5 decoders, checking values or length errors.
    /// - Check v5 accepts minimal boundary encodings and returns `None` for incomplete input.
    #[test]
    fn test_decode_variable_length_non_minimal() {
        /// Calculate the value of a test encoding without requiring minimal representation.
        fn decode(b: &[u8]) -> u32 {
            b.iter()
                .enumerate()
                .map(|(i, v)| u32::from(v & 0x7f) << (7 * i))
                .sum()
        }

        for b in [
            &b"\x80\x00"[..],
            b"\xff\x00",
            b"\x80\x80\x00",
            b"\xff\xff\xff\x00",
        ] {
            // v3 accepts non-minimal encodings
            assert_eq!(decode_variable_length(b), Ok(Some((decode(b), b.len()))));
            // [MQTT-1.5.5-1]
            assert_eq!(
                decode_variable_length_v5(b),
                Err(DecodeError::InvalidLength)
            );
            assert_eq!(
                decode_variable_length_cursor_v5(&mut Bytes::copy_from_slice(b)),
                Err(DecodeError::InvalidLength)
            );
        }
        for (b, res) in [
            (&b"\x00"[..], (0, 1)),
            (b"\x7f", (127, 1)),
            (b"\x80\x01", (128, 2)),
            (b"\xff\xff\xff\x7f", (268_435_455, 4)),
        ] {
            assert_eq!(decode_variable_length_v5(b), Ok(Some(res)));
        }
        assert_eq!(decode_variable_length_v5(b"\x80\x80"), Ok(None));
    }

    /// STATEMENT: Variable integer encoding emits minimal bytes across all four width ranges.
    ///
    /// HOW:
    /// - Encode representative one-, two-, three-, and four-byte values.
    /// - Compare each output with the expected MQTT variable integer bytes.
    #[test]
    fn test_encode_variable_length() {
        let mut v = BytePages::default();

        write_variable_length(123, &mut v);
        assert_eq!(v.take().unwrap().freeze(), [123].as_ref());

        write_variable_length(129, &mut v);
        assert_eq!(v.take().unwrap().freeze(), b"\x81\x01".as_ref());

        write_variable_length(16_383, &mut v);
        assert_eq!(v.take().unwrap().freeze(), b"\xff\x7f".as_ref());

        write_variable_length(2_097_151, &mut v);
        assert_eq!(v.take().unwrap().freeze(), b"\xff\xff\x7f".as_ref());

        write_variable_length(268_435_455, &mut v);
        assert_eq!(v.take().unwrap().freeze(), b"\xff\xff\xff\x7f".as_ref());

        // assert!(v.write_variable_length(MAX_VARIABLE_LENGTH + 1).is_err())
    }

    /// STATEMENT: Optional binary fields preserve field boundaries and propagate length errors.
    ///
    /// HOW:
    /// - Encode absent, empty, and populated `Option<&[u8]>` fields before a sentinel.
    /// - Compare reported sizes with written bytes and decode present fields and the sentinel.
    /// - Reject an oversized present field without appending any bytes.
    #[test]
    fn test_optional_fields_preserve_wire_boundaries() {
        for field in [None, Some(&b""[..]), Some(&b"a\x00\xff"[..])] {
            let mut buf = BytePages::default();
            field.encode(&mut buf).unwrap();
            assert_eq!(buf.len(), field.encoded_size());
            0x1234_u16.encode(&mut buf).unwrap();
            let mut bytes = buf.freeze();
            if let Some(value) = field {
                assert_eq!(Bytes::decode(&mut bytes).unwrap().as_ref(), value);
            }
            assert_eq!(u16::decode(&mut bytes), Ok(0x1234));
            assert!(bytes.is_empty());
        }

        let oversized = vec![0; usize::from(u16::MAX) + 1];
        let mut buf = BytePages::default();
        assert_eq!(
            Some(oversized.as_slice()).encode(&mut buf),
            Err(EncodeError::InvalidLength)
        );
        assert!(buf.is_empty());
    }

    /// STATEMENT: Variable-integer cursors consume exactly one complete value and reject incomplete encodings.
    ///
    /// HOW:
    /// - Encode both ends of each supported width range and decode before a sentinel byte.
    /// - Check the value and untouched sentinel, then try every incomplete prefix.
    /// - Require slice decoding to wait and cursor decoding to return `MalformedPacket` for each prefix.
    #[test]
    fn test_variable_integer_cursor_boundaries() {
        for value in [
            0,
            127,
            128,
            16_383,
            16_384,
            2_097_151,
            2_097_152,
            268_435_455,
        ] {
            let mut output = BytePages::default();
            write_variable_length(value, &mut output);
            let encoded = output.freeze();
            for end in 0..encoded.len() {
                assert_eq!(decode_variable_length_v5(&encoded[..end]), Ok(None));
                assert_eq!(
                    decode_variable_length_cursor_v5(&mut encoded.slice(..end)),
                    Err(DecodeError::MalformedPacket)
                );
            }
            let mut input = ntex_bytes::BytesMut::from(encoded.as_ref());
            input.extend_from_slice(b"\x42");
            let mut input = input.freeze();
            assert_eq!(decode_variable_length_cursor_v5(&mut input), Ok(value));
            assert_eq!(input.as_ref(), b"\x42");
        }
    }
}
