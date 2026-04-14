//! Binary message protocol for the TCP Event Engine.
//!
//! Implements zero-copy parsing of a fixed-header binary protocol.
//!
//! # Wire Format
//!
//! ```text
//! Byte offset   Field         Type       Size
//! 0–1           magic         u16 BE     2 bytes   → always 0xABCD
//! 2             version       u8         1 byte    → always 0x01
//! 3             msg_type      u8         1 byte    → 0x01=ping, 0x02=echo, 0x03=stat
//! 4–7           payload_len   u32 BE     4 bytes   → length of body
//! 8–11          sequence_id   u32 BE     4 bytes   → increments per client
//! 12+           payload       bytes      variable
//! ```
//!
//! Total header = 12 bytes. Max payload = 4096 bytes.

use bytes::Bytes;
use std::fmt;

/// Magic number that must appear at the start of every message.
pub const MAGIC: u16 = 0xABCD;

/// Current protocol version.
pub const VERSION: u8 = 0x01;

/// Fixed header size in bytes.
pub const HEADER_SIZE: usize = 12;

/// Maximum allowed payload size in bytes.
pub const MAX_PAYLOAD_SIZE: u32 = 4096;

/// Response message type marker.
pub const MSG_TYPE_RESPONSE: u8 = 0xFF;

/// Represents the type of a protocol message.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MessageType {
    /// Ping request — server responds with empty payload.
    Ping,
    /// Echo request — server echoes back the payload.
    Echo,
    /// Stat request — server responds with JSON metrics.
    Stat,
    /// Response from the server.
    Response,
}

impl MessageType {
    /// Converts a raw byte to a `MessageType`.
    pub fn from_byte(byte: u8) -> Option<MessageType> {
        match byte {
            0x01 => Some(MessageType::Ping),
            0x02 => Some(MessageType::Echo),
            0x03 => Some(MessageType::Stat),
            0xFF => Some(MessageType::Response),
            _ => None,
        }
    }

    /// Converts a `MessageType` to its wire byte representation.
    pub fn to_byte(self) -> u8 {
        match self {
            MessageType::Ping => 0x01,
            MessageType::Echo => 0x02,
            MessageType::Stat => 0x03,
            MessageType::Response => 0xFF,
        }
    }
}

impl fmt::Display for MessageType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            MessageType::Ping => write!(f, "Ping"),
            MessageType::Echo => write!(f, "Echo"),
            MessageType::Stat => write!(f, "Stat"),
            MessageType::Response => write!(f, "Response"),
        }
    }
}

/// Parsed message header — the fixed 12-byte prefix of every message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MessageHeader {
    /// Message type (ping, echo, stat, or response).
    pub msg_type: MessageType,
    /// Length of the payload in bytes.
    pub payload_len: u32,
    /// Sequence ID — increments per client.
    pub sequence_id: u32,
}

/// A fully parsed protocol message with header and payload.
#[derive(Debug, Clone)]
pub struct Message {
    /// Parsed header.
    pub header: MessageHeader,
    /// Message payload — reference-counted for cheap cloning.
    pub payload: Bytes,
}

/// Errors that can occur during message parsing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ParseError {
    /// The buffer is too short to contain a complete header or message.
    Incomplete {
        /// Number of bytes needed.
        needed: usize,
        /// Number of bytes available.
        available: usize,
    },
    /// The magic number does not match 0xABCD.
    InvalidMagic {
        /// The magic value that was found.
        found: u16,
    },
    /// The protocol version is not supported.
    UnsupportedVersion {
        /// The version byte that was found.
        found: u8,
    },
    /// The payload length exceeds the maximum allowed size.
    PayloadTooLarge {
        /// The declared payload length.
        size: u32,
    },
    /// The message type byte is not recognized.
    InvalidMessageType {
        /// The unrecognized type byte.
        found: u8,
    },
}

impl fmt::Display for ParseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ParseError::Incomplete { needed, available } => {
                write!(f, "incomplete: need {} bytes, have {}", needed, available)
            }
            ParseError::InvalidMagic { found } => {
                write!(f, "invalid magic: expected 0xABCD, got 0x{:04X}", found)
            }
            ParseError::UnsupportedVersion { found } => {
                write!(f, "unsupported version: expected 0x01, got 0x{:02X}", found)
            }
            ParseError::PayloadTooLarge { size } => {
                write!(
                    f,
                    "payload too large: {} bytes exceeds max {}",
                    size, MAX_PAYLOAD_SIZE
                )
            }
            ParseError::InvalidMessageType { found } => {
                write!(f, "invalid message type: 0x{:02X}", found)
            }
        }
    }
}

impl std::error::Error for ParseError {}

/// Parses a message header from the given byte slice using zero-copy.
///
/// Reads exactly 12 bytes from `buf` and validates all header fields.
///
/// # Errors
///
/// Returns `ParseError::Incomplete` if fewer than 12 bytes are available.
/// Returns `ParseError::InvalidMagic` if the magic number is wrong.
/// Returns `ParseError::UnsupportedVersion` if the version byte is not 0x01.
/// Returns `ParseError::PayloadTooLarge` if payload_len exceeds 4096.
/// Returns `ParseError::InvalidMessageType` if the message type is not recognized.
pub fn parse_header(buf: &[u8]) -> Result<MessageHeader, ParseError> {
    if buf.len() < HEADER_SIZE {
        return Err(ParseError::Incomplete {
            needed: HEADER_SIZE,
            available: buf.len(),
        });
    }

    // Read magic (bytes 0-1, big-endian)
    let magic = u16::from_be_bytes([buf[0], buf[1]]);
    if magic != MAGIC {
        return Err(ParseError::InvalidMagic { found: magic });
    }

    // Read version (byte 2)
    let version = buf[2];
    if version != VERSION {
        return Err(ParseError::UnsupportedVersion { found: version });
    }

    // Read message type (byte 3)
    let msg_type_byte = buf[3];
    let msg_type = MessageType::from_byte(msg_type_byte)
        .ok_or(ParseError::InvalidMessageType { found: msg_type_byte })?;

    // Read payload length (bytes 4-7, big-endian)
    let payload_len = u32::from_be_bytes([buf[4], buf[5], buf[6], buf[7]]);
    if payload_len > MAX_PAYLOAD_SIZE {
        return Err(ParseError::PayloadTooLarge { size: payload_len });
    }

    // Read sequence ID (bytes 8-11, big-endian)
    let sequence_id = u32::from_be_bytes([buf[8], buf[9], buf[10], buf[11]]);

    Ok(MessageHeader {
        msg_type,
        payload_len,
        sequence_id,
    })
}

/// Parses a complete message (header + payload) from the given byte slice.
///
/// This function first parses the header, then reads exactly `payload_len`
/// bytes from the remainder of the buffer. Uses `Bytes` for the payload
/// to enable cheap reference-counted cloning.
///
/// # Errors
///
/// Returns any error from `parse_header`, plus `ParseError::Incomplete`
/// if the buffer doesn't contain enough bytes for the full payload.
pub fn parse_message(buf: &[u8]) -> Result<Message, ParseError> {
    let header = parse_header(buf)?;

    let total_size = HEADER_SIZE + header.payload_len as usize;
    if buf.len() < total_size {
        return Err(ParseError::Incomplete {
            needed: total_size,
            available: buf.len(),
        });
    }

    let payload = Bytes::copy_from_slice(&buf[HEADER_SIZE..total_size]);

    Ok(Message { header, payload })
}

/// Encodes a response message into a byte vector ready for transmission.
///
/// The response uses the same wire format: 12-byte header with msg_type
/// set to 0xFF and the original sequence_id echoed back.
pub fn encode_response(sequence_id: u32, payload: &[u8]) -> Vec<u8> {
    let payload_len = payload.len() as u32;
    let mut buf = Vec::with_capacity(HEADER_SIZE + payload.len());

    // Magic (2 bytes BE)
    buf.extend_from_slice(&MAGIC.to_be_bytes());
    // Version (1 byte)
    buf.push(VERSION);
    // Message type (1 byte) — response
    buf.push(MSG_TYPE_RESPONSE);
    // Payload length (4 bytes BE)
    buf.extend_from_slice(&payload_len.to_be_bytes());
    // Sequence ID (4 bytes BE)
    buf.extend_from_slice(&sequence_id.to_be_bytes());
    // Payload
    buf.extend_from_slice(payload);

    buf
}

/// Encodes a request message into a byte vector for the benchmark client.
///
/// Constructs a complete message with the specified type, sequence ID,
/// and payload.
pub fn encode_message(msg_type: MessageType, sequence_id: u32, payload: &[u8]) -> Vec<u8> {
    let payload_len = payload.len() as u32;
    let mut buf = Vec::with_capacity(HEADER_SIZE + payload.len());

    // Magic (2 bytes BE)
    buf.extend_from_slice(&MAGIC.to_be_bytes());
    // Version (1 byte)
    buf.push(VERSION);
    // Message type (1 byte)
    buf.push(msg_type.to_byte());
    // Payload length (4 bytes BE)
    buf.extend_from_slice(&payload_len.to_be_bytes());
    // Sequence ID (4 bytes BE)
    buf.extend_from_slice(&sequence_id.to_be_bytes());
    // Payload
    buf.extend_from_slice(payload);

    buf
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Helper: builds a valid header byte array.
    fn valid_header(msg_type: u8, payload_len: u32, seq_id: u32) -> Vec<u8> {
        let mut buf = Vec::with_capacity(HEADER_SIZE);
        buf.extend_from_slice(&MAGIC.to_be_bytes());
        buf.push(VERSION);
        buf.push(msg_type);
        buf.extend_from_slice(&payload_len.to_be_bytes());
        buf.extend_from_slice(&seq_id.to_be_bytes());
        buf
    }

    // ─── parse_header tests ───────────────────────────────────────

    #[test]
    fn test_parse_header_ping() {
        let buf = valid_header(0x01, 0, 42);
        let hdr = parse_header(&buf).expect("should parse valid ping header");
        assert_eq!(hdr.msg_type, MessageType::Ping);
        assert_eq!(hdr.payload_len, 0);
        assert_eq!(hdr.sequence_id, 42);
    }

    #[test]
    fn test_parse_header_echo() {
        let buf = valid_header(0x02, 128, 1);
        let hdr = parse_header(&buf).expect("should parse valid echo header");
        assert_eq!(hdr.msg_type, MessageType::Echo);
        assert_eq!(hdr.payload_len, 128);
        assert_eq!(hdr.sequence_id, 1);
    }

    #[test]
    fn test_parse_header_stat() {
        let buf = valid_header(0x03, 0, 999);
        let hdr = parse_header(&buf).expect("should parse valid stat header");
        assert_eq!(hdr.msg_type, MessageType::Stat);
        assert_eq!(hdr.payload_len, 0);
        assert_eq!(hdr.sequence_id, 999);
    }

    #[test]
    fn test_parse_header_incomplete_empty() {
        let buf: &[u8] = &[];
        let err = parse_header(buf).unwrap_err();
        assert_eq!(
            err,
            ParseError::Incomplete {
                needed: 12,
                available: 0
            }
        );
    }

    #[test]
    fn test_parse_header_incomplete_partial() {
        let buf = &[0xAB, 0xCD, 0x01, 0x01, 0x00];
        let err = parse_header(buf).unwrap_err();
        assert_eq!(
            err,
            ParseError::Incomplete {
                needed: 12,
                available: 5
            }
        );
    }

    #[test]
    fn test_parse_header_invalid_magic() {
        let mut buf = valid_header(0x01, 0, 0);
        buf[0] = 0xDE;
        buf[1] = 0xAD;
        let err = parse_header(&buf).unwrap_err();
        assert_eq!(err, ParseError::InvalidMagic { found: 0xDEAD });
    }

    #[test]
    fn test_parse_header_unsupported_version() {
        let mut buf = valid_header(0x01, 0, 0);
        buf[2] = 0x02;
        let err = parse_header(&buf).unwrap_err();
        assert_eq!(err, ParseError::UnsupportedVersion { found: 0x02 });
    }

    #[test]
    fn test_parse_header_payload_too_large() {
        let buf = valid_header(0x02, MAX_PAYLOAD_SIZE + 1, 0);
        let err = parse_header(&buf).unwrap_err();
        assert_eq!(
            err,
            ParseError::PayloadTooLarge {
                size: MAX_PAYLOAD_SIZE + 1
            }
        );
    }

    #[test]
    fn test_parse_header_invalid_message_type() {
        let buf = valid_header(0x99, 0, 0);
        let err = parse_header(&buf).unwrap_err();
        assert_eq!(err, ParseError::InvalidMessageType { found: 0x99 });
    }

    #[test]
    fn test_parse_header_max_payload_boundary() {
        let buf = valid_header(0x02, MAX_PAYLOAD_SIZE, 0);
        let hdr = parse_header(&buf).expect("max payload should be accepted");
        assert_eq!(hdr.payload_len, MAX_PAYLOAD_SIZE);
    }

    // ─── parse_message tests ──────────────────────────────────────

    #[test]
    fn test_parse_message_ping_no_payload() {
        let buf = valid_header(0x01, 0, 7);
        let msg = parse_message(&buf).expect("should parse ping with no payload");
        assert_eq!(msg.header.msg_type, MessageType::Ping);
        assert_eq!(msg.header.sequence_id, 7);
        assert!(msg.payload.is_empty());
    }

    #[test]
    fn test_parse_message_echo_with_payload() {
        let payload_data = b"hello world";
        let mut buf = valid_header(0x02, payload_data.len() as u32, 1);
        buf.extend_from_slice(payload_data);

        let msg = parse_message(&buf).expect("should parse echo with payload");
        assert_eq!(msg.header.msg_type, MessageType::Echo);
        assert_eq!(msg.header.payload_len, payload_data.len() as u32);
        assert_eq!(&msg.payload[..], payload_data);
    }

    #[test]
    fn test_parse_message_incomplete_payload() {
        let mut buf = valid_header(0x02, 100, 1);
        buf.extend_from_slice(&[0u8; 50]); // only 50 of 100 bytes

        let err = parse_message(&buf).unwrap_err();
        assert_eq!(
            err,
            ParseError::Incomplete {
                needed: 112,   // 12 header + 100 payload
                available: 62  // 12 header + 50 payload
            }
        );
    }

    #[test]
    fn test_parse_message_extra_bytes_ignored() {
        let payload_data = b"test";
        let mut buf = valid_header(0x02, payload_data.len() as u32, 3);
        buf.extend_from_slice(payload_data);
        buf.extend_from_slice(b"extra garbage data");

        let msg = parse_message(&buf).expect("extra bytes should be ignored");
        assert_eq!(&msg.payload[..], payload_data);
    }

    // ─── encode / round-trip tests ────────────────────────────────

    #[test]
    fn test_encode_response() {
        let payload = b"pong";
        let buf = encode_response(42, payload);

        assert_eq!(buf.len(), HEADER_SIZE + payload.len());

        let msg = parse_message(&buf).expect("encoded response should parse");
        assert_eq!(msg.header.msg_type, MessageType::Response);
        assert_eq!(msg.header.sequence_id, 42);
        assert_eq!(&msg.payload[..], payload);
    }

    #[test]
    fn test_encode_message_roundtrip() {
        let payload = b"benchmark data";
        let buf = encode_message(MessageType::Echo, 100, payload);

        let msg = parse_message(&buf).expect("encoded message should parse");
        assert_eq!(msg.header.msg_type, MessageType::Echo);
        assert_eq!(msg.header.sequence_id, 100);
        assert_eq!(&msg.payload[..], payload);
    }

    #[test]
    fn test_encode_response_empty_payload() {
        let buf = encode_response(1, &[]);
        let msg = parse_message(&buf).expect("empty response should parse");
        assert_eq!(msg.header.msg_type, MessageType::Response);
        assert!(msg.payload.is_empty());
    }

    // ─── MessageType tests ────────────────────────────────────────

    #[test]
    fn test_message_type_from_byte_valid() {
        assert_eq!(MessageType::from_byte(0x01), Some(MessageType::Ping));
        assert_eq!(MessageType::from_byte(0x02), Some(MessageType::Echo));
        assert_eq!(MessageType::from_byte(0x03), Some(MessageType::Stat));
        assert_eq!(MessageType::from_byte(0xFF), Some(MessageType::Response));
    }

    #[test]
    fn test_message_type_from_byte_invalid() {
        assert_eq!(MessageType::from_byte(0x00), None);
        assert_eq!(MessageType::from_byte(0x04), None);
        assert_eq!(MessageType::from_byte(0xFE), None);
    }

    #[test]
    fn test_message_type_roundtrip() {
        for mt in [
            MessageType::Ping,
            MessageType::Echo,
            MessageType::Stat,
            MessageType::Response,
        ] {
            assert_eq!(MessageType::from_byte(mt.to_byte()), Some(mt));
        }
    }

    #[test]
    fn test_parse_error_display() {
        let err = ParseError::InvalidMagic { found: 0xDEAD };
        assert!(err.to_string().contains("0xDEAD"));

        let err = ParseError::PayloadTooLarge { size: 9999 };
        assert!(err.to_string().contains("9999"));
    }
}
