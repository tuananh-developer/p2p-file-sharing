//! P2P TCP protocol v1 and newline-delimited JSON framing.

mod error;
mod framed_json;
mod peer_protocol;

pub use error::ProtocolError;
pub use framed_json::{
    FramedJsonChannel, FramedJsonReader, FramedJsonWriter, MAX_FRAME_BYTES,
};
pub use peer_protocol::{
    CANCEL_TRANSFER, CLOSE_ACKNOWLEDGED, CLOSE_CONNECTION, FILE_CHUNK, FILE_END,
    HANDSHAKE, HANDSHAKE_ACCEPTED, HANDSHAKE_REJECTED, HandshakeInfo, PeerProtocol,
    ProtocolFrame, REQUEST, REQUEST_FILE, REQUEST_FILE_INFO, REQUEST_FILE_LIST,
    REQUEST_FILE_RANGE, RESPONSE, TRANSFER_STATUS, PROTOCOL_VERSION,
};
