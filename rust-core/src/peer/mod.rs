//! TLS-authenticated P2P peer discovery and connection lifecycle.

mod connection;
mod error;
mod network;
mod security;
mod service;

pub use connection::PeerConnection;
pub use error::PeerError;
pub use network::NetworkAddressResolver;
pub use security::PeerSecurityContext;
pub use service::{DEFAULT_LISTENING_PORT, PeerEvent, PeerService};
