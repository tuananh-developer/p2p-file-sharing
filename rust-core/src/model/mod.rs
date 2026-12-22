//! Shared domain snapshots and transfer models.
//!
//! JSON field names and enum values intentionally match the existing Java
//! Jackson contract consumed by Electron's JSON Lines bridge.

mod connection;
mod files;
mod peer;
mod security;
mod transfer;

pub use connection::{ConnectionDirection, ConnectionStatus, PeerStatus};
pub use files::{
    FileSearchError, FileSearchResponse, RemoteFileSearchResult, SharedDirectorySnapshot,
    SharedFileSnapshot,
};
pub use peer::{NetworkAddressSnapshot, PeerSnapshot, RemotePeerSnapshot};
pub use security::SecuritySnapshot;
pub use transfer::{
    DownloadAccepted, ResumableDownloadSnapshot, TransferSnapshot, TransferStatus,
};
