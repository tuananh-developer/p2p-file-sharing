//! Rust implementation foundation for the P2P file-sharing core.
//!
//! Domain models, TCP protocol contracts, and safe shared-file access are
//! migrated first. The peer runtime, TLS identity, transfer scheduler, and
//! Tauri shell remain separate migration slices.

pub mod model;
pub mod protocol;
pub mod sharing;
