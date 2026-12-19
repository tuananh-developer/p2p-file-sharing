//! Rust implementation foundation for the P2P file-sharing core.
//!
//! Domain models and TCP protocol contracts are migrated first. The peer
//! runtime, TLS identity, file catalog, transfer scheduler, and Tauri shell
//! remain separate migration slices.

pub mod model;
pub mod protocol;
