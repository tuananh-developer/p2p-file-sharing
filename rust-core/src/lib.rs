//! Rust implementation foundation for the P2P file-sharing core.
//!
//! The first migration slice contains only wire-compatible domain models.
//! Runtime, networking, persistence, and Electron process integration remain
//! in the Java implementation until their dedicated migration steps.

pub mod model;
