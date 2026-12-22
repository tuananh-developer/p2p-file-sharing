//! Rust implementation foundation for the P2P file-sharing core.
//!
//! Domain models, TCP protocol contracts, shared-file access, and TLS peer
//! lifecycle are migrated as independent slices. Transfer streaming and the
//! Tauri desktop shell remain separate migration stages.

pub mod model;
pub mod peer;
pub mod protocol;
pub mod sharing;
pub mod transfer;

pub use transfer::{
    DestinationReservation, RangeScheduler, ResumeManifest, ResumeManifestStore,
    TransferError, TransferEvent, TransferManager, TransferRange, TransferResult, TransferService, TransferSource,
};
