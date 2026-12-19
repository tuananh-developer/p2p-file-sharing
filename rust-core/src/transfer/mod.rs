//! File transfer lifecycle and crash-safe resumable download primitives.

mod error;
mod destination;
mod resume_manifest;
mod range_scheduler;
mod service;
mod manager;

pub use error::TransferError;
pub use destination::DestinationReservation;
pub use resume_manifest::{DEFAULT_CHUNK_BYTES, ResumeManifest, ResumeManifestStore};
pub use range_scheduler::{RangeScheduler, TransferRange};
pub use service::{TransferResult, TransferService, TransferSource};
pub use manager::{TransferEvent, TransferManager};
