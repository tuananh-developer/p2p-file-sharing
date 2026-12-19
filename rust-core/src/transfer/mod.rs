//! File transfer lifecycle and crash-safe resumable download primitives.

mod error;
mod resume_manifest;
mod range_scheduler;

pub use error::TransferError;
pub use resume_manifest::{DEFAULT_CHUNK_BYTES, ResumeManifest, ResumeManifestStore};
pub use range_scheduler::{RangeScheduler, TransferRange};
