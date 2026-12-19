use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// Session-scoped shared directory configuration.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SharedDirectorySnapshot {
    pub configured: bool,
    /// Null when no shared directory is configured.
    pub path: Option<String>,
}

/// Public metadata for one shareable file. File contents are never included.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SharedFileSnapshot {
    pub file_name: String,
    /// File size in bytes, represented as a signed 64-bit integer to match Java long.
    pub size: i64,
}

/// File metadata returned by a connected peer, annotated with its source.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RemoteFileSearchResult {
    pub peer_id: Uuid,
    pub host: String,
    pub port: i32,
    pub file_name: String,
    pub size: i64,
}

/// A per-peer error; one failed peer must not discard results from other peers.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FileSearchError {
    /// Null is valid for errors that occur before a specific peer is selected.
    pub peer_id: Option<Uuid>,
    pub code: String,
    pub message: String,
}

/// Aggregated file search results and isolated per-peer failures.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FileSearchResponse {
    pub results: Vec<RemoteFileSearchResult>,
    pub errors: Vec<FileSearchError>,
}
