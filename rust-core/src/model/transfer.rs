use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// Lifecycle of one download task.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum TransferStatus {
    Queued,
    Connecting,
    Transferring,
    Verifying,
    Completed,
    Failed,
    Cancelled,
    Paused,
}

impl TransferStatus {
    /// Mirrors Java TransferStatus.isTerminal(), where PAUSED is terminal for
    /// the current task instance even though its manifest may be resumable.
    pub const fn is_terminal(self) -> bool {
        matches!(
            self,
            Self::Completed | Self::Failed | Self::Cancelled | Self::Paused
        )
    }
}

/// Immediate acknowledgement returned after a download has been queued.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DownloadAccepted {
    pub task_id: Uuid,
    pub target_file_name: String,
    pub status: TransferStatus,
}

/// A validated interrupted download that can be resumed from its destination folder.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ResumableDownloadSnapshot {
    pub task_id: Uuid,
    pub file_name: String,
    pub target_file_name: String,
    pub total_bytes: i64,
    pub received_bytes: i64,
    pub total_chunks: i64,
    pub completed_chunks: i64,
}

/// Deserialize an optional list while treating both a missing field and JSON
/// null the same way as Java's TransferSnapshot compact constructor.
fn deserialize_null_as_default<'de, D, T>(deserializer: D) -> Result<T, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de> + Default,
{
    Ok(Option::<T>::deserialize(deserializer)?.unwrap_or_default())
}

/// Immutable view of a single- or multi-source download task for the desktop UI.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TransferSnapshot {
    pub task_id: Uuid,
    /// For multi-source transfers this is the first candidate peer, matching Java.
    pub peer_id: Uuid,
    pub file_name: String,
    pub target_file_name: String,
    pub status: TransferStatus,
    pub received_bytes: i64,
    pub total_bytes: i64,
    pub detail: String,
    /// Java normalizes a null source list to an empty immutable list.
    #[serde(default, deserialize_with = "deserialize_null_as_default")]
    pub source_peer_ids: Vec<Uuid>,
    pub total_chunks: i64,
    pub completed_chunks: i64,
}
