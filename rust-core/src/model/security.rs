use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// Public-key identity and trust state. Key material never leaves PeerSecurityContext.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SecuritySnapshot {
    pub protocol: String,
    pub local_peer_id: Uuid,
    pub trusted_peer_ids: Vec<Uuid>,
    pub revoked_peer_ids: Vec<Uuid>,
}
