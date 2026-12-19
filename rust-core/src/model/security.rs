use serde::{Deserialize, Serialize};

/// Public TLS identity information. Private key material is never part of this model.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SecuritySnapshot {
    pub protocol: String,
    pub local_fingerprint: String,
    pub trusted_fingerprints: Vec<String>,
}
