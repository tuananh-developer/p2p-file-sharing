use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::PathBuf;
use std::sync::Mutex;

use serde_json::{Map, Value};
use uuid::Uuid;

const HISTORY_VERSION: u8 = 1;
const MAX_HISTORY_ITEMS: usize = 500;
const ACTIVE_STATUS: &str = "TRANSFERRING";
const VALID_STATUSES: &[&str] = &[
    "TRANSFERRING", "COMPLETED", "FAILED", "CANCELLED", "PAUSED", "INTERRUPTED",
];

/// Persists outgoing-upload metadata only; file contents are never stored here.
pub struct UploadHistoryStore {
    path: PathBuf,
    history: Mutex<Vec<Value>>,
}

impl UploadHistoryStore {
    pub fn new(path: PathBuf) -> Self {
        Self { path, history: Mutex::new(Vec::new()) }
    }

    pub fn load(&self) -> Result<(), String> {
        let loaded = match fs::read(&self.path) {
            Ok(bytes) => serde_json::from_slice::<Value>(&bytes)
                .ok()
                .and_then(|value| {
                    if value.get("version").and_then(Value::as_u64) != Some(HISTORY_VERSION as u64) {
                        return None;
                    }
                    value.get("transfers").and_then(Value::as_array).cloned()
                })
                .unwrap_or_default(),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Vec::new(),
            Err(error) => return Err(error.to_string()),
        };

        let mut history = loaded.into_iter()
            .filter_map(normalize_snapshot)
            .take(MAX_HISTORY_ITEMS)
            .collect::<Vec<_>>();
        let mut recovered = false;
        for snapshot in &mut history {
            if snapshot.get("status").and_then(Value::as_str) == Some(ACTIVE_STATUS) {
                if let Some(object) = snapshot.as_object_mut() {
                    object.insert("status".to_owned(), Value::String("INTERRUPTED".to_owned()));
                    object.insert(
                        "detail".to_owned(),
                        Value::String("The previous app session ended before this upload was confirmed complete.".to_owned()),
                    );
                    recovered = true;
                }
            }
        }

        *self.history.lock().map_err(|_| "Upload history lock was poisoned.".to_owned())? = history;
        if recovered {
            self.persist()?;
        }
        Ok(())
    }

    pub fn list(&self, live_uploads: Vec<Value>) -> Result<Vec<Value>, String> {
        let mut history = self.history.lock().map_err(|_| "Upload history lock was poisoned.".to_owned())?;
        let mut changed = false;
        for snapshot in live_uploads.into_iter().filter_map(normalize_snapshot) {
            changed = upsert(&mut history, snapshot) || changed;
        }
        if changed {
            self.persist_locked(&history)?;
        }
        Ok(history.clone())
    }

    pub fn upsert(&self, value: Value) -> Result<(), String> {
        let Some(snapshot) = normalize_snapshot(value) else { return Ok(()); };
        let mut history = self.history.lock().map_err(|_| "Upload history lock was poisoned.".to_owned())?;
        if upsert(&mut history, snapshot) {
            self.persist_locked(&history)?;
        }
        Ok(())
    }

    pub fn flush(&self) -> Result<(), String> {
        let history = self.history.lock().map_err(|_| "Upload history lock was poisoned.".to_owned())?;
        self.persist_locked(&history)
    }

    fn persist(&self) -> Result<(), String> {
        let history = self.history.lock().map_err(|_| "Upload history lock was poisoned.".to_owned())?;
        self.persist_locked(&history)
    }

    fn persist_locked(&self, history: &[Value]) -> Result<(), String> {
        let parent = self.path.parent().ok_or_else(|| "Upload history directory is unavailable.".to_owned())?;
        fs::create_dir_all(parent).map_err(|error| error.to_string())?;
        let temporary = self.path.with_extension(format!("{}.tmp", Uuid::new_v4()));
        let payload = serde_json::to_vec(&serde_json::json!({
            "version": HISTORY_VERSION,
            "transfers": history,
        })).map_err(|error| error.to_string())?;

        let mut options = OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let mut file = options.open(&temporary).map_err(|error| error.to_string())?;
        file.write_all(&payload).map_err(|error| error.to_string())?;
        file.sync_all().map_err(|error| error.to_string())?;
        drop(file);

        #[cfg(windows)]
        if self.path.exists() {
            let backup = self.path.with_extension(format!("{}.bak", Uuid::new_v4()));
            fs::rename(&self.path, &backup).map_err(|error| error.to_string())?;
            if let Err(error) = fs::rename(&temporary, &self.path) {
                let _ = fs::rename(&backup, &self.path);
                let _ = fs::remove_file(&temporary);
                return Err(error.to_string());
            }
            let _ = fs::remove_file(backup);
            return Ok(());
        }

        if let Err(error) = fs::rename(&temporary, &self.path) {
            let _ = fs::remove_file(&temporary);
            return Err(error.to_string());
        }
        Ok(())
    }
}

fn normalize_snapshot(value: Value) -> Option<Value> {
    let object = value.as_object()?;
    for field in ["transferId", "peerId", "peerName", "peerHost", "fileName", "startedAt", "updatedAt"] {
        if !object.get(field).and_then(Value::as_str).is_some_and(|value| !value.trim().is_empty()) {
            return None;
        }
    }
    if !object.get("status").and_then(Value::as_str)
        .is_some_and(|status| VALID_STATUSES.contains(&status)) {
        return None;
    }
    for field in ["sentBytes", "totalBytes"] {
        if !object.get(field).is_some_and(is_counter) {
            return None;
        }
    }
    if !object.get("detail").is_some_and(Value::is_string) {
        return None;
    }

    let mut normalized = Map::new();
    for field in [
        "transferId", "peerId", "peerName", "peerHost", "fileName",
        "sentBytes", "totalBytes", "status", "detail", "startedAt", "updatedAt",
    ] {
        normalized.insert(field.to_owned(), object.get(field)?.clone());
    }
    Some(Value::Object(normalized))
}

fn is_counter(value: &Value) -> bool {
    value.as_u64().is_some()
        || value.as_f64().is_some_and(|number| number.is_finite() && number >= 0.0)
}

fn upsert(history: &mut Vec<Value>, snapshot: Value) -> bool {
    let Some(transfer_id) = snapshot.get("transferId").and_then(Value::as_str) else {
        return false;
    };
    let Some(peer_id) = snapshot.get("peerId").and_then(Value::as_str) else {
        return false;
    };
    if history.iter().find(|item| {
        item.get("transferId").and_then(Value::as_str) == Some(transfer_id)
            && item.get("peerId").and_then(Value::as_str) == Some(peer_id)
    }) == Some(&snapshot) {
        return false;
    }
    history.retain(|item| {
        item.get("transferId").and_then(Value::as_str) != Some(transfer_id)
            || item.get("peerId").and_then(Value::as_str) != Some(peer_id)
    });
    history.insert(0, snapshot);
    history.truncate(MAX_HISTORY_ITEMS);
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    fn upload(status: &str, sent_bytes: u64) -> Value {
        serde_json::json!({
            "transferId": "be5d4a1a-2c3e-4a5b-8c6d-7e8f90123456",
            "peerId": "a89d8a4f-6c36-4ad2-8c6b-9d1a7c6b65a4",
            "peerName": "Ubuntu desktop",
            "peerHost": "192.168.1.20",
            "fileName": "archive.zip",
            "sentBytes": sent_bytes,
            "totalBytes": 120000,
            "status": status,
            "detail": "Sending archive",
            "startedAt": "2026-12-19T10:00:00Z",
            "updatedAt": "2026-12-19T10:01:00Z"
        })
    }

    #[test]
    fn upload_history_persists_and_recovers_active_transfers_as_interrupted() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("upload-history.json");
        let store = UploadHistoryStore::new(path.clone());
        store.load().unwrap();
        store.upsert(upload("TRANSFERRING", 64000)).unwrap();
        store.flush().unwrap();

        let recovered = UploadHistoryStore::new(path);
        recovered.load().unwrap();
        let entries = recovered.list(Vec::new()).unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0]["status"], "INTERRUPTED");
        assert_eq!(entries[0]["sentBytes"], 64000);
        assert!(entries[0]["detail"].as_str().unwrap().contains("previous app session"));
    }

    #[test]
    fn live_upload_updates_replace_history_by_transfer_and_peer() {
        let directory = tempfile::tempdir().unwrap();
        let store = UploadHistoryStore::new(directory.path().join("upload-history.json"));
        store.load().unwrap();
        store.upsert(upload("TRANSFERRING", 1000)).unwrap();
        let entries = store.list(vec![upload("COMPLETED", 120000)]).unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0]["status"], "COMPLETED");
        assert_eq!(entries[0]["sentBytes"], 120000);
    }

    #[test]
    fn invalid_upload_snapshots_are_rejected() {
        assert!(normalize_snapshot(serde_json::json!({
            "transferId": "transfer",
            "status": "UNKNOWN",
            "sentBytes": 0,
            "totalBytes": 1
        })).is_none());
    }
}
