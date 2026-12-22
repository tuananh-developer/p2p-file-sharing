use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::PathBuf;
use std::sync::Mutex;

use serde_json::{Map, Value};
use uuid::Uuid;

const HISTORY_VERSION: u8 = 1;
const MAX_HISTORY_ITEMS: usize = 500;
const ACTIVE_STATUSES: &[&str] = &["QUEUED", "CONNECTING", "TRANSFERRING", "VERIFYING"];
const VALID_STATUSES: &[&str] = &[
    "QUEUED", "CONNECTING", "TRANSFERRING", "VERIFYING",
    "COMPLETED", "FAILED", "CANCELLED", "PAUSED",
];

pub struct TransferHistoryStore {
    path: PathBuf,
    history: Mutex<Vec<Value>>,
}

impl TransferHistoryStore {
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
            if snapshot.get("status").and_then(Value::as_str).is_some_and(|status| ACTIVE_STATUSES.contains(&status)) {
                if let Some(object) = snapshot.as_object_mut() {
                    object.insert("status".to_owned(), Value::String("PAUSED".to_owned()));
                    object.insert(
                        "detail".to_owned(),
                        Value::String("The previous app session ended while this download was active. Scan for partial files to check whether it can resume.".to_owned()),
                    );
                    recovered = true;
                }
            }
        }
        *self.history.lock().map_err(|_| "Transfer history lock was poisoned.".to_owned())? = history;
        if recovered { self.persist()?; }
        Ok(())
    }

    pub fn list(&self, live_transfers: Vec<Value>) -> Result<Vec<Value>, String> {
        let mut history = self.history.lock().map_err(|_| "Transfer history lock was poisoned.".to_owned())?;
        let mut changed = false;
        for snapshot in live_transfers.into_iter().filter_map(normalize_snapshot) {
            changed = upsert(&mut history, snapshot) || changed;
        }
        if changed { self.persist_locked(&history)?; }
        Ok(history.clone())
    }

    pub fn upsert(&self, value: Value) -> Result<(), String> {
        let Some(snapshot) = normalize_snapshot(value) else { return Ok(()); };
        let mut history = self.history.lock().map_err(|_| "Transfer history lock was poisoned.".to_owned())?;
        if upsert(&mut history, snapshot) { self.persist_locked(&history)?; }
        Ok(())
    }

    pub fn record_progress(&self, progress: &Value) -> Result<(), String> {
        let Some(task_id) = progress.get("taskId").and_then(Value::as_str) else { return Ok(()); };
        let mut history = self.history.lock().map_err(|_| "Transfer history lock was poisoned.".to_owned())?;
        let Some(snapshot) = history.iter_mut().find(|item| item.get("taskId").and_then(Value::as_str) == Some(task_id)) else {
            return Ok(());
        };
        let Some(object) = snapshot.as_object_mut() else { return Ok(()); };
        let mut changed = false;
        for field in ["receivedBytes", "totalBytes", "totalChunks", "completedChunks"] {
            if let Some(value) = progress.get(field).filter(|value| is_counter(value)) {
                if object.get(field) != Some(value) {
                    object.insert(field.to_owned(), value.clone());
                    changed = true;
                }
            }
        }
        if changed { self.persist_locked(&history)?; }
        Ok(())
    }

    pub fn flush(&self) -> Result<(), String> {
        let history = self.history.lock().map_err(|_| "Transfer history lock was poisoned.".to_owned())?;
        self.persist_locked(&history)
    }

    fn persist(&self) -> Result<(), String> {
        let history = self.history.lock().map_err(|_| "Transfer history lock was poisoned.".to_owned())?;
        self.persist_locked(&history)
    }

    fn persist_locked(&self, history: &[Value]) -> Result<(), String> {
        let parent = self.path.parent().ok_or_else(|| "Transfer history directory is unavailable.".to_owned())?;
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
    for field in ["taskId", "peerId", "fileName", "targetFileName"] {
        if !object.get(field).and_then(Value::as_str).is_some_and(|value| !value.trim().is_empty()) {
            return None;
        }
    }
    if !object.get("status").and_then(Value::as_str).is_some_and(|status| VALID_STATUSES.contains(&status)) {
        return None;
    }
    for field in ["receivedBytes", "totalBytes"] {
        if !object.get(field).is_some_and(is_counter) { return None; }
    }
    if !object.get("detail").is_some_and(Value::is_string) { return None; }

    let mut normalized = Map::new();
    for field in ["taskId", "peerId", "fileName", "targetFileName", "status", "receivedBytes", "totalBytes", "detail"] {
        normalized.insert(field.to_owned(), object.get(field)?.clone());
    }
    let peers = object.get("sourcePeerIds")
        .and_then(Value::as_array)
        .map(|values| values.iter().filter(|value| value.is_string()).cloned().collect::<Vec<_>>())
        .unwrap_or_default();
    normalized.insert("sourcePeerIds".to_owned(), Value::Array(peers));
    for field in ["totalChunks", "completedChunks"] {
        if let Some(value) = object.get(field).filter(|value| is_counter(value)) {
            normalized.insert(field.to_owned(), value.clone());
        }
    }
    Some(Value::Object(normalized))
}

fn is_counter(value: &Value) -> bool {
    value.as_u64().is_some() || value.as_f64().is_some_and(|number| number.is_finite() && number >= 0.0)
}

fn upsert(history: &mut Vec<Value>, snapshot: Value) -> bool {
    let task_id = snapshot.get("taskId").and_then(Value::as_str);
    let Some(task_id) = task_id else { return false; };
    if history.iter().find(|item| item.get("taskId").and_then(Value::as_str) == Some(task_id)) == Some(&snapshot) {
        return false;
    }
    history.retain(|item| item.get("taskId").and_then(Value::as_str) != Some(task_id));
    history.insert(0, snapshot);
    history.truncate(MAX_HISTORY_ITEMS);
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn history_persists_progress_and_recovers_active_tasks_as_paused() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("transfer-history.json");
        let store = TransferHistoryStore::new(path.clone());
        store.load().unwrap();

        store.upsert(serde_json::json!({
            "taskId": "f9a2f1e1-2b72-4b3d-bfcb-75c4e4ad2f22",
            "peerId": "b89d8a4f-6c36-4ad2-8c6b-9d1a7c6b65a4",
            "fileName": "movie.mkv",
            "targetFileName": "movie.mkv",
            "status": "TRANSFERRING",
            "receivedBytes": 48_000,
            "totalBytes": 120_000,
            "detail": "Receiving",
            "sourcePeerIds": ["b89d8a4f-6c36-4ad2-8c6b-9d1a7c6b65a4"],
            "totalChunks": 3,
            "completedChunks": 1
        })).unwrap();
        store.record_progress(&serde_json::json!({
            "taskId": "f9a2f1e1-2b72-4b3d-bfcb-75c4e4ad2f22",
            "receivedBytes": 96_000,
            "completedChunks": 2
        })).unwrap();
        store.flush().unwrap();

        let recovered = TransferHistoryStore::new(path);
        recovered.load().unwrap();
        let entries = recovered.list(Vec::new()).unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0]["status"], "PAUSED");
        assert_eq!(entries[0]["receivedBytes"], 96_000);
        assert_eq!(entries[0]["completedChunks"], 2);
        assert!(entries[0]["detail"].as_str().unwrap().contains("previous app session"));
    }

    #[test]
    fn history_rejects_incomplete_or_invalid_snapshots() {
        assert!(normalize_snapshot(serde_json::json!({
            "taskId": "task",
            "peerId": "peer",
            "fileName": "file.bin",
            "targetFileName": "file.bin",
            "status": "UNKNOWN",
            "receivedBytes": 0,
            "totalBytes": 1,
            "detail": ""
        })).is_none());
    }
}
