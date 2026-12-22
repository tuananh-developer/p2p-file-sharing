use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::Semaphore;
use tokio::task::JoinSet;

use time::{format_description::well_known::Rfc3339, OffsetDateTime};

mod discovery;
mod download_directories;
mod internet_files;
mod transfer_history;
mod upload_history;
use transfer_history::TransferHistoryStore;
use upload_history::UploadHistoryStore;
use discovery::{DiscoveredPeerSnapshot, DiscoveryService};
use download_directories::DownloadDirectoryStore;
use internet_files::{InternetFileStore, InternetReceiveCompleteResult, InternetReceiveHandle, InternetReceiveWriteResult, InternetSharedFileHandle};
use p2p_core::model::{
    FileSearchError, FileSearchResponse, PeerSnapshot, RemoteFileSearchResult, RemotePeerSnapshot,
    SecuritySnapshot, SharedDirectorySnapshot, SharedFileSnapshot, TransferSnapshot,
    DownloadAccepted,
};
use p2p_core::peer::PeerService;
use p2p_core::{TransferEvent, TransferManager, TransferService};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tauri::{AppHandle, Emitter, Manager, State};
use uuid::Uuid;

#[derive(Clone)]
struct AppState {
    peer: PeerService,
    transfers: TransferManager,
    config: Arc<Mutex<AppConfig>>,
    config_path: Arc<PathBuf>,
    peer_id: Uuid,
    discovery: Arc<DiscoveryService>,
    internet: Arc<InternetFileStore>,
    history: Arc<TransferHistoryStore>,
    upload_history: Arc<UploadHistoryStore>,
    download_directories: Arc<DownloadDirectoryStore>,
}

#[derive(Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct AppConfig {
    shared_directory: Option<String>,
    device_name: Option<String>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct BackendStatusSnapshot {
    status: &'static str,
    runtime: &'static str,
}

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct BackendEvent {
    event: String,
    data: Value,
}

impl AppState {
    fn initialize(app: &tauri::App) -> Result<Self, Box<dyn std::error::Error>> {
        let app_data = app.path().app_data_dir()?;
        fs::create_dir_all(&app_data)?;
        let config_path = app_data.join("app-config.json");
        let config = read_config(&config_path);
        let peer = PeerService::new_with_persisted_identity(app_data.join("security"))
            .map_err(|error| std::io::Error::other(error.to_string()))?;
        let peer_id = peer.peer_id();

        if let Some(directory) = config.shared_directory.as_deref() {
            let _ = peer.set_shared_directory(directory);
        }
        if let Some(name) = config.device_name.as_deref() {
            tauri::async_runtime::block_on(peer.set_device_name(name))
                .map_err(|error| std::io::Error::other(error.to_string()))?;
        }

        let transfers = TransferManager::new(TransferService::new(peer.clone()));
        let app_handle = app.handle().clone();
        let discovery = Arc::new(DiscoveryService::new(peer.clone(), Arc::new(move |event, data| {
            let payload = BackendEvent { event, data };
            let _ = app_handle.emit("p2p:event", payload);
        })));
        let internet = Arc::new(InternetFileStore::new(app_data.join("internet-transfer-resume")));
        let history = Arc::new(TransferHistoryStore::new(app_data.join("transfer-history.json")));
        let _ = history.load();
        let upload_history = Arc::new(UploadHistoryStore::new(app_data.join("upload-history.json")));
        let _ = upload_history.load();
        let download_directories = Arc::new(DownloadDirectoryStore::new(app_data.join("download-directories.json")));
        let _ = download_directories.load();
        Ok(Self {
            peer,
            transfers,
            config: Arc::new(Mutex::new(config)),
            config_path: Arc::new(config_path),
            peer_id,
            discovery,
            internet,
            history,
            upload_history,
            download_directories,
        })
    }

    fn persist_config(&self) -> Result<(), String> {
        let config = self.config.lock().map_err(|_| "App configuration lock was poisoned.".to_owned())?.clone();
        let content = serde_json::to_vec_pretty(&config).map_err(|error| error.to_string())?;
        fs::write(self.config_path.as_ref(), content).map_err(|error| error.to_string())
    }
}

fn read_config(path: &Path) -> AppConfig {
    fs::read(path).ok()
        .and_then(|bytes| serde_json::from_slice(&bytes).ok())
        .unwrap_or_default()
}

fn parse_peer_id(value: &str) -> Result<Uuid, String> {
    Uuid::parse_str(value).map_err(|_| "Invalid peer ID.".to_owned())
}

fn parse_task_id(value: &str) -> Result<Uuid, String> {
    Uuid::parse_str(value).map_err(|_| "Invalid transfer task ID.".to_owned())
}

fn download_directory(app: &AppHandle, requested: Option<String>) -> Result<PathBuf, String> {
    let path = match requested {
        Some(path) if !path.trim().is_empty() => PathBuf::from(path),
        _ => app.path().download_dir().map_err(|error| error.to_string())?,
    };
    fs::create_dir_all(&path).map_err(|error| error.to_string())?;
    fs::canonicalize(path).map_err(|error| error.to_string())
}

fn emit_peer_events(app: AppHandle, peer: PeerService, upload_history: Arc<UploadHistoryStore>) {
    tauri::async_runtime::spawn(async move {
        let mut events = peer.subscribe_events();
        loop {
            match events.recv().await {
                Ok(event) => {
                    if event.name == "uploadTransferStatusChanged" || event.name == "uploadTransferProgress" {
                        let history = Arc::clone(&upload_history);
                        let snapshot = event.data.clone();
                        let _ = tauri::async_runtime::spawn_blocking(move || history.upsert(snapshot)).await;
                    }
                    let payload = BackendEvent { event: event.name, data: event.data };
                    let _ = app.emit("p2p:event", payload);
                }
                Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
            }
        }
    });
}

fn emit_transfer_events(app: AppHandle, transfers: TransferManager, history: Arc<TransferHistoryStore>) {
    tauri::async_runtime::spawn(async move {
        let mut events = transfers.subscribe();
        loop {
            let event = match events.recv().await {
                Ok(event) => event,
                Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
            };
            let payload = match event {
                TransferEvent::StatusChanged(snapshot) => {
                    let data = serde_json::to_value(snapshot).unwrap_or(Value::Null);
                    let history = Arc::clone(&history);
                    let persisted = data.clone();
                    let _ = tauri::async_runtime::spawn_blocking(move || history.upsert(persisted)).await;
                    BackendEvent {
                        event: "transferStatusChanged".to_owned(),
                        data,
                    }
                },
                TransferEvent::Progress {
                    task_id, received_bytes, total_bytes, completed_chunks, total_chunks, percent,
                } => {
                    let data = json!({
                        "taskId": task_id.to_string(),
                        "receivedBytes": received_bytes,
                        "totalBytes": total_bytes,
                        "completedChunks": completed_chunks,
                        "totalChunks": total_chunks,
                        "percent": percent,
                    });
                    let history = Arc::clone(&history);
                    let persisted = data.clone();
                    let _ = tauri::async_runtime::spawn_blocking(move || history.record_progress(&persisted)).await;
                    BackendEvent {
                        event: "transferProgress".to_owned(),
                        data,
                    }
                },
                TransferEvent::ActivityLogged { message, level } => {
                    let timestamp = OffsetDateTime::now_utc()
                        .format(&Rfc3339)
                        .unwrap_or_default();
                    BackendEvent {
                        event: "activityLogged".to_owned(),
                        data: json!({
                            "id": Uuid::new_v4().to_string(),
                            "timestamp": timestamp,
                            "category": "TRANSFER",
                            "message": message,
                            "level": level,
                        }),
                    }
                },
            };
            let _ = app.emit("p2p:event", payload);
        }
    });
}

#[tauri::command]
fn backend_get_status() -> BackendStatusSnapshot {
    BackendStatusSnapshot { status: "READY", runtime: "TAURI_IN_PROCESS" }
}

#[tauri::command(rename_all = "camelCase")]
async fn peer_start(state: State<'_, AppState>, bind_address: Option<String>, port: i32) -> Result<PeerSnapshot, String> {
    let snapshot = state.peer.start_peer(bind_address.as_deref(), port).await.map_err(|error| error.to_string())?;
    // LAN discovery is best-effort: direct TCP connections remain available
    // even if this machine cannot bind the discovery UDP port.
    let _ = state.discovery.start(state.peer_id, state.peer.get_device_name(), snapshot.port).await;
    Ok(snapshot)
}

#[tauri::command]
async fn peer_stop(state: State<'_, AppState>) -> Result<PeerSnapshot, String> {
    let paused = state.transfers.pause_all_and_await(Duration::from_secs(5)).await
        .map_err(|error| error.to_string())?;
    if !paused {
        return Err("Active transfers did not pause before peer shutdown.".to_owned());
    }
    state.discovery.stop().await;
    state.peer.stop_peer().await.map_err(|error| error.to_string())
}

#[tauri::command]
fn peer_get_status(state: State<'_, AppState>) -> PeerSnapshot {
    state.peer.get_peer_status()
}

#[tauri::command]
async fn peer_list(state: State<'_, AppState>) -> Result<Vec<RemotePeerSnapshot>, String> {
    Ok(state.peer.list_peers().await)
}

#[tauri::command]
async fn peer_discovered_list(state: State<'_, AppState>) -> Result<Vec<DiscoveredPeerSnapshot>, String> {
    Ok(state.discovery.list().await)
}

#[tauri::command(rename_all = "camelCase")]
async fn peer_connect(state: State<'_, AppState>, host: String, port: i32) -> Result<RemotePeerSnapshot, String> {
    state.peer.connect_peer(&host, port).await.map_err(|error| error.to_string())
}

#[tauri::command(rename_all = "camelCase")]
async fn peer_disconnect(state: State<'_, AppState>, peer_id: String) -> Result<RemotePeerSnapshot, String> {
    let peer_id = parse_peer_id(&peer_id)?;
    state.peer.disconnect_peer(peer_id).await.map_err(|error| error.to_string())
}

#[tauri::command]
fn peer_get_device_name(state: State<'_, AppState>) -> String {
    state.peer.get_device_name()
}

#[tauri::command]
async fn peer_set_device_name(state: State<'_, AppState>, name: String) -> Result<String, String> {
    let name = state.peer.set_device_name(&name).await.map_err(|error| error.to_string())?;
    state.discovery.update_device_name(&name).await;
    {
        let mut config = state.config.lock().map_err(|_| "App configuration lock was poisoned.".to_owned())?;
        config.device_name = Some(name.clone());
    }
    state.persist_config()?;
    Ok(name)
}

#[tauri::command]
fn security_get_status(state: State<'_, AppState>) -> SecuritySnapshot {
    state.peer.get_security_snapshot()
}

#[tauri::command]
async fn security_revoke_peer(
    state: State<'_, AppState>,
    peer_id: String,
) -> Result<SecuritySnapshot, String> {
    let peer_id = Uuid::parse_str(&peer_id)
        .map_err(|error| format!("Invalid peer ID: {error}"))?;
    state.peer.revoke_trusted_peer(peer_id).await.map_err(|error| error.to_string())
}

#[tauri::command(rename_all = "camelCase")]
async fn security_forget_peer(
    state: State<'_, AppState>,
    peer_id: String,
) -> Result<SecuritySnapshot, String> {
    let peer_id = Uuid::parse_str(&peer_id)
        .map_err(|error| format!("Invalid peer ID: {error}"))?;
    state.peer.forget_trusted_peer(peer_id).await.map_err(|error| error.to_string())
}

#[tauri::command]
fn security_restore_peer(
    state: State<'_, AppState>,
    peer_id: String,
) -> Result<SecuritySnapshot, String> {
    let peer_id = Uuid::parse_str(&peer_id)
        .map_err(|error| format!("Invalid peer ID: {error}"))?;
    state.peer.restore_revoked_peer(peer_id).map_err(|error| error.to_string())
}

#[tauri::command]
fn share_set_directory(state: State<'_, AppState>, path: String) -> Result<SharedDirectorySnapshot, String> {
    let snapshot = state.peer.set_shared_directory(&path).map_err(|error| error.to_string())?;
    {
        let mut config = state.config.lock().map_err(|_| "App configuration lock was poisoned.".to_owned())?;
        config.shared_directory = snapshot.path.clone();
    }
    state.persist_config()?;
    Ok(snapshot)
}

#[tauri::command]
fn share_get_directory(state: State<'_, AppState>) -> SharedDirectorySnapshot {
    state.peer.get_shared_directory()
}

#[tauri::command]
fn share_list_local_files(state: State<'_, AppState>) -> Result<Vec<SharedFileSnapshot>, String> {
    state.peer.list_local_shared_files().map_err(|error| error.to_string())
}

#[tauri::command(rename_all = "camelCase")]
async fn files_list_remote(state: State<'_, AppState>, peer_id: String) -> Result<Vec<RemoteFileSearchResult>, String> {
    state.peer.list_remote_files(parse_peer_id(&peer_id)?).await.map_err(|error| error.to_string())
}

#[tauri::command]
async fn files_search(state: State<'_, AppState>, keyword: String) -> Result<FileSearchResponse, String> {
    // UDP announcements are only discovery hints. Search first opens an
    // authenticated TLS session to every discovered endpoint and checks that
    // its protocol identity matches the announced stable peer ID.
    let discovered = state.discovery.list().await;
    let permits = Arc::new(Semaphore::new(12));
    let mut connect_tasks = JoinSet::new();

    for candidate in discovered {
        let expected_peer_id = match Uuid::parse_str(&candidate.peer_id) {
            Ok(peer_id) => peer_id,
            Err(_) => continue,
        };
        let peer = state.peer.clone();
        let permits = Arc::clone(&permits);
        let host = candidate.host;
        let port = candidate.port;
        connect_tasks.spawn(async move {
            let _permit = permits.acquire_owned().await;
            let result = peer.connect_discovered_peer(expected_peer_id, &host, port).await;
            (expected_peer_id, result)
        });
    }

    let mut connection_errors = Vec::new();
    while let Some(outcome) = connect_tasks.join_next().await {
        match outcome {
            Ok((peer_id, Ok(_))) => {
                let _ = peer_id;
            }
            Ok((peer_id, Err(error))) => connection_errors.push(FileSearchError {
                peer_id: Some(peer_id),
                code: error.code().to_owned(),
                message: error.message().to_owned(),
            }),
            Err(error) => connection_errors.push(FileSearchError {
                peer_id: None,
                code: "PEER_CONNECT_TASK_FAILED".to_owned(),
                message: format!("A discovered peer connection task failed: {error}"),
            }),
        }
    }

    // Search all active connections, including peers connected manually or
    // discovered in an earlier scan. One unavailable peer never discards
    // results returned by the other devices.
    let mut response = state.peer.search_files(Some(&keyword), None).await
        .map_err(|error| error.to_string())?;
    response.errors.extend(connection_errors);
    Ok(response)
}

#[tauri::command(rename_all = "camelCase")]
async fn transfer_download(
    app: AppHandle,
    state: State<'_, AppState>,
    peer_id: String,
    file_name: String,
    destination_dir: Option<String>,
) -> Result<DownloadAccepted, String> {
    let directory = download_directory(&app, destination_dir)?;
    let directory = state.download_directories.remember(&directory)?;
    state.transfers.download(parse_peer_id(&peer_id)?, &file_name, &directory).map_err(|error| error.to_string())
}

#[tauri::command(rename_all = "camelCase")]
async fn transfer_download_multi(
    app: AppHandle,
    state: State<'_, AppState>,
    peer_ids: Vec<String>,
    file_name: String,
    destination_dir: Option<String>,
) -> Result<DownloadAccepted, String> {
    let directory = download_directory(&app, destination_dir)?;
    let directory = state.download_directories.remember(&directory)?;
    let peers = peer_ids.iter().map(|peer| parse_peer_id(peer)).collect::<Result<Vec<_>, _>>()?;
    state.transfers.download_from_peers(&peers, &file_name, &directory).map_err(|error| error.to_string())
}

#[tauri::command(rename_all = "camelCase")]
async fn transfer_cancel(state: State<'_, AppState>, task_id: String) -> Result<TransferSnapshot, String> {
    state.transfers.cancel(parse_task_id(&task_id)?).await.map_err(|error| error.to_string())
}

#[tauri::command]
fn transfer_list(state: State<'_, AppState>) -> Result<Vec<Value>, String> {
    let live = state.transfers.list_transfers().map_err(|error| error.to_string())?;
    let live = live.into_iter()
        .map(|snapshot| serde_json::to_value(snapshot).unwrap_or(Value::Null))
        .collect::<Vec<_>>();
    state.history.list(live)
}

#[tauri::command]
fn download_directories_list(state: State<'_, AppState>) -> Result<Vec<String>, String> {
    Ok(state.download_directories.list()?.into_iter()
        .map(|path| path.to_string_lossy().to_string())
        .collect())
}

#[tauri::command(rename_all = "camelCase")]
fn transfer_list_resumable(
    app: AppHandle,
    state: State<'_, AppState>,
    directory: Option<String>,
) -> Result<Vec<Value>, String> {
    let directories = match directory {
        Some(requested) => {
            let selected = download_directory(&app, Some(requested))?;
            state.download_directories.remember(&selected)?;
            state.download_directories.list()?
        }
        None => state.download_directories.list()?,
    };
    let mut snapshots = Vec::new();
    for directory in directories {
        if !directory.is_dir() {
            continue;
        }
        let Ok(downloads) = state.transfers.list_resumable_downloads(&directory) else {
            continue;
        };
        for download in downloads {
            let mut snapshot = serde_json::to_value(download).map_err(|error| error.to_string())?;
            if let Some(object) = snapshot.as_object_mut() {
                object.insert(
                    "destinationDir".to_owned(),
                    Value::String(directory.to_string_lossy().to_string()),
                );
            }
            snapshots.push(snapshot);
        }
    }
    Ok(snapshots)
}

#[tauri::command(rename_all = "camelCase")]
async fn transfer_resume(
    app: AppHandle,
    state: State<'_, AppState>,
    task_id: String,
    peer_ids: Vec<String>,
    directory: Option<String>,
) -> Result<DownloadAccepted, String> {
    let directory = download_directory(&app, directory)?;
    let directory = state.download_directories.remember(&directory)?;
    let peers = peer_ids.iter().map(|peer| parse_peer_id(peer)).collect::<Result<Vec<_>, _>>()?;
    state.transfers.resume(parse_task_id(&task_id)?, &peers, &directory).map_err(|error| error.to_string())
}

#[tauri::command]
async fn upload_transfer_list(state: State<'_, AppState>) -> Result<Vec<Value>, String> {
    state.upload_history.list(state.peer.list_upload_transfers().await)
}

#[tauri::command(rename_all = "camelCase")]
async fn internet_open_shared_file(
    state: State<'_, AppState>,
    file_name: String,
) -> Result<InternetSharedFileHandle, String> {
    let shared = state.peer.get_shared_directory();
    let store = Arc::clone(&state.internet);
    tauri::async_runtime::spawn_blocking(move || store.open_shared_file(shared.path, &file_name))
        .await.map_err(|error| error.to_string())?
}

#[tauri::command(rename_all = "camelCase")]
async fn internet_read_shared_file_chunk(
    state: State<'_, AppState>,
    handle_id: String,
    offset: u64,
    length: usize,
) -> Result<String, String> {
    use base64::Engine;
    let store = Arc::clone(&state.internet);
    let bytes = tauri::async_runtime::spawn_blocking(move || store.read_shared_file_chunk(&handle_id, offset, length))
        .await.map_err(|error| error.to_string())??;
    Ok(base64::engine::general_purpose::STANDARD.encode(bytes))
}

#[tauri::command(rename_all = "camelCase")]
fn internet_close_shared_file(state: State<'_, AppState>, handle_id: String) {
    state.internet.close_shared_file(&handle_id);
}

#[tauri::command(rename_all = "camelCase")]
async fn internet_get_resume_offset(
    state: State<'_, AppState>,
    transfer_id: String,
    file_name: String,
    size: u64,
    sha256: String,
) -> Result<u64, String> {
    let store = Arc::clone(&state.internet);
    tauri::async_runtime::spawn_blocking(move || store.get_resume_offset(&transfer_id, &file_name, size, &sha256))
        .await.map_err(|error| error.to_string())?
}

#[tauri::command(rename_all = "camelCase")]
async fn internet_begin_receive(
    state: State<'_, AppState>,
    transfer_id: String,
    file_name: String,
    size: u64,
    sha256: String,
    target_path: String,
) -> Result<InternetReceiveHandle, String> {
    let store = Arc::clone(&state.internet);
    tauri::async_runtime::spawn_blocking(move || store.begin_receive(&transfer_id, &file_name, size, &sha256, &target_path))
        .await.map_err(|error| error.to_string())?
}

#[tauri::command(rename_all = "camelCase")]
async fn internet_write_received_chunk(
    state: State<'_, AppState>,
    handle_id: String,
    offset: u64,
    chunk_base64: String,
) -> Result<InternetReceiveWriteResult, String> {
    use base64::Engine;
    let chunk = base64::engine::general_purpose::STANDARD.decode(chunk_base64)
        .map_err(|_| "The incoming file chunk is not valid base64.".to_owned())?;
    let store = Arc::clone(&state.internet);
    tauri::async_runtime::spawn_blocking(move || store.write_received_chunk(&handle_id, offset, &chunk))
        .await.map_err(|error| error.to_string())?
}

#[tauri::command(rename_all = "camelCase")]
async fn internet_complete_receive(
    state: State<'_, AppState>,
    handle_id: String,
    sha256: String,
) -> Result<InternetReceiveCompleteResult, String> {
    let store = Arc::clone(&state.internet);
    tauri::async_runtime::spawn_blocking(move || store.complete_receive(&handle_id, &sha256))
        .await.map_err(|error| error.to_string())?
}

#[tauri::command(rename_all = "camelCase")]
async fn internet_abort_receive(state: State<'_, AppState>, handle_id: String) -> Result<(), String> {
    let store = Arc::clone(&state.internet);
    tauri::async_runtime::spawn_blocking(move || store.abort_receive(&handle_id))
        .await.map_err(|error| error.to_string())?
}

#[tauri::command(rename_all = "camelCase")]
async fn internet_suspend_receive(state: State<'_, AppState>, handle_id: String) -> Result<(), String> {
    let store = Arc::clone(&state.internet);
    tauri::async_runtime::spawn_blocking(move || store.suspend_receive(&handle_id))
        .await.map_err(|error| error.to_string())?
}

#[tauri::command(rename_all = "camelCase")]
async fn upload_transfer_cancel(
    state: State<'_, AppState>,
    transfer_id: String,
    peer_id: String,
) -> Result<Value, String> {
    let snapshot = state.peer.cancel_upload_transfer(parse_peer_id(&peer_id)?, parse_task_id(&transfer_id)?)
        .await.map_err(|error| error.to_string())?;
    state.upload_history.upsert(snapshot.clone())?;
    Ok(snapshot)
}

#[tauri_runtime_cef::cef_entry_point]
fn main() {
    tauri::Builder::default()
        .runtime(tauri_runtime_cef::Cef::default())
        .plugin(tauri_plugin_dialog::init())
        .setup(|app| {
            let state = AppState::initialize(app)?;
            let peer = state.peer.clone();
            let transfers = state.transfers.clone();
            let history = state.history.clone();
            let upload_history = state.upload_history.clone();
            app.manage(state);
            emit_peer_events(app.handle().clone(), peer, upload_history);
            emit_transfer_events(app.handle().clone(), transfers, history);
            Ok(())
        })
        .invoke_handler(tauri::generate_handler![
            backend_get_status,
            peer_start,
            peer_stop,
            peer_get_status,
            peer_list,
            peer_discovered_list,
            peer_connect,
            peer_disconnect,
            peer_get_device_name,
            peer_set_device_name,
            security_get_status,
            security_revoke_peer,
            security_forget_peer,
            security_restore_peer,
            share_set_directory,
            share_get_directory,
            share_list_local_files,
            files_list_remote,
            files_search,
            transfer_download,
            transfer_download_multi,
            transfer_cancel,
            transfer_list,
            download_directories_list,
            transfer_list_resumable,
            transfer_resume,
            upload_transfer_list,
            upload_transfer_cancel,
            internet_open_shared_file,
            internet_read_shared_file_chunk,
            internet_close_shared_file,
            internet_get_resume_offset,
            internet_begin_receive,
            internet_write_received_chunk,
            internet_complete_receive,
            internet_abort_receive,
            internet_suspend_receive
        ])
        .build(tauri::generate_context!())
        .expect("error while building Tauri application")
        .run(|app_handle, event| {
            if matches!(event, tauri::RunEvent::Exit) {
                if let Some(state) = app_handle.try_state::<AppState>() {
                    let transfers = state.transfers.clone();
                    let peer = state.peer.clone();
                    let discovery = state.discovery.clone();
                    let internet = state.internet.clone();
                    let history = state.history.clone();
                    let upload_history = state.upload_history.clone();
                    tauri::async_runtime::block_on(async move {
                        let _ = internet.suspend_all();
                        internet.close_all_shared_files();
                        let _ = transfers.shutdown(Duration::from_secs(5)).await;
                        discovery.stop().await;
                        let _ = peer.stop_peer().await;
                        let snapshots = transfers.list_transfers().unwrap_or_default().into_iter()
                            .map(|snapshot| serde_json::to_value(snapshot).unwrap_or(Value::Null))
                            .collect::<Vec<_>>();
                        let _ = tauri::async_runtime::spawn_blocking(move || {
                            let _ = history.list(snapshots);
                            let _ = history.flush();
                            upload_history.flush()
                        }).await;
                    });
                }
            }
        });
}
