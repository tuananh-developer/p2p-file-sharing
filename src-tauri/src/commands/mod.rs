use serde::Serialize;
use tauri::State;

use crate::{AppState, core::discovery::DiscoveredPeerSnapshot};

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AppHealth {
    pub shell: &'static str,
    pub native_core: &'static str,
    pub ready: bool,
}

#[tauri::command]
pub fn app_health() -> AppHealth {
    AppHealth {
        shell: "tauri-2",
        native_core: "rust-native",
        ready: true,
    }
}

#[tauri::command]
pub async fn restart_native_app(
    app: tauri::AppHandle,
    state: State<'_, AppState>,
) {
    // Best-effort graceful cleanup before Tauri relaunches the single-process
    // Rust runtime. stop_peer drains transfers and closes signaling sessions.
    let _ = stop_peer(state).await;
    app.restart();
}

#[tauri::command]
pub async fn get_device_name(state: State<'_, AppState>) -> Result<String, String> {
    Ok(state.device_name.read().await.clone())
}

#[tauri::command]
pub async fn set_device_name(
    device_name: String,
    state: State<'_, AppState>,
) -> Result<String, String> {
    let saved = crate::core::preferences::PreferencesStore::in_user_home()
        .ok_or_else(|| "Could not resolve the current user's home directory.".to_owned())?
        .save_device_name(&device_name)?;

    state
        .peer
        .read()
        .await
        .set_device_name(saved.clone())
        .await?;

    *state.device_name.write().await = saved.clone();
    state
        .discovery
        .lock()
        .await
        .update_device_name(saved.clone())
        .await?;

    Ok(saved)
}


fn server_tls_config(state: &AppState) -> Result<std::sync::Arc<rustls::ServerConfig>, String> {
    let guard = state
        .security
        .lock()
        .map_err(|_| "Peer security state lock is poisoned.".to_owned())?;
    guard
        .as_ref()
        .ok_or_else(|| "Peer security context is not initialized.".to_owned())?
        .server_tls_config()
        .map_err(|error| format!("Could not initialize peer TLS listener: {error}"))
}

fn client_tls_config(state: &AppState) -> Result<std::sync::Arc<rustls::ClientConfig>, String> {
    let guard = state
        .security
        .lock()
        .map_err(|_| "Peer security state lock is poisoned.".to_owned())?;
    guard
        .as_ref()
        .ok_or_else(|| "Peer security context is not initialized.".to_owned())?
        .client_tls_config()
        .map_err(|error| format!("Could not initialize peer TLS client: {error}"))
}

#[tauri::command]
pub async fn start_peer(
    bind_address: Option<String>,
    port: Option<u16>,
    device_name: String,
    state: State<'_, AppState>,
) -> Result<crate::core::peer::PeerSnapshot, String> {
    let tls = server_tls_config(&state)?;
    let snapshot = state
        .peer
        .write()
        .await
        .start(
            bind_address,
            port.unwrap_or_else(crate::core::peer::PeerService::default_port),
            device_name.clone(),
            tls,
        )
        .await?;

    let events = state.discovery_events.clone();
    if let Err(error) = state
        .discovery
        .lock()
        .await
        .start(
            snapshot.peer_id.clone(),
            device_name,
            snapshot.port,
            events,
        )
        .await
    {
        let _ = state.peer.write().await.stop().await;
        return Err(format!("Peer listener started but LAN discovery failed: {error}"));
    }
    Ok(snapshot)
}

#[tauri::command]
pub async fn stop_peer(
    state: State<'_, AppState>,
) -> Result<crate::core::peer::PeerSnapshot, String> {
    // A running download holds a shared PeerService read guard while it drains
    // its workers. Signal cancellation through a second read guard first so
    // the download command can finish and release its guard before we request
    // the exclusive guard needed to stop the listener.
    state.peer.read().await.cancel_active_downloads().await;

    let mut cleanup_errors = Vec::new();
    let internet_session = match state.internet_session.lock() {
        Ok(mut slot) => slot.take(),
        Err(_) => {
            cleanup_errors.push("Internet session state is poisoned.".to_owned());
            None
        }
    };
    if let Some(session) = internet_session {
        if let Err(error) = session.close().await {
            cleanup_errors.push(error);
        }
    }
    match state.internet_send_handles.lock() {
        Ok(mut handles) => handles.clear(),
        Err(_) => cleanup_errors.push("Internet send-handle state is poisoned.".to_owned()),
    }

    state.discovery.lock().await.stop().await;
    let peer_stop = state.peer.write().await.stop().await;
    match (peer_stop, cleanup_errors.is_empty()) {
        (Ok(snapshot), true) => Ok(snapshot),
        (Ok(_), false) => Err(format!(
            "Peer service stopped, but cleanup reported: {}",
            cleanup_errors.join(" | ")
        )),
        (Err(error), true) => Err(error),
        (Err(error), false) => Err(format!(
            "Peer service stop failed: {error}. Additional cleanup errors: {}",
            cleanup_errors.join(" | ")
        )),
    }
}

#[tauri::command]
pub async fn peer_status(
    state: State<'_, AppState>,
) -> Result<crate::core::peer::PeerSnapshot, String> {
    Ok(state.peer.read().await.status())
}

#[tauri::command]
pub async fn list_peers(
    state: State<'_, AppState>,
) -> Result<Vec<crate::core::peer::RemotePeerSnapshot>, String> {
    Ok(state.peer.read().await.list().await)
}

#[tauri::command]
pub async fn connect_peer(
    host: String,
    port: u16,
    expected_peer_id: Option<String>,
    state: State<'_, AppState>,
) -> Result<crate::core::peer::RemotePeerSnapshot, String> {
    let tls = client_tls_config(&state)?;
    state
        .peer
        .read()
        .await
        .connect(host, port, expected_peer_id, tls)
        .await
}

#[tauri::command]
pub async fn disconnect_peer(
    peer_id: String,
    state: State<'_, AppState>,
) -> Result<crate::core::peer::RemotePeerSnapshot, String> {
    state.peer.read().await.disconnect(&peer_id).await
}


#[derive(Debug, Clone, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct InternetSharedFileHandle {
    handle_id: String,
    file_name: String,
    size: u64,
    sha256: String,
}

#[tauri::command]
pub async fn open_internet_shared_file(
    file_name: String,
    state: State<'_, AppState>,
) -> Result<InternetSharedFileHandle, String> {
    let metadata = state.shared_directory.read().await.file_metadata(&file_name)?;
    let handle_id = uuid::Uuid::new_v4().to_string();
    let handle = InternetSharedFileHandle {
        handle_id: handle_id.clone(),
        file_name,
        size: metadata.size,
        sha256: metadata.sha256,
    };
    state.internet_send_handles.lock()
        .map_err(|_| "Internet send-handle state is poisoned.".to_owned())?
        .insert(handle_id, handle.clone());
    Ok(handle)
}

#[tauri::command]
pub async fn read_internet_shared_file_chunk(
    handle_id: String,
    offset: u64,
    length: usize,
    state: State<'_, AppState>,
) -> Result<Vec<u8>, String> {
    const MAX_INTERNET_CHUNK: usize = 48 * 1024;
    const DIRECTORY_CHUNK: usize = 24 * 1024;
    if length == 0 || length > MAX_INTERNET_CHUNK {
        return Err("Internet file chunks must be between 1 and 48 KiB.".to_owned());
    }
    let handle = state.internet_send_handles.lock()
        .map_err(|_| "Internet send-handle state is poisoned.".to_owned())?
        .get(&handle_id).cloned()
        .ok_or_else(|| "The Internet shared-file handle is no longer available.".to_owned())?;
    let end = offset.checked_add(length as u64)
        .ok_or_else(|| "Internet file chunk offset overflowed.".to_owned())?;
    if end > handle.size {
        return Err("The requested Internet file chunk extends beyond the file size.".to_owned());
    }
    let shared = state.shared_directory.read().await;
    let mut bytes = Vec::with_capacity(length);
    let mut cursor = offset;
    while bytes.len() < length {
        let remaining = length - bytes.len();
        let part_len = remaining.min(DIRECTORY_CHUNK);
        let part = shared.read_file_range(&handle.file_name, cursor, part_len)?;
        bytes.extend_from_slice(&part);
        cursor += part_len as u64;
    }
    Ok(bytes)
}

#[tauri::command]
pub fn close_internet_shared_file(
    handle_id: String,
    state: State<'_, AppState>,
) -> Result<(), String> {
    state.internet_send_handles.lock()
        .map_err(|_| "Internet send-handle state is poisoned.".to_owned())?
        .remove(&handle_id);
    Ok(())
}

#[tauri::command]
pub fn get_internet_receive_resume_offset(
    transfer_id: String,
    file_name: String,
    size: u64,
    sha256: String,
    state: State<'_, AppState>,
) -> Result<u64, String> {
    let identity = crate::core::internet_receive::InternetReceiveIdentity {
        transfer_id, file_name, size, sha256,
    };
    let guard = state.internet_receive.lock()
        .map_err(|_| "Internet receive store state is poisoned.".to_owned())?;
    guard.as_ref()
        .ok_or_else(|| "Internet receive storage is not initialized.".to_owned())?
        .inspect(&identity)
}

#[tauri::command]
pub fn begin_internet_receive(
    transfer_id: String,
    file_name: String,
    size: u64,
    sha256: String,
    target_path: String,
    state: State<'_, AppState>,
) -> Result<crate::core::internet_receive::InternetReceiveHandle, String> {
    let identity = crate::core::internet_receive::InternetReceiveIdentity {
        transfer_id, file_name, size, sha256,
    };
    let guard = state.internet_receive.lock()
        .map_err(|_| "Internet receive store state is poisoned.".to_owned())?;
    guard.as_ref()
        .ok_or_else(|| "Internet receive storage is not initialized.".to_owned())?
        .begin(identity, target_path)
}

#[tauri::command]
pub fn write_internet_receive_chunk(
    handle_id: String,
    offset: u64,
    chunk: Vec<u8>,
    state: State<'_, AppState>,
) -> Result<crate::core::internet_receive::InternetReceiveWriteResult, String> {
    let guard = state.internet_receive.lock()
        .map_err(|_| "Internet receive store state is poisoned.".to_owned())?;
    guard.as_ref()
        .ok_or_else(|| "Internet receive storage is not initialized.".to_owned())?
        .write(&handle_id, offset, &chunk)
}

#[tauri::command]
pub fn complete_internet_receive(
    handle_id: String,
    sha256: String,
    state: State<'_, AppState>,
) -> Result<CompletedInternetReceive, String> {
    let guard = state.internet_receive.lock()
        .map_err(|_| "Internet receive store state is poisoned.".to_owned())?;
    let (file_name, size, sha256) = guard.as_ref()
        .ok_or_else(|| "Internet receive storage is not initialized.".to_owned())?
        .complete(&handle_id, &sha256)?;
    Ok(CompletedInternetReceive { file_name, size, sha256 })
}

#[derive(Debug, Clone, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CompletedInternetReceive {
    file_name: String,
    size: u64,
    sha256: String,
}

#[tauri::command]
pub fn abort_internet_receive(
    handle_id: String,
    state: State<'_, AppState>,
) -> Result<(), String> {
    let guard = state.internet_receive.lock()
        .map_err(|_| "Internet receive store state is poisoned.".to_owned())?;
    guard.as_ref()
        .ok_or_else(|| "Internet receive storage is not initialized.".to_owned())?
        .abort(&handle_id)
}

#[tauri::command]
pub fn suspend_internet_receive(
    handle_id: String,
    state: State<'_, AppState>,
) -> Result<(), String> {
    let guard = state.internet_receive.lock()
        .map_err(|_| "Internet receive store state is poisoned.".to_owned())?;
    guard.as_ref()
        .ok_or_else(|| "Internet receive storage is not initialized.".to_owned())?
        .suspend(&handle_id)
}

#[tauri::command]
pub async fn list_remote_files(
    peer_id: String,
    state: State<'_, AppState>,
) -> Result<Vec<crate::core::peer::RemoteFileSearchResult>, String> {
    state.peer.read().await.list_remote_files(&peer_id).await
}

#[tauri::command]
pub async fn download_peer_file(
    task_id: String,
    peer_id: String,
    file_name: String,
    destination_directory: String,
    state: State<'_, AppState>,
) -> Result<crate::core::peer::DownloadedFileSnapshot, String> {
    state
        .peer
        .read()
        .await
        .download_file_with_progress(
            task_id,
            &peer_id,
            &file_name,
            &destination_directory,
            Some(state.transfer_events.clone()),
        )
        .await
}

#[tauri::command]
pub async fn download_peer_files(
    task_id: String,
    peer_ids: Vec<String>,
    file_name: String,
    destination_directory: String,
    state: State<'_, AppState>,
) -> Result<crate::core::peer::DownloadedFileSnapshot, String> {
    state
        .peer
        .read()
        .await
        .download_files_with_progress(
            task_id,
            peer_ids,
            &file_name,
            &destination_directory,
            Some(state.transfer_events.clone()),
        )
        .await
}

#[tauri::command]
pub async fn cancel_peer_download(
    task_id: String,
    state: State<'_, AppState>,
) -> Result<(), String> {
    state.peer.read().await.cancel_download(&task_id).await
}


#[tauri::command]
pub async fn create_native_internet_session(
    signaling_url: String,
    ice_transport_policy: String,
    state: State<'_, AppState>,
) -> Result<String, String> {
    let peer_id = state.peer.read().await.local_peer_id()
        .ok_or_else(|| "Start the local peer service before creating an Internet invite.".to_owned())?;
    let (session, invite) = crate::core::native_internet::NativeInternetSession::create(
        &peer_id,
        &signaling_url,
        &ice_transport_policy,
        state.shared_directory.clone(),
        state.internet_receive.clone(),
        state.internet_events.clone(),
    ).await?;
    let previous = {
        let mut slot = state.internet_session.lock()
            .map_err(|_| "Internet session state is poisoned.".to_owned())?;
        slot.replace(session)
    };
    if let Some(previous) = previous {
        let _ = previous.close().await;
    }
    Ok(invite)
}

#[tauri::command]
pub async fn join_native_internet_session(
    invite_code: String,
    state: State<'_, AppState>,
) -> Result<(), String> {
    let peer_id = state.peer.read().await.local_peer_id()
        .ok_or_else(|| "Start the local peer service before joining an Internet invite.".to_owned())?;
    let session = crate::core::native_internet::NativeInternetSession::join(
        &peer_id,
        &invite_code,
        state.shared_directory.clone(),
        state.internet_receive.clone(),
        state.internet_events.clone(),
    ).await?;
    let previous = {
        let mut slot = state.internet_session.lock()
            .map_err(|_| "Internet session state is poisoned.".to_owned())?;
        slot.replace(session)
    };
    if let Some(previous) = previous {
        let _ = previous.close().await;
    }
    Ok(())
}

#[tauri::command]
pub async fn confirm_native_internet_safety_code(
    state: State<'_, AppState>,
) -> Result<crate::core::native_internet::InternetSessionSnapshot, String> {
    let session = state.internet_session.lock()
        .map_err(|_| "Internet session state is poisoned.".to_owned())?
        .clone()
        .ok_or_else(|| "There is no active Internet session.".to_owned())?;
    session.confirm_safety_code().await
}

#[tauri::command]
pub async fn get_native_internet_session_snapshot(
    state: State<'_, AppState>,
) -> Result<crate::core::native_internet::InternetSessionSnapshot, String> {
    let session = state.internet_session.lock()
        .map_err(|_| "Internet session state is poisoned.".to_owned())?
        .clone()
        .ok_or_else(|| "There is no active Internet session.".to_owned())?;
    Ok(session.snapshot().await)
}

#[tauri::command]
pub async fn close_native_internet_session(
    state: State<'_, AppState>,
) -> Result<(), String> {
    let session = state.internet_session.lock()
        .map_err(|_| "Internet session state is poisoned.".to_owned())?
        .take();
    if let Some(session) = session { session.close().await?; }
    Ok(())
}

#[tauri::command]
pub async fn send_native_internet_file(
    file_name: String,
    state: State<'_, AppState>,
) -> Result<(), String> {
    let session = state.internet_session.lock()
        .map_err(|_| "Internet session state is poisoned.".to_owned())?
        .clone()
        .ok_or_else(|| "There is no active Internet session.".to_owned())?;
    session.send_file(&file_name).await
}

#[tauri::command]
pub async fn accept_native_internet_file(
    target_path: String,
    state: State<'_, AppState>,
) -> Result<crate::core::internet_receive::InternetReceiveHandle, String> {
    let session = state.internet_session.lock()
        .map_err(|_| "Internet session state is poisoned.".to_owned())?
        .clone()
        .ok_or_else(|| "There is no active Internet session.".to_owned())?;
    session.accept_incoming_file(&target_path).await
}

#[tauri::command]
pub async fn reject_native_internet_file(
    state: State<'_, AppState>,
) -> Result<(), String> {
    let session = state.internet_session.lock()
        .map_err(|_| "Internet session state is poisoned.".to_owned())?
        .clone()
        .ok_or_else(|| "There is no active Internet session.".to_owned())?;
    session.reject_incoming_file().await
}

#[tauri::command]
pub async fn cancel_native_internet_transfer(
    state: State<'_, AppState>,
) -> Result<(), String> {
    let session = state.internet_session.lock()
        .map_err(|_| "Internet session state is poisoned.".to_owned())?
        .clone()
        .ok_or_else(|| "There is no active Internet session.".to_owned())?;
    session.cancel_transfer().await
}

#[tauri::command]
pub async fn list_peer_upload_transfers(
    state: State<'_, AppState>,
) -> Result<Vec<crate::core::peer::UploadTransferSnapshot>, String> {
    Ok(state.peer.read().await.list_upload_transfers().await)
}

#[tauri::command]
pub async fn cancel_peer_upload_transfer(
    transfer_id: String,
    peer_id: String,
    state: State<'_, AppState>,
) -> Result<crate::core::peer::UploadTransferSnapshot, String> {
    state.peer.read().await.cancel_upload_transfer(&transfer_id, &peer_id).await
}

#[tauri::command]
pub async fn list_resumable_peer_downloads(
    destination_directory: String,
    state: State<'_, AppState>,
) -> Result<Vec<crate::core::resume::ResumableDownloadSnapshot>, String> {
    state
        .peer
        .read()
        .await
        .list_resumable_downloads(&destination_directory)
}

#[tauri::command]
pub async fn resume_peer_download(
    task_id: String,
    peer_ids: Vec<String>,
    destination_directory: String,
    state: State<'_, AppState>,
) -> Result<crate::core::peer::DownloadedFileSnapshot, String> {
    state
        .peer
        .read()
        .await
        .resume_download_with_progress(
            task_id,
            peer_ids,
            &destination_directory,
            Some(state.transfer_events.clone()),
        )
        .await
}

#[tauri::command]
pub async fn search_peer_files(
    keyword: String,
    state: State<'_, AppState>,
) -> Result<crate::core::peer::PeerFileSearchResponse, String> {
    if keyword.chars().count() > 256 {
        return Err("Search keyword must not exceed 256 characters.".to_owned());
    }
    Ok(state.peer.read().await.search_files(&keyword).await)
}

#[tauri::command]
pub async fn start_lan_discovery(
    peer_id: String,
    device_name: String,
    port: u16,
    state: State<'_, AppState>,
) -> Result<Vec<DiscoveredPeerSnapshot>, String> {
    let events = state.discovery_events.clone();
    let mut service = state.discovery.lock().await;
    service.start(peer_id, device_name, port, events).await?;
    Ok(service.list().await)
}

#[tauri::command]
pub async fn stop_lan_discovery(state: State<'_, AppState>) -> Result<(), String> {
    state.discovery.lock().await.stop().await;
    Ok(())
}

#[tauri::command]
pub async fn list_lan_discovered_peers(
    state: State<'_, AppState>,
) -> Result<Vec<DiscoveredPeerSnapshot>, String> {
    Ok(state.discovery.lock().await.list().await)
}

#[tauri::command]
pub async fn update_lan_discovery_device_name(
    device_name: String,
    state: State<'_, AppState>,
) -> Result<(), String> {
    state
        .discovery
        .lock()
        .await
        .update_device_name(device_name)
        .await
}

#[tauri::command]
pub async fn set_shared_directory(
    path: String,
    state: State<'_, AppState>,
) -> Result<crate::core::shared_directory::SharedDirectorySnapshot, String> {
    state.shared_directory.write().await.set_directory(path)
}

#[tauri::command]
pub async fn get_shared_directory(
    state: State<'_, AppState>,
) -> Result<crate::core::shared_directory::SharedDirectorySnapshot, String> {
    Ok(state.shared_directory.read().await.snapshot())
}

#[tauri::command]
pub async fn list_local_shared_files(
    state: State<'_, AppState>,
) -> Result<Vec<crate::core::shared_directory::SharedFileSnapshot>, String> {
    state.shared_directory.read().await.list_files()
}

#[tauri::command]
pub fn security_status(
    state: State<'_, AppState>,
) -> Result<crate::core::security::SecuritySnapshot, String> {
    let guard = state
        .security
        .lock()
        .map_err(|_| "Peer security state lock is poisoned.".to_owned())?;
    guard
        .as_ref()
        .map(crate::core::security::SecurityContext::snapshot)
        .ok_or_else(|| "Peer security context is not initialized.".to_owned())
}

#[tauri::command]
pub fn trust_peer(
    fingerprint: String,
    state: State<'_, AppState>,
) -> Result<crate::core::security::SecuritySnapshot, String> {
    let mut guard = state
        .security
        .lock()
        .map_err(|_| "Peer security state lock is poisoned.".to_owned())?;
    let security = guard
        .as_mut()
        .ok_or_else(|| "Peer security context is not initialized.".to_owned())?;
    security
        .trust_fingerprint(&fingerprint)
        .map_err(|error| error.to_string())
}

#[tauri::command]
pub fn untrust_peer(
    fingerprint: String,
    state: State<'_, AppState>,
) -> Result<crate::core::security::SecuritySnapshot, String> {
    let mut guard = state
        .security
        .lock()
        .map_err(|_| "Peer security state lock is poisoned.".to_owned())?;
    let security = guard
        .as_mut()
        .ok_or_else(|| "Peer security context is not initialized.".to_owned())?;
    security
        .remove_trusted_fingerprint(&fingerprint)
        .map_err(|error| error.to_string())
}
