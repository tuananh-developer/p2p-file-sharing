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
        native_core: "migration-in-progress",
        ready: true,
    }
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
