mod commands;
mod core;

use std::sync::Mutex as StdMutex;

use tauri::Manager;
use tokio::sync::{Mutex, RwLock};

#[derive(Default)]
pub struct AppState {
    pub discovery: Mutex<core::discovery::PeerDiscoveryService>,
    pub shared_directory: RwLock<core::shared_directory::SharedDirectoryService>,
    pub security: StdMutex<Option<core::security::SecurityContext>>,
}

pub fn run() {
    tauri::Builder::default()
        .plugin(tauri_plugin_dialog::init())
        .manage(AppState::default())
        .setup(|app| {
            // Match the Java implementation's home-directory location so an
            // existing installation keeps its RSA identity and trusted peers.
            let home = dirs::home_dir().ok_or_else(|| {
                std::io::Error::new(
                    std::io::ErrorKind::NotFound,
                    "Could not resolve the current user's home directory.",
                )
            })?;
            let security = core::security::SecurityContext::open(home.join(".p2p-file-sharing"))?;
            let state = app.state::<AppState>();
            let mut slot = state
                .security
                .lock()
                .map_err(|_| std::io::Error::other("Peer security state lock is poisoned."))?;
            *slot = Some(security);
            Ok(())
        })
        .invoke_handler(tauri::generate_handler![
            commands::app_health,
            commands::start_lan_discovery,
            commands::stop_lan_discovery,
            commands::list_lan_discovered_peers,
            commands::update_lan_discovery_device_name,
            commands::set_shared_directory,
            commands::get_shared_directory,
            commands::list_local_shared_files,
            commands::security_status,
            commands::trust_peer,
            commands::untrust_peer
        ])
        .run(tauri::generate_context!())
        .expect("error while running P2P File Sharing");
}
