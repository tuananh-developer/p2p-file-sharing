mod commands;
mod core;

use tokio::sync::{Mutex, RwLock};

#[derive(Default)]
pub struct AppState {
    pub discovery: Mutex<core::discovery::PeerDiscoveryService>,
    pub shared_directory: RwLock<core::shared_directory::SharedDirectoryService>,
}

pub fn run() {
    tauri::Builder::default()
        .plugin(tauri_plugin_dialog::init())
        .manage(AppState::default())
        .invoke_handler(tauri::generate_handler![
            commands::app_health,
            commands::start_lan_discovery,
            commands::stop_lan_discovery,
            commands::list_lan_discovered_peers,
            commands::update_lan_discovery_device_name,
            commands::set_shared_directory,
            commands::get_shared_directory,
            commands::list_local_shared_files
        ])
        .run(tauri::generate_context!())
        .expect("error while running P2P File Sharing");
}
