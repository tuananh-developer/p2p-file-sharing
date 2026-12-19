mod commands;
mod core;

use std::sync::{Arc, Mutex as StdMutex};

use tauri::{Emitter, Manager};
use tokio::sync::{Mutex, RwLock, broadcast};

use core::discovery::DiscoveryEvent;

pub struct AppState {
    pub discovery: Mutex<core::discovery::PeerDiscoveryService>,
    pub peer: RwLock<core::peer::PeerService>,
    pub shared_directory: Arc<RwLock<core::shared_directory::SharedDirectoryService>>,
    pub security: StdMutex<Option<core::security::SecurityContext>>,
    pub device_name: RwLock<String>,
    pub discovery_events: broadcast::Sender<DiscoveryEvent>,
    pub transfer_events: broadcast::Sender<core::peer::DownloadProgressSnapshot>,
    pub upload_events: broadcast::Sender<core::peer::UploadTransferSnapshot>,
    pub internet_receive: Arc<StdMutex<Option<core::internet_receive::InternetReceiveStore>>>,
    pub internet_send_handles: StdMutex<std::collections::HashMap<String, commands::InternetSharedFileHandle>>,
    pub internet_session: StdMutex<Option<Arc<core::native_internet::NativeInternetSession>>>,
    pub internet_events: broadcast::Sender<core::native_internet::NativeInternetEvent>,
}

impl Default for AppState {
    fn default() -> Self {
        let (discovery_events, _) = broadcast::channel(128);
        let (transfer_events, _) = broadcast::channel(256);
        let (internet_events, _) = broadcast::channel(256);
        let shared_directory_service = dirs::home_dir()
            .map(|home| {
                core::shared_directory::SharedDirectoryService::open(
                    home.join(".p2p-file-sharing").join("shared-directory.json"),
                )
            })
            .unwrap_or_default();
        let shared_directory = Arc::new(RwLock::new(shared_directory_service));
        let peer_service = core::peer::PeerService::new(Arc::clone(&shared_directory));
        let upload_events = peer_service.upload_event_sender();
        Self {
            discovery: Mutex::new(core::discovery::PeerDiscoveryService::default()),
            peer: RwLock::new(peer_service),
            shared_directory,
            security: StdMutex::new(None),
            device_name: RwLock::new(
                core::preferences::PreferencesStore::in_user_home()
                    .and_then(|store| store.load_device_name())
                    .or_else(|| {
                        std::env::var("HOSTNAME")
                            .or_else(|_| std::env::var("COMPUTERNAME"))
                            .ok()
                            .and_then(|name| core::preferences::normalize_device_name(&name).ok())
                    })
                    .unwrap_or_else(|| "This device".to_owned()),
            ),
            discovery_events,
            transfer_events,
            upload_events,
            internet_receive: Arc::new(StdMutex::new(None)),
            internet_send_handles: StdMutex::new(std::collections::HashMap::new()),
            internet_session: StdMutex::new(None),
            internet_events,
        }
    }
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
            let receive_store = core::internet_receive::InternetReceiveStore::open(
                home.join(".p2p-file-sharing").join("internet-receives"),
            ).map_err(std::io::Error::other)?;
            let state = app.state::<AppState>();
            {
                let mut slot = state.internet_receive.lock()
                    .map_err(|_| std::io::Error::other("Internet receive storage state is poisoned."))?;
                *slot = Some(receive_store);
            }

            {
                let mut slot = state
                    .security
                    .lock()
                    .map_err(|_| std::io::Error::other("Peer security state lock is poisoned."))?;
                *slot = Some(security);
            }

            // The core emits framework-neutral events. Tauri only translates
            // them for the current frontend; a future GPUI adapter can subscribe
            // to the same broadcast channel without pulling Tauri into the core.
            let mut events = state.discovery_events.subscribe();
            let app_handle = app.handle().clone();
            tauri::async_runtime::spawn(async move {
                loop {
                    match events.recv().await {
                        Ok(DiscoveryEvent::PeersChanged(peers)) => {
                            let _ = app_handle.emit(
                                "peerDiscoveryChanged",
                                serde_json::json!({ "peers": peers }),
                            );
                        }
                        Ok(DiscoveryEvent::Error(message)) => {
                            let _ = app_handle.emit(
                                "peerDiscoveryError",
                                serde_json::json!({ "message": message }),
                            );
                        }
                        Err(broadcast::error::RecvError::Lagged(_)) => continue,
                        Err(broadcast::error::RecvError::Closed) => break,
                    }
                }
            });

            let mut transfer_events = state.transfer_events.subscribe();
            let app_handle = app.handle().clone();
            tauri::async_runtime::spawn(async move {
                loop {
                    match transfer_events.recv().await {
                        Ok(progress) => {
                            let event_name = if progress.status == "TRANSFERRING" {
                                "transferProgress"
                            } else {
                                "transferStatusChanged"
                            };
                            let _ = app_handle.emit(event_name, progress);
                        }
                        Err(broadcast::error::RecvError::Lagged(_)) => continue,
                        Err(broadcast::error::RecvError::Closed) => break,
                    }
                }
            });


            let mut internet_events = state.internet_events.subscribe();
            let app_handle = app.handle().clone();
            tauri::async_runtime::spawn(async move {
                loop {
                    match internet_events.recv().await {
                        Ok(event) => { let _ = app_handle.emit(&event.name, event.payload); }
                        Err(broadcast::error::RecvError::Lagged(_)) => continue,
                        Err(broadcast::error::RecvError::Closed) => break,
                    }
                }
            });

            let mut upload_events = state.upload_events.subscribe();
            let app_handle = app.handle().clone();
            tauri::async_runtime::spawn(async move {
                loop {
                    match upload_events.recv().await {
                        Ok(upload) => {
                            let event_name = if upload.status == "TRANSFERRING" {
                                "uploadTransferProgress"
                            } else {
                                "uploadTransferStatusChanged"
                            };
                            let _ = app_handle.emit(event_name, upload);
                        }
                        Err(broadcast::error::RecvError::Lagged(_)) => continue,
                        Err(broadcast::error::RecvError::Closed) => break,
                    }
                }
            });

            Ok(())
        })
        .invoke_handler(tauri::generate_handler![
            commands::app_health,
            commands::restart_native_app,
            commands::get_device_name,
            commands::set_device_name,
            commands::start_peer,
            commands::stop_peer,
            commands::peer_status,
            commands::list_peers,
            commands::connect_peer,
            commands::disconnect_peer,
            commands::list_remote_files,
            commands::download_peer_file,
            commands::download_peer_files,
            commands::cancel_peer_download,
            commands::list_peer_upload_transfers,
            commands::cancel_peer_upload_transfer,
            commands::create_native_internet_session,
            commands::join_native_internet_session,
            commands::confirm_native_internet_safety_code,
            commands::get_native_internet_session_snapshot,
            commands::close_native_internet_session,
            commands::send_native_internet_file,
            commands::accept_native_internet_file,
            commands::reject_native_internet_file,
            commands::cancel_native_internet_transfer,
            commands::open_internet_shared_file,
            commands::read_internet_shared_file_chunk,
            commands::close_internet_shared_file,
            commands::get_internet_receive_resume_offset,
            commands::begin_internet_receive,
            commands::write_internet_receive_chunk,
            commands::complete_internet_receive,
            commands::abort_internet_receive,
            commands::suspend_internet_receive,
            commands::list_resumable_peer_downloads,
            commands::resume_peer_download,
            commands::search_peer_files,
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
