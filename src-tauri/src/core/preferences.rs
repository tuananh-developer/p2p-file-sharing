use std::{
    fs,
    io::Write,
    path::{Path, PathBuf},
};

use serde::{Deserialize, Serialize};

const DEVICE_NAME_FILE: &str = "device-name.json";
const MAX_SETTINGS_BYTES: u64 = 4 * 1024;

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct DeviceNameSettings {
    version: u8,
    name: String,
}

#[derive(Debug, Clone)]
pub struct PreferencesStore {
    file_path: PathBuf,
}

impl PreferencesStore {
    pub fn new(file_path: impl Into<PathBuf>) -> Self {
        Self {
            file_path: file_path.into(),
        }
    }

    pub fn in_user_home() -> Option<Self> {
        dirs::home_dir().map(|home| Self::new(home.join(".p2p-file-sharing").join(DEVICE_NAME_FILE)))
    }

    pub fn load_device_name(&self) -> Option<String> {
        let metadata = fs::symlink_metadata(&self.file_path).ok()?;
        if metadata.file_type().is_symlink()
            || !metadata.is_file()
            || metadata.len() > MAX_SETTINGS_BYTES
        {
            return None;
        }

        let bytes = fs::read(&self.file_path).ok()?;
        let settings: DeviceNameSettings = serde_json::from_slice(&bytes).ok()?;
        if settings.version != 1 {
            return None;
        }
        normalize_device_name(&settings.name).ok()
    }

    pub fn save_device_name(&self, value: &str) -> Result<String, String> {
        let name = normalize_device_name(value)?;
        let parent = self.file_path.parent().ok_or_else(|| {
            "The device-name settings file has no parent directory.".to_owned()
        })?;
        fs::create_dir_all(parent)
            .map_err(|error| format!("Could not create the settings directory: {error}"))?;

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(parent, fs::Permissions::from_mode(0o700))
                .map_err(|error| format!("Could not secure the settings directory: {error}"))?;
        }

        if let Ok(metadata) = fs::symlink_metadata(&self.file_path) {
            if metadata.file_type().is_symlink() || !metadata.is_file() {
                return Err("The device-name settings path is not a regular file.".to_owned());
            }
        }

        let settings = DeviceNameSettings {
            version: 1,
            name: name.clone(),
        };
        let bytes = serde_json::to_vec(&settings)
            .map_err(|error| format!("Could not encode device-name settings: {error}"))?;
        let mut temporary = tempfile::NamedTempFile::new_in(parent)
            .map_err(|error| format!("Could not create temporary device-name settings: {error}"))?;

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            temporary
                .as_file()
                .set_permissions(fs::Permissions::from_mode(0o600))
                .map_err(|error| format!("Could not secure device-name settings: {error}"))?;
        }

        temporary
            .write_all(&bytes)
            .map_err(|error| format!("Could not write device-name settings: {error}"))?;
        temporary
            .as_file()
            .sync_all()
            .map_err(|error| format!("Could not flush device-name settings: {error}"))?;
        temporary
            .persist(&self.file_path)
            .map_err(|error| format!("Could not commit device-name settings: {}", error.error))?;

        Ok(name)
    }

    pub fn path(&self) -> &Path {
        &self.file_path
    }
}

pub fn normalize_device_name(value: &str) -> Result<String, String> {
    let name = value.trim();
    if name.is_empty()
        || name.encode_utf16().count() > 64
        || name.chars().any(char::is_control)
    {
        return Err("Device name must contain 1 to 64 printable characters.".to_owned());
    }
    Ok(name.to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn saves_and_restores_device_name_across_store_instances() {
        let temporary = tempfile::tempdir().expect("temporary directory");
        let store_path = temporary.path().join("settings").join(DEVICE_NAME_FILE);
        let store = PreferencesStore::new(&store_path);

        assert_eq!(store.load_device_name(), None);
        assert_eq!(
            store.save_device_name("  Fedora workstation  ").unwrap(),
            "Fedora workstation"
        );

        let restored = PreferencesStore::new(&store_path);
        assert_eq!(
            restored.load_device_name().as_deref(),
            Some("Fedora workstation")
        );
    }

    #[test]
    fn rejects_invalid_names_and_corrupt_settings() {
        assert!(normalize_device_name("").is_err());
        assert!(normalize_device_name("bad\nname").is_err());
        assert!(normalize_device_name(&"x".repeat(65)).is_err());

        let temporary = tempfile::tempdir().expect("temporary directory");
        let store_path = temporary.path().join(DEVICE_NAME_FILE);
        fs::write(&store_path, b"not json").expect("write corrupt settings");
        assert_eq!(PreferencesStore::new(store_path).load_device_name(), None);
    }

    #[test]
    fn refuses_to_follow_a_device_name_settings_symlink() {
        let temporary = tempfile::tempdir().expect("temporary directory");
        let external = temporary.path().join("external.json");
        fs::write(
            &external,
            br#"{"version":1,"name":"External device"}"#,
        )
        .expect("write external settings");
        let settings = temporary.path().join(DEVICE_NAME_FILE);

        #[cfg(unix)]
        std::os::unix::fs::symlink(&external, &settings).expect("create settings symlink");

        #[cfg(unix)]
        {
            let store = PreferencesStore::new(settings);
            assert_eq!(store.load_device_name(), None);
            assert!(store.save_device_name("Replacement").is_err());
        }
    }
}
