use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use sha2::{Digest, Sha256};
use uuid::Uuid;

use super::TransferError;

pub const FORMAT_VERSION: i32 = 1;
pub const DEFAULT_CHUNK_BYTES: i32 = 4 * 1024 * 1024;
const MAX_CHUNKS: u64 = 1_000_000;
const MAX_CHUNK_BYTES: i32 = 16 * 1024 * 1024;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ResumeManifest {
    pub task_id: Uuid,
    pub file_name: String,
    pub target_file_name: String,
    pub total_bytes: u64,
    pub sha256: String,
    pub chunk_bytes: u32,
    pub chunk_hashes: Vec<Option<String>>,
}

impl ResumeManifest {
    pub fn total_chunks(&self) -> u64 {
        self.chunk_hashes.len() as u64
    }

    pub fn completed_chunks(&self) -> u64 {
        self.chunk_hashes.iter().filter(|hash| hash.is_some()).count() as u64
    }

    pub fn completed_bytes(&self) -> u64 {
        self.chunk_hashes.iter().enumerate().filter_map(|(index, hash)| {
            hash.as_ref().map(|_| {
                (self.total_bytes.saturating_sub(index as u64 * self.chunk_bytes as u64))
                    .min(self.chunk_bytes as u64)
            })
        }).sum()
    }

    pub fn is_completed(&self, index: usize) -> bool {
        self.chunk_hashes.get(index).is_some_and(Option::is_some)
    }
}

/// Crash-safe, Java Properties-compatible resume metadata store.
pub struct ResumeManifestStore;

impl ResumeManifestStore {
    pub fn manifest_path(part_path: &Path) -> PathBuf {
        let name = part_path.file_name().unwrap_or_default().to_string_lossy();
        part_path.with_file_name(format!("{name}.resume"))
    }

    pub fn part_path_for(manifest_path: &Path) -> Result<PathBuf, TransferError> {
        let name = manifest_path.file_name().and_then(|name| name.to_str())
            .ok_or_else(|| TransferError::new("RESUME_METADATA_INVALID", "Invalid resume manifest path."))?;
        let stem = name.strip_suffix(".resume")
            .ok_or_else(|| TransferError::new("RESUME_METADATA_INVALID", "Invalid resume manifest filename."))?;
        Ok(manifest_path.with_file_name(stem))
    }

    pub fn create(
        task_id: Uuid,
        file_name: impl Into<String>,
        target_file_name: impl Into<String>,
        total_bytes: u64,
        sha256: impl Into<String>,
        chunk_bytes: u32,
    ) -> Result<ResumeManifest, TransferError> {
        if chunk_bytes == 0 || chunk_bytes > MAX_CHUNK_BYTES as u32 {
            return Err(TransferError::new("RESUME_METADATA_INVALID", "Invalid resume chunk size."));
        }
        let count = div_ceil(total_bytes, chunk_bytes as u64);
        if count > MAX_CHUNKS {
            return Err(TransferError::new("FILE_TOO_LARGE", "The file requires too many resumable ranges."));
        }
        let sha256 = sha256.into().to_ascii_lowercase();
        if !is_sha256(&sha256) {
            return Err(TransferError::new("RESUME_METADATA_INVALID", "Invalid SHA-256 metadata."));
        }
        Ok(ResumeManifest {
            task_id,
            file_name: file_name.into(),
            target_file_name: target_file_name.into(),
            total_bytes,
            sha256,
            chunk_bytes,
            chunk_hashes: vec![None; count as usize],
        })
    }

    pub fn save(path: &Path, manifest: &ResumeManifest) -> Result<(), TransferError> {
        validate_manifest(manifest)?;
        let mut text = String::new();
        for (key, value) in [
            ("version", FORMAT_VERSION.to_string()),
            ("taskId", manifest.task_id.to_string()),
            ("fileName", manifest.file_name.clone()),
            ("targetFileName", manifest.target_file_name.clone()),
            ("totalBytes", manifest.total_bytes.to_string()),
            ("sha256", manifest.sha256.clone()),
            ("chunkBytes", manifest.chunk_bytes.to_string()),
            ("totalChunks", manifest.total_chunks().to_string()),
        ] {
            text.push_str(&format!("{}={}\n", escape_property(key, true), escape_property(&value, false)));
        }
        for (index, hash) in manifest.chunk_hashes.iter().enumerate() {
            if let Some(hash) = hash {
                text.push_str(&format!("chunk.{index}={}\n", escape_property(hash, false)));
            }
        }

        let parent = path.parent().ok_or_else(|| TransferError::new("FILE_IO_ERROR", "Manifest directory is unavailable."))?;
        let file_name = path.file_name().unwrap_or_default().to_string_lossy();
        let temporary = parent.join(format!(".{file_name}.{}.tmp", Uuid::new_v4()));
        let result = (|| -> io::Result<()> {
            let mut file = OpenOptions::new().write(true).create_new(true).open(&temporary)?;
            file.write_all(text.as_bytes())?;
            file.sync_all()?;
            drop(file);
            fs::rename(&temporary, path)?;
            if let Ok(directory) = File::open(parent) {
                let _ = directory.sync_all();
            }
            Ok(())
        })();
        if result.is_err() {
            let _ = fs::remove_file(&temporary);
        }
        result.map_err(|error| TransferError::with_cause("FILE_IO_ERROR", "Could not persist resume metadata.", error))
    }

    pub fn load_and_verify(path: &Path) -> Result<ResumeManifest, TransferError> {
        let metadata = fs::symlink_metadata(path)
            .map_err(|error| TransferError::with_cause("RESUME_METADATA_INVALID", "Resume manifest is unavailable.", error))?;
        if metadata.file_type().is_symlink() || !metadata.is_file() {
            return Err(TransferError::new("RESUME_METADATA_INVALID", "Resume manifest is not a regular file."));
        }
        let mut text = String::new();
        File::open(path)
            .and_then(|mut file| file.read_to_string(&mut text))
            .map_err(|error| TransferError::with_cause("RESUME_METADATA_INVALID", "Could not read resume metadata.", error))?;
        let properties = parse_properties(&text)?;
        let required = |key: &str| properties.get(key).cloned()
            .filter(|value| !value.trim().is_empty())
            .ok_or_else(|| TransferError::new("RESUME_METADATA_INVALID", format!("Missing resume manifest field: {key}")));
        let version = parse_number::<i32>(&required("version")?, "version")?;
        if version != FORMAT_VERSION {
            return Err(TransferError::new("RESUME_METADATA_INVALID", "Unsupported resume manifest version."));
        }
        let task_id = Uuid::parse_str(&required("taskId")?)
            .map_err(|error| TransferError::with_cause("RESUME_METADATA_INVALID", "Invalid resume task ID.", error))?;
        let file_name = required("fileName")?;
        let target_file_name = required("targetFileName")?;
        if !safe_file_name(&file_name) || !safe_file_name(&target_file_name)
            || file_name.encode_utf16().count() > 255 || target_file_name.encode_utf16().count() > 255 {
            return Err(TransferError::new("RESUME_METADATA_INVALID", "Unsafe filename in resume manifest."));
        }
        let total_bytes = parse_number::<u64>(&required("totalBytes")?, "totalBytes")?;
        let chunk_bytes = parse_number::<u32>(&required("chunkBytes")?, "chunkBytes")?;
        let sha256 = required("sha256")?.to_ascii_lowercase();
        if chunk_bytes == 0 || chunk_bytes > MAX_CHUNK_BYTES as u32 || !is_sha256(&sha256) {
            return Err(TransferError::new("RESUME_METADATA_INVALID", "Invalid file metadata in resume manifest."));
        }
        let count = div_ceil(total_bytes, chunk_bytes as u64);
        if count > MAX_CHUNKS {
            return Err(TransferError::new("RESUME_METADATA_INVALID", "Resume manifest contains too many chunks."));
        }
        let mut chunk_hashes = Vec::with_capacity(count as usize);
        for index in 0..count {
            let value = properties.get(&format!("chunk.{index}")).cloned().unwrap_or_default();
            chunk_hashes.push(if is_sha256(&value) { Some(value.to_ascii_lowercase()) } else { None });
        }
        let manifest = ResumeManifest { task_id, file_name, target_file_name, total_bytes, sha256, chunk_bytes, chunk_hashes };
        validate_manifest(&manifest)?;

        let expected_name = format!("{}.part.resume", manifest.target_file_name);
        if path.file_name().and_then(|name| name.to_str()) != Some(expected_name.as_str()) {
            return Err(TransferError::new("RESUME_METADATA_INVALID", "Resume manifest filename does not match its target filename."));
        }
        let part_path = Self::part_path_for(path)?;
        let part_metadata = fs::symlink_metadata(&part_path)
            .map_err(|error| TransferError::with_cause("RESUME_METADATA_INVALID", "Partial download is missing.", error))?;
        if part_metadata.file_type().is_symlink() || !part_metadata.is_file() {
            return Err(TransferError::new("RESUME_METADATA_INVALID", "Partial download is not a regular file."));
        }
        let actual_size = part_metadata.len();
        if actual_size > total_bytes {
            return Err(TransferError::new("RESUME_METADATA_INVALID", "Partial download is larger than the expected source file."));
        }
        let mut repaired = manifest;
        let mut changed = false;
        for index in 0..repaired.chunk_hashes.len() {
            let Some(expected) = repaired.chunk_hashes[index].as_ref() else { continue; };
            let offset = index as u64 * repaired.chunk_bytes as u64;
            let length = (repaired.total_bytes - offset).min(repaired.chunk_bytes as u64);
            if offset.saturating_add(length) > actual_size
                || hash_range(&part_path, offset, length)? != *expected {
                repaired.chunk_hashes[index] = None;
                changed = true;
            }
        }
        if changed {
            Self::save(path, &repaired)?;
        }
        Ok(repaired)
    }

    /// Read only the task identity from a manifest file. This is intentionally
    /// less strict than load_and_verify and is used only to clean up a cancelled
    /// task's own corrupt resume metadata and partial file.
    pub fn task_id_from_file(path: &Path) -> Result<Uuid, TransferError> {
        let metadata = fs::symlink_metadata(path)
            .map_err(|error| TransferError::with_cause("RESUME_METADATA_INVALID", "Resume manifest is unavailable.", error))?;
        if metadata.file_type().is_symlink() || !metadata.is_file() {
            return Err(TransferError::new("RESUME_METADATA_INVALID", "Resume manifest is not a regular file."));
        }
        let mut text = String::new();
        File::open(path)
            .and_then(|mut file| file.read_to_string(&mut text))
            .map_err(|error| TransferError::with_cause("RESUME_METADATA_INVALID", "Could not read resume metadata.", error))?;
        let properties = parse_properties(&text)?;
        let task_id = properties.get("taskId")
            .filter(|value| !value.trim().is_empty())
            .ok_or_else(|| TransferError::new("RESUME_METADATA_INVALID", "Resume manifest has no task ID."))?;
        Uuid::parse_str(task_id)
            .map_err(|error| TransferError::with_cause("RESUME_METADATA_INVALID", "Invalid resume task ID.", error))
    }
}

fn validate_manifest(manifest: &ResumeManifest) -> Result<(), TransferError> {
    if manifest.chunk_bytes == 0 || manifest.chunk_bytes > MAX_CHUNK_BYTES as u32
        || !is_sha256(&manifest.sha256)
        || div_ceil(manifest.total_bytes, manifest.chunk_bytes as u64) != manifest.chunk_hashes.len() as u64
        || manifest.chunk_hashes.len() as u64 > MAX_CHUNKS
        || !safe_file_name(&manifest.file_name) || !safe_file_name(&manifest.target_file_name) {
        return Err(TransferError::new("RESUME_METADATA_INVALID", "Invalid resume manifest data."));
    }
    Ok(())
}

fn safe_file_name(name: &str) -> bool {
    !name.trim().is_empty() && name != "." && name != ".." && !name.contains("..")
        && !name.contains('/') && !name.contains('\\')
        && !name.chars().any(char::is_control)
}

fn div_ceil(value: u64, divisor: u64) -> u64 {
    value / divisor + u64::from(value % divisor != 0)
}

fn is_sha256(value: &str) -> bool {
    value.len() == 64 && value.bytes().all(|byte| byte.is_ascii_hexdigit())
}

fn parse_number<T: std::str::FromStr>(value: &str, field: &str) -> Result<T, TransferError> {
    value.parse().map_err(|_| TransferError::new("RESUME_METADATA_INVALID", format!("Invalid number in resume manifest: {field}")))
}

fn hash_range(path: &Path, offset: u64, length: u64) -> Result<String, TransferError> {
    let mut file = File::open(path).map_err(|error| TransferError::with_cause("FILE_IO_ERROR", "Could not verify a completed range.", error))?;
    file.seek(SeekFrom::Start(offset)).map_err(|error| TransferError::with_cause("FILE_IO_ERROR", "Could not seek within the partial file.", error))?;
    let mut digest = Sha256::new();
    let mut remaining = length;
    let mut buffer = [0_u8; 64 * 1024];
    while remaining > 0 {
        let capacity = buffer.len().min(remaining as usize);
        let read = file.read(&mut buffer[..capacity])
            .map_err(|error| TransferError::with_cause("FILE_IO_ERROR", "Could not hash a completed range.", error))?;
        if read == 0 {
            return Err(TransferError::new("FILE_IO_ERROR", "Partial file ended before a completed range."));
        }
        digest.update(&buffer[..read]);
        remaining -= read as u64;
    }
    Ok(hex::encode(digest.finalize()))
}

fn parse_properties(text: &str) -> Result<std::collections::HashMap<String, String>, TransferError> {
    let mut values = std::collections::HashMap::new();
    let mut logical = String::new();
    for line in text.lines() {
        let trimmed = line.trim_start();
        if trimmed.starts_with('#') || trimmed.starts_with('!') { continue; }
        if logical.ends_with('\\') {
            logical.pop();
            logical.push_str(trimmed);
        } else {
            logical = line.to_owned();
        }
        if logical.ends_with('\\') { continue; }
        if logical.trim().is_empty() { logical.clear(); continue; }
        let split = logical.find(['=', ':']).unwrap_or(logical.len());
        let key = unescape_property(logical[..split].trim())?;
        let value = unescape_property(logical[split.saturating_add(1)..].trim_start_matches(['=', ':', ' ', '\t']).trim_start())?;
        values.insert(key, value);
        logical.clear();
    }
    if !logical.is_empty() { return Err(TransferError::new("RESUME_METADATA_INVALID", "Malformed resume properties file.")); }
    Ok(values)
}

fn unescape_property(value: &str) -> Result<String, TransferError> {
    let mut output = String::new();
    let mut chars = value.chars();
    while let Some(character) = chars.next() {
        if character != '\\' { output.push(character); continue; }
        match chars.next() {
            Some('t') => output.push('\t'),
            Some('n') => output.push('\n'),
            Some('r') => output.push('\r'),
            Some('f') => output.push('\u{000c}'),
            Some('u') => {
                let digits: String = chars.by_ref().take(4).collect();
                if digits.len() != 4 { return Err(TransferError::new("RESUME_METADATA_INVALID", "Invalid Unicode escape in resume metadata.")); }
                let code = u16::from_str_radix(&digits, 16).map_err(|error| TransferError::with_cause("RESUME_METADATA_INVALID", "Invalid Unicode escape in resume metadata.", error))?;
                output.push(char::from_u32(code as u32).ok_or_else(|| TransferError::new("RESUME_METADATA_INVALID", "Invalid Unicode escape in resume metadata."))?);
            }
            Some(other) => output.push(other),
            None => return Err(TransferError::new("RESUME_METADATA_INVALID", "Trailing escape in resume metadata.")),
        }
    }
    Ok(output)
}

fn escape_property(value: &str, key: bool) -> String {
    let mut output = String::new();
    for (index, character) in value.chars().enumerate() {
        match character {
            '\\' => output.push_str("\\\\"),
            '\t' => output.push_str("\\t"),
            '\n' => output.push_str("\\n"),
            '\r' => output.push_str("\\r"),
            '\u{000c}' => output.push_str("\\f"),
            ' ' if key || index == 0 => output.push_str("\\ "),
            '=' | ':' | '#' | '!' if key => { output.push('\\'); output.push(character); }
            character if character < ' ' || character > '~' => output.push_str(&format!("\\u{:04X}", character as u32)),
            character => output.push(character),
        }
    }
    output
}
