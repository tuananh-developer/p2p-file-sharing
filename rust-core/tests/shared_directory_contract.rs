use std::fs;
use std::io::ErrorKind;
use std::path::PathBuf;

use p2p_core::sharing::{SharedDirectoryService, SharingError};
use uuid::Uuid;

struct TestDirectory {
    path: PathBuf,
}

impl TestDirectory {
    fn new(label: &str) -> Self {
        let path = std::env::temp_dir().join(format!(
            "p2p-sharing-{label}-{}",
            Uuid::new_v4()
        ));
        fs::create_dir_all(&path).expect("create temporary test directory");
        Self { path }
    }

    fn path(&self) -> &std::path::Path {
        &self.path
    }

    fn child(&self, name: &str) -> PathBuf {
        self.path.join(name)
    }
}

impl Drop for TestDirectory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

fn assert_code<T>(result: Result<T, SharingError>, expected: &str) {
    let error = match result {
        Err(error) => error,
        Ok(_) => panic!("operation should fail with {expected}"),
    };
    assert_eq!(error.code(), expected);
}

#[test]
fn lists_only_safe_readable_top_level_regular_files_and_sorts_them() {
    let temp = TestDirectory::new("list");
    let shared = temp.child("shared");
    fs::create_dir(&shared).unwrap();
    fs::write(shared.join("zeta.txt"), b"1234").unwrap();
    fs::write(shared.join("Alpha.txt"), b"abc").unwrap();
    fs::write(shared.join("unsafe..txt"), b"hidden").unwrap();

    let nested = shared.join("nested");
    fs::create_dir(&nested).unwrap();
    fs::write(nested.join("nested.txt"), b"not published").unwrap();

    let service = SharedDirectoryService::new();
    let snapshot = service.set_directory(shared.to_str().unwrap()).unwrap();
    assert!(snapshot.configured);
    assert_eq!(
        snapshot.path.as_deref(),
        Some(fs::canonicalize(&shared).unwrap().to_str().unwrap())
    );

    let files = service.list_files().unwrap();
    assert_eq!(
        files
            .iter()
            .map(|file| (file.file_name.as_str(), file.size))
            .collect::<Vec<_>>(),
        vec![("Alpha.txt", 3), ("zeta.txt", 4)]
    );
}

#[test]
fn rejects_invalid_directory_and_keeps_the_previous_selection() {
    let temp = TestDirectory::new("selection");
    let shared = temp.child("shared");
    fs::create_dir(&shared).unwrap();
    let regular_file = temp.child("not-a-directory.txt");
    fs::write(&regular_file, b"file").unwrap();

    let service = SharedDirectoryService::new();
    service.set_directory(shared.to_str().unwrap()).unwrap();

    assert_code(
        service.set_directory(temp.child("missing").to_str().unwrap()),
        "INVALID_DIRECTORY",
    );
    assert_code(
        service.set_directory(regular_file.to_str().unwrap()),
        "INVALID_DIRECTORY",
    );
    assert_eq!(
        service.snapshot().path.as_deref(),
        Some(fs::canonicalize(shared).unwrap().to_str().unwrap())
    );
}

#[test]
fn opens_only_a_validated_direct_child_and_computes_sha256() {
    let temp = TestDirectory::new("open");
    fs::write(temp.child("verified.txt"), b"verified-content").unwrap();
    fs::write(temp.child("outside.txt"), b"outside").unwrap();

    let service = SharedDirectoryService::new();
    service.set_directory(temp.path().to_str().unwrap()).unwrap();

    let mut source = service.open_file("verified.txt").unwrap();
    assert_eq!(source.file_name(), "verified.txt");
    assert_eq!(source.size(), 16);
    assert_eq!(
        source.sha256(),
        "fbcca5abece3437d2a17bda55c13f39e0fdc7039596282d0ebf5ec277577b3bb"
    );

    let mut content = vec![0_u8; 16];
    source.read(&mut content).unwrap();
    assert_eq!(&content[..], b"verified-content");
    assert_eq!(source.current_size().unwrap(), 16);

    assert_code(service.open_file("../outside.txt"), "FILE_UNAVAILABLE");
    assert_code(service.open_file("nested/file.txt"), "FILE_UNAVAILABLE");
}

#[test]
fn opens_ranges_without_rehashing_and_rejects_changed_sizes() {
    let temp = TestDirectory::new("range");
    let content = b"0123456789abcdef";
    fs::write(temp.child("range.txt"), content).unwrap();

    let service = SharedDirectoryService::new();
    service.set_directory(temp.path().to_str().unwrap()).unwrap();

    let mut source = service
        .open_file_range("range.txt", content.len() as i64)
        .unwrap();
    assert_eq!(source.size(), content.len() as i64);
    assert_eq!(source.sha256(), "");
    source.position(5).unwrap();
    let mut range = [0_u8; 4];
    source.read(&mut range).unwrap();
    assert_eq!(&range, b"5678");

    assert_code(
        service.open_file_range("range.txt", content.len() as i64 + 1),
        "FILE_CHANGED",
    );
    assert_code(service.open_file_range("range.txt", -1), "INVALID_REQUEST");
    assert_code(
        service.open_file_range("../outside.txt", content.len() as i64),
        "FILE_UNAVAILABLE",
    );
}

#[test]
fn listing_requires_a_configured_directory() {
    let service = SharedDirectoryService::new();
    let snapshot = service.snapshot();
    assert!(!snapshot.configured);
    assert_eq!(snapshot.path, None);
    assert_code(service.list_files(), "NOT_SHARING");
}

#[test]
fn rejects_unsafe_file_names_using_the_java_contract() {
    assert!(SharedDirectoryService::is_safe_file_name("report-final.txt"));
    assert!(!SharedDirectoryService::is_safe_file_name("../secret.txt"));
    assert!(!SharedDirectoryService::is_safe_file_name("folder\\secret.txt"));
    assert!(!SharedDirectoryService::is_safe_file_name("report..txt"));
    assert!(!SharedDirectoryService::is_safe_file_name(""));
    assert!(!SharedDirectoryService::is_safe_file_name("   "));
    assert!(!SharedDirectoryService::is_safe_file_name("name\u{7f}.txt"));
    assert!(!SharedDirectoryService::is_safe_file_name("\u{2003}"));
    // Java Character.isWhitespace deliberately does not classify NBSP as blank.
    assert!(SharedDirectoryService::is_safe_file_name("\u{00a0}"));
}

#[test]
fn rejects_symlink_sources_and_does_not_list_symlinks() {
    #[cfg(unix)]
    {
        use std::os::unix::fs::symlink;

        let temp = TestDirectory::new("symlink");
        let shared = temp.child("shared");
        fs::create_dir(&shared).unwrap();
        fs::write(temp.child("outside.txt"), b"outside").unwrap();
        symlink(temp.child("outside.txt"), shared.join("linked.txt")).unwrap();

        let service = SharedDirectoryService::new();
        service.set_directory(shared.to_str().unwrap()).unwrap();
        assert!(service.list_files().unwrap().is_empty());
        assert_code(service.open_file("linked.txt"), "FILE_UNAVAILABLE");
    }
}

#[test]
fn validates_source_position_bounds() {
    let temp = TestDirectory::new("position");
    fs::write(temp.child("short.txt"), b"abc").unwrap();
    let service = SharedDirectoryService::new();
    service.set_directory(temp.path().to_str().unwrap()).unwrap();

    let mut source = service.open_file("short.txt").unwrap();
    assert_eq!(
        source.position(-1).unwrap_err().kind(),
        ErrorKind::InvalidInput
    );
    assert_eq!(
        source.position(4).unwrap_err().kind(),
        ErrorKind::InvalidInput
    );
    source.position(3).unwrap();
    let mut one_byte = [0_u8; 1];
    assert_eq!(source.read(&mut one_byte).unwrap(), 0);
}
