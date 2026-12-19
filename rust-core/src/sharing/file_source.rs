use std::fs::File;
use std::io::{self, Read, Seek, SeekFrom};

/// An already-opened, validated shared file plus its transfer metadata.
///
/// The file handle stays open for the lifetime of this value. Dropping the
/// value closes the handle, matching Java's AutoCloseable ownership model.
pub struct SharedFileSource {
    file_name: String,
    size: i64,
    sha256: String,
    file: File,
}

impl SharedFileSource {
    pub(super) fn new(file_name: String, size: i64, sha256: String, file: File) -> Self {
        Self {
            file_name,
            size,
            sha256,
            file,
        }
    }

    pub fn file_name(&self) -> &str {
        &self.file_name
    }

    pub fn size(&self) -> i64 {
        self.size
    }

    /// Empty for range sources, which intentionally avoid re-hashing the file.
    pub fn sha256(&self) -> &str {
        &self.sha256
    }

    /// Reads from the current file position, advancing it by the returned byte count.
    pub fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        self.file.read(buffer)
    }

    /// Moves the source cursor to an offset within the original file size.
    pub fn position(&mut self, offset: i64) -> io::Result<()> {
        if offset < 0 || offset > self.size {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "File position is outside the source file.",
            ));
        }
        self.file.seek(SeekFrom::Start(offset as u64))?;
        Ok(())
    }

    /// Returns the current size from the open handle, not from a fresh path lookup.
    pub fn current_size(&self) -> io::Result<i64> {
        let size = self.file.metadata()?.len();
        i64::try_from(size).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "The source file is too large to represent as a signed 64-bit size.",
            )
        })
    }
}
