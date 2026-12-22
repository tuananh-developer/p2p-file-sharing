use std::future::Future;
use std::io;
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::Mutex;

use super::ProtocolFrame;

/// Maximum encoded JSON frame size, excluding the terminating LF byte.
pub const MAX_FRAME_BYTES: usize = 64 * 1024;

/// Read half of an asynchronous newline-delimited JSON channel.
pub struct FramedJsonReader<R> {
    reader: R,
}

/// Write half of an asynchronous newline-delimited JSON channel.
pub struct FramedJsonWriter<W> {
    writer: Mutex<W>,
}

impl<R> FramedJsonReader<R>
where
    R: AsyncBufRead + Unpin,
{
    pub fn new(reader: R) -> Self {
        Self { reader }
    }

    /// Reads one complete JSON object. Returns None only when EOF occurs
    /// before any byte of a new frame; EOF in a partial frame is an error.
    pub async fn read_json(&mut self) -> io::Result<Option<ProtocolFrame>> {
        let Some(frame) = self.read_frame().await? else {
            return Ok(None);
        };

        let value: ProtocolFrame = serde_json::from_str(&frame)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "Invalid JSON frame."))?;
        if !value.is_object() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "Invalid JSON frame.",
            ));
        }
        Ok(Some(value))
    }

    async fn read_frame(&mut self) -> io::Result<Option<String>> {
        let mut bytes = Vec::with_capacity(256);
        loop {
            let buffer = self.reader.fill_buf().await?;
            if buffer.is_empty() {
                if bytes.is_empty() {
                    return Ok(None);
                }
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "Peer closed the stream in the middle of a frame.",
                ));
            }

            if let Some(newline_index) = buffer.iter().position(|byte| *byte == b'\n') {
                if bytes.len() + newline_index > MAX_FRAME_BYTES {
                    return Err(frame_too_large());
                }
                bytes.extend_from_slice(&buffer[..newline_index]);
                self.reader.consume(newline_index + 1);
                if bytes.last() == Some(&b'\r') {
                    bytes.pop();
                }
                return Ok(Some(String::from_utf8_lossy(&bytes).into_owned()));
            }

            let consumed = buffer.len();
            if bytes.len() + consumed > MAX_FRAME_BYTES {
                return Err(frame_too_large());
            }
            bytes.extend_from_slice(buffer);
            self.reader.consume(consumed);
        }
    }
}

impl<W> FramedJsonWriter<W>
where
    W: AsyncWrite + Unpin,
{
    pub fn new(writer: W) -> Self {
        Self {
            writer: Mutex::new(writer),
        }
    }

    /// Writes one JSON value followed by LF and flushes it atomically with
    /// respect to other concurrent writers on this channel.
    pub async fn write_json(&self, value: &ProtocolFrame) -> io::Result<()> {
        let bytes = serde_json::to_vec(value)
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))?;
        if bytes.len() > MAX_FRAME_BYTES {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("Protocol frame exceeds {MAX_FRAME_BYTES} bytes."),
            ));
        }

        let mut writer = self.writer.lock().await;
        writer.write_all(&bytes).await?;
        writer.write_all(b"\n").await?;
        writer.flush().await
    }
}

/// Asynchronous newline-delimited JSON channel.
///
/// The reader and writer can be split after a handshake: one task owns the
/// reader while any number of tasks share serialized writes.
pub struct FramedJsonChannel<R, W> {
    reader: FramedJsonReader<R>,
    writer: FramedJsonWriter<W>,
}

impl<R, W> FramedJsonChannel<R, W>
where
    R: AsyncBufRead + Unpin,
    W: AsyncWrite + Unpin,
{
    pub fn new(reader: R, writer: W) -> Self {
        Self {
            reader: FramedJsonReader::new(reader),
            writer: FramedJsonWriter::new(writer),
        }
    }

    pub async fn read_json(&mut self) -> io::Result<Option<ProtocolFrame>> {
        self.reader.read_json().await
    }

    /// Returns a future borrowing only the writer half. The reader may remain
    /// non-Sync while this future is sent to Tokio's multi-threaded executor.
    pub fn write_json<'a>(
        &'a self,
        value: &'a ProtocolFrame,
    ) -> impl Future<Output = io::Result<()>> + 'a {
        self.writer.write_json(value)
    }

    pub fn into_split(self) -> (FramedJsonReader<R>, FramedJsonWriter<W>) {
        (self.reader, self.writer)
    }
}

fn frame_too_large() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        format!("Protocol frame exceeds {MAX_FRAME_BYTES} bytes."),
    )
}
