use std::io;
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::Mutex;

use super::ProtocolFrame;

/// Maximum encoded JSON frame size, excluding the terminating LF byte.
pub const MAX_FRAME_BYTES: usize = 64 * 1024;

/// Asynchronous newline-delimited JSON channel.
///
/// The reader is buffered independently from the writer so the peer runtime can
/// run one read loop while multiple tasks share serialized writes through the
/// internal mutex.
pub struct FramedJsonChannel<R, W> {
    reader: R,
    writer: Mutex<W>,
}

impl<R, W> FramedJsonChannel<R, W>
where
    R: AsyncBufRead + Unpin,
    W: AsyncWrite + Unpin,
{
    pub fn new(reader: R, writer: W) -> Self {
        Self {
            reader,
            writer: Mutex::new(writer),
        }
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

fn frame_too_large() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        format!("Protocol frame exceeds {MAX_FRAME_BYTES} bytes."),
    )
}
