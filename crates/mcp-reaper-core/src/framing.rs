//! Bounded JSON-RPC 2.0 NDJSON `stdout` framer and fixed-capacity `stderr` ring buffer.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use bytes::BytesMut;
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio::sync::mpsc;

use crate::config::StdoutNoisePolicy;
use crate::error::{ReaperError, Result};

/// Fixed-capacity byte ring buffer that continuously retains the most recent `capacity` bytes.
#[derive(Debug)]
pub struct StderrRingBuffer {
    buf: VecDeque<u8>,
    capacity: usize,
    total_bytes_seen: u64,
}

impl StderrRingBuffer {
    /// Creates a new ring buffer capped at `capacity` bytes.
    #[must_use]
    pub fn new(capacity: usize) -> Self {
        Self {
            buf: VecDeque::with_capacity(capacity.min(64 * 1024)),
            capacity,
            total_bytes_seen: 0,
        }
    }

    /// Appends `data`, overwriting the oldest bytes if the buffer exceeds `capacity`.
    pub fn push_overwrite(&mut self, data: &[u8]) {
        self.total_bytes_seen = self.total_bytes_seen.saturating_add(data.len() as u64);
        if self.capacity == 0 || data.is_empty() {
            return;
        }
        if data.len() >= self.capacity {
            self.buf.clear();
            let tail = &data[data.len() - self.capacity..];
            self.buf.extend(tail.iter().copied());
            return;
        }
        let overflow = (self.buf.len() + data.len()).saturating_sub(self.capacity);
        if overflow > 0 {
            self.buf.drain(..overflow);
        }
        self.buf.extend(data.iter().copied());
    }

    /// Returns a contiguous copy of the currently buffered tail bytes.
    #[must_use]
    pub fn snapshot(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(self.buf.len());
        let (a, b) = self.buf.as_slices();
        out.extend_from_slice(a);
        out.extend_from_slice(b);
        out
    }

    /// Returns the total number of bytes drained across the process lifetime.
    #[must_use]
    pub const fn total_bytes_seen(&self) -> u64 {
        self.total_bytes_seen
    }

    /// Returns the currently retained byte length (`<= capacity`).
    #[must_use]
    pub fn len(&self) -> usize {
        self.buf.len()
    }

    /// Returns `true` if no bytes are retained.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.buf.is_empty()
    }
}

/// Validates that `line` is a valid JSON-RPC 2.0 object or batch array.
pub fn validate_json_rpc_frame(line: &[u8]) -> Result<serde_json::Value> {
    let parsed: serde_json::Value =
        serde_json::from_slice(line).map_err(|err| ReaperError::MalformedFrame {
            reason: err.to_string(),
            preview: truncated_preview(line, 160),
        })?;

    match &parsed {
        serde_json::Value::Object(map) => {
            if map.get("jsonrpc").and_then(serde_json::Value::as_str) == Some("2.0") {
                Ok(parsed)
            } else {
                Err(ReaperError::MalformedFrame {
                    reason: "JSON object missing \"jsonrpc\": \"2.0\"".to_string(),
                    preview: truncated_preview(line, 160),
                })
            }
        }
        serde_json::Value::Array(items) if !items.is_empty() => {
            let all_valid = items.iter().all(|item| {
                item.as_object()
                    .and_then(|m| m.get("jsonrpc"))
                    .and_then(serde_json::Value::as_str)
                    == Some("2.0")
            });
            if all_valid {
                Ok(parsed)
            } else {
                Err(ReaperError::MalformedFrame {
                    reason: "JSON-RPC batch contains item missing \"jsonrpc\": \"2.0\"".to_string(),
                    preview: truncated_preview(line, 160),
                })
            }
        }
        _ => Err(ReaperError::MalformedFrame {
            reason: "JSON-RPC frame must be a JSON object or non-empty batch array".to_string(),
            preview: truncated_preview(line, 160),
        }),
    }
}

fn truncated_preview(bytes: &[u8], max_bytes: usize) -> String {
    let slice = if bytes.len() > max_bytes {
        &bytes[..max_bytes]
    } else {
        bytes
    };
    String::from_utf8_lossy(slice).into_owned()
}

/// Continuously reads NDJSON frames from `reader`, enforcing `max_frame_bytes` and `noise_policy`.
pub async fn run_stdout_pump(
    mut reader: Box<dyn AsyncRead + Send + Unpin>,
    max_frame_bytes: usize,
    noise_policy: StdoutNoisePolicy,
    outbound_tx: mpsc::Sender<Result<serde_json::Value>>,
    dropped_noise_lines: Arc<AtomicU64>,
) {
    let mut buf = BytesMut::with_capacity(8192.min(max_frame_bytes.saturating_add(64)));

    loop {
        match reader.read_buf(&mut buf).await {
            Ok(0) => {
                // Drain trailing unterminated bytes if any exist at EOF.
                if !buf.is_empty() {
                    if buf.len() > max_frame_bytes {
                        let _ = outbound_tx
                            .send(Err(ReaperError::FrameTooLarge {
                                limit: max_frame_bytes,
                            }))
                            .await;
                        return;
                    }
                    let line = trim_trailing_crlf(&buf);
                    if !line.is_empty() {
                        match validate_json_rpc_frame(line) {
                            Ok(val) => {
                                let _ = outbound_tx.send(Ok(val)).await;
                            }
                            Err(err) => {
                                if noise_policy == StdoutNoisePolicy::Strict {
                                    let _ = outbound_tx.send(Err(err)).await;
                                    return;
                                }
                                dropped_noise_lines.fetch_add(1, Ordering::Relaxed);
                                tracing::warn!(
                                    preview = %truncated_preview(line, 160),
                                    "non_json_stdout_dropped"
                                );
                            }
                        }
                    }
                }
                return;
            }
            Ok(_) => {
                while let Some(nl_pos) = buf.iter().position(|&b| b == b'\n') {
                    let raw_line = buf.split_to(nl_pos + 1);
                    let line = trim_trailing_crlf(&raw_line);
                    if line.len() > max_frame_bytes {
                        let _ = outbound_tx
                            .send(Err(ReaperError::FrameTooLarge {
                                limit: max_frame_bytes,
                            }))
                            .await;
                        return;
                    }
                    if line.is_empty() {
                        continue;
                    }
                    match validate_json_rpc_frame(line) {
                        Ok(frame) => {
                            if outbound_tx.send(Ok(frame)).await.is_err() {
                                return;
                            }
                        }
                        Err(err) => {
                            if noise_policy == StdoutNoisePolicy::Strict {
                                let _ = outbound_tx.send(Err(err)).await;
                                return;
                            }
                            dropped_noise_lines.fetch_add(1, Ordering::Relaxed);
                            tracing::warn!(
                                preview = %truncated_preview(line, 160),
                                "non_json_stdout_dropped"
                            );
                        }
                    }
                }

                // Rogue server dumping unbounded data without ever emitting '\n'.
                if buf.len() > max_frame_bytes {
                    let _ = outbound_tx
                        .send(Err(ReaperError::FrameTooLarge {
                            limit: max_frame_bytes,
                        }))
                        .await;
                    return;
                }
            }
            Err(err) => {
                let _ = outbound_tx.send(Err(ReaperError::Io(err))).await;
                return;
            }
        }
    }
}

/// Continuously drains `stderr` into `ring` so the OS pipe buffer never fills and deadlocks the child.
pub async fn run_stderr_pump(
    mut reader: Box<dyn AsyncRead + Send + Unpin>,
    ring: Arc<Mutex<StderrRingBuffer>>,
) {
    let mut tmp = [0u8; 4096];
    loop {
        match reader.read(&mut tmp).await {
            Ok(0) => return,
            Ok(n) => {
                let chunk = &tmp[..n];
                if let Ok(mut guard) = ring.lock() {
                    guard.push_overwrite(chunk);
                }
                tracing::debug!(
                    bytes = n,
                    preview = %truncated_preview(chunk, 128),
                    "mcp_server_stderr"
                );
            }
            Err(_) => return,
        }
    }
}

fn trim_trailing_crlf(mut line: &[u8]) -> &[u8] {
    while let Some(&last) = line.last() {
        if last == b'\n' || last == b'\r' {
            line = &line[..line.len() - 1];
        } else {
            break;
        }
    }
    line
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ring_buffer_strictly_caps_and_retains_tail() {
        let mut ring = StderrRingBuffer::new(8);
        ring.push_overwrite(b"abcd");
        assert_eq!(ring.snapshot(), b"abcd");
        ring.push_overwrite(b"efghij");
        assert_eq!(ring.len(), 8);
        assert_eq!(ring.snapshot(), b"cdefghij");
        ring.push_overwrite(b"0123456789abcdef");
        assert_eq!(ring.len(), 8);
        assert_eq!(ring.snapshot(), b"89abcdef");
        assert_eq!(ring.total_bytes_seen(), 26);
    }

    #[tokio::test]
    async fn stdout_pump_drops_noise_and_delivers_valid_jsonrpc() {
        let input = b"Server ready!\n{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{}}\nnot json\n";
        let reader: Box<dyn AsyncRead + Send + Unpin> =
            Box::new(std::io::Cursor::new(input.to_vec()));
        let (tx, mut rx) = mpsc::channel(8);
        let dropped = Arc::new(AtomicU64::new(0));

        run_stdout_pump(
            reader,
            1024,
            StdoutNoisePolicy::LogAndDrop,
            tx,
            Arc::clone(&dropped),
        )
        .await;

        let msg = rx.recv().await;
        assert!(matches!(msg, Some(Ok(v)) if v["id"] == 1));
        assert!(rx.recv().await.is_none());
        assert_eq!(dropped.load(Ordering::Relaxed), 2);
    }

    #[tokio::test]
    async fn stdout_pump_rejects_oversized_frame_without_newline() {
        let payload = vec![b'x'; 2048];
        let reader: Box<dyn AsyncRead + Send + Unpin> = Box::new(std::io::Cursor::new(payload));
        let (tx, mut rx) = mpsc::channel(4);
        let dropped = Arc::new(AtomicU64::new(0));

        run_stdout_pump(reader, 512, StdoutNoisePolicy::LogAndDrop, tx, dropped).await;

        let msg = rx.recv().await;
        assert!(matches!(
            msg,
            Some(Err(ReaperError::FrameTooLarge { limit: 512 }))
        ));
    }

    #[tokio::test]
    async fn stdout_pump_strict_mode_errors_on_noise() {
        let input = b"console.log noise\n";
        let reader: Box<dyn AsyncRead + Send + Unpin> =
            Box::new(std::io::Cursor::new(input.to_vec()));
        let (tx, mut rx) = mpsc::channel(4);
        let dropped = Arc::new(AtomicU64::new(0));

        run_stdout_pump(reader, 1024, StdoutNoisePolicy::Strict, tx, dropped).await;

        let msg = rx.recv().await;
        assert!(matches!(msg, Some(Err(ReaperError::MalformedFrame { .. }))));
    }
}
