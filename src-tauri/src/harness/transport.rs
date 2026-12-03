//! Framing for harness transports: newline-delimited JSON with a hard frame
//! limit, and a bounded stderr buffer for diagnostics. It is pure and
//! synchronous, so the process layer can feed it bytes as they arrive.

use serde_json::Value;
use std::collections::VecDeque;

/// The largest single frame an agent may send, without its newline. A longer
/// frame is rejected, and the reader resynchronises at the next newline.
pub const MAX_FRAME_BYTES: usize = 8 * 1024 * 1024;

/// The stderr kept for diagnostics. Older bytes are dropped first.
pub const STDERR_RING_BYTES: usize = 256 * 1024;

/// Why a frame was not used. No variant carries frame content, so an error can
/// be logged without leaking what the agent sent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FrameError {
    /// The frame exceeded `MAX_FRAME_BYTES`. Its bytes were discarded.
    Oversized,
    /// The frame was not valid JSON. `column` is where the parser stopped.
    Malformed { column: usize },
    /// An outgoing value could not be serialized.
    Unencodable,
}

/// Splits an incoming byte stream into JSON frames.
#[derive(Debug, Default)]
pub struct FrameReader {
    pending: Vec<u8>,
    discarding: bool,
}

impl FrameReader {
    pub fn new() -> Self {
        Self::default()
    }

    /// Feed bytes as they arrive and return each completed frame, in order.
    /// Blank lines are skipped. A line that is not JSON is reported and the
    /// stream carries on at the next line.
    pub fn push(&mut self, bytes: &[u8]) -> Vec<Result<Value, FrameError>> {
        let mut frames = Vec::new();
        for segment in bytes.split_inclusive(|byte| *byte == b'\n') {
            let ends_frame = segment.last() == Some(&b'\n');
            let body = if ends_frame {
                &segment[..segment.len() - 1]
            } else {
                segment
            };
            if self.discarding {
                // The oversized frame was already reported. It ends at the newline.
                if ends_frame {
                    self.discarding = false;
                }
                continue;
            }
            if self.pending.len() + body.len() > MAX_FRAME_BYTES {
                // Reject as soon as the frame is known to be too large, so a
                // hostile stream cannot grow the buffer past the limit.
                self.pending.clear();
                self.discarding = !ends_frame;
                frames.push(Err(FrameError::Oversized));
                continue;
            }
            self.pending.extend_from_slice(body);
            if ends_frame {
                let line = std::mem::take(&mut self.pending);
                if let Some(frame) = decode_line(&line) {
                    frames.push(frame);
                }
            }
        }
        frames
    }

    /// Call when the stream ends. A final frame that never got its newline is
    /// still decoded, so nothing is dropped silently.
    pub fn finish(&mut self) -> Option<Result<Value, FrameError>> {
        if std::mem::take(&mut self.discarding) {
            // The oversized frame was reported when it was rejected.
            return None;
        }
        let line = std::mem::take(&mut self.pending);
        decode_line(&line)
    }
}

fn decode_line(line: &[u8]) -> Option<Result<Value, FrameError>> {
    let line = line.strip_suffix(b"\r").unwrap_or(line);
    if line.iter().all(u8::is_ascii_whitespace) {
        return None;
    }
    Some(
        serde_json::from_slice::<Value>(line).map_err(|error| FrameError::Malformed {
            column: error.column(),
        }),
    )
}

/// Encode one outgoing frame: compact JSON and a single newline. Compact JSON
/// never contains a raw newline, because JSON escapes newlines inside strings.
pub fn encode_frame(value: &Value) -> Result<Vec<u8>, FrameError> {
    let mut bytes = serde_json::to_vec(value).map_err(|_| FrameError::Unencodable)?;
    if bytes.len() > MAX_FRAME_BYTES {
        return Err(FrameError::Oversized);
    }
    bytes.push(b'\n');
    Ok(bytes)
}

/// The most recent stderr bytes of one agent process.
#[derive(Debug, Default)]
pub struct StderrRing {
    bytes: VecDeque<u8>,
}

impl StderrRing {
    pub fn push(&mut self, chunk: &[u8]) {
        self.bytes.extend(chunk);
        let excess = self.bytes.len().saturating_sub(STDERR_RING_BYTES);
        self.bytes.drain(..excess);
    }

    pub fn len(&self) -> usize {
        self.bytes.len()
    }

    pub fn is_empty(&self) -> bool {
        self.bytes.is_empty()
    }

    /// The retained tail as text. Invalid UTF-8 is replaced, not rejected.
    pub fn text(&self) -> String {
        let (front, back) = self.bytes.as_slices();
        let mut combined = Vec::with_capacity(self.bytes.len());
        combined.extend_from_slice(front);
        combined.extend_from_slice(back);
        String::from_utf8_lossy(&combined).into_owned()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn frames_split_across_reads_come_out_in_order() {
        let mut reader = FrameReader::new();
        assert_eq!(
            reader.push(b"{\"id\":1}\n{\"id\":"),
            vec![Ok(json!({"id": 1}))]
        );
        assert_eq!(
            reader.push(b"2}\r\n\n{\"id\":3}\n"),
            vec![Ok(json!({"id": 2})), Ok(json!({"id": 3}))]
        );
        assert_eq!(reader.finish(), None);
    }

    #[test]
    fn an_oversized_frame_is_reported_once_and_the_stream_resynchronises() {
        let mut reader = FrameReader::new();
        assert!(reader.push(&vec![b'a'; MAX_FRAME_BYTES / 2]).is_empty());
        assert_eq!(
            reader.push(&vec![b'a'; MAX_FRAME_BYTES]),
            vec![Err(FrameError::Oversized)]
        );
        assert_eq!(
            reader.push(b"rest of the bad frame\n{\"ok\":true}\n"),
            vec![Ok(json!({"ok": true}))]
        );
    }

    #[test]
    fn a_frame_of_exactly_the_limit_is_accepted() {
        let mut reader = FrameReader::new();
        let mut line = vec![b'"'];
        line.extend(std::iter::repeat_n(b'a', MAX_FRAME_BYTES - 2));
        line.push(b'"');
        assert_eq!(line.len(), MAX_FRAME_BYTES);
        line.push(b'\n');
        let frames = reader.push(&line);
        assert_eq!(frames.len(), 1);
        assert!(frames[0].is_ok());
    }

    #[test]
    fn a_malformed_frame_is_reported_and_the_next_frame_still_parses() {
        let mut reader = FrameReader::new();
        let frames = reader.push(b"{\"id\":\n{\"id\":2}\n");
        assert_eq!(frames.len(), 2);
        assert!(matches!(
            frames[0],
            Err(FrameError::Malformed { column }) if column > 0
        ));
        assert_eq!(frames[1], Ok(json!({"id": 2})));
    }

    #[test]
    fn a_partial_frame_at_end_of_stream_is_decoded_or_reported() {
        let mut reader = FrameReader::new();
        assert!(reader.push(b"{\"id\":1}").is_empty());
        assert_eq!(reader.finish(), Some(Ok(json!({"id": 1}))));

        let mut reader = FrameReader::new();
        assert!(reader.push(b"{\"id\":").is_empty());
        assert!(matches!(
            reader.finish(),
            Some(Err(FrameError::Malformed { .. }))
        ));
    }

    #[test]
    fn invalid_utf8_inside_a_frame_is_malformed() {
        let mut reader = FrameReader::new();
        let frames = reader.push(b"{\"text\":\"\xff\"}\n");
        assert!(matches!(frames[0], Err(FrameError::Malformed { .. })));
    }

    #[test]
    fn outgoing_frames_are_one_line_and_escape_newlines_in_text() {
        let bytes = encode_frame(&json!({"text": "line one\nline two"})).unwrap();
        assert_eq!(bytes.iter().filter(|byte| **byte == b'\n').count(), 1);
        assert_eq!(bytes.last(), Some(&b'\n'));
        let mut reader = FrameReader::new();
        assert_eq!(
            reader.push(&bytes),
            vec![Ok(json!({"text": "line one\nline two"}))]
        );
    }

    #[test]
    fn an_outgoing_frame_over_the_limit_is_refused() {
        let text = "a".repeat(MAX_FRAME_BYTES);
        assert_eq!(
            encode_frame(&json!({ "text": text })),
            Err(FrameError::Oversized)
        );
    }

    #[test]
    fn stderr_keeps_only_the_most_recent_bytes() {
        let mut ring = StderrRing::default();
        assert!(ring.is_empty());
        ring.push(&vec![b'x'; STDERR_RING_BYTES]);
        ring.push(b"tail");
        assert_eq!(ring.len(), STDERR_RING_BYTES);
        assert!(ring.text().ends_with("tail"));
    }
}
