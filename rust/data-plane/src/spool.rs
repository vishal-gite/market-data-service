//! Local disk spool for canonical events that could not be published to Kafka after
//! exhausting retries in `kafka_publisher`. This closes the "silently dropped on
//! publish failure" gap identified in Phase 3 for the Rust data plane.
//!
//! Format: append-only, newline-delimited JSON, one spooled record per line:
//! `{"topic": "...", "key": "...", "spooled_at_epoch_ms": N, "payload": <CanonicalEvent JSON>}`
//!
//! Known limitation (documented, not silently left unaddressed): this is a
//! Rust-local spool file, written in a schema distinct from the Java
//! `FallbackDiskSpooler`'s `MarketEventEnvelope` wire shape, because the two
//! processes' event schemas (`CanonicalEvent` vs `EventMetadata`/payload) are not
//! identical. There is currently NO automated replay tool that reads this spool
//! directory and republishes to Kafka — that is tracked as explicit follow-up work,
//! not yet implemented. Operators must treat non-empty files here as an alert
//! condition requiring manual or future tooled replay.

use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
#[cfg(test)]
use std::path::Path;
use std::path::PathBuf;
use std::time::{SystemTime, UNIX_EPOCH};

pub struct DiskSpool {
    directory: PathBuf,
}

impl DiskSpool {
    pub fn default_directory() -> PathBuf {
        PathBuf::from("./var/spool/rust-dataplane-emergency")
    }

    pub fn new(directory: PathBuf) -> Self {
        Self { directory }
    }

    /// Appends one failed-publish record to today's spool file, creating the spool
    /// directory if necessary. Each write is `fsync`'d before returning so a process
    /// crash immediately after a successful `append` cannot lose the record.
    pub fn append(&self, topic: &str, key: &str, payload: &[u8]) -> io::Result<()> {
        fs::create_dir_all(&self.directory)?;
        let file_path = self.spool_file_path();

        let spooled_at_epoch_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis())
            .unwrap_or(0);

        // `payload` is already-serialized CanonicalEvent JSON bytes; embed it as a raw
        // JSON value (not a doubly-escaped string) so the spool file stays directly
        // greppable/jq-able.
        let mut line = Vec::with_capacity(payload.len() + key.len() + topic.len() + 64);
        line.extend_from_slice(b"{\"topic\":");
        write_json_string(&mut line, topic);
        line.extend_from_slice(b",\"key\":");
        write_json_string(&mut line, key);
        line.extend_from_slice(format!(",\"spooled_at_epoch_ms\":{spooled_at_epoch_ms},\"payload\":").as_bytes());
        line.extend_from_slice(payload);
        line.extend_from_slice(b"}\n");

        let mut file: File = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&file_path)?;
        file.write_all(&line)?;
        file.sync_all()
    }

    fn spool_file_path(&self) -> PathBuf {
        let day_bucket = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_secs() / 86_400)
            .unwrap_or(0);
        self.directory.join(format!("rust-dataplane-{day_bucket}.spool"))
    }

    #[cfg(test)]
    pub fn directory(&self) -> &Path {
        &self.directory
    }
}

/// Minimal JSON-string escaper sufficient for Kafka topic names and partition keys
/// (canonical instrument IDs / "UNMAPPED"), which never contain control characters in
/// practice; still escapes quotes/backslashes/control chars defensively.
fn write_json_string(out: &mut Vec<u8>, s: &str) {
    out.push(b'"');
    for c in s.chars() {
        match c {
            '"' => out.extend_from_slice(b"\\\""),
            '\\' => out.extend_from_slice(b"\\\\"),
            '\n' => out.extend_from_slice(b"\\n"),
            '\r' => out.extend_from_slice(b"\\r"),
            '\t' => out.extend_from_slice(b"\\t"),
            c if (c as u32) < 0x20 => {
                out.extend_from_slice(format!("\\u{:04x}", c as u32).as_bytes());
            }
            c => {
                let mut buf = [0u8; 4];
                out.extend_from_slice(c.encode_utf8(&mut buf).as_bytes());
            }
        }
    }
    out.push(b'"');
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    fn temp_dir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("rust-dataplane-spool-test-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        dir
    }

    #[test]
    fn appends_a_well_formed_json_line_and_creates_the_directory() {
        let dir = temp_dir("append");
        let spool = DiskSpool::new(dir.clone());

        spool.append("marketdata.ticks", "NSE:NIFTY50-INDEX", br#"{"last_price_paise":12345}"#)
            .expect("spool append should succeed");

        let files: Vec<_> = fs::read_dir(&dir).unwrap().collect();
        assert_eq!(files.len(), 1, "expected exactly one spool file");

        let content = fs::read_to_string(files[0].as_ref().unwrap().path()).unwrap();
        assert!(content.contains("\"topic\":\"marketdata.ticks\""));
        assert!(content.contains("\"key\":\"NSE:NIFTY50-INDEX\""));
        assert!(content.contains("\"last_price_paise\":12345"));
        assert!(content.ends_with('\n'));

        let parsed: serde_json::Value = serde_json::from_str(content.trim_end()).expect("spooled line must be valid JSON");
        assert_eq!(parsed["payload"]["last_price_paise"], 12345);

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn appends_multiple_records_as_separate_lines_without_corrupting_earlier_entries() {
        let dir = temp_dir("multi");
        let spool = DiskSpool::new(dir.clone());

        spool.append("t", "k1", br#"{"n":1}"#).unwrap();
        spool.append("t", "k2", br#"{"n":2}"#).unwrap();
        spool.append("t", "k3", br#"{"n":3}"#).unwrap();

        let files: Vec<_> = fs::read_dir(&dir).unwrap().collect();
        let content = fs::read_to_string(files[0].as_ref().unwrap().path()).unwrap();
        let lines: Vec<&str> = content.lines().collect();
        assert_eq!(lines.len(), 3);
        for (i, line) in lines.iter().enumerate() {
            let parsed: serde_json::Value = serde_json::from_str(line).unwrap();
            assert_eq!(parsed["payload"]["n"], i as i64 + 1);
        }

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn escapes_special_characters_in_topic_and_key() {
        let dir = temp_dir("escape");
        let spool = DiskSpool::new(dir.clone());

        spool.append("to\"pic", "ke\\y\nline", br#"{"n":1}"#).unwrap();

        let files: Vec<_> = fs::read_dir(&dir).unwrap().collect();
        let content = fs::read_to_string(files[0].as_ref().unwrap().path()).unwrap();
        let parsed: serde_json::Value = serde_json::from_str(content.trim_end()).expect("must still be valid JSON despite special chars");
        assert_eq!(parsed["topic"], "to\"pic");
        assert_eq!(parsed["key"], "ke\\y\nline");

        let _ = fs::remove_dir_all(&dir);
    }
}
