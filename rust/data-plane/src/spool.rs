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
//! identical.
//!
//! D2 remediation: `replay()` below reads each spooled file in order and republishes
//! every record through a caller-supplied closure (`KafkaEventPublisher::replay_spool`
//! wires this to the real producer; tests inject a fake). A record is only ever
//! removed from the spool file once the closure reports success for that exact
//! record -- the file is never truncated, deleted, or rewritten to drop a record
//! before that record's publish attempt has returned `Ok`. On the first failure
//! within a file, replay stops immediately: every record from that point onward
//! (the failed one and everything after it) is preserved untouched, in original
//! order, and no subsequent spool file is touched. This guarantees at-least-once
//! semantics identical to the live publish path (see `kafka_publisher`): a crash or
//! an I/O error partway through a rewrite can at worst cause an already-acknowledged
//! record to be replayed again (harmless duplicate, already true of this crate's
//! non-idempotent producer), never a silent loss of a not-yet-acknowledged one.

use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::Path;
use std::path::PathBuf;
use std::time::{SystemTime, UNIX_EPOCH};

pub struct DiskSpool {
    directory: PathBuf,
}

/// One record read back from a spool file, ready to be handed to a publisher.
pub struct SpooledRecord {
    pub topic: String,
    pub key: String,
    /// The original `payload` JSON value, re-serialized to bytes for publishing.
    pub payload: Vec<u8>,
}

/// Outcome of a single `replay()` call across every file in the spool directory.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct ReplayStats {
    pub files_fully_replayed: usize,
    pub records_replayed: usize,
    pub records_remaining: usize,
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

    /// Replays every spool file in the directory, oldest first (lexicographic file
    /// name order, which matches the day-bucket naming scheme), publishing each
    /// record in turn via `publish_fn`. Stops at the first publish failure (Kafka is
    /// presumed unreachable) and leaves every remaining record -- in the current file
    /// and every subsequent file -- completely untouched. See the module docs for the
    /// exact no-premature-delete guarantee.
    pub fn replay<F>(&self, mut publish_fn: F) -> io::Result<ReplayStats>
    where
        F: FnMut(&SpooledRecord) -> bool,
    {
        let mut stats = ReplayStats::default();
        if !self.directory.exists() {
            return Ok(stats);
        }

        let mut files: Vec<PathBuf> = fs::read_dir(&self.directory)?
            .filter_map(|entry| entry.ok().map(|e| e.path()))
            .filter(|p| p.extension().map(|ext| ext == "spool").unwrap_or(false))
            .collect();
        files.sort();

        let mut stopped_early = false;
        for file_path in files {
            if stopped_early {
                // A previous file hit a publish failure; preserve every later file
                // untouched rather than reordering across files.
                stats.records_remaining += count_lines(&file_path)?;
                continue;
            }

            let content = fs::read_to_string(&file_path)?;
            let lines: Vec<&str> = content.lines().collect();
            let mut replayed_in_file = 0usize;

            for line in &lines {
                if line.trim().is_empty() {
                    replayed_in_file += 1;
                    continue;
                }
                let record = match parse_line(line) {
                    Some(r) => r,
                    None => {
                        // Corrupt/unparseable line: never silently drop it. Stop here so
                        // it (and everything after it) stays on disk for manual
                        // inspection instead of being replayed or deleted blindly.
                        stopped_early = true;
                        break;
                    }
                };
                if publish_fn(&record) {
                    replayed_in_file += 1;
                } else {
                    stopped_early = true;
                    break;
                }
            }

            stats.records_replayed += replayed_in_file;

            if replayed_in_file == lines.len() {
                // Every record in this file was acknowledged -- safe to remove the
                // whole file now, after the fact, never before.
                fs::remove_file(&file_path)?;
                stats.files_fully_replayed += 1;
            } else {
                // Partial progress (or zero progress): rewrite the file to contain only
                // the records at and after the first failure, via write-to-temp +
                // atomic rename, so a crash mid-rewrite leaves the ORIGINAL file (with
                // every unacknowledged record still present) intact rather than a
                // half-written one.
                let remaining = &lines[replayed_in_file..];
                stats.records_remaining += remaining.len();
                rewrite_remaining(&file_path, remaining)?;
            }
        }

        Ok(stats)
    }

    fn spool_file_path(&self) -> PathBuf {
        let day_bucket = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_secs() / 86_400)
            .unwrap_or(0);
        self.directory.join(format!("rust-dataplane-{day_bucket}.spool"))
    }

    pub fn directory(&self) -> &Path {
        &self.directory
    }
}

fn count_lines(file_path: &Path) -> io::Result<usize> {
    Ok(fs::read_to_string(file_path)?
        .lines()
        .filter(|l| !l.trim().is_empty())
        .count())
}

fn parse_line(line: &str) -> Option<SpooledRecord> {
    let value: serde_json::Value = serde_json::from_str(line).ok()?;
    let topic = value.get("topic")?.as_str()?.to_string();
    let key = value.get("key")?.as_str()?.to_string();
    let payload = value.get("payload")?;
    let payload_bytes = serde_json::to_vec(payload).ok()?;
    Some(SpooledRecord { topic, key, payload: payload_bytes })
}

/// Writes `remaining` lines to a temp file in the same directory, `fsync`s it, then
/// atomically renames it over `file_path`. `fs::rename` within the same directory is
/// atomic on both the Windows and POSIX filesystems this spool targets, so readers
/// (including a concurrent `replay()` call, though none is expected) never observe a
/// partially-written file.
fn rewrite_remaining(file_path: &Path, remaining: &[&str]) -> io::Result<()> {
    if remaining.is_empty() {
        return fs::remove_file(file_path);
    }
    let tmp_path = file_path.with_extension("spool.tmp");
    {
        let mut tmp = File::create(&tmp_path)?;
        for line in remaining {
            tmp.write_all(line.as_bytes())?;
            tmp.write_all(b"\n")?;
        }
        tmp.sync_all()?;
    }
    fs::rename(&tmp_path, file_path)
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

    #[test]
    fn replay_removes_the_file_only_after_every_record_is_acknowledged() {
        let dir = temp_dir("replay-all-ok");
        let spool = DiskSpool::new(dir.clone());
        spool.append("t", "k1", br#"{"n":1}"#).unwrap();
        spool.append("t", "k2", br#"{"n":2}"#).unwrap();
        spool.append("t", "k3", br#"{"n":3}"#).unwrap();

        let mut published: Vec<String> = Vec::new();
        let stats = spool.replay(|record| {
            published.push(record.key.clone());
            true
        }).unwrap();

        assert_eq!(stats.records_replayed, 3);
        assert_eq!(stats.records_remaining, 0);
        assert_eq!(stats.files_fully_replayed, 1);
        assert_eq!(published, vec!["k1", "k2", "k3"]);
        assert!(fs::read_dir(&dir).unwrap().next().is_none(), "spool file must be removed once every record is acknowledged");

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn replay_never_deletes_a_record_before_its_publish_attempt_succeeds() {
        let dir = temp_dir("replay-first-fails");
        let spool = DiskSpool::new(dir.clone());
        spool.append("t", "k1", br#"{"n":1}"#).unwrap();
        spool.append("t", "k2", br#"{"n":2}"#).unwrap();

        // Every publish attempt fails (simulated Kafka outage).
        let stats = spool.replay(|_record| false).unwrap();

        assert_eq!(stats.records_replayed, 0);
        assert_eq!(stats.records_remaining, 2);

        let files: Vec<_> = fs::read_dir(&dir).unwrap().collect();
        assert_eq!(files.len(), 1, "spool file must still exist: nothing was acknowledged");
        let content = fs::read_to_string(files[0].as_ref().unwrap().path()).unwrap();
        let lines: Vec<&str> = content.lines().collect();
        assert_eq!(lines.len(), 2, "both unacknowledged records must remain on disk, byte-for-byte");
        let first: serde_json::Value = serde_json::from_str(lines[0]).unwrap();
        let second: serde_json::Value = serde_json::from_str(lines[1]).unwrap();
        assert_eq!(first["payload"]["n"], 1);
        assert_eq!(second["payload"]["n"], 2);

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn replay_keeps_only_the_unacknowledged_tail_after_a_partial_success() {
        let dir = temp_dir("replay-partial");
        let spool = DiskSpool::new(dir.clone());
        spool.append("t", "k1", br#"{"n":1}"#).unwrap();
        spool.append("t", "k2", br#"{"n":2}"#).unwrap();
        spool.append("t", "k3", br#"{"n":3}"#).unwrap();

        // First record is acknowledged by "Kafka", second fails (simulated outage
        // starting mid-file); replay must stop immediately rather than skip ahead to k3.
        let stats = spool.replay(|record| record.key == "k1").unwrap();

        assert_eq!(stats.records_replayed, 1);
        assert_eq!(stats.records_remaining, 2);

        let files: Vec<_> = fs::read_dir(&dir).unwrap().collect();
        assert_eq!(files.len(), 1);
        let content = fs::read_to_string(files[0].as_ref().unwrap().path()).unwrap();
        let lines: Vec<&str> = content.lines().collect();
        assert_eq!(lines.len(), 2, "only the acknowledged k1 record is removed; k2 and k3 remain, in order");
        let k2: serde_json::Value = serde_json::from_str(lines[0]).unwrap();
        let k3: serde_json::Value = serde_json::from_str(lines[1]).unwrap();
        assert_eq!(k2["payload"]["n"], 2);
        assert_eq!(k3["payload"]["n"], 3);

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn replay_stops_at_the_first_failing_file_and_leaves_later_files_completely_untouched() {
        let dir = temp_dir("replay-multi-file");
        let spool = DiskSpool::new(dir.clone());
        // Force two distinct files by writing directly (append() always targets
        // today's day-bucket file, so build two files with deterministic names here).
        fs::create_dir_all(&dir).unwrap();
        fs::write(dir.join("rust-dataplane-1.spool"), "{\"topic\":\"t\",\"key\":\"old-1\",\"spooled_at_epoch_ms\":1,\"payload\":{\"n\":1}}\n").unwrap();
        fs::write(dir.join("rust-dataplane-2.spool"), "{\"topic\":\"t\",\"key\":\"new-1\",\"spooled_at_epoch_ms\":2,\"payload\":{\"n\":2}}\n").unwrap();

        // The older file's only record fails to publish.
        let stats = spool.replay(|record| record.key != "old-1").unwrap();

        assert_eq!(stats.records_replayed, 0);
        assert_eq!(stats.records_remaining, 2);
        assert!(dir.join("rust-dataplane-1.spool").exists(), "failing file must remain untouched");
        assert!(dir.join("rust-dataplane-2.spool").exists(), "later file must be left completely alone, not reordered ahead of the failing one");
        let later_content = fs::read_to_string(dir.join("rust-dataplane-2.spool")).unwrap();
        assert!(later_content.contains("new-1"), "later file content must be unchanged");

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn replay_on_missing_directory_is_a_noop() {
        let dir = temp_dir("replay-missing");
        let spool = DiskSpool::new(dir.clone());

        let stats = spool.replay(|_| true).unwrap();

        assert_eq!(stats, ReplayStats::default());
    }
}
