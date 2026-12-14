use bincode::Options as BincodeOptions;
use gity_ipc::{bounded_bincode, LogEntry};
use serde::{Deserialize, Serialize};
use sled::Tree;
use std::{
    collections::{HashMap, VecDeque},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::SystemTime,
};
use tracing::warn;

#[derive(Clone)]
pub struct LogBook {
    inner: Arc<Mutex<HashMap<PathBuf, VecDeque<LogEntryRecord>>>>,
    capacity: usize,
    tree: Option<Tree>,
}

#[derive(Clone, Debug)]
pub struct LogEntryRecord {
    pub timestamp: SystemTime,
    pub message: String,
}

impl LogBook {
    pub fn new(capacity: usize) -> Self {
        Self {
            inner: Arc::new(Mutex::new(HashMap::new())),
            capacity,
            tree: None,
        }
    }

    pub fn with_persistence(capacity: usize, tree: Tree) -> Self {
        Self {
            inner: Arc::new(Mutex::new(HashMap::new())),
            capacity,
            tree: Some(tree),
        }
    }

    pub fn record(&self, repo_path: &Path, message: impl Into<String>) -> LogEntry {
        let entry = LogEntryRecord {
            timestamp: SystemTime::now(),
            message: message.into(),
        };
        {
            let mut guard = self.inner.lock().expect("log book poisoned");
            let buf = guard.entry(repo_path.to_path_buf()).or_default();
            buf.push_back(entry.clone());
            if buf.len() > self.capacity {
                buf.pop_front();
            }
        }
        if let Some(tree) = &self.tree {
            let record = PersistedLogEntry::from_entry(repo_path, &entry);
            if let Ok(bytes) = bounded_bincode().serialize(&record) {
                let key = log_key(repo_path, entry.timestamp);
                if let Err(err) = tree.insert(key, bytes) {
                    warn!("failed to persist log entry: {}", err);
                }
            }
        }
        LogEntry {
            repo_path: repo_path.to_path_buf(),
            message: entry.message.clone(),
            timestamp: entry.timestamp,
        }
    }

    pub fn recent(&self, repo_path: &Path, limit: usize) -> Vec<LogEntry> {
        let guard = self.inner.lock().expect("log book poisoned");
        guard
            .get(repo_path)
            .map(|buf| {
                buf.iter()
                    .rev()
                    .take(limit)
                    .cloned()
                    .collect::<Vec<_>>()
                    .into_iter()
                    .rev()
                    .map(|record| LogEntry {
                        repo_path: repo_path.to_path_buf(),
                        message: record.message,
                        timestamp: record.timestamp,
                    })
                    .collect()
            })
            .unwrap_or_else(|| {
                if let Some(tree) = &self.tree {
                    load_from_tree(tree, repo_path, limit)
                } else {
                    Vec::new()
                }
            })
    }

    /// Prune log entries older than max_age from persistent storage.
    /// Returns the number of entries pruned.
    pub fn prune_old_entries(&self, max_age: std::time::Duration) -> usize {
        let Some(tree) = &self.tree else { return 0 };

        let cutoff = SystemTime::now()
            .checked_sub(max_age)
            .unwrap_or(SystemTime::UNIX_EPOCH);
        let cutoff_nanos = cutoff
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();

        let keys_to_remove: Vec<_> = tree
            .iter()
            .filter_map(|result| result.ok())
            .filter_map(|(key, _)| {
                // Log key format: repo_path_bytes + 0x00 + timestamp_nanos_be_bytes (u128)
                // The timestamp is in the last 16 bytes of the key
                if key.len() < 17 {
                    return None; // Invalid key format
                }
                let ts_bytes: [u8; 16] = key[key.len() - 16..].try_into().ok()?;
                let timestamp_nanos = u128::from_be_bytes(ts_bytes);
                if timestamp_nanos < cutoff_nanos {
                    Some(key)
                } else {
                    None
                }
            })
            .collect();

        let mut pruned = 0;
        for key in keys_to_remove {
            if tree.remove(&key).is_ok() {
                pruned += 1;
            }
        }

        pruned
    }
}

fn log_key(repo_path: &Path, timestamp: SystemTime) -> Vec<u8> {
    let mut key = repo_path.to_string_lossy().as_bytes().to_vec();
    key.push(0);
    let ts = timestamp
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    key.extend_from_slice(&ts.to_be_bytes());
    key
}

fn load_from_tree(tree: &Tree, repo_path: &Path, limit: usize) -> Vec<LogEntry> {
    let prefix = {
        let mut p = repo_path.to_string_lossy().as_bytes().to_vec();
        p.push(0);
        p
    };
    // Enforce reasonable limits to prevent memory exhaustion
    let max_entries = limit.min(10_000);
    let mut entries: Vec<LogEntry> = tree
        .scan_prefix(prefix)
        .rev()
        .take(max_entries)
        .filter_map(|result| {
            let (_, value) = result.ok()?;
            // Skip oversized entries
            if value.len() > MAX_LOG_ENTRY_SIZE {
                warn!("skipping oversized log entry: {} bytes", value.len());
                return None;
            }
            let record = bounded_bincode()
                .deserialize::<PersistedLogEntry>(&value)
                .ok()?;
            Some(LogEntry {
                repo_path: record.repo_path.clone(),
                message: record.message,
                timestamp: record.timestamp,
            })
        })
        .collect();
    // The sled keys sort by timestamp, so the reverse scan yields newest first.
    // Keep the same oldest-first contract as the in-memory path.
    entries.reverse();
    entries
}

/// Maximum allowed log entry size (1MB)
const MAX_LOG_ENTRY_SIZE: usize = 1_048_576;

#[derive(Debug, Serialize, Deserialize)]
struct PersistedLogEntry {
    repo_path: PathBuf,
    message: String,
    timestamp: SystemTime,
}

impl PersistedLogEntry {
    fn from_entry(repo_path: &Path, entry: &LogEntryRecord) -> Self {
        Self {
            repo_path: repo_path.to_path_buf(),
            message: entry.message.clone(),
            timestamp: entry.timestamp,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{thread, time::Duration};

    fn tree() -> Tree {
        sled::Config::new()
            .temporary(true)
            .open()
            .expect("open temporary sled db")
            .open_tree("logs")
            .expect("open logs tree")
    }

    fn record(book: &LogBook, repo: &Path, message: &str) {
        book.record(repo, message);
        // Log keys use nanoseconds; keep test records distinct on coarse clocks.
        thread::sleep(Duration::from_millis(1));
    }

    fn messages(entries: Vec<LogEntry>) -> Vec<String> {
        entries.into_iter().map(|entry| entry.message).collect()
    }

    #[test]
    fn enforces_capacity_and_limit_in_memory() {
        let book = LogBook::new(2);
        let repo = Path::new("/repo");
        record(&book, repo, "one");
        record(&book, repo, "two");
        record(&book, repo, "three");

        assert_eq!(messages(book.recent(repo, 10)), ["two", "three"]);
        assert_eq!(messages(book.recent(repo, 1)), ["three"]);
    }

    #[test]
    fn restores_oldest_first_after_restart() {
        let tree = tree();
        let repo = Path::new("/repo");
        let book = LogBook::with_persistence(10, tree.clone());
        record(&book, repo, "one");
        record(&book, repo, "two");
        record(&book, repo, "three");

        let restarted = LogBook::with_persistence(10, tree);
        assert_eq!(messages(restarted.recent(repo, 2)), ["two", "three"]);
    }

    #[test]
    fn scans_only_the_requested_repository_prefix() {
        let tree = tree();
        let repo = Path::new("/repo");
        let other = Path::new("/repo2");
        let book = LogBook::with_persistence(10, tree.clone());
        record(&book, repo, "repo");
        record(&book, other, "repo2");

        let restarted = LogBook::with_persistence(10, tree);
        assert_eq!(messages(restarted.recent(repo, 10)), ["repo"]);
        assert_eq!(messages(restarted.recent(other, 10)), ["repo2"]);
    }

    #[test]
    fn prunes_only_entries_older_than_cutoff() {
        let tree = tree();
        let repo = Path::new("/repo");
        let book = LogBook::with_persistence(10, tree.clone());
        record(&book, repo, "old");
        let old_key = tree
            .iter()
            .keys()
            .next()
            .expect("old entry key")
            .expect("read old entry key");
        record(&book, repo, "new");

        // Make the first entry unambiguously older than the cutoff while keeping
        // the second entry fresh.
        let old_value = tree
            .get(&old_key)
            .expect("read old entry")
            .expect("old value");
        tree.remove(&old_key).expect("remove old entry");
        let old_timestamp = SystemTime::now()
            .checked_sub(Duration::from_secs(3600))
            .expect("old timestamp");
        let old_record = PersistedLogEntry {
            repo_path: repo.to_path_buf(),
            message: bounded_bincode()
                .deserialize::<PersistedLogEntry>(&old_value)
                .expect("decode old entry")
                .message,
            timestamp: old_timestamp,
        };
        tree.insert(
            log_key(repo, old_timestamp),
            bounded_bincode()
                .serialize(&old_record)
                .expect("encode old entry"),
        )
        .expect("rewrite old entry");

        assert_eq!(book.prune_old_entries(Duration::from_secs(60)), 1);
        let restarted = LogBook::with_persistence(10, tree);
        assert_eq!(messages(restarted.recent(repo, 10)), ["new"]);
    }
}
