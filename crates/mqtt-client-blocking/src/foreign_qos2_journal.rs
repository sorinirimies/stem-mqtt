//! Private Linux journal experiment. This is not a durable MQTT session.
//!
//! The caller must exclusively control the path and prevent replacement or
//! rollback. Locks are advisory. A filesystem/device that lies about fsync is
//! outside this experiment's contract. This bounded append-only file has no
//! compaction; it fails closed on a malformed tail instead of truncating it.

use std::{
    fs::{File, OpenOptions},
    io::{self, Read, Seek, SeekFrom, Write},
    path::Path,
};

const MAGIC: &[u8; 8] = b"MQ2J\x00\x00\x00\x01";
const MAX_RECORD: usize = 20 * 1024 * 1024;
const MAX_JOURNAL: u64 = 128 * 1024 * 1024;
const MAX_RECORDS: u64 = 65_536;
const FRAME_OVERHEAD: u64 = 8 + 4 + 8;

#[derive(Debug, thiserror::Error)]
pub(crate) enum JournalError {
    #[error("journal I/O: {0}")]
    Io(#[from] io::Error),
    #[error("journal lock is unavailable")]
    Locked,
    #[error("journal is malformed or truncated")]
    Corrupt,
    #[error("journal capacity exceeded")]
    Capacity,
    #[error("journal sequence exhausted")]
    Exhausted,
    #[error("journal must be reopened after an uncertain I/O result")]
    Poisoned,
}

/// The lock is held on `file` for this value's entire lifetime. `records` are
/// returned only on open and are not an application-facing delivery queue.
pub(crate) struct Journal {
    file: File,
    sequence: u64,
    length: u64,
    poisoned: bool,
}

// A corruption check only, not authentication or rollback detection.
fn checksum(data: &[u8]) -> u64 {
    data.iter().fold(0xcbf29ce484222325u64, |sum, byte| {
        (sum ^ u64::from(*byte)).wrapping_mul(0x100000001b3)
    })
}

impl Journal {
    pub(crate) fn open(path: &Path) -> Result<(Self, Vec<Vec<u8>>), JournalError> {
        let parent = path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        let (mut file, created) = match OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(path)
        {
            Ok(file) => (file, true),
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                (OpenOptions::new().read(true).write(true).open(path)?, false)
            }
            Err(error) => return Err(error.into()),
        };
        file.try_lock().map_err(|_| JournalError::Locked)?;
        if !file.metadata()?.is_file() {
            return Err(JournalError::Corrupt);
        }
        if created {
            file.write_all(MAGIC)?;
            file.sync_all()?;
            // Persist creation of the directory entry, not just file contents.
            File::open(parent)?.sync_all()?;
        }
        let length = file.metadata()?.len();
        if !(MAGIC.len() as u64..=MAX_JOURNAL).contains(&length) {
            return Err(JournalError::Corrupt);
        }
        file.seek(SeekFrom::Start(0))?;
        let mut bytes = Vec::new();
        (&mut file).take(MAX_JOURNAL + 1).read_to_end(&mut bytes)?;
        if bytes.len() as u64 != length || !bytes.starts_with(MAGIC) {
            return Err(JournalError::Corrupt);
        }
        let mut cursor = MAGIC.len();
        let mut sequence = 0u64;
        let mut records = Vec::new();
        while cursor < bytes.len() {
            let start = cursor;
            let header_end = cursor.checked_add(12).ok_or(JournalError::Corrupt)?;
            let header = bytes.get(cursor..header_end).ok_or(JournalError::Corrupt)?;
            let actual_sequence = u64::from_be_bytes(header[..8].try_into().expect("fixed slice"));
            let record_len =
                u32::from_be_bytes(header[8..].try_into().expect("fixed slice")) as usize;
            if record_len > MAX_RECORD {
                return Err(JournalError::Corrupt);
            }
            sequence = sequence.checked_add(1).ok_or(JournalError::Exhausted)?;
            if sequence > MAX_RECORDS || sequence != actual_sequence {
                return Err(JournalError::Corrupt);
            }
            cursor = header_end
                .checked_add(record_len)
                .ok_or(JournalError::Corrupt)?;
            let end = cursor.checked_add(8).ok_or(JournalError::Corrupt)?;
            let content = bytes.get(header_end..cursor).ok_or(JournalError::Corrupt)?;
            let digest = bytes.get(cursor..end).ok_or(JournalError::Corrupt)?;
            if checksum(&bytes[start..cursor])
                != u64::from_be_bytes(digest.try_into().expect("fixed slice"))
            {
                return Err(JournalError::Corrupt);
            }
            records.push(content.to_vec());
            cursor = end;
        }
        // A prior failed creation may have left a valid-looking header but
        // uncertain file or directory synchronization. Re-establish both
        // barriers before permitting the first append on every open.
        file.sync_all()?;
        File::open(parent)?.sync_all()?;
        file.seek(SeekFrom::End(0))?;
        Ok((
            Self {
                file,
                sequence,
                length,
                poisoned: false,
            },
            records,
        ))
    }

    pub(crate) fn append(&mut self, data: &[u8]) -> Result<u64, JournalError> {
        self.append_with_sync(data, File::sync_all)
    }

    fn append_with_sync(
        &mut self,
        data: &[u8],
        sync: impl FnOnce(&File) -> io::Result<()>,
    ) -> Result<u64, JournalError> {
        if self.poisoned {
            return Err(JournalError::Poisoned);
        }
        if data.len() > MAX_RECORD {
            return Err(JournalError::Capacity);
        }
        let length = self
            .length
            .checked_add(FRAME_OVERHEAD)
            .and_then(|n| n.checked_add(data.len() as u64))
            .ok_or(JournalError::Capacity)?;
        if length > MAX_JOURNAL {
            return Err(JournalError::Capacity);
        }
        let sequence = self
            .sequence
            .checked_add(1)
            .ok_or(JournalError::Exhausted)?;
        if sequence > MAX_RECORDS {
            return Err(JournalError::Capacity);
        }
        let mut frame = Vec::with_capacity(FRAME_OVERHEAD as usize + data.len());
        frame.extend_from_slice(&sequence.to_be_bytes());
        frame.extend_from_slice(&(data.len() as u32).to_be_bytes());
        frame.extend_from_slice(data);
        frame.extend_from_slice(&checksum(&frame).to_be_bytes());
        if let Err(error) = self.file.write_all(&frame).and_then(|()| sync(&self.file)) {
            // Some/all of the frame may exist on disk despite the error. No
            // further output is safe until close and strict recovery.
            self.poisoned = true;
            return Err(JournalError::Io(error));
        }
        self.sequence = sequence;
        self.length = length;
        Ok(sequence)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        fs,
        path::PathBuf,
        process::Command,
        sync::atomic::{AtomicU64, Ordering},
    };

    static NEXT_DIR: AtomicU64 = AtomicU64::new(0);

    struct TestDir(PathBuf);
    impl TestDir {
        fn new() -> Self {
            let path = std::env::temp_dir().join(format!(
                "stem-qos2-journal-{}-{}",
                std::process::id(),
                NEXT_DIR.fetch_add(1, Ordering::Relaxed)
            ));
            fs::create_dir(&path).unwrap();
            Self(path)
        }
        fn path(&self) -> PathBuf {
            self.0.join("journal")
        }
    }
    impl Drop for TestDir {
        fn drop(&mut self) {
            fs::remove_dir_all(&self.0).unwrap();
        }
    }

    #[test]
    fn creates_syncs_reopens_and_continues_ordered_records() {
        let dir = TestDir::new();
        let path = dir.path();
        let (mut journal, records) = Journal::open(&path).unwrap();
        assert!(records.is_empty());
        assert_eq!(journal.append(b"first").unwrap(), 1);
        assert_eq!(journal.append(b"second").unwrap(), 2);
        drop(journal);
        let (mut journal, records) = Journal::open(&path).unwrap();
        assert_eq!(records, [b"first".to_vec(), b"second".to_vec()]);
        assert_eq!(journal.append(b"third").unwrap(), 3);
        drop(journal);
        let (_, records) = Journal::open(&path).unwrap();
        assert_eq!(
            records,
            [b"first".to_vec(), b"second".to_vec(), b"third".to_vec()]
        );
    }

    #[test]
    fn child_lock_probe() {
        let Some(path) = std::env::var_os("STEM_QOS2_LOCK_PROBE") else {
            return;
        };
        let expected_locked = std::env::var_os("STEM_QOS2_EXPECT_LOCKED").is_some();
        let result = Journal::open(Path::new(&path));
        if expected_locked {
            assert!(matches!(result, Err(JournalError::Locked)));
        } else {
            assert!(result.is_ok());
        }
    }

    #[test]
    fn exclusive_lock_covers_process_lifetime() {
        let dir = TestDir::new();
        let path = dir.path();
        let (journal, _) = Journal::open(&path).unwrap();
        let probe = |locked: bool| {
            let mut command = Command::new(std::env::current_exe().unwrap());
            command
                .args(["--exact", "foreign_qos2_journal::tests::child_lock_probe"])
                .env("STEM_QOS2_LOCK_PROBE", &path);
            if locked {
                command.env("STEM_QOS2_EXPECT_LOCKED", "1");
            } else {
                command.env_remove("STEM_QOS2_EXPECT_LOCKED");
            }
            assert!(command.status().unwrap().success());
        };
        probe(true);
        drop(journal);
        probe(false);
    }

    #[test]
    fn child_hold_lock() {
        let Some(path) = std::env::var_os("STEM_QOS2_LOCK_HOLDER") else {
            return;
        };
        let path = PathBuf::from(path);
        let (mut journal, _) = Journal::open(&path).unwrap();
        if std::env::var_os("STEM_QOS2_PARTIAL").is_some() {
            journal.file.write_all(&[0, 0, 0]).unwrap();
        } else {
            journal.append(b"durable intent").unwrap();
        }
        fs::write(path.with_extension("ready"), b"ready").unwrap();
        loop {
            std::thread::park();
        }
    }

    #[test]
    fn lock_releases_when_owner_process_is_killed() {
        let dir = TestDir::new();
        let path = dir.path();
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "foreign_qos2_journal::tests::child_hold_lock"])
            .env("STEM_QOS2_LOCK_HOLDER", &path)
            .spawn()
            .unwrap();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while !path.with_extension("ready").exists() && std::time::Instant::now() < deadline {
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        let locked = matches!(Journal::open(&path), Err(JournalError::Locked));
        child.kill().unwrap();
        child.wait().unwrap();
        assert!(locked, "child did not acquire the lock before the deadline");
        let (_, records) = Journal::open(&path).unwrap();
        assert_eq!(records, [b"durable intent".to_vec()]);
    }

    #[test]
    fn killed_writer_with_partial_record_fails_closed() {
        let dir = TestDir::new();
        let path = dir.path();
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "foreign_qos2_journal::tests::child_hold_lock"])
            .env("STEM_QOS2_LOCK_HOLDER", &path)
            .env("STEM_QOS2_PARTIAL", "1")
            .spawn()
            .unwrap();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while !path.with_extension("ready").exists() && std::time::Instant::now() < deadline {
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        let ready = path.with_extension("ready").exists();
        child.kill().unwrap();
        child.wait().unwrap();
        assert!(
            ready,
            "child did not write the partial record before the deadline"
        );
        assert!(matches!(Journal::open(&path), Err(JournalError::Corrupt)));
    }

    #[test]
    fn rejects_every_partial_final_frame_without_replacing_the_file() {
        let dir = TestDir::new();
        let path = dir.path();
        let (mut journal, _) = Journal::open(&path).unwrap();
        journal.append(b"committed").unwrap();
        let first_end = journal.length as usize;
        journal.append(b"next event").unwrap();
        drop(journal);
        let complete = fs::read(&path).unwrap();
        for cut in first_end + 1..complete.len() {
            fs::write(&path, &complete[..cut]).unwrap();
            assert!(
                matches!(Journal::open(&path), Err(JournalError::Corrupt)),
                "cut {cut}"
            );
            assert_eq!(fs::read(&path).unwrap(), &complete[..cut]);
        }
        // A cut exactly at an old valid frame boundary is indistinguishable
        // from rollback and requires an external trusted anchor to detect.
        fs::write(&path, &complete[..first_end]).unwrap();
        let (_, records) = Journal::open(&path).unwrap();
        assert_eq!(records, [b"committed".to_vec()]);
    }

    #[test]
    fn rejects_corruption_sequence_and_invalid_header() {
        let dir = TestDir::new();
        let path = dir.path();
        let (mut journal, _) = Journal::open(&path).unwrap();
        journal.append(b"event").unwrap();
        drop(journal);
        let original = fs::read(&path).unwrap();
        for index in [0, MAGIC.len() + 7, MAGIC.len() + 12, original.len() - 1] {
            let mut corrupt = original.clone();
            corrupt[index] ^= 1;
            fs::write(&path, &corrupt).unwrap();
            assert!(matches!(Journal::open(&path), Err(JournalError::Corrupt)));
            assert_eq!(fs::read(&path).unwrap(), corrupt);
        }
    }

    #[test]
    fn uncertain_sync_poisons_live_owner_and_reopen_retains_possible_intent() {
        let dir = TestDir::new();
        let path = dir.path();
        let (mut journal, _) = Journal::open(&path).unwrap();
        let result = journal.append_with_sync(b"possible intent", |_| {
            Err(io::Error::other("injected sync failure"))
        });
        assert!(matches!(result, Err(JournalError::Io(_))));
        assert!(matches!(
            journal.append(b"must not follow"),
            Err(JournalError::Poisoned)
        ));
        drop(journal);
        let (_, records) = Journal::open(&path).unwrap();
        assert_eq!(records, [b"possible intent".to_vec()]);
    }

    #[test]
    fn write_failure_poisons_owner_before_any_later_append() {
        let file = OpenOptions::new().write(true).open("/dev/full").unwrap();
        let mut journal = Journal {
            file,
            sequence: 0,
            length: MAGIC.len() as u64,
            poisoned: false,
        };
        assert!(matches!(journal.append(b"event"), Err(JournalError::Io(_))));
        assert!(matches!(
            journal.append(b"later"),
            Err(JournalError::Poisoned)
        ));
    }

    #[test]
    fn capacity_checks_precede_writes() {
        let dir = TestDir::new();
        let path = dir.path();
        let (mut journal, _) = Journal::open(&path).unwrap();
        let before = fs::read(&path).unwrap();
        assert!(matches!(
            journal.append(&vec![0; MAX_RECORD + 1]),
            Err(JournalError::Capacity)
        ));
        journal.length = MAX_JOURNAL;
        assert!(matches!(journal.append(b"x"), Err(JournalError::Capacity)));
        journal.length = MAGIC.len() as u64;
        journal.sequence = MAX_RECORDS;
        assert!(matches!(journal.append(b"x"), Err(JournalError::Capacity)));
        assert_eq!(fs::read(&path).unwrap(), before);
        drop(journal);
        let (_, records) = Journal::open(&path).unwrap();
        assert!(records.is_empty());
    }
}
