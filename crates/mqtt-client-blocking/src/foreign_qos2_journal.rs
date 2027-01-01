//! Private Linux journal experiment. This is not a durable MQTT session.
//!
//! The caller must exclusively control the path and prevent replacement or
//! rollback. Locks are advisory. A filesystem/device that lies about fsync is
//! outside this experiment's contract. The parent directory must already be
//! durably linked. After an unclean exit or any I/O failure, an independent
//! storage remediation/revalidation is required before recovery; reading cached
//! bytes or syncing a newly opened descriptor does not repair Linux writeback
//! EIO. After fork, the child must promptly close inherited journal descriptors;
//! copied owner state is unusable, and its open file description retains locks.
//! This bounded append-only file has no compaction and rejects malformed tails.

use std::{
    fs::{File, OpenOptions, TryLockError},
    io::{self, Read, Seek, SeekFrom, Write},
    os::unix::fs::{OpenOptionsExt, PermissionsExt},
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
    #[error("journal is fenced after an uncertain I/O result")]
    Poisoned,
    #[error("journal was inherited across fork; close its descriptor")]
    Forked,
    #[error("journal requires owner read/write and no group or world access")]
    Permissions,
    #[error("journal path must be absolute")]
    InvalidPath,
    #[error("journal final path component must not be a symbolic link")]
    Symlink,
}

/// The lock is held on `file` for this value's entire lifetime. `records` are
/// returned only on open and are not an application-facing delivery queue.
pub(crate) struct Journal {
    file: File,
    sequence: u64,
    length: u64,
    poisoned: bool,
    opener_pid: u32,
}

// A corruption check only, not authentication or rollback detection.
fn checksum(data: &[u8]) -> u64 {
    data.iter().fold(0xcbf29ce484222325u64, |sum, byte| {
        (sum ^ u64::from(*byte)).wrapping_mul(0x100000001b3)
    })
}

/// A caller assertion that the storage was independently remediated and
/// revalidated after any unclean termination or I/O error. This token is not
/// evidence: a future public API must specify the responsible operator and
/// concrete procedure, and must not silently manufacture it as a retry.
pub(crate) struct RevalidatedStorage(());
impl RevalidatedStorage {
    pub(crate) fn caller_attests_remediated() -> Self {
        Self(())
    }
}

fn parent_directory(path: &Path) -> &Path {
    path.parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."))
}

impl Journal {
    /// Explicit first creation on storage already verified healthy. Never
    /// replace or truncate a path, including an incomplete prior creation.
    pub(crate) fn create_new(path: &Path) -> Result<Self, JournalError> {
        if !path.is_absolute() {
            return Err(JournalError::InvalidPath);
        }
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(path)?;
        Self::finish_creation(path, file)
    }

    fn finish_creation(path: &Path, mut file: File) -> Result<Self, JournalError> {
        if !path.is_absolute() {
            return Err(JournalError::InvalidPath);
        }
        // A recovery opener may acquire the lock in the small interval after
        // create_new and before this lock. It sees an empty, invalid file and
        // fails closed without writing. Wait for that opener to release it.
        file.lock()?;
        Self::validate_metadata(&file)?;
        if file.metadata()?.len() != 0 {
            return Err(JournalError::Corrupt);
        }
        file.write_all(MAGIC)?;
        file.sync_all()?;
        File::open(parent_directory(path))?.sync_all()?;
        Ok(Self {
            file,
            sequence: 0,
            length: MAGIC.len() as u64,
            poisoned: false,
            opener_pid: std::process::id(),
        })
    }

    /// Open an existing journal only. Missing, empty or damaged storage never
    /// creates a replacement. Revalidation is a caller assertion, not a
    /// detection or repair of prior EIO, writeback loss, rollback or corruption.
    pub(crate) fn open_existing(
        path: &Path,
        revalidated: RevalidatedStorage,
    ) -> Result<(Self, Vec<Vec<u8>>), JournalError> {
        Self::open_existing_with_barriers(path, revalidated, File::sync_all, File::sync_all)
    }

    fn open_existing_with_barriers(
        path: &Path,
        _revalidated: RevalidatedStorage,
        sync_file: impl FnOnce(&File) -> io::Result<()>,
        sync_directory: impl FnOnce(&File) -> io::Result<()>,
    ) -> Result<(Self, Vec<Vec<u8>>), JournalError> {
        if !path.is_absolute() {
            return Err(JournalError::InvalidPath);
        }
        // The parent directory barrier must cover the file's actual directory
        // entry, not a symlink located in a different directory. The caller's
        // exclusive no-replacement contract also covers this check/open gap.
        if std::fs::symlink_metadata(path)?.file_type().is_symlink() {
            return Err(JournalError::Symlink);
        }
        let mut file = OpenOptions::new().read(true).write(true).open(path)?;
        file.try_lock().map_err(|error| match error {
            TryLockError::WouldBlock => JournalError::Locked,
            TryLockError::Error(error) => JournalError::Io(error),
        })?;
        Self::validate_metadata(&file)?;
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
        // A complete visible record or even MAGIC may exist only in the page
        // cache after a process died before sync. Commit the validated file and
        // its directory entry under the lock before exposing recovered state.
        // These barriers do NOT validate or repair prior writeback EIO; the
        // independent storage revalidation assertion is still required.
        sync_file(&file)?;
        let parent = File::open(parent_directory(path))?;
        sync_directory(&parent)?;
        file.seek(SeekFrom::End(0))?;
        Ok((
            Self {
                file,
                sequence,
                length,
                poisoned: false,
                opener_pid: std::process::id(),
            },
            records,
        ))
    }

    fn validate_metadata(file: &File) -> Result<(), JournalError> {
        let metadata = file.metadata()?;
        if !metadata.is_file() {
            return Err(JournalError::Corrupt);
        }
        let mode = metadata.permissions().mode();
        if mode & 0o600 != 0o600 || mode & 0o077 != 0 {
            return Err(JournalError::Permissions);
        }
        Ok(())
    }

    pub(crate) fn ensure_owner(&self) -> Result<(), JournalError> {
        if self.opener_pid != std::process::id() {
            return Err(JournalError::Forked);
        }
        if self.poisoned {
            return Err(JournalError::Poisoned);
        }
        Ok(())
    }

    pub(crate) fn has_reserve(
        &self,
        reserve_records: u64,
        reserve_bytes: u64,
    ) -> Result<bool, JournalError> {
        self.ensure_owner()?;
        Ok(self
            .sequence
            .checked_add(reserve_records)
            .is_some_and(|n| n <= MAX_RECORDS)
            && self
                .length
                .checked_add(reserve_bytes)
                .is_some_and(|n| n <= MAX_JOURNAL))
    }

    /// Check space for one record plus caller-computed terminalization reserve.
    /// A refusal occurs before any write and does not poison the journal.
    pub(crate) fn can_append_with_reserve(
        &self,
        data_len: usize,
        reserve_records: u64,
        reserve_bytes: u64,
    ) -> Result<bool, JournalError> {
        self.ensure_owner()?;
        if data_len > MAX_RECORD {
            return Ok(false);
        }
        let count = self
            .sequence
            .checked_add(1)
            .and_then(|n| n.checked_add(reserve_records));
        let bytes = self
            .length
            .checked_add(FRAME_OVERHEAD)
            .and_then(|n| n.checked_add(data_len as u64))
            .and_then(|n| n.checked_add(reserve_bytes));
        Ok(count.is_some_and(|n| n <= MAX_RECORDS) && bytes.is_some_and(|n| n <= MAX_JOURNAL))
    }

    pub(crate) fn append(&mut self, data: &[u8]) -> Result<u64, JournalError> {
        self.append_with_sync(data, File::sync_all)
    }

    #[cfg(test)]
    pub(crate) fn append_without_sync_for_fixture(
        &mut self,
        data: &[u8],
    ) -> Result<u64, JournalError> {
        self.append_with_sync(data, |_| Ok(()))
    }

    #[cfg(test)]
    pub(crate) fn fixture_remaining(&self) -> (u64, u64) {
        (MAX_RECORDS - self.sequence, MAX_JOURNAL - self.length)
    }

    #[cfg(test)]
    pub(crate) fn sync_fixture(&self) -> io::Result<()> {
        self.file.sync_all()
    }

    #[cfg(test)]
    pub(crate) fn simulate_inherited_owner(&mut self) {
        self.opener_pid = std::process::id().wrapping_add(1);
    }

    #[cfg(test)]
    pub(crate) fn inject_sync_failure(&mut self, data: &[u8]) -> Result<u64, JournalError> {
        self.append_with_sync(data, |_| Err(io::Error::other("injected sync failure")))
    }

    fn append_with_sync(
        &mut self,
        data: &[u8],
        sync: impl FnOnce(&File) -> io::Result<()>,
    ) -> Result<u64, JournalError> {
        self.append_with_io(data, |file, bytes| file.write_all(bytes), sync)
    }

    fn append_with_io(
        &mut self,
        data: &[u8],
        write: impl FnOnce(&mut File, &[u8]) -> io::Result<()>,
        sync: impl FnOnce(&File) -> io::Result<()>,
    ) -> Result<u64, JournalError> {
        self.ensure_owner()?;
        if let Err(error) = Self::validate_metadata(&self.file) {
            self.poisoned = true;
            return Err(error);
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
        if let Err(error) = write(&mut self.file, &frame).and_then(|()| sync(&self.file)) {
            // Some/all of the frame may exist on disk despite the error. No
            // further output is safe. Close and require external storage
            // remediation/revalidation before any recovery attempt.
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

    // A test-only assertion, not a demonstration of storage remediation.
    //
    // `flock` belongs to the open file description and survives `fork` until
    // the child execs or closes its copy. Another test in this binary may spawn
    // a process exactly as a previous owner is dropped, so reopening right
    // after a drop can legitimately observe `Locked`. Callers must retry; this
    // bounded retry only removes that harness artifact and never hides a
    // lock that outlives the deadline.
    fn recover(path: &Path) -> Result<(Journal, Vec<Vec<u8>>), JournalError> {
        crate::foreign_qos2_journal::tests::retry_locked(|| {
            Journal::open_existing(path, RevalidatedStorage::caller_attests_remediated())
        })
    }

    pub(super) fn retry_locked<T>(
        mut attempt: impl FnMut() -> Result<T, JournalError>,
    ) -> Result<T, JournalError> {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        loop {
            match attempt() {
                Err(JournalError::Locked) if std::time::Instant::now() < deadline => {
                    std::thread::sleep(std::time::Duration::from_millis(20));
                }
                other => return other,
            }
        }
    }

    #[test]
    fn recovery_missing_journal_never_creates_one() {
        let dir = TestDir::new();
        let path = dir.path();
        assert!(
            matches!(recover(&path), Err(JournalError::Io(error)) if error.kind() == io::ErrorKind::NotFound)
        );
        assert!(!path.exists());
    }

    #[test]
    fn new_file_has_no_group_or_world_permissions() {
        use std::os::unix::fs::PermissionsExt;
        let dir = TestDir::new();
        let path = dir.path();
        let _journal = Journal::create_new(&path).unwrap();
        assert_eq!(fs::metadata(path).unwrap().permissions().mode() & 0o077, 0);
    }

    #[test]
    fn existing_creation_is_not_replaced_and_insecure_mode_is_rejected() {
        let dir = TestDir::new();
        let path = dir.path();
        let mut journal = Journal::create_new(&path).unwrap();
        journal.append(b"retained").unwrap();
        let before = fs::read(&path).unwrap();
        assert!(
            matches!(Journal::create_new(&path), Err(JournalError::Io(error)) if error.kind() == io::ErrorKind::AlreadyExists)
        );
        assert_eq!(fs::read(&path).unwrap(), before);
        drop(journal);
        fs::set_permissions(&path, fs::Permissions::from_mode(0o644)).unwrap();
        assert!(matches!(recover(&path), Err(JournalError::Permissions)));
        assert_eq!(fs::read(&path).unwrap(), before);
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
        let (_, records) = recover(&path).unwrap();
        assert_eq!(records, [b"retained".to_vec()]);
    }

    #[test]
    fn recovery_racing_first_creation_rejects_empty_file_without_modifying_it() {
        let dir = TestDir::new();
        let path = dir.path();
        // Force the window after O_EXCL creation and before creator locking.
        let created = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&path)
            .unwrap();
        assert!(matches!(recover(&path), Err(JournalError::Corrupt)));
        assert_eq!(fs::metadata(&path).unwrap().len(), 0);
        let mut journal = Journal::finish_creation(&path, created).unwrap();
        journal.append(b"initialized").unwrap();
        drop(journal);
        let (_, records) = recover(&path).unwrap();
        assert_eq!(records, [b"initialized".to_vec()]);
    }

    #[test]
    fn creator_waits_for_a_racing_recovery_lock_then_initializes() {
        let dir = TestDir::new();
        let path = dir.path();
        let created = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&path)
            .unwrap();
        let other = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        other.try_lock().unwrap();
        let (started_tx, started_rx) = std::sync::mpsc::channel();
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let target = path.clone();
        let worker = std::thread::spawn(move || {
            started_tx.send(()).unwrap();
            let result = Journal::finish_creation(&target, created);
            done_tx.send(result).unwrap();
        });
        started_rx.recv().unwrap();
        assert!(matches!(
            done_rx.recv_timeout(std::time::Duration::from_millis(100)),
            Err(std::sync::mpsc::RecvTimeoutError::Timeout)
        ));
        assert!(matches!(recover(&path), Err(JournalError::Locked)));
        assert_eq!(fs::metadata(&path).unwrap().len(), 0);
        drop(other);
        let journal = done_rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .unwrap()
            .unwrap();
        drop(journal);
        worker.join().unwrap();
        assert!(recover(&path).is_ok());
    }

    #[test]
    fn mismatched_owner_pid_fences_copied_state_before_writing() {
        let dir = TestDir::new();
        let path = dir.path();
        let mut journal = Journal::create_new(&path).unwrap();
        let before = fs::read(&path).unwrap();
        // Simulates the PID relation after fork without calling unsafe fork in
        // this crate. It does not test descriptor inheritance in a real fork.
        journal.opener_pid = std::process::id().wrapping_add(1);
        assert!(matches!(
            journal.append(b"must not write"),
            Err(JournalError::Forked)
        ));
        assert_eq!(fs::read(&path).unwrap(), before);
        journal.opener_pid = std::process::id();
        assert_eq!(journal.append(b"owner only").unwrap(), 1);
    }

    #[test]
    fn relative_paths_fail_before_creation_or_recovery() {
        let path = Path::new("relative-journal-never-create");
        assert!(matches!(
            Journal::create_new(path),
            Err(JournalError::InvalidPath)
        ));
        assert!(matches!(recover(path), Err(JournalError::InvalidPath)));
        assert!(!path.exists());
    }

    #[test]
    fn creation_rejects_missing_owner_permissions_before_writing() {
        for mode in [0o000, 0o400, 0o200, 0o640] {
            let dir = TestDir::new();
            let path = dir.path();
            let file = OpenOptions::new()
                .read(true)
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(&path)
                .unwrap();
            fs::set_permissions(&path, fs::Permissions::from_mode(mode)).unwrap();
            assert!(
                matches!(
                    Journal::finish_creation(&path, file),
                    Err(JournalError::Permissions)
                ),
                "mode {mode:o}"
            );
            assert_eq!(fs::metadata(&path).unwrap().len(), 0);
        }
    }

    #[test]
    fn recovery_requires_both_barriers_for_complete_unsynced_file_and_magic() {
        use std::cell::Cell;
        for with_frame in [false, true] {
            let dir = TestDir::new();
            let path = dir.path();
            if with_frame {
                let mut journal = Journal::create_new(&path).unwrap();
                // Simulate process death after a complete write but before
                // fsync; returning success here is test-only fault injection.
                journal
                    .append_with_sync(b"visible but not committed", |_| Ok(()))
                    .unwrap();
            } else {
                // Simulate valid MAGIC written before initial file/dir sync.
                let mut file = OpenOptions::new()
                    .read(true)
                    .write(true)
                    .create_new(true)
                    .mode(0o600)
                    .open(&path)
                    .unwrap();
                file.write_all(MAGIC).unwrap();
            }
            let called = Cell::new(0);
            let result = Journal::open_existing_with_barriers(
                &path,
                RevalidatedStorage::caller_attests_remediated(),
                |_| {
                    called.set(1);
                    Err(io::Error::other("injected file sync failure"))
                },
                |_| {
                    called.set(2);
                    Ok(())
                },
            );
            assert!(matches!(result, Err(JournalError::Io(_))));
            assert_eq!(
                called.get(),
                1,
                "directory barrier cannot precede file barrier"
            );
            let called = Cell::new(0);
            let result = Journal::open_existing_with_barriers(
                &path,
                RevalidatedStorage::caller_attests_remediated(),
                |file| {
                    called.set(1);
                    file.sync_all()
                },
                |_| {
                    assert_eq!(called.get(), 1);
                    called.set(2);
                    Err(io::Error::other("injected directory sync failure"))
                },
            );
            assert!(matches!(result, Err(JournalError::Io(_))));
            assert_eq!(called.get(), 2);
            let called = Cell::new(0);
            let (_journal, records) = Journal::open_existing_with_barriers(
                &path,
                RevalidatedStorage::caller_attests_remediated(),
                |file| {
                    called.set(1);
                    file.sync_all()
                },
                |directory| {
                    assert_eq!(called.get(), 1);
                    called.set(2);
                    directory.sync_all()
                },
            )
            .unwrap();
            assert_eq!(called.get(), 2);
            if with_frame {
                assert_eq!(records, [b"visible but not committed".to_vec()]);
            } else {
                assert!(records.is_empty());
            }
        }
    }

    #[test]
    fn recovery_rejects_final_symlink_into_another_directory() {
        let dir = TestDir::new();
        let config = dir.0.join("config");
        let data = dir.0.join("data");
        fs::create_dir(&config).unwrap();
        fs::create_dir(&data).unwrap();
        let direct = data.join("journal");
        let mut journal = Journal::create_new(&direct).unwrap();
        journal.append(b"retained").unwrap();
        drop(journal);
        let before = fs::read(&direct).unwrap();
        let link = config.join("current");
        std::os::unix::fs::symlink(&direct, &link).unwrap();
        assert!(matches!(recover(&link), Err(JournalError::Symlink)));
        assert_eq!(fs::read(&direct).unwrap(), before);
        let (_, records) = recover(&direct).unwrap();
        assert_eq!(records, [b"retained".to_vec()]);
    }

    #[test]
    fn creates_syncs_reopens_and_continues_ordered_records() {
        let dir = TestDir::new();
        let path = dir.path();
        let mut journal = Journal::create_new(&path).unwrap();
        assert_eq!(journal.append(b"first").unwrap(), 1);
        assert_eq!(journal.append(b"second").unwrap(), 2);
        drop(journal);
        let (mut journal, records) = recover(&path).unwrap();
        assert_eq!(records, [b"first".to_vec(), b"second".to_vec()]);
        assert_eq!(journal.append(b"third").unwrap(), 3);
        drop(journal);
        let (_, records) = recover(&path).unwrap();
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
        let result = recover(Path::new(&path));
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
        let journal = Journal::create_new(&path).unwrap();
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
        let mut journal = Journal::create_new(&path).unwrap();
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
        let locked = matches!(recover(&path), Err(JournalError::Locked));
        child.kill().unwrap();
        child.wait().unwrap();
        assert!(locked, "child did not acquire the lock before the deadline");
        let (_, records) = recover(&path).unwrap();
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
        assert!(matches!(recover(&path), Err(JournalError::Corrupt)));
    }

    #[test]
    fn rejects_every_partial_final_frame_without_replacing_the_file() {
        let dir = TestDir::new();
        let path = dir.path();
        let mut journal = Journal::create_new(&path).unwrap();
        journal.append(b"committed").unwrap();
        let first_end = journal.length as usize;
        journal.append(b"next event").unwrap();
        drop(journal);
        let complete = fs::read(&path).unwrap();
        for cut in first_end + 1..complete.len() {
            fs::write(&path, &complete[..cut]).unwrap();
            assert!(
                matches!(recover(&path), Err(JournalError::Corrupt)),
                "cut {cut}"
            );
            assert_eq!(fs::read(&path).unwrap(), &complete[..cut]);
        }
        // A cut exactly at an old valid frame boundary is indistinguishable
        // from rollback and requires an external trusted anchor to detect.
        fs::write(&path, &complete[..first_end]).unwrap();
        let (_, records) = recover(&path).unwrap();
        assert_eq!(records, [b"committed".to_vec()]);
    }

    #[test]
    fn rejects_corruption_sequence_and_invalid_header() {
        let dir = TestDir::new();
        let path = dir.path();
        let mut journal = Journal::create_new(&path).unwrap();
        journal.append(b"event").unwrap();
        drop(journal);
        let original = fs::read(&path).unwrap();
        for index in [0, MAGIC.len() + 7, MAGIC.len() + 12, original.len() - 1] {
            let mut corrupt = original.clone();
            corrupt[index] ^= 1;
            fs::write(&path, &corrupt).unwrap();
            assert!(matches!(recover(&path), Err(JournalError::Corrupt)));
            assert_eq!(fs::read(&path).unwrap(), corrupt);
        }
    }

    #[test]
    fn synthetic_sync_error_poisons_owner_without_claiming_repair() {
        let dir = TestDir::new();
        let path = dir.path();
        let mut journal = Journal::create_new(&path).unwrap();
        let result = journal.append_with_sync(b"possible intent", |_| {
            Err(io::Error::other("injected sync failure"))
        });
        assert!(matches!(result, Err(JournalError::Io(_))));
        assert!(matches!(
            journal.append(b"must not follow"),
            Err(JournalError::Poisoned)
        ));
        drop(journal);
        // Cached bytes may appear intact even when a real writeback EIO lost
        // data; this synthetic check deliberately does not attempt recovery
        // or assert that reading/reopening repaired the underlying storage.
        assert!(fs::read(&path).unwrap().len() > MAGIC.len());
    }

    #[test]
    fn write_failure_poisons_owner_before_any_later_append() {
        let dir = TestDir::new();
        let mut journal = Journal::create_new(&dir.path()).unwrap();
        let mut full = OpenOptions::new().write(true).open("/dev/full").unwrap();
        let result =
            journal.append_with_io(b"event", |_, bytes| full.write_all(bytes), File::sync_all);
        assert!(matches!(result, Err(JournalError::Io(_))));
        assert!(matches!(
            journal.append(b"later"),
            Err(JournalError::Poisoned)
        ));
    }

    #[test]
    fn changing_permissions_fences_before_next_write() {
        let dir = TestDir::new();
        let path = dir.path();
        let mut journal = Journal::create_new(&path).unwrap();
        let before = fs::read(&path).unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o644)).unwrap();
        assert!(matches!(
            journal.append(b"secret"),
            Err(JournalError::Permissions)
        ));
        assert_eq!(fs::read(&path).unwrap(), before);
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
        assert!(matches!(
            journal.append(b"must remain fenced"),
            Err(JournalError::Poisoned)
        ));
    }

    #[test]
    fn partial_write_error_poisons_owner_and_tail_is_rejected() {
        let dir = TestDir::new();
        let path = dir.path();
        let mut journal = Journal::create_new(&path).unwrap();
        let result = journal.append_with_io(
            b"event",
            |file, bytes| {
                file.write_all(&bytes[..3])?;
                Err(io::Error::other("injected partial write"))
            },
            File::sync_all,
        );
        assert!(matches!(result, Err(JournalError::Io(_))));
        assert!(matches!(
            journal.append(b"later"),
            Err(JournalError::Poisoned)
        ));
        drop(journal);
        assert!(matches!(recover(&path), Err(JournalError::Corrupt)));
    }

    #[test]
    fn capacity_checks_precede_writes() {
        let dir = TestDir::new();
        let path = dir.path();
        let mut journal = Journal::create_new(&path).unwrap();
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
        let (_, records) = recover(&path).unwrap();
        assert!(records.is_empty());
    }
}
