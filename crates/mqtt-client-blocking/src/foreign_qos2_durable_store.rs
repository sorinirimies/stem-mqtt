//! Private reducer + journal integration experiment, not a network driver.
//!
//! A committed record precedes installation of its candidate state. No API
//! here itself sends bytes or exposes Blood functionality. Foreign-I/O
//! quiescence and storage remediation are assertions by the caller, not facts
//! this code can prove. Format and behavior are unstable and require review.

use std::path::Path;

use crate::{
    foreign_qos2_durable_model::{DurableModel, ModelError, Record, Version},
    foreign_qos2_journal::{Journal, JournalError, RevalidatedStorage},
};

const HEADER: &[u8; 4] = b"DQM1";
const MAX_TEXT: usize = 4096;
const MAX_PAYLOAD: usize = 16 * 1024 * 1024;

#[derive(Clone, PartialEq, Eq)]
pub(crate) struct Config {
    pub version: Version,
    pub max_in_flight: usize,
    pub max_bytes: usize,
    pub client_id: String,
    pub peer_label: String,
}

impl std::fmt::Debug for Config {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Config([REDACTED])")
    }
}

impl Config {
    fn validate(&self) -> Result<(), StoreError> {
        DurableModel::new(self.version, self.max_in_flight, self.max_bytes)?;
        for field in [&self.client_id, &self.peer_label] {
            if field.is_empty() || field.len() > MAX_TEXT || field.contains('\0') {
                return Err(StoreError::Malformed);
            }
        }
        Ok(())
    }
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum StoreError {
    #[error("journal: {0}")]
    Journal(#[from] JournalError),
    #[error("invalid transition: {0:?}")]
    Transition(ModelError),
    #[error("malformed or unsupported durable record")]
    Malformed,
    #[error("stored identity or configuration does not match")]
    Mismatch,
    #[error("durable owner is fenced after storage failure")]
    Fenced,
    #[error("journal backpressure: terminalization reserve must be preserved")]
    Capacity,
}

impl From<ModelError> for StoreError {
    fn from(value: ModelError) -> Self {
        Self::Transition(value)
    }
}

/// The caller asserts that no old process, task, inherited descriptor, socket
/// or queued bytes can continue executing. This value does not verify that.
pub(crate) struct QuiescedForeignIo(());
impl QuiescedForeignIo {
    pub(crate) fn caller_attests_quiesced() -> Self {
        Self(())
    }
}

/// Read-only export after full validation and caller attestations. It cannot
/// issue I/O or durably acknowledge effects, and holds the journal lock.
pub(crate) struct RecoveryExport {
    journal: Journal,
    state: DurableModel,
}
impl RecoveryExport {
    pub(crate) fn state(&self) -> Result<&DurableModel, StoreError> {
        self.journal.ensure_owner()?;
        Ok(&self.state)
    }
}

pub(crate) struct DurableStore {
    journal: Journal,
    config: Config,
    state: DurableModel,
    fenced: bool,
}

impl std::fmt::Debug for DurableStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("DurableStore([REDACTED])")
    }
}

impl DurableStore {
    pub(crate) fn create_new(path: &Path, config: Config) -> Result<Self, StoreError> {
        config.validate()?;
        let header = encode_config(&config)?;
        let state = DurableModel::new(config.version, config.max_in_flight, config.max_bytes)?;
        let mut journal = Journal::create_new(path)?;
        // If this fails, the existing path must not be reinterpreted as a new
        // empty session; recovery requires a valid configuration record.
        journal.append(&header)?;
        Ok(Self {
            journal,
            config,
            state,
            fenced: false,
        })
    }

    pub(crate) fn recover(
        path: &Path,
        expected: &Config,
        storage: RevalidatedStorage,
        _old_io: QuiescedForeignIo,
    ) -> Result<Self, StoreError> {
        let mut owner = Self::load(path, expected, storage)?;
        // Persist the restart fence before the restored state can be returned.
        // An issued but unconfirmed CONNECT becomes explicitly uncertain.
        if owner.state.prepare(&Record::CrashBoundary)? != owner.state {
            owner.commit(Record::CrashBoundary)?;
        }
        let reserve = owner.state.cleanup_reserve_records();
        let bytes = reserve.checked_mul(29).ok_or(StoreError::Capacity)?;
        if !owner.journal.has_reserve(reserve, bytes)? {
            return Err(StoreError::Capacity);
        }
        Ok(owner)
    }

    /// Validate and replay a full/legacy journal without appending anything.
    /// A crash boundary is applied only to the private exported snapshot; it
    /// cannot authorize network I/O or be mistaken for a persisted ACK.
    pub(crate) fn export_read_only(
        path: &Path,
        expected: &Config,
        storage: RevalidatedStorage,
        _old_io: QuiescedForeignIo,
    ) -> Result<RecoveryExport, StoreError> {
        let mut owner = Self::load(path, expected, storage)?;
        owner.state.replay_unpublished(&Record::CrashBoundary)?;
        Ok(RecoveryExport {
            journal: owner.journal,
            state: owner.state,
        })
    }

    fn load(
        path: &Path,
        expected: &Config,
        storage: RevalidatedStorage,
    ) -> Result<Self, StoreError> {
        expected.validate()?;
        let (journal, records) = Journal::open_existing(path, storage)?;
        let (first, rest) = records.split_first().ok_or(StoreError::Malformed)?;
        let config = decode_config(first)?;
        if &config != expected {
            return Err(StoreError::Mismatch);
        }
        let mut state = DurableModel::new(config.version, config.max_in_flight, config.max_bytes)?;
        for bytes in rest {
            // State is private to this function and discarded on any error;
            // cloning a potentially 16 MiB held payload per record is neither
            // needed nor bounded to useful recovery work.
            state.replay_unpublished(&decode_record(bytes)?)?;
        }
        Ok(Self {
            journal,
            config,
            state,
            fenced: false,
        })
    }

    #[cfg(test)]
    pub(crate) fn append_fixture_record(&mut self, record: Record) {
        let encoded = encode_record(&record).unwrap();
        self.state.replay_unpublished(&record).unwrap();
        self.journal
            .append_without_sync_for_fixture(&encoded)
            .unwrap();
    }

    #[cfg(test)]
    pub(crate) fn fixture_remaining(&self) -> (u64, u64) {
        self.journal.fixture_remaining()
    }

    #[cfg(test)]
    pub(crate) fn sync_fixture(&self) {
        self.journal.sync_fixture().unwrap();
    }

    pub(crate) fn config(&self) -> Result<&Config, StoreError> {
        if self.fenced {
            return Err(StoreError::Fenced);
        }
        self.journal.ensure_owner()?;
        Ok(&self.config)
    }

    pub(crate) fn state(&self) -> Result<&DurableModel, StoreError> {
        if self.fenced {
            return Err(StoreError::Fenced);
        }
        self.journal.ensure_owner()?;
        Ok(&self.state)
    }

    /// Candidate validation happens before disk mutation. Success is returned
    /// only after the record is appended and synced; on any journal error this
    /// owner is fenced because durable state may have changed despite failure.
    pub(crate) fn commit(&mut self, record: Record) -> Result<(), StoreError> {
        self.commit_with_append(record, Journal::append)
    }

    fn commit_with_append(
        &mut self,
        record: Record,
        append: impl FnOnce(&mut Journal, &[u8]) -> Result<u64, JournalError>,
    ) -> Result<(), StoreError> {
        if self.fenced {
            return Err(StoreError::Fenced);
        }
        self.journal.ensure_owner()?;
        let candidate = self.state.prepare(&record)?;
        let encoded = encode_record(&record)?;
        let reserve_records = candidate.cleanup_reserve_records();
        // Largest cleanup record is a 20-byte journal frame plus a 9-byte
        // delivery/outcome acknowledgement. All arithmetic is checked.
        let reserve_bytes = reserve_records
            .checked_mul(29)
            .ok_or(StoreError::Capacity)?;
        if !self
            .journal
            .can_append_with_reserve(encoded.len(), reserve_records, reserve_bytes)?
        {
            return Err(StoreError::Capacity);
        }
        if let Err(error) = append(&mut self.journal, &encoded) {
            self.fenced = true;
            return Err(error.into());
        }
        self.state = candidate;
        Ok(())
    }
}

struct Decoder<'a> {
    bytes: &'a [u8],
    position: usize,
}
impl<'a> Decoder<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, position: 0 }
    }
    fn take(&mut self, len: usize) -> Result<&'a [u8], StoreError> {
        let end = self
            .position
            .checked_add(len)
            .ok_or(StoreError::Malformed)?;
        let out = self
            .bytes
            .get(self.position..end)
            .ok_or(StoreError::Malformed)?;
        self.position = end;
        Ok(out)
    }
    fn u8(&mut self) -> Result<u8, StoreError> {
        Ok(self.take(1)?[0])
    }
    fn u16(&mut self) -> Result<u16, StoreError> {
        Ok(u16::from_be_bytes(
            self.take(2)?
                .try_into()
                .map_err(|_| StoreError::Malformed)?,
        ))
    }
    fn u32(&mut self) -> Result<u32, StoreError> {
        Ok(u32::from_be_bytes(
            self.take(4)?
                .try_into()
                .map_err(|_| StoreError::Malformed)?,
        ))
    }
    fn u64(&mut self) -> Result<u64, StoreError> {
        Ok(u64::from_be_bytes(
            self.take(8)?
                .try_into()
                .map_err(|_| StoreError::Malformed)?,
        ))
    }
    fn boolean(&mut self) -> Result<bool, StoreError> {
        match self.u8()? {
            0 => Ok(false),
            1 => Ok(true),
            _ => Err(StoreError::Malformed),
        }
    }
    fn optional_u32(&mut self) -> Result<Option<u32>, StoreError> {
        match self.u8()? {
            0 => Ok(None),
            1 => Ok(Some(self.u32()?)),
            _ => Err(StoreError::Malformed),
        }
    }
    fn bytes(&mut self, limit: usize) -> Result<&'a [u8], StoreError> {
        let len = self.u32()? as usize;
        if len > limit {
            return Err(StoreError::Malformed);
        }
        self.take(len)
    }
    fn string(&mut self, limit: usize) -> Result<String, StoreError> {
        Ok(std::str::from_utf8(self.bytes(limit)?)
            .map_err(|_| StoreError::Malformed)?
            .to_owned())
    }
    fn finish(self) -> Result<(), StoreError> {
        if self.position == self.bytes.len() {
            Ok(())
        } else {
            Err(StoreError::Malformed)
        }
    }
}

fn put_bytes(out: &mut Vec<u8>, value: &[u8], limit: usize) -> Result<(), StoreError> {
    if value.len() > limit {
        return Err(StoreError::Malformed);
    }
    let len = u32::try_from(value.len()).map_err(|_| StoreError::Malformed)?;
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(value);
    Ok(())
}
fn put_option(out: &mut Vec<u8>, value: Option<u32>) {
    match value {
        None => out.push(0),
        Some(n) => {
            out.push(1);
            out.extend_from_slice(&n.to_be_bytes());
        }
    }
}

fn encode_config(config: &Config) -> Result<Vec<u8>, StoreError> {
    config.validate()?;
    let mut out = HEADER.to_vec();
    out.push(match config.version {
        Version::V311 => 3,
        Version::V5 => 5,
    });
    out.extend_from_slice(&(config.max_in_flight as u32).to_be_bytes());
    out.extend_from_slice(&(config.max_bytes as u32).to_be_bytes());
    put_bytes(&mut out, config.client_id.as_bytes(), MAX_TEXT)?;
    put_bytes(&mut out, config.peer_label.as_bytes(), MAX_TEXT)?;
    Ok(out)
}

fn decode_config(input: &[u8]) -> Result<Config, StoreError> {
    let mut decoder = Decoder::new(input);
    if decoder.take(HEADER.len())? != HEADER {
        return Err(StoreError::Malformed);
    }
    let version = match decoder.u8()? {
        3 => Version::V311,
        5 => Version::V5,
        _ => return Err(StoreError::Malformed),
    };
    let config = Config {
        version,
        max_in_flight: decoder.u32()? as usize,
        max_bytes: decoder.u32()? as usize,
        client_id: decoder.string(MAX_TEXT)?,
        peer_label: decoder.string(MAX_TEXT)?,
    };
    decoder.finish()?;
    config.validate()?;
    Ok(config)
}

fn encode_record(record: &Record) -> Result<Vec<u8>, StoreError> {
    let mut out = Vec::new();
    match record {
        Record::Connect { clean, expiry } => {
            out.push(1);
            out.push(u8::from(*clean));
            put_option(&mut out, *expiry);
        }
        Record::Connack {
            present,
            expiry_override,
        } => {
            out.push(2);
            out.push(u8::from(*present));
            put_option(&mut out, *expiry_override);
        }
        Record::Retire => out.push(3),
        Record::CrashBoundary => out.push(4),
        Record::Admit {
            operation,
            packet,
            topic,
            payload,
        } => {
            out.push(5);
            out.extend_from_slice(&operation.to_be_bytes());
            out.extend_from_slice(&packet.to_be_bytes());
            put_bytes(&mut out, topic.as_bytes(), u16::MAX as usize)?;
            put_bytes(&mut out, payload, MAX_PAYLOAD)?;
        }
        Record::BeginPublish { packet } => {
            out.push(6);
            out.extend_from_slice(&packet.to_be_bytes());
        }
        Record::BeginPubRel { packet } => {
            out.push(7);
            out.extend_from_slice(&packet.to_be_bytes());
        }
        Record::BeginPubRec { packet } => {
            out.push(8);
            out.extend_from_slice(&packet.to_be_bytes());
        }
        Record::BeginPubComp { packet } => {
            out.push(9);
            out.extend_from_slice(&packet.to_be_bytes());
        }
        Record::CompleteWrite => out.push(10),
        Record::PubRec { packet, reason } => {
            out.push(11);
            out.extend_from_slice(&packet.to_be_bytes());
            out.push(*reason);
        }
        Record::PubComp { packet, reason } => {
            out.push(12);
            out.extend_from_slice(&packet.to_be_bytes());
            out.push(*reason);
        }
        Record::InboundPublish {
            packet,
            delivery,
            topic,
            payload,
        } => {
            out.push(13);
            out.extend_from_slice(&packet.to_be_bytes());
            out.extend_from_slice(&delivery.to_be_bytes());
            put_bytes(&mut out, topic.as_bytes(), u16::MAX as usize)?;
            put_bytes(&mut out, payload, MAX_PAYLOAD)?;
        }
        Record::InboundPubRel { packet, reason } => {
            out.push(14);
            out.extend_from_slice(&packet.to_be_bytes());
            out.push(*reason);
        }
        Record::AckDelivery { delivery } => {
            out.push(15);
            out.extend_from_slice(&delivery.to_be_bytes());
        }
        Record::AckOutcome { operation } => {
            out.push(16);
            out.extend_from_slice(&operation.to_be_bytes());
        }
        Record::RecoverHeld { packet } => {
            out.push(17);
            out.extend_from_slice(&packet.to_be_bytes());
        }
        Record::AbandonOutbound { packet } => {
            out.push(18);
            out.extend_from_slice(&packet.to_be_bytes());
        }
        Record::Reset => out.push(19),
        Record::MarkInputUncertain => out.push(20),
        Record::AckInputUncertain => out.push(21),
        Record::BeginInput => out.push(22),
        Record::EndInput => out.push(23),
        Record::FenceSession => out.push(24),
    }
    Ok(out)
}

fn decode_record(input: &[u8]) -> Result<Record, StoreError> {
    let mut d = Decoder::new(input);
    let record = match d.u8()? {
        1 => Record::Connect {
            clean: d.boolean()?,
            expiry: d.optional_u32()?,
        },
        2 => Record::Connack {
            present: d.boolean()?,
            expiry_override: d.optional_u32()?,
        },
        3 => Record::Retire,
        4 => Record::CrashBoundary,
        5 => Record::Admit {
            operation: d.u64()?,
            packet: d.u16()?,
            topic: d.string(u16::MAX as usize)?,
            payload: d.bytes(MAX_PAYLOAD)?.to_vec(),
        },
        6 => Record::BeginPublish { packet: d.u16()? },
        7 => Record::BeginPubRel { packet: d.u16()? },
        8 => Record::BeginPubRec { packet: d.u16()? },
        9 => Record::BeginPubComp { packet: d.u16()? },
        10 => Record::CompleteWrite,
        11 => Record::PubRec {
            packet: d.u16()?,
            reason: d.u8()?,
        },
        12 => Record::PubComp {
            packet: d.u16()?,
            reason: d.u8()?,
        },
        13 => Record::InboundPublish {
            packet: d.u16()?,
            delivery: d.u64()?,
            topic: d.string(u16::MAX as usize)?,
            payload: d.bytes(MAX_PAYLOAD)?.to_vec(),
        },
        14 => Record::InboundPubRel {
            packet: d.u16()?,
            reason: d.u8()?,
        },
        15 => Record::AckDelivery { delivery: d.u64()? },
        16 => Record::AckOutcome {
            operation: d.u64()?,
        },
        17 => Record::RecoverHeld { packet: d.u16()? },
        18 => Record::AbandonOutbound { packet: d.u16()? },
        19 => Record::Reset,
        20 => Record::MarkInputUncertain,
        21 => Record::AckInputUncertain,
        22 => Record::BeginInput,
        23 => Record::EndInput,
        24 => Record::FenceSession,
        _ => return Err(StoreError::Malformed),
    };
    d.finish()?;
    Ok(record)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::foreign_qos2_durable_model::{NextOutbound, Outcome};
    use std::{
        fs,
        path::PathBuf,
        process::Command,
        sync::atomic::{AtomicU64, Ordering},
        time::{Duration, Instant},
    };

    static NEXT_DIR: AtomicU64 = AtomicU64::new(0);
    struct TestDir(PathBuf);
    impl TestDir {
        fn new() -> Self {
            let path = std::env::temp_dir().join(format!(
                "stem-qos2-store-{}-{}",
                std::process::id(),
                NEXT_DIR.fetch_add(1, Ordering::Relaxed)
            ));
            fs::create_dir(&path).unwrap();
            Self(path)
        }
        fn journal(&self) -> PathBuf {
            self.0.join("journal")
        }
    }
    impl Drop for TestDir {
        fn drop(&mut self) {
            fs::remove_dir_all(&self.0).unwrap();
        }
    }
    fn config() -> Config {
        config_for(Version::V311)
    }
    fn config_for(version: Version) -> Config {
        Config {
            version,
            max_in_flight: 8,
            max_bytes: 1024,
            client_id: "durable-client".into(),
            peer_label: "peer".into(),
        }
    }
    // These are test assertions, not a demonstration of actual foreign-I/O
    // quiescence or storage remediation.
    //
    // `flock` belongs to the open file description and survives `fork` until
    // the child execs or closes its copy. Another test in this binary may spawn
    // a process exactly as a previous owner is dropped, so an immediate reopen
    // can legitimately observe `Locked`. That is real behaviour a caller must
    // retry, not corruption; retrying briefly keeps these reopen assertions
    // deterministic, while genuine contention still fails and the journal has
    // its own lock tests.
    fn recover(path: &Path) -> Result<DurableStore, StoreError> {
        recover_for(path, Version::V311)
    }
    fn recover_for(path: &Path, version: Version) -> Result<DurableStore, StoreError> {
        // Retry the fork-inherited-lock window; see recover() above.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        loop {
            match recover_once(path, version) {
                Err(StoreError::Journal(JournalError::Locked))
                    if std::time::Instant::now() < deadline =>
                {
                    std::thread::sleep(std::time::Duration::from_millis(20));
                }
                other => return other,
            }
        }
    }
    fn recover_once(path: &Path, version: Version) -> Result<DurableStore, StoreError> {
        DurableStore::recover(
            path,
            &config_for(version),
            RevalidatedStorage::caller_attests_remediated(),
            QuiescedForeignIo::caller_attests_quiesced(),
        )
    }
    fn records() -> Vec<Record> {
        records_for(Version::V311)
    }
    fn records_for(version: Version) -> Vec<Record> {
        vec![
            Record::Connect {
                clean: false,
                expiry: (version == Version::V5).then_some(u32::MAX),
            },
            Record::Connack {
                present: false,
                expiry_override: None,
            },
            Record::Admit {
                operation: 100,
                packet: 7,
                topic: "out".into(),
                payload: vec![1],
            },
            Record::BeginPublish { packet: 7 },
            Record::CompleteWrite,
            Record::PubRec {
                packet: 7,
                reason: 0,
            },
            Record::BeginPubRel { packet: 7 },
            Record::CompleteWrite,
            Record::PubComp {
                packet: 7,
                reason: 0,
            },
            Record::AckOutcome { operation: 100 },
            Record::InboundPublish {
                packet: 8,
                delivery: 200,
                topic: "in".into(),
                payload: vec![2],
            },
            Record::BeginPubRec { packet: 8 },
            Record::CompleteWrite,
            Record::InboundPubRel {
                packet: 8,
                reason: 0,
            },
            Record::BeginPubComp { packet: 8 },
            Record::CompleteWrite,
            Record::AckDelivery { delivery: 200 },
        ]
    }

    #[test]
    fn record_codec_roundtrips_and_rejects_truncation_or_trailing_bytes() {
        let values = vec![
            Record::Connect {
                clean: true,
                expiry: Some(60),
            },
            Record::Connack {
                present: false,
                expiry_override: Some(u32::MAX),
            },
            Record::Retire,
            Record::CrashBoundary,
            Record::Admit {
                operation: 123,
                packet: 7,
                topic: "sensors/温".into(),
                payload: vec![0, 255],
            },
            Record::BeginPublish { packet: 1 },
            Record::BeginPubRel { packet: 2 },
            Record::BeginPubRec { packet: 3 },
            Record::BeginPubComp { packet: 4 },
            Record::CompleteWrite,
            Record::PubRec {
                packet: 5,
                reason: 0x87,
            },
            Record::PubComp {
                packet: 6,
                reason: 0x92,
            },
            Record::InboundPublish {
                packet: 7,
                delivery: 99,
                topic: "abc".into(),
                payload: vec![4, 5],
            },
            Record::InboundPubRel {
                packet: 8,
                reason: 0,
            },
            Record::AckDelivery { delivery: 8 },
            Record::AckOutcome { operation: 9 },
            Record::RecoverHeld { packet: 10 },
            Record::AbandonOutbound { packet: 11 },
            Record::Reset,
            Record::MarkInputUncertain,
            Record::AckInputUncertain,
            Record::BeginInput,
            Record::EndInput,
            Record::FenceSession,
        ];
        for record in values {
            let encoded = encode_record(&record).unwrap();
            assert_eq!(decode_record(&encoded).unwrap(), record);
            for cut in 0..encoded.len() {
                assert!(decode_record(&encoded[..cut]).is_err());
            }
            let mut trailing = encoded;
            trailing.push(0);
            assert!(decode_record(&trailing).is_err());
        }
        for input in [&[255u8][..], &[1, 2, 0][..], &[2, 0, 3][..], &[5, 0, 0][..]] {
            assert!(decode_record(input).is_err());
        }
    }

    #[test]
    fn config_codec_rejects_invalid_lengths_versions_and_identity() {
        let initial = config();
        let encoded = encode_config(&initial).unwrap();
        assert_eq!(decode_config(&encoded).unwrap(), initial);
        for cut in 0..encoded.len() {
            assert!(decode_config(&encoded[..cut]).is_err());
        }
        let mut malformed = encoded.clone();
        malformed[4] = 9;
        assert!(decode_config(&malformed).is_err());
        let mut malformed = encoded.clone();
        malformed.extend_from_slice(&[0]);
        assert!(decode_config(&malformed).is_err());
        let mut invalid = initial.clone();
        invalid.client_id.clear();
        assert!(encode_config(&invalid).is_err());
        let mut invalid = initial;
        invalid.max_in_flight = 4097;
        assert!(encode_config(&invalid).is_err());
    }

    #[test]
    fn unacked_delivery_survives_reopen_ack_does_not() {
        let dir = TestDir::new();
        let path = dir.journal();
        let mut store = DurableStore::create_new(&path, config()).unwrap();
        for record in records().into_iter().take(16) {
            store.commit(record).unwrap();
        }
        assert_eq!(
            store
                .state()
                .unwrap()
                .deliveries()
                .get(&200)
                .unwrap()
                .payload,
            vec![2]
        );
        drop(store);
        let mut store = recover(&path).unwrap();
        assert_eq!(
            store.state().unwrap().deliveries().get(&200).unwrap().topic,
            "in"
        );
        store.commit(Record::AckDelivery { delivery: 200 }).unwrap();
        drop(store);
        let store = recover(&path).unwrap();
        assert!(store.state().unwrap().deliveries().is_empty());
    }

    fn export(path: &Path) -> Result<RecoveryExport, StoreError> {
        DurableStore::export_read_only(
            path,
            &config(),
            RevalidatedStorage::caller_attests_remediated(),
            QuiescedForeignIo::caller_attests_quiesced(),
        )
    }

    #[test]
    fn repeated_detached_recovery_does_not_append_noop_boundaries() {
        let dir = TestDir::new();
        let path = dir.journal();
        let mut store = DurableStore::create_new(&path, config()).unwrap();
        for record in records().into_iter().take(16) {
            store.commit(record).unwrap();
        }
        store.commit(Record::Retire).unwrap();
        drop(store);
        let length = fs::metadata(&path).unwrap().len();
        for _ in 0..5 {
            let store = recover(&path).unwrap();
            assert_eq!(
                store
                    .state()
                    .unwrap()
                    .deliveries()
                    .get(&200)
                    .unwrap()
                    .payload,
                vec![2]
            );
            drop(store);
            assert_eq!(fs::metadata(&path).unwrap().len(), length);
        }
        let mut store = recover(&path).unwrap();
        store.commit(Record::AckDelivery { delivery: 200 }).unwrap();
    }

    fn write_fixture_prefix(journal: &mut Journal) {
        journal
            .append_without_sync_for_fixture(&encode_config(&config()).unwrap())
            .unwrap();
        for record in records().into_iter().take(16) {
            journal
                .append_without_sync_for_fixture(&encode_record(&record).unwrap())
                .unwrap();
        }
        journal
            .append_without_sync_for_fixture(&encode_record(&Record::BeginInput).unwrap())
            .unwrap();
    }

    #[test]
    fn replay_restores_held_contents_and_identifier_high_water() {
        let dir = TestDir::new();
        let path = dir.journal();
        let mut store = DurableStore::create_new(&path, config()).unwrap();
        for record in records().into_iter().take(11) {
            store.commit(record).unwrap();
        }
        store
            .commit(Record::Admit {
                operation: 101,
                packet: 9,
                topic: "restored/out".into(),
                payload: vec![8, 9],
            })
            .unwrap();
        drop(store);
        let mut store = recover(&path).unwrap();
        let state = store.state().unwrap();
        assert_eq!(state.unsettled_outbound(), vec![(101, 9)]);
        assert_eq!(
            state.outbound_content(9).unwrap(),
            ("restored/out", &[8, 9][..])
        );
        assert_eq!(
            state.held_inbound().collect::<Vec<_>>(),
            vec![(8, 200, "in", &[2][..])]
        );
        assert_eq!(state.incoming_delivery_id(8).unwrap(), 200);
        assert_eq!(state.incoming_delivery_id(10).unwrap(), 201);
        store
            .commit(Record::Connect {
                clean: false,
                expiry: None,
            })
            .unwrap();
        store
            .commit(Record::Connack {
                present: true,
                expiry_override: None,
            })
            .unwrap();
        assert!(matches!(
            store.commit(Record::Admit {
                operation: 100,
                packet: 10,
                topic: "x".into(),
                payload: vec![]
            }),
            Err(StoreError::Transition(_))
        ));
        store
            .commit(Record::Admit {
                operation: 102,
                packet: 10,
                topic: "x".into(),
                payload: vec![],
            })
            .unwrap();
    }

    #[test]
    fn record_count_reserve_allows_restart_ack_and_reset_and_full_legacy_exports() {
        let dir = TestDir::new();
        let path = dir.journal();
        let mut journal = Journal::create_new(&path).unwrap();
        write_fixture_prefix(&mut journal);
        let filler = encode_record(&Record::BeginInput).unwrap();
        while journal.fixture_remaining().0 > 6 {
            journal.append_without_sync_for_fixture(&filler).unwrap();
        }
        journal.sync_fixture().unwrap();
        drop(journal);
        // A known capacity refusal occurs before a write and leaves the
        // loaded owner usable; this private load is test-only here.
        let mut owner = DurableStore::load(
            &path,
            &config(),
            RevalidatedStorage::caller_attests_remediated(),
        )
        .unwrap();
        owner.commit(Record::BeginInput).unwrap();
        assert!(matches!(
            owner.commit(Record::BeginInput),
            Err(StoreError::Capacity)
        ));
        assert!(owner.state().is_ok());
        drop(owner);
        let mut store = recover(&path).unwrap();
        assert!(store.state().unwrap().input_uncertain());
        assert_eq!(
            store
                .state()
                .unwrap()
                .deliveries()
                .get(&200)
                .unwrap()
                .payload,
            vec![2]
        );
        assert!(matches!(
            store.commit(Record::Connect {
                clean: false,
                expiry: None
            }),
            Err(StoreError::Transition(_))
        ));
        store.commit(Record::AckDelivery { delivery: 200 }).unwrap();
        drop(store);
        let mut store = recover(&path).unwrap();
        store.commit(Record::AckInputUncertain).unwrap();
        drop(store);
        let mut store = recover(&path).unwrap();
        store.commit(Record::Reset).unwrap();
        drop(store);
        assert!(
            recover(&path)
                .unwrap()
                .state()
                .unwrap()
                .deliveries()
                .is_empty()
        );

        let full = dir.0.join("legacy-full");
        let mut journal = Journal::create_new(&full).unwrap();
        write_fixture_prefix(&mut journal);
        while journal.fixture_remaining().0 > 0 {
            journal.append_without_sync_for_fixture(&filler).unwrap();
        }
        journal.sync_fixture().unwrap();
        drop(journal);
        let before = fs::metadata(&full).unwrap().len();
        for _ in 0..2 {
            assert!(matches!(recover(&full), Err(StoreError::Capacity)));
            let exported = export(&full).unwrap();
            assert!(exported.state().unwrap().input_uncertain());
            assert_eq!(
                exported
                    .state()
                    .unwrap()
                    .deliveries()
                    .get(&200)
                    .unwrap()
                    .payload,
                vec![2]
            );
            drop(exported);
            assert_eq!(fs::metadata(&full).unwrap().len(), before);
        }
    }

    #[test]
    fn released_inbound_without_delivery_still_reserves_fence_and_reset() {
        let dir = TestDir::new();
        let path = dir.journal();
        let mut journal = Journal::create_new(&path).unwrap();
        journal
            .append_without_sync_for_fixture(&encode_config(&config()).unwrap())
            .unwrap();
        for record in [
            Record::Connect {
                clean: false,
                expiry: None,
            },
            Record::Connack {
                present: false,
                expiry_override: None,
            },
            Record::InboundPublish {
                packet: 1,
                delivery: 1,
                topic: "x".into(),
                payload: vec![1],
            },
            Record::BeginPubRec { packet: 1 },
            Record::CompleteWrite,
            Record::InboundPubRel {
                packet: 1,
                reason: 0,
            },
            Record::AckDelivery { delivery: 1 },
        ] {
            journal
                .append_without_sync_for_fixture(&encode_record(&record).unwrap())
                .unwrap();
        }
        // A three-record no-op input cycle makes the remaining count odd.
        for record in [Record::BeginInput, Record::BeginInput, Record::EndInput] {
            journal
                .append_without_sync_for_fixture(&encode_record(&record).unwrap())
                .unwrap();
        }
        let begin = encode_record(&Record::BeginInput).unwrap();
        let end = encode_record(&Record::EndInput).unwrap();
        while journal.fixture_remaining().0 > 1 {
            journal.append_without_sync_for_fixture(&begin).unwrap();
            journal.append_without_sync_for_fixture(&end).unwrap();
        }
        assert_eq!(journal.fixture_remaining().0, 1);
        journal.sync_fixture().unwrap();
        drop(journal);
        let before = fs::metadata(&path).unwrap().len();
        assert!(matches!(recover(&path), Err(StoreError::Capacity)));
        let snapshot = export(&path).unwrap();
        assert_eq!(snapshot.state().unwrap().cleanup_reserve_records(), 2);
        assert!(snapshot.state().unwrap().deliveries().is_empty());
        drop(snapshot);
        assert_eq!(fs::metadata(&path).unwrap().len(), before);
    }

    #[test]
    fn byte_limit_preserves_cleanup_reserve_and_full_legacy_export() {
        let dir = TestDir::new();
        let path = dir.journal();
        let full = dir.0.join("legacy-byte-full");
        let mut cfg = config();
        cfg.max_bytes = 16 * 1024 * 1024;
        let mut journal = Journal::create_new(&path).unwrap();
        journal
            .append_without_sync_for_fixture(&encode_config(&cfg).unwrap())
            .unwrap();
        for record in records().into_iter().take(16) {
            journal
                .append_without_sync_for_fixture(&encode_record(&record).unwrap())
                .unwrap();
        }
        let payload = vec![0x5a; 16 * 1024 * 1024 - 8192];
        for operation in 101..=108 {
            let records = [
                Record::Admit {
                    operation,
                    packet: 9,
                    topic: "big".into(),
                    payload: payload.clone(),
                },
                Record::BeginPublish { packet: 9 },
                Record::CompleteWrite,
                Record::PubRec {
                    packet: 9,
                    reason: 0,
                },
                Record::BeginPubRel { packet: 9 },
                Record::CompleteWrite,
                Record::PubComp {
                    packet: 9,
                    reason: 0,
                },
                Record::AckOutcome { operation },
            ];
            for record in records {
                journal
                    .append_without_sync_for_fixture(&encode_record(&record).unwrap())
                    .unwrap();
            }
        }
        let filler = encode_record(&Record::BeginInput).unwrap();
        journal.append_without_sync_for_fixture(&filler).unwrap();
        while journal.fixture_remaining().1 >= 187 {
            journal.append_without_sync_for_fixture(&filler).unwrap();
        }
        assert!((166..187).contains(&journal.fixture_remaining().1));
        journal.sync_fixture().unwrap();
        drop(journal);
        fs::copy(&path, &full).unwrap();
        let (mut journal, _) =
            Journal::open_existing(&full, RevalidatedStorage::caller_attests_remediated()).unwrap();
        while journal.fixture_remaining().1 >= 21 {
            journal.append_without_sync_for_fixture(&filler).unwrap();
        }
        assert!(journal.fixture_remaining().1 < 21);
        journal.sync_fixture().unwrap();
        drop(journal);
        let mut owner =
            DurableStore::load(&path, &cfg, RevalidatedStorage::caller_attests_remediated())
                .unwrap();
        owner.commit(Record::BeginInput).unwrap();
        assert!(matches!(
            owner.commit(Record::BeginInput),
            Err(StoreError::Capacity)
        ));
        assert!(owner.state().is_ok());
        drop(owner);
        let load = |path: &Path| {
            DurableStore::recover(
                path,
                &cfg,
                RevalidatedStorage::caller_attests_remediated(),
                QuiescedForeignIo::caller_attests_quiesced(),
            )
        };
        let mut store = load(&path).unwrap();
        assert!(store.state().unwrap().input_uncertain());
        assert_eq!(
            store
                .state()
                .unwrap()
                .deliveries()
                .get(&200)
                .unwrap()
                .payload,
            vec![2]
        );
        store.commit(Record::AckDelivery { delivery: 200 }).unwrap();
        drop(store);
        let mut store = load(&path).unwrap();
        store.commit(Record::AckInputUncertain).unwrap();
        drop(store);
        let mut store = load(&path).unwrap();
        store.commit(Record::Reset).unwrap();
        drop(store);
        assert!(
            load(&path)
                .unwrap()
                .state()
                .unwrap()
                .deliveries()
                .is_empty()
        );
        let before = fs::metadata(&full).unwrap().len();
        for _ in 0..2 {
            assert!(matches!(load(&full), Err(StoreError::Capacity)));
            let exported = DurableStore::export_read_only(
                &full,
                &cfg,
                RevalidatedStorage::caller_attests_remediated(),
                QuiescedForeignIo::caller_attests_quiesced(),
            )
            .unwrap();
            assert!(exported.state().unwrap().input_uncertain());
            assert_eq!(
                exported
                    .state()
                    .unwrap()
                    .deliveries()
                    .get(&200)
                    .unwrap()
                    .payload,
                vec![2]
            );
            drop(exported);
            assert_eq!(fs::metadata(&full).unwrap().len(), before);
        }
    }

    #[test]
    fn journal_with_missing_header_invalid_record_or_mismatch_fails_closed() {
        let dir = TestDir::new();
        let path = dir.journal();
        let journal = Journal::create_new(&path).unwrap();
        drop(journal);
        assert!(matches!(recover(&path), Err(StoreError::Malformed)));
        fs::remove_file(&path).unwrap();
        let mut journal = Journal::create_new(&path).unwrap();
        journal.append(&encode_config(&config()).unwrap()).unwrap();
        journal.append(&[0xff]).unwrap();
        drop(journal);
        assert!(matches!(recover(&path), Err(StoreError::Malformed)));
        fs::remove_file(&path).unwrap();
        let mut store = DurableStore::create_new(&path, config()).unwrap();
        store
            .commit(Record::Connect {
                clean: false,
                expiry: None,
            })
            .unwrap();
        drop(store);
        let mut wrong = config();
        wrong.peer_label = "other".into();
        assert!(matches!(
            DurableStore::recover(
                &path,
                &wrong,
                RevalidatedStorage::caller_attests_remediated(),
                QuiescedForeignIo::caller_attests_quiesced()
            ),
            Err(StoreError::Mismatch)
        ));
        // Identity mismatch did not append a boundary or replace the journal.
        let restored = recover(&path).unwrap();
        assert!(restored.state().unwrap().is_fenced());
    }

    #[test]
    fn append_failure_fences_owner_and_possible_intent_is_conservatively_replayed() {
        let dir = TestDir::new();
        let path = dir.journal();
        let mut store = DurableStore::create_new(&path, config()).unwrap();
        for record in records().into_iter().take(3) {
            store.commit(record).unwrap();
        }
        let result = store.commit_with_append(
            Record::BeginPublish { packet: 7 },
            Journal::inject_sync_failure,
        );
        assert!(matches!(
            result,
            Err(StoreError::Journal(JournalError::Io(_)))
        ));
        assert!(matches!(store.state(), Err(StoreError::Fenced)));
        assert!(matches!(
            store.commit(Record::CompleteWrite),
            Err(StoreError::Fenced)
        ));
        drop(store);
        // Synthetic sync fault, not a demonstration that a real writeback EIO
        // was repaired. The record may have persisted even though it failed.
        let mut restored = recover(&path).unwrap();
        restored
            .commit(Record::Connect {
                clean: false,
                expiry: None,
            })
            .unwrap();
        restored
            .commit(Record::Connack {
                present: true,
                expiry_override: None,
            })
            .unwrap();
        assert_eq!(
            restored.state().unwrap().next_outbound().unwrap(),
            Some(NextOutbound::Publish {
                packet: 7,
                dup: true
            })
        );
    }

    #[test]
    fn inherited_owner_cannot_read_or_commit_state() {
        let dir = TestDir::new();
        let path = dir.journal();
        let mut store = DurableStore::create_new(&path, config()).unwrap();
        store.journal.simulate_inherited_owner();
        assert!(matches!(
            store.state(),
            Err(StoreError::Journal(JournalError::Forked))
        ));
        assert!(matches!(
            store.commit(Record::CrashBoundary),
            Err(StoreError::Journal(JournalError::Forked))
        ));
        // This simulates the PID check; it is not an actual fork/descriptor test.
    }

    #[test]
    fn valid_checksum_but_impossible_transition_fails_closed() {
        let dir = TestDir::new();
        let path = dir.journal();
        let mut journal = Journal::create_new(&path).unwrap();
        journal.append(&encode_config(&config()).unwrap()).unwrap();
        journal
            .append(
                &encode_record(&Record::PubComp {
                    packet: 7,
                    reason: 0,
                })
                .unwrap(),
            )
            .unwrap();
        drop(journal);
        assert!(matches!(recover(&path), Err(StoreError::Transition(_))));
        // The rejected record is not silently discarded or reset.
        assert!(matches!(recover(&path), Err(StoreError::Transition(_))));
    }

    #[test]
    fn ambiguous_second_connect_cannot_resume_old_exchange_on_third_session() {
        for version in [Version::V311, Version::V5] {
            let dir = TestDir::new();
            let path = dir.journal();
            let mut store = DurableStore::create_new(&path, config_for(version)).unwrap();
            for record in records_for(version).into_iter().take(8) {
                store.commit(record).unwrap();
            }
            store.commit(Record::Retire).unwrap();
            store
                .commit(Record::Connect {
                    clean: false,
                    expiry: (version == Version::V5).then_some(u32::MAX),
                })
                .unwrap();
            // A restarted broker could create a fresh session and lose the
            // SP=false response. A later SP=true would refer to that session.
            drop(store);
            let mut store = recover_for(&path, version).unwrap();
            assert!(store.state().unwrap().is_fenced());
            assert!(matches!(
                store.commit(Record::Connect {
                    clean: false,
                    expiry: (version == Version::V5).then_some(u32::MAX)
                }),
                Err(StoreError::Transition(ModelError::State))
            ));
            store.commit(Record::AbandonOutbound { packet: 7 }).unwrap();
            assert_eq!(
                store.state().unwrap().outcomes().get(&100),
                Some(&Outcome::UnknownEffect {
                    reason: None,
                    may_have_been_sent: true
                })
            );
            store.commit(Record::AckOutcome { operation: 100 }).unwrap();
            store.commit(Record::Reset).unwrap();
            store
                .commit(Record::Connect {
                    clean: false,
                    expiry: (version == Version::V5).then_some(u32::MAX),
                })
                .unwrap();
            assert!(matches!(
                store.commit(Record::Connack {
                    present: true,
                    expiry_override: None
                }),
                Err(StoreError::Transition(ModelError::Invalid))
            ));
        }
    }

    #[test]
    fn child_write_prefix() {
        let Some(path) = std::env::var_os("STEM_DURABLE_PREFIX_PATH") else {
            return;
        };
        let path = PathBuf::from(path);
        let count: usize = std::env::var("STEM_DURABLE_PREFIX_CUT")
            .unwrap()
            .parse()
            .unwrap();
        let version = if std::env::var_os("STEM_DURABLE_PREFIX_V5").is_some() {
            Version::V5
        } else {
            Version::V311
        };
        let mut store = DurableStore::create_new(&path, config_for(version)).unwrap();
        for record in records_for(version).into_iter().take(count) {
            store.commit(record).unwrap();
        }
        fs::write(path.with_extension("ready"), b"ready").unwrap();
        loop {
            std::thread::park();
        }
    }

    #[test]
    fn killed_process_replays_every_protocol_and_app_ack_cut() {
        for version in [Version::V311, Version::V5] {
            for cut in 0..=records_for(version).len() {
                let dir = TestDir::new();
                let path = dir.journal();
                let mut command = Command::new(std::env::current_exe().unwrap());
                command
                    .args([
                        "--exact",
                        "foreign_qos2_durable_store::tests::child_write_prefix",
                    ])
                    .env("STEM_DURABLE_PREFIX_PATH", &path)
                    .env("STEM_DURABLE_PREFIX_CUT", cut.to_string());
                if version == Version::V5 {
                    command.env("STEM_DURABLE_PREFIX_V5", "1");
                } else {
                    command.env_remove("STEM_DURABLE_PREFIX_V5");
                }
                let mut child = command.spawn().unwrap();
                let deadline = Instant::now() + Duration::from_secs(60);
                while !path.with_extension("ready").exists() && Instant::now() < deadline {
                    if let Some(status) = child.try_wait().unwrap() {
                        panic!("child exited before cut {cut}: {status}");
                    }
                    std::thread::sleep(Duration::from_millis(10));
                }
                let ready = path.with_extension("ready").exists();
                child.kill().unwrap();
                child.wait().unwrap();
                assert!(ready, "timed out waiting for child at cut {cut}");
                let mut store = recover_for(&path, version).unwrap();
                if cut == 1 {
                    assert!(store.state().unwrap().is_fenced(), "CONNECT cut {cut}");
                }
                // MQTT 5: a PUBLISH that was written while its PUBREC was never
                // recorded may have been terminally rejected, so recovery
                // fences it instead of retransmitting. Cuts 4 and 5 are exactly
                // the "attempted, no PUBREC" window.
                if version == Version::V5 && (4..=5).contains(&cut) {
                    assert!(store.state().unwrap().is_fenced(), "cut {cut}");
                    assert_eq!(
                        store.state().unwrap().unsettled_outbound(),
                        vec![(100, 7)],
                        "cut {cut}"
                    );
                    assert!(matches!(
                        store.commit(Record::Connect {
                            clean: false,
                            expiry: Some(u32::MAX),
                        }),
                        Err(StoreError::Transition(_))
                    ));
                    store.commit(Record::AbandonOutbound { packet: 7 }).unwrap();
                    assert_eq!(
                        store.state().unwrap().outcomes().get(&100),
                        Some(&Outcome::UnknownEffect {
                            reason: None,
                            may_have_been_sent: true
                        })
                    );
                    store.commit(Record::AckOutcome { operation: 100 }).unwrap();
                    store.commit(Record::Reset).unwrap();
                    assert!(!store.state().unwrap().is_fenced());
                    continue;
                }
                if (3..=8).contains(&cut) {
                    store
                        .commit(Record::Connect {
                            clean: false,
                            expiry: (version == Version::V5).then_some(u32::MAX),
                        })
                        .unwrap();
                    store
                        .commit(Record::Connack {
                            present: true,
                            expiry_override: None,
                        })
                        .unwrap();
                    let expected = if cut == 3 {
                        NextOutbound::Publish {
                            packet: 7,
                            dup: false,
                        }
                    } else if cut <= 5 {
                        NextOutbound::Publish {
                            packet: 7,
                            dup: true,
                        }
                    } else {
                        NextOutbound::PubRel { packet: 7 }
                    };
                    assert_eq!(
                        store.state().unwrap().next_outbound().unwrap(),
                        Some(expected),
                        "cut {cut}"
                    );
                }
                if cut == 9 {
                    assert_eq!(
                        store.state().unwrap().outcomes().get(&100),
                        Some(&Outcome::Published)
                    );
                }
                if cut >= 10 {
                    assert!(store.state().unwrap().outcomes().is_empty());
                }
                if (14..=16).contains(&cut) {
                    assert_eq!(
                        store
                            .state()
                            .unwrap()
                            .deliveries()
                            .get(&200)
                            .unwrap()
                            .payload,
                        vec![2],
                        "cut {cut}"
                    );
                }
                if cut == 17 {
                    assert!(store.state().unwrap().deliveries().is_empty());
                }
            }
        }
    }
}
