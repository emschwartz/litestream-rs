//! The witness record's file in memory, for tests and the simulator: a power loss keeps what the
//! last successful sync made durable, and faults can be planted on the next calls.

use std::collections::VecDeque;
use std::io;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use crate::witness_record::log::{RecordFile, RecordIoError};

/// A fault planted on the record file's next write.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RecordFault {
    /// The write fails before any byte lands (a full disk).
    WriteFails(io::ErrorKind),
    /// The first half of the bytes lands, then the write fails.
    Torn,
    /// Every byte lands, and the sync fails: nothing new is durable.
    SyncFails,
}

#[derive(Debug, Default)]
struct State {
    bytes: Option<Vec<u8>>,
    durable: Option<Vec<u8>>,
    syncs: u64,
    planted: VecDeque<RecordFault>,
}

/// The record file in memory. Clones share one file, so a test keeps it across an engine's
/// restarts.
#[derive(Clone, Debug, Default)]
pub struct MemRecordFile(Arc<Mutex<State>>);

impl MemRecordFile {
    /// No file yet.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Plants \`fault\` on the next write or create that does not already carry one.
    pub fn plant(&self, fault: RecordFault) {
        self.state().planted.push_back(fault);
    }

    /// Loses power: the file is what its last successful sync made durable, unless
    /// \`keep_unsynced\`, which keeps whatever later writes landed (a disk that wrote them anyway).
    pub fn power_loss(&self, keep_unsynced: bool) {
        let mut state = self.state();
        if !keep_unsynced {
            state.bytes = state.durable.clone();
        }
        state.durable = state.bytes.clone();
    }

    /// The meta directory is lost: no file.
    pub fn lose(&self) {
        let mut state = self.state();
        (state.bytes, state.durable) = (None, None);
    }

    /// Successful and failed syncs so far, creates included.
    #[must_use]
    pub fn syncs(&self) -> u64 {
        self.state().syncs
    }

    /// The file's bytes now.
    #[must_use]
    pub fn bytes(&self) -> Option<Vec<u8>> {
        self.state().bytes.clone()
    }

    /// Replaces the file's bytes, durably, as damage from outside would.
    pub fn set_bytes(&self, bytes: Vec<u8>) {
        let mut state = self.state();
        state.durable = Some(bytes.clone());
        state.bytes = Some(bytes);
    }
}

impl RecordFile for MemRecordFile {
    fn read(&mut self) -> Result<Option<Vec<u8>>, RecordIoError> {
        Ok(self.state().bytes.clone())
    }

    fn create(&mut self, bytes: &[u8]) -> Result<(), RecordIoError> {
        let mut state = self.state();
        state.syncs = state.syncs.saturating_add(1);
        match state.planted.pop_front() {
            Some(RecordFault::WriteFails(kind)) => Err(RecordIoError::Write(kind)),
            Some(RecordFault::Torn) => Err(RecordIoError::Write(io::ErrorKind::Other)),
            Some(RecordFault::SyncFails) => Err(RecordIoError::Sync(io::ErrorKind::Other)),
            None => {
                state.bytes = Some(bytes.to_vec());
                state.durable = Some(bytes.to_vec());
                Ok(())
            }
        }
    }

    fn write_at(&mut self, offset: u64, bytes: &[u8]) -> Result<(), RecordIoError> {
        let mut state = self.state();
        state.syncs = state.syncs.saturating_add(1);
        let fault = state.planted.pop_front();
        let missing = || RecordIoError::Write(io::ErrorKind::NotFound);
        let file = state.bytes.as_mut().ok_or_else(missing)?;
        let start = usize::try_from(offset).map_err(|_wide| missing())?;
        let end = start
            .checked_add(bytes.len())
            .filter(|end| *end <= file.len());
        let range = end
            .map(|end| start..end)
            .ok_or(RecordIoError::Write(io::ErrorKind::InvalidInput))?;
        let landed = match fault {
            Some(RecordFault::WriteFails(_)) => 0,
            Some(RecordFault::Torn) => bytes.len().div_ceil(2),
            Some(RecordFault::SyncFails) | None => bytes.len(),
        };
        let target = file.get_mut(range).ok_or_else(missing)?;
        for (to, from) in target.iter_mut().zip(bytes.iter().take(landed)) {
            *to = *from;
        }
        match fault {
            Some(RecordFault::WriteFails(kind)) => Err(RecordIoError::Write(kind)),
            Some(RecordFault::Torn) => Err(RecordIoError::Write(io::ErrorKind::Other)),
            Some(RecordFault::SyncFails) => Err(RecordIoError::Sync(io::ErrorKind::Other)),
            None => {
                state.durable = state.bytes.clone();
                Ok(())
            }
        }
    }
}
