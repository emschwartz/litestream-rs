//! The SQLite WAL as a source of committed transactions.
//!
//! This crate is pure: no I/O beyond `std::io::{Read, Seek}` (plus `FileExt::read_at` when
//! opened with [`WalReader::open_file`]), no clock, and it
//! forbids `unsafe`. The format is SQLite's own (fileformat2 "WAL format"; the
//! authority for details is `walDecodeFrame` and `walIndexRecover`).
//!
//! A [`WalReader`] verifies the header, then walks frames from a
//! [`FrameCursor`]. A frame is valid when its salts equal the header's and its
//! cumulative checksum matches; a transaction is the valid frames up to a frame
//! with a non-zero database size ([`CommittedTx`]). By default a scan keeps only
//! each frame's checksum ([`FrameRef`]), and [`WalReader::read_page`] reads a
//! page again and refuses it if it changed; a caller that passes a [`PageBuffer`]
//! to [`TxRun::next_tx_buffered`] retains those already-verified page bytes up to
//! a bounded memory cap, so an LTX file only ever gets bytes that were verified
//! on the read that produced them.
//!
//! Two limits ([`ScanLimit`]) decide what a bad frame means. With a
//! [`CommittedEnd`] taken from the wal-index, everything below it is committed,
//! so a bad frame there is an error ([`WalError::CorruptBelowCommitted`]) and
//! the reader never touches a byte at or past the end. Without one, the first
//! invalid frame is the end of the WAL ([`Tail`]), as in SQLite's own recovery.
//! Go's reader treats both as end of file; this one must not.
//!
//! A position is only resumed in the generation it was taken in:
//! [`WalReader::resume`] takes the remembered salts and verifies the frame
//! before the position, so a WAL restarted and regrown past it is an error and
//! never a torn or skipped transaction.
//!
//! [`PageMap`] folds one contiguous run of one generation into the newest frame of each page.

#![forbid(unsafe_code)]

mod checksum;
mod conv;
mod error;
mod frame;
mod header;
mod pagebuf;
mod pagemap;
mod scan;
#[cfg(any(test, feature = "testing"))]
pub mod testing;

pub use checksum::{ByteOrder, WalChecksum};
pub use error::{OpenError, PageMapError, ReadPageError, ResumeError, WalError};
pub use frame::{CommittedEnd, FRAME_HEADER_LEN, FrameFault, FrameRef, WalOffset};
pub use header::{HEADER_LEN, HeaderError, Salts, WalHeader};
pub use pagebuf::PageBuffer;
pub use pagemap::PageMap;
pub use scan::{CommittedTx, FrameCursor, PageRun, ScanLimit, Tail, TxOutcome, TxRun, WalReader};
