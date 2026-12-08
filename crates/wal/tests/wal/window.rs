//! How many reads and seeks a scan and a page read cost: one pair per window of
//! contiguous frames, not one per frame.

use std::cell::{Cell, RefCell};
use std::io::{self, Cursor, Read, Seek, SeekFrom};
use std::rc::Rc;

use lsr_wal::{CommittedEnd, Salts, ScanLimit, TxOutcome, WalReader};

use crate::common::{Mem, Wal, size};

const PS: u32 = 4096;
const SALTS: (u32, u32) = (0xaaaa_0001, 0xbbbb_0002);

/// A reader that counts the `read` and `seek` calls made on it.
struct Counting {
    inner: Mem,
    reads: Rc<Cell<u32>>,
    seeks: Rc<Cell<u32>>,
}

impl Read for Counting {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        self.reads.set(self.reads.get() + 1);
        self.inner.read(buf)
    }
}

impl Seek for Counting {
    fn seek(&mut self, pos: SeekFrom) -> io::Result<u64> {
        self.seeks.set(self.seeks.get() + 1);
        self.inner.seek(pos)
    }
}

/// One transaction of `frames` pages, scanned and then read back page by page. Returns
/// the (reads, seeks) of the scan and of the page reads, each after the open.
fn costs(frames: u32) -> ((u32, u32), (u32, u32)) {
    let mut wal = Wal::new(PS, false, SALTS);
    let pgnos: Vec<u32> = (1..=frames).collect();
    wal.tx(&pgnos, frames, 0);
    let (reads, seeks) = (Rc::new(Cell::new(0)), Rc::new(Cell::new(0)));
    let counting = Counting {
        inner: Cursor::new(wal.bytes.clone()),
        reads: Rc::clone(&reads),
        seeks: Rc::clone(&seeks),
    };
    let mut reader = WalReader::open(counting).unwrap();
    let salts = Salts {
        salt1: SALTS.0,
        salt2: SALTS.1,
    };
    let end = CommittedEnd::new(frames, salts, size(PS));
    let cursor = reader.cursor_at_start();
    let (r0, s0) = (reads.get(), seeks.get());
    let TxOutcome::Tx(tx) = reader
        .tx_run()
        .next_tx(&cursor, ScanLimit::Committed(end))
        .unwrap()
    else {
        panic!("the transaction is committed");
    };
    let scan = (reads.get() - r0, seeks.get() - s0);
    assert_eq!(tx.frames().len(), usize::try_from(frames).unwrap());
    let (r1, s1) = (reads.get(), seeks.get());
    let mut buf = vec![0; usize::try_from(PS).unwrap()];
    let mut run = reader.page_run();
    for frame in tx.frames() {
        run.read_page(frame, &mut buf).unwrap();
    }
    (scan, (reads.get() - r1, seeks.get() - s1))
}

/// A hundred contiguous frames cost seven windows in the scan (15 frames a time, which is 64 KiB
/// of 4120-byte frames) and ten in the page reads (1, 2, 4 and 8 frames while the run proves
/// itself, then 15), where each pass read and sought once per frame before (100 and 100).
#[test]
fn contiguous_frames_cost_one_read_and_seek_per_window_in_each_pass() {
    let (scan, pages) = costs(100);
    assert_eq!(scan, (7, 7), "the scan");
    // The last page window asks for more frames than the file holds, so its read is
    // followed by one that finds the end.
    assert_eq!(pages, (11, 10), "the page reads");
}

/// A hundred one-frame transactions scanned one call each cost the same seven windows as
/// one long one: what a call reads ahead serves the calls after it.
#[test]
fn small_transactions_share_the_window_read_ahead_by_the_call_before() {
    let mut wal = Wal::new(PS, false, SALTS);
    for pgno in 1..=100 {
        wal.tx(&[pgno], pgno, 0);
    }
    let (reads, seeks) = (Rc::new(Cell::new(0)), Rc::new(Cell::new(0)));
    let counting = Counting {
        inner: Cursor::new(wal.bytes.clone()),
        reads: Rc::clone(&reads),
        seeks: Rc::clone(&seeks),
    };
    let mut reader = WalReader::open(counting).unwrap();
    let salts = Salts {
        salt1: SALTS.0,
        salt2: SALTS.1,
    };
    let end = CommittedEnd::new(100, salts, size(PS));
    let (r0, s0) = (reads.get(), seeks.get());
    let mut cursor = reader.cursor_at_start();
    let mut run = reader.tx_run();
    for _ in 0..100 {
        let TxOutcome::Tx(tx) = run.next_tx(&cursor, ScanLimit::Committed(end)).unwrap() else {
            panic!("the transaction is committed");
        };
        cursor = *tx.end();
    }
    assert_eq!((reads.get() - r0, seeks.get() - s0), (7, 7));

    // A plain reader keeps nothing between calls: one read and one seek per frame.
    let (r1, s1) = (reads.get(), seeks.get());
    let mut cursor = reader.cursor_at_start();
    for _ in 0..100 {
        let TxOutcome::Tx(tx) = reader.next_tx(&cursor, ScanLimit::Committed(end)).unwrap() else {
            panic!("the transaction is committed");
        };
        cursor = *tx.end();
    }
    assert_eq!((reads.get() - r1, seeks.get() - s1), (100, 100));
}

/// What a run promises: it answers from the frames it read ahead, so a file cut after
/// the read that fetched them still yields them, and a call from another position reads
/// the file afresh.
#[test]
fn a_run_serves_the_frames_it_read_and_reads_afresh_from_another_position() {
    let wal = three_one_frame_txs();
    let file = Rc::new(RefCell::new(wal.bytes.clone()));
    let mut reader = WalReader::open(Changing {
        bytes: Rc::clone(&file),
        at: 0,
    })
    .unwrap();
    let start = reader.cursor_at_start();
    let limit = ScanLimit::FirstInvalidFrame;
    let mut run = reader.tx_run();
    let TxOutcome::Tx(first) = run.next_tx(&start, limit).unwrap() else {
        panic!("committed");
    };
    // The second call reads frames 1 and 2 ahead; the file is then cut to one frame.
    let TxOutcome::Tx(second) = run.next_tx(first.end(), limit).unwrap() else {
        panic!("committed");
    };
    file.borrow_mut()
        .truncate(wal.bytes.len() - 2 * wal.frame_len());
    let TxOutcome::Tx(third) = run.next_tx(second.end(), limit).unwrap() else {
        panic!("the run holds the third frame");
    };
    assert_eq!(third.commit().get(), 3);
    // From the start again, the run reads the file as it is now.
    let TxOutcome::End { .. } = run.next_tx(first.end(), limit).unwrap() else {
        panic!("only the first frame is left");
    };
}

/// A transaction of one frame costs one read and seek per pass, as it always did, so a
/// small commit never fetches a window it does not use.
#[test]
fn a_one_frame_transaction_costs_one_read_and_seek_per_pass() {
    let (scan, pages) = costs(1);
    assert_eq!(scan, (1, 1), "the scan");
    assert_eq!(pages, (1, 1), "the page reads");
}

/// A file the test can change between two calls of a reader that holds it.
struct Changing {
    bytes: Rc<RefCell<Vec<u8>>>,
    at: u64,
}

impl Read for Changing {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let bytes = self.bytes.borrow();
        let from = usize::try_from(self.at)
            .map_err(io::Error::other)?
            .min(bytes.len());
        let held = bytes.get(from..).unwrap_or_default();
        let n = buf.len().min(held.len());
        buf.get_mut(..n)
            .ok_or_else(|| io::Error::other("short buffer"))?
            .copy_from_slice(held.get(..n).unwrap_or_default());
        self.at += u64::try_from(n).map_err(io::Error::other)?;
        Ok(n)
    }
}

impl Seek for Changing {
    fn seek(&mut self, pos: SeekFrom) -> io::Result<u64> {
        let SeekFrom::Start(at) = pos else {
            return Err(io::Error::other("the scan only seeks from the start"));
        };
        self.at = at;
        Ok(at)
    }
}

fn end_of(frames: u32) -> ScanLimit {
    let salts = Salts {
        salt1: SALTS.0,
        salt2: SALTS.1,
    };
    ScanLimit::Committed(CommittedEnd::new(frames, salts, size(PS)))
}

/// Scans `calls` transactions with a plain reader, replaces the file with `after`, and
/// returns what the reader's next call answers and what a fresh reader on the new file
/// answers from the same cursor. They must be the same: the reader keeps no frame
/// between calls.
fn after_a_change(before: &[u8], after: &[u8], calls: usize, limit: ScanLimit) -> (String, String) {
    let file = Rc::new(RefCell::new(before.to_vec()));
    let mut reader = WalReader::open(Changing {
        bytes: Rc::clone(&file),
        at: 0,
    })
    .unwrap();
    let mut cursor = reader.cursor_at_start();
    for _ in 0..calls {
        let TxOutcome::Tx(tx) = reader.next_tx(&cursor, limit).unwrap() else {
            panic!("a transaction is committed");
        };
        cursor = *tx.end();
    }
    *file.borrow_mut() = after.to_vec();
    let same = format!("{:?}", reader.next_tx(&cursor, limit));
    let fresh = format!(
        "{:?}",
        WalReader::open(Cursor::new(after.to_vec()))
            .unwrap()
            .next_tx(&cursor, limit)
    );
    (same, fresh)
}

fn three_one_frame_txs() -> Wal {
    let mut wal = Wal::new(PS, false, SALTS);
    for pgno in 1..=3 {
        wal.tx(&[pgno], pgno, 0);
    }
    wal
}

#[test]
fn a_file_cut_to_two_frames_ends_a_scan_without_a_limit() {
    let wal = three_one_frame_txs();
    let cut = &wal.bytes[..wal.bytes.len() - wal.frame_len()];
    let (same, fresh) = after_a_change(&wal.bytes, cut, 2, ScanLimit::FirstInvalidFrame);
    assert_eq!(same, fresh);
    assert!(same.contains("End"), "{same}");
}

#[test]
fn a_file_cut_below_the_committed_end_is_an_error() {
    let wal = three_one_frame_txs();
    let cut = &wal.bytes[..wal.bytes.len() - wal.frame_len()];
    let (same, fresh) = after_a_change(&wal.bytes, cut, 2, end_of(3));
    assert_eq!(same, fresh);
    assert!(same.contains("TruncatedBelowCommitted"), "{same}");
}

#[test]
fn uncommitted_frames_replaced_by_a_commit_are_seen() {
    let mut crashed = Wal::new(PS, false, SALTS);
    crashed.tx(&[1], 1, 0);
    crashed.tx(&[2], 2, 0);
    crashed.frame(3, 0, 5);
    let mut later = Wal::new(PS, false, SALTS);
    later.tx(&[1], 1, 0);
    later.tx(&[2], 2, 0);
    later.frame(9, 3, 7);
    let (same, fresh) = after_a_change(
        &crashed.bytes,
        &later.bytes,
        2,
        ScanLimit::FirstInvalidFrame,
    );
    assert_eq!(same, fresh);
    assert!(same.contains("Tx"), "{same}");
}

/// Every cut of a six-frame WAL, at a frame or inside one, after every number of calls and
/// under both limits, answers as a reader opened on the cut file does.
#[test]
fn a_plain_reader_answers_as_a_fresh_one_after_any_cut() {
    let mut wal = Wal::new(PS, false, SALTS);
    for pgno in 1..=6 {
        wal.tx(&[pgno], pgno, 0);
    }
    let whole = wal.bytes.len();
    let step = wal.frame_len();
    for cut in (whole - 6 * step..=whole).step_by(step / 2) {
        for calls in 0..5 {
            for limit in [ScanLimit::FirstInvalidFrame, end_of(6)] {
                let (same, fresh) = after_a_change(&wal.bytes, &wal.bytes[..cut], calls, limit);
                assert_eq!(same, fresh, "cut {cut}, {calls} calls");
            }
        }
    }
}
